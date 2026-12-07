//! Fetching robots.txt files ([`RobotsTxtFile`]) and the per-origin cache crawlers keep of them
//! for [`respect_robots_txt_file`](crate::BasicCrawlerBuilder::respect_robots_txt_file).

use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use parking_lot::Mutex;
use url::Url;

use crawlee_http_client::{HttpClient, HttpRequest, SendOptions};
use crawlee_utils::RobotsTxt;

use crate::session::{CrawlerSession, SessionSource};
use crate::sitemap::{Sitemap, SitemapOptions};

/// How many origins' robots.txt files a crawler keeps (`LruCache({ maxLength: 1000 })` in JS).
const CACHE_SIZE: usize = 1000;
const FETCH_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
pub enum RobotsTxtError {
    #[error("invalid URL: {0}")]
    InvalidUrl(String),
    #[error("failed to load robots.txt from {url}: HTTP {status}")]
    Status { url: String, status: u16 },
    #[error("failed to load robots.txt from {url}: {source}")]
    Fetch {
        url: String,
        #[source]
        source: Box<crawlee_http_client::HttpClientError>,
    },
    /// No session to fetch it with: the proxy source or the session pool failed.
    #[error("failed to get a session to load robots.txt with: {0}")]
    Session(String),
}

/// How [`RobotsTxtFile::find`] fetches a robots.txt.
#[derive(Clone, Copy, Default)]
pub struct FindRobotsTxtOptions<'a> {
    /// The proxy to fetch through; by default the session's, if any (`proxyUrl`).
    pub proxy_url: Option<&'a Url>,
    /// `None` leaves the timeout to the HTTP client (`timeoutMillis`).
    pub timeout: Option<Duration>,
    /// Fetch the way a page request of this session is made: with its proxy, cookies and
    /// browser fingerprint (`session`). Sites with bot protection answer a bare request with a
    /// 4xx or 5xx, which would then decide alone whether everything is allowed.
    pub session: Option<&'a dyn CrawlerSession>,
}

/// Loads robots.txt files.
pub struct RobotsTxtFile;

impl RobotsTxtFile {
    /// The robots.txt URL of the site `url` belongs to.
    pub fn url_for(url: &str) -> Result<Url, RobotsTxtError> {
        let mut robots = Url::parse(url).map_err(|_| RobotsTxtError::InvalidUrl(url.to_owned()))?;
        robots.set_path("/robots.txt");
        robots.set_query(None);
        robots.set_fragment(None);
        Ok(robots)
    }

    /// Fetches the robots.txt of the site `url` belongs to (`RobotsTxtFile.find(url, options)`).
    ///
    /// As in RFC 9309 (and Crawlee for JS), a 4xx answer (no robots.txt) allows everything and a
    /// 5xx answer (unreachable) disallows everything. Other statuses are errors.
    pub async fn find(
        url: &str,
        client: &dyn HttpClient,
        options: FindRobotsTxtOptions<'_>,
    ) -> Result<RobotsTxt, RobotsTxtError> {
        let FindRobotsTxtOptions { proxy_url, timeout, session } = options;
        let proxy = session.and_then(|session| session.proxy_info());
        let options = SendOptions {
            proxy_url: match proxy_url {
                Some(url) => Some(url.clone()),
                None => proxy
                    .map(crate::proxy::ProxyInfo::proxy_url)
                    .transpose()
                    .map_err(|source| RobotsTxtError::Fetch { url: url.to_owned(), source: Box::new(source) })?,
            },
            cookie_jar: session.map(|session| session.cookie_jar().clone()),
            timeout,
            ignore_tls_errors: proxy.is_some_and(|proxy| proxy.ignore_tls_errors),
            fingerprint: session.and_then(|session| session.fingerprint()),
            ..SendOptions::default()
        };
        Self::find_with_options(url, client, &options).await
    }

    /// The sitemaps the robots.txt lists, matching `options.enqueue_strategy` relative to it, and
    /// the pages in them (`parseSitemaps(options)`).
    pub async fn parse_sitemaps(robots: &RobotsTxt, client: &dyn HttpClient, options: &SitemapOptions) -> Sitemap {
        Sitemap::load(&robots.sitemaps_matching(options.enqueue_strategy), client, options).await
    }

    /// The page URLs of [`parse_sitemaps`](Self::parse_sitemaps) (`parseUrlsFromSitemaps`).
    pub async fn parse_urls_from_sitemaps(
        robots: &RobotsTxt,
        client: &dyn HttpClient,
        options: &SitemapOptions,
    ) -> Vec<String> {
        Self::parse_sitemaps(robots, client, options).await.urls
    }

    pub(crate) async fn find_with_options(
        url: &str,
        client: &dyn HttpClient,
        options: &SendOptions,
    ) -> Result<RobotsTxt, RobotsTxtError> {
        let robots_url = Self::url_for(url)?;
        let fetch_error = |source| RobotsTxtError::Fetch { url: robots_url.to_string(), source: Box::new(source) };
        let response = client.send_request(HttpRequest::get(robots_url.clone()), options).await.map_err(fetch_error)?;
        let status = response.status.as_u16();
        match status {
            200..=299 => Ok(RobotsTxt::parse(robots_url.as_str(), &response.text().await.map_err(fetch_error)?)),
            400..=499 => Ok(RobotsTxt::allow_all(robots_url.as_str())),
            500..=599 => Ok(RobotsTxt::disallow_all(robots_url.as_str())),
            _ => Err(RobotsTxtError::Status { url: robots_url.to_string(), status }),
        }
    }
}

/// How a crawler fetches robots.txt files: with a timeout of 30 s, as in JS.
fn crawler_fetch<'a>() -> FindRobotsTxtOptions<'a> {
    FindRobotsTxtOptions { timeout: Some(FETCH_TIMEOUT), ..FindRobotsTxtOptions::default() }
}

/// One origin's robots.txt: loaded once even when several requests ask at the same time.
type Slot = Arc<tokio::sync::OnceCell<Arc<RobotsTxt>>>;

/// robots.txt files by origin, least recently used evicted first. Failed fetches are not cached,
/// so they are tried again.
pub(crate) struct RobotsCache {
    user_agent: String,
    files: Mutex<IndexMap<String, Slot>>,
    /// Where the session of a fetch comes from, and whether it is a pooled one.
    sessions: Option<Arc<dyn SessionSource>>,
}

impl RobotsCache {
    pub(crate) fn new(user_agent: String) -> Self {
        RobotsCache { user_agent, files: Mutex::new(IndexMap::new()), sessions: None }
    }

    /// Fetches with a session of `pool`.
    pub(crate) fn with_sessions(mut self, pool: Arc<dyn SessionSource>) -> Self {
        self.sessions = Some(pool);
        self
    }

    async fn find(&self, url: &str, client: &dyn HttpClient) -> Result<RobotsTxt, RobotsTxtError> {
        match &self.sessions {
            Some(pool) => {
                let session =
                    pool.get_session(None).await.map_err(|error| RobotsTxtError::Session(error.to_string()))?;
                // Without a session from the pool, fetched without one, as in JS.
                let options = FindRobotsTxtOptions { session: session.as_deref(), ..crawler_fetch() };
                RobotsTxtFile::find(url, client, options).await
            }
            None => RobotsTxtFile::find(url, client, crawler_fetch()).await,
        }
    }

    pub(crate) fn user_agent(&self) -> &str {
        &self.user_agent
    }

    /// The robots.txt covering `url`, or `None` when it could not be loaded (then everything is
    /// allowed, as in JS).
    pub(crate) async fn get(&self, url: &str, client: &dyn HttpClient) -> Option<Arc<RobotsTxt>> {
        let origin = Url::parse(url).ok()?.origin().ascii_serialization();
        let slot: Slot = {
            let mut files = self.files.lock();
            match files.get_index_of(&origin) {
                Some(index) => {
                    let last = files.len() - 1;
                    files.move_index(index, last);
                    files[last].clone()
                }
                None => {
                    let slot = Slot::default();
                    files.insert(origin.clone(), slot.clone());
                    while files.len() > CACHE_SIZE {
                        files.shift_remove_index(0);
                    }
                    slot
                }
            }
        };
        let loaded = slot.get_or_try_init(|| async { self.find(url, client).await.map(Arc::new) }).await;
        match loaded {
            Ok(robots) => Some(robots.clone()),
            Err(err) => {
                // Left empty in the cache, so the next request tries again.
                tracing::warn!("Failed to fetch robots.txt for request {url}: {err}");
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawlee_http_client::{HttpClientError, HttpResponse};

    struct Status(u16);

    #[async_trait::async_trait]
    impl HttpClient for Status {
        async fn send_request(&self, request: HttpRequest, _: &SendOptions) -> Result<HttpResponse, HttpClientError> {
            Ok(HttpResponse {
                status: http::StatusCode::from_u16(self.0).unwrap(),
                headers: http::HeaderMap::new(),
                url: request.url,
                body: "User-agent: *\nAllow: /".into(),
            })
        }
    }

    #[tokio::test]
    async fn missing_robots_txt_allows_all_and_unreachable_one_disallows_all() {
        crate::session::memory_globals();
        let page = "https://a.test/some/page.html";
        for status in [401, 403, 404, 410] {
            let robots = RobotsTxtFile::find(page, &Status(status), Default::default()).await.unwrap();
            assert_eq!(robots.check(page, "bot"), Some(true), "HTTP {status}");
        }
        for status in [500, 503] {
            let robots = RobotsTxtFile::find(page, &Status(status), Default::default()).await.unwrap();
            assert_eq!(robots.check(page, "bot"), Some(false), "HTTP {status}");
        }
        assert!(matches!(
            RobotsTxtFile::find(page, &Status(304), Default::default()).await,
            Err(RobotsTxtError::Status { status: 304, .. })
        ));
    }

    /// Records what it was asked with, and finds no robots.txt.
    #[derive(Default)]
    struct Recording(Mutex<Vec<SendOptions>>);

    #[async_trait::async_trait]
    impl HttpClient for Recording {
        async fn send_request(
            &self,
            request: HttpRequest,
            options: &SendOptions,
        ) -> Result<HttpResponse, HttpClientError> {
            self.0.lock().push(options.clone());
            Ok(HttpResponse {
                status: http::StatusCode::NOT_FOUND,
                headers: http::HeaderMap::new(),
                url: request.url,
                body: Default::default(),
            })
        }
    }

    struct Mitm;

    #[async_trait::async_trait]

    impl crate::proxy::ProxySource for Mitm {
        async fn new_proxy_info(
            &self,
            _: Option<crate::proxy::ProxyInfo>,
        ) -> anyhow::Result<Option<crate::proxy::ProxyInfo>> {
            let url = Url::parse("http://mitm.test:8000").unwrap();
            Ok(Some(crate::proxy::ProxyInfo { ignore_tls_errors: true, ..crate::proxy::ProxyInfo::from_url(url) }))
        }
    }

    /// robots.txt is fetched like a page: with a session's fingerprint, cookies and proxy
    /// (crawlee#4218).
    #[tokio::test]
    async fn robots_txt_is_fetched_with_a_session() {
        crate::session::memory_globals();
        let pool = Arc::new(crate::session::SessionPool::new(crate::session::SessionPoolOptions {
            create_session_function: Some(crate::session::proxied_session_function(Arc::new(Mitm))),
            ..Default::default()
        }));
        let cache = RobotsCache::new("bot".into()).with_sessions(pool.clone() as Arc<dyn SessionSource>);
        let client = Recording::default();
        assert!(cache.get("https://a.test/page", &client).await.is_some());
        {
            let sent = client.0.lock();
            assert_eq!(sent[0].proxy_url.as_ref().unwrap().host_str(), Some("mitm.test"));
            assert!(sent[0].ignore_tls_errors);
            assert!(sent[0].fingerprint.is_some());
            assert!(sent[0].cookie_jar.is_some());
            assert_eq!(sent[0].timeout, Some(FETCH_TIMEOUT));
        }
        assert_eq!(pool.usable_count().await.unwrap(), 1, "a pooled session");
    }

    /// Serves a robots.txt listing two sitemaps, one on another host, and a sitemap.
    struct Site;

    #[async_trait::async_trait]
    impl HttpClient for Site {
        async fn send_request(&self, request: HttpRequest, _: &SendOptions) -> Result<HttpResponse, HttpClientError> {
            let body = match request.url.path() {
                "/robots.txt" => {
                    "Sitemap: https://a.test/sitemap.xml\nSitemap: https://b.test/sitemap.xml\n".to_owned()
                }
                _ => format!(
                    r#"<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><url><loc>https://{}/page</loc></url></urlset>"#,
                    request.url.host_str().unwrap()
                ),
            };
            Ok(HttpResponse {
                status: http::StatusCode::OK,
                headers: http::HeaderMap::new(),
                url: request.url,
                body: body.into(),
            })
        }
    }

    /// `parseSitemaps()` loads the sitemaps on the robots.txt's hostname, by default.
    #[tokio::test]
    async fn the_sitemaps_of_a_robots_txt_are_parsed() {
        crate::session::memory_globals();
        let robots = RobotsTxtFile::find("https://a.test/x", &Site, Default::default()).await.unwrap();
        let options = SitemapOptions::default();
        let urls = RobotsTxtFile::parse_urls_from_sitemaps(&robots, &Site, &options).await;
        assert_eq!(urls, ["https://a.test/page"]);
    }
}
