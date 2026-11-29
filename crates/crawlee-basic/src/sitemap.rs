//! Fetching sitemaps: [`Sitemap::load`] follows nested sitemaps and returns the page URLs, like
//! `Sitemap.load` in Crawlee for JS, and [`parse_sitemap`] streams them as `parseSitemap` does.
//! [`discover_valid_sitemaps`] finds the sitemaps of sites. The [`SitemapRequestLoader`] crawls
//! their pages.
//!
//! [`SitemapRequestLoader`]: crate::sitemap_loader::SitemapRequestLoader

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use base64::Engine as _;
use futures::stream::{self, BoxStream, Stream, StreamExt};
use http::Method;
use http::header::{ACCEPT, CONTENT_TYPE, HeaderValue};
use indexmap::IndexMap;
use sha2::{Digest, Sha256};
use url::Url;

use crate::robots::RobotsTxtFile;

use crawlee_http_client::{HttpClient, HttpRequest, SendOptions};
use crawlee_utils::sitemap::{SitemapError, SitemapItem, SitemapUrl, decode_sitemap, parse_sitemap_xml};
use crawlee_utils::{EnqueueStrategy, filter_url};

/// Decides whether a nested sitemap is followed (`nestedSitemapFilter`).
pub type NestedSitemapFilter = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// How sitemaps are fetched and filtered, with the defaults of `ParseSitemapOptions` in JS.
#[derive(Clone)]
pub struct SitemapOptions {
    /// Retries after a failed fetch or a sitemap of an unsupported type. A malformed sitemap, or
    /// one with corrupt gzip data, is not fetched again: the pages before the error are kept.
    pub retries: u32,
    pub timeout: Duration,
    /// Log failed fetches (malformed sitemaps are always logged). `None` is the default of each
    /// method, as in JS: yes for [`Sitemap::load`], no for [`Sitemap::try_common_names`].
    pub report_network_errors: Option<bool>,
    /// Pages and nested sitemaps outside this strategy, relative to the sitemap listing them,
    /// are dropped.
    pub enqueue_strategy: EnqueueStrategy,
    /// How deep nested sitemaps are followed; `None` for no limit.
    pub max_depth: Option<u32>,
    pub proxy_url: Option<Url>,
    /// Called with the URL of each nested sitemap of a sitemap index before it is fetched: only
    /// those it returns `true` for are followed (`nestedSitemapFilter`). `None` follows all.
    pub nested_sitemap_filter: Option<NestedSitemapFilter>,
    /// [`parse_sitemap`] also gives the nested sitemaps it follows, as
    /// [`ParsedSitemapItem::NestedSitemap`] (`emitNestedSitemaps`).
    pub emit_nested_sitemaps: bool,
}

impl std::fmt::Debug for SitemapOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SitemapOptions")
            .field("retries", &self.retries)
            .field("timeout", &self.timeout)
            .field("report_network_errors", &self.report_network_errors)
            .field("enqueue_strategy", &self.enqueue_strategy)
            .field("max_depth", &self.max_depth)
            .field("proxy_url", &self.proxy_url)
            .field("nested_sitemap_filter", &self.nested_sitemap_filter.is_some())
            .field("emit_nested_sitemaps", &self.emit_nested_sitemaps)
            .finish()
    }
}

impl Default for SitemapOptions {
    fn default() -> Self {
        SitemapOptions {
            retries: 3,
            timeout: Duration::from_secs(30),
            report_network_errors: None,
            enqueue_strategy: EnqueueStrategy::SameHostname,
            max_depth: None,
            proxy_url: None,
            nested_sitemap_filter: None,
            emit_nested_sitemaps: false,
        }
    }
}

/// A page from a sitemap.
#[derive(Clone, Debug, PartialEq)]
pub struct SitemapEntry {
    pub url: SitemapUrl,
    /// The sitemap that listed the page.
    pub origin_sitemap_url: String,
}

/// One fetched sitemap, filtered by the enqueue strategy and the nested sitemap filter.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SitemapContents {
    pub pages: Vec<SitemapUrl>,
    pub nested_sitemaps: Vec<String>,
}

impl SitemapContents {
    fn from_items(items: Vec<SitemapItem>) -> Self {
        let mut contents = SitemapContents::default();
        for item in items {
            match item {
                SitemapItem::Sitemap(nested) => contents.nested_sitemaps.push(nested),
                SitemapItem::Url(page) => contents.pages.push(page),
            }
        }
        contents
    }
}

/// Whether the nested sitemap filter lets `nested` be followed.
fn passes_nested_filter(nested: &str, options: &SitemapOptions) -> bool {
    let passes = options.nested_sitemap_filter.as_ref().is_none_or(|filter| filter(nested));
    if !passes {
        tracing::debug!("Skipping sitemap {nested} due to nested_sitemap_filter.");
    }
    passes
}

/// Fetches and parses one sitemap, with retries. `None` when every attempt failed.
pub async fn fetch_sitemap(url: &str, client: &dyn HttpClient, options: &SitemapOptions) -> Option<SitemapContents> {
    fetch_sitemap_items(url, client, options).await.map(SitemapContents::from_items)
}

/// [`fetch_sitemap`], keeping the pages and nested sitemaps in the order they are listed.
async fn fetch_sitemap_items(url: &str, client: &dyn HttpClient, options: &SitemapOptions) -> Option<Vec<SitemapItem>> {
    let Ok(parsed) = Url::parse(url) else {
        tracing::warn!("Invalid sitemap URL: {url}");
        return None;
    };
    let send_options =
        SendOptions { proxy_url: options.proxy_url.clone(), timeout: Some(options.timeout), ..SendOptions::default() };

    for attempt in 0..=options.retries {
        let retries_left = options.retries - attempt;
        let note = if retries_left == 0 { "no retries left." } else { "retrying..." };
        let mut request = HttpRequest::get(parsed.clone());
        request.headers.insert(ACCEPT, HeaderValue::from_static("*/*"));
        let response = match client.send_request(request, &send_options).await {
            Ok(response) if response.status.is_success() => response,
            other => {
                if options.report_network_errors.unwrap_or(true) {
                    let status =
                        other.as_ref().map(|r| r.status.as_u16().to_string()).unwrap_or_else(|e| e.to_string());
                    tracing::warn!(
                        "Malformed sitemap content: {url}, {note} (Failed to fetch sitemap: {url}, status code: {status})"
                    );
                }
                continue;
            }
        };

        let content_type = response.headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).map(str::to_owned);
        let mut sitemap_url = parsed.clone();
        let items = match decode_sitemap(&response.body, content_type.as_deref(), &mut sitemap_url) {
            Ok(items) => items,
            // As in JS, which reads a sitemap as a stream: the entries before the error are kept,
            // and the sitemap is not fetched again.
            Err(SitemapError::Xml { message, items_read }) => {
                tracing::warn!("Malformed sitemap content: {url} (malformed sitemap XML: {message})");
                items_read
            }
            // The same for gzip data that is corrupt or cut off: JS streams it through gunzip.
            Err(SitemapError::Gzip { message, items_read }) => {
                tracing::warn!("Malformed sitemap content: {url} (failed to decompress the sitemap: {message})");
                items_read
            }
            Err(err) => {
                tracing::warn!("Malformed sitemap content: {url}, {note} ({err})");
                continue;
            }
        };

        let mut kept = Vec::new();
        let mut dropped = 0;
        for item in items {
            match item {
                SitemapItem::Sitemap(nested) => {
                    if !passes_nested_filter(&nested, options) {
                        continue;
                    }
                    match filter_url(&nested, sitemap_url.as_str(), options.enqueue_strategy) {
                        Ok(_) => kept.push(SitemapItem::Sitemap(nested)),
                        Err(reason) => tracing::warn!("Skipping nested sitemap {nested} (parent {url}): {reason}."),
                    }
                }
                SitemapItem::Url(page) => match filter_url(&page.loc, sitemap_url.as_str(), options.enqueue_strategy) {
                    Ok(_) => kept.push(SitemapItem::Url(page)),
                    Err(reason) => {
                        dropped += 1;
                        tracing::debug!("Skipping sitemap URL {} (parent {url}): {reason}.", page.loc);
                    }
                },
            }
        }
        if dropped > 0 {
            tracing::warn!(
                "Skipped {dropped} URL(s) from sitemap {url} not matching enqueue strategy '{}' (or using a non-http(s) \
                 scheme). Enable debug logs to see each skipped URL.",
                options.enqueue_strategy
            );
        }
        return Some(kept);
    }
    None
}

/// Where [`parse_sitemap`] reads a sitemap from (`SitemapSource`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SitemapSource {
    /// A sitemap to fetch.
    Url(String),
    /// The XML of a sitemap. Its pages are not filtered by the enqueue strategy, as there is no
    /// URL to compare them with; its nested sitemaps are fetched.
    Raw(String),
}

/// What [`parse_sitemap`] gives.
#[derive(Clone, Debug, PartialEq)]
pub enum ParsedSitemapItem {
    /// A page, with the sitemap that listed it: its URL, or `raw://` and the base64 SHA-256 of
    /// the content of a [`SitemapSource::Raw`].
    Url(SitemapEntry),
    /// A nested sitemap about to be followed, with [`SitemapOptions::emit_nested_sitemaps`]
    /// (`{ loc, originSitemapUrl: null }` in JS).
    NestedSitemap(String),
}

/// The pages listed in a raw sitemap, read as XML; those before an error are kept.
fn raw_sitemap_items(content: &str, options: &SitemapOptions) -> Vec<SitemapItem> {
    let items = match parse_sitemap_xml(content) {
        Ok(items) => items,
        Err(SitemapError::Xml { message, items_read }) => {
            tracing::warn!("Malformed sitemap content: malformed sitemap XML: {message}");
            items_read
        }
        Err(err) => {
            tracing::warn!("Malformed sitemap content: {err}");
            Vec::new()
        }
    };
    items
        .into_iter()
        .filter(|item| match item {
            SitemapItem::Sitemap(nested) => passes_nested_filter(nested, options),
            SitemapItem::Url(_) => true,
        })
        .collect()
}

fn raw_origin(content: &str) -> String {
    let digest = Sha256::digest(content.as_bytes());
    format!("raw://{}", base64::engine::general_purpose::STANDARD.encode(digest))
}

fn normalize_sitemap_url(url: &str) -> String {
    Url::parse(url).map_or_else(|_| url.to_owned(), |u| u.to_string())
}

/// The state of [`parse_sitemap`].
struct ParseState<'a> {
    client: &'a dyn HttpClient,
    options: &'a SitemapOptions,
    sources: VecDeque<(SitemapSource, u32)>,
    /// Marked when queued, not when fetched, so a sitemap that is both a source and a nested
    /// entry is queued once (crawlee#4412).
    visited: HashSet<String>,
    ready: VecDeque<ParsedSitemapItem>,
}

/// The pages of the sitemaps of `sources`, following nested sitemaps (each fetched once), as
/// they are read (`parseSitemap`). Sitemaps are fetched one at a time, when the stream is polled
/// for more.
pub fn parse_sitemap<'a>(
    sources: impl IntoIterator<Item = SitemapSource>,
    client: &'a dyn HttpClient,
    options: &'a SitemapOptions,
) -> impl Stream<Item = ParsedSitemapItem> + Send + 'a {
    let mut visited = HashSet::new();
    let sources = sources
        .into_iter()
        .filter(|source| match source {
            SitemapSource::Url(url) => visited.insert(normalize_sitemap_url(url)),
            SitemapSource::Raw(_) => true,
        })
        .map(|source| (source, 0))
        .collect();
    let state = ParseState { client, options, sources, visited, ready: VecDeque::new() };
    stream::unfold(state, |mut state| async move {
        loop {
            if let Some(item) = state.ready.pop_front() {
                return Some((item, state));
            }
            let (source, depth) = state.sources.pop_front()?;
            if state.options.max_depth.is_some_and(|max| depth > max) {
                continue;
            }
            let (items, origin) = match source {
                SitemapSource::Url(url) => {
                    let Some(items) = fetch_sitemap_items(&url, state.client, state.options).await else { continue };
                    (items, url)
                }
                SitemapSource::Raw(content) => (raw_sitemap_items(&content, state.options), raw_origin(&content)),
            };
            for item in items {
                match item {
                    SitemapItem::Sitemap(nested) => {
                        if state.visited.insert(normalize_sitemap_url(&nested)) {
                            state.sources.push_back((SitemapSource::Url(nested.clone()), depth + 1));
                            if state.options.emit_nested_sitemaps {
                                state.ready.push_back(ParsedSitemapItem::NestedSitemap(nested));
                            }
                        }
                    }
                    SitemapItem::Url(page) => state.ready.push_back(ParsedSitemapItem::Url(SitemapEntry {
                        url: page,
                        origin_sitemap_url: origin.clone(),
                    })),
                }
            }
        }
    })
}

/// Page URLs from sitemaps.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Sitemap {
    pub urls: Vec<String>,
}

impl Sitemap {
    /// Every page of the sitemaps at `urls`, following nested sitemaps (each fetched once).
    pub async fn load_entries(urls: &[String], client: &dyn HttpClient, options: &SitemapOptions) -> Vec<SitemapEntry> {
        Self::entries(urls.iter().cloned().map(SitemapSource::Url), client, options).await
    }

    async fn entries(
        sources: impl IntoIterator<Item = SitemapSource>,
        client: &dyn HttpClient,
        options: &SitemapOptions,
    ) -> Vec<SitemapEntry> {
        let options = SitemapOptions { emit_nested_sitemaps: false, ..options.clone() };
        parse_sitemap(sources, client, &options)
            .filter_map(|item| async move {
                match item {
                    ParsedSitemapItem::Url(entry) => Some(entry),
                    ParsedSitemapItem::NestedSitemap(_) => None,
                }
            })
            .collect()
            .await
    }

    pub async fn load(urls: &[String], client: &dyn HttpClient, options: &SitemapOptions) -> Sitemap {
        let entries = Self::load_entries(urls, client, options).await;
        Sitemap { urls: entries.into_iter().map(|entry| entry.url.loc).collect() }
    }

    /// The pages of the sitemap XML `content`, following the sitemaps it lists
    /// (`Sitemap.fromXmlString`). Its own pages are kept whatever their site.
    pub async fn from_xml_string(content: &str, client: &dyn HttpClient, options: &SitemapOptions) -> Sitemap {
        let entries = Self::entries([SitemapSource::Raw(content.to_owned())], client, options).await;
        Sitemap { urls: entries.into_iter().map(|entry| entry.url.loc).collect() }
    }

    /// Tries `/sitemap.xml` and `/sitemap.txt` of the site `url` belongs to, without logging
    /// failed fetches.
    pub async fn try_common_names(url: &str, client: &dyn HttpClient, options: &SitemapOptions) -> Sitemap {
        let Ok(mut base) = Url::parse(url) else { return Sitemap::default() };
        base.set_query(None);
        base.set_fragment(None);
        let candidates: Vec<String> = ["/sitemap.xml", "/sitemap.txt"]
            .into_iter()
            .map(|path| {
                base.set_path(path);
                base.to_string()
            })
            .collect();
        Self::load(&candidates, client, &common_names_options(options)).await
    }
}

/// The options of [`discover_valid_sitemaps`], with the defaults of Crawlee for JS.
#[derive(Clone, Debug)]
pub struct DiscoverSitemapsOptions {
    pub proxy_url: Option<Url>,
    /// How long the whole discovery may take (`timeoutMillis`, 60 s): the stream ends then.
    /// To end it earlier, drop it (`signal` in JS).
    pub timeout: Duration,
    /// The timeout of each request (`requestTimeoutMillis`, 20 s).
    pub request_timeout: Duration,
}

impl Default for DiscoverSitemapsOptions {
    fn default() -> Self {
        DiscoverSitemapsOptions {
            proxy_url: None,
            timeout: Duration::from_secs(60),
            request_timeout: Duration::from_secs(20),
        }
    }
}

/// A URL that names a sitemap file.
static SITEMAP_FILE_REGEX: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"(?i)sitemap(?:_index)?\.(?:xml|txt)(?:\.gz)?$").expect("valid regex"));

/// Whether a `HEAD` request for `url` answers with a 2xx or 3xx status.
async fn url_exists(url: String, client: &dyn HttpClient, options: &DiscoverSitemapsOptions) -> bool {
    let Ok(parsed) = Url::parse(&url) else { return false };
    let mut request = HttpRequest::get(parsed);
    request.method = Method::HEAD;
    let send_options = SendOptions {
        proxy_url: options.proxy_url.clone(),
        timeout: Some(options.request_timeout),
        ..SendOptions::default()
    };
    client
        .send_request(request, &send_options)
        .await
        .is_ok_and(|response| (200..400).contains(&response.status.as_u16()))
}

/// The sitemaps of one site, found from `urls` of it.
async fn discover_for_site(
    hostname: String,
    urls: Vec<String>,
    client: &dyn HttpClient,
    options: &DiscoverSitemapsOptions,
) -> Vec<String> {
    let mut found = Vec::new();
    let send_options = SendOptions {
        proxy_url: options.proxy_url.clone(),
        timeout: Some(options.request_timeout),
        ..SendOptions::default()
    };
    match RobotsTxtFile::find_with_options(&urls[0], client, &send_options).await {
        // All the sitemaps it lists, also on other sites: they are scoped when loaded.
        Ok(robots) => found.extend(robots.sitemaps_matching(EnqueueStrategy::All)),
        Err(error) => tracing::warn!(%error, "Failed to fetch robots.txt file for {hostname}"),
    }
    if let Some(sitemap) = urls.iter().find(|url| SITEMAP_FILE_REGEX.is_match(url)) {
        found.push(sitemap.clone());
    } else if let Ok(mut first) = Url::parse(&urls[0]) {
        // Well-known paths of the same origin, without the query and fragment of the URL.
        first.set_query(None);
        first.set_fragment(None);
        let candidates: Vec<String> = ["/sitemap.xml", "/sitemap.txt", "/sitemap_index.xml"]
            .into_iter()
            .map(|path| {
                first.set_path(path);
                first.to_string()
            })
            .collect();
        let exists =
            futures::future::join_all(candidates.iter().map(|url| url_exists(url.clone(), client, options))).await;
        found.extend(candidates.into_iter().zip(exists).filter_map(|(url, exists)| exists.then_some(url)));
    }
    found
}

/// The sitemaps of the sites of `urls` (`discoverValidSitemaps`): for each site (by hostname),
/// the sitemaps its robots.txt lists, then the first of its URLs that names a sitemap file, or
/// else those of `/sitemap.xml`, `/sitemap.txt` and `/sitemap_index.xml` that exist. Sites are
/// searched at the same time; each sitemap is given once.
///
/// Fails on a URL that does not parse, as JS does.
pub fn discover_valid_sitemaps<'a>(
    urls: &[String],
    client: &'a dyn HttpClient,
    options: &'a DiscoverSitemapsOptions,
) -> Result<BoxStream<'a, String>, url::ParseError> {
    let mut sites: IndexMap<String, Vec<String>> = IndexMap::new();
    for url in urls {
        let hostname = Url::parse(url)?.host_str().unwrap_or_default().to_owned();
        sites.entry(hostname).or_default().push(url.clone());
    }
    let per_site = sites.into_iter().filter(|(hostname, _)| !hostname.is_empty()).map(|(hostname, urls)| {
        stream::once(discover_for_site(hostname, urls, client, options)).map(stream::iter).flatten().boxed()
    });
    let mut seen = HashSet::new();
    let deadline = tokio::time::Instant::now() + options.timeout;
    // Ends when the timeout elapses, also while a request is pending; what is found after the
    // deadline is dropped, so that the timeout holds whichever is polled first.
    let discovered = stream::select_all(per_site)
        .take_until(tokio::time::sleep_until(deadline))
        .take_while(move |_| std::future::ready(tokio::time::Instant::now() < deadline))
        .filter(move |url| std::future::ready(seen.insert(url.clone())));
    Ok(discovered.boxed())
}

/// The options of [`Sitemap::try_common_names`]: failed fetches are not logged unless asked for,
/// as `{ reportNetworkErrors: false, ...parseSitemapOptions }` in JS.
fn common_names_options(options: &SitemapOptions) -> SitemapOptions {
    SitemapOptions { report_network_errors: Some(options.report_network_errors.unwrap_or(false)), ..options.clone() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn common_names_report_network_errors_only_when_asked_as_in_js() {
        // `{ reportNetworkErrors: false, ...parseSitemapOptions }` in JS.
        assert_eq!(common_names_options(&SitemapOptions::default()).report_network_errors, Some(false));
        let asked = SitemapOptions { report_network_errors: Some(true), ..SitemapOptions::default() };
        assert_eq!(common_names_options(&asked).report_network_errors, Some(true));
    }
}
