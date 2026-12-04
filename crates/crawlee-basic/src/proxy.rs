//! Proxy rotation. Each new session gets the next proxy; a session keeps its proxy for life, so
//! rotating a blocked session also rotates its proxy.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use url::Url;

/// A proxy assigned to a session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProxyInfo {
    pub url: Url,
    pub hostname: String,
    /// The port of `url` when it has one other than its scheme's default, as `new URL().port` of
    /// JS (which is `''` there).
    pub port: Option<u16>,
    /// The username of `url`, percent-decoded.
    pub username: String,
    /// The password of `url`, percent-decoded (`""` without one). `None` for a proxy restored
    /// from saved session state, which leaves passwords out: the [`ProxySource`] restores it, and
    /// a session whose proxy still has none is dropped.
    pub password: Option<String>,
    /// The proxy intercepts HTTPS traffic (a man-in-the-middle proxy): TLS certificate errors are
    /// ignored for the session's requests.
    pub ignore_tls_errors: bool,
    /// Only the session it was made for sends through this URL (for example, the session id is
    /// part of it). Without a session pool, the crawler then lets the HTTP client drop what it
    /// keeps for the URL once the attempt is over; shared URLs keep their client and connections.
    pub session_specific: bool,
}

impl ProxyInfo {
    /// A shared proxy at `url` that verifies TLS certificates.
    pub fn from_url(url: Url) -> Self {
        ProxyInfo {
            hostname: url.host_str().unwrap_or_default().to_owned(),
            port: url.port(),
            username: decode_credential(url.username()),
            password: Some(decode_credential(url.password().unwrap_or_default())),
            url,
            ignore_tls_errors: false,
            session_specific: false,
        }
    }
}

/// `decodeURIComponent` of a URL's username or password. Where JS throws, a text whose escapes do
/// not decode to UTF-8 is kept as it is, and a `%` without two hex digits stays a `%`.
fn decode_credential(text: &str) -> String {
    percent_encoding::percent_decode_str(text).decode_utf8().map_or_else(|_| text.to_owned(), Into::into)
}

/// Source of the proxies of sessions (`IProxyConfiguration`).
pub trait ProxySource: Send + Sync {
    /// The proxy of a session, or `None` to connect directly (`newProxyInfo(proxyInfo?)`).
    /// Without `restored`, a new proxy for a new session. With it, the proxy of a session restored
    /// from the saved state of the session pool: return the equivalent usable in the current
    /// environment (for example, the Apify Proxy endpoint after a migration), or `restored`
    /// itself when there is nothing to refresh. Saved sessions carry no proxy password
    /// ([`ProxyInfo::password`] is `None`); a session whose proxy still has none is dropped.
    fn new_proxy_info(&self, restored: Option<ProxyInfo>) -> Option<ProxyInfo>;

    /// [`new_proxy_info`](Self::new_proxy_info) for a source that has to wait for its proxies,
    /// or can fail to get one (an async `newUrlFunction`). The session pool makes new sessions
    /// with this one; by default it is the synchronous one.
    fn new_proxy_info_async(&self, restored: Option<ProxyInfo>) -> BoxFuture<'_, anyhow::Result<Option<ProxyInfo>>> {
        let proxy_info = self.new_proxy_info(restored);
        Box::pin(std::future::ready(Ok(proxy_info)))
    }
}

/// An entry of [`ProxyConfiguration::new`]: a proxy URL, or `None` for no proxy.
pub trait ProxyUrlEntry {
    fn proxy_url(&self) -> Option<&str>;
}

macro_rules! proxy_url_entries {
    ($($ty:ty),*) => {$(
        impl ProxyUrlEntry for $ty {
            fn proxy_url(&self) -> Option<&str> {
                Some(AsRef::<str>::as_ref(self))
            }
        }
        impl ProxyUrlEntry for Option<$ty> {
            fn proxy_url(&self) -> Option<&str> {
                self.as_ref().map(AsRef::<str>::as_ref)
            }
        }
    )*};
}

proxy_url_entries!(&str, String, &String);

/// A function that gives the URL of each new proxy, or `None` for no proxy (`newUrlFunction`).
pub type NewUrlFunction = Arc<dyn Fn() -> Option<Url> + Send + Sync>;

/// An asynchronous [`NewUrlFunction`], which may fail, and gives the URL as text, checked when it
/// is used (`newUrlFunction` returning a promise).
pub type AsyncNewUrlFunction = Arc<dyn Fn() -> BoxFuture<'static, anyhow::Result<Option<String>>> + Send + Sync>;

enum Urls {
    /// Rotated round-robin; `None` entries mean no proxy.
    List {
        urls: Vec<Option<Url>>,
        next: AtomicUsize,
    },
    Function(NewUrlFunction),
    AsyncFunction(AsyncNewUrlFunction),
}

/// Proxies from a fixed list of URLs rotated round-robin (`proxyUrls` in Crawlee for JS), or from
/// a function (`newUrlFunction`).
pub struct ProxyConfiguration {
    urls: Urls,
}

impl std::fmt::Debug for ProxyConfiguration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.urls {
            Urls::List { urls, .. } => f.debug_struct("ProxyConfiguration").field("urls", urls).finish(),
            Urls::Function(_) | Urls::AsyncFunction(_) => {
                f.debug_struct("ProxyConfiguration").field("new_url_function", &true).finish()
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ProxyConfigurationError {
    #[error("invalid proxy URL '{url}': {source}")]
    InvalidUrl {
        url: String,
        #[source]
        source: url::ParseError,
    },
    #[error("proxy URL '{0}' must use http, https, socks4, socks4a, socks5 or socks5h")]
    UnsupportedScheme(String),
    #[error("the list of proxy URLs must not be empty")]
    Empty,
}

impl ProxyConfiguration {
    /// Rotates `urls`. Entries can be `None` (no proxy): `[Some(url), None]` alternates between
    /// the proxy and a direct connection.
    pub fn new<I>(urls: I) -> Result<Self, ProxyConfigurationError>
    where
        I: IntoIterator,
        I::Item: ProxyUrlEntry,
    {
        let urls = urls
            .into_iter()
            .map(|entry| {
                let Some(raw) = entry.proxy_url() else {
                    return Ok(None);
                };
                let url = Url::parse(raw)
                    .map_err(|source| ProxyConfigurationError::InvalidUrl { url: raw.to_owned(), source })?;
                if !matches!(url.scheme(), "http" | "https" | "socks4" | "socks4a" | "socks5" | "socks5h") {
                    return Err(ProxyConfigurationError::UnsupportedScheme(raw.to_owned()));
                }
                Ok(Some(url))
            })
            .collect::<Result<Vec<_>, _>>()?;
        if urls.is_empty() {
            return Err(ProxyConfigurationError::Empty);
        }
        Ok(ProxyConfiguration { urls: Urls::List { urls, next: AtomicUsize::new(0) } })
    }

    /// Calls `new_url` for the URL of each new proxy; `None` means no proxy.
    pub fn with_new_url_function(new_url: impl Fn() -> Option<Url> + Send + Sync + 'static) -> Self {
        ProxyConfiguration { urls: Urls::Function(Arc::new(new_url)) }
    }

    /// Awaits `new_url` for the URL of each new proxy (`newUrlFunction` returning a promise):
    /// `None` means no proxy, and an error, or a URL that does not parse, fails the session
    /// being created, and with it the request.
    pub fn with_async_new_url_function<F, Fut>(new_url: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<Option<String>>> + Send + 'static,
    {
        ProxyConfiguration { urls: Urls::AsyncFunction(Arc::new(move || Box::pin(new_url()))) }
    }

    /// The next proxy URL, or `None` for no proxy (`newUrl`). Fails when an async new-URL
    /// function fails or gives a URL that does not parse.
    pub async fn new_url(&self) -> anyhow::Result<Option<Url>> {
        match &self.urls {
            Urls::AsyncFunction(new_url) => match new_url().await? {
                None => Ok(None),
                Some(url) => Url::parse(&url).map(Some).map_err(|err| {
                    anyhow::anyhow!("The provided newUrlFunction did not return a valid URL.\nCause: {err}")
                }),
            },
            _ => Ok(self.next_url()),
        }
    }

    /// The entry of the list that is `url` with a password, for a proxy whose password was left
    /// out of saved state.
    fn find_proxy_url(&self, url: &Url) -> Option<Url> {
        let Urls::List { urls, .. } = &self.urls else {
            return None;
        };
        urls.iter()
            .flatten()
            .find(|candidate| {
                let mut without_password = (*candidate).clone();
                let _ = without_password.set_password(None);
                without_password == *url
            })
            .cloned()
    }

    /// The next URL of a list or a synchronous function.
    fn next_url(&self) -> Option<Url> {
        match &self.urls {
            Urls::List { urls, next } => urls[next.fetch_add(1, Ordering::Relaxed) % urls.len()].clone(),
            Urls::Function(new_url) => new_url(),
            Urls::AsyncFunction(_) => None,
        }
    }
}

impl ProxySource for ProxyConfiguration {
    /// The next proxy, or a restored one as it is. A restored proxy whose password was left out
    /// of saved state becomes the matching entry of the list, or the next proxy when there is
    /// none. With an async new-URL function there is no new one here: it is called by
    /// [`new_proxy_info_async`](ProxySource::new_proxy_info_async), which the session pool uses
    /// for new sessions; a restored proxy without its password is then returned as it is, and the
    /// pool asks `new_proxy_info_async` for it once it can await.
    fn new_proxy_info(&self, restored: Option<ProxyInfo>) -> Option<ProxyInfo> {
        match restored {
            Some(restored) if restored.password.is_none() => {
                if let Some(url) = self.find_proxy_url(&restored.url) {
                    return Some(ProxyInfo::from_url(url));
                }
                if matches!(self.urls, Urls::AsyncFunction(_)) {
                    return Some(restored);
                }
                return self.next_url().map(ProxyInfo::from_url);
            }
            Some(restored) => return Some(restored),
            None => {}
        }
        if matches!(self.urls, Urls::AsyncFunction(_)) {
            tracing::error!(
                "A ProxyConfiguration with an async new-URL function gives its proxies through new_proxy_info_async"
            );
        }
        self.next_url().map(ProxyInfo::from_url)
    }

    fn new_proxy_info_async(&self, restored: Option<ProxyInfo>) -> BoxFuture<'_, anyhow::Result<Option<ProxyInfo>>> {
        Box::pin(async move {
            match restored {
                Some(restored) if restored.password.is_none() => {
                    if let Some(url) = self.find_proxy_url(&restored.url) {
                        return Ok(Some(ProxyInfo::from_url(url)));
                    }
                }
                Some(restored) => return Ok(Some(restored)),
                None => {}
            }
            Ok(self.new_url().await?.map(ProxyInfo::from_url))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_robin() {
        let config = ProxyConfiguration::new(["http://user:pass@p1:8000", "http://p2:8000"]).unwrap();
        let first = config.new_proxy_info(None).unwrap();
        assert_eq!(
            (first.hostname.as_str(), first.username.as_str(), first.password.as_deref().unwrap()),
            ("p1", "user", "pass")
        );
        assert_eq!(config.new_proxy_info(None).unwrap().hostname, "p2");
        assert_eq!(config.new_proxy_info(None).unwrap().hostname, "p1");
        assert!(ProxyConfiguration::new(["ftp://p"]).is_err());
    }

    /// The credentials are percent-decoded, as `decodeURIComponent` does in `newProxyInfo` (`+` is
    /// not a space). An escape that does not decode to UTF-8 is kept as it is.
    #[test]
    fn credentials_are_percent_decoded() {
        let info = ProxyInfo::from_url(Url::parse("http://us%40er+1:p%3Ass%20w@p1:8000").unwrap());
        assert_eq!((info.username.as_str(), info.password.as_deref().unwrap()), ("us@er+1", "p:ss w"));
        let info = ProxyInfo::from_url(Url::parse("http://groups-ž:%FF@p1:8000").unwrap());
        assert_eq!((info.username.as_str(), info.password.as_deref().unwrap()), ("groups-ž", "%FF"));
    }

    /// `null` entries rotate like URLs and mean "no proxy" (`proxyUrls: [url, null]` in JS).
    #[test]
    fn null_entries_connect_directly() {
        let config = ProxyConfiguration::new([Some("http://p1:8000"), None]).unwrap();
        assert_eq!(config.new_proxy_info(None).unwrap().hostname, "p1");
        assert!(config.new_proxy_info(None).is_none());
        assert_eq!(config.new_proxy_info(None).unwrap().hostname, "p1");
    }

    #[test]
    fn an_empty_list_is_rejected() {
        assert!(matches!(ProxyConfiguration::new(Vec::<String>::new()), Err(ProxyConfigurationError::Empty)));
    }

    #[tokio::test]
    async fn new_url_function_gives_each_proxy() {
        let calls = AtomicUsize::new(0);
        let config = ProxyConfiguration::with_new_url_function(move || {
            let n = calls.fetch_add(1, Ordering::Relaxed);
            n.is_multiple_of(2).then(|| Url::parse(&format!("http://p{n}:8000")).unwrap())
        });
        assert_eq!(config.new_proxy_info(None).unwrap().hostname, "p0");
        assert!(config.new_proxy_info(None).is_none(), "None means no proxy");
        assert_eq!(config.new_url().await.unwrap().unwrap().host_str(), Some("p2"));
    }

    #[tokio::test]
    async fn an_async_new_url_function_is_awaited_and_checked() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let config = ProxyConfiguration::with_async_new_url_function(move || {
            let n = counter.fetch_add(1, Ordering::Relaxed);
            async move {
                tokio::task::yield_now().await;
                match n {
                    0 => Ok(Some("http://user:pass@p0:8000".to_owned())),
                    1 => Ok(None),
                    2 => Ok(Some("not a url".to_owned())),
                    _ => anyhow::bail!("the proxy service is down"),
                }
            }
        });
        let first = config.new_proxy_info_async(None).await.unwrap().unwrap();
        assert_eq!((first.hostname.as_str(), first.username.as_str()), ("p0", "user"));
        assert!(config.new_proxy_info_async(None).await.unwrap().is_none(), "None means no proxy");
        let invalid = config.new_proxy_info_async(None).await.unwrap_err().to_string();
        assert!(invalid.starts_with("The provided newUrlFunction did not return a valid URL.\nCause: "), "{invalid}");
        assert_eq!(config.new_url().await.unwrap_err().to_string(), "the proxy service is down");
        assert_eq!(calls.load(Ordering::Relaxed), 4);
    }

    /// The URLs of a `ProxyConfiguration` are shared by many sessions: the crawler must not drop
    /// their clients after an attempt.
    #[test]
    fn configured_proxies_are_not_session_specific() {
        let config = ProxyConfiguration::new(["http://p1:8000"]).unwrap();
        let info = config.new_proxy_info(None).unwrap();
        assert!(!info.session_specific);
        assert!(!info.ignore_tls_errors);
    }
}
