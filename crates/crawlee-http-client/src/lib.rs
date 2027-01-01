//! Pluggable HTTP client for crawlee-rs.
//!
//! [`HttpClient`] is what crawlers talk to. Implementations only have to provide a single-hop
//! [`Transport`]; [`RedirectingClient`] layers the behavior shared by every client on top of it:
//! the redirect loop, session cookies and the overall timeout, ported from `BaseHttpClient` of
//! Crawlee for JS.
//!
//! Bodies are [`Bytes`] from the socket to the crawler, so they are never copied. An
//! [`HttpResponse`] hands the status and headers over before the body is read (like a `fetch`
//! `Response`), so a crawler can reject a response without downloading it.

pub mod cookies;
pub mod fingerprint;
#[cfg(feature = "reqwest")]
pub mod reqwest_transport;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use http::header::{
    AUTHORIZATION, CONTENT_ENCODING, CONTENT_LANGUAGE, CONTENT_LENGTH, CONTENT_LOCATION, CONTENT_TYPE, COOKIE,
    LOCATION, PROXY_AUTHORIZATION, SET_COOKIE,
};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use url::Url;

pub use crate::cookies::{CookieJar, MemoryCookieJar, cookies_from_response, merge_cookies, set_cookie_string};
pub use crate::fingerprint::{FingerprintBrowser, FingerprintDevice, FingerprintPlatform, SessionFingerprint};
#[cfg(feature = "reqwest")]
pub use crate::reqwest_transport::ReqwestTransport;
pub use cookie_store::RawCookie;

/// Maximum number of redirects followed, as in Crawlee for JS.
pub const MAX_REDIRECTS: usize = 10;

/// An outgoing request.
#[derive(Clone, Debug)]
pub struct HttpRequest {
    pub method: Method,
    pub url: Url,
    pub headers: HeaderMap,
    pub body: Option<Bytes>,
}

impl HttpRequest {
    pub fn get(url: Url) -> Self {
        HttpRequest { method: Method::GET, url, headers: HeaderMap::new(), body: None }
    }
}

/// A source of body chunks, such as a socket.
#[async_trait]
pub trait BodyStream: Send {
    /// The next chunk, or `None` at the end of the body.
    async fn next_chunk(&mut self) -> Result<Option<Bytes>, HttpClientError>;
}

enum BodySource {
    Bytes(Option<Bytes>),
    Stream(Box<dyn BodyStream>),
}

/// The body of an [`HttpResponse`], read on demand.
pub struct ResponseBody {
    source: BodySource,
    /// The exact length, when known (`Content-Length` of a body that is not decompressed).
    exact_len: Option<u64>,
    deadline: Option<(tokio::time::Instant, Duration)>,
}

impl std::fmt::Debug for ResponseBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResponseBody").field("exact_len", &self.exact_len).finish_non_exhaustive()
    }
}

/// The buffer a body of `exact_len` bytes is read into: preallocated when the length is known.
fn body_buffer(exact_len: Option<u64>) -> BytesMut {
    match exact_len.and_then(|len| usize::try_from(len).ok()) {
        Some(len) => BytesMut::with_capacity(len),
        None => BytesMut::new(),
    }
}

impl ResponseBody {
    /// A body that is already in memory.
    pub fn from_bytes(bytes: Bytes) -> Self {
        let exact_len = Some(bytes.len() as u64);
        ResponseBody { source: BodySource::Bytes(Some(bytes)), exact_len, deadline: None }
    }

    /// A body read from `stream`. `exact_len` is its length when known in advance.
    pub fn from_stream(stream: impl BodyStream + 'static, exact_len: Option<u64>) -> Self {
        ResponseBody { source: BodySource::Stream(Box::new(stream)), exact_len, deadline: None }
    }

    /// The exact length of the body, when known in advance.
    pub fn exact_len(&self) -> Option<u64> {
        self.exact_len
    }

    /// Reading after `deadline` fails with [`HttpClientError::Timeout`] of `timeout`.
    pub fn set_deadline(&mut self, deadline: tokio::time::Instant, timeout: Duration) {
        self.deadline = Some((deadline, timeout));
    }

    /// The next chunk of the body, or `None` at its end.
    pub async fn chunk(&mut self) -> Result<Option<Bytes>, HttpClientError> {
        match &mut self.source {
            BodySource::Bytes(bytes) => Ok(bytes.take()),
            BodySource::Stream(stream) => match self.deadline {
                Some((deadline, timeout)) => tokio::time::timeout_at(deadline, stream.next_chunk())
                    .await
                    .map_err(|_| HttpClientError::Timeout(timeout))?,
                None => stream.next_chunk().await,
            },
        }
    }

    /// The whole body. A body of a single chunk is not copied.
    pub async fn bytes(mut self) -> Result<Bytes, HttpClientError> {
        let Some(first) = self.chunk().await? else {
            return Ok(Bytes::new());
        };
        let Some(second) = self.chunk().await? else {
            return Ok(first);
        };
        let mut buffer = body_buffer(self.exact_len);
        buffer.extend_from_slice(&first);
        buffer.extend_from_slice(&second);
        while let Some(chunk) = self.chunk().await? {
            buffer.extend_from_slice(&chunk);
        }
        Ok(buffer.freeze())
    }
}

impl Default for ResponseBody {
    /// An empty body.
    fn default() -> Self {
        ResponseBody::from_bytes(Bytes::new())
    }
}

impl From<Bytes> for ResponseBody {
    fn from(bytes: Bytes) -> Self {
        ResponseBody::from_bytes(bytes)
    }
}

impl From<Vec<u8>> for ResponseBody {
    fn from(bytes: Vec<u8>) -> Self {
        ResponseBody::from_bytes(bytes.into())
    }
}

impl From<String> for ResponseBody {
    fn from(text: String) -> Self {
        ResponseBody::from_bytes(text.into())
    }
}

impl From<&'static str> for ResponseBody {
    fn from(text: &'static str) -> Self {
        ResponseBody::from_bytes(Bytes::from_static(text.as_bytes()))
    }
}

/// A response whose body has not been read yet (a `fetch` `Response`): the status and headers
/// arrived, and the body is read on demand ([`bytes`](Self::bytes), [`text`](Self::text),
/// [`json`](Self::json)). Dropping it without reading the body aborts the download.
#[derive(Debug)]
pub struct HttpResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    /// The URL the response came from, after redirects.
    pub url: Url,
    pub body: ResponseBody,
}

impl HttpResponse {
    /// A response with a body that is already in memory.
    pub fn from_bytes(status: StatusCode, headers: HeaderMap, url: Url, body: impl Into<Bytes>) -> Self {
        HttpResponse { status, headers, url, body: body.into().into() }
    }

    pub fn header(&self, name: impl http::header::AsHeaderName) -> Option<&str> {
        self.headers.get(name).and_then(|value| value.to_str().ok())
    }

    /// Reads the body (`arrayBuffer()`).
    pub async fn bytes(self) -> Result<Bytes, HttpClientError> {
        self.body.bytes().await
    }

    /// Reads the body as UTF-8 text, invalid sequences replaced and a byte order mark dropped,
    /// as `text()` of a `fetch` `Response` decodes it whatever the `Content-Type` says.
    pub async fn text(self) -> Result<String, HttpClientError> {
        let bytes = self.bytes().await?;
        let bytes = bytes.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(&bytes);
        Ok(String::from_utf8_lossy(bytes).into_owned())
    }

    /// Reads the body as JSON into `T` (`json()`). A body that is not valid JSON for `T` fails
    /// with [`HttpClientError::Json`].
    pub async fn json<T: serde::de::DeserializeOwned>(self) -> Result<T, HttpClientError> {
        let bytes = self.bytes().await?;
        let bytes = bytes.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(&bytes);
        serde_json::from_slice(bytes).map_err(|err| HttpClientError::Json(err.to_string()))
    }
}

/// What a client does with a redirect response (the `redirect` mode of a `fetch` request).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RedirectMode {
    /// Follow it, up to the redirect limit.
    #[default]
    Follow,
    /// Return the redirect response as it is, with its status, headers and body.
    Manual,
    /// Fail with [`HttpClientError::UnexpectedRedirect`].
    Error,
}

/// Per-request options.
#[derive(Clone, Debug, Default)]
pub struct SendOptions {
    /// What to do with a redirect response; followed by default.
    pub redirect: RedirectMode,
    pub proxy_url: Option<Url>,
    /// Cookies are read from and written to this jar. Without one, cookies still flow across
    /// redirects within the request, in a fresh [`MemoryCookieJar`].
    pub cookie_jar: Option<Arc<dyn CookieJar>>,
    /// Timeout for the whole request, redirects and body included.
    pub timeout: Option<Duration>,
    /// The caller ends the exchange itself, by dropping it when a deadline of its own passes (an
    /// abort `signal` in JS). As with a `timeout`, a transport then drops a default timeout of its
    /// own (impit's 30 s), which it keeps otherwise.
    pub has_deadline: bool,
    pub ignore_tls_errors: bool,
    /// The fingerprint of the session the request is sent for. Clients that impersonate browsers
    /// use it; others ignore it.
    pub fingerprint: Option<Arc<SessionFingerprint>>,
}

/// Options a [`Transport`] receives for one hop.
#[derive(Clone, Debug, Default)]
pub struct TransportOptions {
    pub proxy_url: Option<Url>,
    pub ignore_tls_errors: bool,
    /// The jar the request's cookies come from and its response's cookies go to: the
    /// [`SendOptions::cookie_jar`], or the fresh one used without it. [`RedirectingClient`] has
    /// already set the `Cookie` header from it and stores the `Set-Cookie` headers into it; a
    /// transport may use it for more (the `cookieJar` that `fetch` of a JS client gets).
    pub cookie_jar: Option<Arc<dyn CookieJar>>,
    /// See [`SendOptions::fingerprint`].
    pub fingerprint: Option<Arc<SessionFingerprint>>,
    /// Whether the exchange has a deadline (a [`SendOptions::timeout`], or
    /// [`SendOptions::has_deadline`]), which is not the transport's to enforce. A transport with a
    /// default timeout of its own drops it when there is one, and keeps it otherwise.
    pub has_deadline: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum HttpClientError {
    #[error("Request timed out after {} seconds.", .0.as_secs_f64())]
    Timeout(Duration),
    #[error("Too many redirects ({max}) while requesting {url}")]
    TooManyRedirects { max: usize, url: Url },
    #[error("Invalid redirect location '{location}' from {url}")]
    InvalidRedirect { location: String, url: Url },
    /// A redirect with [`RedirectMode::Error`].
    #[error("Unexpected redirect while requesting {0}")]
    UnexpectedRedirect(Url),
    /// The request, or a redirect, goes to another scheme than `http` or `https`.
    #[error("Invalid request URL '{0}': unsupported URL scheme (only http and https are allowed).")]
    UnsupportedScheme(Url),
    #[error("Proxy error: {0}")]
    Proxy(String),
    #[error("Connection error: {0}")]
    Connect(String),
    /// The connection was refused or reset (Node's `ECONNREFUSED` and `ECONNRESET`), without a
    /// proxy. The crawler retires the session for these, as for proxy errors.
    #[error("Connection error: {0}")]
    ConnectionRefusedOrReset(String),
    /// [`HttpResponse::json`] of a body that is not valid JSON of the expected shape.
    #[error("Invalid JSON in the response body: {0}")]
    Json(String),
    #[error("{0}")]
    Other(String),
}

impl HttpClientError {
    /// Errors caused by the proxy (the crawler blames the session for these).
    pub fn is_proxy_error(&self) -> bool {
        matches!(self, HttpClientError::Proxy(_))
    }
}

/// An HTTP client usable by crawlers (`BaseHttpClient` of Crawlee for JS).
#[async_trait]
pub trait HttpClient: Send + Sync {
    /// Sends `request` and returns once the response headers arrived (`sendRequest`); the body is
    /// read from the response, within the same timeout.
    async fn send_request(&self, request: HttpRequest, options: &SendOptions) -> Result<HttpResponse, HttpClientError>;

    /// Nothing sends through this proxy anymore (the attempt that had it as its own ended): what
    /// is kept for it, such as its clients and connections, can go. Clients that keep nothing per
    /// proxy ignore it.
    fn release_proxy(&self, _proxy_url: &Url) {}
}

/// A single request/response exchange, without following redirects or handling cookies (`fetch`
/// of a JS client).
#[async_trait]
pub trait Transport: Send + Sync {
    /// Sends `request` and returns once the response headers arrived, with the body unread.
    async fn fetch(&self, request: HttpRequest, options: &TransportOptions) -> Result<HttpResponse, HttpClientError>;

    /// See [`HttpClient::release_proxy`].
    fn release_proxy(&self, _proxy_url: &Url) {}
}

/// The redirect and cookie logic of Crawlee's `BaseHttpClient`, over any [`Transport`].
#[derive(Clone, Debug)]
pub struct RedirectingClient<T> {
    transport: T,
}

impl<T: Transport> RedirectingClient<T> {
    pub fn new(transport: T) -> Self {
        RedirectingClient { transport }
    }

    pub fn transport(&self) -> &T {
        &self.transport
    }

    async fn send_inner(&self, initial: HttpRequest, options: &SendOptions) -> Result<HttpResponse, HttpClientError> {
        let jar: Arc<dyn CookieJar> = options.cookie_jar.clone().unwrap_or_else(|| Arc::new(MemoryCookieJar::new()));
        let transport_options = TransportOptions {
            proxy_url: options.proxy_url.clone(),
            ignore_tls_errors: options.ignore_tls_errors,
            cookie_jar: Some(jar.clone()),
            fingerprint: options.fingerprint.clone(),
            has_deadline: options.timeout.is_some() || options.has_deadline,
        };

        let mut current = initial;
        let mut redirects = 0;

        loop {
            if !matches!(current.url.scheme(), "http" | "https") {
                return Err(HttpClientError::UnsupportedScheme(current.url));
            }
            let mut hop = current.clone();
            apply_cookies(&mut hop, jar.as_ref()).await;

            let response = self.transport.fetch(hop, &transport_options).await?;
            set_cookies(&response.headers, &response.url, jar.as_ref()).await;

            let location =
                response.headers.get(LOCATION).filter(|_| response.status.is_redirection()).map(decode_header);
            let Some(location) = location.filter(|location| !location.is_empty()) else {
                return Ok(response);
            };
            if options.redirect == RedirectMode::Manual {
                return Ok(response);
            }
            drain_redirect_body(response.body).await;
            if options.redirect == RedirectMode::Error {
                return Err(HttpClientError::UnexpectedRedirect(current.url));
            }

            if redirects >= MAX_REDIRECTS {
                return Err(HttpClientError::TooManyRedirects { max: MAX_REDIRECTS, url: current.url });
            }
            let next_url = response.url.join(&location).map_err(|_| HttpClientError::InvalidRedirect {
                location: location.clone(),
                url: response.url.clone(),
            })?;

            // As the fetch spec says, a 303 keeps GET and HEAD.
            let switch_to_get = (response.status == StatusCode::SEE_OTHER && current.method != Method::HEAD)
                || (matches!(response.status, StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND)
                    && current.method == Method::POST);

            let mut next = current.clone();
            if switch_to_get {
                // A GET that stays one keeps its headers; a rewrite drops the body and its headers.
                if next.method != Method::GET {
                    for header in [CONTENT_ENCODING, CONTENT_LANGUAGE, CONTENT_LOCATION, CONTENT_TYPE, CONTENT_LENGTH] {
                        next.headers.remove(header);
                    }
                }
                next.method = Method::GET;
                next.body = None;
            }
            // Like `fetch`, do not forward credentials to another origin.
            if next_url.origin() != current.url.origin() {
                for header in [AUTHORIZATION, PROXY_AUTHORIZATION, COOKIE] {
                    next.headers.remove(header);
                }
            }
            next.url = next_url;

            current = next;
            redirects += 1;
        }
    }
}

/// The text of a header value: UTF-8, or else Latin-1.
fn decode_header(value: &HeaderValue) -> String {
    let bytes = value.as_bytes();
    std::str::from_utf8(bytes).map_or_else(|_| bytes.iter().copied().map(char::from).collect(), str::to_owned)
}

/// Reads a small redirect body, so that its connection can be reused; a larger one, or one that
/// does not arrive at once, is dropped and its connection closed.
async fn drain_redirect_body(mut body: ResponseBody) {
    const MAX_DRAINED: usize = 64 * 1024;
    const MAX_WAIT: Duration = Duration::from_millis(100);
    if body.exact_len().is_some_and(|len| len > MAX_DRAINED as u64) {
        return;
    }
    let drain = async {
        let mut read = 0;
        while let Ok(Some(chunk)) = body.chunk().await {
            read += chunk.len();
            if read > MAX_DRAINED {
                return;
            }
        }
    };
    let _ = tokio::time::timeout(MAX_WAIT, drain).await;
}

/// Sets the `Cookie` header from the jar, merged with any explicit `Cookie` header of the request,
/// whose cookies win on name clashes without being stored in the jar (`#applyCookies`).
async fn apply_cookies(request: &mut HttpRequest, jar: &dyn CookieJar) {
    let explicit = request.headers.get(COOKIE).map(decode_header).unwrap_or_default();
    let header = async {
        if explicit.is_empty() {
            return jar.get_cookie_string(&request.url).await;
        }
        // A copy, so that the header's cookies are not kept in the session.
        let merged = jar.clone_jar().await?;
        // The jar would refuse cookies with a `__Host-` or `__Secure-` prefix, as they have no
        // attributes here.
        let (prefixed, others): (Vec<&str>, Vec<&str>) =
            cookies::split_cookie_header(&explicit).partition(|pair| cookies::is_prefixed_pair(pair));
        for pair in others {
            merged.set_cookie(pair, &request.url).await?;
        }
        Ok(cookies::set_pairs(&merged.get_cookie_string(&request.url).await?, &prefixed))
    }
    .await;
    match header {
        Ok(header) if !header.is_empty() => {
            if let Ok(header) = HeaderValue::from_bytes(header.as_bytes()) {
                request.headers.insert(COOKIE, header);
            }
        }
        Ok(_) => {}
        Err(error) => tracing::warn!("Failed to get cookies for URL \"{}\": {error}", request.url),
    }
}

/// Stores the `Set-Cookie` headers of a response in the jar (`#setCookies`).
async fn set_cookies(headers: &HeaderMap, url: &Url, jar: &dyn CookieJar) {
    for header in headers.get_all(SET_COOKIE) {
        if let Err(error) = jar.set_cookie(&decode_header(header), url).await {
            tracing::warn!("Failed to set cookie for URL \"{url}\": {error}");
        }
    }
}

#[async_trait]
impl<T: Transport> HttpClient for RedirectingClient<T> {
    async fn send_request(&self, request: HttpRequest, options: &SendOptions) -> Result<HttpResponse, HttpClientError> {
        let Some(timeout) = options.timeout else {
            return self.send_inner(request, options).await;
        };
        // One deadline for the headers (redirects included) and the body.
        let deadline = tokio::time::Instant::now() + timeout;
        let mut response = tokio::time::timeout_at(deadline, self.send_inner(request, options))
            .await
            .map_err(|_| HttpClientError::Timeout(timeout))??;
        response.body.set_deadline(deadline, timeout);
        Ok(response)
    }

    fn release_proxy(&self, proxy_url: &Url) {
        self.transport.release_proxy(proxy_url);
    }
}

#[async_trait]
impl<C: HttpClient + ?Sized> HttpClient for Arc<C> {
    async fn send_request(&self, request: HttpRequest, options: &SendOptions) -> Result<HttpResponse, HttpClientError> {
        (**self).send_request(request, options).await
    }

    fn release_proxy(&self, proxy_url: &Url) {
        (**self).release_proxy(proxy_url);
    }
}

/// The default client: [`ReqwestTransport`] behind the shared redirect and cookie logic.
#[cfg(feature = "reqwest")]
pub fn default_client() -> Arc<dyn HttpClient> {
    Arc::new(RedirectingClient::new(ReqwestTransport::new()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;

    type ScriptedResponse = (u16, Vec<(&'static str, &'static str)>);

    /// A header value given as UTF-8, or as Latin-1 after `latin1:`.
    fn header_value(value: &str) -> HeaderValue {
        match value.strip_prefix("latin1:") {
            Some(value) => HeaderValue::from_bytes(&value.chars().map(|c| c as u8).collect::<Vec<_>>()).unwrap(),
            None => HeaderValue::from_bytes(value.as_bytes()).unwrap(),
        }
    }

    /// Serves scripted responses and records what it was asked for.
    #[derive(Default)]
    struct Scripted {
        responses: Mutex<Vec<ScriptedResponse>>,
        seen: Mutex<Vec<HttpRequest>>,
    }

    #[async_trait]
    impl Transport for Scripted {
        async fn fetch(&self, request: HttpRequest, _: &TransportOptions) -> Result<HttpResponse, HttpClientError> {
            let (status, headers) = self.responses.lock().remove(0);
            let mut map = HeaderMap::new();
            for (name, value) in headers {
                map.append(http::HeaderName::from_static(name), header_value(value));
            }
            let url = request.url.clone();
            self.seen.lock().push(request);
            Ok(HttpResponse::from_bytes(StatusCode::from_u16(status).unwrap(), map, url, Bytes::new()))
        }
    }

    #[tokio::test]
    async fn follows_redirects_with_cookies_and_method_rewrites() {
        let transport = Scripted::default();
        *transport.responses.lock() = vec![
            (302, vec![("location", "/next"), ("set-cookie", "sid=1; Path=/")]),
            (301, vec![("location", "https://other.dev/final")]),
            (200, vec![]),
        ];
        let client = RedirectingClient::new(transport);

        let mut request = HttpRequest::get(Url::parse("https://example.com/start").unwrap());
        request.method = Method::POST;
        request.body = Some(Bytes::from_static(b"q=1"));
        request.headers.insert(AUTHORIZATION, HeaderValue::from_static("secret"));

        let jar = Arc::new(MemoryCookieJar::new());
        let response = client
            .send_request(request, &SendOptions { cookie_jar: Some(jar.clone()), ..Default::default() })
            .await
            .unwrap();

        assert_eq!(response.url.as_str(), "https://other.dev/final");

        let seen = client.transport().seen.lock();
        assert_eq!(seen[1].method, Method::GET, "302 after POST becomes GET");
        assert!(seen[1].body.is_none());
        assert_eq!(seen[1].headers.get(COOKIE).unwrap(), "sid=1");
        assert_eq!(seen[1].headers.get(AUTHORIZATION).unwrap(), "secret", "same origin keeps credentials");
        assert!(seen[2].headers.get(AUTHORIZATION).is_none(), "cross-origin drops credentials");
        assert!(seen[2].headers.get(COOKIE).is_none());
        assert_eq!(jar.cookie_header(&Url::parse("https://example.com/").unwrap()).as_deref(), Some("sid=1"));
    }

    /// Only methods other than GET and HEAD become GET on a 303, as the fetch spec says.
    #[tokio::test]
    async fn a_303_keeps_head_and_turns_other_methods_into_get() {
        for (method, expected) in
            [(Method::HEAD, Method::HEAD), (Method::POST, Method::GET), (Method::PUT, Method::GET)]
        {
            let transport = Scripted::default();
            *transport.responses.lock() = vec![(303, vec![("location", "/next")]), (200, vec![])];
            let client = RedirectingClient::new(transport);
            let mut request = HttpRequest::get(Url::parse("https://example.com/start").unwrap());
            request.method = method.clone();
            client.send_request(request, &SendOptions::default()).await.unwrap();
            assert_eq!(client.transport().seen.lock()[1].method, expected, "{method} after a 303");
        }
    }

    /// The headers of a body go with it once a redirect turns the request into a GET (crawlee#4601),
    /// for the redirects after it too; a redirect that keeps the method keeps them.
    #[tokio::test]
    async fn a_rewrite_to_get_drops_the_headers_of_the_body() {
        for (statuses, kept) in [(&[302][..], false), (&[307], true), (&[302, 307], false)] {
            let transport = Scripted::default();
            *transport.responses.lock() =
                statuses.iter().map(|status| (*status, vec![("location", "/next")])).chain([(200, vec![])]).collect();
            let client = RedirectingClient::new(transport);
            let mut request = HttpRequest::get(Url::parse("https://example.com/start").unwrap());
            request.method = Method::POST;
            request.body = Some(Bytes::from_static(b"hello"));
            request.headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/x-crawlee-test"));
            request.headers.insert("x-other", HeaderValue::from_static("1"));
            client.send_request(request, &SendOptions::default()).await.unwrap();

            let seen = client.transport().seen.lock();
            let last = seen.last().unwrap();
            assert_eq!(last.headers.contains_key(CONTENT_TYPE), kept, "{statuses:?}");
            assert_eq!(last.body.is_some(), kept, "{statuses:?}");
            assert!(last.headers.contains_key("x-other"));
        }
    }

    /// A body that yields its chunks one by one, then waits forever.
    struct Chunks(Vec<&'static [u8]>);

    #[async_trait]
    impl BodyStream for Chunks {
        async fn next_chunk(&mut self) -> Result<Option<Bytes>, HttpClientError> {
            if self.0.is_empty() {
                std::future::pending::<()>().await;
            }
            Ok(Some(Bytes::from_static(self.0.remove(0))))
        }
    }

    #[test]
    fn a_known_length_preallocates_the_body() {
        assert_eq!(body_buffer(Some(4096)).capacity(), 4096);
        assert_eq!(body_buffer(None).capacity(), 0);
    }

    #[tokio::test]
    async fn deadlines_apply_when_reading() {
        let mut body = ResponseBody::from_stream(Chunks(vec![b"abc", b"def"]), None);
        let timeout = Duration::from_millis(50);
        body.set_deadline(tokio::time::Instant::now() + timeout, timeout);
        assert_eq!(body.chunk().await.unwrap().unwrap(), "abc");
        assert_eq!(body.chunk().await.unwrap().unwrap(), "def");
        assert!(matches!(body.chunk().await, Err(HttpClientError::Timeout(t)) if t == timeout));
    }

    #[tokio::test]
    async fn bodies_read_as_text_or_json() {
        let response = |body: &'static [u8]| {
            HttpResponse::from_bytes(StatusCode::OK, HeaderMap::new(), Url::parse("https://a.test/").unwrap(), body)
        };
        assert_eq!(response(b"\xEF\xBB\xBFh\xFFi").text().await.unwrap(), "h\u{FFFD}i", "as `text()` decodes");
        let value: serde_json::Value = response(b"{\"a\": [1]}").json().await.unwrap();
        assert_eq!(value, serde_json::json!({ "a": [1] }));
        let err = response(b"<html>").json::<serde_json::Value>().await.unwrap_err();
        assert!(matches!(err, HttpClientError::Json(_)), "{err}");
    }

    #[tokio::test]
    async fn stops_after_too_many_redirects() {
        let transport = Scripted::default();
        *transport.responses.lock() = (0..=MAX_REDIRECTS).map(|_| (302, vec![("location", "/loop")])).collect();
        let client = RedirectingClient::new(transport);
        let err = client
            .send_request(HttpRequest::get(Url::parse("https://example.com/").unwrap()), &SendOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(err, HttpClientError::TooManyRedirects { max: MAX_REDIRECTS, .. }));
    }

    #[tokio::test]
    async fn the_redirect_mode_decides_what_a_redirect_does() {
        let start = Url::parse("https://example.com/start").unwrap();

        let transport = Scripted::default();
        *transport.responses.lock() = vec![(302, vec![("location", "/next")])];
        let client = RedirectingClient::new(transport);
        let options = SendOptions { redirect: RedirectMode::Manual, ..Default::default() };
        let response = client.send_request(HttpRequest::get(start.clone()), &options).await.unwrap();
        assert_eq!(response.status, StatusCode::FOUND, "manual: the redirect response itself");
        assert_eq!(response.headers.get(LOCATION).unwrap(), "/next");
        assert_eq!(client.transport().seen.lock().len(), 1);

        let transport = Scripted::default();
        *transport.responses.lock() = vec![(302, vec![("location", "/next")])];
        let client = RedirectingClient::new(transport);
        let options = SendOptions { redirect: RedirectMode::Error, ..Default::default() };
        let err = client.send_request(HttpRequest::get(start.clone()), &options).await.unwrap_err();
        assert_eq!(err.to_string(), "Unexpected redirect while requesting https://example.com/start");
    }

    /// A redirect body that never ends and tells when it is dropped.
    struct EndlessBody(Arc<std::sync::atomic::AtomicBool>);

    #[async_trait]
    impl BodyStream for EndlessBody {
        async fn next_chunk(&mut self) -> Result<Option<Bytes>, HttpClientError> {
            Ok(Some(Bytes::from_static(b"<html><body>Moved <a href=\"/next\">here</a></body></html>")))
        }
    }

    impl Drop for EndlessBody {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// Answers with a redirect whose body never ends, then with a 200. Records whether the
    /// redirect body was released before the next request.
    #[derive(Default)]
    struct RedirectWithBody {
        released: Arc<std::sync::atomic::AtomicBool>,
        released_before_next: Mutex<Option<bool>>,
    }

    #[async_trait]
    impl Transport for RedirectWithBody {
        async fn fetch(&self, request: HttpRequest, _: &TransportOptions) -> Result<HttpResponse, HttpClientError> {
            let released = self.released.load(std::sync::atomic::Ordering::SeqCst);
            if request.url.path() == "/next" {
                *self.released_before_next.lock() = Some(released);
                return Ok(HttpResponse::from_bytes(StatusCode::OK, HeaderMap::new(), request.url, "done"));
            }
            let mut headers = HeaderMap::new();
            headers.insert(LOCATION, HeaderValue::from_static("/next"));
            Ok(HttpResponse {
                status: StatusCode::FOUND,
                headers,
                url: request.url,
                body: ResponseBody::from_stream(EndlessBody(self.released.clone()), None),
            })
        }
    }

    /// The body of a followed redirect is released before the next request (#4539); a redirect
    /// returned with [`RedirectMode::Manual`] keeps its body readable.
    #[tokio::test]
    async fn the_body_of_a_followed_redirect_is_released() {
        let start = Url::parse("https://example.com/start").unwrap();

        let client = RedirectingClient::new(RedirectWithBody::default());
        let response = client.send_request(HttpRequest::get(start.clone()), &SendOptions::default()).await.unwrap();
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(*client.transport().released_before_next.lock(), Some(true));

        let client = RedirectingClient::new(RedirectWithBody::default());
        let options = SendOptions { redirect: RedirectMode::Manual, ..Default::default() };
        let mut response = client.send_request(HttpRequest::get(start), &options).await.unwrap();
        assert_eq!(response.status, StatusCode::FOUND);
        assert!(!client.transport().released.load(std::sync::atomic::Ordering::SeqCst));
        let chunk = response.body.chunk().await.unwrap().unwrap();
        assert!(std::str::from_utf8(&chunk).unwrap().contains("Moved"));
    }

    #[tokio::test]
    async fn only_http_and_https_urls_are_requested() {
        let transport = Scripted::default();
        let client = RedirectingClient::new(transport);
        let err = client
            .send_request(HttpRequest::get(Url::parse("ftp://example.com/").unwrap()), &SendOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(err, HttpClientError::UnsupportedScheme(_)));

        let transport = Scripted::default();
        *transport.responses.lock() = vec![(302, vec![("location", "file:///etc/passwd")])];
        let client = RedirectingClient::new(transport);
        let err = client
            .send_request(HttpRequest::get(Url::parse("https://example.com/").unwrap()), &SendOptions::default())
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid request URL 'file:///etc/passwd': unsupported URL scheme (only http and https are allowed)."
        );
        assert_eq!(client.transport().seen.lock().len(), 1, "the redirect target is never fetched");
    }

    /// Sends one request for `https://example.com/start` and returns the response's status and
    /// the requests the transport saw.
    async fn send_scripted(responses: Vec<ScriptedResponse>, cookie: Option<&str>) -> (u16, Vec<HttpRequest>) {
        let transport = Scripted { responses: Mutex::new(responses), ..Default::default() };
        let client = RedirectingClient::new(transport);
        let mut request = HttpRequest::get(Url::parse("https://example.com/start").unwrap());
        if let Some(cookie) = cookie {
            request.headers.insert(COOKIE, header_value(cookie));
        }
        let response = client.send_request(request, &SendOptions::default()).await.unwrap();
        (response.status.as_u16(), client.transport().seen.lock().clone())
    }

    /// Header bytes that are not ASCII are read as UTF-8, or else as Latin-1.
    #[tokio::test]
    async fn non_ascii_locations_and_cookies_are_followed_and_kept() {
        for (location, cookie) in [("/é", "n=é; Path=/"), ("latin1:/é", "latin1:n=é; Path=/")] {
            let redirect = (302, vec![("location", location), ("set-cookie", "a=1; Path=/"), ("set-cookie", cookie)]);
            let (status, seen) = send_scripted(vec![redirect, (200, vec![])], Some("latin1:u=ü")).await;
            assert_eq!(status, 200);
            assert_eq!(seen[0].headers[COOKIE].as_bytes(), "u=ü".as_bytes());
            assert_eq!(seen[1].url.as_str(), "https://example.com/%C3%A9");
            assert_eq!(seen[1].headers[COOKIE].as_bytes(), "a=1; n=é; u=ü".as_bytes());
        }
    }

    #[tokio::test]
    async fn an_empty_location_is_no_redirect() {
        let (status, seen) = send_scripted(vec![(302, vec![("location", "")])], None).await;
        assert_eq!((status, seen.len()), (302, 1));
    }

    /// Cookies given in the request's `Cookie` header are sent whatever their name: the rules of
    /// the `__Host-` and `__Secure-` prefixes are for servers that set cookies.
    #[tokio::test]
    async fn explicit_cookies_with_a_prefix_are_sent() {
        let redirect =
            (302, vec![("location", "/"), ("set-cookie", "__Host-a=0; Secure; Path=/"), ("set-cookie", "b=2")]);
        let (_, seen) = send_scripted(vec![redirect, (200, vec![])], Some("__Host-a=1; __Secure-c=3; d=4")).await;
        assert_eq!(seen[0].headers[COOKIE], "d=4; __Host-a=1; __Secure-c=3");
        assert_eq!(seen[1].headers[COOKIE], "__Host-a=1; b=2; d=4; __Secure-c=3");
    }

    /// Answers with a redirect whose body stalls, then with a 200.
    struct StallingRedirect;

    #[async_trait]
    impl Transport for StallingRedirect {
        async fn fetch(&self, request: HttpRequest, _: &TransportOptions) -> Result<HttpResponse, HttpClientError> {
            let mut headers = HeaderMap::new();
            let status = if request.url.path() == "/next" {
                StatusCode::OK
            } else {
                headers.insert(LOCATION, HeaderValue::from_static("/next"));
                StatusCode::FOUND
            };
            let body = ResponseBody::from_stream(Chunks(vec![b"Moved"]), Some(50));
            Ok(HttpResponse { status, headers, url: request.url, body })
        }
    }

    #[tokio::test]
    async fn a_redirect_does_not_wait_for_a_body_that_stalls() {
        let client = RedirectingClient::new(StallingRedirect);
        let request = HttpRequest::get(Url::parse("https://example.com/").unwrap());
        let options = SendOptions::default();
        let response = tokio::time::timeout(Duration::from_secs(2), client.send_request(request, &options)).await;
        assert_eq!(response.expect("does not wait").unwrap().status, StatusCode::OK);
    }
}
