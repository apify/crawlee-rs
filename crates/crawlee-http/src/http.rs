//! [`HttpCrawler`]: fetches each request over HTTP and hands the response to the handler.

use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use serde::de::DeserializeOwned;
use tracing::Instrument as _;
use url::Url;

use crawlee_basic::telemetry::{self, RequestSpan};
use crawlee_basic::timeout::TimeoutWindow;
use crawlee_basic::{
    BasicContext, BasicCrawlerBuilder, ConcurrencyOptions, CrawlingContext, Middleware, NavigationSkippedError,
    RequestSkipped, StatusCodeOptions,
};
use crawlee_core::RequestState;
use crawlee_core::errors::{NonRetryableError, RequestThrottledError, SessionError};
use crawlee_http_client::{HttpClientError, HttpRequest, HttpResponse, SendOptions};
use crawlee_utils::{extract_charset_from_html_bytes, matches_enqueue_strategy};

use crate::body::Body;
use crate::charset::Charset;
use crate::html::{Document, Element, Selection};
use crate::inspect;

type HookFuture<T> = Pin<Box<dyn Future<Output = anyhow::Result<T>> + Send>>;

/// Called before the request is sent, with the crawling context (`preNavigationHooks`). It may
/// change what is sent through `ctx.request_mut()` (URL, method, headers, payload) and hands the
/// context on; an error fails the request.
pub type PreNavigationHook = Arc<dyn Fn(BasicContext) -> HookFuture<BasicContext> + Send + Sync>;
/// Called once the response headers arrived, before its body is read (`postNavigationHooks`). It
/// may replace the response, or reject it by returning an error. Responses of an unsupported
/// content type are rejected before the hooks.
pub type PostNavigationHook = Arc<dyn Fn(PostNavigationContext) -> HookFuture<PostNavigationContext> + Send + Sync>;

/// The context of a post-navigation hook (`CrawlingContextWithResponse`): the crawling context
/// and the response, whose body is not read yet. A hook may replace `response`, as returning
/// `{ response }` does in Crawlee for JS.
pub struct PostNavigationContext {
    context: BasicContext,
    pub response: HttpResponse,
}

impl std::fmt::Debug for PostNavigationContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostNavigationContext").field("response", &self.response).finish_non_exhaustive()
    }
}

impl Deref for PostNavigationContext {
    type Target = BasicContext;
    fn deref(&self) -> &BasicContext {
        &self.context
    }
}

impl DerefMut for PostNavigationContext {
    fn deref_mut(&mut self) -> &mut BasicContext {
        &mut self.context
    }
}

/// Elements of pages that block crawlers (`RETRY_CSS_SELECTORS`), checked with
/// [`CrawlerOptions::retry_on_blocked`](crawlee_basic::CrawlerOptions::retry_on_blocked).
pub const RETRY_CSS_SELECTORS: [&str; 5] = [
    r#"#turnstile-wrapper iframe[src^="https://challenges.cloudflare.com"]"#,
    // The AWS WAF challenge (a 202) and CAPTCHA (a 405). The container must be a child of
    // `<body>` and the script in `<head>`, so that regular pages of sites using the AWS WAF
    // integration do not match.
    r#"html:has(head > script[src*=".awswaf.com/"][src$="/challenge.js"]) > body > #challenge-container"#,
    r#"html:has(head > script[src*=".awswaf.com/"][src$="/captcha.js"]) > body > #captcha-container"#,
    r#"div#infoDiv0 a[href*="//www.google.com/policies/terms/"]"#,
    r#"iframe[src*="_Incapsula_Resource"]"#,
];

pub const MIME_HTML: &str = "text/html";
pub const MIME_XHTML: &str = "application/xhtml+xml";
pub const MIME_XML: &str = "application/xml";
pub const MIME_TEXT_XML: &str = "text/xml";
pub const MIME_JSON: &str = "application/json";

/// The MIME types a pipeline accepts, in the order they were added (a JS `Set`).
#[derive(Debug)]
struct MimeTypes(Vec<String>);

impl MimeTypes {
    fn contains(&self, mime: &str) -> bool {
        self.0.iter().any(|supported| supported == mime)
    }

    fn insert(&mut self, mime: String) {
        if !self.contains(&mime) {
            self.0.push(mime);
        }
    }
}

/// Settings of the HTTP pipeline, with the defaults of Crawlee for JS.
#[derive(Clone)]
pub struct HttpCrawlerOptions {
    /// Timeout of the navigation: the request, redirects and reading the body (30 s).
    pub navigation_timeout: Duration,
    /// MIME types accepted besides HTML, XHTML, XML and JSON. `*/*` accepts everything.
    pub additional_mime_types: Vec<String>,
    /// Decode every body with this encoding, whatever the response says.
    pub force_response_encoding: Option<Charset>,
    /// Encoding used when the response does not declare one.
    pub suggest_response_encoding: Option<Charset>,
    /// Store `Set-Cookie` of responses in the session.
    pub save_response_cookies: bool,
    /// Ignore TLS certificate errors (default `false`: certificates are verified, as in Crawlee
    /// for JS). A proxy whose `ignore_tls_errors` is set turns verification off for its requests.
    pub ignore_tls_errors: bool,
    pub pre_navigation_hooks: Vec<PreNavigationHook>,
    pub post_navigation_hooks: Vec<PostNavigationHook>,
}

impl Default for HttpCrawlerOptions {
    fn default() -> Self {
        HttpCrawlerOptions {
            navigation_timeout: Duration::from_secs(30),
            additional_mime_types: Vec::new(),
            force_response_encoding: None,
            suggest_response_encoding: None,
            save_response_cookies: true,
            ignore_tls_errors: false,
            pre_navigation_hooks: Vec::new(),
            post_navigation_hooks: Vec::new(),
        }
    }
}

impl std::fmt::Debug for HttpCrawlerOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpCrawlerOptions")
            .field("navigation_timeout", &self.navigation_timeout)
            .field("additional_mime_types", &self.additional_mime_types)
            .field("save_response_cookies", &self.save_response_cookies)
            .finish_non_exhaustive()
    }
}

impl HttpCrawlerOptions {
    /// Adds a [`PreNavigationHook`]. Hooks run in order, within the navigation timeout.
    ///
    /// ```no_run
    /// # use crawlee_http::HttpCrawlerOptions;
    /// let options = HttpCrawlerOptions::default().pre_navigation_hook(|mut ctx| async move {
    ///     ctx.request_mut().headers.insert("Custom-Header".into(), "value".into());
    ///     Ok(ctx)
    /// });
    /// ```
    pub fn pre_navigation_hook<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(BasicContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<BasicContext>> + Send + 'static,
    {
        self.pre_navigation_hooks.push(Arc::new(move |ctx| Box::pin(hook(ctx))));
        self
    }

    /// Adds a [`PostNavigationHook`]. Hooks run in order, within the navigation timeout.
    ///
    /// ```no_run
    /// # use crawlee_http::HttpCrawlerOptions;
    /// let options = HttpCrawlerOptions::default().post_navigation_hook(|ctx| async move {
    ///     if ctx.response.header("x-challenge").is_some() {
    ///         anyhow::bail!("challenge page");
    ///     }
    ///     Ok(ctx)
    /// });
    /// ```
    pub fn post_navigation_hook<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(PostNavigationContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<PostNavigationContext>> + Send + 'static,
    {
        self.post_navigation_hooks.push(Arc::new(move |ctx| Box::pin(hook(ctx))));
        self
    }
}

/// The parsed `Content-Type` of a response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContentType {
    /// Lower-cased essence, e.g. `text/html`.
    pub mime: String,
    /// The `charset` parameter, if any.
    pub charset: Option<String>,
}

impl ContentType {
    /// The content type of a response (`parseContentTypeFromResponse`): from a valid
    /// `Content-Type` header, else from the extension of the URL's path, else
    /// `application/octet-stream` (RFC 7231, section 3.1.1.5). As `mime.contentType` does, a type
    /// guessed from the extension gets the charset `utf-8` when it is text.
    pub fn from_response(headers: &HeaderMap, url: &Url) -> ContentType {
        // Repeated headers are read joined by ", ", as the Fetch API joins them.
        let header = headers
            .get_all(http::header::CONTENT_TYPE)
            .iter()
            .map(|value| value.as_bytes().iter().map(|&byte| byte as char).collect::<String>())
            .collect::<Vec<_>>()
            .join(", ");
        if !header.is_empty() {
            let parsed = parse_content_type(&header);
            if is_type_valid(&parsed.mime) {
                return parsed;
            }
        }
        let extension = extname(url.path()).get(1..).unwrap_or_default().to_ascii_lowercase();
        let (mime, charset) = crate::mime_types::EXTENSIONS
            .binary_search_by(|(known, _, _)| (*known).cmp(extension.as_str()))
            .map(|index| {
                let (_, mime, charset) = crate::mime_types::EXTENSIONS[index];
                (mime, charset)
            })
            .unwrap_or(("application/octet-stream", Some("utf-8")));
        ContentType { mime: mime.to_owned(), charset: charset.map(str::to_owned) }
    }

    pub fn is_html_or_xml(&self) -> bool {
        matches!(self.mime.as_str(), MIME_HTML | MIME_XHTML | MIME_XML | MIME_TEXT_XML)
    }

    /// Whether the document is parsed in XML mode: any type that contains `xml`, XHTML included,
    /// as `CheerioCrawler` decides `xmlMode`.
    pub fn parses_as_xml(&self) -> bool {
        self.mime.contains("xml")
    }

    pub fn is_xml(&self) -> bool {
        self.mime.contains("xml") && self.mime != MIME_XHTML
    }

    pub fn is_json(&self) -> bool {
        self.mime == MIME_JSON || self.mime.ends_with("+json")
    }
}

fn is_ows(c: char) -> bool {
    c == ' ' || c == '\t'
}

fn is_token_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c)
}

/// A type as RFC 9110 allows it: two tokens around one `/` (`isTypeValid`).
fn is_type_valid(mime: &str) -> bool {
    match mime.split_once('/') {
        Some((kind, subtype)) => {
            !kind.is_empty() && !subtype.is_empty() && kind.chars().chain(subtype.chars()).all(is_token_char)
        }
        None => false,
    }
}

/// Parses a `Content-Type` header as the `content-type` package (v3) does: the type
/// lower-cased, unparsable parameters skipped, the first `charset` kept.
fn parse_content_type(header: &str) -> ContentType {
    let (kind, parameters) = match header.split_once(';') {
        Some((kind, parameters)) => (kind, Some(parameters)),
        None => (header, None),
    };
    let mime = kind.trim_matches(is_ows).to_lowercase();
    let charset = parameters.and_then(|parameters| {
        parse_parameters(&parameters.chars().collect::<Vec<_>>()).find(|(key, _)| key == "charset").map(|(_, v)| v)
    });
    // An empty one is none.
    let charset = charset.filter(|charset| !charset.is_empty());
    ContentType { mime, charset }
}

/// The `key=value` parameters after the type, in order: keys lower-cased, quoted values
/// unescaped, entries without `=` and unterminated quotes skipped.
fn parse_parameters(chars: &[char]) -> impl Iterator<Item = (String, String)> + '_ {
    let len = chars.len();
    let mut index = 0;
    std::iter::from_fn(move || {
        'parameter: while index < len {
            while index < len && is_ows(chars[index]) {
                index += 1;
            }
            let key_start = index;
            let mut key_whitespace = None;
            while index < len {
                match chars[index] {
                    ';' => {
                        index += 1;
                        continue 'parameter;
                    }
                    '=' => {
                        let key: String = chars[key_start..key_whitespace.unwrap_or(index)].iter().collect();
                        index += 1;
                        while index < len && is_ows(chars[index]) {
                            index += 1;
                        }
                        let value = if index < len && chars[index] == '"' {
                            index += 1;
                            let mut value = String::new();
                            loop {
                                match chars.get(index) {
                                    None => return None,
                                    Some('"') => break,
                                    Some('\\') if index + 1 < len => {
                                        value.push(chars[index + 1]);
                                        index += 2;
                                    }
                                    Some(&c) => {
                                        value.push(c);
                                        index += 1;
                                    }
                                }
                            }
                            // Whatever follows the closing quote, up to the next `;`, is dropped.
                            while index < len && chars[index] != ';' {
                                index += 1;
                            }
                            value
                        } else {
                            let value_start = index;
                            let mut value_whitespace = None;
                            while index < len && chars[index] != ';' {
                                if is_ows(chars[index]) {
                                    value_whitespace.get_or_insert(index);
                                } else {
                                    value_whitespace = None;
                                }
                                index += 1;
                            }
                            chars[value_start..value_whitespace.unwrap_or(index)].iter().collect()
                        };
                        index += 1;
                        return Some((key.to_lowercase(), value));
                    }
                    c => {
                        if is_ows(c) {
                            key_whitespace.get_or_insert(index);
                        } else {
                            key_whitespace = None;
                        }
                        index += 1;
                    }
                }
            }
        }
        None
    })
}

/// The extension of the last segment of `path`, dot included, as Node's `path.extname` gives it:
/// trailing slashes are ignored, and a leading dot (`.htaccess`) is no extension.
fn extname(path: &str) -> &str {
    let base = path.trim_end_matches('/');
    let base = &base[base.rfind('/').map_or(0, |slash| slash + 1)..];
    match base.rfind('.') {
        Some(0) | None => "",
        Some(_) if base == ".." => "",
        Some(dot) => &base[dot..],
    }
}

/// The context of [`HttpCrawler`]: the basic context plus the response.
pub struct HttpContext {
    basic: BasicContext,
    /// `None` when the request has `skip_navigation`.
    response: Option<Response>,
    /// The parsed document, once something asked for it.
    document: Arc<Mutex<Option<Document>>>,
}

/// The response the handler gets.
struct Response {
    status: StatusCode,
    headers: HeaderMap,
    url: Url,
    content_type: ContentType,
    body: Arc<Body>,
}

impl std::fmt::Debug for HttpContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("HttpContext");
        match &self.response {
            Some(response) => debug
                .field("url", &response.url.as_str())
                .field("status", &response.status)
                .field("content_type", &response.content_type),
            None => debug.field("navigation_skipped", &true),
        };
        debug.finish_non_exhaustive()
    }
}

impl Deref for HttpContext {
    type Target = BasicContext;
    fn deref(&self) -> &BasicContext {
        &self.basic
    }
}

impl DerefMut for HttpContext {
    fn deref_mut(&mut self) -> &mut BasicContext {
        &mut self.basic
    }
}

impl CrawlingContext for HttpContext {
    fn basic(&self) -> &BasicContext {
        &self.basic
    }
    fn basic_mut(&mut self) -> &mut BasicContext {
        &mut self.basic
    }
}

/// The members that need the response panic when the request has `skip_navigation`, as their
/// getters throw in Crawlee for JS; the crawler fails the request with a
/// [`NavigationSkippedError`], without retries. The fallible ones return that error.
impl HttpContext {
    /// The response, or the error of a skipped navigation.
    fn response(&self, member: &str) -> Result<&Response, NavigationSkippedError> {
        self.response.as_ref().ok_or_else(|| NavigationSkippedError::new(member))
    }

    #[track_caller]
    fn navigated(&self, member: &str) -> &Response {
        match &self.response {
            Some(response) => response,
            None => panic!("{}", NavigationSkippedError::new(member)),
        }
    }

    /// Whether the request was not fetched (`skip_navigation`): the handler has no response.
    pub(crate) fn is_navigation_skipped(&self) -> bool {
        self.response.is_none()
    }

    /// # Panics
    ///
    /// When the navigation was skipped (see the type's documentation), like the other members of
    /// the response.
    #[track_caller]
    pub fn status(&self) -> StatusCode {
        self.navigated("status").status
    }

    #[track_caller]
    pub fn headers(&self) -> &HeaderMap {
        &self.navigated("headers").headers
    }

    /// The URL the body came from, after redirects. `request.loaded_url` holds the URL of the
    /// response the navigation got, before the post-navigation hooks.
    #[track_caller]
    pub fn url(&self) -> &Url {
        &self.navigated("url").url
    }

    #[track_caller]
    pub fn content_type(&self) -> &ContentType {
        &self.navigated("content_type").content_type
    }

    /// The body: as received, except that a body other than HTML or XML in an encoding that is
    /// not one of Node's `Buffer` encodings (`windows-1250`, `shift_jis`, …) is transcoded to
    /// UTF-8, and its [content type](Self::content_type) says `utf8` then, as in JS.
    #[track_caller]
    pub fn body(&self) -> &Bytes {
        self.navigated("body").body.bytes()
    }

    #[track_caller]
    pub(crate) fn body_handle(&self) -> &Arc<Body> {
        &self.navigated("body_handle").body
    }

    /// The elements matching `selector`, handed to `f` on the blocking thread pool
    /// (`querySelectorAll`). Fails with "Selector '…' not found." when nothing matches.
    pub async fn query_selector_all<R, F>(&self, selector: &str, f: F) -> anyhow::Result<R>
    where
        F: for<'a> FnOnce(Selection<'a>) -> R + Send + 'static,
        R: Send + 'static,
    {
        self.query("query_selector_all", selector, f).await
    }

    /// The first element matching `selector`, handed to `f` (`querySelectorOne`). Fails like
    /// [`query_selector_all`](Self::query_selector_all) when nothing matches.
    pub async fn query_selector_one<R, F>(&self, selector: &str, f: F) -> anyhow::Result<R>
    where
        F: for<'a> FnOnce(Element<'a>) -> R + Send + 'static,
        R: Send + 'static,
    {
        self.query("query_selector_one", selector, |matches| f(matches.first().expect("not empty"))).await
    }

    /// Runs `f` with the parsed document (`parseWithCheerio`), on the blocking thread pool; with a
    /// `selector`, fails first unless an element matches it, as
    /// [`wait_for_selector`](Self::wait_for_selector). The document of an HTTP response does not
    /// change, so `timeout` is not waited for, as in JS; it is there for the same signature as
    /// the crawlers whose documents do change.
    pub async fn parse_with_document<R, F>(
        &self,
        selector: Option<&str>,
        timeout: Option<std::time::Duration>,
        f: F,
    ) -> anyhow::Result<R>
    where
        F: FnOnce(&Document) -> R + Send + 'static,
        R: Send + 'static,
    {
        let _ = timeout;
        if let Some(selector) = selector {
            self.query("parse_with_document", selector, |_| ()).await?;
        }
        self.with_document("parse_with_document", f).await
    }

    /// Fails unless an element matches `selector` (`waitForSelector`). The document of an HTTP
    /// response does not change, so there is nothing to wait for.
    pub async fn wait_for_selector(&self, selector: &str) -> anyhow::Result<()> {
        self.query("wait_for_selector", selector, |_| ()).await
    }

    async fn query<R, F>(&self, member: &'static str, selector: &str, f: F) -> anyhow::Result<R>
    where
        F: for<'a> FnOnce(Selection<'a>) -> R + Send + 'static,
        R: Send + 'static,
    {
        let selector = selector.to_owned();
        self.with_document(member, move |document| -> anyhow::Result<R> {
            let matches = document.select(&selector)?;
            if matches.is_empty() {
                anyhow::bail!("Selector '{selector}' not found.");
            }
            Ok(f(matches))
        })
        .await?
    }

    /// Runs `f` with the parsed document (parsed once, on the blocking thread pool). Fails with a
    /// [`NavigationSkippedError`] for `member` when there is no response.
    pub(crate) async fn with_document<R, F>(&self, member: &'static str, f: F) -> anyhow::Result<R>
    where
        F: FnOnce(&Document) -> R + Send + 'static,
        R: Send + 'static,
    {
        let response = self.response(member)?;
        let (body, xml) = (response.body.clone(), response.content_type.parses_as_xml());
        let slot = self.document.clone();
        Ok(tokio::task::spawn_blocking(move || crate::html::with_document(&body, xml, &slot, f)).await?)
    }

    /// The body decoded with the response's encoding. Valid UTF-8 is not copied.
    #[track_caller]
    pub fn text(&self) -> &str {
        self.navigated("text").body.text()
    }

    /// Makes error snapshots of this page save its body.
    pub(crate) fn save_body_in_error_snapshots(&self) {
        if let Some(response) = &self.response {
            let body = response.body.clone();
            self.basic.set_error_snapshot_html(move || body.text().to_owned());
        }
    }

    /// The body deserialized into `T` (no intermediate JSON tree), when the response is
    /// `application/json`; `None` for any other type, as the `json` getter of Crawlee for JS is
    /// `null` then. Use `serde_json::from_str(ctx.text())` to parse other types.
    pub fn json<T: DeserializeOwned>(&self) -> anyhow::Result<Option<T>> {
        let response = self.response("json")?;
        if response.content_type.mime != MIME_JSON {
            return Ok(None);
        }
        Ok(Some(crawlee_utils::js::from_json(response.body.text())?))
    }
}

/// The HTTP step of the pipeline: `BasicContext` in, `HttpContext` out.
#[derive(Clone, Debug)]
pub struct HttpPipeline {
    options: Arc<HttpCrawlerOptions>,
    supported_mime_types: Arc<MimeTypes>,
    /// Why the options are not valid, which fails the crawler's `build()`.
    invalid: Option<Arc<str>>,
}

impl HttpPipeline {
    /// The pipeline. An `additional_mime_types` entry that is not a valid type fails the
    /// crawler's `build()`, as the JS constructor throws; [`try_new`](Self::try_new) fails at once.
    pub fn new(options: HttpCrawlerOptions) -> Self {
        let mut supported =
            MimeTypes([MIME_HTML, MIME_TEXT_XML, MIME_XHTML, MIME_XML, MIME_JSON].map(str::to_owned).into());
        let mut invalid = None;
        for mime_type in &options.additional_mime_types {
            if mime_type == "*/*" {
                supported.insert(mime_type.clone());
                continue;
            }
            let parsed = parse_content_type(mime_type);
            if !is_type_valid(&parsed.mime) {
                invalid.get_or_insert_with(|| {
                    format!("Can not parse mime type {mime_type} from \"options.additionalMimeTypes\".").into()
                });
                continue;
            }
            supported.insert(parsed.mime);
        }
        if invalid.is_none() && options.force_response_encoding.is_some() && options.suggest_response_encoding.is_some()
        {
            tracing::warn!(
                "Both forceResponseEncoding and suggestResponseEncoding options are set. Using forceResponseEncoding."
            );
        }
        HttpPipeline { options: Arc::new(options), supported_mime_types: Arc::new(supported), invalid }
    }

    /// The pipeline, or an error for an `additional_mime_types` entry that is not a valid type.
    /// Each entry is parsed as a `Content-Type`, as in JS: `text/plain; charset=utf-8` adds
    /// `text/plain`.
    pub fn try_new(options: HttpCrawlerOptions) -> Result<Self, anyhow::Error> {
        let pipeline = Self::new(options);
        pipeline.validate_options()?;
        Ok(pipeline)
    }

    fn validate_options(&self) -> anyhow::Result<()> {
        match &self.invalid {
            Some(message) => Err(anyhow::anyhow!("{message}")),
            None => Ok(()),
        }
    }

    pub fn options(&self) -> &HttpCrawlerOptions {
        &self.options
    }

    fn build_request(&self, ctx: &BasicContext) -> anyhow::Result<HttpRequest> {
        let request = ctx.request();
        let url = Url::parse(&request.url)
            .map_err(|err| NonRetryableError::new(format!("Invalid URL '{}': {err}", request.url)))?;
        let method = Method::from_bytes(request.method.as_bytes())
            .map_err(|_| NonRetryableError::new(format!("Invalid HTTP method '{}'", request.method)))?;
        // A `cookie` and a `Cookie` header are merged into one, as JS does (`mergeCookies`).
        let merged_cookies = match (request.headers.get("cookie"), request.headers.get("Cookie")) {
            (Some(lower), Some(upper)) => {
                tracing::warn!(
                    "Encountered mixed casing for the cookie headers for request {} ({}). Their values will be merged.",
                    request.url,
                    request.id.as_deref().unwrap_or_default()
                );
                Some(crawlee_http_client::merge_cookies(&url, &[lower, upper]))
            }
            _ => None,
        };
        let mut headers = HeaderMap::with_capacity(request.headers.len());
        for (name, value) in &request.headers {
            if merged_cookies.is_some() && (name == "cookie" || name == "Cookie") {
                continue;
            }
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| NonRetryableError::new(format!("Invalid header name '{name}'")))?;
            let value = HeaderValue::from_bytes(value.as_bytes())
                .map_err(|_| NonRetryableError::new(format!("Invalid value of header '{name}'")))?;
            headers.append(name, value);
        }
        if let Some(cookies) = merged_cookies.filter(|cookies| !cookies.is_empty()) {
            let value = HeaderValue::from_bytes(cookies.as_bytes())
                .map_err(|_| NonRetryableError::new("Invalid value of header 'Cookie'".to_owned()))?;
            headers.insert(http::header::COOKIE, value);
        }
        // A body only with PATCH, POST and PUT, an empty one without a payload, as in JS.
        let body = matches!(method, Method::PATCH | Method::POST | Method::PUT)
            .then(|| Bytes::from(request.payload.clone().unwrap_or_default()));
        Ok(HttpRequest { method, url, headers, body })
    }

    /// The encoding the response declares, else the suggested one (`encodeResponse`). An encoding
    /// that does not exist fails the request.
    fn declared_encoding(&self, request_url: &str, content_type: &ContentType) -> anyhow::Result<Charset> {
        if let Some(forced) = self.options.force_response_encoding {
            return Ok(forced);
        }
        match content_type.charset.as_deref() {
            Some(charset) => Charset::for_label(charset).ok_or_else(|| {
                anyhow::anyhow!("Resource {request_url} served with unsupported charset/encoding: {charset}")
            }),
            None => Ok(self.options.suggest_response_encoding.unwrap_or_default()),
        }
    }

    /// The encoding of the body (`parseResponse`): an HTML or XML document without a declared
    /// charset is decoded with the charset of its `<meta>` tag (UTF-8 when that one is unknown).
    fn resolve_encoding(&self, request_url: &str, content_type: &ContentType, body: &[u8]) -> anyhow::Result<Charset> {
        if content_type.is_html_or_xml()
            && content_type.charset.is_none()
            && self.options.force_response_encoding.is_none()
        {
            return Ok(match extract_charset_from_html_bytes(body) {
                Some(meta) => Charset::for_label(&meta).unwrap_or_default(),
                None => self.options.suggest_response_encoding.unwrap_or_default(),
            });
        }
        self.declared_encoding(request_url, content_type)
    }

    /// The error of an error status code, from its body.
    fn error_status(
        &self,
        status_codes: &StatusCodeOptions,
        status: u16,
        content_type: &ContentType,
        text: &str,
    ) -> anyhow::Error {
        // Errors are often sent as JSON, so its message comes first: `${message}`, or the whole
        // body as `util.inspect` writes it when the message is missing or falsy.
        if content_type.mime == MIME_JSON
            && let Ok(json) = crawlee_utils::js::from_json::<serde_json::Value>(text)
        {
            let message = match json.get("message") {
                Some(message) if !inspect::is_falsy(message) => inspect::template_string(message),
                _ => inspect::inspect(&json),
            };
            return anyhow::anyhow!("{status} - {message}");
        }
        if status_codes.additional_http_error_status_codes.contains(&status) {
            return anyhow::anyhow!("{status} - Error status code was set by user.");
        }
        // `body.slice(0, 100)`, which counts UTF-16 units.
        let preview = String::from_utf16_lossy(&text.encode_utf16().take(100).collect::<Vec<_>>());
        anyhow::anyhow!("{status} - Internal Server Error: {preview}")
    }

    fn navigation_timed_out(&self) -> anyhow::Error {
        anyhow::anyhow!("Navigation timed out after {} seconds.", self.options.navigation_timeout.as_secs_f64())
    }

    /// What is left of the navigation window (`remainingNavigationWindowMillis`).
    fn remaining(&self, window: &TimeoutWindow) -> anyhow::Result<Duration> {
        let remaining = window.remaining();
        if remaining.is_zero() {
            return Err(self.navigation_timed_out());
        }
        Ok(remaining)
    }

    /// Runs a step of the navigation within what is left of its window (`windowGuard`).
    async fn within_window<T>(
        &self,
        window: &TimeoutWindow,
        step: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        self.remaining(window)?;
        window.run(step).await.ok_or_else(|| self.navigation_timed_out())?
    }

    fn map_client_error(&self, err: HttpClientError) -> anyhow::Error {
        match err {
            // `isProxyError` of JS, whose `ECONNREFUSED` and `ECONNRESET` match retires the
            // session with or without a proxy.
            HttpClientError::Proxy(message) | HttpClientError::ConnectionRefusedOrReset(message) => {
                SessionError::new(message).into()
            }
            HttpClientError::Timeout(_) => self.navigation_timed_out(),
            err => err.into(),
        }
    }

    /// `retryOnBlocked`: why the page looks blocked, if it does.
    async fn blocked_reason(&self, ctx: &HttpContext) -> anyhow::Result<Option<String>> {
        let response = ctx.navigated("retry_on_blocked");
        if response.content_type.is_html_or_xml() {
            let found = ctx
                .with_document("retry_on_blocked", |document| {
                    RETRY_CSS_SELECTORS
                        .iter()
                        .filter(|selector| document.select(selector).is_ok_and(|matches| !matches.is_empty()))
                        .map(|selector| selector.to_string())
                        .collect::<Vec<_>>()
                })
                .await?;
            if !found.is_empty() {
                return Ok(Some(format!("Found selectors: {}", found.join(", "))));
            }
        }
        let status = response.status.as_u16();
        Ok(ctx.status_codes().is_blocked_status_code(status).then(|| format!("Blocked by status code {status}")))
    }

    fn check_content_type(
        &self,
        status_codes: &StatusCodeOptions,
        request_url: &str,
        status: u16,
        content_type: &ContentType,
    ) -> anyhow::Result<()> {
        let transient = status >= 500 || status_codes.is_blocked_status_code(status);
        let supported =
            self.supported_mime_types.contains(&content_type.mime) || self.supported_mime_types.contains("*/*");
        if !supported && !transient {
            let allowed = &self.supported_mime_types.0;
            return Err(NonRetryableError::new(format!(
                "Resource {request_url} served Content-Type {}, but only {} are allowed. Skipping resource.",
                content_type.mime,
                allowed.join(", ")
            ))
            .into());
        }
        Ok(())
    }
}

impl Default for HttpPipeline {
    fn default() -> Self {
        HttpPipeline::new(HttpCrawlerOptions::default())
    }
}

#[async_trait]
impl Middleware<BasicContext> for HttpPipeline {
    type Out = HttpContext;

    /// The navigation window: the hooks, the request and reading the body.
    fn navigation_timeout(&self) -> Duration {
        self.options.navigation_timeout
    }

    /// `HTTP_OPTIMIZED_CONCURRENCY_SYSTEM_OPTIONS`.
    fn default_concurrency(&self) -> Option<ConcurrencyOptions> {
        Some(ConcurrencyOptions::http_optimized())
    }

    fn validate(&self) -> anyhow::Result<()> {
        self.validate_options()
    }

    async fn run(&self, mut ctx: BasicContext) -> anyhow::Result<HttpContext> {
        // Nothing is fetched: the hooks and the navigation are skipped, and the handler gets a
        // context without a response (`skipNavigation`). A hook can set it too, which skips what
        // comes after the hook.
        let skipped = |ctx: BasicContext| HttpContext { basic: ctx, response: None, document: Arc::default() };
        if ctx.request().skip_navigation() {
            return Ok(skipped(ctx));
        }
        ctx.request_mut().set_state(RequestState::BeforeNav);

        // One navigation window covers the pre-navigation hooks, the request, the post-navigation
        // hooks and reading the body; `extend_timeout` pushes it back.
        let window = ctx.timeout_window(self.options.navigation_timeout);
        for hook in &self.options.pre_navigation_hooks {
            ctx = self.within_window(&window, hook(ctx)).await?;
            if ctx.request().skip_navigation() {
                return Ok(skipped(ctx));
            }
        }
        let http_request = self.build_request(&ctx)?;

        // Without saving response cookies, the request gets a copy of the session's jar, which its
        // response's cookies leave the session's alone.
        let cookie_jar = match ctx.session() {
            Some(session) if self.options.save_response_cookies => Some(session.cookie_jar().clone()),
            Some(session) => Some(session.cookie_jar().clone_jar().await?),
            None => None,
        };
        let send_options = SendOptions {
            proxy_url: ctx
                .proxy_info()
                .map(crawlee_basic::ProxyInfo::proxy_url)
                .transpose()
                .map_err(|err| self.map_client_error(err))?,
            cookie_jar,
            timeout: Some(self.remaining(&window)?),
            // A man-in-the-middle proxy can only turn verification off.
            // Following the session's proxy, as JS's client reads `session.proxyInfo`.
            ignore_tls_errors: self.options.ignore_tls_errors
                || ctx.session().and_then(|session| session.proxy_info()).is_some_and(|proxy| proxy.ignore_tls_errors),
            fingerprint: ctx.session().and_then(|session| session.fingerprint()),
            ..SendOptions::default()
        };

        // `crawlee.http.makeHttpRequest`, the outbound request.
        let span = telemetry::request_span(RequestSpan::MakeHttpRequest, ctx.request());
        let sent = ctx.http_client().send_request(http_request, &send_options).instrument(span.clone()).await;
        if let Err(error) = &sent {
            telemetry::record_error(&span, error);
        }
        drop(span);
        let response = sent.map_err(|err| self.map_client_error(err))?;
        // Right after the navigation, so that the post-navigation hooks and every error after it
        // see it, as in JS.
        ctx.request_mut().loaded_url = Some(response.url.to_string());
        ctx.request_mut().set_state(RequestState::AfterNav);
        let request_url = ctx.request().url.clone();

        // `abortDownloadOfBody`, then the user's hooks: all before the body is read.
        let content_type = ContentType::from_response(&response.headers, &response.url);
        if let Err(err) =
            self.check_content_type(ctx.status_codes(), &request_url, response.status.as_u16(), &content_type)
        {
            ctx.request_mut().no_retry = true;
            return Err(err);
        }
        let mut navigated = PostNavigationContext { context: ctx, response };
        for hook in &self.options.post_navigation_hooks {
            navigated = self.within_window(&window, hook(navigated)).await?;
            if navigated.context.request().skip_navigation() {
                return Ok(skipped(navigated.context));
            }
        }
        // A hook may have replaced the response, or extended the window the body is read in.
        let PostNavigationContext { context: ctx, mut response } = navigated;
        response.body.set_deadline(window.deadline(), self.options.navigation_timeout);
        let status = response.status.as_u16();
        let mut content_type = ContentType::from_response(&response.headers, &response.url);

        // Before the status checks, which count 429 as blocked: when the request manager paces the
        // domain, the request is deferred without spending a retry or blaming the session. The
        // body is not read.
        if status == 429 {
            let retry_after = response.headers.get(http::header::RETRY_AFTER).and_then(|v| v.to_str().ok());
            let wait = crawlee_utils::http::parse_retry_after(retry_after, chrono::Utc::now());
            if ctx.record_domain_rate_limit(&request_url, wait)? {
                return Err(RequestThrottledError::new(format!("{request_url} responded with 429.")).into());
            }
        }

        if (400..=599).contains(&status) {
            ctx.statistics().register_status_code(status);
        }

        let HttpResponse { status: status_code, headers, url, body, .. } = response;
        if ctx.status_codes().is_error_status_code(status) {
            let encoding = self.declared_encoding(&request_url, &content_type)?;
            let body = body.bytes().await.map_err(|err| self.map_client_error(err))?;
            return Err(self.error_status(ctx.status_codes(), status, &content_type, &encoding.decode(&body)));
        }
        let mut body = body.bytes().await.map_err(|err| self.map_client_error(err))?;
        let from_document = content_type.is_html_or_xml()
            && content_type.charset.is_none()
            && self.options.force_response_encoding.is_none();
        let mut encoding = self.resolve_encoding(&request_url, &content_type, &body)?;
        if from_document {
            // Decoded with the charset of its `<meta>` tag: JS reports `utf-8` then.
            content_type.charset = Some("utf-8".to_owned());
        } else if !encoding.is_buffer_encoding() {
            // `encodeResponse`: a body in an encoding Node's `Buffer` does not read is transcoded
            // to UTF-8 (only bodies of other types here: HTML and XML are kept and read as text),
            // and its encoding is `utf8` then.
            if !content_type.is_html_or_xml() {
                body = Bytes::from(encoding.decode(&body).into_owned());
                encoding = Charset::utf_8();
            }
            content_type.charset = Some("utf8".to_owned());
        } else if let Some(forced) = self.options.force_response_encoding {
            content_type.charset = forced.buffer_encoding().map(str::to_owned);
        } else if content_type.charset.is_none() {
            // The suggested one, or `utf8`, as `encodeResponse` falls back to.
            let suggested = self.options.suggest_response_encoding.and_then(|suggested| suggested.buffer_encoding());
            content_type.charset = Some(suggested.unwrap_or("utf8").to_owned());
        }

        ctx.status_codes().throw_on_blocked_request(status)?;

        // A redirect may leave the scope the request was enqueued under. Checked last, after the
        // blocked-page check, as in JS: a blocked page is retried with another session first.
        let out_of_scope = ctx.request().crawlee.enqueue_strategy.filter(|&strategy| {
            Url::parse(&request_url).is_ok_and(|original| !matches_enqueue_strategy(strategy, &url, &original))
        });

        let response =
            Response { status: status_code, headers, url, content_type, body: Arc::new(Body::new(body, encoding)) };
        let http_ctx = HttpContext { basic: ctx, response: Some(response), document: Arc::default() };
        // `context.body` is a string, which error snapshots save, only for HTML and XML in JS.
        if http_ctx.content_type().is_html_or_xml() {
            http_ctx.save_body_in_error_snapshots();
        }
        if http_ctx.status_codes().retry_on_blocked
            && let Some(reason) = self.blocked_reason(&http_ctx).await?
        {
            return Err(SessionError::new(reason).into());
        }
        if let Some(strategy) = out_of_scope {
            let request = http_ctx.request();
            let loaded_url = http_ctx.url();
            return Err(RequestSkipped {
                reason: format!(
                    "Skipping request {} (starting url: {} -> loaded url: {loaded_url}) because it does not match the \
                     enqueue strategy ({strategy}).",
                    request.id.as_deref().unwrap_or_default(),
                    request.url
                ),
            }
            .into());
        }
        Ok(http_ctx)
    }
}

/// Entry point of the HTTP crawler.
///
/// ```no_run
/// use anyhow::Context as _;
/// use crawlee_http::{HttpContext, HttpCrawler};
///
/// #[derive(serde::Deserialize)]
/// struct Repo {
///     stargazers_count: u64,
/// }
///
/// # async fn run() -> anyhow::Result<()> {
/// let crawler = HttpCrawler::builder()
///     .request_handler(|ctx: HttpContext| async move {
///         let repo: Repo = ctx.json()?.context("not JSON")?;
///         ctx.push_data(&serde_json::json!({ "stars": repo.stargazers_count })).await?;
///         Ok(())
///     })
///     .build()?;
/// crawler.run(["https://api.github.com/repos/apify/crawlee"]).await?;
/// # Ok(()) }
/// ```
pub struct HttpCrawler;

impl HttpCrawler {
    pub fn builder() -> BasicCrawlerBuilder<HttpPipeline> {
        Self::builder_with_options(HttpCrawlerOptions::default())
    }

    pub fn builder_with_options(options: HttpCrawlerOptions) -> BasicCrawlerBuilder<HttpPipeline> {
        BasicCrawlerBuilder::with_pipeline(HttpPipeline::new(options))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn additional_mime_types_are_parsed_as_in_js() {
        let options = HttpCrawlerOptions {
            additional_mime_types: vec!["Text/Plain; charset=utf-8".into(), "*/*".into()],
            ..HttpCrawlerOptions::default()
        };
        let pipeline = HttpPipeline::try_new(options).unwrap();
        assert!(pipeline.supported_mime_types.contains("text/plain"));
        assert!(pipeline.supported_mime_types.contains("*/*"));

        let invalid =
            HttpCrawlerOptions { additional_mime_types: vec!["plain".into()], ..HttpCrawlerOptions::default() };
        let err = HttpPipeline::try_new(invalid.clone()).unwrap_err();
        assert_eq!(err.to_string(), "Can not parse mime type plain from \"options.additionalMimeTypes\".");
        // A build error of the crawler, as the JS constructor throws.
        let built = HttpCrawler::builder_with_options(invalid)
            .request_handler(|_ctx: HttpContext| async move { Ok(()) })
            .build();
        assert!(matches!(built, Err(crawlee_basic::BuildError::InvalidOptions(_))));
    }

    #[test]
    fn error_messages_follow_js() {
        let pipeline = HttpPipeline::new(HttpCrawlerOptions {
            additional_mime_types: vec!["text/plain".into()],
            ..HttpCrawlerOptions::default()
        });
        let json = parse_content_type("application/json");
        let error = |body: &str| pipeline.error_status(&StatusCodeOptions::default(), 500, &json, body).to_string();
        assert_eq!(error(r#"{"message":"Nope"}"#), "500 - Nope");
        assert_eq!(error(r#"{"message":404}"#), "500 - 404");
        assert_eq!(error(r#"{"message":"","code":7}"#), "500 - { message: '', code: 7 }");
        assert_eq!(error(r#"{"error":"x"}"#), "500 - { error: 'x' }");

        // The first 100 UTF-16 units of another body, as `slice` counts.
        let text = parse_content_type("text/plain");
        let error = |body: &str| pipeline.error_status(&StatusCodeOptions::default(), 500, &text, body).to_string();
        assert_eq!(error(&"😀".repeat(60)), format!("500 - Internal Server Error: {}", "😀".repeat(50)));

        // The allowed types in the order they were added, as JS's `Set`.
        let error = pipeline
            .check_content_type(&StatusCodeOptions::default(), "https://a.test/", 200, &parse_content_type("image/png"))
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Resource https://a.test/ served Content-Type image/png, but only text/html, text/xml, \
             application/xhtml+xml, application/xml, application/json, text/plain are allowed. Skipping resource."
        );
    }

    fn content_type(header: Option<&str>, url: &str) -> (String, Option<String>) {
        let mut headers = HeaderMap::new();
        if let Some(header) = header {
            headers.insert(http::header::CONTENT_TYPE, header.parse().unwrap());
        }
        let parsed = ContentType::from_response(&headers, &Url::parse(url).unwrap());
        (parsed.mime, parsed.charset)
    }

    fn pair(mime: &str, charset: Option<&str>) -> (String, Option<String>) {
        (mime.to_owned(), charset.map(str::to_owned))
    }

    /// Parsed like the `content-type` package (v3): the type lower-cased, unparsable parameters
    /// skipped, the first charset kept.
    #[test]
    fn the_header_is_parsed_leniently() {
        let url = "https://a.test/page.json";
        assert_eq!(content_type(Some("TEXT/HTML ; Charset=ISO-8859-2"), url), pair("text/html", Some("ISO-8859-2")));
        assert_eq!(content_type(Some("text/html; foo"), url), pair("text/html", None));
        assert_eq!(content_type(Some(r#"text/html;;charset="x""#), url), pair("text/html", Some("x")));
        assert_eq!(content_type(Some("text/html; charset=a; charset=b"), url), pair("text/html", Some("a")));
        assert_eq!(content_type(Some("text/html; charset="), url), pair("text/html", None), "an empty one is none");
    }

    /// Without a valid `Content-Type`, the type comes from the extension of the URL's path, as
    /// `mime.contentType(extname(pathname))` gives it (`parseContentTypeFromResponse`).
    #[test]
    fn without_a_valid_header_the_extension_decides() {
        assert_eq!(content_type(None, "https://a.test/a/page.HTML?x=1"), pair("text/html", Some("utf-8")));
        assert_eq!(content_type(Some("garbage"), "https://a.test/data.json"), pair("application/json", Some("utf-8")));
        assert_eq!(content_type(None, "https://a.test/feed.xml"), pair("application/xml", None));
        assert_eq!(content_type(None, "https://a.test/archive.tar.gz"), pair("application/gzip", None));
        assert_eq!(content_type(None, "https://a.test/dir.html/"), pair("text/html", Some("utf-8")), "as path.extname");
        let fallback = pair("application/octet-stream", Some("utf-8"));
        for url in ["https://a.test/", "https://a.test/.html", "https://a.test/x.unknownext", "https://a.test/a."] {
            assert_eq!(content_type(None, url), fallback, "{url}");
        }
    }

    #[test]
    fn the_extension_table_is_sorted() {
        let table = crate::mime_types::EXTENSIONS;
        assert!(table.windows(2).all(|pair| pair[0].0 < pair[1].0));
        assert!(table.len() > 1000);
    }
}
