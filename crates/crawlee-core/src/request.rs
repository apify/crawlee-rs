//! [`Request`]: a URL to crawl, plus the processing state a request queue keeps about it.
//!
//! The JSON form of a request is shared with Crawlee for JavaScript and Python (it is what request
//! queues store), so field names and the `userData.__crawlee` bag follow the JS `RequestSchema`.

use base64::Engine as _;
use indexmap::IndexMap;
use serde::de::DeserializeOwned;
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crawlee_utils::EnqueueStrategy;
use crawlee_utils::url::normalize_url;

/// Length of [`Request::id`], as on the Apify platform.
pub const REQUEST_ID_LENGTH: usize = 15;

/// Where a request is in the crawler (`RequestState` of Crawlee for JS, with its numeric values).
/// The crawler sets it as the request goes through navigation, its handler and its error
/// handling, and it is stored with the request (`userData.__crawlee.state`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum RequestState {
    #[default]
    Unprocessed = 0,
    BeforeNav = 1,
    AfterNav = 2,
    RequestHandler = 3,
    Done = 4,
    ErrorHandler = 5,
    Error = 6,
    Skipped = 7,
}

impl RequestState {
    /// The state of a stored numeric value; `None` for a value JS does not define.
    pub fn from_u8(value: u8) -> Option<Self> {
        Some(match value {
            0 => RequestState::Unprocessed,
            1 => RequestState::BeforeNav,
            2 => RequestState::AfterNav,
            3 => RequestState::RequestHandler,
            4 => RequestState::Done,
            5 => RequestState::ErrorHandler,
            6 => RequestState::Error,
            7 => RequestState::Skipped,
            _ => return None,
        })
    }
}

/// Crawlee's own per-request settings, stored under `userData.__crawlee`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CrawleeRequestData {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skip_navigation: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crawl_depth: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_retries: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enqueue_strategy: Option<EnqueueStrategy>,
    /// [`RequestState`], stored as its numeric value, as in JS.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<u8>,
    /// Keys written by other implementations, preserved on round trips.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl CrawleeRequestData {
    fn is_empty(&self) -> bool {
        self.skip_navigation.is_none()
            && self.crawl_depth.is_none()
            && self.session_id.is_none()
            && self.max_retries.is_none()
            && self.enqueue_strategy.is_none()
            && self.state.is_none()
            && self.extra.is_empty()
    }
}

/// A URL to crawl, optionally with a method, headers, payload and user data.
///
/// ```
/// use crawlee_core::Request;
///
/// let request = Request::new("HTTP://www.EXAMPLE.com/something/");
/// assert_eq!(request.unique_key, "http://www.example.com/something");
///
/// let request = Request::builder("https://example.com/product/1").label("DETAIL").build().unwrap();
/// assert_eq!(request.label(), Some("DETAIL"));
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct Request {
    /// Id assigned by the request queue (derived from `unique_key`).
    pub id: Option<String>,
    pub url: String,
    /// Two requests with the same unique key are considered the same page and deduplicated.
    pub unique_key: String,
    /// Upper-cased HTTP method.
    pub method: String,
    pub payload: Option<String>,
    pub headers: IndexMap<String, String>,
    /// Arbitrary JSON data attached to the request. The reserved `__crawlee` key is kept separately
    /// in [`Request::crawlee`] and merged back on serialization.
    pub user_data: Map<String, Value>,
    pub crawlee: CrawleeRequestData,
    /// When set, the request is never retried.
    pub no_retry: bool,
    pub retry_count: u32,
    pub error_messages: Vec<String>,
    /// The URL that was actually loaded, after redirects.
    pub loaded_url: Option<String>,
    /// ISO 8601 time the request was handled; `None` while pending.
    pub handled_at: Option<String>,
    /// What a stored request held in `errorMessages` and `headers` that is not a string.
    stored: StoredValues,
    /// What [`RequestOptions::build`] was given and the other fields do not tell.
    built_with: BuiltWith,
}

/// The options a request was built with that its fields do not tell, so that it can be added as JS
/// adds the options themselves. They are not stored with the request.
#[derive(Clone, Copy, Debug, Default)]
struct BuiltWith {
    /// [`RequestOptions::label`], rather than a label in the user data or set later.
    label: bool,
    keep_url_fragment: bool,
    use_extended_unique_key: bool,
}

/// Requests are equal by their fields, however they were built.
impl PartialEq for BuiltWith {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

/// The `errorMessages` and `headers` of a stored request, as they were stored, when they hold
/// values that are not strings (`null`s, numbers), which JS keeps. [`Request::error_messages`] and
/// [`Request::headers`] hold them as text (numbers and booleans) or not at all (the rest); written
/// back, the stored values are kept where the typed fields still hold what they were read as.
#[derive(Clone, Debug, Default)]
struct StoredValues {
    error_messages: Option<Vec<Value>>,
    headers: Option<Map<String, Value>>,
}

/// Requests are equal by their fields; how a stored request held its values does not count.
impl PartialEq for StoredValues {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RequestError {
    #[error("Request with GET method cannot have a payload.")]
    GetWithPayload,
    #[error("`always_enqueue` cannot be used together with a custom `unique_key`.")]
    AlwaysEnqueueWithUniqueKey,
    #[error("Request URL must be a non-empty string.")]
    EmptyUrl,
    /// A URL that does not parse, or has another scheme than `http` or `https`.
    #[error("Invalid request URL '{0}': unsupported URL scheme (only http and https are allowed).")]
    UnsupportedScheme(String),
}

impl Request {
    /// A `GET` request for `url`, with the unique key computed from the normalized URL. Unlike
    /// [`RequestOptions::build`], this does not check the URL: a request queue refuses one that
    /// does not parse or is not `http` or `https`.
    pub fn new(url: impl Into<String>) -> Self {
        let url = url.into();
        let unique_key = compute_unique_key(&url, "GET", None, false, false, false);
        Request {
            id: None,
            url,
            unique_key,
            method: "GET".to_owned(),
            payload: None,
            headers: IndexMap::new(),
            user_data: Map::new(),
            crawlee: CrawleeRequestData::default(),
            no_retry: false,
            retry_count: 0,
            error_messages: Vec::new(),
            loaded_url: None,
            handled_at: None,
            stored: StoredValues::default(),
            built_with: BuiltWith::default(),
        }
    }

    pub fn builder(url: impl Into<String>) -> RequestOptions {
        RequestOptions::new(url)
    }

    /// `userData.label`, used by the router.
    pub fn label(&self) -> Option<&str> {
        self.user_data.get("label").and_then(Value::as_str)
    }

    pub fn set_label(&mut self, label: impl Into<String>) {
        self.user_data.insert("label".to_owned(), Value::String(label.into()));
    }

    /// Whether the label was given as [`RequestOptions::label`], which wins over the label of an
    /// `add_requests` call.
    #[doc(hidden)]
    pub fn built_with_label(&self) -> bool {
        self.built_with.label && self.label().is_some()
    }

    /// Deserializes `user_data` into a typed struct.
    pub fn user_data_as<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        T::deserialize(Value::Object(self.user_data.clone()))
    }

    pub fn crawl_depth(&self) -> u32 {
        self.crawlee.crawl_depth.unwrap_or(0)
    }

    pub fn skip_navigation(&self) -> bool {
        self.crawlee.skip_navigation.unwrap_or(false)
    }

    pub fn max_retries(&self) -> Option<u32> {
        self.crawlee.max_retries
    }

    pub fn session_id(&self) -> Option<&str> {
        self.crawlee.session_id.as_deref()
    }

    /// Where the request is in the crawler; `Unprocessed` until the crawler sets it, as in JS.
    pub fn state(&self) -> RequestState {
        self.crawlee.state.and_then(RequestState::from_u8).unwrap_or_default()
    }

    pub fn set_state(&mut self, state: RequestState) {
        self.crawlee.state = Some(state as u8);
    }

    pub fn is_handled(&self) -> bool {
        self.handled_at.is_some()
    }

    /// Records an error message, as `pushErrorMessage` does in Crawlee for JS.
    pub fn push_error_message(&mut self, message: impl Into<String>) {
        self.error_messages.push(message.into());
    }

    /// Whether the unique key is the one computed from the URL with the default options, rather
    /// than one set explicitly (or with `keep_url_fragment`, `use_extended_unique_key` or
    /// `always_enqueue`).
    pub fn has_default_unique_key(&self) -> bool {
        self.unique_key == compute_unique_key(&self.url, &self.method, self.payload.as_deref(), false, false, false)
    }

    /// The options the request would be made from (a `Request` spread into `RequestOptions` in
    /// JS): its unique key only when it is not the one computed from its URL and the unique key
    /// options it was built with, and its label in its `user_data`. What only a handled request has
    /// (retries, errors, the loaded URL) is left out.
    pub fn to_options(&self) -> RequestOptions {
        let BuiltWith { keep_url_fragment, use_extended_unique_key, .. } = self.built_with;
        let computed = compute_unique_key(
            &self.url,
            &self.method,
            self.payload.as_deref(),
            keep_url_fragment,
            use_extended_unique_key,
            false,
        );
        RequestOptions {
            url: self.url.clone(),
            unique_key: (self.unique_key != computed).then(|| self.unique_key.clone()),
            method: Some(self.method.clone()),
            payload: self.payload.clone(),
            headers: self.headers.clone(),
            user_data: self.user_data.clone(),
            label: None,
            keep_url_fragment,
            use_extended_unique_key,
            always_enqueue: false,
            no_retry: self.no_retry,
            session_id: self.crawlee.session_id.clone(),
            skip_navigation: self.crawlee.skip_navigation,
            crawl_depth: self.crawlee.crawl_depth,
            max_retries: self.crawlee.max_retries,
            enqueue_strategy: self.crawlee.enqueue_strategy,
        }
    }

    /// The queue id derived from the unique key, as on the Apify platform.
    pub fn compute_id(&self) -> String {
        unique_key_to_request_id(&self.unique_key)
    }
}

impl From<&str> for Request {
    fn from(url: &str) -> Self {
        Request::new(url)
    }
}

impl From<String> for Request {
    fn from(url: String) -> Self {
        Request::new(url)
    }
}

impl From<url::Url> for Request {
    fn from(url: url::Url) -> Self {
        Request::new(String::from(url))
    }
}

impl From<&url::Url> for Request {
    fn from(url: &url::Url) -> Self {
        Request::new(url.as_str())
    }
}

/// What a [`Request`] is made from (`RequestOptions`), with a builder for each option;
/// [`build`](Self::build) makes the request (`new Request(options)`).
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct RequestOptions {
    pub url: String,
    /// The unique key; computed from the URL (and the options below) without one.
    pub unique_key: Option<String>,
    /// The HTTP method, in any case; `GET` by default.
    pub method: Option<String>,
    pub payload: Option<String>,
    pub headers: IndexMap<String, String>,
    pub user_data: Map<String, Value>,
    /// Stored as `user_data.label`.
    pub label: Option<String>,
    /// Keeps the URL fragment in the computed unique key.
    pub keep_url_fragment: bool,
    /// Includes the method and a payload hash in the computed unique key.
    pub use_extended_unique_key: bool,
    /// Makes the unique key random, so the request is enqueued even if the URL was seen before.
    pub always_enqueue: bool,
    pub no_retry: bool,
    pub session_id: Option<String>,
    pub skip_navigation: Option<bool>,
    pub crawl_depth: Option<u32>,
    pub max_retries: Option<u32>,
    pub enqueue_strategy: Option<EnqueueStrategy>,
}

impl RequestOptions {
    pub fn new(url: impl Into<String>) -> Self {
        RequestOptions { url: url.into(), ..Default::default() }
    }

    pub fn method(mut self, method: impl AsRef<str>) -> Self {
        self.method = Some(method.as_ref().to_owned());
        self
    }

    pub fn payload(mut self, payload: impl Into<String>) -> Self {
        self.payload = Some(payload.into());
        self
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    pub fn headers(mut self, headers: impl IntoIterator<Item = (String, String)>) -> Self {
        self.headers.extend(headers);
        self
    }

    /// Replaces the user data. Fails if `data` does not serialize to a JSON object.
    pub fn user_data<T: Serialize>(mut self, data: &T) -> Result<Self, serde_json::Error> {
        match serde_json::to_value(data)? {
            Value::Object(map) => {
                self.user_data = map;
                Ok(self)
            }
            other => Err(serde::ser::Error::custom(format!("user data must be a JSON object, got {other}"))),
        }
    }

    pub fn user_data_map(mut self, data: Map<String, Value>) -> Self {
        self.user_data = data;
        self
    }

    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    pub fn unique_key(mut self, unique_key: impl Into<String>) -> Self {
        self.unique_key = Some(unique_key.into());
        self
    }

    pub fn keep_url_fragment(mut self, keep: bool) -> Self {
        self.keep_url_fragment = keep;
        self
    }

    /// Includes the method and a payload hash in the unique key.
    pub fn use_extended_unique_key(mut self, extended: bool) -> Self {
        self.use_extended_unique_key = extended;
        self
    }

    /// Makes the unique key random, so the request is enqueued even if the URL was seen before.
    pub fn always_enqueue(mut self, always: bool) -> Self {
        self.always_enqueue = always;
        self
    }

    pub fn no_retry(mut self, no_retry: bool) -> Self {
        self.no_retry = no_retry;
        self
    }

    pub fn max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = Some(max_retries);
        self
    }

    pub fn skip_navigation(mut self, skip: bool) -> Self {
        self.skip_navigation = Some(skip);
        self
    }

    pub fn crawl_depth(mut self, depth: u32) -> Self {
        self.crawl_depth = Some(depth);
        self
    }

    pub fn session_id(mut self, session_id: impl Into<String>) -> Self {
        self.session_id = Some(session_id.into());
        self
    }

    pub fn enqueue_strategy(mut self, strategy: EnqueueStrategy) -> Self {
        self.enqueue_strategy = Some(strategy);
        self
    }

    pub fn build(self) -> Result<Request, RequestError> {
        if self.url.is_empty() {
            return Err(RequestError::EmptyUrl);
        }
        if !crawlee_utils::is_allowed_url_scheme(&self.url) {
            return Err(RequestError::UnsupportedScheme(self.url));
        }
        let method = self.method.map_or_else(|| "GET".to_owned(), |method| method.to_ascii_uppercase());
        if method == "GET" && self.payload.as_deref().is_some_and(|p| !p.is_empty()) {
            return Err(RequestError::GetWithPayload);
        }
        // An empty unique key is none, as JS tests it for truthiness.
        if self.unique_key.as_deref().is_some_and(|key| !key.is_empty()) && self.always_enqueue {
            return Err(RequestError::AlwaysEnqueueWithUniqueKey);
        }

        let unique_key = match self.unique_key.filter(|key| !key.is_empty()) {
            Some(key) => key,
            None => compute_unique_key(
                &self.url,
                &method,
                self.payload.as_deref(),
                self.keep_url_fragment,
                self.use_extended_unique_key,
                self.always_enqueue,
            ),
        };

        let mut user_data = self.user_data;
        order_user_data(&mut user_data);
        let explicit = CrawleeRequestData {
            skip_navigation: self.skip_navigation,
            crawl_depth: self.crawl_depth,
            // An empty one is none, as in JS.
            session_id: self.session_id.filter(|id| !id.is_empty()),
            max_retries: self.max_retries,
            enqueue_strategy: self.enqueue_strategy,
            ..CrawleeRequestData::default()
        };
        let crawlee = match user_data.remove("__crawlee") {
            // `__crawlee` passed in user data (e.g. copied from another request) is honored.
            Some(Value::Object(bag)) => {
                let mut merged = crawlee_request_data(bag);
                merged.skip_navigation = explicit.skip_navigation.or(merged.skip_navigation);
                merged.max_retries = explicit.max_retries.or(merged.max_retries);
                merged.session_id = explicit.session_id.or(merged.session_id);
                // A stored request keeps the depth and strategy it was enqueued under.
                merged.crawl_depth = merged.crawl_depth.or(explicit.crawl_depth);
                merged.enqueue_strategy = merged.enqueue_strategy.or(explicit.enqueue_strategy);
                merged
            }
            _ => explicit,
        };

        // An empty label is none, as in JS.
        let label = self.label.filter(|label| !label.is_empty());
        let built_with = BuiltWith {
            label: label.is_some(),
            keep_url_fragment: self.keep_url_fragment,
            use_extended_unique_key: self.use_extended_unique_key,
        };
        if let Some(label) = label {
            user_data.insert("label".to_owned(), Value::String(label));
        }

        Ok(Request {
            id: None,
            url: self.url,
            unique_key,
            method,
            payload: self.payload,
            headers: self.headers,
            user_data,
            crawlee,
            no_retry: self.no_retry,
            retry_count: 0,
            error_messages: Vec::new(),
            loaded_url: None,
            handled_at: None,
            stored: StoredValues::default(),
            built_with,
        })
    }
}

/// Computes a unique key like `Request.computeUniqueKey` in Crawlee for JS:
/// the normalized URL (or the URL as-is when it cannot be normalized), optionally prefixed with
/// `METHOD|payloadHash|` and, for `always_enqueue`, a random id.
pub fn compute_unique_key(
    url: &str,
    method: &str,
    payload: Option<&str>,
    keep_url_fragment: bool,
    use_extended_unique_key: bool,
    always_enqueue: bool,
) -> String {
    let normalized_url = normalize_url(url, keep_url_fragment).unwrap_or_else(|| url.to_owned());
    if !use_extended_unique_key && payload.is_some_and(|p| !p.is_empty()) && warn_once_for_payload(method) {
        tracing::warn!(
            "We've encountered a {} Request with a payload. This is fine. Just letting you know that if your \
             requests point to the same URL and differ only in method and payload, you should see the \
             `use_extended_unique_key` option of the request builder.",
            method.to_ascii_uppercase()
        );
    }

    let unique_key = if use_extended_unique_key {
        let method = method.to_ascii_uppercase();
        let payload_hash = payload.filter(|p| !p.is_empty()).map(hash_payload).unwrap_or_default();
        format!("{method}|{payload_hash}|{normalized_url}")
    } else {
        normalized_url
    };

    if always_enqueue { format!("{}|{unique_key}", crypto_random_object_id(17)) } else { unique_key }
}

/// True the first time a request of `method` (other than `GET`) with a payload gets a unique key
/// without the method and payload, which JS warns about once (`warningOnce`).
fn warn_once_for_payload(method: &str) -> bool {
    static WARNED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    let method = method.to_ascii_uppercase();
    if method == "GET" {
        return false;
    }
    let mut warned = WARNED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if warned.contains(&method) {
        return false;
    }
    warned.push(method);
    true
}

/// First 8 characters of the base64 SHA-256 of the payload, with `+`, `/` and `=` removed.
pub fn hash_payload(payload: &str) -> String {
    let mut out = sha256_base64_stripped(payload.as_bytes());
    out.truncate(8);
    out
}

/// The request id the Apify platform (and every Crawlee storage) derives from a unique key.
pub fn unique_key_to_request_id(unique_key: &str) -> String {
    let mut out = sha256_base64_stripped(unique_key.as_bytes());
    out.truncate(REQUEST_ID_LENGTH);
    out
}

fn sha256_base64_stripped(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut encoded = base64::engine::general_purpose::STANDARD.encode(digest);
    encoded.retain(|c| !matches!(c, '+' | '/' | '='));
    encoded
}

/// A random alphanumeric id, like `cryptoRandomObjectId` from `@apify/utilities`.
pub fn crypto_random_object_id(length: usize) -> String {
    use rand::Rng as _;
    const CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut rng = rand::rng();
    (0..length).map(|_| CHARS[rng.random_range(0..CHARS.len())] as char).collect()
}

// ---------------------------------------------------------------------------------------------
// Serialization: the JSON wire format shared with Crawlee for JS (`RequestSchema`).
// ---------------------------------------------------------------------------------------------

struct UserDataWithBag<'a> {
    user_data: &'a Map<String, Value>,
    crawlee: &'a CrawleeRequestData,
}

impl Serialize for UserDataWithBag<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let include_bag = !self.crawlee.is_empty();
        let mut map = serializer.serialize_map(Some(self.user_data.len() + usize::from(include_bag)))?;
        for (key, value) in self.user_data {
            map.serialize_entry(key, value)?;
        }
        if include_bag {
            map.serialize_entry("__crawlee", self.crawlee)?;
        }
        map.end()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RequestWireRef<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: &'a Option<String>,
    url: &'a str,
    unique_key: &'a str,
    method: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload: &'a Option<String>,
    no_retry: bool,
    retry_count: u32,
    error_messages: ErrorMessagesOut<'a>,
    headers: HeadersOut<'a>,
    user_data: UserDataWithBag<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    loaded_url: &'a Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    handled_at: &'a Option<String>,
}

impl Serialize for Request {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        RequestWireRef {
            id: &self.id,
            url: &self.url,
            unique_key: &self.unique_key,
            method: &self.method,
            payload: &self.payload,
            no_retry: self.no_retry,
            retry_count: self.retry_count,
            error_messages: ErrorMessagesOut {
                typed: &self.error_messages,
                stored: self.stored.error_messages.as_deref(),
            },
            headers: HeadersOut { typed: &self.headers, stored: self.stored.headers.as_ref() },
            user_data: UserDataWithBag { user_data: &self.user_data, crawlee: &self.crawlee },
            loaded_url: &self.loaded_url,
            handled_at: &self.handled_at,
        }
        .serialize(serializer)
    }
}

/// `errorMessages` to write: the stored entries, while the typed list still starts with what they
/// were read as, then the messages added since.
struct ErrorMessagesOut<'a> {
    typed: &'a [String],
    stored: Option<&'a [Value]>,
}

impl Serialize for ErrorMessagesOut<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let Some(stored) = self.stored else {
            return self.typed.serialize(serializer);
        };
        let read: Vec<String> = stored.iter().cloned().filter_map(scalar_text).collect();
        if !self.typed.starts_with(&read) {
            return self.typed.serialize(serializer);
        }
        let mut seq = serializer.serialize_seq(Some(stored.len() + self.typed.len() - read.len()))?;
        for value in stored {
            seq.serialize_element(value)?;
        }
        for message in &self.typed[read.len()..] {
            seq.serialize_element(message)?;
        }
        seq.end()
    }
}

/// `headers` to write: each stored header in its place, as stored while the typed map still holds
/// what it was read as (or, for a value that was not read, does not hold it), else as the typed
/// map holds it; then the headers added since.
struct HeadersOut<'a> {
    typed: &'a IndexMap<String, String>,
    stored: Option<&'a Map<String, Value>>,
}

impl Serialize for HeadersOut<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let Some(stored) = self.stored else {
            return self.typed.serialize(serializer);
        };
        let mut map = serializer.serialize_map(None)?;
        for (name, value) in stored {
            match (self.typed.get(name), scalar_text(value.clone())) {
                (Some(typed), Some(read)) if *typed == read => map.serialize_entry(name, value)?,
                (None, None) => map.serialize_entry(name, value)?,
                (Some(typed), _) => map.serialize_entry(name, typed)?,
                (None, Some(_)) => {}
            }
        }
        for (name, value) in self.typed {
            if !stored.contains_key(name) {
                map.serialize_entry(name, value)?;
            }
        }
        map.end()
    }
}

fn default_method() -> String {
    "GET".to_owned()
}

/// `null`s are accepted for every optional field; other implementations write them.
fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// A string as it is, a number or a boolean as JS would print it; `None` for anything else, such
/// as the `null`s other implementations leave in `errorMessages`.
fn scalar_text(value: Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text),
        Value::Number(_) | Value::Bool(_) => Some(value.to_string()),
        _ => None,
    }
}

/// `userData.__crawlee`. A field of another type than crawlee-rs expects (written by another
/// implementation, or by hand) does not fail the request: it is kept in
/// [`extra`](CrawleeRequestData::extra) as it was, so it survives a round trip, and the other
/// fields are read.
fn crawlee_request_data(bag: Map<String, Value>) -> CrawleeRequestData {
    let bag = Value::Object(bag);
    if let Ok(data) = CrawleeRequestData::deserialize(&bag) {
        return data;
    }
    let Value::Object(bag) = bag else { unreachable!("built as an object above") };
    let mut data = CrawleeRequestData::default();
    for (key, value) in bag {
        let single = Value::Object(Map::from_iter([(key.clone(), value)]));
        match CrawleeRequestData::deserialize(&single) {
            Ok(field) => {
                data.skip_navigation = data.skip_navigation.or(field.skip_navigation);
                data.crawl_depth = data.crawl_depth.or(field.crawl_depth);
                data.session_id = data.session_id.or(field.session_id);
                data.max_retries = data.max_retries.or(field.max_retries);
                data.enqueue_strategy = data.enqueue_strategy.or(field.enqueue_strategy);
                data.state = data.state.or(field.state);
                data.extra.extend(field.extra);
            }
            Err(_) => {
                let Value::Object(single) = single else { unreachable!("built as an object above") };
                data.extra.extend(single);
            }
        }
    }
    data
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RequestWire {
    #[serde(default)]
    id: Option<String>,
    url: String,
    unique_key: String,
    #[serde(default = "default_method")]
    method: String,
    #[serde(default)]
    payload: Option<String>,
    #[serde(default, deserialize_with = "null_as_default")]
    no_retry: bool,
    #[serde(default, deserialize_with = "null_as_default")]
    retry_count: u32,
    /// Entries are not checked, as in JS: persisted requests can hold `null`s there.
    #[serde(default, deserialize_with = "null_as_default")]
    error_messages: Vec<Value>,
    /// Values are not checked, as in JS.
    #[serde(default, deserialize_with = "null_as_default")]
    headers: Map<String, Value>,
    #[serde(default, deserialize_with = "null_as_default")]
    user_data: Map<String, Value>,
    #[serde(default)]
    loaded_url: Option<String>,
    #[serde(default)]
    handled_at: Option<String>,
}

impl<'de> Deserialize<'de> for Request {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut wire = RequestWire::deserialize(deserializer)?;
        let is_text = |value: &Value| value.is_string();
        let stored = StoredValues {
            error_messages: (!wire.error_messages.iter().all(is_text)).then(|| wire.error_messages.clone()),
            headers: (!wire.headers.values().all(is_text)).then(|| wire.headers.clone()),
        };
        let crawlee = match wire.user_data.remove("__crawlee") {
            Some(Value::Object(bag)) => crawlee_request_data(bag),
            _ => CrawleeRequestData::default(),
        };
        Ok(Request {
            id: wire.id,
            url: wire.url,
            unique_key: wire.unique_key,
            method: wire.method.to_ascii_uppercase(),
            payload: wire.payload,
            headers: wire.headers.into_iter().filter_map(|(name, value)| Some((name, scalar_text(value)?))).collect(),
            user_data: wire.user_data,
            crawlee,
            no_retry: wire.no_retry,
            retry_count: wire.retry_count,
            error_messages: wire.error_messages.into_iter().filter_map(scalar_text).collect(),
            loaded_url: wire.loaded_url,
            handled_at: wire.handled_at,
            stored,
            built_with: BuiltWith::default(),
        })
    }
}

/// Orders the keys of user data as a JavaScript object orders them: array indices first.
fn order_user_data(data: &mut Map<String, Value>) {
    let mut value = Value::Object(std::mem::take(data));
    crawlee_utils::js::order_keys(&mut value);
    if let Value::Object(ordered) = value {
        *data = ordered;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As the JS constructor tests them for truthiness, an empty label, session id or unique key
    /// is none.
    #[test]
    fn empty_options_are_none() {
        let request = Request::builder("https://a.dev/").label("").session_id("").build().unwrap();
        assert_eq!((request.label(), request.session_id()), (None, None));
        let first = Request::builder("https://a.dev/").unique_key("").always_enqueue(true).build().unwrap();
        let second = Request::builder("https://a.dev/").unique_key("").always_enqueue(true).build().unwrap();
        assert_ne!(first.unique_key, second.unique_key, "a random key each");
    }

    /// One bad field of a `__crawlee` bag does not drop the others.
    #[test]
    fn a_bag_passed_in_user_data_is_read_field_by_field() {
        let mut options = Request::builder("https://a.dev/");
        let bag = json!({ "maxRetries": -1, "skipNavigation": true, "sessionId": "abc" });
        options.user_data.insert("__crawlee".to_owned(), bag);
        let request = options.build().unwrap();
        assert!(request.skip_navigation());
        assert_eq!((request.session_id(), request.max_retries()), (Some("abc"), None));
    }

    #[test]
    fn the_builder_accepts_only_http_and_https_urls() {
        assert!(Request::builder("https://example.com/").build().is_ok());
        let err = Request::builder("ftp://example.com/file").build().unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid request URL 'ftp://example.com/file': unsupported URL scheme (only http and https are allowed)."
        );
    }

    #[test]
    fn a_payload_without_an_extended_unique_key_is_warned_about_once_per_method() {
        assert!(!warn_once_for_payload("get"));
        assert!(warn_once_for_payload("PATCH"));
        assert!(!warn_once_for_payload("patch"), "once");
        assert!(warn_once_for_payload("DELETE"), "per method, as the message names it");
    }
    use serde_json::json;

    #[test]
    fn stored_requests_of_other_implementations_are_read_leniently() {
        // JS checks only that `errorMessages` is an array and `headers` an object (#4087).
        let stored = json!({
            "url": "https://example.com/",
            "uniqueKey": "https://example.com",
            "errorMessages": ["first", null, 42],
            "headers": { "Accept": "text/html", "X-Count": 3, "X-Null": null },
            "userData": { "__crawlee": { "crawlDepth": "2", "sessionId": "s1", "custom": true } },
        });
        let request: Request = serde_json::from_value(stored).unwrap();
        assert_eq!(request.error_messages, ["first", "42"]);
        assert_eq!(
            request.headers.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect::<Vec<_>>(),
            [("Accept", "text/html"), ("X-Count", "3")]
        );
        assert_eq!(request.crawlee.session_id.as_deref(), Some("s1"));
        assert_eq!(request.crawlee.crawl_depth, None, "not a number");

        // A Crawlee value of another type is kept as it was, for the implementation that wrote it.
        let written = serde_json::to_value(&request).unwrap();
        assert_eq!(written["userData"]["__crawlee"], json!({ "sessionId": "s1", "crawlDepth": "2", "custom": true }));
        // So are other values, as JS keeps them, with what was changed since.
        assert_eq!(written["errorMessages"], json!(["first", null, 42]));
        assert_eq!(written["headers"], json!({ "Accept": "text/html", "X-Count": 3, "X-Null": null }));
        let mut changed = request.clone();
        changed.push_error_message("second");
        changed.headers.insert("Accept".to_owned(), "*/*".to_owned());
        changed.headers.insert("X-New".to_owned(), "1".to_owned());
        let written = serde_json::to_value(&changed).unwrap();
        assert_eq!(written["errorMessages"], json!(["first", null, 42, "second"]));
        assert_eq!(written["headers"], json!({ "Accept": "*/*", "X-Count": 3, "X-Null": null, "X-New": "1" }));
        changed.error_messages.clear();
        changed.headers.shift_remove("X-Count");
        let written = serde_json::to_value(&changed).unwrap();
        assert_eq!(written["errorMessages"], json!([]));
        assert_eq!(written["headers"], json!({ "Accept": "*/*", "X-Null": null, "X-New": "1" }));
    }

    #[test]
    fn unique_keys() {
        assert_eq!(Request::new("https://example.com/a/").unique_key, "https://example.com/a");

        let extended = Request::builder("https://example.com/a")
            .method("post")
            .payload("{\"q\":1}")
            .use_extended_unique_key(true)
            .build()
            .unwrap();
        assert_eq!(extended.method, "POST");
        assert_eq!(extended.unique_key, format!("POST|{}|https://example.com/a", hash_payload("{\"q\":1}")));

        let random = Request::builder("https://example.com/a").always_enqueue(true).build().unwrap();
        assert!(random.unique_key.ends_with("|https://example.com/a"));
        assert_eq!(random.unique_key.len(), 17 + 1 + "https://example.com/a".len());

        assert_eq!(Request::builder("https://example.com").payload("x").build(), Err(RequestError::GetWithPayload));
    }

    #[test]
    fn request_id_matches_platform() {
        // Value produced by `uniqueKeyToRequestId` in Crawlee for JS.
        let id = unique_key_to_request_id("https://example.com");
        assert_eq!(id.len(), REQUEST_ID_LENGTH);
        assert!(id.chars().all(|c| c.is_ascii_alphanumeric()));
    }

    #[test]
    fn json_round_trip_keeps_crawlee_bag() {
        let request = Request::builder("https://example.com/x")
            .label("DETAIL")
            .crawl_depth(2)
            .enqueue_strategy(EnqueueStrategy::SameDomain)
            .build()
            .unwrap();

        let json = serde_json::to_value(&request).unwrap();
        assert_eq!(
            json,
            json!({
                "url": "https://example.com/x",
                "uniqueKey": "https://example.com/x",
                "method": "GET",
                "noRetry": false,
                "retryCount": 0,
                "errorMessages": [],
                "headers": {},
                "userData": { "label": "DETAIL", "__crawlee": { "crawlDepth": 2, "enqueueStrategy": "same-domain" } },
            })
        );

        let back: Request = serde_json::from_value(json).unwrap();
        assert_eq!(back, request);
    }

    #[test]
    fn deserializes_js_written_requests() {
        let back: Request = serde_json::from_value(json!({
            "id": "abc",
            "url": "https://example.com",
            "uniqueKey": "https://example.com",
            "method": "GET",
            "payload": null,
            "headers": null,
            "userData": { "__crawlee": { "state": 4, "futureField": true } },
            "handledAt": "2026-01-01T00:00:00.000Z"
        }))
        .unwrap();
        assert_eq!(back.crawlee.state, Some(4));
        assert_eq!(back.crawlee.extra.get("futureField"), Some(&json!(true)));
        assert!(back.is_handled());
        assert!(back.user_data.is_empty());
    }

    #[test]
    fn typed_user_data() {
        #[derive(Deserialize, PartialEq, Debug)]
        struct Data {
            label: String,
            page: u32,
        }
        let request = Request::builder("https://example.com")
            .user_data(&json!({ "page": 3 }))
            .unwrap()
            .label("LIST")
            .build()
            .unwrap();
        assert_eq!(request.user_data_as::<Data>().unwrap(), Data { label: "LIST".into(), page: 3 });
    }
}
