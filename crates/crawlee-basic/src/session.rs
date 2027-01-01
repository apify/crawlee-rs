//! Sessions and the session pool.
//!
//! A session is the unit of identity the crawler rotates when it gets blocked: it carries its
//! proxy and cookies and accumulates an error score.
//!
//! The pool is saved under `CRAWLEE_SESSION_POOL_STATE_{id}` in the record format of Crawlee for
//! JS (cookies included, in tough-cookie's format), so a resumed crawl keeps its sessions, unless
//! [`SessionPoolOptions::persistence_enabled`] is off.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use parking_lot::Mutex;
use rand::Rng as _;
use serde_json::{Map, Value, json};
use url::Url;

use crawlee_core::Services;
use crawlee_core::errors::{StateValidationError, StorageError, StorageResult};
use crawlee_core::recoverable_state::{BoxError, RecoverableState, RecoverableStateOptions};
use crawlee_core::storage::backend::StorageIdentifier;
use crawlee_core::storage::ordered_names::OrderedOwner;
use crawlee_http_client::{
    CookieJar, FingerprintBrowser as Browser, FingerprintDevice as Device, FingerprintPlatform as Platform,
    MemoryCookieJar, SessionFingerprint,
};

use crate::crawler::{CrawlerDescription, component_owner};
use crate::proxy::{ProxyInfo, ProxySource};

/// What a new session starts from (`SessionOptions`), with the defaults of Crawlee for JS: its
/// limits, and optionally its state.
#[derive(Clone, Debug)]
pub struct SessionOptions {
    /// Age after which the session is retired.
    pub max_age: Duration,
    /// The session is retired when its error score reaches this value.
    pub max_error_score: f64,
    /// How much a success lowers the error score.
    pub error_score_decrement: f64,
    /// Uses after which the session is retired.
    pub max_usage_count: u32,
    /// The fingerprint of every session. `None`: the pool gives each new session a random one
    /// ([`create_default_session_fingerprint`]).
    pub fingerprint: Option<SessionFingerprint>,
    /// The session's `user_data`; empty by default.
    pub user_data: Option<Map<String, Value>>,
    /// The session's cookies; a new [`MemoryCookieJar`] by default. Shared by every session made
    /// with it.
    pub cookie_jar: Option<Arc<dyn CookieJar>>,
    /// When the session was made; now by default.
    pub created_at: Option<DateTime<Utc>>,
    /// When the session expires; `created_at` plus `max_age` by default.
    pub expires_at: Option<DateTime<Utc>>,
    pub usage_count: u32,
    pub error_score: f64,
    pub retired: bool,
}

impl Default for SessionOptions {
    fn default() -> Self {
        SessionOptions {
            max_age: Duration::from_secs(3000),
            max_error_score: 3.0,
            error_score_decrement: 0.5,
            max_usage_count: 50,
            fingerprint: None,
            user_data: None,
            cookie_jar: None,
            created_at: None,
            expires_at: None,
            usage_count: 0,
            error_score: 0.0,
            retired: false,
        }
    }
}

const fn profile(browser: Browser, platform: Platform, device: Device) -> SessionFingerprint {
    SessionFingerprint { browser: Some(browser), platform: Some(platform), device: Some(device) }
}

/// The (browser, platform, device) combinations people actually run (`fingerprint.ts`).
pub(crate) const PROFILES: [SessionFingerprint; 12] = [
    profile(Browser::Chrome, Platform::Windows, Device::Desktop),
    profile(Browser::Firefox, Platform::Windows, Device::Desktop),
    profile(Browser::Edge, Platform::Windows, Device::Desktop),
    profile(Browser::Chrome, Platform::Macos, Device::Desktop),
    profile(Browser::Firefox, Platform::Macos, Device::Desktop),
    profile(Browser::Safari, Platform::Macos, Device::Desktop),
    profile(Browser::Edge, Platform::Macos, Device::Desktop),
    profile(Browser::Chrome, Platform::Linux, Device::Desktop),
    profile(Browser::Firefox, Platform::Linux, Device::Desktop),
    profile(Browser::Chrome, Platform::Android, Device::Mobile),
    profile(Browser::Firefox, Platform::Android, Device::Mobile),
    profile(Browser::Safari, Platform::Ios, Device::Mobile),
];

/// A random realistic fingerprint: the default of new sessions (`createDefaultSessionFingerprint`).
pub fn create_default_session_fingerprint() -> SessionFingerprint {
    PROFILES[rand::rng().random_range(0..PROFILES.len())]
}

#[derive(Debug)]
struct SessionState {
    error_score: f64,
    usage_count: u32,
    retired: bool,
}

/// The status codes that mean the session is blocked, by default (`BLOCKED_STATUS_CODES`).
pub const BLOCKED_STATUS_CODES: [u16; 3] = [401, 403, 429];

/// What the crawler uses of a session (`ISession`): its identity (an id, a proxy, cookies and a
/// fingerprint) and its health. [`Session`] is the one a [`SessionPool`] makes; a
/// [`SessionSource`] of one's own may hand out sessions of its own type, which handlers get back
/// with `downcast` or `downcast_ref` of `dyn CrawlerSession`.
pub trait CrawlerSession: std::any::Any + std::fmt::Debug + Send + Sync {
    fn id(&self) -> &str;

    /// The session's cookies (`cookieJar`).
    fn cookie_jar(&self) -> &Arc<dyn CookieJar>;

    /// The session's proxy (`proxyInfo`); `None` to connect directly.
    fn proxy_info(&self) -> Option<&ProxyInfo>;

    /// The browser-like profile the session impersonates (`fingerprint`). HTTP clients that derive
    /// state from it (such as the impit browser version) keep that state per `Arc`, so per session.
    fn fingerprint(&self) -> Option<Arc<SessionFingerprint>>;

    /// Whether the session may be used for another request (`isUsable`).
    fn is_usable(&self) -> bool;

    /// Whether the session got blocked (`isBlocked`).
    fn is_blocked(&self) -> bool;

    /// A request with the session succeeded (`markGood`).
    fn mark_good(&self);

    /// A request with the session failed (`markBad`).
    fn mark_bad(&self);

    /// Takes the session out of rotation for good (`retire`).
    fn retire(&self);
}

impl dyn CrawlerSession {
    /// The session as its concrete type, such as [`Session`].
    pub fn downcast<T: CrawlerSession>(self: Arc<Self>) -> Result<Arc<T>, Arc<Self>> {
        let any: Arc<dyn std::any::Any + Send + Sync> = self.clone();
        any.downcast().map_err(|_| self)
    }

    /// A reference to the session as its concrete type, such as [`Session`].
    pub fn downcast_ref<T: CrawlerSession>(&self) -> Option<&T> {
        (self as &dyn std::any::Any).downcast_ref()
    }
}

/// One identity: an id, a proxy, a cookie jar and a health score.
#[derive(Debug)]
pub struct Session {
    id: String,
    cookie_jar: Arc<dyn CookieJar>,
    proxy_info: Option<ProxyInfo>,
    fingerprint: Mutex<Option<Arc<SessionFingerprint>>>,
    created_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    options: SessionOptions,
    user_data: Mutex<Map<String, Value>>,
    state: Mutex<SessionState>,
}

/// Where a huge `max_age` saturates: the latest time an RFC 3339 timestamp (and so the saved
/// `expiresAt`) can hold.
fn latest_expiry() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("9999-12-31T23:59:59.999Z").map_or(DateTime::<Utc>::MAX_UTC, |time| time.to_utc())
}

fn iso(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// The proxy as JS saves it, without its password: saved state must not leak proxy
/// credentials, and the proxy source restores them.
fn proxy_info_json(proxy: &ProxyInfo) -> Value {
    let mut json = json!({
        "hostname": proxy.hostname,
        // A string, `''` for the scheme's default port, as JS saves `new URL().port`.
        "port": proxy.port.map(|port| port.to_string()).unwrap_or_default(),
        "username": proxy.username,
    });
    // As JS: a password is left out, and the URL saved without it, as `new URL().href` writes it.
    let url = match proxy.password.as_deref() {
        Some("") => {
            json["password"] = "".into();
            proxy.url.clone()
        }
        Some(_) => match Url::parse(&proxy.url) {
            Ok(mut url) => {
                let _ = url.set_password(None);
                url.into()
            }
            Err(_) => proxy.url.clone(),
        },
        None => proxy.url.clone(),
    };
    json["url"] = url.into();
    if proxy.ignore_tls_errors {
        json["ignoreTlsErrors"] = true.into();
    }
    json
}

/// What a saved session is recreated from (`{ ...sessionState, createdAt, expiresAt }` in JS): the
/// pool's session options, overridden by the saved state of the session.
fn restored_session(record: &Value, mut options: SessionOptions) -> Result<CreateSessionOptions, BoxError> {
    let time = |field: &str| -> Result<DateTime<Utc>, BoxError> {
        let text = record[field].as_str().ok_or_else(|| format!("the session has no `{field}`"))?;
        Ok(DateTime::parse_from_rfc3339(text)?.with_timezone(&Utc))
    };
    // A missing id gets a new one, as the `Session` constructor gives it in JS.
    let id = match record["id"].as_str() {
        Some(id) => id.to_owned(),
        None => new_session_id(),
    };
    // A saved password (older records have one) is kept; a left-out one stays to be restored.
    let saved = &record["proxyInfo"];
    let proxy_url = saved["url"].as_str();
    let proxy_info = proxy_url.map(|url| Ok::<_, BoxError>((url, Url::parse(url)?))).transpose()?.map(|(text, url)| {
        let proxy = ProxyInfo::from_url(url);
        ProxyInfo {
            url: text.to_owned(),
            ignore_tls_errors: saved["ignoreTlsErrors"].as_bool().unwrap_or(false),
            password: saved["password"].as_str().map(|_| proxy.password.clone().unwrap_or_default()),
            ..proxy
        }
    });
    if let Some(value) = record["maxErrorScore"].as_f64() {
        options.max_error_score = value;
    }
    if let Some(value) = record["errorScoreDecrement"].as_f64() {
        options.error_score_decrement = value;
    }
    if let Some(value) = record["maxUsageCount"].as_u64() {
        options.max_usage_count = u32::try_from(value).unwrap_or(u32::MAX);
    }
    options.created_at = Some(time("createdAt")?);
    options.expires_at = Some(time("expiresAt")?);
    options.cookie_jar = Some(Arc::new(MemoryCookieJar::from_json(&record["cookieJar"])));
    options.fingerprint = SessionFingerprint::from_json(&record["fingerprint"])
        .or(options.fingerprint)
        .or_else(|| Some(create_default_session_fingerprint()));
    options.user_data = Some(record["userData"].as_object().cloned().unwrap_or_default());
    options.error_score = record["errorScore"].as_f64().unwrap_or(0.0);
    options.usage_count = record["usageCount"].as_u64().map_or(0, |n| u32::try_from(n).unwrap_or(u32::MAX));
    options.retired = record["retired"].as_bool().unwrap_or(false);
    Ok(CreateSessionOptions { id, proxy_info, session_options: options })
}

/// A new session id: `session_` and 10 random characters.
fn new_session_id() -> String {
    format!("session_{}", crawlee_core::request::crypto_random_object_id(10))
}

impl Session {
    pub fn new(id: String, proxy_info: Option<ProxyInfo>, mut options: SessionOptions) -> Self {
        let created_at = options.created_at.unwrap_or_else(Utc::now);
        // Anchored to `createdAt`, as in JS.
        let expires_at = options.expires_at.unwrap_or_else(|| {
            chrono::Duration::from_std(options.max_age)
                .ok()
                .and_then(|max_age| created_at.checked_add_signed(max_age))
                .map_or_else(latest_expiry, |expires_at| expires_at.min(latest_expiry()))
        });
        let state = SessionState {
            error_score: options.error_score,
            usage_count: options.usage_count,
            retired: options.retired,
        };
        Session {
            id,
            cookie_jar: options.cookie_jar.take().unwrap_or_else(|| Arc::new(MemoryCookieJar::new())),
            proxy_info,
            fingerprint: Mutex::new(options.fingerprint.map(Arc::new)),
            created_at,
            expires_at,
            user_data: Mutex::new(options.user_data.take().unwrap_or_default()),
            options,
            state: Mutex::new(state),
        }
    }

    /// The session as Crawlee for JS saves it (`Session.getState()`).
    pub fn to_state(&self) -> Value {
        let state = self.state.lock();
        let mut record = json!({
            "id": self.id,
            "cookieJar": self.cookie_jar.to_json(),
            "userData": *self.user_data.lock(),
            "maxErrorScore": self.options.max_error_score,
            "errorScoreDecrement": self.options.error_score_decrement,
            "expiresAt": iso(self.expires_at),
            "createdAt": iso(self.created_at),
            "usageCount": state.usage_count,
            "maxUsageCount": self.options.max_usage_count,
            "errorScore": state.error_score,
            "retired": state.retired,
        });
        // Left out without one, as `JSON.stringify` leaves out `undefined`: JS does not read a `null`.
        if let Some(proxy_info) = &self.proxy_info {
            record["proxyInfo"] = proxy_info_json(proxy_info);
        }
        if let Some(fingerprint) = self.fingerprint.lock().as_deref() {
            record["fingerprint"] = fingerprint.to_json();
        }
        record
    }

    /// Custom data kept with the session (and saved with it).
    pub fn user_data(&self) -> parking_lot::MutexGuard<'_, Map<String, Value>> {
        self.user_data.lock()
    }

    /// Replaces the fingerprint (`session.fingerprint = ...`); it is saved with the session. The
    /// requests sent from then on use it.
    pub fn set_fingerprint(&self, fingerprint: Option<SessionFingerprint>) {
        *self.fingerprint.lock() = fingerprint.map(Arc::new);
    }

    pub fn error_score(&self) -> f64 {
        self.state.lock().error_score
    }

    pub fn usage_count(&self) -> u32 {
        self.state.lock().usage_count
    }

    pub fn is_retired(&self) -> bool {
        self.state.lock().retired
    }

    /// The error score at which the session counts as blocked (`maxErrorScore`).
    pub fn max_error_score(&self) -> f64 {
        self.options.max_error_score
    }

    /// How much a success lowers the error score (`errorScoreDecrement`).
    pub fn error_score_decrement(&self) -> f64 {
        self.options.error_score_decrement
    }

    /// How many uses the session has (`maxUsageCount`).
    pub fn max_usage_count(&self) -> u32 {
        self.options.max_usage_count
    }

    /// When the session was created (`createdAt`).
    pub fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }

    /// When the session expires (`expiresAt`).
    pub fn expires_at(&self) -> DateTime<Utc> {
        self.expires_at
    }

    /// The cookies of the session for `url`, as a `Cookie` header value (`getCookieString`);
    /// empty when none applies.
    pub async fn get_cookie_string(&self, url: &Url) -> anyhow::Result<String> {
        self.cookie_jar.get_cookie_string(url).await
    }

    /// Stores a cookie given in `Set-Cookie` syntax, as if `url` had set it (`setCookie`). A
    /// cookie that cannot be stored is logged, as in JS.
    pub async fn set_cookie(&self, raw_cookie: &str, url: &Url) {
        if let Err(error) = self.cookie_jar.set_cookie(raw_cookie, url).await {
            tracing::warn!(url = %url, error = %error, "Could not set cookie.");
        }
    }

    pub fn is_expired(&self) -> bool {
        Utc::now() >= self.expires_at
    }

    pub fn is_max_usage_reached(&self) -> bool {
        self.state.lock().usage_count >= self.options.max_usage_count
    }

    fn usable(&self, state: &SessionState) -> bool {
        !state.retired
            && state.error_score < self.options.max_error_score
            && state.usage_count < self.options.max_usage_count
            && Utc::now() < self.expires_at
    }

    /// Makes an unusable session's state terminal. Unlike `retire`, the error score is left alone,
    /// so that `is_blocked` keeps telling a burned identity from one that ran out of uses.
    fn maybe_self_retire(&self, state: &mut SessionState) {
        if !self.usable(state) {
            state.retired = true;
        }
    }
}

impl CrawlerSession for Session {
    fn id(&self) -> &str {
        &self.id
    }

    fn cookie_jar(&self) -> &Arc<dyn CookieJar> {
        &self.cookie_jar
    }

    fn proxy_info(&self) -> Option<&ProxyInfo> {
        self.proxy_info.as_ref()
    }

    fn fingerprint(&self) -> Option<Arc<SessionFingerprint>> {
        self.fingerprint.lock().clone()
    }

    /// Whether the pool may hand this session out: not retired, blocked, used up or expired.
    fn is_usable(&self) -> bool {
        self.usable(&self.state.lock())
    }

    fn is_blocked(&self) -> bool {
        self.state.lock().error_score >= self.options.max_error_score
    }

    /// The request succeeded: count the use and lower the error score. Retires the session when
    /// it is no longer usable (used up or expired). Does nothing to a retired session.
    fn mark_good(&self) {
        let mut state = self.state.lock();
        if state.retired {
            return;
        }
        state.usage_count += 1;
        if state.error_score > 0.0 {
            state.error_score -= self.options.error_score_decrement;
        }
        self.maybe_self_retire(&mut state);
    }

    /// The request failed: count the use and raise the error score. Retires the session when it
    /// is no longer usable.
    fn mark_bad(&self) {
        let mut state = self.state.lock();
        state.error_score += 1.0;
        state.usage_count += 1;
        self.maybe_self_retire(&mut state);
    }

    /// Takes the session out of rotation for good: adds the maximum error score and counts a use.
    /// Retiring a session that is already retired and blocked does nothing.
    fn retire(&self) {
        let mut state = self.state.lock();
        if state.retired && state.error_score >= self.options.max_error_score {
            return;
        }
        state.error_score += self.options.max_error_score;
        state.usage_count += 1;
        state.retired = true;
    }
}

/// How the pool picks the session for the next request (`sessionReuseStrategy`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SessionReuseStrategy {
    /// Fills the pool up to its maximum size, then picks a random usable session.
    #[default]
    Random,
    /// Fills the pool up to its maximum size, then cycles through the sessions in order.
    RoundRobin,
    /// Reuses the first usable session until it is retired, then moves on to the next one.
    UseUntilFailure,
}

/// What a [`CreateSessionFunction`] makes a session from (`{ sessionOptions }` in JS).
#[derive(Clone, Debug)]
pub struct CreateSessionOptions {
    /// The [`NewSessionOptions::id`], the id of a restored session, or a new one: `session_` and
    /// 10 random characters.
    pub id: String,
    /// The [`NewSessionOptions::proxy_info`], or the proxy of a restored session, saved without
    /// its password.
    pub proxy_info: Option<ProxyInfo>,
    /// The pool's session options (or [`NewSessionOptions::session_options`]), with the
    /// fingerprint for this session set; for a restored session, with its saved state.
    pub session_options: SessionOptions,
}

/// Per-call overrides of the session options of [`SessionPool::new_session`].
#[derive(Clone, Debug, Default)]
pub struct NewSessionOptions {
    /// The session's id; `None`: `session_` and 10 random characters.
    pub id: Option<String>,
    /// The session's proxy; `None`: no proxy, unless the [`CreateSessionFunction`] gives it one
    /// (a crawler's own pool takes them from its proxy configuration).
    pub proxy_info: Option<ProxyInfo>,
    /// The session's limits; `None`: the pool's.
    pub session_options: Option<SessionOptions>,
}

/// Makes the pool's sessions instead of [`Session::new`] (`createSessionFunction`), possibly
/// asynchronously: new ones, and those restored from the saved state of the pool. An error fails
/// the request the session was for, or, restoring, the pool's
/// [`initialize`](SessionPool::initialize). Make one from a closure with
/// [`create_session_function`].
pub type CreateSessionFunction =
    Arc<dyn Fn(CreateSessionOptions) -> futures::future::BoxFuture<'static, anyhow::Result<Session>> + Send + Sync>;

/// A [`CreateSessionFunction`] from an async closure.
///
/// ```
/// use crawlee_basic::session::{CreateSessionOptions, Session, SessionPoolOptions, create_session_function};
///
/// let options = SessionPoolOptions {
///     create_session_function: Some(create_session_function(|options: CreateSessionOptions| async move {
///         Ok(Session::new(options.id, options.proxy_info, options.session_options))
///     })),
///     ..Default::default()
/// };
/// ```
pub fn create_session_function<F, Fut>(create: F) -> CreateSessionFunction
where
    F: Fn(CreateSessionOptions) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = anyhow::Result<Session>> + Send + 'static,
{
    Arc::new(move |options| Box::pin(create(options)))
}

/// The [`CreateSessionFunction`] of a crawler's own pool: a [`Session`] whose proxy `proxies`
/// gives, for the proxy the session was given or saved with (`newProxyInfo(proxyInfo)`).
pub(crate) fn proxied_session_function(proxies: Arc<dyn ProxySource>) -> CreateSessionFunction {
    create_session_function(move |options: CreateSessionOptions| {
        let proxies = proxies.clone();
        async move {
            let proxy_info = proxies.new_proxy_info(options.proxy_info).await?;
            Ok(Session::new(options.id, proxy_info, options.session_options))
        }
    })
}

/// Pool options, with the defaults of Crawlee for JS.
#[derive(Clone)]
pub struct SessionPoolOptions {
    pub max_pool_size: usize,
    pub session_options: SessionOptions,
    pub session_reuse_strategy: SessionReuseStrategy,
    pub create_session_function: Option<CreateSessionFunction>,
    /// Restore the pool from its saved state when the crawl starts and save it on every
    /// `PersistState` event and at the end (`persistenceOptions.enable`, default `true`). Off,
    /// the pool lives in memory only: for sessions that only keep HTTP clients and their
    /// connections, saving them is wasted work.
    pub persistence_enabled: bool,
    /// The key the pool is saved under (`persistStateKey`); `None`:
    /// `CRAWLEE_SESSION_POOL_STATE_{id}`.
    pub persist_state_key: Option<String>,
    /// The id of the key-value store the pool is saved to (`persistStateKeyValueStoreId`);
    /// `None`: the default store.
    pub persist_state_key_value_store_id: Option<String>,
}

impl Default for SessionPoolOptions {
    fn default() -> Self {
        SessionPoolOptions {
            max_pool_size: 1000,
            session_options: SessionOptions::default(),
            session_reuse_strategy: SessionReuseStrategy::default(),
            create_session_function: None,
            persistence_enabled: true,
            persist_state_key: None,
            persist_state_key_value_store_id: None,
        }
    }
}

impl std::fmt::Debug for SessionPoolOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionPoolOptions")
            .field("max_pool_size", &self.max_pool_size)
            .field("session_options", &self.session_options)
            .field("session_reuse_strategy", &self.session_reuse_strategy)
            .field("create_session_function", &self.create_session_function.is_some())
            .field("persistence_enabled", &self.persistence_enabled)
            .field("persist_state_key", &self.persist_state_key)
            .field("persist_state_key_value_store_id", &self.persist_state_key_value_store_id)
            .finish()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SessionPoolError {
    #[error("Cannot add session with id '{0}' as it already exists in the pool")]
    AlreadyExists(String),
    /// The pool could not be set up (restored from its saved record).
    #[error(transparent)]
    Storage(#[from] StorageError),
}

#[derive(Default)]
struct PoolState {
    sessions: Vec<Arc<Session>>,
    round_robin_index: usize,
    /// The saved sessions, in their saved order, waiting for [`SessionPool::initialize`] to
    /// recreate them through the [`CreateSessionFunction`], which may be async.
    restored: Option<Vec<CreateSessionOptions>>,
}

impl PoolState {
    fn remove_retired_sessions(&mut self) {
        self.sessions.retain(|session| {
            let usable = session.is_usable();
            if !usable {
                tracing::debug!("Removed Session - {}", session.id());
            }
            usable
        });
    }
}

/// Hands out the sessions of a crawler (`ISessionPool`): a [`SessionPool`], or an implementation
/// of one's own, whose sessions may be of a type of its own. One that creates a new session for
/// every request, and keeps none, is how a crawler goes without a session pool.
///
/// A `SessionPool` has its state saved and restored by the crawler, whoever built it (only one the
/// crawler built is reset when it runs again). Any other source manages its own state.
#[async_trait::async_trait]
pub trait SessionSource: std::any::Any + Send + Sync {
    /// A usable session: the one with `session_id`, if the source still has it and it is usable,
    /// or, without an id, one the source picks or creates. `None` fails the request with
    /// [`MissingSessionError`](crate::MissingSessionError), which is retried.
    async fn get_session(&self, session_id: Option<&str>) -> anyhow::Result<Option<Arc<dyn CrawlerSession>>>;
}

impl dyn SessionSource {
    /// The source as its concrete type, such as [`SessionPool`].
    pub fn downcast<T: SessionSource>(self: Arc<Self>) -> Result<Arc<T>, Arc<Self>> {
        let any: Arc<dyn std::any::Any + Send + Sync> = self.clone();
        any.downcast().map_err(|_| self)
    }

    /// A reference to the source as its concrete type, such as [`SessionPool`].
    pub fn downcast_ref<T: SessionSource>(&self) -> Option<&T> {
        (self as &dyn std::any::Any).downcast_ref()
    }
}

#[async_trait::async_trait]
impl SessionSource for SessionPool {
    async fn get_session(&self, session_id: Option<&str>) -> anyhow::Result<Option<Arc<dyn CrawlerSession>>> {
        let session = match session_id {
            Some(id) => self.get_session_by_id(id).await,
            None => Some(SessionPool::get_session(self).await?),
        };
        Ok(session.map(|session| session as Arc<dyn CrawlerSession>))
    }
}

/// Hands out sessions: new ones until the pool is full, then usable ones picked by the
/// [`SessionReuseStrategy`], replacing sessions that are no longer usable.
pub struct SessionPool {
    id: String,
    /// Whom the record is claimed for, when its key comes from the creation order.
    ordered_owner: Option<OrderedOwner>,
    options: SessionPoolOptions,
    /// Shared with the conversions of the pool's [`RecoverableState`].
    state: Arc<Mutex<PoolState>>,
    /// Hands out one session at a time, so that sessions being created count against the
    /// maximum pool size (the `AsyncQueue` of `getSession` in JS).
    queue: tokio::sync::Mutex<()>,
    /// Saves and restores the pool, from its first [`initialize`](Self::initialize).
    persistence: Mutex<Option<RecoverableState<()>>>,
    /// Whether the pool is set up (`#initPromise`), until [`teardown`](Self::teardown). Its lock
    /// sets it up once, whoever asks at the same time.
    initialized: tokio::sync::Mutex<bool>,
}

impl std::fmt::Debug for SessionPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionPool").field("options", &self.options).finish_non_exhaustive()
    }
}

impl SessionPool {
    /// A pool with the next process-wide id: `"0"` for the first pool, as in JS.
    pub fn new(options: SessionPoolOptions) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let ordered_owner = options.persist_state_key.is_none().then(|| component_owner("SessionPool", None));
        let pool = Self::with_id(NEXT_ID.fetch_add(1, Ordering::Relaxed).to_string(), options);
        SessionPool { ordered_owner, ..pool }
    }

    /// Marks the pool as built by `crawler` (`markBuiltBy`), which its record is then claimed for
    /// when its key comes from the creation order.
    pub(crate) fn built_by(mut self, crawler: &CrawlerDescription) -> Self {
        if self.ordered_owner.is_some() {
            self.ordered_owner = Some(component_owner("SessionPool", Some(crawler)));
        }
        self
    }

    pub fn with_id(id: impl Into<String>, options: SessionPoolOptions) -> Self {
        SessionPool {
            id: id.into(),
            ordered_owner: None,
            options,
            state: Arc::default(),
            queue: tokio::sync::Mutex::new(()),
            persistence: Mutex::new(None),
            initialized: tokio::sync::Mutex::new(false),
        }
    }

    /// A pool, with the next process-wide id, that is saved and restored through `services`
    /// from the start. A pool made with [`new`](Self::new) is set up on its first use through
    /// the global services ([`Services::global`]), as in JS, unless a crawler or
    /// [`initialize`](Self::initialize) sets it up with others before.
    pub async fn open(options: SessionPoolOptions, services: &Services) -> StorageResult<Arc<Self>> {
        let pool = Arc::new(Self::new(options));
        pool.initialize(services).await?;
        Ok(pool)
    }

    /// Saves and restores the pool through `services` (`#ensureInitialized`): the saved record is
    /// restored the first time, and the pool is then saved on every `PersistState` event until
    /// [`teardown`](Self::teardown). However many crawlers use the pool, it is set up once, so a
    /// crawler that starts later does not restore the record over the sessions in use. The
    /// pool's public methods call it with the global services.
    ///
    /// The saved sessions are recreated by the [`CreateSessionFunction`]; when it fails, the pool
    /// starts empty and this fails with [`StorageError::StateValidation`], as a record that cannot
    /// be read does.
    pub async fn initialize(&self, services: &Services) -> StorageResult<()> {
        let mut initialized = self.initialized.lock().await;
        if *initialized {
            return Ok(());
        }
        let existing = self.persistence.lock().clone();
        let state = match existing {
            Some(state) => state,
            None => {
                let state = self.recoverable_state(services).await?;
                self.persistence.lock().get_or_insert(state).clone()
            }
        };
        // Set up even when the record cannot be restored: the pool goes on without it. Not when its
        // key belongs to another owner, which the next use then reports again.
        let restored = state.initialize().await;
        *initialized = state.is_initialized();
        restored?;
        self.finish_restore().await.map_err(|source| {
            StorageError::StateValidation(StateValidationError {
                persist_state_key: self.persist_state_key(),
                source: source.into(),
            })
        })
    }

    /// The pool set up, through the global services unless it already is. A pool that is not
    /// saved has nothing to set up.
    async fn ensure_initialized(&self) -> StorageResult<()> {
        if !self.persistence_enabled() || *self.initialized.lock().await {
            return Ok(());
        }
        self.initialize(Services::global()).await
    }

    /// The pool's state as saved: its record, from the pool's sessions.
    async fn recoverable_state(&self, services: &Services) -> StorageResult<RecoverableState<()>> {
        let mut options = RecoverableStateOptions::new(self.persist_state_key(), || ())
            .persistence_enabled(self.persistence_enabled())
            .ordered_key_owner(self.ordered_owner.clone());
        if self.persistence_enabled() && self.options.persist_state_key_value_store_id.is_some() {
            options = options.key_value_store(services.open_key_value_store(&self.persist_state_store()).await?);
        }
        let (saving, restoring) = (self.state.clone(), self.state.clone());
        let session_options = self.options.session_options.clone();
        let options = options
            .serialize(move |_| Ok(pool_record(&saving.lock())))
            .deserialize(move |record| restore_pool(&restoring, &session_options, record));
        Ok(RecoverableState::new(services, options))
    }

    /// Recreates the restored sessions through the [`CreateSessionFunction`] (the decoding of the
    /// pool's state in JS), keeping those that are usable and have a proxy that can authenticate.
    async fn finish_restore(&self) -> anyhow::Result<()> {
        let Some(restored) = self.state.lock().restored.take() else {
            return Ok(());
        };
        let mut sessions = Vec::with_capacity(restored.len());
        for options in restored {
            let session = self.make_session(options).await?;
            // A proxy password left out of the saved state that the create function did not give
            // back would fail the proxy's authentication.
            if session.is_usable() && !lost_proxy_password(&session) {
                sessions.push(Arc::new(session));
            }
        }
        tracing::debug!("{} active sessions loaded from the key-value store", sessions.len());
        self.state.lock().sessions.splice(0..0, sessions);
        Ok(())
    }

    /// Stops saving the pool on events and saves it one last time (`teardown`). For whoever owns
    /// the pool: a crawler tears down only a pool it built. Using the pool again needs another
    /// [`initialize`](Self::initialize).
    pub async fn teardown(&self) {
        let mut initialized = self.initialized.lock().await;
        if !*initialized {
            return;
        }
        let state = self.persistence.lock().clone();
        if let Some(state) = state {
            state.teardown().await;
        }
        // The next use sets the pool up again, resuming the saving, as in JS.
        *initialized = false;
    }

    /// Saves the pool now (`persistState`); nothing to do before [`initialize`](Self::initialize).
    /// A failure is logged as a warning, as in JS.
    pub async fn persist_state(&self) {
        if !self.persistence_enabled() {
            return;
        }
        if let Err(error) = self.ensure_initialized().await {
            tracing::warn!(error = %error, "Failed to persist the session pool stats to {}", self.persist_state_key());
            return;
        }
        let state = self.persistence.lock().clone();
        if let Some(state) = state
            && let Err(error) = state.persist_state().await
        {
            tracing::warn!(error = %error, "Failed to persist the session pool stats to {}", self.persist_state_key());
        }
    }

    /// Discards every session, usable or retired (`reset`). The saved record is left alone:
    /// [`reset_store`](Self::reset_store) deletes it.
    pub fn reset(&self) {
        *self.state.lock() = PoolState::default();
    }

    /// Deletes the saved record (`resetStore`). Fails while the pool is saved on events: call
    /// [`teardown`](Self::teardown) first.
    pub async fn reset_store(&self) -> StorageResult<()> {
        let state = self.persistence.lock().clone();
        match state {
            Some(state) => state.reset_store().await,
            None => Ok(()),
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    /// The key the pool is saved under ([`SessionPoolOptions::persist_state_key`]).
    pub fn persist_state_key(&self) -> String {
        match &self.options.persist_state_key {
            Some(key) => key.clone(),
            None => format!("CRAWLEE_SESSION_POOL_STATE_{}", self.id),
        }
    }

    /// The key-value store the pool is saved to
    /// ([`SessionPoolOptions::persist_state_key_value_store_id`]).
    pub fn persist_state_store(&self) -> StorageIdentifier {
        match &self.options.persist_state_key_value_store_id {
            Some(id) => StorageIdentifier::id(id.clone()),
            None => StorageIdentifier::Default,
        }
    }

    /// Whether the pool is restored and saved ([`SessionPoolOptions::persistence_enabled`]).
    pub fn persistence_enabled(&self) -> bool {
        self.options.persistence_enabled
    }

    async fn create_session(&self) -> anyhow::Result<Arc<Session>> {
        self.create_session_with(NewSessionOptions::default()).await
    }

    /// A new session made by the pool's [`CreateSessionFunction`], with `overrides` applied.
    async fn create_session_with(&self, overrides: NewSessionOptions) -> anyhow::Result<Arc<Session>> {
        let id = overrides.id.unwrap_or_else(new_session_id);
        let mut session_options = overrides.session_options.unwrap_or_else(|| self.options.session_options.clone());
        session_options.fingerprint =
            session_options.fingerprint.or_else(|| Some(create_default_session_fingerprint()));
        let options = CreateSessionOptions { id, proxy_info: overrides.proxy_info, session_options };
        let session = self.make_session(options).await?;
        tracing::debug!("Created new Session - {}", session.id());
        Ok(Arc::new(session))
    }

    /// A session from the [`CreateSessionFunction`], or [`Session::new`] without one.
    async fn make_session(&self, options: CreateSessionOptions) -> anyhow::Result<Session> {
        match &self.options.create_session_function {
            Some(create) => create(options).await,
            None => Ok(Session::new(options.id, options.proxy_info, options.session_options)),
        }
    }

    fn has_space_for_session(&self, state: &PoolState) -> bool {
        state.sessions.len() < self.options.max_pool_size.max(1)
    }

    /// The session the strategy reuses, or `None` when a new one should be created.
    fn pick_session(&self, state: &mut PoolState) -> Option<Arc<Session>> {
        let strategy = self.options.session_reuse_strategy;
        if strategy == SessionReuseStrategy::UseUntilFailure {
            return state.sessions.iter().find(|session| session.is_usable()).cloned();
        }
        if self.has_space_for_session(state) {
            return None;
        }
        let index = match strategy {
            SessionReuseStrategy::RoundRobin => {
                let index = state.round_robin_index % state.sessions.len();
                state.round_robin_index = index + 1;
                index
            }
            _ => rand::rng().random_range(0..state.sessions.len()),
        };
        let picked = &state.sessions[index];
        picked.is_usable().then(|| picked.clone())
    }

    /// A session for the next request: a usable one the strategy picks, or a new one. Fails when
    /// the proxy source or the [`CreateSessionFunction`] does.
    pub async fn get_session(&self) -> anyhow::Result<Arc<Session>> {
        self.ensure_initialized().await?;
        let _turn = self.queue.lock().await;
        {
            let mut state = self.state.lock();
            if let Some(session) = self.pick_session(&mut state) {
                return Ok(session);
            }
            if !self.has_space_for_session(&state) {
                state.remove_retired_sessions();
            }
        }
        let session = self.create_session().await?;
        self.state.lock().sessions.push(session.clone());
        Ok(session)
    }

    /// Adds a session to the pool, also beyond the maximum pool size. A full pool first drops its
    /// sessions that are no longer usable.
    ///
    /// A session with the same id is replaced when it is no longer usable (retired, expired or used
    /// up), otherwise [`SessionPoolError::AlreadyExists`] is returned.
    pub async fn add_session(&self, session: Session) -> Result<Arc<Session>, SessionPoolError> {
        self.ensure_initialized().await?;
        let mut state = self.state.lock();
        if let Some(index) = state.sessions.iter().position(|existing| existing.id() == session.id()) {
            if state.sessions[index].is_usable() {
                return Err(SessionPoolError::AlreadyExists(session.id));
            }
            let removed = state.sessions.remove(index);
            tracing::debug!("Removed Session - {}", removed.id());
        }
        if !self.has_space_for_session(&state) {
            state.remove_retired_sessions();
        }
        tracing::debug!("Adding new Session - {}", session.id());
        let session = Arc::new(session);
        state.sessions.push(session.clone());
        Ok(session)
    }

    /// Makes a session with `options` overriding the pool's, through the pool's
    /// [`CreateSessionFunction`], and adds it as [`add_session`](Self::add_session) does
    /// (`addSession(options)` in JS): also beyond the maximum pool size, replacing a session of
    /// the same id that is no longer usable.
    pub async fn add_session_with(&self, options: NewSessionOptions) -> anyhow::Result<Arc<Session>> {
        self.ensure_initialized().await?;
        if let Some(id) = &options.id {
            let mut state = self.state.lock();
            if let Some(index) = state.sessions.iter().position(|existing| existing.id() == id) {
                if state.sessions[index].is_usable() {
                    return Err(SessionPoolError::AlreadyExists(id.clone()).into());
                }
                let removed = state.sessions.remove(index);
                tracing::debug!("Removed Session - {}", removed.id());
            }
        }
        {
            let mut state = self.state.lock();
            if !self.has_space_for_session(&state) {
                state.remove_retired_sessions();
            }
        }
        let session = self.create_session_with(options).await?;
        tracing::debug!("Adding new Session - {}", session.id());
        self.state.lock().sessions.push(session.clone());
        Ok(session)
    }

    /// The usable session with this id, if any (`getSession(sessionId)` in JS). The crawler fails
    /// a request bound to a session that is missing here with `MissingSessionError`.
    pub async fn get_session_by_id(&self, id: &str) -> Option<Arc<Session>> {
        if let Err(error) = self.ensure_initialized().await {
            tracing::warn!(error = %error, "Failed to set up the session pool");
        }
        self.state.lock().sessions.iter().find(|session| session.id() == id && session.is_usable()).cloned()
    }

    /// Creates a session with `options` overriding the pool's, and adds it to the pool, also
    /// beyond the maximum pool size (`newSession`). As in Crawlee for JS, the id is not checked
    /// against the sessions already in the pool.
    pub async fn new_session(&self, options: NewSessionOptions) -> anyhow::Result<Arc<Session>> {
        self.ensure_initialized().await?;
        let session = self.create_session_with(options).await?;
        self.state.lock().sessions.push(session.clone());
        Ok(session)
    }

    /// The number of usable sessions (`usableSessionsCount`).
    pub async fn usable_count(&self) -> StorageResult<usize> {
        self.ensure_initialized().await?;
        Ok(self.state.lock().sessions.iter().filter(|session| session.is_usable()).count())
    }

    /// The number of sessions no longer usable (`retiredSessionsCount`).
    pub async fn retired_count(&self) -> StorageResult<usize> {
        self.ensure_initialized().await?;
        Ok(self.state.lock().sessions.iter().filter(|session| !session.is_usable()).count())
    }

    /// The pool as it is saved (`getState`).
    pub async fn get_state(&self) -> StorageResult<Value> {
        self.ensure_initialized().await?;
        Ok(pool_record(&self.state.lock()))
    }
}

/// The record of a pool (`#buildPersistedState`).
fn pool_record(state: &PoolState) -> Value {
    let sessions = &state.sessions;
    let usable = sessions.iter().filter(|session| session.is_usable()).count();
    json!({
        "usableSessionsCount": usable,
        "retiredSessionsCount": sessions.len() - usable,
        "sessions": sessions.iter().map(|session| session.to_state()).collect::<Vec<_>>(),
    })
}

/// Reads the saved sessions; [`SessionPool::initialize`] then recreates them, keeping only the
/// usable ones. A session saved without a fingerprint gets the default one, as a new session
/// would.
fn restore_pool(state: &Mutex<PoolState>, session_options: &SessionOptions, record: Value) -> Result<(), BoxError> {
    let saved = record["sessions"].as_array().ok_or("the record has no `sessions`")?;
    let restored =
        saved.iter().map(|saved| restored_session(saved, session_options.clone())).collect::<Result<Vec<_>, _>>()?;
    let mut state = state.lock();
    state.sessions = Vec::new();
    state.round_robin_index = 0;
    state.restored = Some(restored);
    Ok(())
}

/// In-memory global services, through which the pools of unit tests are set up: the default
/// ones would write to `./storage`.
#[cfg(test)]
pub(crate) fn memory_globals() {
    let _ = Services::set_global(Services::in_memory());
}

/// Whether the session's proxy lost its password when saved, and would fail its authentication.
fn lost_proxy_password(session: &Session) -> bool {
    session.proxy_info.as_ref().is_some_and(|proxy| proxy.password.is_none())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A pool with an id of its own, so that no other test saves or restores its record.
    fn test_pool(options: SessionPoolOptions) -> SessionPool {
        SessionPool::with_id(new_session_id(), options)
    }

    /// Restores `record` into `pool`, as its `initialize` does.
    async fn restore(pool: &SessionPool, record: Value) {
        restore_pool(&pool.state, &pool.options.session_options, record).unwrap();
        pool.finish_restore().await.unwrap();
    }

    /// A session recreated from its saved state, with `options` as the pool's session options.
    fn from_state(record: &Value, options: &SessionOptions) -> Session {
        let options = restored_session(record, options.clone()).unwrap();
        Session::new(options.id, options.proxy_info, options.session_options)
    }

    /// `options` making sessions with proxies from `proxies`, as a crawler's own pool does.
    fn with_proxies(options: SessionPoolOptions, proxies: impl ProxySource + 'static) -> SessionPoolOptions {
        SessionPoolOptions { create_session_function: Some(proxied_session_function(Arc::new(proxies))), ..options }
    }

    #[tokio::test]
    async fn an_opened_pool_is_saved_from_the_start() {
        crate::session::memory_globals();
        let services = Services::in_memory();
        let options = SessionPoolOptions { persist_state_key: Some("POOL".into()), ..Default::default() };
        let pool = SessionPool::open(options, &services).await.unwrap();
        let session = pool.get_session().await.unwrap();
        pool.persist_state().await;
        let store = services.open_key_value_store(&crawlee_core::StorageIdentifier::Default).await.unwrap();
        let saved: Value = store.get_value("POOL").await.unwrap().expect("saved");
        assert_eq!(saved["sessions"][0]["id"], session.id());
        pool.teardown().await;
    }

    #[tokio::test]
    async fn a_session_tells_its_limits_and_cookies() {
        crate::session::memory_globals();
        let options = SessionOptions { max_usage_count: 7, max_error_score: 2.0, ..SessionOptions::default() };
        let session = Session::new("s".into(), None, options);
        assert_eq!((session.max_usage_count(), session.max_error_score()), (7, 2.0));
        assert!(session.created_at() < session.expires_at());

        let url = Url::parse("https://a.test/page").unwrap();
        assert_eq!(session.get_cookie_string(&url).await.unwrap(), "");
        session.set_cookie("sid=1; Path=/", &url).await;
        session.set_cookie("theme=dark", &url).await;
        assert_eq!(session.get_cookie_string(&url).await.unwrap(), "sid=1; theme=dark");
        session.set_cookie("not a cookie", &url).await;
        assert_eq!(session.get_cookie_string(&url).await.unwrap(), "sid=1; theme=dark");
    }

    #[test]
    fn proxy_ports_are_saved_as_js_does() {
        // `new URL(url).port`: a string, empty for the scheme's default port.
        let default_port = ProxyInfo::from_url(url::Url::parse("http://user:pass@proxy.test/").unwrap());
        assert_eq!(default_port.port, None);
        assert_eq!(proxy_info_json(&default_port)["port"], "");
        let explicit = ProxyInfo::from_url(url::Url::parse("http://proxy.test:8000/").unwrap());
        assert_eq!(explicit.port, Some(8000));
        assert_eq!(proxy_info_json(&explicit)["port"], "8000");
    }

    #[test]
    fn scoring_and_retirement() {
        let session = Session::new("s".into(), None, SessionOptions::default());
        session.mark_bad();
        session.mark_bad();
        assert!(session.is_usable());
        session.mark_good();
        assert_eq!(session.error_score(), 1.5);
        session.mark_bad();
        session.mark_bad();
        assert!(session.is_blocked());
        assert!(!session.is_usable());

        let other = Session::new("o".into(), None, SessionOptions::default());
        other.retire();
        assert!(!other.is_usable());
    }

    #[tokio::test]
    async fn pool_fills_then_reuses_and_replaces() {
        crate::session::memory_globals();
        let pool = SessionPool::new(SessionPoolOptions { max_pool_size: 2, ..Default::default() });
        let a = pool.get_session().await.unwrap();
        let b = pool.get_session().await.unwrap();
        assert_ne!(a.id(), b.id());
        for _ in 0..10 {
            let s = pool.get_session().await.unwrap();
            assert!(s.id() == a.id() || s.id() == b.id());
        }
        a.retire();
        b.retire();
        let c = pool.get_session().await.unwrap();
        assert!(c.id() != a.id() && c.id() != b.id());
        assert_eq!(pool.get_session_by_id(c.id()).await.unwrap().id(), c.id());
        assert!(pool.get_session_by_id(a.id()).await.is_none());
    }

    #[tokio::test]
    async fn new_session_overrides_the_options_and_goes_beyond_the_max_pool_size() {
        crate::session::memory_globals();
        let options = SessionPoolOptions { max_pool_size: 1, ..Default::default() };
        let pool = SessionPool::with_id("p", options);
        pool.get_session().await.unwrap();

        let limits = SessionOptions { max_usage_count: 7, ..Default::default() };
        let session = pool
            .new_session(NewSessionOptions {
                id: Some("custom".into()),
                session_options: Some(limits),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(session.id(), "custom");
        assert!(session.fingerprint().is_some(), "a default fingerprint");
        assert_eq!(pool.usable_count().await.unwrap(), 2);
        assert!(Arc::ptr_eq(&pool.get_session_by_id("custom").await.unwrap(), &session));

        let random = pool.new_session(NewSessionOptions::default()).await.unwrap();
        assert!(random.id().starts_with("session_"));
        assert_eq!(pool.usable_count().await.unwrap(), 3);

        for _ in 0..7 {
            session.mark_good();
        }
        assert!(session.is_max_usage_reached(), "the limits of the overrides");
    }

    #[tokio::test]
    async fn sessions_get_their_proxies_asynchronously_and_may_fail_to() {
        crate::session::memory_globals();
        use crate::proxy::ProxyConfiguration;

        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let proxies = ProxyConfiguration::with_async_new_url_function(move || {
            let n = counter.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 1 {
                    anyhow::bail!("no proxy available");
                }
                Ok(Some(format!("http://p{n}:8000")))
            }
        });
        let options = SessionPoolOptions { max_pool_size: 2, ..Default::default() };
        let pool = SessionPool::with_id("async-proxies", with_proxies(options, proxies));
        let first = pool.get_session().await.unwrap();
        assert_eq!(first.proxy_info().unwrap().hostname, "p0");
        assert_eq!(pool.get_session().await.unwrap_err().to_string(), "no proxy available");
        assert_eq!(pool.usable_count().await.unwrap(), 1, "a failed creation adds nothing");
        assert_eq!(pool.get_session().await.unwrap().proxy_info().unwrap().hostname, "p2");
    }

    #[tokio::test]
    async fn sessions_are_created_one_at_a_time_up_to_the_max_pool_size() {
        crate::session::memory_globals();
        let created = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = created.clone();
        let options = SessionPoolOptions {
            max_pool_size: 2,
            create_session_function: Some(create_session_function(move |options: CreateSessionOptions| {
                let counter = counter.clone();
                async move {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(Session::new(options.id, options.proxy_info, options.session_options))
                }
            })),
            ..Default::default()
        };
        let pool = Arc::new(SessionPool::with_id("p", options));
        let tasks: Vec<_> = (0..10)
            .map(|_| {
                let pool = pool.clone();
                tokio::spawn(async move { pool.get_session().await.unwrap() })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(created.load(Ordering::SeqCst), 2, "concurrent requests do not overfill the pool");
    }

    #[tokio::test]
    async fn a_failing_create_session_function_fails_the_session() {
        crate::session::memory_globals();
        let options = SessionPoolOptions {
            create_session_function: Some(create_session_function(|_options: CreateSessionOptions| async {
                anyhow::bail!("cannot log in")
            })),
            ..Default::default()
        };
        let pool = SessionPool::with_id("p", options);
        assert_eq!(pool.get_session().await.unwrap_err().to_string(), "cannot log in");
    }

    #[tokio::test]
    async fn new_session_uses_the_create_session_function() {
        crate::session::memory_globals();
        let options = SessionPoolOptions {
            create_session_function: Some(create_session_function(|options: CreateSessionOptions| async move {
                Ok(Session::new(format!("made_{}", options.id), options.proxy_info, options.session_options))
            })),
            ..Default::default()
        };
        let pool = SessionPool::with_id("p", options);
        let session = pool.new_session(NewSessionOptions { id: Some("x".into()), ..Default::default() }).await.unwrap();
        assert_eq!(session.id(), "made_x");
    }

    #[test]
    fn the_persist_state_key_and_store_default_to_those_of_crawlee() {
        let pool = SessionPool::with_id("7", SessionPoolOptions::default());
        assert_eq!(pool.persist_state_key(), "CRAWLEE_SESSION_POOL_STATE_7");
        assert_eq!(pool.persist_state_store(), StorageIdentifier::Default);
        let options = SessionPoolOptions {
            persist_state_key: Some("KEY".into()),
            persist_state_key_value_store_id: Some("store".into()),
            ..Default::default()
        };
        let pool = SessionPool::with_id("7", options);
        assert_eq!(pool.persist_state_key(), "KEY");
        assert_eq!(pool.persist_state_store(), StorageIdentifier::id("store"));
    }

    #[tokio::test]
    async fn add_session_replaces_an_unusable_session_with_the_same_id() {
        crate::session::memory_globals();
        let pool = SessionPool::new(SessionPoolOptions { max_pool_size: 1, ..Default::default() });
        let pinned = pool.add_session(Session::new("pinned".into(), None, SessionOptions::default())).await.unwrap();
        let duplicate = Session::new("pinned".into(), None, SessionOptions::default());
        assert!(
            matches!(pool.add_session(duplicate).await, Err(SessionPoolError::AlreadyExists(id)) if id == "pinned")
        );

        pinned.retire();
        let replacement =
            pool.add_session(Session::new("pinned".into(), None, SessionOptions::default())).await.unwrap();
        assert!(!Arc::ptr_eq(&pinned, &replacement));
        assert!(Arc::ptr_eq(&pool.get_session_by_id("pinned").await.unwrap(), &replacement));
        assert_eq!(pool.retired_count().await.unwrap(), 0, "the retired session is gone");
    }

    /// A full pool makes room by dropping its retired sessions first (`removeRetiredSessions`).
    #[tokio::test]
    async fn add_session_to_a_full_pool_removes_retired_sessions() {
        crate::session::memory_globals();
        let pool = SessionPool::new(SessionPoolOptions { max_pool_size: 2, ..Default::default() });
        pool.get_session().await.unwrap().retire();
        let kept = pool.get_session().await.unwrap();
        pool.add_session(Session::new("added".into(), None, SessionOptions::default())).await.unwrap();
        assert_eq!(pool.retired_count().await.unwrap(), 0);
        assert_eq!(pool.usable_count().await.unwrap(), 2);
        assert!(pool.get_session_by_id(kept.id()).await.is_some());
    }

    #[test]
    fn retire_adds_the_max_error_score_once() {
        let session = Session::new("s".into(), None, SessionOptions::default());
        session.mark_bad();
        session.retire();
        assert_eq!((session.error_score(), session.usage_count()), (4.0, 2));
        session.retire();
        assert_eq!((session.error_score(), session.usage_count()), (4.0, 2), "a second retire does nothing");
        session.mark_good();
        assert_eq!((session.error_score(), session.usage_count()), (4.0, 2), "a retired session is not revived");

        // Used up, not blocked: retiring it still marks it as blocked (session.ts `retire`).
        let used_up =
            Session::new("u".into(), None, SessionOptions { max_usage_count: 1, ..SessionOptions::default() });
        used_up.mark_good();
        used_up.retire();
        assert_eq!((used_up.error_score(), used_up.usage_count()), (3.0, 2));
    }

    #[tokio::test]
    async fn marking_retires_a_session_that_is_no_longer_usable() {
        crate::session::memory_globals();
        // Self-retirement leaves the score alone, so that blocked and used up stay apart.
        let blocked = Session::new("b".into(), None, SessionOptions::default());
        for _ in 0..3 {
            blocked.mark_bad();
        }
        assert!(blocked.is_retired());
        assert_eq!((blocked.error_score(), blocked.usage_count()), (3.0, 3));

        let used_up =
            Session::new("u".into(), None, SessionOptions { max_usage_count: 1, ..SessionOptions::default() });
        used_up.mark_good();
        assert!(used_up.is_retired());
        assert!(!used_up.is_blocked());

        // The decrement applies whenever the score is positive, without a floor at 0 (session.ts).
        let record = Session::new("d".into(), None, SessionOptions::default()).to_state();
        let mut record = record;
        record["errorScore"] = json!(0.2);
        let healed = from_state(&record, &SessionOptions::default());
        healed.mark_good();
        assert!((healed.error_score() - -0.3).abs() < 1e-9);
    }

    #[tokio::test]
    async fn round_robin_cycles_through_the_full_pool_in_order() {
        crate::session::memory_globals();
        let pool = SessionPool::new(SessionPoolOptions {
            max_pool_size: 3,
            session_reuse_strategy: SessionReuseStrategy::RoundRobin,
            ..Default::default()
        });
        let mut created = Vec::new();
        for _ in 0..3 {
            created.push(pool.get_session().await.unwrap().id().to_owned());
        }
        let mut reused = Vec::new();
        for _ in 0..6 {
            reused.push(pool.get_session().await.unwrap().id().to_owned());
        }
        assert_eq!(reused, [created.clone(), created].concat());
    }

    #[tokio::test]
    async fn use_until_failure_keeps_one_session_until_it_is_retired() {
        crate::session::memory_globals();
        let pool = SessionPool::new(SessionPoolOptions {
            session_reuse_strategy: SessionReuseStrategy::UseUntilFailure,
            ..Default::default()
        });
        let first = pool.get_session().await.unwrap();
        for _ in 0..5 {
            assert!(Arc::ptr_eq(&pool.get_session().await.unwrap(), &first));
        }
        first.retire();
        let second = pool.get_session().await.unwrap();
        assert_ne!(second.id(), first.id());
        assert!(Arc::ptr_eq(&pool.get_session().await.unwrap(), &second));
    }

    #[tokio::test]
    async fn session_options_can_set_the_state_of_a_session() {
        crate::session::memory_globals();
        let created_at = Utc::now() - chrono::Duration::seconds(100);
        let jar: Arc<dyn CookieJar> = Arc::new(MemoryCookieJar::new());
        let session = Session::new(
            "s".into(),
            None,
            SessionOptions {
                max_age: Duration::from_secs(60),
                created_at: Some(created_at),
                usage_count: 4,
                error_score: 1.5,
                user_data: Some(json!({ "token": "t" }).as_object().unwrap().clone()),
                cookie_jar: Some(jar.clone()),
                ..SessionOptions::default()
            },
        );
        assert_eq!(session.created_at(), created_at);
        // Anchored to `created_at`, so the session has already expired.
        assert_eq!(session.expires_at(), created_at + chrono::Duration::seconds(60));
        assert!(session.is_expired());
        assert_eq!((session.usage_count(), session.error_score()), (4, 1.5));
        assert_eq!(session.user_data()["token"], "t");
        assert!(Arc::ptr_eq(session.cookie_jar(), &jar));

        let retired = Session::new("r".into(), None, SessionOptions { retired: true, ..SessionOptions::default() });
        assert!(retired.is_retired());
    }

    #[tokio::test]
    async fn sessions_are_added_with_options_and_the_pool_reset() {
        crate::session::memory_globals();
        let pool = SessionPool::with_id("add", SessionPoolOptions::default());
        let options = |id: &str| NewSessionOptions { id: Some(id.into()), ..NewSessionOptions::default() };
        let added = pool.add_session_with(options("mine")).await.unwrap();
        assert_eq!(added.id(), "mine");
        assert!(added.fingerprint().is_some(), "made as the pool makes its sessions");
        let error = pool.add_session_with(options("mine")).await.unwrap_err();
        assert_eq!(error.to_string(), "Cannot add session with id 'mine' as it already exists in the pool");
        added.retire();
        let replaced = pool.add_session_with(options("mine")).await.unwrap();
        assert!(!Arc::ptr_eq(&added, &replaced));
        assert_eq!((pool.usable_count().await.unwrap(), pool.retired_count().await.unwrap()), (1, 0));

        pool.reset();
        assert_eq!((pool.usable_count().await.unwrap(), pool.retired_count().await.unwrap()), (0, 0));
    }

    #[tokio::test]
    async fn sessions_get_a_default_fingerprint_that_is_saved() {
        crate::session::memory_globals();
        let pool = SessionPool::with_id("default-fingerprint", SessionPoolOptions::default());
        let session = pool.get_session().await.unwrap();
        let fingerprint = *session.fingerprint().expect("the pool gives every session a fingerprint");
        assert!(PROFILES.contains(&fingerprint));

        let restored = SessionPool::with_id("default-fingerprint", SessionPoolOptions::default());
        let record = pool_record(&pool.state.lock());
        restore(&restored, record).await;
        assert_eq!(
            restored.get_session_by_id(session.id()).await.unwrap().fingerprint().as_deref(),
            Some(&fingerprint)
        );

        // Sessions saved without one get one each, as new sessions do.
        let mut record = json!({ "sessions": [] });
        let mut saved = session.to_state();
        saved.as_object_mut().unwrap().remove("fingerprint");
        for n in 0..50 {
            saved["id"] = format!("s{n}").into();
            record["sessions"].as_array_mut().unwrap().push(saved.clone());
        }
        let restored = test_pool(SessionPoolOptions::default());
        restore(&restored, record).await;
        let mut different = Vec::new();
        for n in 0..50 {
            let fingerprint = *restored.get_session_by_id(&format!("s{n}")).await.unwrap().fingerprint().unwrap();
            if !different.contains(&fingerprint) {
                different.push(fingerprint);
            }
        }
        assert!(different.len() > 1);

        // A pool-wide fingerprint replaces the random default.
        let fixed = SessionFingerprint { browser: Some(Browser::Firefox), ..Default::default() };
        let pool = SessionPool::new(SessionPoolOptions {
            session_options: SessionOptions { fingerprint: Some(fixed), ..Default::default() },
            ..Default::default()
        });
        assert_eq!(pool.get_session().await.unwrap().fingerprint().as_deref(), Some(&fixed));
        let plain = Session::new("plain".into(), None, SessionOptions::default());
        assert!(plain.to_state().get("fingerprint").is_none());

        // Set later, it is saved too.
        plain.set_fingerprint(Some(fixed));
        assert_eq!(plain.fingerprint().as_deref(), Some(&fixed));
        assert_eq!(SessionFingerprint::from_json(&plain.to_state()["fingerprint"]), Some(fixed));
    }

    #[tokio::test]
    async fn create_session_function_makes_the_sessions() {
        crate::session::memory_globals();
        let pool = SessionPool::new(SessionPoolOptions {
            create_session_function: Some(create_session_function(|options: CreateSessionOptions| async move {
                let session =
                    Session::new(format!("custom_{}", options.id), options.proxy_info, options.session_options);
                session.user_data().insert("custom".into(), json!(true));
                Ok(session)
            })),
            ..Default::default()
        });
        let session = pool.get_session().await.unwrap();
        assert!(session.id().starts_with("custom_session_"));
        assert_eq!(session.user_data()["custom"], true);
        assert!(session.fingerprint().is_some(), "the options carry the default fingerprint");
    }

    #[tokio::test]
    async fn a_mitm_proxy_is_saved_with_the_session() {
        crate::session::memory_globals();
        let proxy = ProxyInfo { ignore_tls_errors: true, ..ProxyInfo::from_url(Url::parse("http://mitm:1").unwrap()) };
        let record = Session::new("s".into(), Some(proxy), SessionOptions::default()).to_state();
        assert_eq!(record["proxyInfo"]["ignoreTlsErrors"], true);
        let restored = from_state(&record, &SessionOptions::default());
        assert!(restored.proxy_info().unwrap().ignore_tls_errors);
    }

    #[tokio::test]
    async fn restored_sessions_get_their_proxy_refreshed() {
        crate::session::memory_globals();
        struct Refresh;
        #[async_trait::async_trait]
        impl ProxySource for Refresh {
            async fn new_proxy_info(&self, restored: Option<ProxyInfo>) -> anyhow::Result<Option<ProxyInfo>> {
                Ok(Some(match restored {
                    Some(restored) => {
                        ProxyInfo::from_url(Url::parse(&restored.url.as_str().replace("old", "new")).unwrap())
                    }
                    None => ProxyInfo::from_url(Url::parse("http://fresh:1").unwrap()),
                }))
            }
        }
        let pool = test_pool(SessionPoolOptions::default());
        pool.add_session(Session::new(
            "s".into(),
            Some(ProxyInfo::from_url(Url::parse("http://old:1").unwrap())),
            SessionOptions::default(),
        ))
        .await
        .unwrap();
        let mut record = pool_record(&pool.state.lock());
        record["sessions"][0]["proxyInfo"]["url"] = "http://old:1".into();
        // The URL stays as it was written, as in JS.
        let session = from_state(&record["sessions"][0], &SessionOptions::default());
        assert_eq!(session.proxy_info().unwrap().url, "http://old:1");

        let restored = test_pool(with_proxies(SessionPoolOptions::default(), Refresh));
        restore(&restored, record).await;
        assert_eq!(restored.get_session_by_id("s").await.unwrap().proxy_info().unwrap().hostname, "new");
    }

    /// Saved state leaves the proxy password out; the proxy configuration restores it from the
    /// matching entry, or gives a new proxy, and a session whose password nobody restores is
    /// dropped.
    #[tokio::test]
    async fn proxy_passwords_are_not_saved() {
        crate::session::memory_globals();
        let proxied = |id: &str, url: &str| {
            Session::new(id.into(), Some(ProxyInfo::from_url(Url::parse(url).unwrap())), SessionOptions::default())
        };
        let pool = test_pool(SessionPoolOptions::default());
        pool.add_session(proxied("listed", "http://user:secret@p1:8000")).await.unwrap();
        pool.add_session(proxied("unlisted", "http://user:gone@old:8000")).await.unwrap();
        pool.add_session(proxied("open", "http://p3:8000")).await.unwrap();
        let record = pool_record(&pool.state.lock());
        let saved = record.to_string();
        assert!(!saved.contains("secret") && !saved.contains("gone"), "{saved}");
        let listed = &record["sessions"][0]["proxyInfo"];
        assert_eq!(listed["url"], "http://user@p1:8000/");
        assert!(listed.get("password").is_none());
        assert_eq!(record["sessions"][2]["proxyInfo"]["password"], "", "an empty password is kept");

        let proxies = crate::ProxyConfiguration::new(["http://user:secret@p1:8000", "http://p2:8000"]).unwrap();
        let restored = test_pool(with_proxies(SessionPoolOptions::default(), proxies));
        restore(&restored, record.clone()).await;
        let proxy = |id: &str| {
            let state = restored.state.lock();
            state.sessions.iter().find(|session| session.id() == id).unwrap().proxy_info().cloned().unwrap()
        };
        // The entry of the list, as it was configured.
        assert_eq!(proxy("listed").url, "http://user:secret@p1:8000");
        assert_eq!(proxy("listed").password.as_deref(), Some("secret"));
        assert_eq!(proxy("unlisted").hostname, "p1", "a new proxy: the old one's password is gone");
        assert_eq!(proxy("open").hostname, "p3");

        // Without a proxy source, the sessions with a password are dropped.
        let restored = test_pool(SessionPoolOptions::default());
        restore(&restored, record).await;
        assert!(restored.get_session_by_id("listed").await.is_none());
        assert!(restored.get_session_by_id("open").await.is_some());
    }

    #[tokio::test]
    async fn an_async_new_url_function_gives_restored_sessions_new_proxies() {
        crate::session::memory_globals();
        let proxied = |id: &str, url: &str| {
            Session::new(id.into(), Some(ProxyInfo::from_url(Url::parse(url).unwrap())), SessionOptions::default())
        };
        let pool = test_pool(SessionPoolOptions::default());
        pool.add_session(proxied("first", "http://user:gone@old:8000")).await.unwrap();
        pool.add_session(proxied("open", "http://p3:8000")).await.unwrap();
        pool.add_session(proxied("last", "http://user:gone@old:8001")).await.unwrap();
        let record = pool_record(&pool.state.lock());

        let proxies = crate::ProxyConfiguration::with_async_new_url_function(|| async {
            Ok(Some("http://user:fresh@new:8000".to_owned()))
        });
        let restored = test_pool(with_proxies(SessionPoolOptions::default(), proxies));
        restore(&restored, record).await;
        let sessions = restored.state.lock().sessions.clone();
        assert_eq!(sessions.iter().map(|session| session.id()).collect::<Vec<_>>(), ["first", "open", "last"]);
        assert_eq!(sessions[0].proxy_info().unwrap().password.as_deref(), Some("fresh"));
        assert_eq!(sessions[1].proxy_info().unwrap().hostname, "p3", "nothing to restore");
    }

    #[tokio::test]
    async fn pool_record_round_trips_usable_sessions() {
        crate::session::memory_globals();
        let pool = test_pool(SessionPoolOptions { max_pool_size: 2, ..Default::default() });
        let kept = pool.get_session().await.unwrap();
        kept.mark_bad();
        kept.user_data().insert("token".into(), json!("t"));
        kept.cookie_jar().set_cookie("sid=1; Path=/", &Url::parse("https://a.test/").unwrap()).await.unwrap();
        pool.get_session().await.unwrap().retire();

        let record = pool_record(&pool.state.lock());
        assert_eq!(record["usableSessionsCount"], 1);
        assert_eq!(record["retiredSessionsCount"], 1);
        let saved = &record["sessions"][0];
        for field in ["id", "cookieJar", "userData", "fingerprint", "maxErrorScore", "expiresAt"] {
            assert!(saved.get(field).is_some(), "{field}");
        }
        assert!(saved.get("proxyInfo").is_none(), "JS does not restore a pool with a `null`");

        let restored = test_pool(SessionPoolOptions::default());
        restore(&restored, record).await;
        assert_eq!(restored.usable_count().await.unwrap(), 1, "retired sessions are dropped");
        let session = restored.get_session_by_id(kept.id()).await.unwrap();
        assert_eq!(session.error_score(), 1.0);
        assert_eq!(session.usage_count(), 1);
        assert_eq!(session.user_data()["token"], "t");
        assert_eq!(session.get_cookie_string(&Url::parse("https://a.test/x").unwrap()).await.unwrap(), "sid=1");
    }

    #[tokio::test]
    async fn a_session_with_a_huge_max_age_does_not_expire() {
        crate::session::memory_globals();
        let options = SessionOptions { max_age: Duration::MAX, ..SessionOptions::default() };
        let session = Session::new("s".into(), None, options.clone());
        assert!(session.is_usable());
        assert!(!session.is_expired());

        // Saved with an expiry that reads back.
        let restored = from_state(&session.to_state(), &options);
        assert!(restored.is_usable());
    }

    #[test]
    fn a_session_is_not_usable_once_its_max_age_has_passed() {
        let session =
            Session::new("s".into(), None, SessionOptions { max_age: Duration::ZERO, ..SessionOptions::default() });
        assert!(session.is_expired());
        assert!(!session.is_usable());
        session.mark_good();
        assert!(session.is_retired(), "an expired session retires itself");
    }

    #[tokio::test]
    async fn restoring_a_pool_drops_expired_sessions() {
        crate::session::memory_globals();
        let pool = test_pool(SessionPoolOptions { max_pool_size: 2, ..Default::default() });
        let expired = pool.get_session().await.unwrap();
        let kept = pool.get_session().await.unwrap();
        let mut record = pool_record(&pool.state.lock());
        let saved = record["sessions"].as_array_mut().unwrap();
        let index = saved.iter().position(|session| session["id"] == expired.id()).unwrap();
        saved[index]["createdAt"] = json!("2020-01-01T00:00:00.000Z");
        saved[index]["expiresAt"] = json!("2020-01-01T00:50:00.000Z");

        let restored = test_pool(SessionPoolOptions::default());
        restore(&restored, record).await;
        assert_eq!(restored.usable_count().await.unwrap(), 1);
        assert!(restored.get_session_by_id(expired.id()).await.is_none());
        assert!(restored.get_session_by_id(kept.id()).await.is_some());
    }

    #[tokio::test]
    async fn a_saved_session_without_an_id_gets_a_new_one() {
        crate::session::memory_globals();
        let pool = test_pool(SessionPoolOptions::default());
        pool.get_session().await.unwrap();
        let mut record = pool_record(&pool.state.lock());
        record["sessions"][0].as_object_mut().unwrap().remove("id");

        let restored = test_pool(SessionPoolOptions::default());
        restore(&restored, record).await;
        assert_eq!(restored.usable_count().await.unwrap(), 1);
        assert!(restored.get_session().await.unwrap().id().starts_with("session_"));
    }
}
