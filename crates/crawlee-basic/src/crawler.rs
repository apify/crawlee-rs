//! [`BasicCrawler`]: the task loop, retries and session handling every crawler builds on.

use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::FutureExt as _;
use tokio::sync::{Notify, OnceCell};
use tokio::task::JoinSet;
use tracing::Instrument as _;

use crate::telemetry::{self, RequestSpan};

use crawlee_core::services::DEFAULT_STORAGE_ALIAS;
use crawlee_core::storage::backend::{StorageBackend, StorageRef};
use crawlee_core::storage::batched_adds::AddRequestsBatchedResult;
use crawlee_core::storage::ordered_names::{OrderedOwner, claim_ordered_name};
use crawlee_core::{
    AutoSavedValue, Configuration, CriticalError, Dataset, DatasetExportOptions, Event, EventKind, PacingScope,
    PacingSignal, Request, RequestLoader, RequestManager, RequestManagerTandem, RequestQueue, RequestSourceStatus,
    RequestState, Services, StatusLevel, StatusMessage, StorageIdentifier, StorageTransaction,
    StorageTransactionOptions,
};
use crawlee_http_client::HttpClient;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::autoscaling::{ConcurrencyError, ConcurrencyGovernor, ConcurrencyOptions, ConcurrencySystem};
use crate::context::{BasicContext, CrawlerShared, CrawlingContext, InFlight, RequestScope};
use crate::enqueue::{
    CrawlerAddRequestsOptions, SkipReason, SkippedRequest, SkippedRequestCallback, skipped_request_callback,
};
use crate::error_tracker::ErrorTracker;
use crate::errors::{
    ErrorKind, HandlerPanic, MissingSessionError, PersistentRateLimitError, RequestHandlerTimeout, RequestSkipped,
    SkipRequestError, error_message,
};
use crate::handler::{BoxFuture, ErrorHandler, Identity, Middleware, RequestHandler};
use crate::proxy::ProxySource;
use crate::robots::RobotsCache;
use crate::session::{CrawlerSession, SessionPool, SessionPoolOptions, SessionSource, proxied_session_function};
use crate::sitemap_loader::READY_ONLY;
use crate::statistics::{FinalStatistics, StatisticState, Statistics, StatisticsRecorder};
use crate::throttling::{InnerFactory, ThrottleBy, ThrottledDomains, ThrottlingOptions, ThrottlingRequestManager};
use crate::timeout::TimeoutExtensions;
pub use crawlee_core::{StorageWriteMode, StorageWritePolicy};

/// How often the task loop checks whether a task can start (`maybeRunIntervalSecs`).
const MAYBE_RUN_INTERVAL: Duration = Duration::from_millis(500);
/// The key of an error snapshot (`ErrorSnapshotter.#generateFilename`): `ERROR_SNAPSHOT_`, the
/// start of a SHA-1 of the error and the start of its message. As JS hashes the stack trace (the
/// message and where it was thrown), the error with its causes and its backtrace are hashed, when a
/// backtrace was captured (`RUST_BACKTRACE` or `RUST_LIB_BACKTRACE`); else the error alone.
fn error_snapshot_key(error: &anyhow::Error) -> String {
    use sha1::Digest as _;
    let backtrace = error.backtrace();
    let stack = match backtrace.status() {
        std::backtrace::BacktraceStatus::Captured => format!("{error:#}\n{backtrace}"),
        _ => format!("{error:#}"),
    };
    let digest = sha1::Sha1::digest(stack.as_bytes());
    let hash: String = digest.iter().map(|byte| format!("{byte:02x}")).collect::<String>()[..30].to_owned();
    let message = error.to_string();
    let message = if message.is_empty() { "An error occurred".to_owned() } else { message };
    let prefix: String = message.chars().take(30).collect();
    let is_word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let sanitize = |text: &str| text.trim_matches(|c: char| !is_word(c)).to_owned();
    let name = format!("ERROR_SNAPSHOT_{}_{}", sanitize(&hash), sanitize(prefix.trim()));
    let mut key = String::with_capacity(name.len());
    let mut in_non_word = false;
    for c in name.chars() {
        if is_word(c) {
            key.push(c);
            in_non_word = false;
        } else if !in_non_word {
            key.push('-');
            in_non_word = true;
        }
    }
    key.chars().take(250).collect()
}

/// Saves the page of the failed attempt as the snapshot of the first occurrence of an error
/// (`ErrorSnapshotter.captureSnapshot`), and records its URL. Fails silently, as in JS.
async fn capture_error_snapshot(
    shared: &CrawlerShared,
    attempt: Option<&RequestScope>,
    error: &anyhow::Error,
    tracker: &ErrorTracker,
    group: Vec<String>,
) {
    if !tracker.options().save_error_snapshots {
        return;
    }
    let Some(html) = attempt.and_then(|attempt| attempt.error_snapshot_html.lock().clone()) else { return };
    let key = error_snapshot_key(error);
    let store = &shared.key_value_store;
    if store.set_bytes(&key, bytes::Bytes::from(html()), Some("text/html")).await.is_err() {
        return;
    }
    if let Ok(Some(url)) = store.get_public_url(&key).await {
        tracker.set_first_error_snapshot(&group, url);
    }
}

/// The id a request is recorded under in the statistics (`request.id || request.uniqueKey`).
fn statistics_id(request: &Request) -> &str {
    request.id.as_deref().unwrap_or(&request.unique_key)
}

/// A session source given to the builder, with the `SessionPool` it is, if it is one.
type SuppliedSessions = (Arc<dyn SessionSource>, Option<Arc<SessionPool>>);

/// How long a migration or abort waits for running requests (`SAFE_MIGRATION_WAIT_MILLIS`).
const SAFE_MIGRATION_WAIT: Duration = Duration::from_secs(20);
const CRAWLEE_STATE_KEY: &str = "CRAWLEE_STATE";

/// The id a crawler holds until it is dropped (`#claimIdentity` in Crawlee for JS). Explicit
/// and generated ids share one namespace, so two live crawlers never share persisted state.
struct CrawlerIdentity {
    id: String,
    has_explicit_id: bool,
    instance_index: u64,
    /// Tells this claim apart from a newer one of the same id.
    token: Arc<()>,
}

/// Ids of live crawlers, with the claim holding each and whether it was explicit.
type IdsInUse = std::collections::HashMap<String, (std::sync::Weak<()>, bool)>;
static IDS_IN_USE: std::sync::Mutex<Option<IdsInUse>> = std::sync::Mutex::new(None);

impl CrawlerIdentity {
    fn claim(id: Option<String>) -> Result<Self, BuildError> {
        static INSTANCE_COUNT: AtomicU64 = AtomicU64::new(0);
        if let Some(id) = &id
            && !is_valid_key(id)
        {
            return Err(BuildError::InvalidId(id.clone()));
        }
        let mut ids = IDS_IN_USE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let ids = ids.get_or_insert_with(Default::default);
        let in_use = |ids: &IdsInUse, id: &str| {
            ids.get(id).filter(|(holder, _)| holder.strong_count() > 0).map(|(_, explicit)| *explicit)
        };
        if let Some(id) = &id
            && let Some(holder_explicit) = in_use(ids, id)
        {
            return Err(BuildError::DuplicateId { id: id.clone(), holder_explicit });
        }
        let instance_index = INSTANCE_COUNT.fetch_add(1, Ordering::Relaxed);
        let has_explicit_id = id.is_some();
        let id = id.unwrap_or_else(|| {
            let mut generated = instance_index;
            while in_use(ids, &generated.to_string()).is_some() {
                generated += 1;
            }
            generated.to_string()
        });
        let token = Arc::new(());
        ids.insert(id.clone(), (Arc::downgrade(&token), has_explicit_id));
        Ok(CrawlerIdentity { id, has_explicit_id, instance_index, token })
    }
}

impl Drop for CrawlerIdentity {
    /// Frees the id, unless a newer crawler holds it.
    fn drop(&mut self) {
        let mut ids = IDS_IN_USE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(ids) = ids.as_mut()
            && ids.get(&self.id).is_some_and(|(holder, _)| std::ptr::eq(holder.as_ptr(), Arc::as_ptr(&self.token)))
        {
            ids.remove(&self.id);
        }
    }
}

/// Whether `key` is a valid key-value store key (`KEY_VALUE_STORE_KEY_REGEX`).
fn is_valid_key(key: &str) -> bool {
    (1..=256).contains(&key.len())
        && key.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '!' | '-' | '_' | '.' | '\'' | '(' | ')'))
}

/// How a crawler is described as the owner of what it persists, as it is now: its id, or its class
/// and the labels of its routes (`#describe`).
#[derive(Clone)]
pub(crate) struct CrawlerDescription(Arc<dyn Fn() -> String + Send + Sync>);

impl CrawlerDescription {
    /// The crawler as the owner of its `record`.
    fn owner(&self, record: &'static str) -> OrderedOwner {
        let describe = self.0.clone();
        OrderedOwner::new(move || format!("{record} of {}", describe()))
    }
}

/// A component with a generated id, as the owner of what it persists (`describeComponent`): built by
/// `crawler`, or created on its own.
pub(crate) fn component_owner(class: &'static str, crawler: Option<&CrawlerDescription>) -> OrderedOwner {
    match crawler {
        Some(crawler) => crawler.owner(class),
        None => OrderedOwner::new(move || format!("{class} created on its own")),
    }
}

/// The request queue of a crawler given none (`#openOwnedRequestQueue`).
#[derive(Clone)]
struct OwnQueue {
    services: Services,
    id: String,
    has_explicit_id: bool,
    instance_index: u64,
    owner: OrderedOwner,
}

impl OwnQueue {
    /// The first crawler of the process uses the default queue, the others queues of their own, so
    /// that they do not collide. A crawler with an id reopens the queue recorded for that id,
    /// wherever its creation order puts it now.
    async fn open(&self) -> crawlee_core::StorageResult<RequestQueue> {
        let owner = self.owner.describe();
        let alias = claim_ordered_name(&self.services, &owner, |owners| {
            let recorded = owners.iter().find(|(_, recorded)| **recorded == owner);
            match recorded.filter(|_| self.has_explicit_id) {
                Some((alias, _)) => alias.clone(),
                None if self.instance_index == 0
                    && !(self.has_explicit_id && owners.contains_key(DEFAULT_STORAGE_ALIAS)) =>
                {
                    DEFAULT_STORAGE_ALIAS.to_owned()
                }
                None => format!("__default_{}__", self.id),
            }
        })
        .await?;
        let identifier = match alias.as_str() {
            DEFAULT_STORAGE_ALIAS => StorageIdentifier::Default,
            _ => StorageIdentifier::Alias(alias),
        };
        self.services.open_request_queue(&identifier).await
    }
}

/// Whether a crawler respects robots.txt (`respectRobotsTxtFile`): not at all, with the rules
/// for any user agent (`true`), or with those of a user agent (`{ userAgent }`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum RespectRobotsTxtFile {
    #[default]
    No,
    Yes,
    UserAgent(String),
}

impl RespectRobotsTxtFile {
    /// The user agent whose rules apply, if robots.txt is respected.
    pub fn user_agent(&self) -> Option<&str> {
        match self {
            RespectRobotsTxtFile::No => None,
            RespectRobotsTxtFile::Yes => Some("*"),
            RespectRobotsTxtFile::UserAgent(user_agent) => Some(user_agent),
        }
    }
}

impl From<bool> for RespectRobotsTxtFile {
    fn from(respect: bool) -> Self {
        if respect { RespectRobotsTxtFile::Yes } else { RespectRobotsTxtFile::No }
    }
}

/// The longest timeout Node's timers take, 2<sup>31</sup> − 1 ms (about 24.8 days): Crawlee for JS
/// limits the request handler timeout and the internal timeout to it.
const MAX_TIMEOUT: Duration = Duration::from_millis(2_147_483_647);

/// The request handler timeout a crawler uses: the default (60 s) for zero, as in JS
/// (`requestHandlerTimeoutSecs` is read with `if (requestHandlerTimeoutSecs)`), and at most
/// [`MAX_TIMEOUT`], with a warning.
fn request_handler_timeout_of(timeout: Duration) -> Duration {
    if timeout.is_zero() {
        return Duration::from_secs(60);
    }
    if timeout > MAX_TIMEOUT {
        tracing::warn!(
            "requestHandlerTimeoutMillis {} does not fit a signed 32-bit integer. Limiting the value to {}",
            timeout.as_millis(),
            MAX_TIMEOUT.as_millis()
        );
        return MAX_TIMEOUT;
    }
    timeout
}

/// Crawler settings, with the defaults of Crawlee for JS where they exist.
#[derive(Clone, Debug)]
pub struct CrawlerOptions {
    /// At least this many requests in parallel, whatever the load (`minConcurrency`; 1 unless
    /// the crawler's default says otherwise). See [`crate::autoscaling`].
    pub min_concurrency: Option<usize>,
    /// At most this many requests in parallel (`maxConcurrency`, 200).
    pub max_concurrency: Option<usize>,
    /// The concurrency autoscaling starts from (`initialConcurrency`; the minimum for a
    /// `BasicCrawler`, 10 for the HTTP crawlers).
    pub initial_concurrency: Option<usize>,
    /// Starts at most this many requests per minute (`maxRequestsPerMinute`).
    pub max_requests_per_minute: Option<u64>,
    /// Retries per request after the first attempt (`maxRequestRetries`).
    pub max_request_retries: u32,
    /// Start no request once this many have been handled (`maxRequestsPerCrawl`). The requests
    /// still running then finish, so the count may end slightly higher, as in JS. What is added to
    /// the queue is capped by the same limit.
    pub max_requests_per_crawl: Option<u64>,
    /// Links deeper than this are not enqueued (`maxCrawlDepth`).
    pub max_crawl_depth: Option<u32>,
    /// Timeout of the request handler alone (`requestHandlerTimeoutSecs`). Zero is the default,
    /// 60 s, and a timeout longer than 2<sup>31</sup> − 1 ms (about 24.8 days) is limited to that,
    /// with a warning, as in JS.
    pub request_handler_timeout: Duration,
    /// Identifies the crawler: [`use_state`](BasicCrawler::use_state) stores its state under
    /// `CRAWLEE_STATE_{id}`, and an explicit id also names the default statistics
    /// (`CRAWLEE_CRAWLER_STATISTICS_{id}`), session pool and throttler. Defaults to the crawler's
    /// instantiation index in the process: `"0"` for the first one. To find its queue and state again
    /// after a restart (an Apify migration, say), give each crawler a stable, unique id. Without one,
    /// a crawler is recognized only by its class and route labels, and fails when a restart that
    /// creates crawlers in another order would give it a queue or a record of another one.
    ///
    /// Two live crawlers cannot share an id: [`build`](BasicCrawlerBuilder::build) fails with
    /// [`BuildError::DuplicateId`] until the other crawler is dropped. Explicit ids share one
    /// namespace with the generated ones, so avoid ids like `"0"` or `"1"`. The id may only
    /// contain `a-zA-Z0-9!-_.'()`.
    pub id: Option<String>,
    /// How often the status message is updated (`statusMessageLoggingInterval`).
    pub status_message_logging_interval: Duration,
    /// Skip what robots.txt disallows (`respectRobotsTxtFile`). A `Crawl-delay` is honoured when
    /// the request manager paces domains.
    pub respect_robots_txt_file: RespectRobotsTxtFile,
    /// Minimum time between two requests to one site, subdomains included
    /// (`sameDomainDelaySecs`). Zero for none.
    pub same_domain_delay: Duration,
    /// Keep running when the queue is empty, waiting for more requests, until
    /// [`stop`](BasicCrawler::stop) is called (`keepAlive`).
    pub keep_alive: bool,
    /// Whether the storage writes of a request handler are applied only when it succeeds, and how
    /// requests it adds are treated (`transactionalStorage`).
    pub transactional_storage: TransactionalStorage,
    /// Status codes that mean the session got blocked (`blockedStatusCodes`, default
    /// [`BLOCKED_STATUS_CODES`](crate::BLOCKED_STATUS_CODES)). Only the HTTP and browser crawlers
    /// look at responses; a plain `BasicCrawler` ignores this, as in JS.
    pub blocked_status_codes: Vec<u16>,
    /// Retire the session and retry when the page looks blocked (`retryOnBlocked`, default
    /// `false`). Only the HTTP and browser crawlers detect blocking.
    pub retry_on_blocked: bool,
    /// Status codes of 500 and above that do not fail the request (`ignoreHttpErrorStatusCodes`).
    pub ignore_http_error_status_codes: Vec<u16>,
    /// Status codes that fail the request although they are below 500
    /// (`additionalHttpErrorStatusCodes`).
    pub additional_http_error_status_codes: Vec<u16>,
}

/// The status-code settings of a crawler, as the pipeline of an HTTP or browser crawler reads
/// them from [`BasicContext::status_codes`](crate::BasicContext::status_codes).
#[derive(Clone, Debug)]
pub struct StatusCodeOptions {
    pub blocked_status_codes: Vec<u16>,
    pub retry_on_blocked: bool,
    pub ignore_http_error_status_codes: Vec<u16>,
    pub additional_http_error_status_codes: Vec<u16>,
}

impl Default for StatusCodeOptions {
    fn default() -> Self {
        StatusCodeOptions::from_options(&CrawlerOptions::default())
    }
}

impl StatusCodeOptions {
    fn from_options(options: &CrawlerOptions) -> Self {
        StatusCodeOptions {
            blocked_status_codes: options.blocked_status_codes.clone(),
            retry_on_blocked: options.retry_on_blocked,
            ignore_http_error_status_codes: options.ignore_http_error_status_codes.clone(),
            additional_http_error_status_codes: options.additional_http_error_status_codes.clone(),
        }
    }

    /// Whether the status fails the request: 500 and above unless ignored, and the additional
    /// ones (`isErrorStatusCode`).
    pub fn is_error_status_code(&self, status: u16) -> bool {
        (status >= 500 && !self.ignore_http_error_status_codes.contains(&status))
            || self.additional_http_error_status_codes.contains(&status)
    }

    /// Whether the status is one of the blocked status codes.
    pub fn is_blocked_status_code(&self, status: u16) -> bool {
        self.blocked_status_codes.contains(&status)
    }

    /// A `SessionError` for a blocked status code, unless `retry_on_blocked` is set, which checks
    /// the page instead (`throwOnBlockedRequest`).
    pub fn throw_on_blocked_request(&self, status: u16) -> Result<(), crawlee_core::errors::SessionError> {
        if !self.retry_on_blocked && self.is_blocked_status_code(status) {
            return Err(crawlee_core::errors::SessionError::new(format!(
                "Request blocked - received {status} status code."
            )));
        }
        Ok(())
    }
}

/// The storage writes of request handlers (`transactionalStorage`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionalStorage {
    /// Applied only when the handler succeeds, so a failed attempt leaves nothing behind and its
    /// retry does not write twice (`true`, the default). The policy says when the requests it
    /// adds are added: right away, or with the other writes.
    Enabled(StorageWritePolicy),
    /// Applied as they are made, whatever the outcome (`false`): a failing handler keeps what it
    /// wrote, and a write that fails fails at the call.
    Disabled,
}

impl Default for TransactionalStorage {
    fn default() -> Self {
        TransactionalStorage::Enabled(StorageWritePolicy::default())
    }
}

impl From<bool> for TransactionalStorage {
    fn from(enabled: bool) -> Self {
        if enabled { TransactionalStorage::default() } else { TransactionalStorage::Disabled }
    }
}

impl From<StorageWritePolicy> for TransactionalStorage {
    fn from(policy: StorageWritePolicy) -> Self {
        TransactionalStorage::Enabled(policy)
    }
}

impl TransactionalStorage {
    pub fn is_enabled(&self) -> bool {
        matches!(self, TransactionalStorage::Enabled(_))
    }

    /// The write policy of the requests' transactions; `None` when disabled.
    pub fn policy(&self) -> Option<StorageWritePolicy> {
        match self {
            TransactionalStorage::Enabled(policy) => Some(*policy),
            TransactionalStorage::Disabled => None,
        }
    }
}

impl Default for CrawlerOptions {
    fn default() -> Self {
        CrawlerOptions {
            min_concurrency: None,
            max_concurrency: None,
            initial_concurrency: None,
            max_requests_per_minute: None,
            max_request_retries: 3,
            max_requests_per_crawl: None,
            max_crawl_depth: None,
            request_handler_timeout: Duration::from_secs(60),
            id: None,
            status_message_logging_interval: Duration::from_secs(10),
            respect_robots_txt_file: RespectRobotsTxtFile::No,
            same_domain_delay: Duration::ZERO,
            keep_alive: false,
            transactional_storage: TransactionalStorage::default(),
            blocked_status_codes: crate::BLOCKED_STATUS_CODES.to_vec(),
            retry_on_blocked: false,
            ignore_http_error_status_codes: Vec::new(),
            additional_http_error_status_codes: Vec::new(),
        }
    }
}

/// A predicate of the task loop: see [`TaskLoopOptions`].
pub type TaskLoopPredicate = Arc<dyn Fn() -> BoxFuture<anyhow::Result<bool>> + Send + Sync>;

/// Replacements of the task loop's predicates (`taskLoopOptions` of Crawlee for JS). The
/// `max_requests_per_crawl` limit, [`stop`](BasicCrawler::stop) and
/// [`keep_alive`](CrawlerOptions::keep_alive) still apply.
#[derive(Clone, Default)]
pub struct TaskLoopOptions {
    /// Whether a task may start now; by default, whether the request manager has a request.
    pub is_task_ready: Option<TaskLoopPredicate>,
    /// Whether the crawl is over once nothing runs and nothing is ready; by default, whether
    /// the request manager is finished.
    pub is_finished: Option<TaskLoopPredicate>,
}

impl std::fmt::Debug for TaskLoopOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskLoopOptions")
            .field("is_task_ready", &self.is_task_ready.is_some())
            .field("is_finished", &self.is_finished.is_some())
            .finish()
    }
}

/// What a [`StatusMessageCallback`] gets (`statusMessageCallback` of Crawlee for JS).
pub struct StatusMessageInfo<P: Middleware<BasicContext> = Identity> {
    /// The crawler, to call [`set_status_message`](BasicCrawler::set_status_message) on.
    pub crawler: BasicCrawler<P>,
    /// The message the crawler would set.
    pub message: String,
    pub state: StatisticState,
    /// The statistics at the previous status message.
    pub previous_state: StatisticState,
}

impl<P: Middleware<BasicContext>> Clone for StatusMessageInfo<P> {
    fn clone(&self) -> Self {
        StatusMessageInfo {
            crawler: self.crawler.clone(),
            message: self.message.clone(),
            state: self.state.clone(),
            previous_state: self.previous_state.clone(),
        }
    }
}

impl<P: Middleware<BasicContext>> std::fmt::Debug for StatusMessageInfo<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatusMessageInfo")
            .field("message", &self.message)
            .field("state", &self.state)
            .field("previous_state", &self.previous_state)
            .finish_non_exhaustive()
    }
}

/// The file format of [`BasicCrawler::export_data`] (`'json' | 'csv'`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExportFormat {
    Json,
    Csv,
}

/// How [`BasicCrawler::set_status_message`] logs and emits a message (`SetStatusMessageOptions`).
#[derive(Clone, Copy, Debug, Default)]
pub struct SetStatusMessageOptions {
    /// The log level, `Debug` by default, as in JS.
    pub level: StatusLevel,
    /// The last message of the run (`isStatusMessageTerminal`).
    pub is_terminal: bool,
}

/// Called instead of [`BasicCrawler::set_status_message`] every
/// [`status_message_logging_interval`](CrawlerOptions::status_message_logging_interval).
pub type StatusMessageCallback<P = Identity> = Arc<dyn Fn(StatusMessageInfo<P>) -> BoxFuture<()> + Send + Sync>;

#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    #[error(
        "The `request_manager` option cannot be used in conjunction with `request_list` and/or `request_queue`: \
         combine a list and a manager with `RequestManagerTandem::new(list, manager)` (or `RequestList::to_tandem`) \
         and pass the tandem as the `request_manager`"
    )]
    RequestListWithRequestManager,
    #[error(transparent)]
    Concurrency(#[from] ConcurrencyError),
    #[error(
        "The `min_concurrency`/`max_concurrency`/`initial_concurrency`/`max_requests_per_minute` shortcuts cannot be \
         combined with `concurrency_system` - they configure the default `ConcurrencySystem` that a supplied one \
         replaces. Pass them to the `ConcurrencySystem` constructor instead."
    )]
    ConcurrencyShortcutsWithSystem,
    #[error(
        "Both `session_pool` and `proxy_configuration` were provided to the crawler, but a supplied pool ignores \
         `proxy_configuration`. Configure proxies on the pool instead, e.g. via `add_session_with(NewSessionOptions {{ \
         proxy_info, .. }})` or a custom `create_session_function`."
    )]
    SessionPoolWithProxyConfiguration,
    #[error(
        "Invalid crawler id {0:?}: must be at most 256 characters long and only contain the following characters: a-zA-Z0-9!-_.'()"
    )]
    InvalidId(String),
    #[error(
        "Crawler ID \"{id}\" is already in use by {}. A crawler keeps its persisted state under its ID (e.g. the \
         \"CRAWLEE_STATE_{id}\" record of `use_state()`), so two crawlers cannot share one. Pass {}, or drop the \
         other crawler first.",
        if *holder_explicit { "another crawler instance" } else { "a crawler created without an `id`, which uses its creation index as its ID" },
        if *holder_explicit { "a different `id`" } else { "an `id` that is not a plain number" }
    )]
    DuplicateId { id: String, holder_explicit: bool },
    /// Options of the context pipeline that are not valid (see [`Middleware::validate`]).
    #[error("{0:#}")]
    InvalidOptions(anyhow::Error),
    /// The supplied request manager cannot honour `same_domain_delay` (see
    /// [`RequestManager::record_pacing_signal`]).
    #[error("{0}")]
    PacingSignal(#[source] crawlee_core::errors::StorageError),
}

struct Inner<P: Middleware<BasicContext>> {
    pipeline: P,
    handler: Arc<dyn RequestHandler<P::Out>>,
    /// The default router, the handler when none was given.
    router: crate::Router<P::Out>,
    error_handler: Option<Arc<dyn ErrorHandler>>,
    failed_request_handler: Option<Arc<dyn ErrorHandler>>,
    on_skipped_request: Option<SkippedRequestCallback>,
    status_message_callback: Option<StatusMessageCallback<P>>,
    task_loop: TaskLoopOptions,
    options: CrawlerOptions,
    /// The explicit id, or the instantiation index; held until the crawler is dropped.
    identity: CrawlerIdentity,
    services: Services,
    /// The supplied request manager, or the pacer the crawler built (around the supplied one, or its
    /// own queue). `None`: the crawler's own queue.
    request_manager: Option<Arc<dyn RequestManager>>,
    own_queue: OwnQueue,
    /// What the `use_state` record is claimed for without an explicit id.
    state_owner: OrderedOwner,
    request_list: Option<Arc<dyn RequestLoader>>,
    http_client: Arc<dyn HttpClient>,
    /// Where the sessions come from: the crawler's own pool, or the source supplied.
    sessions: Arc<dyn SessionSource>,
    /// The `SessionPool` among them, whose state is saved: not there for another source.
    session_pool: Option<Arc<SessionPool>>,
    /// The session pool was built by the crawler, not supplied.
    owns_session_pool: bool,
    /// The proxy source given to the builder (`proxyConfiguration`).
    proxies: Option<Arc<dyn ProxySource>>,
    /// What the crawler records its requests in: its own statistics, or the recorder supplied.
    statistics: Arc<dyn StatisticsRecorder>,
    /// The statistics the crawler built, which it resets when it runs again; `None` for supplied
    /// ones.
    owned_statistics: Option<Arc<Statistics>>,
    /// A supplied concurrency system; otherwise one is built for every run.
    injected_concurrency: Option<Arc<dyn ConcurrencyGovernor>>,
    /// What the crawler's own concurrency system is built from: the pipeline's default with the
    /// shortcuts applied (`createDefaultConcurrencySystem`).
    concurrency_options: ConcurrencyOptions,
    /// The concurrency system of the last run.
    concurrency: parking_lot::Mutex<Option<Arc<dyn ConcurrencyGovernor>>>,
    /// The run in progress.
    run: parking_lot::Mutex<Option<Arc<RunState>>>,
    has_finished_before: std::sync::atomic::AtomicBool,
    shared: OnceCell<Arc<CrawlerShared>>,
    /// The warnings logged once (`log.warningOnce` of the crawler's logger), by message.
    warned: parking_lot::Mutex<std::collections::HashSet<String>>,
}

/// A crawler that runs a handler for every request of its queue, with retries, sessions and
/// concurrency control, but without fetching anything itself. [`HttpCrawler`] and friends in
/// `crawlee-http` are `BasicCrawler`s with a pipeline that fetches and parses the page.
///
/// ```no_run
/// use crawlee_basic::{BasicContext, BasicCrawler};
///
/// # async fn run() -> anyhow::Result<()> {
/// let crawler = BasicCrawler::builder()
///     .request_handler(|ctx: BasicContext| async move {
///         ctx.push_data(&serde_json::json!({ "url": ctx.request().url })).await?;
///         Ok(())
///     })
///     .build()?;
/// let stats = crawler.run(["https://crawlee.dev"]).await?;
/// println!("{} requests succeeded", stats.requests_succeeded);
/// # Ok(()) }
/// ```
///
/// [`HttpCrawler`]: https://docs.rs/crawlee-http
pub struct BasicCrawler<P: Middleware<BasicContext> = Identity> {
    inner: Arc<Inner<P>>,
}

impl<P: Middleware<BasicContext>> Clone for BasicCrawler<P> {
    fn clone(&self) -> Self {
        BasicCrawler { inner: self.inner.clone() }
    }
}

impl BasicCrawler<Identity> {
    pub fn builder() -> BasicCrawlerBuilder<Identity> {
        BasicCrawlerBuilder::with_pipeline(Identity)
    }
}

/// Builder of [`BasicCrawler`]. Crawlers built on `BasicCrawler` start from
/// [`BasicCrawlerBuilder::with_pipeline`].
#[must_use]
pub struct BasicCrawlerBuilder<P: Middleware<BasicContext>> {
    pipeline: P,
    handler: Option<Arc<dyn RequestHandler<P::Out>>>,
    error_handler: Option<Arc<dyn ErrorHandler>>,
    failed_request_handler: Option<Arc<dyn ErrorHandler>>,
    on_skipped_request: Option<SkippedRequestCallback>,
    status_message_callback: Option<StatusMessageCallback<P>>,
    task_loop: TaskLoopOptions,
    options: CrawlerOptions,
    services: Option<Services>,
    configuration: Option<Configuration>,
    storage_backend: Option<Arc<dyn StorageBackend>>,
    request_manager: Option<Arc<dyn RequestManager>>,
    request_list: Option<Arc<dyn RequestLoader>>,
    request_queue: Option<Arc<dyn RequestManager>>,
    http_client: Option<Arc<dyn HttpClient>>,
    proxies: Option<Arc<dyn ProxySource>>,
    statistics: Option<Arc<dyn StatisticsRecorder>>,
    session_pool: Option<SuppliedSessions>,
    concurrency_system: Option<Arc<dyn ConcurrencyGovernor>>,
}

impl<P> BasicCrawlerBuilder<P>
where
    P: Middleware<BasicContext>,
    P::Out: CrawlingContext,
{
    pub fn with_pipeline(pipeline: P) -> Self {
        BasicCrawlerBuilder {
            pipeline,
            handler: None,
            error_handler: None,
            failed_request_handler: None,
            on_skipped_request: None,
            status_message_callback: None,
            task_loop: TaskLoopOptions::default(),
            options: CrawlerOptions::default(),
            services: None,
            configuration: None,
            storage_backend: None,
            request_manager: None,
            request_list: None,
            request_queue: None,
            http_client: None,
            proxies: None,
            statistics: None,
            session_pool: None,
            concurrency_system: None,
        }
    }

    /// The handler run for every request (`requestHandler`). A [`Router`](crate::Router) is a
    /// handler too. Without one, the crawler's own [`router`](BasicCrawler::router) is.
    pub fn request_handler(mut self, handler: impl RequestHandler<P::Out>) -> Self {
        self.handler = Some(Arc::new(handler));
        self
    }

    /// Called before each retry of a failed request.
    pub fn error_handler(mut self, handler: impl ErrorHandler) -> Self {
        self.error_handler = Some(Arc::new(handler));
        self
    }

    /// Called once a request failed for the last time.
    pub fn failed_request_handler(mut self, handler: impl ErrorHandler) -> Self {
        self.failed_request_handler = Some(Arc::new(handler));
        self
    }

    /// Called with each request that is not added or not crawled, and why: too deep, disallowed
    /// by robots.txt, filtered out, over a limit, or redirected out of its enqueue strategy
    /// (`onSkippedRequest`).
    pub fn on_skipped_request<F, Fut>(mut self, callback: F) -> Self
    where
        F: Fn(SkippedRequest) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future + Send + 'static,
        Fut::Output: crate::enqueue::SkippedRequestOutput,
    {
        self.on_skipped_request = Some(skipped_request_callback(callback));
        self
    }

    /// Called instead of [`set_status_message`](BasicCrawler::set_status_message) for the periodic
    /// status message (`statusMessageCallback`).
    pub fn status_message_callback<F, Fut>(mut self, callback: F) -> Self
    where
        F: Fn(StatusMessageInfo<P>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        self.status_message_callback = Some(Arc::new(move |info| Box::pin(callback(info))));
        self
    }

    /// See [`TaskLoopOptions`].
    pub fn task_loop_options(mut self, options: TaskLoopOptions) -> Self {
        self.task_loop = options;
        self
    }

    /// See [`CrawlerOptions::keep_alive`].
    pub fn keep_alive(mut self, keep_alive: bool) -> Self {
        self.options.keep_alive = keep_alive;
        self
    }

    /// See [`CrawlerOptions::transactional_storage`]: `false`, or a [`StorageWritePolicy`] such as
    /// `StorageWritePolicy { request_queue: StorageWriteMode::Deferred }`.
    pub fn transactional_storage(mut self, transactional_storage: impl Into<TransactionalStorage>) -> Self {
        self.options.transactional_storage = transactional_storage.into();
        self
    }

    /// What to record the requests in instead of statistics of the crawler's own (`statistics`):
    /// a [`Statistics`], or any [`StatisticsRecorder`]. Unlike the crawler's own, they are not
    /// reset when the crawler runs again.
    pub fn statistics<S: StatisticsRecorder>(mut self, statistics: Arc<S>) -> Self {
        self.statistics = Some(statistics);
        self
    }

    /// Where to take sessions from instead of the crawler's own pool (`sessionPool`): a
    /// [`SessionPool`], or any [`SessionSource`], such as one that makes a new session for every
    /// request to go without a pool. Its sessions keep their proxies:
    /// [`proxy_configuration`](Self::proxy_configuration) does not apply to it. Unlike the
    /// crawler's own, it is not reset when the crawler runs again.
    pub fn session_pool<S: SessionSource>(mut self, pool: Arc<S>) -> Self {
        let pool: Arc<dyn SessionSource> = pool;
        let concrete = pool.clone().downcast::<SessionPool>().ok();
        self.session_pool = Some((pool, concrete));
        self
    }

    /// What to book requests against instead of a concurrency system the crawler builds for every
    /// run (`concurrencySystem`): a [`ConcurrencySystem`] shared by several crawlers, or any
    /// [`ConcurrencyGovernor`]. The caller starts it before running the crawler and stops it after.
    pub fn concurrency_system<C: ConcurrencyGovernor>(mut self, system: Arc<C>) -> Self {
        self.concurrency_system = Some(system);
        self
    }

    pub fn options(mut self, options: CrawlerOptions) -> Self {
        self.options = options;
        self
    }

    /// See [`CrawlerOptions::max_concurrency`].
    pub fn max_concurrency(mut self, max_concurrency: usize) -> Self {
        self.options.max_concurrency = Some(max_concurrency);
        self
    }

    /// See [`CrawlerOptions::min_concurrency`].
    pub fn min_concurrency(mut self, min_concurrency: usize) -> Self {
        self.options.min_concurrency = Some(min_concurrency);
        self
    }

    /// See [`CrawlerOptions::initial_concurrency`].
    pub fn initial_concurrency(mut self, initial_concurrency: usize) -> Self {
        self.options.initial_concurrency = Some(initial_concurrency);
        self
    }

    /// See [`CrawlerOptions::max_requests_per_minute`].
    pub fn max_requests_per_minute(mut self, max: u64) -> Self {
        self.options.max_requests_per_minute = Some(max);
        self
    }

    pub fn max_request_retries(mut self, retries: u32) -> Self {
        self.options.max_request_retries = retries;
        self
    }

    pub fn max_requests_per_crawl(mut self, max: u64) -> Self {
        self.options.max_requests_per_crawl = Some(max);
        self
    }

    pub fn max_crawl_depth(mut self, depth: u32) -> Self {
        self.options.max_crawl_depth = Some(depth);
        self
    }

    pub fn request_handler_timeout(mut self, timeout: Duration) -> Self {
        self.options.request_handler_timeout = timeout;
        self
    }

    /// Skip what robots.txt disallows: `true` for the rules of any user agent (`*`), or
    /// [`RespectRobotsTxtFile::UserAgent`]; see [`CrawlerOptions::respect_robots_txt_file`].
    pub fn respect_robots_txt_file(mut self, respect: impl Into<RespectRobotsTxtFile>) -> Self {
        self.options.respect_robots_txt_file = respect.into();
        self
    }

    /// See [`CrawlerOptions::same_domain_delay`].
    pub fn same_domain_delay(mut self, delay: Duration) -> Self {
        self.options.same_domain_delay = delay;
        self
    }

    /// See [`CrawlerOptions::blocked_status_codes`].
    pub fn blocked_status_codes(mut self, codes: impl IntoIterator<Item = u16>) -> Self {
        self.options.blocked_status_codes = codes.into_iter().collect();
        self
    }

    /// See [`CrawlerOptions::retry_on_blocked`].
    pub fn retry_on_blocked(mut self, retry_on_blocked: bool) -> Self {
        self.options.retry_on_blocked = retry_on_blocked;
        self
    }

    /// See [`CrawlerOptions::ignore_http_error_status_codes`].
    pub fn ignore_http_error_status_codes(mut self, codes: impl IntoIterator<Item = u16>) -> Self {
        self.options.ignore_http_error_status_codes = codes.into_iter().collect();
        self
    }

    /// See [`CrawlerOptions::additional_http_error_status_codes`].
    pub fn additional_http_error_status_codes(mut self, codes: impl IntoIterator<Item = u16>) -> Self {
        self.options.additional_http_error_status_codes = codes.into_iter().collect();
        self
    }

    /// See [`CrawlerOptions::id`].
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.options.id = Some(id.into());
        self
    }

    /// Configuration and storage of this crawler. Defaults to [`Services::global`]: storages
    /// under `./storage` (or `CRAWLEE_STORAGE_DIR`), purged when the first crawler starts.
    pub fn services(mut self, services: Services) -> Self {
        self.services = Some(services);
        self
    }

    /// The configuration of this crawler (`configuration`). Its storage backend and event
    /// manager stay those of [`services`](Self::services) (or of [`Services::global`]) unless
    /// given too.
    pub fn configuration(mut self, configuration: Configuration) -> Self {
        self.configuration = Some(configuration);
        self
    }

    /// Where the storages of this crawler live (`storageBackend`); the rest of its services
    /// stay those of [`services`](Self::services) (or of [`Services::global`]).
    pub fn storage_backend(mut self, storage: Arc<dyn StorageBackend>) -> Self {
        self.storage_backend = Some(storage);
        self
    }

    /// Where requests come from. Defaults to the default request queue of the services.
    pub fn request_manager(mut self, manager: Arc<dyn RequestManager>) -> Self {
        self.request_manager = Some(manager);
        self
    }

    /// A read-only source of requests, such as a [`RequestList`](crawlee_core::RequestList),
    /// read before the default request queue (`requestList`): its requests are moved to the
    /// front of the queue one by one, which keeps the retries and the new requests (see
    /// [`RequestManagerTandem`]). Cannot be combined with
    /// [`request_manager`](Self::request_manager); pass a tandem of the two as the request
    /// manager instead.
    #[deprecated(
        note = "Use `request_manager` instead: pass a tandem of the list and a queue (`to_tandem`), as JS v4 deprecates \
                `requestList`."
    )]
    pub fn request_list(mut self, list: Arc<dyn RequestLoader>) -> Self {
        self.request_list = Some(list);
        self
    }

    /// The queue to crawl instead of the default request queue (`requestQueue`), read after a
    /// [`request_list`](Self::request_list) when both are given. Cannot be combined with
    /// [`request_manager`](Self::request_manager).
    #[deprecated(note = "Use `request_manager` instead, as JS v4 deprecates `requestQueue`.")]
    pub fn request_queue(mut self, queue: Arc<dyn RequestManager>) -> Self {
        self.request_queue = Some(queue);
        self
    }

    pub fn http_client(mut self, client: Arc<dyn HttpClient>) -> Self {
        self.http_client = Some(client);
        self
    }

    /// Proxies for new sessions, e.g. a [`ProxyConfiguration`](crate::ProxyConfiguration).
    pub fn proxy_configuration(mut self, proxies: Arc<dyn ProxySource>) -> Self {
        self.proxies = Some(proxies);
        self
    }

    /// The pipeline's default concurrency (a `BasicCrawler`'s when it has none), with the
    /// shortcuts applied.
    fn default_concurrency_options(&self) -> ConcurrencyOptions {
        let mut options = self.pipeline.default_concurrency().unwrap_or_default();
        let shortcuts = &self.options;
        if let Some(max) = shortcuts.max_concurrency {
            options.max_concurrency = max;
            options.min_concurrency = options.min_concurrency.min(max);
        }
        if let Some(min) = shortcuts.min_concurrency {
            options.min_concurrency = min;
        }
        if let Some(initial) = shortcuts.initial_concurrency {
            options.desired_concurrency = Some(initial);
        }
        if let Some(max) = shortcuts.max_requests_per_minute {
            options.max_tasks_per_minute = Some(max);
        }
        options
    }

    pub fn build(mut self) -> Result<BasicCrawler<P>, BuildError> {
        self.options.request_handler_timeout = request_handler_timeout_of(self.options.request_handler_timeout);
        let concurrency_options = self.default_concurrency_options();
        // Without a request handler, requests go to the crawler's own router (`requestHandler ??
        // this.router`), which takes routes after the crawler is built.
        let router = crate::Router::new();
        let handler = self.handler.unwrap_or_else(|| Arc::new(router.clone()));
        self.pipeline.validate().map_err(BuildError::InvalidOptions)?;
        if self.request_manager.is_some() && (self.request_list.is_some() || self.request_queue.is_some()) {
            return Err(BuildError::RequestListWithRequestManager);
        }
        let shortcuts = &self.options;
        let has_shortcuts = shortcuts.min_concurrency.is_some()
            || shortcuts.max_concurrency.is_some()
            || shortcuts.initial_concurrency.is_some()
            || shortcuts.max_requests_per_minute.is_some();
        if self.concurrency_system.is_some() && has_shortcuts {
            return Err(BuildError::ConcurrencyShortcutsWithSystem);
        }
        if self.concurrency_system.is_none() {
            // Validated here; the system itself is built for every run.
            ConcurrencySystem::new(concurrency_options.clone())?;
        }
        if self.session_pool.is_some() && self.proxies.is_some() {
            return Err(BuildError::SessionPoolWithProxyConfiguration);
        }
        // Offered before the crawler builds a pacer of its own: a manager that paces, through any
        // number of wrappers, takes the delay, so that no domain ends up with two clocks. One that
        // cannot honour it fails the build, as in JS.
        let delay = self.options.same_domain_delay;
        let request_manager = self.request_manager.or(self.request_queue);
        let delay_floor_taken = match &request_manager {
            Some(manager) if !delay.is_zero() => manager
                .record_pacing_signal(&PacingSignal::MinIntervalEverywhere {
                    interval: delay,
                    scope: Some(PacingScope::RegistrableDomain),
                })
                .map_err(BuildError::PacingSignal)?,
            _ => false,
        };
        let identity = CrawlerIdentity::claim(self.options.id.clone())?;

        let services = match self.services {
            Some(services) => services.with_parts(self.configuration, self.storage_backend),
            None => Services::scoped(self.configuration, self.storage_backend),
        };
        let description = {
            // Weakly: a handler may hold on to the statistics or the session pool of the crawler, which
            // hold on to this.
            let handler = Arc::downgrade(&handler);
            let id = self.options.id.clone();
            CrawlerDescription(Arc::new(move || match &id {
                Some(id) => format!("crawler '{id}'"),
                None => {
                    let labels = handler.upgrade().map(|handler| handler.labels()).unwrap_or_default();
                    format!("{} without an id with routes [{}]", crawler_name::<P::Out>(), labels.join(", "))
                }
            }))
        };
        let own_queue = OwnQueue {
            services: services.clone(),
            id: identity.id.clone(),
            has_explicit_id: identity.has_explicit_id,
            instance_index: identity.instance_index,
            owner: description.owner("request queue"),
        };
        let state_owner = description.owner("useState() state");
        // A supplied manager was offered the delay above; the crawler's own queue does not pace, so a
        // pacer is added around it. Built here, as its generated id is its place in the creation order.
        let request_manager = if delay.is_zero() || delay_floor_taken {
            request_manager
        } else {
            let options = ThrottlingOptions {
                domains: ThrottledDomains::All,
                throttle_by: ThrottleBy::RegistrableDomain,
                min_crawl_delay: delay,
                // Only an explicit id: the instantiation index would collide with the manager's own
                // generated ids.
                id: self.options.id.clone(),
                ..ThrottlingOptions::default()
            };
            let own_queue = own_queue.clone();
            let inner: InnerFactory = Arc::new(move || {
                let (supplied, own_queue) = (request_manager.clone(), own_queue.clone());
                Box::pin(async move {
                    Ok(match supplied {
                        Some(manager) => manager,
                        None => Arc::new(own_queue.open().await?),
                    })
                })
            });
            let pacer = ThrottlingRequestManager::built_by(&description, options, &services, inner)
                .map_err(|err| BuildError::InvalidOptions(err.into()))?;
            Some(Arc::new(pacer) as Arc<dyn RequestManager>)
        };
        let owns_session_pool = self.session_pool.is_none();
        // The pool and the statistics take only an explicit id, as the instantiation index would
        // collide with their own generated ids.
        let (sessions, session_pool) = self.session_pool.unwrap_or_else(|| {
            // The proxies of the sessions, restored ones included, come from the proxy
            // configuration, which gets the proxy a session was given or saved with.
            let create = self.proxies.clone().map(proxied_session_function);
            let options = SessionPoolOptions { create_session_function: create, ..Default::default() };
            let pool = match &self.options.id {
                Some(id) => SessionPool::with_id(id.clone(), options),
                None => SessionPool::new(options),
            };
            let pool = Arc::new(pool.built_by(&description));
            (pool.clone(), Some(pool))
        });
        let (statistics, owned_statistics): (Arc<dyn StatisticsRecorder>, _) = match self.statistics {
            Some(statistics) => (statistics, None),
            None => {
                let message = format!("{} request statistics:", crawler_name::<P::Out>());
                let statistics = match &self.options.id {
                    Some(id) => Statistics::with_id(id.clone()),
                    None => Statistics::new(),
                };
                let statistics = Arc::new(statistics.with_log_message(message).built_by(&description));
                (statistics.clone(), Some(statistics))
            }
        };
        Ok(BasicCrawler {
            inner: Arc::new(Inner {
                pipeline: self.pipeline,
                handler,
                router,
                error_handler: self.error_handler,
                failed_request_handler: self.failed_request_handler,
                on_skipped_request: self.on_skipped_request,
                status_message_callback: self.status_message_callback,
                task_loop: self.task_loop,
                options: self.options,
                identity,
                services,
                request_manager,
                own_queue,
                state_owner,
                request_list: self.request_list,
                http_client: self.http_client.unwrap_or_else(crawlee_http_client::default_client),
                sessions,
                session_pool,
                owns_session_pool,
                proxies: self.proxies,
                statistics,
                owned_statistics,
                injected_concurrency: self.concurrency_system,
                concurrency_options,
                concurrency: parking_lot::Mutex::new(None),
                run: parking_lot::Mutex::new(None),
                warned: Default::default(),
                has_finished_before: Default::default(),
                shared: OnceCell::new(),
            }),
        })
    }
}

impl<P> BasicCrawler<P>
where
    P: Middleware<BasicContext>,
    P::Out: CrawlingContext,
{
    async fn shared(&self) -> anyhow::Result<&Arc<CrawlerShared>> {
        let inner = &self.inner;
        inner
            .shared
            .get_or_try_init(|| async {
                // Before anything is opened, so the storages this crawler uses start empty.
                inner.services.purge_on_start().await?;
                let mut request_manager: Arc<dyn RequestManager> = match &inner.request_manager {
                    Some(manager) => manager.clone(),
                    None => Arc::new(inner.own_queue.open().await?),
                };
                // The list is read first, while new requests still have somewhere writable to go.
                if let Some(list) = &inner.request_list {
                    request_manager = Arc::new(RequestManagerTandem::new(list.clone(), request_manager));
                }
                let dataset = inner.services.open_dataset(&StorageIdentifier::Default).await?;
                let key_value_store = inner.services.open_key_value_store(&StorageIdentifier::Default).await?;
                // Locked for slightly longer than the longest handler timeout, and at least a minute,
                // so that a request is not handed out again while it is processed
                // (`applyRequestManagerTimeouts`).
                let handler_timeout =
                    inner.options.request_handler_timeout.max(inner.handler.max_timeout().unwrap_or_default());
                let lock_time = handler_timeout.saturating_add(Duration::from_secs(5)).max(Duration::from_secs(60));
                request_manager.set_expected_request_processing_time(lock_time).await?;
                Ok::<_, anyhow::Error>(Arc::new(CrawlerShared {
                    services: inner.services.clone(),
                    request_manager,
                    dataset,
                    key_value_store,
                    http_client: inner.http_client.clone(),
                    statistics: inner.statistics.clone(),
                    max_crawl_depth: inner.options.max_crawl_depth,
                    max_requests_per_crawl: inner.options.max_requests_per_crawl,
                    on_skipped_request: inner.on_skipped_request.clone(),
                    user_data_validator: inner.handler.user_data_validator(),
                    requests_added: Notify::new(),
                    state_key: format!("{CRAWLEE_STATE_KEY}_{}", inner.identity.id),
                    state_owner: (!inner.identity.has_explicit_id).then(|| inner.state_owner.clone()),
                    state_claimed: OnceCell::new(),
                    in_flight: AtomicUsize::new(0),
                    drained: Notify::new(),
                    robots: inner
                        .options
                        .respect_robots_txt_file
                        .user_agent()
                        .map(str::to_owned)
                        .map(|user_agent| RobotsCache::new(user_agent).with_sessions(inner.sessions.clone())),
                    warned: Default::default(),
                    status_codes: StatusCodeOptions::from_options(&inner.options),
                }))
            })
            .await
    }

    /// Adds requests to the crawler's queue in batches, as `crawler.addRequests()` in Crawlee for
    /// JS: the first 1000 before returning, the rest in the background, 1000 at a time with a pause
    /// of 1 s after each. The crawler is not finished while they are being added.
    ///
    /// Requests deeper than `max_crawl_depth` or disallowed by robots.txt are skipped, and no more
    /// are added than `max_requests_per_crawl` leaves room for (then every batch is awaited).
    pub async fn add_requests<I, R>(&self, requests: I) -> anyhow::Result<AddRequestsBatchedResult>
    where
        I: IntoIterator<Item = R>,
        R: Into<Request>,
    {
        self.add_requests_with_options(requests, CrawlerAddRequestsOptions::default()).await
    }

    /// [`add_requests`](Self::add_requests) with filters (`include`, `exclude`, `strategy`,
    /// `transform`, `limit`), labels and batching options.
    pub async fn add_requests_with_options<I, R>(
        &self,
        requests: I,
        options: impl Into<CrawlerAddRequestsOptions>,
    ) -> anyhow::Result<AddRequestsBatchedResult>
    where
        I: IntoIterator<Item = R>,
        R: Into<Request>,
    {
        let shared = self.shared().await?;
        let requests: Vec<Request> = requests.into_iter().map(Into::into).collect();
        Ok(shared.add_requests_filtered(requests, &options.into()).await?)
    }

    /// What the crawler records its requests in (`statistics`).
    pub fn statistics(&self) -> &Arc<dyn StatisticsRecorder> {
        &self.inner.statistics
    }

    /// The crawler's default router (`router`): the request handler when the builder was given
    /// none. Routes can be added to it after the crawler is built, also while it runs.
    ///
    /// ```
    /// use crawlee_basic::{BasicContext, BasicCrawler};
    ///
    /// let crawler = BasicCrawler::builder().build().unwrap();
    /// crawler.router().add_default_handler(|ctx: BasicContext| async move {
    ///     println!("{}", ctx.request().url);
    ///     Ok(())
    /// });
    /// ```
    pub fn router(&self) -> &crate::Router<P::Out> {
        &self.inner.router
    }

    /// Where the crawler takes its sessions from (`sessionPool`): its own [`SessionPool`], or the
    /// source supplied. `downcast_ref` of `dyn SessionSource` gives its concrete type.
    pub fn session_pool(&self) -> &Arc<dyn SessionSource> {
        &self.inner.sessions
    }

    /// The crawler's id; see [`CrawlerOptions::id`].
    pub fn id(&self) -> &str {
        &self.inner.identity.id
    }

    /// The proxy source given to the builder (`proxyConfiguration`); `None` without one.
    pub fn proxy_configuration(&self) -> Option<&Arc<dyn ProxySource>> {
        self.inner.proxies.as_ref()
    }

    /// Whether a run of this crawler has finished (`hasFinishedBefore`).
    pub fn has_finished_before(&self) -> bool {
        self.inner.has_finished_before.load(Ordering::Acquire)
    }

    /// State shared by the crawl and saved with it; see [`BasicContext::use_state`].
    pub async fn use_state<T>(
        &self,
        default: impl Fn() -> T + Send + Sync + 'static,
    ) -> anyhow::Result<Arc<AutoSavedValue<T>>>
    where
        T: Serialize + DeserializeOwned + Send + Sync + 'static,
    {
        self.shared().await?.use_state(default).await
    }

    /// Logs a status message and emits it as [`Event::StatusMessage`] (which the Apify SDK
    /// forwards to the platform). The crawler sets one every
    /// [`status_message_logging_interval`](CrawlerOptions::status_message_logging_interval).
    pub fn set_status_message(&self, message: impl Into<String>, options: SetStatusMessageOptions) {
        let SetStatusMessageOptions { level, is_terminal } = options;
        let message = message.into();
        match level {
            StatusLevel::Debug => tracing::debug!(terminal = is_terminal, "{message}"),
            StatusLevel::Info => tracing::info!(terminal = is_terminal, "{message}"),
            StatusLevel::Warning => tracing::warn!(terminal = is_terminal, "{message}"),
            StatusLevel::Error => tracing::error!(terminal = is_terminal, "{message}"),
        }
        self.inner.services.events.emit(Event::StatusMessage(StatusMessage {
            crawler_id: self.inner.identity.id.clone(),
            message,
            is_terminal,
            level,
        }));
    }

    /// Stops starting requests and waits for the running ones to finish (`pause(timeoutSecs)`);
    /// with a `timeout`, fails once it passes first (a zero one is none, as in JS). Unlike
    /// [`stop`](Self::stop), the run does not end: it waits for [`resume`](Self::resume). A crawler
    /// already paused returns at once.
    pub async fn pause(&self, timeout: Option<Duration>) -> anyhow::Result<()> {
        let Some(run) = self.live_run() else {
            tracing::warn!("Cannot pause a crawler that is not running.");
            return Ok(());
        };
        if run.paused.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        self.wait_for_running_tasks(timeout).await
    }

    /// Waits until no request is processed; with a `timeout`, fails once it passes first.
    async fn wait_for_running_tasks(&self, timeout: Option<Duration>) -> anyhow::Result<()> {
        let shared = self.shared().await?;
        match timeout.filter(|timeout| !timeout.is_zero()) {
            Some(timeout) => tokio::time::timeout(timeout, shared.wait_until_drained()).await.map_err(|_| {
                anyhow::anyhow!(
                    "The pool's running tasks did not finish in {} secs after pool.pause() invocation.",
                    timeout.as_secs_f64()
                )
            }),
            None => {
                shared.wait_until_drained().await;
                Ok(())
            }
        }
    }

    pub async fn resume(&self) -> anyhow::Result<()> {
        let Some(run) = self.live_run() else {
            tracing::warn!("Cannot resume a crawler that is not running.");
            return Ok(());
        };
        run.paused.store(false, Ordering::Release);
        run.resumed.notify_waiters();
        Ok(())
    }

    /// Stops the run gracefully: no new request starts, and the run ends once the running ones
    /// are finished. Requests still in the queue are left there. `reason` is logged, by default
    /// "The crawler has been gracefully stopped.".
    pub fn stop(&self, reason: Option<&str>) {
        match self.live_run() {
            Some(run) => run.stop(reason.unwrap_or("The crawler has been gracefully stopped.")),
            None => tracing::warn!("Cannot stop a crawler that is not running."),
        }
    }

    /// Ends the run in progress now, without waiting for it (`crawler.teardown()` in JS): tears
    /// down a session pool the crawler built, saves every state, then aborts the run. No new
    /// request starts, and the running ones go on, detached from the run, until they settle: they
    /// may still write results and mark their requests handled after `run` has returned. Requests
    /// still in the queue are left there. [`run`](Self::run) returns once its own end is done. To let the running
    /// requests finish instead, use [`stop`](Self::stop). Without a run, the pool is torn down
    /// and the state saved all the same.
    pub async fn teardown(&self) {
        self.tear_down_owned_state().await;
        if let Some(run) = self.live_run() {
            run.abort();
        }
    }

    /// Tears down a session pool the crawler built, then saves every state (`teardown()` of JS,
    /// less the run).
    async fn tear_down_owned_state(&self) {
        let inner = &self.inner;
        if let Some(pool) = inner.session_pool.as_ref().filter(|_| inner.owns_session_pool) {
            pool.teardown().await;
        }
        inner.services.events.emit(Event::PersistState { is_migrating: false });
        inner.services.events.wait_for_all_listeners_to_complete().await;
    }

    /// Logs `message` as a warning unless this crawler logged it before (`log.warningOnce`).
    fn warn_once(&self, message: String) {
        if self.inner.warned.lock().insert(message.clone()) {
            tracing::warn!("{message}");
        }
    }

    /// Whether [`run`](Self::run) is in progress.
    pub fn running(&self) -> bool {
        self.live_run().is_some()
    }

    fn live_run(&self) -> Option<Arc<RunState>> {
        self.inner.run.lock().clone()
    }

    /// On a migration or abort, after the run was paused (`was_paused` if it was paused before):
    /// waits until the running requests finished (for at most `SAFE_MIGRATION_WAIT`), then saves every state after them, all at once: the statistics, the sessions, a request
    /// list, `use_state` and any other `RecoverableState`. In JS, the state is saved as the
    /// migration or abort starts, while requests still run, and only the statistics after them; a
    /// request that finished meanwhile stayed in progress in a saved request list and was crawled
    /// again. The saves are not awaited here, in a listener: whoever waits for the listeners (the
    /// Apify SDK's exit and reboot) waits for them too.
    async fn pause_on_migration(&self, was_paused: bool, is_migrating: bool) {
        if !was_paused && self.wait_for_running_tasks(Some(SAFE_MIGRATION_WAIT)).await.is_err() {
            tracing::error!(
                "The crawler was paused due to migration to another host, but some requests did not finish in \
                 time. Those requests' results may be duplicated."
            );
        }
        self.inner.services.events.emit(Event::PersistState { is_migrating });
    }

    /// Updates the status message every `status_message_logging_interval` until the returned task is
    /// aborted.
    fn spawn_status_logger(
        &self,
        shared: Arc<CrawlerShared>,
        concurrency: Arc<dyn ConcurrencyGovernor>,
    ) -> tokio::task::JoinHandle<()> {
        let crawler = self.clone();
        let interval = self.inner.options.status_message_logging_interval;
        tokio::spawn(async move {
            let statistics = &crawler.inner.statistics;
            let mut previous = statistics.state();
            let mut ticker = tokio::time::interval(interval.max(Duration::from_millis(1)));
            ticker.tick().await;
            loop {
                ticker.tick().await;
                let state = statistics.state();
                let failed_delta = state.requests_failed.saturating_sub(previous.requests_failed);
                let message = if failed_delta > 0 {
                    format!(
                        "Experiencing problems, {failed_delta} failed requests in the past {} seconds.",
                        interval.as_secs_f64()
                    )
                } else {
                    let total = shared.request_manager.total_count().await.unwrap_or(0);
                    let total = if total > 0 { format!("/{total}") } else { String::new() };
                    format!(
                        "Crawled {}{total} pages, {} failed requests, desired concurrency {}.",
                        state.requests_succeeded,
                        state.requests_failed,
                        concurrency.desired_concurrency()
                    )
                };
                let previous_state = std::mem::replace(&mut previous, state.clone());
                match &crawler.inner.status_message_callback {
                    Some(callback) => {
                        callback(StatusMessageInfo { crawler: crawler.clone(), message, state, previous_state }).await
                    }
                    None => crawler.set_status_message(message, SetStatusMessageOptions::default()),
                }
            }
        })
    }

    /// The default dataset (`crawler.getDataset()`).
    async fn default_dataset(&self) -> anyhow::Result<Dataset> {
        Ok(self.shared().await?.dataset.clone())
    }

    pub async fn request_manager(&self) -> anyhow::Result<Arc<dyn RequestManager>> {
        Ok(self.shared().await?.request_manager.clone())
    }

    /// Pushes `data` to the default dataset (`crawler.pushData()`). Called while a request is
    /// handled, it is part of the request's transaction, as every dataset write there is.
    pub async fn push_data<T: Serialize + ?Sized>(&self, data: &T) -> anyhow::Result<()> {
        Ok(self.default_dataset().await?.push_data(data).await?)
    }

    /// Pushes `data` to the dataset `dataset` (`crawler.pushData(data, datasetIdentifier)`).
    pub async fn push_data_to<T: Serialize + ?Sized>(
        &self,
        data: &T,
        dataset: impl Into<StorageRef>,
    ) -> anyhow::Result<()> {
        Ok(self.get_dataset(dataset).await?.push_data(data).await?)
    }

    /// The dataset `id`, opened through the crawler's services (`crawler.getDataset()`).
    pub async fn get_dataset(&self, id: impl Into<StorageRef>) -> anyhow::Result<Dataset> {
        Ok(self.inner.services.open_dataset(id).await?)
    }

    /// A page of the default dataset (`crawler.getData()`).
    pub async fn get_data<T: DeserializeOwned>(
        &self,
        options: crawlee_core::storage::backend::DatasetListOptions,
    ) -> anyhow::Result<crawlee_core::storage::dataset::DatasetPage<T>> {
        Ok(self.default_dataset().await?.get_data(options).await?)
    }

    /// Writes the default dataset to a file (`crawler.exportData(path, format, options)`): a
    /// JSON array (indented by 4 spaces, as JS writes it) or CSV. Without a `format`, the
    /// extension of `path` (any case) decides. `options` choose the fields, the order and, for
    /// CSV, whether every key becomes a column (`collect_all_keys`). Returns the items written.
    pub async fn export_data(
        &self,
        path: impl AsRef<std::path::Path>,
        format: Option<ExportFormat>,
        options: DatasetExportOptions,
    ) -> anyhow::Result<Vec<serde_json::Value>> {
        let path = path.as_ref();
        let format = match format {
            Some(format) => format,
            None => match path.extension().and_then(|ext| ext.to_str()).map(str::to_ascii_lowercase).as_deref() {
                Some("json") => ExportFormat::Json,
                Some("csv") => ExportFormat::Csv,
                _ => anyhow::bail!(
                    "Failed to infer format from the path: '{}'. Supported formats: json, csv",
                    path.display()
                ),
            },
        };
        let items: Vec<serde_json::Value> = self.default_dataset().await?.export(&options).await?;

        let content = match format {
            ExportFormat::Json => {
                let mut out = Vec::new();
                let formatter = serde_json::ser::PrettyFormatter::with_indent(b"    ");
                let mut serializer = serde_json::Serializer::with_formatter(&mut out, formatter);
                items.serialize(&mut serializer)?;
                out.push(b'\n');
                String::from_utf8(out)?
            }
            ExportFormat::Csv => crawlee_core::storage::dataset::items_to_csv(&items, options.collect_all_keys),
        };

        if let Some(parent) = path.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            tokio::fs::create_dir_all(parent).await?;
        }
        tokio::fs::write(path, content).await?;
        tracing::info!("Export to {} finished!", path.display());
        Ok(items)
    }

    /// Adds `requests` and crawls until the queue is finished (or a limit is reached, or
    /// [`stop`](Self::stop) is called).
    ///
    /// Running a crawler again continues with the same request queue: requests handled before are
    /// not crawled again. The crawler's own statistics and session pool start over.
    ///
    /// Returns an error only for a critical failure (a [`CriticalError`], a missing route, an
    /// error handler that failed or a storage failure); failed requests are reported in the
    /// statistics.
    ///
    /// [`CriticalError`]: crawlee_core::CriticalError
    pub async fn run<I, R>(&self, requests: I) -> anyhow::Result<FinalStatistics>
    where
        I: IntoIterator<Item = R>,
        R: Into<Request>,
    {
        self.run_with_options(requests, CrawlerAddRequestsOptions::default()).await
    }

    /// [`run`](Self::run), adding `requests` with `options` (`crawler.run(requests, options)`):
    /// a label, user data, filters, batching, ...
    pub async fn run_with_options<I, R>(
        &self,
        requests: I,
        options: impl Into<CrawlerAddRequestsOptions>,
    ) -> anyhow::Result<FinalStatistics>
    where
        I: IntoIterator<Item = R>,
        R: Into<Request>,
    {
        let span = telemetry::run_span(&crawler_name::<P::Out>());
        // A crawl run by a handler of another crawler is not part of the handler's transaction.
        let run = crawlee_core::with_direct_storage_access(self.run_in_span(requests, options.into()));
        let result = run.instrument(span.clone()).await;
        telemetry::record_result(&span, &result);
        result
    }

    async fn run_in_span<I, R>(
        &self,
        requests: I,
        options: CrawlerAddRequestsOptions,
    ) -> anyhow::Result<FinalStatistics>
    where
        I: IntoIterator<Item = R>,
        R: Into<Request>,
    {
        let inner = &self.inner;
        let run = {
            let mut live = inner.run.lock();
            if live.is_some() {
                anyhow::bail!(
                    "This crawler instance is already running, you can add more requests to it via \
                     `crawler.add_requests()`."
                );
            }
            // A crawler-built concurrency system is built for every run, so that it starts from a
            // clean slate; a supplied one belongs to the caller.
            let (concurrency, owned): (Arc<dyn ConcurrencyGovernor>, _) = match &inner.injected_concurrency {
                Some(system) => (system.clone(), None),
                None => {
                    let system = Arc::new(ConcurrencySystem::new(inner.concurrency_options.clone())?);
                    (system.clone(), Some(system))
                }
            };
            *inner.concurrency.lock() = Some(concurrency.clone());
            let run = Arc::new(RunState::new(concurrency, owned));
            *live = Some(run.clone());
            run
        };
        // Lets the crawler run again however this run ends.
        let _live = LiveRun(&inner.run);
        let concurrency = run.concurrency.clone();
        let owned_concurrency = run.owned_concurrency.clone();
        let events = &inner.services.events;

        // Whether this run started capturing the statistics, which a failed start then stops.
        let capturing = AtomicBool::new(false);
        let started = async {
            if inner.has_finished_before.load(Ordering::Acquire) {
                // Only what the crawler built starts over; what was supplied keeps its state.
                if let Some(statistics) = &inner.owned_statistics {
                    statistics.reset();
                    statistics.reset_store().await?;
                }
                if let Some(pool) = inner.session_pool.as_ref().filter(|_| inner.owns_session_pool) {
                    pool.reset();
                    pool.reset_store().await?;
                }
            }
            let shared = self.shared().await?.clone();
            if let Some(pool) = &inner.session_pool {
                pool.initialize(&inner.services).await?;
            }
            // The batches after the first are added in the background, which logs those that fail.
            self.add_requests_with_options(requests, options).await?;
            // A borrowed one that is not running is rejected by the task loop.
            if let Some(system) = &owned_concurrency {
                system.start(&inner.services).await?;
            }
            self.warn_of_a_short_internal_timeout();
            // After the start requests are added, as in JS: their limit counts from this run's
            // statistics, not from those of a run this one resumes. Loads that state, if the crawl
            // is resuming. Statistics another crawler uses as well are set up once (a second
            // capture of the same statistics at once fails, as in JS).
            inner.statistics.clone().start_capturing(&inner.services).await?;
            capturing.store(true, Ordering::Release);
            Ok::<_, anyhow::Error>(shared)
        };
        let shared = match started.await {
            Ok(shared) => shared,
            Err(err) => {
                // Cleaned up, so that a failed start does not leave anything running.
                if let Some(system) = &owned_concurrency {
                    system.stop().await;
                }
                if capturing.load(Ordering::Acquire) {
                    inner.statistics.stop_capturing().await;
                }
                // `teardown()`: an owned session pool and the state of the run, as in JS.
                self.tear_down_owned_state().await;
                return Err(err);
            }
        };

        tracing::debug!(
            min_concurrency = owned_concurrency.as_ref().map(|system| system.min_concurrency()),
            max_concurrency = owned_concurrency.as_ref().map(|system| system.max_concurrency()),
            desired_concurrency = concurrency.desired_concurrency(),
            "Concurrency of the run."
        );
        let status_logger = self.spawn_status_logger(shared.clone(), concurrency.clone());
        self.set_status_message(
            "Starting the crawler.",
            SetStatusMessageOptions { level: StatusLevel::Info, ..Default::default() },
        );

        let pause_listeners = [EventKind::Migrating, EventKind::Aborting].map(|kind| {
            let (crawler, run) = (self.clone(), run.clone());
            events.on(kind, move |_| {
                // Right away, not in the task of the listener: an event from before the run, which the
                // event manager replays here, keeps the run from starting any request.
                let was_paused = run.paused.swap(true, Ordering::AcqRel);
                let crawler = crawler.clone();
                async move { crawler.pause_on_migration(was_paused, kind == EventKind::Migrating).await }
            })
        });
        let sigint = sigint::listen();
        let sigint_handler = {
            let (crawler, run) = (self.clone(), run.clone());
            tokio::spawn(async move {
                sigint.notified().await;
                tracing::warn!(
                    "Pausing... Press CTRL+C again to force exit. To resume, do: CRAWLEE_PURGE_ON_START=0 cargo run"
                );
                let was_paused = run.paused.swap(true, Ordering::AcqRel);
                crawler.pause_on_migration(was_paused, false).await;
                crawler.inner.services.events.wait_for_all_listeners_to_complete().await;
                run.abort();
            })
        };

        let mut result = self.task_loop(&shared, &run).await;
        sigint_handler.abort();
        for id in pause_listeners {
            events.off(id);
        }

        // The final status message, from the final statistics, goes out with the final saves; JS
        // sets it after them. No periodic status message comes after it.
        status_logger.abort();
        let state = inner.statistics.state();
        let stats = FinalStatistics::new(
            state.requests_succeeded,
            state.requests_failed,
            state.request_retry_histogram,
            inner.statistics.calculate(),
        );
        self.set_status_message(
            format!(
                "Finished! Total {} requests: {} succeeded, {} failed.",
                stats.requests_total, stats.requests_succeeded, stats.requests_failed
            ),
            SetStatusMessageOptions { level: StatusLevel::Info, is_terminal: true },
        );

        // Save the final state: the statistics, the sessions and everything else that listens to
        // `PersistState` (such as `use_state`), all at once; JS saves them one after the other.
        // Polled in order (`biased`): each teardown stops listening before its first `await`, so
        // `PersistState`, emitted last, does not save the statistics or the sessions a second time.
        // Only a pool the crawler built is torn down; a supplied one is its owner's to tear down.
        let sessions = async {
            if let Some(pool) = inner.session_pool.as_ref().filter(|_| inner.owns_session_pool) {
                pool.teardown().await;
            }
        };
        // The event manager outlives the run, so the state of the run is saved by an explicit event.
        let others = async {
            events.emit(Event::PersistState { is_migrating: false });
            events.wait_for_all_listeners_to_complete().await;
        };
        tokio::join!(biased; inner.statistics.stop_capturing(), sessions, others);

        tracing::info!(
            requests_succeeded = stats.requests_succeeded,
            requests_failed = stats.requests_failed,
            retry_histogram = ?stats.retry_histogram,
            request_avg_failed_duration_millis = ?stats.request_avg_failed_duration_millis,
            request_avg_succeeded_duration_millis = ?stats.request_avg_succeeded_duration_millis,
            requests_succeeded_per_minute = stats.requests_succeeded_per_minute,
            requests_failed_per_minute = stats.requests_failed_per_minute,
            request_total_duration_millis = stats.request_total_duration_millis,
            requests_total = stats.requests_total,
            crawler_runtime_millis = stats.crawler_runtime_millis,
            "Final request statistics:"
        );
        if stats.requests_total == 0 {
            // Starting against handled requests is resuming a crawl; doing nothing then is a mistake.
            let already_handled = shared.request_manager.handled_count().await.unwrap_or(0);
            if already_handled > 0 {
                self.warn_once(format!(
                    "This crawl processed no requests - the request manager holds {already_handled} request{}, all of \
                     them already handled, and a failed request counts as handled too. Nothing empties a queue \
                     between runs, so to crawl them again, purge it or use a fresh one (e.g. a request queue opened \
                     with an alias) with a freshly created crawler instance.",
                    if already_handled == 1 { "" } else { "s" }
                ));
            }
        }
        let errors = inner.statistics.error_tracker();
        if errors.total() != 0 {
            let most_common: Vec<String> = errors
                .most_popular_errors(3)
                .iter()
                .map(|(count, path)| {
                    let last = path.last().map_or("", |message| message.trim());
                    let first = path.first().map_or("", String::as_str);
                    format!("{count}x: {last} ({first})")
                })
                .collect();
            tracing::info!(
                total_errors = errors.total(),
                unique_errors = errors.unique_error_count(),
                most_common_errors = ?most_common,
                "Error analysis:"
            );
        }

        let teardown = inner.services.storage.teardown();
        tokio::pin!(teardown);
        let torn_down = tokio::select! {
            torn_down = &mut teardown => torn_down,
            () = tokio::time::sleep(Duration::from_secs(1)) => {
                tracing::info!("Waiting for the storage to write its state to file system.");
                teardown.await
            }
        };
        if let Err(err) = torn_down {
            tracing::warn!("Failed to tear down the storage: {err}");
            result = result.and(Err(err.into()));
        }

        if let Some(system) = &owned_concurrency {
            system.stop().await;
        }
        inner.has_finished_before.store(true, Ordering::Release);

        result.map(|()| stats)
    }

    /// The task loop (`AutoscaledPool` of Crawlee for JS): while there is capacity and a request
    /// is ready, a task is started, and the task fetches the request itself, so that fetches
    /// overlap. Readiness is checked again as soon as a task starts or ends, when requests are
    /// added, when the request manager said a request would be ready, and every 500 ms
    /// (`maybeRunIntervalSecs`). Once no task runs and none is ready, the crawl ends if the
    /// request manager is finished.
    async fn task_loop(&self, shared: &Arc<CrawlerShared>, run: &Arc<RunState>) -> anyhow::Result<()> {
        let concurrency = &run.concurrency;
        if !concurrency.is_running() {
            return Err(anyhow::Error::from(CriticalError::new(
                "The ConcurrencySystem this crawler borrows has not been started, so system load would not be \
                 monitored and the concurrency would never be adjusted. Whoever creates a ConcurrencySystem owns its \
                 lifecycle: start it before running the crawlers that use it, and stop it once they are all done.",
            )));
        }
        let mut tasks: JoinSet<anyhow::Result<()>> = JoinSet::new();
        let mut wake_at: Option<tokio::time::Instant> = None;

        loop {
            while let Some(joined) = tasks.try_join_next() {
                Self::check_task(joined, &mut tasks)?;
            }
            if run.aborted.load(Ordering::Acquire) {
                // Ends the run without waiting for the running requests, which go on until they
                // settle (`AutoscaledPool.abort()`).
                tasks.detach_all();
                return Ok(());
            }

            // `maybeRunTask`; a paused crawler starts nothing and does not finish.
            if !run.paused.load(Ordering::Acquire) {
                // The capacity first, without the per-minute cap, then a ready request, then the
                // booking, which applies the cap (`maybeRunTask`).
                let consumer = self.inner.identity.id.as_str();
                let ready = concurrency.has_capacity_for_task(consumer)
                    && self.is_task_ready(shared, run, &mut wake_at).await.inspect_err(|err| {
                        tracing::error!(error = %format!("{err:#}"), "isTaskReadyFunction failed");
                    })?;
                // The run may have been ended or paused during the check, or a request may have
                // stopped it: then nothing starts, and whether the crawl is finished is not asked.
                if run.aborted.load(Ordering::Acquire) {
                    continue;
                }
                let held = run.paused.load(Ordering::Acquire) || run.failed.load(Ordering::Acquire);
                let task_id = run.next_task_id.fetch_add(1, Ordering::Relaxed).to_string();
                if ready && !held && concurrency.try_register_task_start(consumer, &task_id) {
                    let crawler = self.clone();
                    let (shared, run) = (shared.clone(), run.clone());
                    let slot =
                        ConcurrencySlot { governor: concurrency.clone(), consumer: consumer.to_owned(), task_id };
                    let in_flight = InFlight::new(shared.clone());
                    tasks.spawn(
                        async move {
                            let _slot = slot;
                            let _in_flight = in_flight;
                            crawler.run_task(shared, run).await
                        }
                        .in_current_span(),
                    );
                    // Try the next one right away, to build up concurrency.
                    continue;
                }
                // `maybeFinish`
                let finished = || async {
                    self.is_finished(shared, run).await.inspect_err(|err| {
                        tracing::error!(error = %format!("{err:#}"), "isFinishedFunction failed.");
                    })
                };
                if !ready && !held && tasks.is_empty() && finished().await? {
                    return Ok(());
                }
            }

            let added = shared.requests_added.notified();
            let resumed = run.resumed.notified();
            let nudged = run.nudge.notified();
            let wake = async {
                match wake_at {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                Some(joined) = tasks.join_next(), if !tasks.is_empty() => Self::check_task(joined, &mut tasks)?,
                () = added => {}
                () = resumed => {}
                () = nudged => {}
                () = wake => wake_at = None,
                () = tokio::time::sleep(MAYBE_RUN_INTERVAL) => {}
            }
        }
    }

    /// `isMaxPagesExceeded`: `maxRequestsPerCrawl && maxRequestsPerCrawl <= handledRequestsCount`.
    fn max_requests_per_crawl_reached(&self) -> bool {
        self.inner
            .options
            .max_requests_per_crawl
            .is_some_and(|max| max > 0 && max <= self.inner.statistics.requests_handled())
    }

    /// Whether a task may start: the limits are not reached and the request manager has a
    /// request (`isTaskReadyFunction`). A manager that will have one later sets `wake_at`.
    async fn is_task_ready(
        &self,
        shared: &CrawlerShared,
        run: &RunState,
        wake_at: &mut Option<tokio::time::Instant>,
    ) -> anyhow::Result<bool> {
        // As in JS, only the handled requests count: the requests in flight may take the crawl past
        // the limit ("might be slightly higher than this value"), and 0 sets no limit here.
        if let Some(max) = self.inner.options.max_requests_per_crawl
            && self.max_requests_per_crawl_reached()
        {
            run.log_once("shuttingDown", || {
                format!(
                    "Crawler reached the maxRequestsPerCrawl limit of {max} requests and will shut down soon. \
                     Requests that are in progress will be allowed to finish."
                )
            });
            return Ok(false);
        }
        if run.stop_requested.load(Ordering::Acquire) {
            run.log_once("shuttingDown", || {
                "No new requests are allowed because the `stop()` method has been called. Ongoing requests will be \
                 allowed to complete."
                    .to_owned()
            });
            return Ok(false);
        }
        if let Some(is_task_ready) = &self.inner.task_loop.is_task_ready {
            return is_task_ready().await;
        }
        match shared.request_manager.check_readiness().await? {
            RequestSourceStatus::Ready => Ok(true),
            RequestSourceStatus::Waiting { ready_at: Some(at) } => {
                let at = tokio::time::Instant::from_std(at);
                // A single wake-up, which only an earlier one replaces (`scheduleWake`).
                if wake_at.is_none_or(|current| at < current) {
                    *wake_at = Some(at);
                }
                Ok(false)
            }
            _ => Ok(false),
        }
    }

    /// Whether the crawl is over, asked once nothing runs and nothing is ready
    /// (`isFinishedFunction`).
    async fn is_finished(&self, shared: &CrawlerShared, run: &RunState) -> anyhow::Result<bool> {
        if let Some(max) = self.inner.options.max_requests_per_crawl
            && self.max_requests_per_crawl_reached()
        {
            tracing::info!(
                "Earlier, the crawler reached the maxRequestsPerCrawl limit of {max} requests and all requests that \
                 were in progress at that time have now finished. In total, the crawler processed {} requests and \
                 will shut down.",
                self.inner.statistics.requests_handled()
            );
            return Ok(true);
        }
        if run.stop_requested.load(Ordering::Acquire) {
            tracing::info!("The crawler has finished all the remaining ongoing requests and will shut down now.");
            return Ok(true);
        }
        // Asked only once nothing runs: where a crawl that cannot progress is told apart from one
        // that is merely waiting.
        let state = shared.request_manager.check_readiness().await?;
        // With `keep_alive`, an empty queue is waited out, and so is a domain that stalls.
        if self.inner.options.keep_alive {
            return Ok(false);
        }
        if let RequestSourceStatus::Stalled { reason } = state {
            return Err(PersistentRateLimitError { reason }.into());
        }
        let finished = match &self.inner.task_loop.is_finished {
            Some(is_finished) => is_finished().await?,
            None => state == RequestSourceStatus::Finished,
        };
        if finished {
            match self.inner.task_loop.is_finished {
                Some(_) => {
                    tracing::info!("Crawler's custom isFinishedFunction() returned true, the crawler will shut down.")
                }
                None => tracing::info!("All requests from the queue have been processed, the crawler will shut down."),
            }
        }
        Ok(finished)
    }

    /// One task: fetches a request and processes it (`runTaskFunction`).
    async fn run_task(&self, shared: Arc<CrawlerShared>, run: Arc<RunState>) -> anyhow::Result<()> {
        let internal_timeout = self.internal_timeout();
        let manager = shared.request_manager.clone();
        let fetched = with_deadline(
            internal_timeout,
            &format!("Fetching next request timed out after {} seconds.", internal_timeout.as_secs_f64()),
            READY_ONLY.scope((), async { Ok(manager.fetch_next_request().await?) }),
        )
        .await?;
        let Some(mut request) = fetched else { return Ok(()) };
        if run.failed.load(Ordering::Acquire) {
            // The crawl is stopping, and this may be the request that stopped it, given back after
            // this task was started.
            let _ = tokio::time::timeout(internal_timeout, manager.reclaim_request(&request, true)).await;
            return Ok(());
        }
        // An old one must not be carried over to a retry.
        request.loaded_url = None;
        self.process_request(shared, &run, request).await
    }

    /// The timeout of the crawler's own operations: storage calls, error handling, and the
    /// request as a whole (`internalTimeoutMillis`): the configured
    /// [`internal_timeout`](crawlee_core::Configuration::internal_timeout), or twice the handler
    /// timeout, at least 5 min.
    /// Warns when the internal timeout is shorter than the navigation and the request handler
    /// together: it is raised per request, so the configured value is in effect ignored (`init`).
    fn warn_of_a_short_internal_timeout(&self) {
        let internal_timeout = self.internal_timeout();
        let phases = self.inner.pipeline.navigation_timeout() + self.handler_timeout(None);
        if internal_timeout < phases {
            tracing::warn!(
                "CRAWLEE_INTERNAL_TIMEOUT ({}s) is shorter than the navigation and request handler timeouts combined \
                 ({}s); it will be raised per request so it does not cut them short.",
                internal_timeout.as_secs_f64(),
                phases.as_secs_f64()
            );
        }
    }

    fn internal_timeout(&self) -> Duration {
        self.inner
            .services
            .configuration
            .internal_timeout
            .unwrap_or_else(|| {
                self.inner.options.request_handler_timeout.saturating_mul(2).max(Duration::from_secs(300))
            })
            .min(MAX_TIMEOUT)
    }

    /// The concurrency system of the run in progress, or of the last run; `None` before the
    /// first. A crawler-built one is built for every run, so do not keep it across runs.
    pub fn concurrency_system(&self) -> Option<Arc<dyn ConcurrencyGovernor>> {
        self.inner.concurrency.lock().clone()
    }

    fn check_task(
        joined: Result<anyhow::Result<()>, tokio::task::JoinError>,
        tasks: &mut JoinSet<anyhow::Result<()>>,
    ) -> anyhow::Result<()> {
        match joined {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => {
                // The run fails without waiting for the other running requests, which go on until
                // they settle, as `AutoscaledPool` only rejects its promise.
                tasks.detach_all();
                // A critical error is not logged here, as in JS: the caller of `run` gets it.
                if ErrorKind::of(&err) != ErrorKind::Critical {
                    tracing::error!(error = %format!("{err:#}"), "runTaskFunction failed.");
                }
                Err(err)
            }
            Err(join_error) if join_error.is_cancelled() => Ok(()),
            Err(join_error) => {
                tasks.detach_all();
                let err = anyhow::anyhow!("request task failed: {join_error}");
                tracing::error!(error = %err, "runTaskFunction failed.");
                Err(err)
            }
        }
    }

    /// The session of a request (`resolveSession`): the one it is pinned to, or one from the pool.
    /// A pinned session the pool does not have (or that is no longer usable) is an error, and so
    /// is a session that could not be created.
    async fn session_for(&self, request: &Request) -> anyhow::Result<Arc<dyn CrawlerSession>> {
        let session = self.inner.sessions.get_session(request.session_id()).await?;
        let missing = || MissingSessionError { session_id: request.session_id().map(str::to_owned) };
        Ok(session.ok_or_else(missing)?)
    }

    /// Processes one request. Returns `Err` only for errors that must stop the crawl.
    async fn process_request(
        &self,
        shared: Arc<CrawlerShared>,
        run: &RunState,
        request: Request,
    ) -> anyhow::Result<()> {
        shared.statistics.record_request_start(statistics_id(&request));
        let internal_timeout = self.internal_timeout();
        // The phases have timeouts of their own, but what is between them has not: the internal
        // timeout is the catch-all (`withRequestTimeout`), long enough for the navigation and the
        // handler together. It covers the robots.txt check and the session too, which JS runs as
        // the first steps of the context pipeline.
        let phases = self.inner.pipeline.navigation_timeout() + self.handler_timeout(request.label());
        let request_timeout = internal_timeout.max(phases);
        let started = tokio::time::Instant::now();
        let remaining = || request_timeout.saturating_sub(started.elapsed());

        let allowed = match tokio::time::timeout(request_timeout, shared.is_allowed_by_robots(&request.url)).await {
            Ok(Ok(allowed)) => allowed,
            Ok(Err(err)) => return self.handle_request_failure(&shared, run, None, request, err).await,
            Err(_) => return self.request_timed_out(&shared, None, request, request_timeout).await,
        };
        if !allowed {
            tracing::warn!(
                "Skipping request {} ({}) because it is disallowed based on robots.txt",
                request.url,
                request.id.as_deref().unwrap_or_default()
            );
            let skipped = SkippedRequest { request, reason: SkipReason::RobotsTxt, message: None };
            return match self.try_skip_request(&shared, skipped).await {
                Ok(()) => Ok(()),
                Err(failed) => {
                    let (request, err) = *failed;
                    self.handle_request_failure(&shared, run, None, request, err).await
                }
            };
        }

        let session_timed_out = format!("Fetching session timed out after {} seconds.", internal_timeout.as_secs_f64());
        let session = with_deadline(internal_timeout, &session_timed_out, self.session_for(&request));
        let session = match tokio::time::timeout(remaining(), session).await {
            Ok(Ok(session)) => session,
            Ok(Err(err)) => return self.handle_request_failure(&shared, run, None, request, err).await,
            Err(_) => return self.request_timed_out(&shared, None, request, request_timeout).await,
        };
        // The attempt runs in a storage transaction of its own (`runInStorageTransaction`).
        let transaction = self.inner.options.transactional_storage.policy().map(|policy| {
            Arc::new(StorageTransaction::with_options(StorageTransactionOptions {
                policy,
                commit_timeout: Some(internal_timeout),
            }))
        });
        let scope = RequestScope::new(shared.clone(), Some(session.clone()), transaction.clone());
        // Fallback in case the handler leaks its context into a task that outlives it.
        let snapshot = request.clone();

        let request_id = request.id.clone().unwrap_or_default();
        // `crawlee.crawler.handleRequest`, from the end of the navigation to marking the request
        // handled, as `handleRequest` is the consumer of the context pipeline in JS.
        let mut handle_span = OnceLock::new();
        let attempt = scope
            .in_transaction(self.run_pipeline_and_handler(BasicContext::new(request, scope.clone()), &handle_span));
        let mut timed_out = false;
        let mut result = match scope.timeouts.window(remaining()).run(attempt).await {
            Some(result) => result,
            None => {
                timed_out = true;
                Err(anyhow::anyhow!(
                    "Request timed out after {} seconds ({request_id}).",
                    request_timeout.as_secs_f64()
                ))
            }
        };
        // Committed before the request is marked as handled, so that a failed commit fails it.
        // The request timeout does not cut the commit of a handler that succeeded short: it has
        // the commit timeout of its own, as in JS.
        let in_handle_span = handle_span.get().cloned().unwrap_or_else(tracing::Span::none);
        if let Some(transaction) = &transaction {
            if result.is_ok() {
                result = transaction.commit().instrument(in_handle_span.clone()).await;
            }
            // Before the error handlers run, so that they write to the storages right away. A
            // no-op after a commit.
            transaction.rollback();
        }
        let mut request = scope.take_returned().unwrap_or(snapshot);

        if result.is_ok() {
            let manager = shared.request_manager.clone();
            let mut marking = request.clone();
            let marked = with_deadline(
                internal_timeout,
                &marking_timed_out(&request, internal_timeout),
                async {
                    manager.mark_request_as_handled(&mut marking).await?;
                    Ok(())
                }
                .instrument(in_handle_span.clone()),
            )
            .await
            .map(|()| marking);
            match marked {
                Ok(marked) => {
                    request = marked;
                    request.set_state(RequestState::Done);
                }
                Err(err) => result = Err(err),
            }
        }

        // The span of `handleRequest` ends with it, before the failure is handled.
        if let Some(span) = handle_span.take() {
            telemetry::record_result(&span, &result);
        }
        drop(in_handle_span);
        let outcome = match result {
            Ok(()) => {
                session.mark_good();
                shared.statistics.record_request_success(statistics_id(&request), request.retry_count);
                Ok(())
            }
            // The request timeout takes the error flow of `runTaskFunction` straight away: without
            // the internal timeout and the state of the error handling, and an error of its own stops
            // the crawl.
            Err(err) if timed_out => {
                let kind = ErrorKind::of(&err);
                let timeouts = Arc::default();
                let handled = self
                    .request_function_error_handler(&shared, Some(&scope), &mut request, err, kind, &timeouts)
                    .await;
                if handled.is_ok() && !kind.absolves_session() {
                    session.mark_bad();
                }
                handled
            }
            Err(err) => self.handle_request_failure(&shared, run, Some(&scope), request, err).await,
        };
        // After the error handlers have seen the context, as the cleanups of the context
        // pipeline in Crawlee for JS. A failing one is critical, and takes over the outcome.
        scope.run_deferred_cleanups().await?;
        outcome
    }

    /// The request timeout fired before the attempt began: the error flow of `runTaskFunction`,
    /// as after a timeout during the attempt.
    async fn request_timed_out(
        &self,
        shared: &Arc<CrawlerShared>,
        attempt: Option<&RequestScope>,
        mut request: Request,
        request_timeout: Duration,
    ) -> anyhow::Result<()> {
        let err = anyhow::anyhow!(
            "Request timed out after {} seconds ({}).",
            request_timeout.as_secs_f64(),
            request.id.as_deref().unwrap_or_default()
        );
        let kind = ErrorKind::of(&err);
        self.request_function_error_handler(shared, attempt, &mut request, err, kind, &Arc::default()).await
    }

    /// The request handler timeout of a request: its route's, or the crawler's.
    fn handler_timeout(&self, label: Option<&str>) -> Duration {
        self.inner.handler.timeout_for(label).unwrap_or(self.inner.options.request_handler_timeout)
    }

    /// Runs the context pipeline, then the request handler with its timeout. Opens the span of
    /// `handleRequest` in `handle_span` once the pipeline succeeded.
    async fn run_pipeline_and_handler(
        &self,
        ctx: BasicContext,
        handle_span: &OnceLock<tracing::Span>,
    ) -> anyhow::Result<()> {
        let mut ctx = match AssertUnwindSafe(self.inner.pipeline.run(ctx)).catch_unwind().await {
            Ok(result) => result?,
            Err(panic) => return Err(panic_error(panic)),
        };
        ctx.basic_mut().request_mut().set_state(RequestState::RequestHandler);

        let handle =
            handle_span.get_or_init(|| telemetry::request_span(RequestSpan::HandleRequest, ctx.basic().request()));
        let span = handle.in_scope(|| telemetry::request_span(RequestSpan::RunRequestHandler, ctx.basic().request()));
        let timeout = self.handler_timeout(ctx.basic().request().label());
        let window = ctx.basic().timeout_window(timeout);
        let request_id = ctx.basic().request().id.clone().unwrap_or_else(|| "undefined".to_owned());
        let handled = AssertUnwindSafe(self.inner.handler.handle(ctx)).catch_unwind().instrument(span.clone());
        let result = match window.run(handled).await {
            Some(Ok(result)) => result,
            Some(Err(panic)) => Err(panic_error(panic)),
            None => Err(RequestHandlerTimeout { secs: timeout.as_secs_f64(), request_id }.into()),
        };
        telemetry::record_result(&span, &result);
        result
    }

    /// A request failed anywhere: in the pipeline, the handler, or while being marked as handled
    /// (`handleRequestFailure`). A skip is settled as such; anything else goes to the error
    /// handling.
    async fn handle_request_failure(
        &self,
        shared: &Arc<CrawlerShared>,
        run: &RunState,
        attempt: Option<&RequestScope>,
        request: Request,
        err: anyhow::Error,
    ) -> anyhow::Result<()> {
        let (request, err) = match skip_of(&err) {
            Some((reason, message)) => {
                match self.try_skip_request(shared, SkippedRequest { request, reason, message }).await {
                    Ok(()) => {
                        if let Some(attempt) = attempt {
                            attempt.record_failure(Arc::new(err));
                        }
                        return Ok(());
                    }
                    // A failing skip makes this an ordinary failure, retried.
                    Err(failed) => *failed,
                }
            }
            None => (request, err),
        };
        self.run_error_handler(shared, run, attempt, request, err).await
    }

    /// Settles a skipped request: reports it, then marks it as handled (`trySkipRequest`).
    /// Returns the request and the error that prevented that.
    async fn try_skip_request(
        &self,
        shared: &Arc<CrawlerShared>,
        skipped: SkippedRequest,
    ) -> Result<(), Box<(Request, anyhow::Error)>> {
        let internal_timeout = self.internal_timeout();
        let mut request = skipped.request.clone();
        let description = format!("{} ({})", request.url, request.id.as_deref().unwrap_or_default());
        match tokio::time::timeout(internal_timeout, shared.handle_skipped_request(skipped)).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return Err(Box::new((request, err))),
            Err(_) => {
                let message = format!(
                    "onSkippedRequest for {description} timed out after {} seconds.",
                    internal_timeout.as_secs_f64()
                );
                return Err(Box::new((request, anyhow::anyhow!(message))));
            }
        }
        request.set_state(RequestState::Skipped);
        request.no_retry = true;
        let manager = shared.request_manager.clone();
        let mut marking = request.clone();
        let marked = with_deadline(internal_timeout, &marking_timed_out(&request, internal_timeout), async {
            manager.mark_request_as_handled(&mut marking).await?;
            Ok(())
        })
        .await;
        marked.map_err(|err| Box::new((request, err)))?;
        // Neither succeeded nor failed (`discardRequestRecord`), once it is settled.
        shared.statistics.discard_request_record(statistics_id(&marking));
        Ok(())
    }

    /// Runs the error handling with the internal timeout (`runErrorHandler`). An error handling
    /// that times out retries the request; one that fails otherwise stops the crawl, after the
    /// request is given back to the queue.
    async fn run_error_handler(
        &self,
        shared: &Arc<CrawlerShared>,
        run: &RunState,
        attempt: Option<&RequestScope>,
        mut request: Request,
        err: anyhow::Error,
    ) -> anyhow::Result<()> {
        let internal_timeout = self.internal_timeout();
        let kind = ErrorKind::of(&err);
        let retry_count_before = request.retry_count;
        let session = attempt.and_then(|attempt| attempt.session.as_ref());
        // Set before the request is reclaimed for a retry, so that it is stored with it, as in JS.
        request.set_state(RequestState::ErrorHandler);
        let timeouts = Arc::new(TimeoutExtensions::default());
        let handled = timeouts
            .window(internal_timeout)
            .run(self.request_function_error_handler(shared, attempt, &mut request, err, kind, &timeouts))
            .await;
        let timed_out = handled.is_none();
        let secondary = match handled {
            Some(Ok(())) => None,
            Some(Err(secondary)) => {
                if ErrorKind::of(&secondary) != ErrorKind::Critical {
                    tracing::error!(
                        "An exception occurred during handling of failed request. This places the crawler and its \
                         underlying storages into an unknown state and crawling will be terminated. {secondary:#}"
                    );
                }
                Some(secondary)
            }
            None => {
                // Not worth stopping the crawl for. The request is retried, and the retry counted, so that
                // an error handling that always times out does not retry it forever.
                tracing::warn!(
                    "Handling request failure of {} ({}) timed out after {} seconds.",
                    request.url,
                    request.id.as_deref().unwrap_or_default(),
                    internal_timeout.as_secs_f64()
                );
                // Not registered with the statistics, as in JS: no reclaim of the error handling did.
                if request.retry_count == retry_count_before {
                    request.retry_count += 1;
                }
                None
            }
        };
        if secondary.is_some() || timed_out {
            request.set_state(RequestState::Error);
        } else if request.state() != RequestState::Skipped {
            request.set_state(RequestState::Done);
        }
        let stops_the_crawl = secondary.as_ref().is_some_and(|err| ErrorKind::of(err) != ErrorKind::Session);
        if stops_the_crawl {
            // Before the request is given back, so that the task loop does not start it again.
            run.failed.store(true, Ordering::Release);
        }
        if secondary.is_some() || timed_out {
            // Neither marked as handled nor reclaimed (e.g. after a `CriticalError`): given back to
            // the queue. Reclaiming a request that is no longer in progress does nothing.
            let reclaim = shared.request_manager.reclaim_request(&request, false);
            let _ = tokio::time::timeout(internal_timeout, reclaim).await;
        }
        if let Some(secondary) = secondary {
            if stops_the_crawl {
                return Err(secondary);
            }
            // A `SessionError` of the error handling takes the normal error flow again, as the
            // catch of `runTaskFunction` gives it: retried or failed for good, its session
            // retired. Without the internal timeout or a state of its own; an error now stops the
            // crawl.
            let timeouts = Arc::default();
            return self
                .request_function_error_handler(shared, attempt, &mut request, secondary, ErrorKind::Session, &timeouts)
                .await;
        }
        // An error that retires the session (or is the domain's) does not count against it.
        if !kind.absolves_session()
            && let Some(session) = session
        {
            session.mark_bad();
        }
        Ok(())
    }

    /// The retry logic of `requestFunctionErrorHandler` in Crawlee for JS. Returns `Err` for an
    /// error that stops the crawl: a `CriticalError`, or an error handler that failed. The error
    /// handlers extend the windows of `timeouts` (`extend_timeout`).
    async fn request_function_error_handler(
        &self,
        shared: &Arc<CrawlerShared>,
        attempt: Option<&RequestScope>,
        request: &mut Request,
        error: anyhow::Error,
        kind: ErrorKind,
        timeouts: &Arc<TimeoutExtensions>,
    ) -> anyhow::Result<()> {
        let manager = &shared.request_manager;
        let session = attempt.and_then(|attempt| attempt.session.as_ref());

        if kind == ErrorKind::Throttled {
            // Never really attempted: no retry is spent and the session is not blamed.
            tracing::debug!(
                id = request.id.as_deref().unwrap_or_default(),
                url = %request.url,
                "Deferring request because its domain is rate-limiting us. {error:#}"
            );
            let timeout = self.internal_timeout();
            with_deadline(timeout, &reclaiming_timed_out(request, timeout), async {
                Ok(manager.reclaim_request(request, true).await?)
            })
            .await?;
            if let Some(attempt) = attempt {
                attempt.record_failure(Arc::new(error));
            }
            return Ok(());
        }

        let message = error_message(&error);
        request.push_error_message(message.clone());

        if kind == ErrorKind::Critical {
            // The error itself stops the crawl; the cleanups get its text.
            if let Some(attempt) = attempt {
                attempt.record_failure(Arc::new(anyhow::anyhow!("{error:#}")));
            }
            return Err(error);
        }

        let error = Arc::new(error);
        if let Some(attempt) = attempt {
            attempt.record_failure(error.clone());
        }

        if self.can_be_retried(request, kind) {
            let tracker = shared.statistics.error_tracker_retry();
            if let Some(group) = tracker.add_first(&error) {
                capture_error_snapshot(shared, attempt, &error, tracker, group).await;
            }
            if let Some(handler) = &self.inner.error_handler
                && let Err(handler_error) = self
                    .call_error_handler(
                        handler,
                        RequestSpan::RequestFunctionErrorHandler,
                        RequestScope::for_error_handler(shared.clone(), attempt, timeouts.clone()),
                        attempt.is_some(),
                        request,
                        error.clone(),
                    )
                    .await
            {
                let Some((reason, skip_message)) = skip_of(&handler_error) else {
                    return Err(handler_error);
                };
                let skipped = SkippedRequest { request: request.clone(), reason, message: skip_message };
                match self.try_skip_request(shared, skipped).await {
                    Ok(()) => return Ok(()),
                    // Retried for the original error: routing this one through the error handler
                    // again would loop forever with a handler that always skips.
                    Err(failed) => {
                        tracing::warn!(
                            error = %format!("{:#}", failed.1),
                            "Skipping request {} failed, retrying it instead.",
                            request.url
                        )
                    }
                }
            }
            if kind == ErrorKind::Session
                && let Some(session) = session
            {
                session.retire();
            }
            if !request.no_retry {
                request.retry_count += 1;
                shared.statistics.register_retry(request.retry_count);
                tracing::warn!(
                    id = request.id.as_deref().unwrap_or_default(),
                    url = %request.url,
                    retry_count = request.retry_count,
                    "Reclaiming failed request back to the list or queue. {message}"
                );
                let timeout = self.internal_timeout();
                with_deadline(timeout, &reclaiming_timed_out(request, timeout), async {
                    Ok(manager.reclaim_request(request, false).await?)
                })
                .await?;
                return Ok(());
            }
        }

        if kind == ErrorKind::Session
            && let Some(session) = session
        {
            session.retire();
        }
        // Every final failure may take a snapshot; JS skips those of requests with retries of
        // their own (see the allowed differences).
        let tracker = shared.statistics.error_tracker();
        if let Some(group) = tracker.add_first(&error) {
            capture_error_snapshot(shared, attempt, &error, tracker, group).await;
        }
        let timeout = self.internal_timeout();
        with_deadline(timeout, &marking_timed_out(request, timeout), async {
            Ok(manager.mark_request_as_handled(request).await?)
        })
        .await?;
        shared.statistics.record_request_failure(statistics_id(request), request.retry_count);
        tracing::error!(
            id = request.id.as_deref().unwrap_or_default(),
            url = %request.url,
            method = %request.method,
            unique_key = %request.unique_key,
            "Request failed and reached maximum retries. {message}"
        );

        if let Some(handler) = &self.inner.failed_request_handler
            && let Err(handler_error) = self
                .call_error_handler(
                    handler,
                    RequestSpan::HandleFailedRequestHandler,
                    RequestScope::for_error_handler(shared.clone(), attempt, timeouts.clone()),
                    attempt.is_some(),
                    request,
                    error,
                )
                .await
        {
            if skip_of(&handler_error).is_none() {
                return Err(handler_error);
            }
            tracing::warn!(
                "skipRequest() has no effect in failedRequestHandler, request {} ({}) has already failed.",
                request.url,
                request.id.as_deref().unwrap_or_default()
            );
        }
        Ok(())
    }

    fn can_be_retried(&self, request: &Request, kind: ErrorKind) -> bool {
        if request.no_retry || kind == ErrorKind::NonRetryable {
            return false;
        }
        if kind == ErrorKind::RetryRequest {
            return true;
        }
        request.retry_count < request.max_retries().unwrap_or(self.inner.options.max_request_retries)
    }

    /// Runs an error handler with a fresh context of `scope`, which has the session and the data of
    /// the failed attempt, if it `had_attempt`; its storage writes are committed if it succeeds.
    /// Changes it makes to the request are kept, whatever the outcome.
    async fn call_error_handler(
        &self,
        handler: &Arc<dyn ErrorHandler>,
        kind: RequestSpan,
        scope: Arc<RequestScope>,
        had_attempt: bool,
        request: &mut Request,
        error: Arc<anyhow::Error>,
    ) -> anyhow::Result<()> {
        let span = telemetry::request_span(kind, request);
        let result =
            self.call_error_handler_in_span(handler, scope, had_attempt, request, error).instrument(span.clone()).await;
        telemetry::record_result(&span, &result);
        result
    }

    async fn call_error_handler_in_span(
        &self,
        handler: &Arc<dyn ErrorHandler>,
        scope: Arc<RequestScope>,
        had_attempt: bool,
        request: &mut Request,
        error: Arc<anyhow::Error>,
    ) -> anyhow::Result<()> {
        // In the attempt's transaction, rolled back by now: the handler's writes are made right
        // away, as the error handlers run after the rollback in JS.
        let handled = handler.handle(BasicContext::new(request.clone(), scope.clone()), error);
        let outcome = scope.in_transaction(AssertUnwindSafe(handled).catch_unwind()).await;
        if let Some(returned) = scope.take_returned() {
            *request = returned;
        }
        let result = match outcome {
            Ok(result) => result,
            Err(panic) => Err(panic_error(panic)),
        };
        // Without an attempt, nothing else runs what the handler registered.
        if !had_attempt {
            scope.run_deferred_cleanups().await?;
        }
        result
    }
}

/// The reason and message of an error that skips a request: a skip by the handler, or one by
/// the context pipeline (a redirect out of the enqueue strategy).
fn skip_of(error: &anyhow::Error) -> Option<(SkipReason, Option<String>)> {
    error.chain().find_map(|cause| {
        if let Some(skip) = cause.downcast_ref::<SkipRequestError>() {
            Some((SkipReason::Manual, skip.message.clone()))
        } else if let Some(skip) = cause.downcast_ref::<RequestSkipped>() {
            tracing::debug!("{}", skip.reason);
            Some((SkipReason::Redirect, None))
        } else {
            None
        }
    })
}

/// Runs `operation` with `timeout`, dropping it when the time is up (`withDeadline`). It is not
/// retried: for request manager calls, that is up to the manager and its storage backend.
async fn with_deadline<T>(
    timeout: Duration,
    timeout_message: &str,
    operation: impl std::future::Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    match tokio::time::timeout(timeout, operation).await {
        Ok(result) => result,
        Err(_) => Err(anyhow::anyhow!("{timeout_message}")),
    }
}

fn marking_timed_out(request: &Request, timeout: Duration) -> String {
    format!(
        "Marking request {} ({}) as handled timed out after {} seconds.",
        request.url,
        request.id.as_deref().unwrap_or_default(),
        timeout.as_secs_f64()
    )
}

fn reclaiming_timed_out(request: &Request, timeout: Duration) -> String {
    format!(
        "Reclaiming request {} ({}) timed out after {} seconds.",
        request.url,
        request.id.as_deref().unwrap_or_default(),
        timeout.as_secs_f64()
    )
}

/// What one `run()` keeps (`CrawlerRun`).
struct RunState {
    /// What the run books its tasks against.
    concurrency: Arc<dyn ConcurrencyGovernor>,
    /// The concurrency system the crawler built for the run, which it starts and stops; `None`
    /// for a supplied one.
    owned_concurrency: Option<Arc<ConcurrencySystem>>,
    /// Numbers the run's tasks (`taskId` of the bookings).
    next_task_id: AtomicU64,
    stop_requested: std::sync::atomic::AtomicBool,
    /// Set by a SIGINT or `teardown()`: the run ends without waiting for the running requests.
    aborted: std::sync::atomic::AtomicBool,
    /// Set by a request whose error stops the crawl: the loop starts nothing while that task ends.
    failed: std::sync::atomic::AtomicBool,
    /// Wakes the task loop.
    nudge: Notify,
    /// Set by [`pause`](BasicCrawler::pause): the loop starts nothing until
    /// [`resume`](BasicCrawler::resume). Per run, so the next run starts unpaused.
    paused: std::sync::atomic::AtomicBool,
    resumed: Notify,
    logged: parking_lot::Mutex<std::collections::HashSet<&'static str>>,
}

impl RunState {
    fn new(concurrency: Arc<dyn ConcurrencyGovernor>, owned_concurrency: Option<Arc<ConcurrencySystem>>) -> Self {
        RunState {
            concurrency,
            owned_concurrency,
            next_task_id: AtomicU64::new(0),
            stop_requested: Default::default(),
            aborted: Default::default(),
            failed: Default::default(),
            nudge: Notify::new(),
            paused: Default::default(),
            resumed: Notify::new(),
            logged: Default::default(),
        }
    }

    /// Only the first call logs `reason`.
    fn stop(&self, reason: &str) {
        if !self.stop_requested.swap(true, Ordering::AcqRel) {
            tracing::info!("{reason}");
        }
        self.nudge.notify_one();
    }

    fn abort(&self) {
        self.aborted.store(true, Ordering::Release);
        self.nudge.notify_one();
    }

    /// Logs `message` the first time this run asks for it under `key` (`logOnce`).
    fn log_once(&self, key: &'static str, message: impl FnOnce() -> String) {
        if self.logged.lock().insert(key) {
            tracing::info!("{}", message());
        }
    }
}

/// Clears the run in progress when dropped.
struct LiveRun<'a>(&'a parking_lot::Mutex<Option<Arc<RunState>>>);

impl Drop for LiveRun<'_> {
    fn drop(&mut self) {
        self.0.lock().take();
    }
}

/// `CheerioCrawler` for a pipeline that ends in `CheerioContext`, as `this.constructor.name`.
fn crawler_name<C>() -> String {
    let context = std::any::type_name::<C>().rsplit("::").next().unwrap_or("Basic");
    format!("{}Crawler", context.strip_suffix("Context").unwrap_or(context))
}

/// SIGINT (Ctrl+C) handling. The first one during a run pauses it, saves its state and ends it;
/// a second one exits the process, as does one when no crawler runs, which is what SIGINT did
/// before the handler was installed.
mod sigint {
    use std::sync::{Arc, Weak};

    use parking_lot::Mutex;
    use tokio::sync::Notify;

    /// Woken when the run that registered it gets a SIGINT.
    pub(super) struct Sigint {
        notify: Arc<Notify>,
        _registration: Registration,
    }

    impl Sigint {
        /// Waits for a SIGINT.
        pub(super) async fn notified(&self) {
            self.notify.notified().await;
        }
    }

    struct Registration(Weak<Notify>);

    impl Drop for Registration {
        fn drop(&mut self) {
            LISTENERS.lock().retain(|listener| !listener.ptr_eq(&self.0));
        }
    }

    static LISTENERS: Mutex<Vec<Weak<Notify>>> = Mutex::new(Vec::new());
    static WATCHER: Mutex<Option<tokio::task::JoinHandle<()>>> = Mutex::new(None);

    pub(super) fn listen() -> Sigint {
        let notify = Arc::new(Notify::new());
        LISTENERS.lock().push(Arc::downgrade(&notify));
        let mut watcher = WATCHER.lock();
        if watcher.as_ref().is_none_or(|task| task.is_finished()) {
            *watcher = Some(tokio::spawn(watch()));
        }
        Sigint { _registration: Registration(Arc::downgrade(&notify)), notify }
    }

    async fn watch() {
        let mut watcher = Watcher::default();
        while tokio::signal::ctrl_c().await.is_ok() {
            let listeners: Vec<Arc<Notify>> = LISTENERS.lock().iter().filter_map(Weak::upgrade).collect();
            if !watcher.on_sigint(listeners) {
                std::process::exit(130);
            }
        }
    }

    /// What a SIGINT does to the runs.
    #[derive(Default)]
    struct Watcher {
        /// The runs the last SIGINT paused. Once they ended, the next SIGINT pauses the runs again.
        pausing: Vec<Weak<Notify>>,
    }

    impl Watcher {
        /// Wakes the runs listening. False when the process is to exit instead: no run listens,
        /// or one is already pausing.
        fn on_sigint(&mut self, listeners: Vec<Arc<Notify>>) -> bool {
            if listeners.is_empty() || self.pausing.iter().any(|run| run.strong_count() > 0) {
                return false;
            }
            self.pausing = listeners.iter().map(Arc::downgrade).collect();
            for listener in listeners {
                listener.notify_one();
            }
            true
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn the_first_sigint_of_each_run_pauses_it() {
            let mut watcher = Watcher::default();
            let first = Arc::new(Notify::new());
            assert!(watcher.on_sigint(vec![first.clone()]), "the first one pauses the run");
            assert!(!watcher.on_sigint(vec![first.clone()]), "a second one exits");

            // The run ended; a later one in the same process starts over.
            drop(first);
            let later = Arc::new(Notify::new());
            assert!(watcher.on_sigint(vec![later.clone()]), "the first one pauses the later run");
            assert!(!watcher.on_sigint(vec![later]), "a second one exits");
            assert!(!Watcher::default().on_sigint(Vec::new()), "one when no run listens exits");
        }
    }
}

fn panic_error(panic: Box<dyn std::any::Any + Send>) -> anyhow::Error {
    let message = panic
        .downcast_ref::<&str>()
        .map(|s| (*s).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic payload".to_owned());
    // A response member used after `skip_navigation`, the way a getter throws in JS.
    if let Some(skipped) = crate::errors::NavigationSkippedError::from_message(&message) {
        return skipped.into();
    }
    HandlerPanic { message }.into()
}

/// A running task as counted by the concurrency system; the end is registered on drop, so a
/// panicking or aborted task frees its slot too.
struct ConcurrencySlot {
    governor: Arc<dyn ConcurrencyGovernor>,
    consumer: String,
    task_id: String,
}

impl Drop for ConcurrencySlot {
    fn drop(&mut self) {
        self.governor.register_task_end(&self.consumer, &self.task_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The crawler's own statistics are logged as JS logs them.
    #[test]
    fn its_own_statistics_have_the_log_message_of_js() {
        let crawler = BasicCrawler::builder()
            .services(crawlee_core::Services::in_memory())
            .request_handler(|_ctx: BasicContext| async move { Ok(()) })
            .build()
            .unwrap();
        let statistics = crawler.inner.owned_statistics.as_ref().unwrap();
        assert_eq!(statistics.log_message(), "BasicCrawler request statistics:");
    }

    #[test]
    fn error_snapshot_keys_have_the_format_of_js() {
        let key = error_snapshot_key(&anyhow::anyhow!("Price not found: $12.50 (page 3)!"));
        let (hash, message) = key.strip_prefix("ERROR_SNAPSHOT_").unwrap().split_once('_').unwrap();
        assert_eq!(hash.len(), 30);
        assert!(hash.chars().all(|c| c.is_ascii_hexdigit()));
        // The first 30 characters of the message, with non-word characters as dashes.
        assert_eq!(message, "Price-not-found-12-50-page");
        // From one place: the same message gives the same key, another one another key. (With a
        // backtrace captured, errors from other places get other keys, as stack traces do in JS.)
        let keys: Vec<String> = ["12.50", "12.50", "12.51"]
            .into_iter()
            .map(|price| error_snapshot_key(&anyhow::anyhow!("Price not found: ${price} (page 3)!")))
            .collect();
        assert_eq!(keys[0], keys[1]);
        assert_ne!(keys[0], keys[2]);
    }
}
