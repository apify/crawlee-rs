//! The crawling context handed to request handlers.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;

use parking_lot::Mutex;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::Notify;

use crawlee_core::request::crypto_random_object_id;
use crawlee_core::storage::backend::StorageIdentifier;
use crawlee_core::storage::batched_adds::AddRequestsBatchedResult;
use crawlee_core::storage::ordered_names::{OrderedOwner, claim_ordered_name};
use crawlee_core::{
    Dataset, KeyValueStore, PacingScope, PacingSignal, Request, RequestManager, Services, StorageRef,
    StorageTransaction,
};
use crawlee_http_client::{HttpClient, HttpClientError, HttpRequest, HttpResponse, RedirectMode, SendOptions};

use crate::enqueue::{CrawlerAddRequestsOptions, EnqueueError, SkippedRequestCallback};
use crate::errors::{ContextPipelineCleanupError, SkipRequestError};
use crate::proxy::ProxyInfo;
use crate::robots::RobotsCache;
use crate::send_request::SendRequestOptions;
use crate::session::CrawlerSession;
use crate::statistics::StatisticsRecorder;
use crate::timeout::{TimeoutExtensions, TimeoutWindow};

/// Everything request tasks of one crawler share.
pub struct CrawlerShared {
    pub services: Services,
    pub request_manager: Arc<dyn RequestManager>,
    pub dataset: Dataset,
    pub key_value_store: KeyValueStore,
    pub http_client: Arc<dyn HttpClient>,
    pub statistics: Arc<dyn StatisticsRecorder>,
    pub max_crawl_depth: Option<u32>,
    /// Caps what is added too (`maxRequestsPerCrawl`).
    pub max_requests_per_crawl: Option<u64>,
    /// `onSkippedRequest`.
    pub(crate) on_skipped_request: Option<SkippedRequestCallback>,
    /// Checks the `user_data` of the requests being added (typed routes).
    pub(crate) user_data_validator: Option<crate::handler::UserDataValidator>,
    /// Woken when requests are added, so an idle crawler picks them up immediately.
    pub requests_added: Notify,
    /// Key of [`BasicContext::use_state`]: `CRAWLEE_STATE_{id}`.
    pub(crate) state_key: String,
    /// Whom that key is claimed for, when it comes from the creation order.
    pub(crate) state_owner: Option<OrderedOwner>,
    /// Set once the key is claimed.
    pub(crate) state_claimed: tokio::sync::OnceCell<()>,
    /// Requests being processed right now.
    pub(crate) in_flight: AtomicUsize,
    /// Woken when `in_flight` drops to zero.
    pub(crate) drained: Notify,
    /// robots.txt files, when the crawler respects them.
    pub(crate) robots: Option<RobotsCache>,
    /// Domains already warned about (unpaced 429s and crawl delays), and messages logged once.
    pub(crate) warned: Mutex<std::collections::HashSet<String>>,
    /// The status-code settings of the crawler.
    pub status_codes: crate::crawler::StatusCodeOptions,
}

fn hostname_of(url: &str) -> String {
    url::Url::parse(url).ok().and_then(|u| u.host_str().map(str::to_owned)).unwrap_or_else(|| url.to_owned())
}

impl CrawlerShared {
    /// See [`BasicContext::use_state`]. Without an explicit id, the key is claimed first.
    pub(crate) async fn use_state<T>(
        &self,
        default: impl Fn() -> T + Send + Sync + 'static,
    ) -> anyhow::Result<Arc<crawlee_core::AutoSavedValue<T>>>
    where
        T: Serialize + DeserializeOwned + Send + Sync + 'static,
    {
        if let Some(owner) = &self.state_owner {
            let claim = || async {
                claim_ordered_name(&self.services, &owner.describe(), |_| self.state_key.clone()).await.map(drop)
            };
            self.state_claimed.get_or_try_init(claim).await?;
        }
        Ok(self.services.auto_saved_value(&self.state_key, default).await?)
    }

    fn warn_once(&self, key: String, message: impl FnOnce() -> String) {
        if self.warned.lock().insert(key) {
            tracing::warn!("{}", message());
        }
    }

    pub(crate) fn info_once(&self, key: &str, message: impl FnOnce() -> String) {
        if self.warned.lock().insert(format!("info:{key}")) {
            tracing::info!("{}", message());
        }
    }

    /// Whether robots.txt lets the crawler visit `url` (always, when robots.txt is not
    /// respected). A `Crawl-delay` is handed to the request manager.
    pub(crate) async fn is_allowed_by_robots(&self, url: &str) -> anyhow::Result<bool> {
        let Some(cache) = &self.robots else { return Ok(true) };
        let Some(robots) = cache.get(url, self.http_client.as_ref()).await else { return Ok(true) };
        if let Some(delay) = robots.crawl_delay(cache.user_agent()).filter(|d| d.is_finite() && *d >= 0.0) {
            let signal = PacingSignal::MinInterval {
                url: url.to_owned(),
                interval: Duration::from_secs_f64(delay),
                scope: Some(PacingScope::Hostname),
            };
            if !self.request_manager.record_pacing_signal(&signal)? {
                let domain = hostname_of(url);
                self.warn_once(format!("crawl-delay:{domain}"), || {
                    format!(
                        "robots.txt for \"{domain}\" defines a crawl-delay of {delay}s, but the crawler's request \
                         manager does not pace that domain, so its requests will not be paced. Set \
                         same_domain_delay, or use a ThrottlingRequestManager covering \"{domain}\"."
                    )
                });
            }
        }
        Ok(robots.is_allowed(url, cache.user_agent()))
    }

    /// Offers a 429 to the request manager. `true` when it paces the domain; the request is then
    /// deferred with a `RequestThrottledError` instead of blaming the session. An error when the
    /// manager cannot honour the signal.
    pub fn record_domain_rate_limit(&self, url: &str, wait: Option<Duration>) -> anyhow::Result<bool> {
        if self.request_manager.record_pacing_signal(&PacingSignal::RateLimited {
            url: url.to_owned(),
            wait,
            scope: None,
        })? {
            return Ok(true);
        }
        let domain = hostname_of(url);
        self.warn_once(format!("429:{domain}"), || {
            format!(
                "\"{domain}\" responded with HTTP 429 (Too Many Requests), but the crawler's request manager does \
                 not pace that domain, so the response is handled like any other, with no per-domain delay. Set \
                 same_domain_delay, or use a ThrottlingRequestManager covering \"{domain}\", to honour \
                 Retry-After and apply exponential backoff instead."
            )
        });
        Ok(false)
    }

    /// Waits until no request is being processed.
    pub(crate) async fn wait_until_drained(&self) {
        loop {
            let drained = self.drained.notified();
            tokio::pin!(drained);
            drained.as_mut().enable();
            if self.in_flight.load(Ordering::Acquire) == 0 {
                return;
            }
            drained.await;
        }
    }
}

/// Counts a request as in flight while alive.
pub(crate) struct InFlight(pub(crate) Arc<CrawlerShared>);

impl InFlight {
    pub(crate) fn new(shared: Arc<CrawlerShared>) -> Self {
        shared.in_flight.fetch_add(1, Ordering::AcqRel);
        InFlight(shared)
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if self.0.in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.drained.notify_waiters();
        }
    }
}

/// Per-request state shared between the crawler and the context.
pub struct RequestScope {
    pub(crate) shared: Arc<CrawlerShared>,
    pub(crate) session: Option<Arc<dyn CrawlerSession>>,
    /// The attempt's storage transaction; `None` with transactional storage disabled. The error
    /// handlers of the attempt get it rolled back, so their writes are made right away.
    pub(crate) transaction: Option<Arc<StorageTransaction>>,
    /// The context hands its request back here when it is dropped.
    returned: Mutex<Option<Request>>,
    /// Extensions of the request's timeouts (`extend_timeout`).
    pub(crate) timeouts: Arc<TimeoutExtensions>,
    /// What the handlers kept on the attempt (`set_unpersisted_state`).
    unpersisted_state: Arc<UnpersistedState>,
    /// The context's random id (`context.id`), the same in the error handlers of the attempt.
    id: Arc<str>,
    /// What runs once the attempt is over (`registerDeferredCleanup`), shared with the error
    /// handlers of the attempt.
    cleanups: Arc<DeferredCleanups>,
    /// The page an error snapshot of this attempt saves (`context.body`).
    pub(crate) error_snapshot_html: Mutex<Option<ErrorSnapshotSource>>,
}

/// Gives the HTML of the page an error snapshot saves.
pub type ErrorSnapshotSource = Arc<dyn Fn() -> String + Send + Sync>;

/// The failure of an attempt, as its cleanups receive it.
pub type CleanupFailure = Option<Arc<anyhow::Error>>;

type PipelineCleanup = Box<dyn FnOnce(CleanupFailure) -> BoxFuture<'static, anyhow::Result<()>> + Send>;

/// Cleanups registered during one attempt, in registration order, and the attempt's failure.
#[derive(Default)]
pub(crate) struct DeferredCleanups {
    cleanups: Mutex<Vec<PipelineCleanup>>,
    failure: Mutex<CleanupFailure>,
}

impl DeferredCleanups {
    fn push(&self, cleanup: PipelineCleanup) {
        self.cleanups.lock().push(cleanup);
    }

    /// Runs the cleanups in reverse registration order with the attempt's failure, as the
    /// context pipeline of Crawlee for JS does. The first one to fail stops the rest, and its
    /// error comes back as a [`ContextPipelineCleanupError`].
    pub(crate) async fn run(&self) -> Result<(), ContextPipelineCleanupError> {
        let cleanups = std::mem::take(&mut *self.cleanups.lock());
        let failure = self.failure.lock().take();
        for cleanup in cleanups.into_iter().rev() {
            cleanup(failure.clone()).await.map_err(ContextPipelineCleanupError)?;
        }
        Ok(())
    }
}

/// Values by their type.
#[derive(Default)]
struct UnpersistedState(Mutex<HashMap<TypeId, Box<dyn Any + Send + Sync>>>);

impl RequestScope {
    pub(crate) fn new(
        shared: Arc<CrawlerShared>,
        session: Option<Arc<dyn CrawlerSession>>,
        transaction: Option<Arc<StorageTransaction>>,
    ) -> Arc<Self> {
        Arc::new(RequestScope {
            shared,
            session,
            transaction,
            returned: Mutex::new(None),
            timeouts: Arc::default(),
            unpersisted_state: Arc::default(),
            id: crypto_random_object_id(10).into(),
            cleanups: Arc::default(),
            error_snapshot_html: Mutex::new(None),
        })
    }

    /// The scope of an error handler of the attempt of `attempt` (or of an attempt that failed
    /// before it had a scope): the attempt's session, data and transaction, which is closed by
    /// then. `timeouts` are the ones the error handling runs in.
    pub(crate) fn for_error_handler(
        shared: Arc<CrawlerShared>,
        attempt: Option<&RequestScope>,
        timeouts: Arc<TimeoutExtensions>,
    ) -> Arc<Self> {
        Arc::new(RequestScope {
            shared,
            session: attempt.and_then(|attempt| attempt.session.clone()),
            transaction: attempt.and_then(|attempt| attempt.transaction.clone()),
            returned: Mutex::new(None),
            timeouts,
            unpersisted_state: attempt.map(|attempt| attempt.unpersisted_state.clone()).unwrap_or_default(),
            id: attempt.map_or_else(|| crypto_random_object_id(10).into(), |attempt| attempt.id.clone()),
            cleanups: attempt.map(|attempt| attempt.cleanups.clone()).unwrap_or_default(),
            error_snapshot_html: Mutex::new(None),
        })
    }

    /// Runs the cleanups registered during the attempt (`registerDeferredCleanup`, `onCleanup`).
    pub(crate) async fn run_deferred_cleanups(&self) -> Result<(), ContextPipelineCleanupError> {
        self.cleanups.run().await
    }

    /// Records why the attempt failed, for its cleanups.
    pub(crate) fn record_failure(&self, failure: Arc<anyhow::Error>) {
        *self.cleanups.failure.lock() = Some(failure);
    }

    pub(crate) fn take_returned(&self) -> Option<Request> {
        self.returned.lock().take()
    }

    /// Runs `future` in the attempt's storage transaction, if any, as everything a handler calls
    /// runs in it in JS: also when the context is used from a task the handler spawned.
    pub(crate) async fn in_transaction<F: Future>(&self, future: F) -> F::Output {
        match &self.transaction {
            Some(transaction) => transaction.run(future).await,
            None => future.await,
        }
    }
}

/// The context of `BasicCrawler` and the base of every other crawler's context.
///
/// Handlers receive their context by value. The context owns the [`Request`]; when the context is
/// dropped (the handler finished, failed or timed out) it hands the request back to the crawler,
/// so changes a handler makes to it (for example to `user_data`) are kept for retries.
///
/// The request is handled in a storage transaction (unless
/// [`transactional_storage`](crate::CrawlerOptions::transactional_storage) is off): the dataset and
/// key-value store writes made while it runs are applied only if the handler succeeds. See
/// [`crawlee_core::transaction`].
pub struct BasicContext {
    request: Option<Request>,
    scope: Arc<RequestScope>,
    /// The proxy the navigation goes through: the session's, unless a hook set another.
    proxy_info: Option<ProxyInfo>,
}

impl std::fmt::Debug for BasicContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BasicContext").field("request", &self.request).finish_non_exhaustive()
    }
}

impl Drop for BasicContext {
    fn drop(&mut self) {
        if let Some(request) = self.request.take() {
            *self.scope.returned.lock() = Some(request);
        }
    }
}

const PRESENT: &str = "the request is present until the context is dropped";

impl BasicContext {
    pub(crate) fn new(request: Request, scope: Arc<RequestScope>) -> Self {
        let proxy_info = scope.session.as_ref().and_then(|session| session.proxy_info()).cloned();
        BasicContext { request: Some(request), scope, proxy_info }
    }

    pub fn request(&self) -> &Request {
        self.request.as_ref().expect(PRESENT)
    }

    /// The error that skips the current request: return it from the handler (`return
    /// Err(ctx.skip_request(None))`, or use `?`). The request is marked as handled and counted as
    /// skipped, without a retry or a hit to the session's score (`context.skipRequest()` in JS,
    /// which throws instead).
    pub fn skip_request(&self, message: Option<&str>) -> anyhow::Error {
        let request = self.request();
        tracing::debug!(
            "Skipping request {} ({}){}",
            request.url,
            request.id.as_deref().unwrap_or_default(),
            message.map(|message| format!(": {message}")).unwrap_or_default()
        );
        SkipRequestError { message: message.map(str::to_owned) }.into()
    }

    pub fn request_mut(&mut self) -> &mut Request {
        self.request.as_mut().expect(PRESENT)
    }

    /// Gives the request `by` more time to finish (`context.extendTimeout`), for when how long it
    /// needs is only apparent once it runs. Prefer `request_handler_timeout`, or a per-route
    /// timeout, when the time needed is known up front.
    ///
    /// The timeout of the running phase (the request handler, or the navigation when called from a
    /// navigation hook) and the request timeout are pushed back together. A request manager that
    /// locks requests is asked to extend the lock by the same amount, in the background.
    pub fn extend_timeout(&self, by: Duration) {
        self.scope.timeouts.extend(by);
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        let (manager, request) = (self.scope.shared.request_manager.clone(), self.request().clone());
        runtime.spawn(async move {
            // Extension failure must not fail the request that asked for more time.
            if let Err(error) = manager.extend_request_processing_time(&request, by).await {
                tracing::debug!(url = %request.url, %error, "Extending the request processing time failed");
            }
        });
    }

    /// A timeout of `timeout` from now that [`extend_timeout`](Self::extend_timeout) pushes back,
    /// for the phases of crawlers built on this context (such as the navigation).
    pub fn timeout_window(&self, timeout: Duration) -> TimeoutWindow {
        self.scope.timeouts.window(timeout)
    }

    pub fn session(&self) -> Option<&Arc<dyn CrawlerSession>> {
        self.scope.session.as_ref()
    }

    /// Registers the HTML an error snapshot of this attempt saves, when the statistics save them
    /// ([`Statistics::with_save_error_snapshots`](crate::Statistics::with_save_error_snapshots)):
    /// the page, which HTTP crawlers register once they read an HTML or XML response. `html` is
    /// called only when a snapshot is taken.
    pub fn set_error_snapshot_html(&self, html: impl Fn() -> String + Send + Sync + 'static) {
        let statistics = &self.scope.shared.statistics;
        if statistics.error_tracker().options().save_error_snapshots
            || statistics.error_tracker_retry().options().save_error_snapshots
        {
            *self.scope.error_snapshot_html.lock() = Some(Arc::new(html));
        }
    }

    /// A random id of this context (`context.id`): one per attempt of the request, shared by
    /// the attempt's error handler and failed request handler.
    pub fn id(&self) -> &str {
        &self.scope.id
    }

    /// Registers `cleanup` to run once the attempt is over (`registerDeferredCleanup`): after
    /// the request handler and, if it failed, after the error handler or failed request handler
    /// has seen the context. Cleanups run in reverse registration order; an error is logged at
    /// debug level and ignored.
    pub fn register_deferred_cleanup<F>(&self, cleanup: F)
    where
        F: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.scope.cleanups.push(Box::new(move |_| {
            Box::pin(async move {
                if let Err(error) = cleanup.await {
                    tracing::debug!(error = %error, "Error in deferred cleanup");
                }
                Ok(())
            })
        }));
    }

    /// Registers `cleanup` to run once the attempt is over (`onCleanup` of a context pipeline
    /// step), with the error the attempt failed with, or `None` when it succeeded. Cleanups run
    /// in reverse registration order after the error handler or failed request handler, together
    /// with those of [`register_deferred_cleanup`](Self::register_deferred_cleanup). Unlike those,
    /// a failing cleanup stops the ones registered before it and the crawl, with a
    /// [`ContextPipelineCleanupError`] (a critical error).
    pub fn on_cleanup<F, Fut>(&self, cleanup: F)
    where
        F: FnOnce(CleanupFailure) -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.scope.cleanups.push(Box::new(move |failure| Box::pin(cleanup(failure))));
    }

    /// Keeps `value` on this attempt of the request, replacing the value of the same type kept
    /// before. Unlike [`Request::user_data`], it lives only in memory: it is not saved to the
    /// request queue, and a retry starts without it. The error handler and the failed request
    /// handler of the attempt read it with [`unpersisted_state`](Self::unpersisted_state), as in
    /// Crawlee for JS they read what the request handler set on its context.
    pub fn set_unpersisted_state<T: Clone + Send + Sync + 'static>(&self, value: T) {
        self.scope.unpersisted_state.0.lock().insert(TypeId::of::<T>(), Box::new(value));
    }

    /// The value of type `T` kept on this attempt (`set_unpersisted_state`).
    pub fn unpersisted_state<T: Clone + Send + Sync + 'static>(&self) -> Option<T> {
        let data = self.scope.unpersisted_state.0.lock();
        data.get(&TypeId::of::<T>()).and_then(|value| value.downcast_ref::<T>()).cloned()
    }

    /// The proxy the request is fetched through (`proxyInfo`): the session's, unless a
    /// pre-navigation hook set another with [`set_proxy_info`](Self::set_proxy_info).
    pub fn proxy_info(&self) -> Option<&ProxyInfo> {
        self.proxy_info.as_ref()
    }

    /// Sets the proxy the navigation goes through, as assigning `crawlingContext.proxyInfo` in a
    /// pre-navigation hook does in JS. Only the navigation uses it: `send_request` and file
    /// downloads go through the session's proxy, and whether TLS errors are ignored follows the
    /// session's proxy too, as in JS.
    pub fn set_proxy_info(&mut self, proxy_info: Option<ProxyInfo>) {
        self.proxy_info = proxy_info;
    }

    /// The proxy of the session (`session.proxyInfo`).
    fn session_proxy(&self) -> Option<&ProxyInfo> {
        self.session().and_then(|session| session.proxy_info())
    }

    pub fn services(&self) -> &Services {
        &self.scope.shared.services
    }

    pub fn statistics(&self) -> &Arc<dyn StatisticsRecorder> {
        &self.scope.shared.statistics
    }

    /// The status-code settings of the crawler (`blockedStatusCodes`, `retryOnBlocked`,
    /// `ignoreHttpErrorStatusCodes` and `additionalHttpErrorStatusCodes`).
    pub fn status_codes(&self) -> &crate::crawler::StatusCodeOptions {
        &self.scope.shared.status_codes
    }

    pub fn http_client(&self) -> &Arc<dyn HttpClient> {
        &self.scope.shared.http_client
    }

    pub fn request_manager(&self) -> &Arc<dyn RequestManager> {
        &self.scope.shared.request_manager
    }

    /// Pushes one object, or each object of an array, to the crawler's default dataset
    /// (`context.pushData(data)`). In the request's transaction, the items are pushed once the
    /// handler succeeds.
    pub async fn push_data<T: Serialize + ?Sized>(&self, data: &T) -> anyhow::Result<()> {
        Ok(self.scope.in_transaction(self.scope.shared.dataset.push_data(data)).await?)
    }

    /// Like [`push_data`](Self::push_data), to the dataset `dataset`
    /// (`context.pushData(data, datasetIdOrName)`).
    pub async fn push_data_to<T: Serialize + ?Sized>(
        &self,
        data: &T,
        dataset: impl Into<StorageRef>,
    ) -> anyhow::Result<()> {
        let dataset = self.get_dataset(dataset).await?;
        Ok(self.scope.in_transaction(dataset.push_data(data)).await?)
    }

    /// The dataset `id` (the crawler's own with [`StorageIdentifier::Default`]), opened through
    /// the crawler's services (`context.getDataset()`).
    pub async fn get_dataset(&self, id: impl Into<StorageRef>) -> anyhow::Result<Dataset> {
        Ok(match id.into() {
            StorageRef::Identifier(StorageIdentifier::Default) => self.scope.shared.dataset.clone(),
            id => self.scope.shared.services.open_dataset(id).await?,
        })
    }

    /// The key-value store `id` (the crawler's own with [`StorageIdentifier::Default`]), opened
    /// through the crawler's services (`context.getKeyValueStore()`).
    pub async fn get_key_value_store(&self, id: impl Into<StorageRef>) -> anyhow::Result<KeyValueStore> {
        Ok(match id.into() {
            StorageRef::Identifier(StorageIdentifier::Default) => self.scope.shared.key_value_store.clone(),
            id => self.scope.shared.services.open_key_value_store(id).await?,
        })
    }

    /// Runs `callback` once the commit of this attempt's storage writes was attempted
    /// (`afterStorageCommit`): with `None` when it succeeded, with the error when it failed. See
    /// [`StorageTransaction::after_commit`] for what a failing callback does.
    ///
    /// Fails with transactional storage disabled, as there is no commit then.
    pub fn after_storage_commit<F, Fut>(&self, callback: F) -> anyhow::Result<()>
    where
        F: FnOnce(Option<Arc<anyhow::Error>>) -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let Some(transaction) = &self.scope.transaction else {
            anyhow::bail!(
                "afterStorageCommit() needs an active storage transaction, and there is none. With \
                 `transactionalStorage: false` the request's writes are applied as they are made, so they throw at \
                 the call site instead of at commit time."
            );
        };
        transaction.after_commit(callback)?;
        Ok(())
    }

    /// Adds requests to the crawler's queue right away (not transactionally, as in Crawlee for
    /// JS), as [`BasicCrawler::add_requests`](crate::BasicCrawler::add_requests) does: in batches,
    /// within the `max_requests_per_crawl` budget, skipping what is too deep or disallowed by
    /// robots.txt. Requests without an explicit depth are one level deeper than the current one.
    pub async fn add_requests<I, R>(&self, requests: I) -> anyhow::Result<AddRequestsBatchedResult>
    where
        I: IntoIterator<Item = R>,
        R: Into<Request>,
    {
        self.add_requests_with_options(requests, CrawlerAddRequestsOptions::default()).await
    }

    /// [`add_requests`](Self::add_requests) with filters and batching options.
    pub async fn add_requests_with_options<I, R>(
        &self,
        requests: I,
        options: CrawlerAddRequestsOptions,
    ) -> anyhow::Result<AddRequestsBatchedResult>
    where
        I: IntoIterator<Item = R>,
        R: Into<Request>,
    {
        Ok(self.add_requests_filtered(requests.into_iter().map(Into::into), &options).await?)
    }

    /// Adds `requests` one level deeper than the current request, unless they have a depth.
    pub(crate) async fn add_requests_filtered(
        &self,
        requests: impl Iterator<Item = Request>,
        options: &CrawlerAddRequestsOptions,
    ) -> Result<AddRequestsBatchedResult, EnqueueError> {
        let depth = self.request().crawl_depth() + 1;
        let requests = requests
            .map(|mut request| {
                request.crawlee.crawl_depth.get_or_insert(depth);
                request
            })
            .collect();
        self.scope.in_transaction(self.scope.shared.add_requests_filtered(requests, options)).await
    }

    /// State shared by every request of the crawl and saved with it, like `useState()` in JS.
    /// It lives in the default key-value store under `CRAWLEE_STATE_{id}`, with the crawler's
    /// [`id`](crate::CrawlerOptions::id), is saved on every `PersistState` event and loaded when a
    /// crawl resumes. To share state between crawlers, use
    /// [`Services::auto_saved_value`](crawlee_core::Services::auto_saved_value) with a key of your own.
    ///
    /// ```no_run
    /// # async fn handler(ctx: crawlee_basic::BasicContext) -> anyhow::Result<()> {
    /// let state = ctx.use_state(Vec::<String>::new).await?;
    /// state.lock().push(ctx.request().url.clone());
    /// # Ok(()) }
    /// ```
    pub async fn use_state<T>(
        &self,
        default: impl Fn() -> T + Send + Sync + 'static,
    ) -> anyhow::Result<Arc<crawlee_core::AutoSavedValue<T>>>
    where
        T: Serialize + DeserializeOwned + Send + Sync + 'static,
    {
        self.scope.shared.use_state(default).await
    }

    /// See [`CrawlerShared::record_domain_rate_limit`].
    pub fn record_domain_rate_limit(&self, url: &str, wait: Option<Duration>) -> anyhow::Result<bool> {
        self.scope.shared.record_domain_rate_limit(url, wait)
    }

    /// Sends an HTTP request with this request's session (cookies, proxy and fingerprint).
    pub async fn send_request(&self, request: HttpRequest) -> Result<HttpResponse, HttpClientError> {
        let options = SendOptions {
            proxy_url: self.session_proxy().map(ProxyInfo::proxy_url).transpose()?,
            cookie_jar: self.session().map(|session| session.cookie_jar().clone()),
            ignore_tls_errors: self.session_proxy().is_some_and(|proxy| proxy.ignore_tls_errors),
            fingerprint: self.session().and_then(|session| session.fingerprint()),
            ..SendOptions::default()
        };
        self.scope.shared.http_client.send_request(request, &options).await
    }

    /// Sends the request being handled again, with `options` overriding its URL, method, headers
    /// or body, and the session's proxy, cookies or the timeout (`sendRequest(overrideRequest,
    /// overrideOptions)`). `send_request_with(SendRequestOptions::new())` is `sendRequest()`.
    pub async fn send_request_with(&self, options: SendRequestOptions) -> anyhow::Result<HttpResponse> {
        let request = options.build_request(self.request())?;
        let send_options = SendOptions {
            proxy_url: match options.proxy_url.clone() {
                Some(url) => Some(url),
                None => self.session_proxy().map(ProxyInfo::proxy_url).transpose()?,
            },
            cookie_jar: options
                .cookie_jar
                .clone()
                .or_else(|| self.session().map(|session| session.cookie_jar().clone())),
            timeout: options.timeout,
            ignore_tls_errors: options.ignore_tls_errors
                || self.session_proxy().is_some_and(|proxy| proxy.ignore_tls_errors),
            fingerprint: self.session().and_then(|session| session.fingerprint()),
            redirect: match options.follow_redirect {
                Some(false) => RedirectMode::Manual,
                _ => RedirectMode::Follow,
            },
            ..SendOptions::default()
        };
        Ok(self.scope.shared.http_client.send_request(request, &send_options).await?)
    }
}

/// Implemented by every crawler's context, so generic code (such as the [`Router`](crate::Router))
/// can reach the basic context.
pub trait CrawlingContext: Send + 'static {
    fn basic(&self) -> &BasicContext;
    fn basic_mut(&mut self) -> &mut BasicContext;
}

impl CrawlingContext for BasicContext {
    fn basic(&self) -> &BasicContext {
        self
    }

    fn basic_mut(&mut self) -> &mut BasicContext {
        self
    }
}
