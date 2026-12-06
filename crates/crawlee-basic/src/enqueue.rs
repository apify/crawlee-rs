//! Adding requests the way `crawler.addRequests()` of Crawlee for JS does: depth limits,
//! pattern and strategy filtering, robots.txt, transforms and the `max_requests_per_crawl`
//! budget. `enqueue_links` is the same, for the links found on a page.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map, Value};
use url::Url;

use crawlee_core::errors::StorageError;
use crawlee_core::request::unique_key_to_request_id;
use crawlee_core::storage::backend::ProcessedRequest;
use crawlee_core::storage::batched_adds::{AddRequestsBatchedOptions, AddRequestsBatchedResult, RequestStream};
use crawlee_core::{
    EnqueuedUrl, Request, RequestOptions, StorageTransaction, StorageWriteMode, active_storage_transaction,
};
use crawlee_utils::patterns::PatternError;
use crawlee_utils::url::resolve_base_url_for_filtering;
use crawlee_utils::{EnqueueStrategy, UrlFilter, UrlPattern, matches_enqueue_strategy};
use futures::StreamExt;
use parking_lot::Mutex;

use crate::context::{BasicContext, CrawlerShared};
use crate::handler::BoxFuture;

/// Changes the options of a request before it is made and enqueued, or drops it
/// (`RequestTransform`).
pub type RequestTransform = Arc<dyn Fn(RequestOptions) -> TransformedRequest + Send + Sync>;

/// What a [`RequestTransform`] returns.
// Returned once per request and consumed right away: boxing the options would only add an
// allocation.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
pub enum TransformedRequest {
    /// The options to make the request from: the request, and its unique key, are made after
    /// the transform.
    Options(RequestOptions),
    /// The request as it was (`'unchanged'`).
    Unchanged,
    /// Leaves the request out (a falsy value or `'skip'`); it is reported as skipped.
    Skip,
}

impl From<RequestOptions> for TransformedRequest {
    fn from(options: RequestOptions) -> Self {
        TransformedRequest::Options(options)
    }
}

/// `None` skips the request, as a falsy value does in JS.
impl From<Option<RequestOptions>> for TransformedRequest {
    fn from(options: Option<RequestOptions>) -> Self {
        options.map_or(TransformedRequest::Skip, TransformedRequest::Options)
    }
}

/// A request that was not added or not crawled, and why: the argument of
/// [`SkippedRequestCallback`].
#[derive(Clone, Debug)]
pub struct SkippedRequest {
    pub request: Request,
    pub reason: SkipReason,
    /// The message given to [`BasicContext::skip_request`], if any.
    pub message: Option<String>,
}

/// Called with each request that is not added or not crawled (`onSkippedRequest`). An error
/// fails the call that skipped the request: `add_requests` and `enqueue_links` return it, and a
/// request skipped while it was crawled is retried, as when the callback throws in JS.
pub type SkippedRequestCallback = Arc<dyn Fn(SkippedRequest) -> BoxFuture<anyhow::Result<()>> + Send + Sync>;

/// What a [`SkippedRequestCallback`] returns: `()`, or a `Result` whose error fails the call.
pub trait SkippedRequestOutput: Send + 'static {
    fn into_result(self) -> anyhow::Result<()>;
}

impl SkippedRequestOutput for () {
    fn into_result(self) -> anyhow::Result<()> {
        Ok(())
    }
}

impl<E: Into<anyhow::Error> + Send + 'static> SkippedRequestOutput for Result<(), E> {
    fn into_result(self) -> anyhow::Result<()> {
        self.map_err(Into::into)
    }
}

/// A [`SkippedRequestCallback`] from an async closure returning `()` or a `Result`.
pub fn skipped_request_callback<F, Fut>(callback: F) -> SkippedRequestCallback
where
    F: Fn(SkippedRequest) -> Fut + Send + Sync + 'static,
    Fut: Future + Send + 'static,
    Fut::Output: SkippedRequestOutput,
{
    let callback = Arc::new(callback);
    Arc::new(move |skipped| {
        let future = callback(skipped);
        Box::pin(async move { future.await.into_result() })
    })
}

/// Options of `enqueue_links`, mirroring `EnqueueLinksOptions` of Crawlee for JS.
#[derive(Clone, Default)]
#[must_use]
pub struct EnqueueLinksOptions {
    /// CSS selector of the link elements (default `a`). Used by crawlers that extract links.
    pub selector: Option<String>,
    /// Base URL relative links are resolved against (default: the loaded URL), and the found
    /// links are filtered against (default: the request URL, see
    /// [`resolve_base_url_for_filtering`]), as `baseUrl` in JS.
    pub base_url: Option<Url>,
    pub strategy: EnqueueStrategy,
    /// Only URLs that match one of these are added; `None` for no such filter. An empty list
    /// fails the call, as in JS.
    pub include: Option<Vec<UrlPattern>>,
    pub exclude: Vec<UrlPattern>,
    pub label: Option<String>,
    pub user_data: Option<Map<String, Value>>,
    /// Enqueue at most this many links that are new to the queue.
    pub limit: Option<usize>,
    pub forefront: bool,
    pub transform: Option<RequestTransform>,
    /// Wait until every batch is added; otherwise only the first 1000 links are added before
    /// returning, and the rest in the background.
    pub wait_for_all_requests_to_be_added: bool,
    /// Called with each link that is not enqueued, besides the crawler's own callback.
    pub on_skipped_request: Option<SkippedRequestCallback>,
    /// The session the enqueued requests are crawled with (`sessionId`).
    pub session_id: Option<String>,
    /// The enqueued requests are not fetched; their handler gets no response (`skipNavigation`).
    pub skip_navigation: bool,
}

impl std::fmt::Debug for EnqueueLinksOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EnqueueLinksOptions")
            .field("selector", &self.selector)
            .field("strategy", &self.strategy)
            .field("include", &self.include)
            .field("exclude", &self.exclude)
            .field("label", &self.label)
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

impl EnqueueLinksOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn selector(mut self, selector: impl Into<String>) -> Self {
        self.selector = Some(selector.into());
        self
    }

    pub fn base_url(mut self, base_url: Url) -> Self {
        self.base_url = Some(base_url);
        self
    }

    /// Crawls the enqueued requests with the session of this id (`sessionId`).
    pub fn session_id(mut self, session_id: impl Into<String>) -> Self {
        self.session_id = Some(session_id.into());
        self
    }

    /// Does not fetch the enqueued requests (`skipNavigation`).
    pub fn skip_navigation(mut self, skip_navigation: bool) -> Self {
        self.skip_navigation = skip_navigation;
        self
    }

    pub fn strategy(mut self, strategy: EnqueueStrategy) -> Self {
        self.strategy = strategy;
        self
    }

    pub fn include<I, P>(mut self, patterns: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<UrlPattern>,
    {
        self.include.get_or_insert_with(Vec::new).extend(patterns.into_iter().map(Into::into));
        self
    }

    pub fn exclude<I, P>(mut self, patterns: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<UrlPattern>,
    {
        self.exclude.extend(patterns.into_iter().map(Into::into));
        self
    }

    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    pub fn user_data(mut self, user_data: Map<String, Value>) -> Self {
        self.user_data = Some(user_data);
        self
    }

    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn forefront(mut self, forefront: bool) -> Self {
        self.forefront = forefront;
        self
    }

    /// Changes the options of each request that passed the filters, or drops it
    /// (`transformRequestFunction`): the transform returns [`RequestOptions`] (or `Some` of
    /// them), [`TransformedRequest::Unchanged`], or [`TransformedRequest::Skip`] (or `None`). The
    /// request, and its unique key, are made from the options it returns.
    ///
    /// ```
    /// use crawlee_basic::EnqueueLinksOptions;
    ///
    /// let options = EnqueueLinksOptions::new().transform(|mut request| {
    ///     request.user_data.insert("foo".into(), "bar".into());
    ///     request.keep_url_fragment = true;
    ///     request
    /// });
    /// ```
    pub fn transform<R: Into<TransformedRequest>>(
        mut self,
        transform: impl Fn(RequestOptions) -> R + Send + Sync + 'static,
    ) -> Self {
        self.transform = Some(Arc::new(move |options| transform(options).into()));
        self
    }

    pub fn wait_for_all_requests_to_be_added(mut self, wait: bool) -> Self {
        self.wait_for_all_requests_to_be_added = wait;
        self
    }

    pub fn on_skipped_request<F, Fut>(mut self, callback: F) -> Self
    where
        F: Fn(SkippedRequest) -> Fut + Send + Sync + 'static,
        Fut: Future + Send + 'static,
        Fut::Output: SkippedRequestOutput,
    {
        self.on_skipped_request = Some(skipped_request_callback(callback));
        self
    }
}

/// Options of `crawler.add_requests_with_options()` and `ctx.add_requests_with_options()`
/// (`CrawlerAddRequestsOptions` of Crawlee for JS): batching, plus the filters of
/// `enqueue_links`. Unlike there, the strategy defaults to [`EnqueueStrategy::All`], and it only
/// filters when a `base_url` is given.
#[derive(Clone)]
#[must_use]
pub struct CrawlerAddRequestsOptions {
    pub forefront: bool,
    /// Wait for every batch to be added, not just the first.
    pub wait_for_all_requests_to_be_added: bool,
    /// Requests per batch. 1000 by default.
    pub batch_size: usize,
    /// Pause after each background batch. 1 s by default.
    pub wait_between_batches: Duration,
    /// Add at most this many requests that are new to the queue.
    pub limit: Option<usize>,
    /// The URL the strategy is checked against.
    pub base_url: Option<Url>,
    pub strategy: Option<EnqueueStrategy>,
    /// Only URLs that match one of these are added; `None` for no such filter. An empty list
    /// fails the call, as in JS.
    pub include: Option<Vec<UrlPattern>>,
    pub exclude: Vec<UrlPattern>,
    /// Sets the label of every request.
    pub label: Option<String>,
    /// The `user_data` of requests that have none.
    pub user_data: Option<Map<String, Value>>,
    pub session_id: Option<String>,
    pub skip_navigation: bool,
    pub transform: Option<RequestTransform>,
    /// Called with each request that is not added, besides the crawler's own callback.
    pub on_skipped_request: Option<SkippedRequestCallback>,
}

impl Default for CrawlerAddRequestsOptions {
    fn default() -> Self {
        AddRequestsBatchedOptions::default().into()
    }
}

impl From<AddRequestsBatchedOptions> for CrawlerAddRequestsOptions {
    fn from(options: AddRequestsBatchedOptions) -> Self {
        CrawlerAddRequestsOptions {
            forefront: options.forefront,
            wait_for_all_requests_to_be_added: options.wait_for_all_requests_to_be_added,
            batch_size: options.batch_size,
            wait_between_batches: options.wait_between_batches,
            limit: options.max_new_requests,
            base_url: None,
            strategy: None,
            include: None,
            exclude: Vec::new(),
            label: None,
            user_data: None,
            session_id: None,
            skip_navigation: false,
            transform: None,
            on_skipped_request: None,
        }
    }
}

impl std::fmt::Debug for CrawlerAddRequestsOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CrawlerAddRequestsOptions")
            .field("forefront", &self.forefront)
            .field("wait_for_all_requests_to_be_added", &self.wait_for_all_requests_to_be_added)
            .field("batch_size", &self.batch_size)
            .field("limit", &self.limit)
            .field("base_url", &self.base_url)
            .field("strategy", &self.strategy)
            .field("include", &self.include)
            .field("exclude", &self.exclude)
            .field("label", &self.label)
            .finish_non_exhaustive()
    }
}

impl CrawlerAddRequestsOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn forefront(mut self, forefront: bool) -> Self {
        self.forefront = forefront;
        self
    }

    pub fn wait_for_all_requests_to_be_added(mut self, wait: bool) -> Self {
        self.wait_for_all_requests_to_be_added = wait;
        self
    }

    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn base_url(mut self, base_url: Url) -> Self {
        self.base_url = Some(base_url);
        self
    }

    pub fn strategy(mut self, strategy: EnqueueStrategy) -> Self {
        self.strategy = Some(strategy);
        self
    }

    pub fn include<I, P>(mut self, patterns: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<UrlPattern>,
    {
        self.include.get_or_insert_with(Vec::new).extend(patterns.into_iter().map(Into::into));
        self
    }

    pub fn exclude<I, P>(mut self, patterns: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<UrlPattern>,
    {
        self.exclude.extend(patterns.into_iter().map(Into::into));
        self
    }

    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    pub fn user_data(mut self, user_data: Map<String, Value>) -> Self {
        self.user_data = Some(user_data);
        self
    }

    /// Changes the options of each request that passed the filters, or drops it
    /// (`transformRequestFunction`): the transform returns [`RequestOptions`] (or `Some` of
    /// them), [`TransformedRequest::Unchanged`], or [`TransformedRequest::Skip`] (or `None`). The
    /// request, and its unique key, are made from the options it returns.
    ///
    /// ```
    /// use crawlee_basic::EnqueueLinksOptions;
    ///
    /// let options = EnqueueLinksOptions::new().transform(|mut request| {
    ///     request.user_data.insert("foo".into(), "bar".into());
    ///     request.keep_url_fragment = true;
    ///     request
    /// });
    /// ```
    pub fn transform<R: Into<TransformedRequest>>(
        mut self,
        transform: impl Fn(RequestOptions) -> R + Send + Sync + 'static,
    ) -> Self {
        self.transform = Some(Arc::new(move |options| transform(options).into()));
        self
    }

    pub fn on_skipped_request<F, Fut>(mut self, callback: F) -> Self
    where
        F: Fn(SkippedRequest) -> Fut + Send + Sync + 'static,
        Fut: Future + Send + 'static,
        Fut::Output: SkippedRequestOutput,
    {
        self.on_skipped_request = Some(skipped_request_callback(callback));
        self
    }
}

/// Why a request was not added, or not crawled (`SkippedRequestReason`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SkipReason {
    /// Disallowed by robots.txt.
    RobotsTxt,
    /// Over the `limit`, or over what `max_requests_per_crawl` leaves.
    Limit,
    /// Matched an `exclude` pattern or none of the `include` patterns, or is not an `http(s)`
    /// URL within the enqueue strategy.
    Filters,
    /// Dropped by the transform function.
    Transform,
    /// Redirected outside of the enqueue strategy it was enqueued with.
    Redirect,
    /// Deeper than `max_crawl_depth`.
    Depth,
    /// Skipped with [`BasicContext::skip_request`].
    Manual,
}

#[derive(Debug, thiserror::Error)]
pub enum EnqueueError {
    #[error(transparent)]
    Pattern(#[from] PatternError),
    /// A request whose `user_data` its route rejects; nothing was added.
    #[error("{0}")]
    Validation(#[source] crawlee_core::errors::RequestValidationError),
    #[error(transparent)]
    Storage(#[from] anyhow::Error),
    /// The error of an `on_skipped_request` callback.
    #[error(transparent)]
    OnSkippedRequest(anyhow::Error),
    /// Options that fail the validation of JS (`ArgumentValidationError`).
    #[error("{0}")]
    InvalidOptions(String),
    /// The options a transform returned make no request (`new Request()` throws).
    #[error(transparent)]
    Request(#[from] crawlee_core::request::RequestError),
}

impl CrawlerShared {
    /// What `max_requests_per_crawl` leaves to add: the maximum less the finished and the pending
    /// requests, and no more than `explicit_limit` (`#calculateEnqueuedRequestLimit`).
    async fn enqueued_request_limit(&self, explicit_limit: Option<usize>) -> anyhow::Result<Option<usize>> {
        let Some(max) = self.max_requests_per_crawl else {
            return Ok(explicit_limit);
        };
        let pending = self.request_manager.pending_count().await?;
        let limit = max.saturating_sub(self.statistics.requests_handled()).saturating_sub(pending);
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        Ok(Some(explicit_limit.map_or(limit, |explicit| explicit.min(limit))))
    }

    /// Reports a skipped request: logs the limits once and calls the crawler's callback
    /// (`#handleSkippedRequest`). Returns the callback's error.
    pub(crate) async fn handle_skipped_request(&self, skipped: SkippedRequest) -> anyhow::Result<()> {
        match skipped.reason {
            SkipReason::Limit => self.info_once("limit", || {
                format!(
                    "The number of requests enqueued by the crawler reached the maxRequestsPerCrawl limit of {} \
                     requests and no further requests will be added.",
                    self.max_requests_per_crawl.unwrap_or_default()
                )
            }),
            SkipReason::Depth => self.info_once("depth", || {
                format!(
                    "The crawler reached the maxCrawlDepth limit of {} and no further requests will be enqueued.",
                    self.max_crawl_depth.unwrap_or_default()
                )
            }),
            _ => {}
        }
        match &self.on_skipped_request {
            Some(callback) => callback(skipped).await,
            None => Ok(()),
        }
    }

    /// `crawler.addRequests()`: adds `requests` in batches within the `max_requests_per_crawl`
    /// budget, each request filtered by depth, patterns, strategy, robots.txt and transform as its
    /// batch is read, as JS's generator is. The skipped requests are reported once the call has
    /// added its first batch, and again when the background batches are added.
    ///
    /// In an open storage transaction, the requests that passed the filters before the call
    /// returned are recorded in it, and under the `deferred` policy they are added when it
    /// commits ([`defer_requests_filtered`](Self::defer_requests_filtered)).
    pub(crate) async fn add_requests_filtered(
        self: &Arc<Self>,
        requests: Vec<Request>,
        options: &CrawlerAddRequestsOptions,
    ) -> Result<AddRequestsBatchedResult, EnqueueError> {
        let transaction = active_storage_transaction();
        if let Some(transaction) = &transaction
            && transaction.policy().request_queue == StorageWriteMode::Deferred
        {
            return self.defer_requests_filtered(requests, options, transaction).await;
        }
        let filter = Arc::new(RequestFilter::new(self.clone(), options)?);
        let request_limit = self.enqueued_request_limit(options.limit).await?;
        let stream_filter = filter.clone();
        let accepted = futures::stream::iter(requests)
            .then(move |request| {
                let filter = stream_filter.clone();
                async move { filter.apply(request).await }
            })
            .filter_map(|filtered| {
                std::future::ready(match filtered {
                    Ok(Some(request)) => Some(Ok(request)),
                    Ok(None) => None,
                    Err(error) => Some(Err(StorageError::Backend(Box::new(error)))),
                })
            });
        let result = self.add_accepted(RequestStream::new(accepted), options, request_limit).await;
        if let Some(transaction) = &transaction {
            transaction.record_enqueued(std::mem::take(&mut *filter.accepted.lock()));
        }
        let mut result = result.map_err(enqueue_error)?;
        filter
            .skipped
            .lock()
            .extend(result.requests_over_limit.iter().map(|request| (request.clone(), SkipReason::Limit)));
        self.report_skipped_requests(&filter.take_skipped(), options, request_limit)
            .await
            .map_err(EnqueueError::OnSkippedRequest)?;

        if let Some(remainder) = result.wait_for_all_requests_to_be_added.take() {
            let (shared, options) = (self.clone(), options.clone());
            result.wait_for_all_requests_to_be_added = Some(tokio::spawn(async move {
                let added = remainder.await.map_err(|error| StorageError::Backend(Box::new(error)))??;
                shared
                    .report_skipped_requests(&filter.take_skipped(), &options, request_limit)
                    .await
                    .map_err(|error| StorageError::Backend(error.into()))?;
                Ok(added)
            }));
        }
        Ok(result)
    }

    /// [`add_requests_filtered`](Self::add_requests_filtered) under the `deferred` request queue
    /// policy: the requests are filtered now and added when `transaction` commits, within the
    /// `max_requests_per_crawl` budget left at the call. Until then they are reported as added,
    /// with the ids their unique keys give, and as already present only when this transaction
    /// already holds them (there is no lookup in the request manager).
    pub(crate) async fn defer_requests_filtered(
        self: &Arc<Self>,
        requests: Vec<Request>,
        options: &CrawlerAddRequestsOptions,
        transaction: &StorageTransaction,
    ) -> Result<AddRequestsBatchedResult, EnqueueError> {
        let (accepted, skipped, request_limit) = self.filter_requests(requests, options).await?;
        record_enqueued(transaction, &accepted);
        self.report_skipped_requests(&skipped, options, request_limit).await.map_err(EnqueueError::OnSkippedRequest)?;
        if accepted.is_empty() {
            return Ok(AddRequestsBatchedResult::default());
        }

        let mut seen = std::collections::HashSet::new();
        let added_requests = accepted
            .iter()
            .map(|request| ProcessedRequest {
                unique_key: request.unique_key.clone(),
                request_id: unique_key_to_request_id(&request.unique_key),
                was_already_present: transaction.is_request_deferred(&request.unique_key)
                    || !seen.insert(request.unique_key.clone()),
                was_already_handled: false,
            })
            .collect();
        let keys: Vec<String> = accepted.iter().map(|request| request.unique_key.clone()).collect();
        let (shared, options) = (self.clone(), options.clone());
        let deferred = transaction.defer_request_adds(keys, move || async move {
            // Every batch is awaited: the commit is what adds them.
            let options = CrawlerAddRequestsOptions { wait_for_all_requests_to_be_added: true, ..options };
            let result = shared.add_accepted(accepted.into(), &options, request_limit).await?;
            let over_limit: Vec<(Request, SkipReason)> =
                result.requests_over_limit.into_iter().map(|request| (request, SkipReason::Limit)).collect();
            shared.report_skipped_requests(&over_limit, &options, request_limit).await
        });
        if let Err(error) = deferred {
            return Err(EnqueueError::Storage(error.into()));
        }
        Ok(AddRequestsBatchedResult { added_requests, ..AddRequestsBatchedResult::default() })
    }

    /// Adds the requests that passed the filters, in batches, within `request_limit`.
    async fn add_accepted(
        &self,
        accepted: RequestStream,
        options: &CrawlerAddRequestsOptions,
        request_limit: Option<usize>,
    ) -> Result<AddRequestsBatchedResult, StorageError> {
        let batched = AddRequestsBatchedOptions {
            forefront: options.forefront,
            // A budget is only kept by adding every batch before returning, as in JS.
            wait_for_all_requests_to_be_added: options.wait_for_all_requests_to_be_added || request_limit.is_some(),
            batch_size: options.batch_size,
            wait_between_batches: options.wait_between_batches,
            max_new_requests: request_limit,
        };
        let result = self.request_manager.add_requests_batched(accepted, batched).await?;
        self.requests_added.notify_one();
        Ok(result)
    }

    /// Fills in the labels and options of `requests`, and splits them into those that pass the
    /// depth, patterns, strategy, robots.txt and transform, and those skipped. Also returns what
    /// is left of the `max_requests_per_crawl` budget.
    #[allow(clippy::type_complexity)]
    async fn filter_requests(
        self: &Arc<Self>,
        requests: Vec<Request>,
        options: &CrawlerAddRequestsOptions,
    ) -> Result<(Vec<Request>, Vec<(Request, SkipReason)>, Option<usize>), EnqueueError> {
        let filter = RequestFilter::new(self.clone(), options)?;
        let request_limit = self.enqueued_request_limit(options.limit).await?;
        let mut accepted = Vec::with_capacity(requests.len());
        for request in requests {
            if let Some(request) = filter.apply(request).await? {
                accepted.push(request);
            }
        }
        Ok((accepted, filter.take_skipped(), request_limit))
    }

    async fn report_skipped_requests(
        &self,
        skipped: &[(Request, SkipReason)],
        options: &CrawlerAddRequestsOptions,
        request_limit: Option<usize>,
    ) -> anyhow::Result<()> {
        let robots: Vec<&str> = skipped
            .iter()
            .filter(|(_, reason)| *reason == SkipReason::RobotsTxt)
            .map(|(request, _)| request.url.as_str())
            .collect();
        if !robots.is_empty() {
            tracing::warn!(
                skipped = ?robots,
                "Some requests were skipped because they were disallowed based on the robots.txt file"
            );
        }
        // Only for an explicit limit, not the one `max_requests_per_crawl` sets.
        if let Some(limit) = options.limit
            && skipped.iter().any(|(_, reason)| *reason == SkipReason::Limit)
        {
            if request_limit == Some(limit) {
                tracing::info!("Skipping requests in this call due to the enqueueLinks limit of {limit}.");
            } else {
                tracing::info!(
                    "Skipping requests in this call due to the remaining maxRequestsPerCrawl budget of {}, which is \
                     lower than the enqueueLinks limit of {limit}.",
                    request_limit.unwrap_or_default()
                );
            }
        }
        // Every callback runs, and the first error is returned, as `Promise.all` in JS rejects.
        let reports = skipped.iter().map(|(request, reason)| async move {
            let skipped = SkippedRequest { request: request.clone(), reason: *reason, message: None };
            self.handle_skipped_request(skipped.clone()).await?;
            match &options.on_skipped_request {
                Some(callback) => callback(skipped).await,
                None => Ok(()),
            }
        });
        futures::future::join_all(reports).await.into_iter().collect()
    }
}

/// The filters of one `add_requests` call, applied to each request as its batch is read (the
/// generator of `addRequests` in JS).
struct RequestFilter {
    shared: Arc<CrawlerShared>,
    options: CrawlerAddRequestsOptions,
    filter: UrlFilter,
    strategy: EnqueueStrategy,
    /// The requests skipped and not reported yet.
    skipped: Mutex<Vec<(Request, SkipReason)>>,
    /// The requests that passed, for the transaction's view.
    accepted: Mutex<Vec<EnqueuedUrl>>,
    scheme_warned: std::sync::atomic::AtomicBool,
}

impl RequestFilter {
    /// Fails on a bad pattern, and on a `label` or `user_data` of the options their route
    /// rejects: they apply to every request, so the whole call fails before anything is added.
    fn new(shared: Arc<CrawlerShared>, options: &CrawlerAddRequestsOptions) -> Result<Self, EnqueueError> {
        if options.include.as_ref().is_some_and(Vec::is_empty) {
            return Err(EnqueueError::InvalidOptions(
                "Too small: expected array to have >=1 items at `include` in `EnqueueUrlsOptions`".to_owned(),
            ));
        }
        let filter = UrlFilter::new(options.include.as_deref().unwrap_or_default(), &options.exclude)?;
        if (options.label.is_some() || options.user_data.is_some())
            && let Some(validate) = &shared.user_data_validator
        {
            let mut probe = Request::new("https://localhost/");
            if let Some(user_data) = &options.user_data {
                probe.user_data = user_data.clone();
            }
            if let Some(label) = &options.label {
                probe.set_label(label.clone());
            }
            validate(&mut probe).map_err(EnqueueError::Validation)?;
        }
        Ok(RequestFilter {
            shared,
            options: options.clone(),
            filter,
            strategy: options.strategy.unwrap_or(EnqueueStrategy::All),
            skipped: Mutex::new(Vec::new()),
            accepted: Mutex::new(Vec::new()),
            scheme_warned: std::sync::atomic::AtomicBool::new(false),
        })
    }

    fn take_skipped(&self) -> Vec<(Request, SkipReason)> {
        std::mem::take(&mut *self.skipped.lock())
    }

    fn skip(&self, request: Request, reason: SkipReason) -> Result<Option<Request>, EnqueueError> {
        self.skipped.lock().push((request, reason));
        Ok(None)
    }

    /// Fills in the options of `request`, and returns it if it passes the depth, patterns,
    /// strategy, robots.txt and transform; a skipped request is kept for the report.
    async fn apply(&self, mut request: Request) -> Result<Option<Request>, EnqueueError> {
        let options = &self.options;
        // Links with another scheme than http(s) (`mailto:`, `javascript:`, ...) are dropped
        // before any other filter and not reported as skipped, with one warning per call.
        // Without a base URL, the request queue refuses them instead.
        if options.base_url.is_some() && !crawlee_utils::is_allowed_url_scheme(&request.url) {
            if !self.scheme_warned.swap(true, std::sync::atomic::Ordering::Relaxed) {
                tracing::warn!(
                    "Skipping enqueue URL '{}': {}.",
                    request.url,
                    crawlee_utils::UNSUPPORTED_SCHEME_MESSAGE
                );
            }
            return Ok(None);
        }
        if request.user_data.is_empty()
            && let Some(user_data) = &options.user_data
        {
            request.user_data = user_data.clone();
        }
        if let Some(label) = &options.label {
            request.set_label(label.clone());
        }
        if options.skip_navigation {
            request.crawlee.skip_navigation = Some(true);
        }
        if let Some(session_id) = &options.session_id {
            request.crawlee.session_id = Some(session_id.clone());
        }
        // A request keeps the strategy it was enqueued with: JS's `Request` constructor sets it
        // with `??=`, and every source here is a request.
        request.crawlee.enqueue_strategy.get_or_insert(self.strategy);

        if self.shared.max_crawl_depth.is_some_and(|max| request.crawl_depth() > max) {
            return self.skip(request, SkipReason::Depth);
        }
        let in_strategy = options.base_url.as_ref().is_none_or(|base| {
            Url::parse(&request.url).is_ok_and(|url| matches_enqueue_strategy(self.strategy, &url, base))
        });
        if !self.filter.is_allowed(&request.url) || !in_strategy {
            return self.skip(request, SkipReason::Filters);
        }
        // After the filters, as in JS: the check may fetch the robots.txt of the request's origin.
        if !self.shared.is_allowed_by_robots(&request.url).await? {
            return self.skip(request, SkipReason::RobotsTxt);
        }
        let mut request = match &options.transform {
            Some(transform) => match transform(request.to_options()) {
                TransformedRequest::Options(transformed) => transformed.build()?,
                TransformedRequest::Unchanged => request,
                TransformedRequest::Skip => return self.skip(request, SkipReason::Transform),
            },
            None => request,
        };
        // After the transform, as in JS: what is checked, and parsed, is what is added.
        if let Some(validate) = &self.shared.user_data_validator {
            validate(&mut request).map_err(EnqueueError::Validation)?;
        }
        self.accepted.lock().push(EnqueuedUrl { url: request.url.clone(), label: request.label().map(str::to_owned) });
        Ok(Some(request))
    }
}

/// The error of an add whose requests are filtered as they are read: a filter's own error, as
/// it was, or the request manager's.
fn enqueue_error(error: StorageError) -> EnqueueError {
    match error {
        StorageError::Backend(error) if error.is::<EnqueueError>() => {
            *error.downcast::<EnqueueError>().expect("checked above")
        }
        error => EnqueueError::Storage(error.into()),
    }
}

/// Records requests in a transaction's [`view`](StorageTransaction::view).
fn record_enqueued(transaction: &StorageTransaction, requests: &[Request]) {
    transaction.record_enqueued(
        requests
            .iter()
            .map(|request| EnqueuedUrl { url: request.url.clone(), label: request.label().map(str::to_owned) }),
    );
}

impl BasicContext {
    /// Adds the links found on a page, as `enqueueLinks` does: like
    /// [`add_requests_with_options`](Self::add_requests_with_options), filtered by the strategy
    /// against the base URL (by default the request's, see [`resolve_base_url_for_filtering`]).
    /// The `enqueue_links` of the crawlers that parse pages is built on it; a handler adds URLs
    /// with `add_requests_with_options`, as JS's `addRequests(urls, options)`.
    #[doc(hidden)]
    pub async fn enqueue_urls<I>(
        &self,
        urls: I,
        options: &EnqueueLinksOptions,
    ) -> Result<AddRequestsBatchedResult, EnqueueError>
    where
        I: IntoIterator<Item = Url>,
    {
        let request = self.request();
        let original_url = Url::parse(&request.url).ok();
        let loaded_url = request.loaded_url.as_deref().and_then(|u| Url::parse(u).ok());
        let base_url = original_url.as_ref().map(|original| {
            resolve_base_url_for_filtering(options.strategy, original, loaded_url.as_ref(), options.base_url.as_ref())
        });

        let add_options = CrawlerAddRequestsOptions {
            forefront: options.forefront,
            wait_for_all_requests_to_be_added: options.wait_for_all_requests_to_be_added,
            limit: options.limit,
            base_url,
            strategy: Some(options.strategy),
            include: options.include.clone(),
            exclude: options.exclude.clone(),
            label: options.label.clone(),
            user_data: options.user_data.clone(),
            transform: options.transform.clone(),
            on_skipped_request: options.on_skipped_request.clone(),
            session_id: options.session_id.clone(),
            skip_navigation: options.skip_navigation,
            ..CrawlerAddRequestsOptions::default()
        };
        let requests = urls.into_iter().map(|url| Request::new(url.as_str()));
        // The links left out are reported to `on_skipped_request`, as in JS.
        self.add_requests_filtered(requests, &add_options).await
    }
}
