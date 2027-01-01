//! Crawl statistics. Field names of [`FinalStatistics`] follow `FinalStatistics` of Crawlee for JS.
//!
//! The crawler saves [`Statistics`] under `CRAWLEE_CRAWLER_STATISTICS_{id}` in the default
//! key-value store, in the record format of Crawlee for JS, and picks them up again when a crawl
//! resumes.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use crawlee_core::KeyValueStore;
use crawlee_core::Services;
use crawlee_core::errors::StorageResult;
use crawlee_core::recoverable_state::{BoxError, RecoverableState, RecoverableStateOptions};
use crawlee_core::storage::ordered_names::OrderedOwner;
use parking_lot::{MappedMutexGuard, Mutex, MutexGuard};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::crawler::{CrawlerDescription, component_owner};
use crate::error_tracker::{ErrorTracker, ErrorTrackerOptions};

/// How often the statistics are logged by default (`logIntervalSecs`).
const DEFAULT_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// Live counters, updated concurrently by request tasks.
///
/// The options of `StatisticsOptions` in Crawlee for JS are set with the `with_*` methods; give the
/// instance to a crawler with
/// [`BasicCrawlerBuilder::statistics`](crate::BasicCrawlerBuilder::statistics).
pub struct Statistics {
    id: String,
    /// Whom the record is claimed for, when the id comes from the creation order.
    ordered_owner: Option<OrderedOwner>,
    log_interval: Duration,
    log_message: String,
    persistence_enabled: bool,
    key_value_store: Option<KeyValueStore>,
    /// Custom fields (`stateExtension`).
    extension: Option<Box<dyn ExtensionState>>,
    /// The errors of requests that failed for good (`errorTracker`).
    error_tracker: ErrorTracker,
    /// The errors of attempts that were retried (`errorTrackerRetry`).
    error_tracker_retry: ErrorTracker,
    times: Mutex<Times>,
    /// The instance start was taken from a saved record, so `start()` keeps it.
    restored: AtomicBool,
    succeeded: AtomicU64,
    failed: AtomicU64,
    retries: AtomicU64,
    succeeded_millis: AtomicU64,
    failed_millis: AtomicU64,
    min_millis: AtomicU64,
    max_millis: AtomicU64,
    detail: Mutex<Detail>,
    /// Saves and restores the statistics, from the first [`start_capturing`](Self::start_capturing).
    persistence: Mutex<Option<RecoverableState<()>>>,
    /// Between [`start_capturing`](Self::start_capturing) and
    /// [`stop_capturing`](Self::stop_capturing).
    capturing: AtomicBool,
    /// When each request in progress started its current attempt (`requestsInProgress`).
    requests_in_progress: Mutex<std::collections::HashMap<String, std::time::Instant>>,
    /// Logs the statistics on their log interval while capturing.
    logger: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

#[derive(Debug, Default)]
struct Times {
    /// Unix milliseconds the runtime is counted from. A resumed crawl moves it back by the
    /// runtime of the previous runs, so the runtime keeps growing across restarts.
    instance_start_millis: Option<i64>,
    started_at: Option<DateTime<Utc>>,
    finished_at: Option<DateTime<Utc>>,
    /// When the restored record was saved (`statsPersistedAt`).
    persisted_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Default)]
struct Detail {
    /// `retry_histogram[n]` = requests that finished after `n` retries.
    retry_histogram: Vec<u64>,
    status_codes: BTreeMap<u16, u64>,
}

impl Default for Statistics {
    /// Statistics with the next process-wide id: `"0"` for the first one, as in JS.
    fn default() -> Self {
        static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let mut statistics =
            Statistics::with_id(NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed).to_string());
        statistics.ordered_owner = Some(component_owner("Statistics", None));
        statistics
    }
}

impl std::fmt::Debug for Statistics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Statistics")
            .field("id", &self.id)
            .field("persist_state_key", &self.persist_state_key())
            .field("log_interval", &self.log_interval)
            .field("log_message", &self.log_message)
            .field("persistence_enabled", &self.persistence_enabled)
            .field("key_value_store", &self.key_value_store)
            .field("state_extension", &self.extension.is_some())
            .finish_non_exhaustive()
    }
}

/// Converts the custom fields to those of the record.
pub type ExtensionSerializer<T> = Arc<dyn Fn(&T) -> Result<Map<String, Value>, BoxError> + Send + Sync>;
/// Converts a whole saved record to the custom fields.
pub type ExtensionDeserializer<T> = Arc<dyn Fn(Value) -> Result<T, BoxError> + Send + Sync>;

/// The custom fields of the statistics (`stateExtension`): their default values, and how they
/// are saved and restored. Each conversion not given is serde's.
pub struct StateExtensionOptions<T> {
    /// The fields of new or reset statistics (`defaultState`). Without it, what `deserialize`
    /// makes of an empty record, as in JS: give every field a default (`#[serde(default)]`).
    pub default_state: Option<Arc<dyn Fn() -> T + Send + Sync>>,
    /// The fields as they go into the record (`serialize`). A failure fails the save.
    pub serialize: Option<ExtensionSerializer<T>>,
    /// The fields from the whole saved record, validated (`deserialize`). A failure costs only
    /// the custom fields their saved values: they start from the default, with a warning.
    pub deserialize: Option<ExtensionDeserializer<T>>,
}

impl<T> Default for StateExtensionOptions<T> {
    fn default() -> Self {
        StateExtensionOptions { default_state: None, serialize: None, deserialize: None }
    }
}

impl<T> StateExtensionOptions<T> {
    pub fn new() -> Self {
        Self::default()
    }

    /// See [`default_state`](Self::default_state).
    pub fn default_state(mut self, default_state: impl Fn() -> T + Send + Sync + 'static) -> Self {
        self.default_state = Some(Arc::new(default_state));
        self
    }

    /// See [`serialize`](Self::serialize).
    pub fn serialize(
        mut self,
        serialize: impl Fn(&T) -> Result<Map<String, Value>, BoxError> + Send + Sync + 'static,
    ) -> Self {
        self.serialize = Some(Arc::new(serialize));
        self
    }

    /// See [`deserialize`](Self::deserialize).
    pub fn deserialize(mut self, deserialize: impl Fn(Value) -> Result<T, BoxError> + Send + Sync + 'static) -> Self {
        self.deserialize = Some(Arc::new(deserialize));
        self
    }
}

/// The custom fields of [`Statistics::with_state_extension`], whatever their type.
trait ExtensionState: Send + Sync {
    /// The fields, as they go into the record.
    fn fields(&self) -> Result<Map<String, Value>, BoxError>;
    /// Restores the fields from the whole record.
    fn restore(&self, record: &Value) -> Result<(), BoxError>;
    fn reset(&self);
    fn as_any(&self) -> &dyn Any;
}

struct Extension<T> {
    value: Mutex<T>,
    default: Arc<dyn Fn() -> T + Send + Sync>,
    serialize: ExtensionSerializer<T>,
    deserialize: ExtensionDeserializer<T>,
}

impl<T: Send + 'static> ExtensionState for Extension<T> {
    fn fields(&self) -> Result<Map<String, Value>, BoxError> {
        (self.serialize)(&self.value.lock())
    }

    fn restore(&self, record: &Value) -> Result<(), BoxError> {
        *self.value.lock() = (self.deserialize)(record.clone())?;
        Ok(())
    }

    fn reset(&self) {
        *self.value.lock() = (self.default)();
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn iso(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// The saved record, with the fields in the order Crawlee for JS writes them. Values that are
/// `Infinity` in JS until something finished are `null`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StatisticsRecord {
    requests_succeeded: u64,
    requests_failed: u64,
    requests_retries: u64,
    requests_failed_per_minute: Option<u64>,
    requests_succeeded_per_minute: Option<u64>,
    request_min_duration_millis: Option<u64>,
    request_max_duration_millis: u64,
    request_total_failed_duration_millis: u64,
    request_total_succeeded_duration_millis: u64,
    crawler_started_at: Option<String>,
    crawler_finished_at: Option<String>,
    stats_persisted_at: String,
    crawler_runtime_millis: u64,
    crawler_last_start_timestamp: i64,
    request_retry_histogram: Vec<Option<u64>>,
    stats_id: String,
    request_avg_failed_duration_millis: Option<u64>,
    request_avg_succeeded_duration_millis: Option<u64>,
    request_total_duration_millis: u64,
    requests_total: u64,
    requests_with_status_code: BTreeMap<String, u64>,
    errors: Value,
    retry_errors: Value,
}

fn parse_time(value: Option<&str>) -> Result<Option<DateTime<Utc>>, BoxError> {
    let time = value.map(DateTime::parse_from_rfc3339).transpose()?;
    Ok(time.map(|time| time.with_timezone(&Utc)))
}

impl Statistics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Statistics saved under `CRAWLEE_CRAWLER_STATISTICS_{id}`.
    pub fn with_id(id: impl Into<String>) -> Self {
        Statistics {
            id: id.into(),
            ordered_owner: None,
            log_interval: DEFAULT_LOG_INTERVAL,
            log_message: "Statistics".to_owned(),
            persistence_enabled: true,
            key_value_store: None,
            extension: None,
            error_tracker: ErrorTracker::default(),
            error_tracker_retry: ErrorTracker::default(),
            times: Mutex::new(Times::default()),
            restored: AtomicBool::new(false),
            succeeded: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            retries: AtomicU64::new(0),
            succeeded_millis: AtomicU64::new(0),
            failed_millis: AtomicU64::new(0),
            min_millis: AtomicU64::new(u64::MAX),
            max_millis: AtomicU64::new(0),
            detail: Mutex::new(Detail::default()),
            persistence: Mutex::new(None),
            capturing: AtomicBool::new(false),
            requests_in_progress: Mutex::default(),
            logger: Mutex::new(None),
        }
    }

    /// Marks the statistics as built by `crawler` (`markBuiltBy`), which their record is then
    /// claimed for when the id comes from the creation order.
    pub(crate) fn built_by(mut self, crawler: &CrawlerDescription) -> Self {
        if self.ordered_owner.is_some() {
            self.ordered_owner = Some(component_owner("Statistics", Some(crawler)));
        }
        self
    }

    /// Starts a run's capture (`startCapturing`): restores the saved record the first time, saves
    /// the statistics on every `PersistState` event of `services`, and marks the start. Fails
    /// while the instance is already capturing, such as for another crawler running at once,
    /// whose capture this one would orphan, as in JS.
    pub async fn start_capturing(self: &Arc<Self>, services: &Services) -> anyhow::Result<()> {
        if self.capturing.swap(true, Ordering::AcqRel) {
            anyhow::bail!("Statistics::start_capturing() was already called - this instance is already capturing.");
        }
        let state = self.persistence.lock().get_or_insert_with(|| self.recoverable_state(services)).clone();
        if let Err(err) = state.initialize().await {
            self.capturing.store(false, Ordering::Release);
            return Err(err.into());
        }
        // After the load, so that a restored record keeps the start of the run it belongs to.
        self.start();
        *self.logger.lock() = Some(self.spawn_logger());
        Ok(())
    }

    /// The statistics as saved. The conversions refer to the statistics weakly, so that the
    /// statistics and their state do not keep each other alive: once they are gone, there is
    /// nothing to save or restore.
    fn recoverable_state(self: &Arc<Self>, services: &Services) -> RecoverableState<()> {
        let (saving, restoring) = (Arc::downgrade(self), Arc::downgrade(self));
        let mut options = RecoverableStateOptions::new(self.persist_state_key(), || ())
            .persistence_enabled(self.persistence_enabled)
            .ordered_key_owner(self.ordered_owner.clone())
            .serialize(move |_| saving.upgrade().map_or(Ok(Value::Null), |statistics| statistics.to_record()))
            .deserialize(move |record| {
                if let Some(statistics) = restoring.upgrade() {
                    statistics.restore(record);
                }
                Ok(())
            });
        if let Some(store) = &self.key_value_store {
            options = options.key_value_store(store.clone());
        }
        RecoverableState::new(services, options)
    }

    /// Logs the statistics every [`log_interval`](Self::log_interval), with the
    /// [`log_message`](Self::log_message), until the capture ends.
    fn spawn_logger(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let statistics = Arc::downgrade(self);
        let interval = self.log_interval.max(Duration::from_millis(1));
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                let Some(statistics) = statistics.upgrade() else { return };
                let stats = statistics.calculate();
                let retry_histogram = statistics.retry_histogram();
                tracing::info!(
                    request_avg_failed_duration_millis = ?stats.request_avg_failed_duration_millis,
                    request_avg_succeeded_duration_millis = ?stats.request_avg_succeeded_duration_millis,
                    requests_succeeded_per_minute = stats.requests_succeeded_per_minute,
                    requests_failed_per_minute = stats.requests_failed_per_minute,
                    request_total_duration_millis = stats.request_total_duration_millis,
                    requests_total = stats.requests_total,
                    crawler_runtime_millis = stats.crawler_runtime_millis,
                    retry_histogram = ?retry_histogram,
                    "{}",
                    statistics.log_message
                );
            }
        })
    }

    /// Ends the capture (`stopCapturing`): marks the end, unless it was marked already, stops
    /// saving on events and saves one last time.
    pub async fn stop_capturing(&self) {
        if let Some(logger) = self.logger.lock().take() {
            logger.abort();
        }
        if self.times.lock().finished_at.is_none() {
            self.finish();
        }
        let state = self.persistence.lock().clone();
        if let Some(state) = state {
            state.teardown().await;
        }
        self.capturing.store(false, Ordering::Release);
    }

    /// Saves the statistics now (`persistState`); nothing to do before the first capture.
    pub async fn persist_state(&self) -> StorageResult<()> {
        let state = self.persistence.lock().clone();
        match state {
            Some(state) => state.persist_state().await,
            None => Ok(()),
        }
    }

    /// Deletes the saved record (`resetStore`). Fails while capturing.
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

    /// The key the statistics are saved under.
    pub fn persist_state_key(&self) -> String {
        format!("CRAWLEE_CRAWLER_STATISTICS_{}", self.id)
    }

    /// How often a crawler using these statistics logs them (`logIntervalSecs`, 60 s).
    pub fn with_log_interval(mut self, interval: Duration) -> Self {
        self.log_interval = interval;
        self
    }

    pub fn log_interval(&self) -> Duration {
        self.log_interval
    }

    /// The message the statistics are logged with (`logMessage`): `"Statistics"`, and
    /// `"<crawler> request statistics:"` for the crawler's own.
    pub fn with_log_message(mut self, message: impl Into<String>) -> Self {
        self.log_message = message.into();
        self
    }

    pub fn log_message(&self) -> &str {
        &self.log_message
    }

    /// Save the page of the first occurrence of each error, as HTML in the default key-value store
    /// (`saveErrorSnapshots`, `ErrorSnapshotter`). The pages of HTTP crawlers that responded with
    /// HTML or XML are saved; their public URLs are `firstErrorHtmlUrl` of the groups of the
    /// error trackers.
    pub fn with_save_error_snapshots(mut self, save: bool) -> Self {
        let options = ErrorTrackerOptions { save_error_snapshots: save, ..ErrorTrackerOptions::default() };
        self.error_tracker = ErrorTracker::new(options);
        self.error_tracker_retry = ErrorTracker::new(options);
        self
    }

    pub fn save_error_snapshots(&self) -> bool {
        self.error_tracker.options().save_error_snapshots
    }

    /// The errors of requests that failed for good (`errorTracker`).
    pub fn error_tracker(&self) -> &ErrorTracker {
        &self.error_tracker
    }

    /// The errors of attempts that were retried (`errorTrackerRetry`).
    pub fn error_tracker_retry(&self) -> &ErrorTracker {
        &self.error_tracker_retry
    }

    /// Off, the statistics are neither restored nor saved (`persistenceOptions.enable`).
    pub fn with_persistence_enabled(mut self, enabled: bool) -> Self {
        self.persistence_enabled = enabled;
        self
    }

    pub fn persistence_enabled(&self) -> bool {
        self.persistence_enabled
    }

    /// The key-value store the statistics are saved to (`keyValueStore`), the default one of the
    /// crawler's services unless set.
    pub fn with_key_value_store(mut self, store: KeyValueStore) -> Self {
        self.key_value_store = Some(store);
        self
    }

    pub fn key_value_store(&self) -> Option<&KeyValueStore> {
        self.key_value_store.as_ref()
    }

    /// Tracks custom fields alongside the built-in ones (`stateExtension`): the fields of `T`,
    /// starting from their default (see [`StateExtensionOptions`]). They are saved in the same
    /// record, restored with the rest (from the whole record) and reset with the rest. Read and
    /// change them with [`state_extension`](Self::state_extension).
    ///
    /// ```
    /// use crawlee_basic::statistics::{StateExtensionOptions, Statistics};
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Default, Serialize, Deserialize)]
    /// #[serde(default, rename_all = "camelCase")]
    /// struct Products {
    ///     products_found: u64,
    /// }
    ///
    /// let statistics = Statistics::with_id("shop").with_state_extension(StateExtensionOptions::<Products>::new());
    /// statistics.state_extension::<Products>().unwrap().products_found += 1;
    /// ```
    ///
    /// # Panics
    ///
    /// If the default fields cannot be derived or serialized to an object, or one of them has the
    /// name of a built-in one, as Crawlee for JS throws.
    pub fn with_state_extension<T>(mut self, options: StateExtensionOptions<T>) -> Self
    where
        T: Serialize + DeserializeOwned + Send + 'static,
    {
        let serialize = options.serialize.unwrap_or_else(|| {
            Arc::new(|value: &T| match serde_json::to_value(value)? {
                Value::Object(fields) => Ok(fields),
                _ => Err("The custom statistics fields must serialize to an object".into()),
            })
        });
        let deserialize =
            options.deserialize.unwrap_or_else(|| Arc::new(|record: Value| Ok(serde_json::from_value(record)?)));
        let default = options.default_state.unwrap_or_else(|| {
            let deserialize = deserialize.clone();
            Arc::new(move || {
                deserialize(Value::Object(Map::new())).unwrap_or_else(|err| {
                    panic!(
                        "Could not derive the default values of the custom statistics fields from \
                         `stateExtension.deserialize` - give every field a default, or declare \
                         `stateExtension.defaultState` explicitly: {err}"
                    )
                })
            })
        });
        let value = default();
        let fields = serialize(&value).unwrap_or_else(|err| panic!("{err}"));
        let built_in = self.built_in_record();
        for key in fields.keys() {
            assert!(
                built_in.get(key).is_none(),
                "The custom statistics field `{key}` collides with a built-in one - it would shadow the value the \
                 crawler tracks. Rename it in `stateExtension`."
            );
        }
        self.extension = Some(Box::new(Extension { value: Mutex::new(value), default, serialize, deserialize }));
        self
    }

    /// The custom fields of [`with_state_extension`](Self::with_state_extension), locked; `None`
    /// without them, or when they are not a `T`.
    pub fn state_extension<T: 'static>(&self) -> Option<MappedMutexGuard<'_, T>> {
        let extension = self.extension.as_ref()?.as_any().downcast_ref::<Extension<T>>()?;
        Some(MutexGuard::map(extension.value.lock(), |value| value))
    }

    pub fn start(&self) {
        let now = Utc::now();
        let now_millis = now.timestamp_millis();
        let mut times = self.times.lock();
        let restored = self.restored.swap(false, Ordering::AcqRel);
        times.instance_start_millis = match (times.instance_start_millis, times.finished_at) {
            // A restored record was rebased to continue its runtime.
            (Some(start), _) if restored => Some(start),
            // Run again without a reset (statistics supplied to the crawler): the runtime goes on
            // from where the last run ended, without the time between the runs, which JS counts.
            (Some(start), Some(finished)) => Some(start + (now_millis - finished.timestamp_millis()).max(0)),
            _ => Some(now_millis),
        };
        // A restored record keeps the start of the run it belongs to.
        times.started_at.get_or_insert(now);
        times.finished_at = None;
    }

    pub fn finish(&self) {
        self.times.lock().finished_at = Some(Utc::now());
    }
    /// Marks the start of a request's attempt (`recordRequestStart`); its duration is measured
    /// from here.
    pub fn record_request_start(&self, id: &str) {
        self.requests_in_progress.lock().insert(id.to_owned(), std::time::Instant::now());
    }

    /// Counts a started request as succeeded (`recordRequestSuccess`); nothing for a request that
    /// was not started.
    pub fn record_request_success(&self, id: &str, retry_count: u32) {
        if let Some(started) = self.requests_in_progress.lock().remove(id) {
            self.record_success(started.elapsed(), retry_count);
        }
    }

    /// Counts a started request as failed (`recordRequestFailure`); nothing for a request that was
    /// not started.
    pub fn record_request_failure(&self, id: &str, retry_count: u32) {
        if let Some(started) = self.requests_in_progress.lock().remove(id) {
            self.record_failure(started.elapsed(), retry_count);
        }
    }

    /// Forgets a started request without counting it (`discardRequestRecord`), such as one that
    /// was skipped.
    pub fn discard_request_record(&self, id: &str) {
        self.requests_in_progress.lock().remove(id);
    }

    pub fn record_success(&self, duration: Duration, retry_count: u32) {
        self.succeeded.fetch_add(1, Ordering::Relaxed);
        let ms = millis(duration);
        self.succeeded_millis.fetch_add(ms, Ordering::Relaxed);
        // Only successes count toward the shortest and longest durations, as in JS.
        self.min_millis.fetch_min(ms, Ordering::Relaxed);
        self.max_millis.fetch_max(ms, Ordering::Relaxed);
        self.record_retries(retry_count);
    }

    pub fn record_failure(&self, duration: Duration, retry_count: u32) {
        self.failed.fetch_add(1, Ordering::Relaxed);
        self.failed_millis.fetch_add(millis(duration), Ordering::Relaxed);
        self.record_retries(retry_count);
    }

    pub fn record_status_code(&self, status: u16) {
        *self.detail.lock().status_codes.entry(status).or_default() += 1;
    }

    /// Registers a retry as it happens (`registerRetry`): the request moves from the bucket of its
    /// previous retry count to the bucket of the new one, so a crawl still running reports its
    /// retries. The first retry of a request counts it in `requests_retries`.
    pub fn register_retry(&self, retry_count: u32) {
        if retry_count == 1 {
            self.retries.fetch_add(1, Ordering::Relaxed);
        }
        let mut detail = self.detail.lock();
        let index = retry_count as usize;
        if detail.retry_histogram.len() <= index {
            detail.retry_histogram.resize(index + 1, 0);
        }
        detail.retry_histogram[index] += 1;
        if index > 1 && detail.retry_histogram[index - 1] > 0 {
            detail.retry_histogram[index - 1] -= 1;
        }
    }

    /// Records the retries of a finished request. A request that retried was counted as it did
    /// (see [`register_retry`](Self::register_retry)); one that was not, such as a request
    /// restored from a saved state, is counted here.
    fn record_retries(&self, retry_count: u32) {
        let mut detail = self.detail.lock();
        let index = retry_count as usize;
        if detail.retry_histogram.len() <= index {
            detail.retry_histogram.resize(index + 1, 0);
        }
        if index == 0 {
            detail.retry_histogram[0] += 1;
        } else if detail.retry_histogram[index] == 0 {
            detail.retry_histogram[index] += 1;
            self.retries.fetch_add(u64::from(retry_count), Ordering::Relaxed);
        }
    }

    pub fn requests_succeeded(&self) -> u64 {
        self.succeeded.load(Ordering::Relaxed)
    }

    pub fn requests_failed(&self) -> u64 {
        self.failed.load(Ordering::Relaxed)
    }

    /// Requests that succeeded or failed; skipped ones are not counted (`handledRequestsCount`).
    pub fn requests_handled(&self) -> u64 {
        self.requests_succeeded() + self.requests_failed()
    }

    /// Runtime so far: until `finish()`, or until now while running. It spans every run of a
    /// resumed crawl.
    fn runtime_millis(&self) -> u64 {
        let times = self.times.lock();
        let Some(start) = times.instance_start_millis else {
            return 0;
        };
        let end = times.finished_at.unwrap_or_else(Utc::now).timestamp_millis();
        u64::try_from(end - start).unwrap_or(0)
    }

    /// The statistics so far (`state`), with the rates and the runtime of
    /// [`calculate`](Self::calculate).
    pub fn state(&self) -> StatisticState {
        let calculated = self.calculate();
        let detail = self.detail.lock();
        let times = self.times.lock();
        StatisticState {
            requests_succeeded: self.requests_succeeded(),
            requests_failed: self.requests_failed(),
            requests_retries: self.retries.load(Ordering::Relaxed),
            requests_failed_per_minute: calculated.requests_failed_per_minute,
            requests_succeeded_per_minute: calculated.requests_succeeded_per_minute,
            request_min_duration_millis: match self.min_millis.load(Ordering::Relaxed) {
                u64::MAX => None,
                min => Some(min),
            },
            request_max_duration_millis: self.max_millis.load(Ordering::Relaxed),
            request_total_failed_duration_millis: self.failed_millis.load(Ordering::Relaxed),
            request_total_succeeded_duration_millis: self.succeeded_millis.load(Ordering::Relaxed),
            crawler_started_at: times.started_at,
            crawler_finished_at: times.finished_at,
            crawler_runtime_millis: calculated.crawler_runtime_millis,
            stats_persisted_at: times.persisted_at,
            errors: self.error_tracker.result(),
            retry_errors: self.error_tracker_retry.result(),
            requests_with_status_code: detail.status_codes.clone(),
            request_retry_histogram: detail.retry_histogram.clone(),
            instance_start: times.instance_start_millis.and_then(DateTime::from_timestamp_millis),
        }
    }

    /// The averages, rates and totals derived from the statistics (`calculate()`).
    pub fn calculate(&self) -> CalculatedStatistics {
        let succeeded = self.requests_succeeded();
        let failed = self.requests_failed();
        let succeeded_millis = self.succeeded_millis.load(Ordering::Relaxed);
        let failed_millis = self.failed_millis.load(Ordering::Relaxed);
        let runtime_millis = self.runtime_millis();
        let minutes = runtime_millis as f64 / 60_000.0;
        // As in JS: successes per minute are rounded, failures floored.
        let per_minute = |count: u64, round: fn(f64) -> f64| {
            if minutes > 0.0 { round(count as f64 / minutes) as u64 } else { 0 }
        };
        // `Math.round(total / count) || Infinity`: `None` where JS has `Infinity`, a zero too.
        let avg = |total: u64, count: u64| {
            (count > 0).then(|| (total as f64 / count as f64).round() as u64).filter(|&avg| avg > 0)
        };
        CalculatedStatistics {
            request_avg_failed_duration_millis: avg(failed_millis, failed),
            request_avg_succeeded_duration_millis: avg(succeeded_millis, succeeded),
            requests_succeeded_per_minute: per_minute(succeeded, f64::round),
            requests_failed_per_minute: per_minute(failed, f64::floor),
            request_total_duration_millis: succeeded_millis + failed_millis,
            requests_total: succeeded + failed,
            crawler_runtime_millis: runtime_millis,
        }
    }

    /// What `run()` returns: the counts, the retry histogram and [`calculate`](Self::calculate).
    pub fn final_statistics(&self) -> FinalStatistics {
        FinalStatistics::new(
            self.requests_succeeded(),
            self.requests_failed(),
            self.retry_histogram(),
            self.calculate(),
        )
    }

    /// Requests by the number of retries they needed (`requestRetryHistogram`).
    pub fn retry_histogram(&self) -> Vec<u64> {
        self.detail.lock().retry_histogram.clone()
    }

    fn record(&self) -> StatisticsRecord {
        let state = self.state();
        let calculated = self.calculate();
        let times = self.times.lock();
        StatisticsRecord {
            requests_succeeded: state.requests_succeeded,
            requests_failed: state.requests_failed,
            requests_retries: state.requests_retries,
            requests_failed_per_minute: Some(calculated.requests_failed_per_minute),
            requests_succeeded_per_minute: Some(calculated.requests_succeeded_per_minute),
            // `null` until a request succeeded, as JS saves its `Infinity`.
            request_min_duration_millis: state.request_min_duration_millis,
            request_max_duration_millis: state.request_max_duration_millis,
            request_total_failed_duration_millis: state.request_total_failed_duration_millis,
            request_total_succeeded_duration_millis: state.request_total_succeeded_duration_millis,
            crawler_started_at: times.started_at.map(iso),
            crawler_finished_at: times.finished_at.map(iso),
            stats_persisted_at: iso(Utc::now()),
            crawler_runtime_millis: calculated.crawler_runtime_millis,
            crawler_last_start_timestamp: times.instance_start_millis.unwrap_or_else(|| Utc::now().timestamp_millis()),
            request_retry_histogram: state.request_retry_histogram.iter().map(|&count| Some(count)).collect(),
            stats_id: self.id.clone(),
            request_avg_failed_duration_millis: calculated.request_avg_failed_duration_millis,
            request_avg_succeeded_duration_millis: calculated.request_avg_succeeded_duration_millis,
            request_total_duration_millis: calculated.request_total_duration_millis,
            requests_total: calculated.requests_total,
            requests_with_status_code: state
                .requests_with_status_code
                .iter()
                .map(|(code, n)| (code.to_string(), *n))
                .collect(),
            errors: Value::Object(state.errors),
            retry_errors: Value::Object(state.retry_errors),
        }
    }
}

impl Statistics {
    fn restore_record(&self, record: Value) -> Result<(), BoxError> {
        let record: StatisticsRecord = serde_json::from_value(record)?;
        let started_at = parse_time(record.crawler_started_at.as_deref())?;
        let finished_at = parse_time(record.crawler_finished_at.as_deref())?;
        let persisted_at = DateTime::parse_from_rfc3339(&record.stats_persisted_at)?.timestamp_millis();

        self.succeeded.store(record.requests_succeeded, Ordering::Relaxed);
        self.failed.store(record.requests_failed, Ordering::Relaxed);
        self.retries.store(record.requests_retries, Ordering::Relaxed);
        self.succeeded_millis.store(record.request_total_succeeded_duration_millis, Ordering::Relaxed);
        self.failed_millis.store(record.request_total_failed_duration_millis, Ordering::Relaxed);
        self.min_millis.store(record.request_min_duration_millis.unwrap_or(u64::MAX), Ordering::Relaxed);
        self.max_millis.store(record.request_max_duration_millis, Ordering::Relaxed);
        // The status codes and the error groups start over, as in JS, which restores neither.
        *self.detail.lock() = Detail {
            retry_histogram: record.request_retry_histogram.iter().map(|count| count.unwrap_or(0)).collect(),
            status_codes: BTreeMap::new(),
        };
        self.error_tracker.reset();
        self.error_tracker_retry.reset();
        let mut times = self.times.lock();
        // Rebased so the runtime continues from where the saved run was.
        times.instance_start_millis =
            Some(Utc::now().timestamp_millis() - (persisted_at - record.crawler_last_start_timestamp));
        times.started_at = started_at;
        times.finished_at = finished_at;
        times.persisted_at = DateTime::from_timestamp_millis(persisted_at);
        self.restored.store(true, Ordering::Release);
        Ok(())
    }
}

/// What a crawler records its requests in (`IStatistics`): [`Statistics`], or an implementation of
/// one's own. The crawler calls it from its request tasks; a recorder it was given is never
/// reset by it.
#[async_trait::async_trait]
pub trait StatisticsRecorder: Send + Sync + 'static {
    /// The start of a request's attempt (`recordRequestStart`).
    fn record_request_start(&self, id: &str);
    /// A started request succeeded (`recordRequestSuccess`).
    fn record_request_success(&self, id: &str, retry_count: u32);
    /// A started request failed for good (`recordRequestFailure`).
    fn record_request_failure(&self, id: &str, retry_count: u32);
    /// A started request ended without succeeding or failing, such as a skipped one
    /// (`discardRequestRecord`).
    fn discard_request_record(&self, id: &str);
    /// A response's status code (`registerStatusCode`).
    fn register_status_code(&self, status: u16);
    /// A request is about to be retried (`registerRetry`).
    fn register_retry(&self, _retry_count: u32) {}
    /// Where the errors of requests that failed for good go (`errorTracker`). The crawler saves
    /// snapshots of their pages when its options say so.
    fn error_tracker(&self) -> &ErrorTracker;
    /// Where the errors of attempts that are retried go (`errorTrackerRetry`).
    fn error_tracker_retry(&self) -> &ErrorTracker;
    /// The statistics so far (`state`).
    fn state(&self) -> StatisticState;
    /// What is derived from them (`calculate()`).
    fn calculate(&self) -> CalculatedStatistics;
    /// Requests that succeeded or failed (`requestsSucceeded + requestsFailed` of the state), which
    /// `max_requests_per_crawl` counts against. Override it when [`state`](Self::state) is costly.
    fn requests_handled(&self) -> u64 {
        let state = self.state();
        state.requests_succeeded + state.requests_failed
    }
    /// Starts a run's capture (`startCapturing`).
    async fn start_capturing(self: Arc<Self>, services: &Services) -> anyhow::Result<()>;
    /// Ends the capture (`stopCapturing`).
    async fn stop_capturing(&self);
    /// Saves the statistics now (`persistState`), for one that saves them.
    async fn persist_state(&self) -> StorageResult<()> {
        Ok(())
    }
}

#[async_trait::async_trait]
impl StatisticsRecorder for Statistics {
    fn record_request_start(&self, id: &str) {
        Statistics::record_request_start(self, id);
    }

    fn record_request_success(&self, id: &str, retry_count: u32) {
        Statistics::record_request_success(self, id, retry_count);
    }

    fn record_request_failure(&self, id: &str, retry_count: u32) {
        Statistics::record_request_failure(self, id, retry_count);
    }

    fn discard_request_record(&self, id: &str) {
        Statistics::discard_request_record(self, id);
    }

    fn register_status_code(&self, status: u16) {
        self.record_status_code(status);
    }

    fn register_retry(&self, retry_count: u32) {
        Statistics::register_retry(self, retry_count);
    }

    fn error_tracker(&self) -> &ErrorTracker {
        &self.error_tracker
    }

    fn error_tracker_retry(&self) -> &ErrorTracker {
        &self.error_tracker_retry
    }

    fn state(&self) -> StatisticState {
        Statistics::state(self)
    }

    fn calculate(&self) -> CalculatedStatistics {
        Statistics::calculate(self)
    }

    fn requests_handled(&self) -> u64 {
        Statistics::requests_handled(self)
    }

    async fn start_capturing(self: Arc<Self>, services: &Services) -> anyhow::Result<()> {
        Statistics::start_capturing(&self, services).await
    }

    async fn stop_capturing(&self) {
        Statistics::stop_capturing(self).await;
    }

    async fn persist_state(&self) -> StorageResult<()> {
        Statistics::persist_state(self).await
    }
}

impl Statistics {
    /// The statistics as saved (`toJSON`).
    /// Fails when the custom fields do not serialize (see [`StateExtensionOptions::serialize`]).
    pub fn to_json(&self) -> Result<Value, BoxError> {
        self.to_record()
    }

    fn to_record(&self) -> Result<Value, BoxError> {
        let mut record = self.built_in_record();
        if let (Some(extension), Value::Object(record)) = (&self.extension, &mut record) {
            record.extend(extension.fields()?);
        }
        Ok(record)
    }

    /// The record of the built-in fields.
    fn built_in_record(&self) -> Value {
        serde_json::to_value(self.record()).unwrap_or_default()
    }

    /// Restores a record written by crawlee-rs or Crawlee for JS (3 or later). A record missing any
    /// field is discarded whole with a warning, starting from scratch, as statistics are
    /// bookkeeping and not worth failing a crawl over (JS `#deserializeState`). The status codes
    /// and the error groups are not restored, as in JS.
    fn restore(&self, record: Value) {
        if let Err(err) = self.restore_record(record.clone()) {
            tracing::warn!(
                persist_state_key = %self.persist_state_key(),
                "Received invalid state from Key-value store, starting the statistics from scratch: {err}"
            );
            self.reset();
            return;
        }
        if let Some(extension) = &self.extension
            && let Err(err) = extension.restore(&record)
        {
            // A corrupt custom field is no reason to throw away the crawler's.
            tracing::warn!(
                persist_state_key = %self.persist_state_key(),
                "Received invalid custom statistics fields from Key-value store, starting those from scratch: {err}"
            );
            extension.reset();
        }
    }

    /// Back to pristine values (`reset`). The saved record is left alone:
    /// [`reset_store`](Self::reset_store) deletes it.
    pub fn reset(&self) {
        for counter in [
            &self.succeeded,
            &self.failed,
            &self.retries,
            &self.succeeded_millis,
            &self.failed_millis,
            &self.max_millis,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
        self.min_millis.store(u64::MAX, Ordering::Relaxed);
        *self.detail.lock() = Detail::default();
        self.error_tracker.reset();
        self.error_tracker_retry.reset();
        *self.times.lock() = Times::default();
        self.restored.store(false, Ordering::Release);
        self.requests_in_progress.lock().clear();
        if let Some(extension) = &self.extension {
            extension.reset();
        }
    }
}

/// What `run()` returns (`FinalStatistics`): the counts, the retry histogram and what
/// [`calculate`](Statistics::calculate) derives. [`StatisticsRecorder::state`] has the rest.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FinalStatistics {
    pub requests_succeeded: u64,
    pub requests_failed: u64,
    /// Requests by the number of retries they needed.
    pub retry_histogram: Vec<u64>,
    /// `None` until a request failed (`Infinity` in JS).
    pub request_avg_failed_duration_millis: Option<u64>,
    /// `None` until a request succeeded (`Infinity` in JS).
    pub request_avg_succeeded_duration_millis: Option<u64>,
    pub requests_succeeded_per_minute: u64,
    pub requests_failed_per_minute: u64,
    pub request_total_duration_millis: u64,
    pub requests_total: u64,
    pub crawler_runtime_millis: u64,
}

impl FinalStatistics {
    /// The statistics of `run()`, from the counts, the retry histogram and the calculated ones.
    pub fn new(
        requests_succeeded: u64,
        requests_failed: u64,
        retry_histogram: Vec<u64>,
        calculated: CalculatedStatistics,
    ) -> Self {
        FinalStatistics {
            requests_succeeded,
            requests_failed,
            retry_histogram,
            request_avg_failed_duration_millis: calculated.request_avg_failed_duration_millis,
            request_avg_succeeded_duration_millis: calculated.request_avg_succeeded_duration_millis,
            requests_succeeded_per_minute: calculated.requests_succeeded_per_minute,
            requests_failed_per_minute: calculated.requests_failed_per_minute,
            request_total_duration_millis: calculated.request_total_duration_millis,
            requests_total: calculated.requests_total,
            crawler_runtime_millis: calculated.crawler_runtime_millis,
        }
    }
}

/// What [`calculate`](StatisticsRecorder::calculate) derives from the statistics
/// (`CalculatedStatistics`).
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CalculatedStatistics {
    /// `None` until a request failed (`Infinity` in JS).
    pub request_avg_failed_duration_millis: Option<u64>,
    /// `None` until a request succeeded (`Infinity` in JS).
    pub request_avg_succeeded_duration_millis: Option<u64>,
    pub requests_succeeded_per_minute: u64,
    pub requests_failed_per_minute: u64,
    pub request_total_duration_millis: u64,
    pub requests_total: u64,
    pub crawler_runtime_millis: u64,
}

/// The statistics so far (`StatisticState`), a copy.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StatisticState {
    pub requests_succeeded: u64,
    pub requests_failed: u64,
    /// Requests that needed retries.
    pub requests_retries: u64,
    pub requests_failed_per_minute: u64,
    pub requests_succeeded_per_minute: u64,
    /// `None` until a request succeeded (`Infinity` in JS).
    pub request_min_duration_millis: Option<u64>,
    pub request_max_duration_millis: u64,
    pub request_total_failed_duration_millis: u64,
    pub request_total_succeeded_duration_millis: u64,
    pub crawler_started_at: Option<DateTime<Utc>>,
    pub crawler_finished_at: Option<DateTime<Utc>>,
    pub crawler_runtime_millis: u64,
    /// When the restored record was saved.
    pub stats_persisted_at: Option<DateTime<Utc>>,
    /// The groups of the [`error_tracker`](StatisticsRecorder::error_tracker).
    pub errors: Map<String, Value>,
    /// The groups of the [`error_tracker_retry`](StatisticsRecorder::error_tracker_retry).
    pub retry_errors: Map<String, Value>,
    pub requests_with_status_code: BTreeMap<u16, u64>,
    /// Requests by the number of retries they needed.
    pub request_retry_histogram: Vec<u64>,
    /// When the runtime is counted from: a resumed crawl moves it back by the runtime of the
    /// runs before.
    pub instance_start: Option<DateTime<Utc>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statistics_number_themselves() {
        let (first, second) = (Statistics::new(), Statistics::new());
        assert_ne!(first.id(), second.id());
        assert_eq!(second.persist_state_key(), format!("CRAWLEE_CRAWLER_STATISTICS_{}", second.id()));
    }
    use serde_json::json;

    #[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
    #[serde(default, rename_all = "camelCase")]
    struct Products {
        products_found: u64,
        last_category: Option<String>,
    }

    #[test]
    fn custom_fields_are_saved_restored_and_reset_with_the_rest() {
        let stats = Statistics::with_id("x").with_state_extension(StateExtensionOptions::<Products>::new());
        stats.record_success(Duration::from_millis(5), 0);
        {
            let mut products = stats.state_extension::<Products>().unwrap();
            products.products_found = 3;
            products.last_category = Some("tea".into());
        }
        assert!(stats.state_extension::<u32>().is_none(), "another type");
        let record = stats.to_record().unwrap();
        assert_eq!(record["productsFound"], 3);
        assert_eq!(record["lastCategory"], "tea");
        assert_eq!(record["requestsSucceeded"], 1);

        let restored = Statistics::with_id("x").with_state_extension(StateExtensionOptions::<Products>::new());
        restored.restore(record.clone());
        assert_eq!(restored.requests_succeeded(), 1);
        assert_eq!(
            *restored.state_extension::<Products>().unwrap(),
            Products { products_found: 3, last_category: Some("tea".into()) }
        );

        // Invalid custom fields cost only themselves.
        let mut corrupt = record;
        corrupt["productsFound"] = serde_json::json!("many");
        let restored = Statistics::with_id("x").with_state_extension(
            StateExtensionOptions::new().default_state(|| Products { products_found: 7, ..Default::default() }),
        );
        restored.restore(corrupt);
        assert_eq!(restored.requests_succeeded(), 1);
        assert_eq!(restored.state_extension::<Products>().unwrap().products_found, 7);

        restored.state_extension::<Products>().unwrap().products_found = 9;
        restored.reset();
        assert_eq!(restored.state_extension::<Products>().unwrap().products_found, 7);
    }

    #[test]
    #[should_panic(expected = "The custom statistics field `requestsFailed` collides with a built-in one")]
    fn custom_fields_may_not_shadow_built_in_ones() {
        #[derive(Serialize, Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Clash {
            requests_failed: u64,
        }
        let _ = Statistics::new()
            .with_state_extension(StateExtensionOptions::new().default_state(|| Clash { requests_failed: 0 }));
    }

    /// An error created at one place, so that errors of the same message are of the same stack
    /// group whether backtraces are captured or not.
    fn error(message: &str) -> anyhow::Error {
        anyhow::anyhow!("{message}")
    }

    /// The messages of the groups of a tracker, with their counts.
    fn groups(tracker: &ErrorTracker) -> Vec<(u64, String)> {
        let groups = tracker.most_popular_errors(usize::MAX);
        groups.into_iter().map(|(count, path)| (count, path.last().unwrap().clone())).collect()
    }

    #[test]
    fn error_groups_are_saved_as_the_tree_of_js_and_not_restored() {
        let stats = Statistics::with_id("x").with_save_error_snapshots(true);
        let group = stats.error_tracker().add_first(&error("Price not found")).unwrap();
        assert!(stats.error_tracker().add_first(&error("Price not found")).is_none());
        stats.error_tracker().set_first_error_snapshot(&group, "file:///snap.html".into());
        stats.error_tracker_retry().add(&error("timeout 5"));
        stats.record_status_code(200);
        let record = stats.to_record().unwrap();
        let leaf = group.iter().fold(&record["errors"], |tree, key| &tree[key]);
        assert_eq!(leaf, &json!({ "count": 2, "firstErrorHtmlUrl": "file:///snap.html" }));
        assert_eq!(record["retryErrors"], Value::Object(stats.error_tracker_retry().result()));

        // As in JS, the groups and the status codes start over.
        let restored = Statistics::with_id("x");
        restored.error_tracker().add(&error("before restoring"));
        restored.restore(record);
        let state = restored.state();
        assert!(state.errors.is_empty() && state.retry_errors.is_empty());
        assert!(state.requests_with_status_code.is_empty());
        assert_eq!(restored.error_tracker().total(), 0);
    }

    #[test]
    fn options_have_the_defaults_of_crawlee() {
        let stats = Statistics::new();
        assert_eq!(stats.log_interval(), Duration::from_secs(60));
        assert_eq!(stats.log_message(), "Statistics");
        assert!(stats.persistence_enabled());
        assert!(stats.key_value_store().is_none(), "the default one of the crawler's services");
    }

    #[test]
    fn counts_and_groups() {
        let stats = Statistics::new();
        stats.start();
        stats.record_success(Duration::from_millis(100), 0);
        stats.record_success(Duration::from_millis(300), 2);
        stats.record_failure(Duration::from_millis(500), 3);
        stats.error_tracker().add(&error("timed out after 1234 ms"));
        stats.error_tracker().add(&error("timed out after 99 ms"));
        stats.record_status_code(404);
        stats.finish();

        let state = stats.state();
        let calculated = stats.calculate();
        assert_eq!(state.requests_succeeded, 2);
        assert_eq!(calculated.requests_total, 3);
        assert_eq!(calculated.request_avg_succeeded_duration_millis, Some(200));
        // As in JS, only successes count toward the shortest and longest durations.
        assert_eq!(state.request_min_duration_millis, Some(100));
        assert_eq!(state.request_max_duration_millis, 300);
        assert_eq!(state.request_retry_histogram, vec![1, 0, 1, 1]);
        assert_eq!(groups(stats.error_tracker()), [(2, "timed out after _ ms".to_owned())]);
        assert_eq!(state.requests_with_status_code.get(&404), Some(&1));

        let final_statistics = stats.final_statistics();
        assert_eq!((final_statistics.requests_succeeded, final_statistics.requests_failed), (2, 1));
        assert_eq!(final_statistics.request_avg_failed_duration_millis, Some(500));
        assert_eq!(final_statistics.retry_histogram, vec![1, 0, 1, 1]);
    }

    #[test]
    fn retries_are_registered_as_they_happen() {
        let stats = Statistics::with_id("0");
        stats.start();
        stats.register_retry(1);
        let retries = |stats: &Statistics| (stats.state().requests_retries, stats.retry_histogram());
        assert_eq!(retries(&stats), (1, vec![0, 1]));
        stats.register_retry(2);
        assert_eq!(retries(&stats), (1, vec![0, 0, 1]));
        // Finishing a request that was registered changes nothing more.
        stats.record_success(Duration::from_millis(10), 2);
        assert_eq!(retries(&stats), (1, vec![0, 0, 1]));
        stats.record_success(Duration::from_millis(10), 0);
        assert_eq!(stats.retry_histogram(), vec![1, 0, 1]);
    }

    #[test]
    fn record_has_the_js_shape_and_round_trips() {
        let stats = Statistics::with_id("7");
        stats.start();
        stats.record_success(Duration::from_millis(100), 0);
        stats.record_failure(Duration::from_millis(50), 2);
        stats.record_status_code(200);

        let record = stats.to_record().unwrap();
        let keys: Vec<&str> = record.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(
            keys,
            [
                "requestsSucceeded",
                "requestsFailed",
                "requestsRetries",
                "requestsFailedPerMinute",
                "requestsSucceededPerMinute",
                "requestMinDurationMillis",
                "requestMaxDurationMillis",
                "requestTotalFailedDurationMillis",
                "requestTotalSucceededDurationMillis",
                "crawlerStartedAt",
                "crawlerFinishedAt",
                "statsPersistedAt",
                "crawlerRuntimeMillis",
                "crawlerLastStartTimestamp",
                "requestRetryHistogram",
                "statsId",
                "requestAvgFailedDurationMillis",
                "requestAvgSucceededDurationMillis",
                "requestTotalDurationMillis",
                "requestsTotal",
                "requestsWithStatusCode",
                "errors",
                "retryErrors",
            ]
        );
        assert_eq!(record["statsId"], "7");
        assert_eq!(record["requestRetryHistogram"], serde_json::json!([1, 0, 1]));
        assert_eq!(record["requestsWithStatusCode"], serde_json::json!({ "200": 1 }));
        assert!(record["crawlerFinishedAt"].is_null());

        let restored = Statistics::with_id("7");
        restored.restore(record);
        restored.start();
        let state = restored.state();
        // The retried request was not registered as it retried, so its 2 retries are added at the end.
        assert_eq!((state.requests_succeeded, state.requests_failed, state.requests_retries), (1, 1, 2));
        assert_eq!(state.request_min_duration_millis, Some(100), "from the success only");
        assert!(state.stats_persisted_at.is_some());

        // Failures alone set no shortest duration: JS saves its `Infinity` as `null`.
        let failed_only = Statistics::new();
        failed_only.record_failure(Duration::from_millis(50), 0);
        let record = failed_only.to_record().unwrap();
        assert!(record["requestMinDurationMillis"].is_null());
        assert_eq!(record["requestMaxDurationMillis"], 0);

        // A record missing a field is not ours: discarded whole, starting from scratch rather than
        // failing the crawl.
        let mut broken = stats.to_record().unwrap();
        broken.as_object_mut().unwrap().remove("requestsTotal");
        let fresh = Statistics::new();
        fresh.restore(broken);
        assert_eq!(fresh.state().requests_succeeded, 0);
    }

    /// A record saved by Crawlee for JS 3 (`Statistics.toJSON`), which says "finished" for
    /// "succeeded" and has a numeric `statsId`, does not match the record of JS 4.
    #[test]
    fn a_record_of_crawlee_for_js_3_is_not_restored() {
        let record = serde_json::json!({
            "requestsFinished": 5,
            "requestsFailed": 2,
            "requestsRetries": 1,
            "requestsFailedPerMinute": 0,
            "requestsFinishedPerMinute": 3,
            "requestMinDurationMillis": 40,
            "requestMaxDurationMillis": 900,
            "requestTotalFailedDurationMillis": 300,
            "requestTotalFinishedDurationMillis": 1500,
            "crawlerStartedAt": "2024-05-01T10:00:00.000Z",
            "crawlerFinishedAt": null,
            "statsPersistedAt": "2024-05-01T10:01:00.000Z",
            "crawlerRuntimeMillis": 60000,
            "crawlerLastStartTimestamp": 1_714_557_600_000_i64,
            "requestRetryHistogram": [6, 1],
            "statsId": 0,
            "requestAvgFailedDurationMillis": 150,
            "requestAvgFinishedDurationMillis": 300,
            "requestTotalDurationMillis": 1800,
            "requestsTotal": 7,
            "requestsWithStatusCode": { "200": 5, "404": 2 },
            "errors": { "file:///main.js:10:5": { "Error": { "boom": { "count": 2 } } } },
            "retryErrors": {},
        });
        let stats = Statistics::with_id("0");
        stats.restore(record);
        let state = stats.state();
        assert_eq!((state.requests_succeeded, state.requests_failed, state.requests_retries), (0, 0, 0));
    }

    #[test]
    fn a_reset_forgets_the_requests_in_progress() {
        let statistics = Statistics::new();
        statistics.record_request_start("a");
        statistics.reset();
        statistics.record_request_success("a", 0);
        assert_eq!(statistics.state().requests_succeeded, 0);
    }

    #[test]
    fn a_second_run_continues_the_runtime_without_the_time_between_runs() {
        let statistics = Statistics::new();
        let now = Utc::now().timestamp_millis();
        {
            let mut times = statistics.times.lock();
            // A first run of 5 s that ended an hour ago.
            times.instance_start_millis = Some(now - 3_605_000);
            times.finished_at = DateTime::from_timestamp_millis(now - 3_600_000);
        }
        statistics.start();
        let runtime = statistics.runtime_millis();
        assert!((5_000..6_000).contains(&runtime), "{runtime}");
        statistics.reset();
        statistics.start();
        assert!(statistics.runtime_millis() < 1_000);
    }

    /// `stateExtension` with its own conversions, as in JS: here the count is saved as a string,
    /// and the defaults are what `deserialize` makes of an empty record.
    #[test]
    fn state_extension_conversions() {
        #[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
        struct Pages {
            pages: u64,
        }
        let options = || {
            StateExtensionOptions::<Pages>::new()
                .serialize(|value| {
                    let mut fields = Map::new();
                    fields.insert("pages".into(), Value::String(value.pages.to_string()));
                    Ok(fields)
                })
                .deserialize(|record| {
                    let pages = match record.get("pages") {
                        Some(pages) => pages.as_str().ok_or("not a string")?.parse()?,
                        None => 1,
                    };
                    Ok(Pages { pages })
                })
        };
        let stats = Statistics::with_id("x").with_state_extension(options());
        assert_eq!(stats.state_extension::<Pages>().unwrap().pages, 1, "derived from an empty record");
        stats.state_extension::<Pages>().unwrap().pages = 5;
        let record = stats.to_json().unwrap();
        assert_eq!(record["pages"], "5");

        let restored = Statistics::with_id("x").with_state_extension(options());
        restored.restore(record);
        assert_eq!(*restored.state_extension::<Pages>().unwrap(), Pages { pages: 5 });
    }

    #[test]
    fn empty_record_uses_nulls_for_infinity() {
        let record = Statistics::new().to_record().unwrap();
        assert!(record["requestMinDurationMillis"].is_null());
        assert!(record["requestAvgSucceededDurationMillis"].is_null());
        assert!(record["crawlerStartedAt"].is_null());
    }
}
