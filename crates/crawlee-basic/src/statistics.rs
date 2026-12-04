//! Crawl statistics. Field names of [`FinalStatistics`] follow `FinalStatistics` of Crawlee for JS.
//!
//! [`Statistics`] is a [`PersistedState`]: the crawler saves it under
//! `CRAWLEE_CRAWLER_STATISTICS_{id}` in the default key-value store, in the record format of
//! Crawlee for JS, and picks it up again when a crawl resumes.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use crawlee_core::Services;
use crawlee_core::errors::StorageResult;
use crawlee_core::recoverable_state::{BoxError, PersistedState, RecoverableState, WeakState};
use crawlee_core::storage::backend::StorageIdentifier;
use parking_lot::{MappedMutexGuard, Mutex, MutexGuard};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// How often the statistics are logged by default (`logIntervalSecs`).
const DEFAULT_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// Live counters, updated concurrently by request tasks.
///
/// The options of `StatisticsOptions` in Crawlee for JS are set with the `with_*` methods; give the
/// instance to a crawler with
/// [`BasicCrawlerBuilder::statistics`](crate::BasicCrawlerBuilder::statistics).
pub struct Statistics {
    id: String,
    /// Set by [`with_persist_state_key`](Self::with_persist_state_key).
    persist_state_key: Option<String>,
    log_interval: Duration,
    log_message: String,
    persistence_enabled: bool,
    key_value_store: StorageIdentifier,
    /// Custom fields (`stateExtension`).
    extension: Option<Box<dyn ExtensionState>>,
    /// `saveErrorSnapshots`.
    save_error_snapshots: bool,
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
    persistence: Mutex<Option<RecoverableState<WeakState<Statistics>>>>,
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
}

#[derive(Debug, Default)]
struct Detail {
    /// `retry_histogram[n]` = requests that finished after `n` retries.
    retry_histogram: Vec<u64>,
    status_codes: BTreeMap<u16, u64>,
    errors: BTreeMap<String, u64>,
    retry_errors: BTreeMap<String, u64>,
    /// The snapshot URLs of the first occurrence of each error group (`firstErrorHtmlUrl`).
    error_snapshots: BTreeMap<String, String>,
    retry_error_snapshots: BTreeMap<String, String>,
}

impl Default for Statistics {
    /// Statistics with the next process-wide id: `"0"` for the first one, as in JS.
    fn default() -> Self {
        static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        Statistics::with_id(NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed).to_string())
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

/// The custom fields of [`Statistics::with_state_extension`], whatever their type.
trait ExtensionState: Send + Sync {
    /// The fields, as they go into the record.
    fn fields(&self) -> Map<String, Value>;
    /// Restores the fields from the whole record.
    fn restore(&self, record: &Value) -> Result<(), BoxError>;
    fn reset(&self);
    fn as_any(&self) -> &dyn Any;
}

struct Extension<T> {
    value: Mutex<T>,
    default: Box<dyn Fn() -> T + Send + Sync>,
}

impl<T: Serialize + DeserializeOwned + Send + 'static> ExtensionState for Extension<T> {
    fn fields(&self) -> Map<String, Value> {
        match serde_json::to_value(&*self.value.lock()) {
            Ok(Value::Object(fields)) => fields,
            _ => Map::new(),
        }
    }

    fn restore(&self, record: &Value) -> Result<(), BoxError> {
        *self.value.lock() = T::deserialize(record)?;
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

/// Groups errors by their message with digits masked, so `timeout after 1234ms` and
/// `timeout after 99ms` land in the same bucket.
fn error_group(message: &str) -> String {
    let first_line = message.lines().next().unwrap_or_default();
    let mut out = String::with_capacity(first_line.len().min(200));
    let mut last_was_digit = false;
    for c in first_line.chars().take(200) {
        if c.is_ascii_digit() {
            if !last_was_digit {
                out.push('_');
            }
            last_was_digit = true;
        } else {
            out.push(c);
            last_was_digit = false;
        }
    }
    out
}

/// The error groups of the saved record: one per group, with the leaf of JS's `ErrorTracker` tree,
/// `{ count, firstErrorHtmlUrl }` (the URL only when a snapshot was saved).
fn error_groups_record(counts: &BTreeMap<String, u64>, snapshots: &BTreeMap<String, String>) -> Value {
    let groups = counts
        .iter()
        .map(|(group, count)| {
            let mut leaf = serde_json::Map::new();
            leaf.insert("count".to_owned(), Value::from(*count));
            if let Some(url) = snapshots.get(group) {
                leaf.insert("firstErrorHtmlUrl".to_owned(), Value::from(url.clone()));
            }
            (group.clone(), Value::Object(leaf))
        })
        .collect();
    Value::Object(groups)
}

/// The counts and snapshot URLs of saved error groups, written as JS leaves or, by earlier
/// versions, as plain counts. Anything else (the nested tree of JS) is dropped whole.
fn parse_error_groups(value: Value) -> (BTreeMap<String, u64>, BTreeMap<String, String>) {
    let mut counts = BTreeMap::new();
    let mut snapshots = BTreeMap::new();
    let Value::Object(groups) = value else { return Default::default() };
    for (group, leaf) in groups {
        let count = match &leaf {
            Value::Number(count) => count.as_u64(),
            Value::Object(leaf) => leaf.get("count").and_then(Value::as_u64),
            _ => None,
        };
        let Some(count) = count else { return Default::default() };
        if let Some(url) = leaf.get("firstErrorHtmlUrl").and_then(Value::as_str) {
            snapshots.insert(group.clone(), url.to_owned());
        }
        counts.insert(group, count);
    }
    (counts, snapshots)
}

/// The saved record, with the fields in the order Crawlee for JS writes them. Values that are
/// `Infinity` in JS until something finished are `null`. The record of Crawlee for JS 3 is read
/// too: it says "finished" for "succeeded", and its `statsId` is a number.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StatisticsRecord {
    #[serde(alias = "requestsFinished")]
    requests_succeeded: u64,
    requests_failed: u64,
    requests_retries: u64,
    requests_failed_per_minute: Option<u64>,
    #[serde(alias = "requestsFinishedPerMinute")]
    requests_succeeded_per_minute: Option<u64>,
    request_min_duration_millis: Option<u64>,
    request_max_duration_millis: u64,
    request_total_failed_duration_millis: u64,
    #[serde(alias = "requestTotalFinishedDurationMillis")]
    request_total_succeeded_duration_millis: u64,
    crawler_started_at: Option<String>,
    crawler_finished_at: Option<String>,
    stats_persisted_at: String,
    crawler_runtime_millis: u64,
    crawler_last_start_timestamp: i64,
    request_retry_histogram: Vec<Option<u64>>,
    #[serde(deserialize_with = "string_or_number")]
    stats_id: String,
    request_avg_failed_duration_millis: Option<u64>,
    #[serde(alias = "requestAvgFinishedDurationMillis")]
    request_avg_succeeded_duration_millis: Option<u64>,
    request_total_duration_millis: u64,
    requests_total: u64,
    requests_with_status_code: BTreeMap<String, u64>,
    errors: Value,
    retry_errors: Value,
}

/// The `statsId` of Crawlee for JS 3 is a number.
fn string_or_number<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Id {
        String(String),
        Number(serde_json::Number),
    }
    Ok(match Id::deserialize(deserializer)? {
        Id::String(id) => id,
        Id::Number(id) => id.to_string(),
    })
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
            persist_state_key: None,
            log_interval: DEFAULT_LOG_INTERVAL,
            log_message: "Statistics".to_owned(),
            persistence_enabled: true,
            key_value_store: StorageIdentifier::Default,
            extension: None,
            save_error_snapshots: false,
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

    /// Starts a run's capture (`startCapturing`): restores the saved record the first time, saves
    /// the statistics on every `PersistState` event of `services`, and marks the start. Fails
    /// while the instance is already capturing, such as for another crawler running at once,
    /// whose capture this one would orphan, as in JS.
    pub async fn start_capturing(self: &Arc<Self>, services: &Services) -> anyhow::Result<()> {
        if self.capturing.swap(true, Ordering::AcqRel) {
            anyhow::bail!("Statistics::start_capturing() was already called - this instance is already capturing.");
        }
        let state = self
            .persistence
            .lock()
            .get_or_insert_with(|| {
                RecoverableState::in_store(
                    services,
                    self.key_value_store.clone(),
                    self.persist_state_key(),
                    Arc::new(WeakState::new(self)),
                    self.persistence_enabled,
                )
            })
            .clone();
        if let Err(err) = state.initialize().await {
            self.capturing.store(false, Ordering::Release);
            return Err(err.into());
        }
        // After the load, so that a restored record keeps the start of the run it belongs to.
        self.start();
        *self.logger.lock() = Some(self.spawn_logger());
        Ok(())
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
                let stats = statistics.snapshot();
                tracing::info!(
                    request_avg_failed_duration_millis = stats.request_avg_failed_duration_millis,
                    request_avg_succeeded_duration_millis = stats.request_avg_succeeded_duration_millis,
                    requests_succeeded_per_minute = stats.requests_succeeded_per_minute,
                    requests_failed_per_minute = stats.requests_failed_per_minute,
                    request_total_duration_millis = stats.request_total_duration_millis,
                    requests_total = stats.requests_total,
                    crawler_runtime_millis = stats.crawler_runtime_millis,
                    retry_histogram = ?stats.retry_histogram,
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
            Some(state) => state.persist().await,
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

    /// Saves the statistics under `key` instead of `CRAWLEE_CRAWLER_STATISTICS_{id}`, for example
    /// under the `SDK_CRAWLER_STATISTICS_{id}` of Crawlee for JS 3. Not in Crawlee for JS 4.
    pub fn with_persist_state_key(mut self, key: impl Into<String>) -> Self {
        self.persist_state_key = Some(key.into());
        self
    }

    /// The key the statistics are saved under.
    pub fn persist_state_key(&self) -> String {
        self.persist_state_key.clone().unwrap_or_else(|| format!("CRAWLEE_CRAWLER_STATISTICS_{}", self.id))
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
    /// HTML or XML are saved; [`FinalStatistics::error_snapshots`] has their public URLs.
    pub fn with_save_error_snapshots(mut self, save: bool) -> Self {
        self.save_error_snapshots = save;
        self
    }

    pub fn save_error_snapshots(&self) -> bool {
        self.save_error_snapshots
    }

    /// Records where the snapshot of the first occurrence of an error (of a retry, with `retry`)
    /// was saved.
    pub fn set_error_snapshot(&self, retry: bool, message: &str, url: String) {
        let mut detail = self.detail.lock();
        let snapshots = if retry { &mut detail.retry_error_snapshots } else { &mut detail.error_snapshots };
        snapshots.insert(error_group(message), url);
    }

    /// Off, the statistics are neither restored nor saved (`persistenceOptions.enable`).
    pub fn with_persistence_enabled(mut self, enabled: bool) -> Self {
        self.persistence_enabled = enabled;
        self
    }

    pub fn persistence_enabled(&self) -> bool {
        self.persistence_enabled
    }

    /// The key-value store the statistics are saved to (`keyValueStore`), the default one unless
    /// set.
    pub fn with_key_value_store(mut self, store: StorageIdentifier) -> Self {
        self.key_value_store = store;
        self
    }

    pub fn key_value_store(&self) -> &StorageIdentifier {
        &self.key_value_store
    }

    /// Tracks custom fields alongside the built-in ones (`stateExtension`): the fields of `T`,
    /// starting from `default()`. They are saved in the same record, restored with the rest
    /// (from the whole record, so add `#[serde(default)]` for fields a record may lack) and reset
    /// with the rest. Read and change them with [`state_extension`](Self::state_extension).
    ///
    /// A record whose fields do not deserialize into `T` costs only the custom fields their
    /// saved values: they start from `default()`, with a warning.
    ///
    /// ```
    /// use crawlee_basic::statistics::Statistics;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Default, Serialize, Deserialize)]
    /// #[serde(default, rename_all = "camelCase")]
    /// struct Products {
    ///     products_found: u64,
    /// }
    ///
    /// let statistics = Statistics::with_id("shop").with_state_extension(Products::default);
    /// statistics.state_extension::<Products>().unwrap().products_found += 1;
    /// ```
    ///
    /// # Panics
    ///
    /// If `T` does not serialize to an object, or one of its fields has the name of a built-in
    /// one, as Crawlee for JS throws.
    pub fn with_state_extension<T>(mut self, default: impl Fn() -> T + Send + Sync + 'static) -> Self
    where
        T: Serialize + DeserializeOwned + Send + 'static,
    {
        let value = default();
        let Ok(Value::Object(fields)) = serde_json::to_value(&value) else {
            panic!("The custom statistics fields must serialize to an object");
        };
        let built_in = self.to_record();
        for key in fields.keys() {
            assert!(
                built_in.get(key).is_none(),
                "The custom statistics field `{key}` collides with a built-in one - it would shadow the value the \
                 crawler tracks. Rename it in `stateExtension`."
            );
        }
        self.extension = Some(Box::new(Extension { value: Mutex::new(value), default: Box::new(default) }));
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

    /// Records the error of an attempt that will be retried. `requests_retries` counts finished
    /// requests that needed retries instead (see [`record_success`](Self::record_success)).
    /// Counts the error of a request about to be retried. Returns whether it is the first one of
    /// its group.
    pub fn record_retry(&self, message: &str) -> bool {
        let mut detail = self.detail.lock();
        let count = detail.retry_errors.entry(error_group(message)).or_default();
        *count += 1;
        *count == 1
    }

    /// Counts the error of a request that failed for good. Returns whether it is the first one of
    /// its group.
    pub fn record_error(&self, message: &str) -> bool {
        let mut detail = self.detail.lock();
        let count = detail.errors.entry(error_group(message)).or_default();
        *count += 1;
        *count == 1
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
    /// Not `requests_finished`: Crawlee for JS 3 used that name for the successes alone.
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

    pub fn snapshot(&self) -> FinalStatistics {
        let succeeded = self.requests_succeeded();
        let failed = self.requests_failed();
        let runtime_millis = self.runtime_millis();
        let minutes = runtime_millis as f64 / 60_000.0;
        // As in JS: successes per minute are rounded, failures floored.
        let per_minute = |count: u64, round: fn(f64) -> f64| {
            if minutes > 0.0 { round(count as f64 / minutes) as u64 } else { 0 }
        };
        let avg = |total: &AtomicU64, count: u64| {
            if count > 0 { (total.load(Ordering::Relaxed) as f64 / count as f64).round() as u64 } else { 0 }
        };
        let detail = self.detail.lock();

        FinalStatistics {
            requests_succeeded: succeeded,
            requests_failed: failed,
            requests_total: succeeded + failed,
            requests_retries: self.retries.load(Ordering::Relaxed),
            request_avg_succeeded_duration_millis: avg(&self.succeeded_millis, succeeded),
            request_avg_failed_duration_millis: avg(&self.failed_millis, failed),
            request_min_duration_millis: match self.min_millis.load(Ordering::Relaxed) {
                u64::MAX => 0,
                min => min,
            },
            request_max_duration_millis: self.max_millis.load(Ordering::Relaxed),
            requests_succeeded_per_minute: per_minute(succeeded, f64::round),
            requests_failed_per_minute: per_minute(failed, f64::floor),
            request_total_duration_millis: self.succeeded_millis.load(Ordering::Relaxed)
                + self.failed_millis.load(Ordering::Relaxed),
            crawler_runtime_millis: runtime_millis,
            retry_histogram: detail.retry_histogram.clone(),
            status_codes: detail.status_codes.clone(),
            errors: detail.errors.clone(),
            retry_errors: detail.retry_errors.clone(),
            error_snapshots: detail.error_snapshots.clone(),
            retry_error_snapshots: detail.retry_error_snapshots.clone(),
        }
    }

    fn record(&self) -> StatisticsRecord {
        let stats = self.snapshot();
        let times = self.times.lock();
        let non_zero = |value: u64| (value > 0).then_some(value);
        StatisticsRecord {
            requests_succeeded: stats.requests_succeeded,
            requests_failed: stats.requests_failed,
            requests_retries: stats.requests_retries,
            requests_failed_per_minute: Some(stats.requests_failed_per_minute),
            requests_succeeded_per_minute: Some(stats.requests_succeeded_per_minute),
            // `null` until a request succeeded, as JS saves its `Infinity`.
            request_min_duration_millis: match self.min_millis.load(Ordering::Relaxed) {
                u64::MAX => None,
                min => Some(min),
            },
            request_max_duration_millis: stats.request_max_duration_millis,
            request_total_failed_duration_millis: self.failed_millis.load(Ordering::Relaxed),
            request_total_succeeded_duration_millis: self.succeeded_millis.load(Ordering::Relaxed),
            crawler_started_at: times.started_at.map(iso),
            crawler_finished_at: times.finished_at.map(iso),
            stats_persisted_at: iso(Utc::now()),
            crawler_runtime_millis: stats.crawler_runtime_millis,
            crawler_last_start_timestamp: times.instance_start_millis.unwrap_or_else(|| Utc::now().timestamp_millis()),
            request_retry_histogram: stats.retry_histogram.iter().map(|&count| Some(count)).collect(),
            stats_id: self.id.clone(),
            // JS computes `Math.round(total / count) || Infinity`, so a zero average is `null` too.
            request_avg_failed_duration_millis: non_zero(stats.request_avg_failed_duration_millis),
            request_avg_succeeded_duration_millis: non_zero(stats.request_avg_succeeded_duration_millis),
            request_total_duration_millis: stats.request_total_duration_millis,
            requests_total: stats.requests_total,
            requests_with_status_code: stats.status_codes.iter().map(|(code, n)| (code.to_string(), *n)).collect(),
            errors: error_groups_record(&stats.errors, &stats.error_snapshots),
            retry_errors: error_groups_record(&stats.retry_errors, &stats.retry_error_snapshots),
        }
    }
}

impl Statistics {
    fn restore_record(&self, record: Value) -> Result<(), BoxError> {
        let record: StatisticsRecord = serde_json::from_value(record)?;
        let started_at = parse_time(record.crawler_started_at.as_deref())?;
        let finished_at = parse_time(record.crawler_finished_at.as_deref())?;
        let persisted_at = DateTime::parse_from_rfc3339(&record.stats_persisted_at)?.timestamp_millis();
        let status_codes =
            record.requests_with_status_code.iter().filter_map(|(code, n)| Some((code.parse().ok()?, *n))).collect();

        self.succeeded.store(record.requests_succeeded, Ordering::Relaxed);
        self.failed.store(record.requests_failed, Ordering::Relaxed);
        self.retries.store(record.requests_retries, Ordering::Relaxed);
        self.succeeded_millis.store(record.request_total_succeeded_duration_millis, Ordering::Relaxed);
        self.failed_millis.store(record.request_total_failed_duration_millis, Ordering::Relaxed);
        self.min_millis.store(record.request_min_duration_millis.unwrap_or(u64::MAX), Ordering::Relaxed);
        self.max_millis.store(record.request_max_duration_millis, Ordering::Relaxed);
        let (errors, error_snapshots) = parse_error_groups(record.errors);
        let (retry_errors, retry_error_snapshots) = parse_error_groups(record.retry_errors);
        *self.detail.lock() = Detail {
            retry_histogram: record.request_retry_histogram.iter().map(|count| count.unwrap_or(0)).collect(),
            status_codes,
            errors,
            retry_errors,
            error_snapshots,
            retry_error_snapshots,
        };
        let mut times = self.times.lock();
        // Rebased so the runtime continues from where the saved run was.
        times.instance_start_millis =
            Some(Utc::now().timestamp_millis() - (persisted_at - record.crawler_last_start_timestamp));
        times.started_at = started_at;
        times.finished_at = finished_at;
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
    /// The error of a request that failed for good (`errorTracker.add`); `true` when it is the first
    /// of its group, which is when an error snapshot is taken.
    fn add_error(&self, message: &str) -> bool;
    /// The error of an attempt that will be retried (`errorTrackerRetry.add`); as
    /// [`add_error`](Self::add_error).
    fn add_retry_error(&self, message: &str) -> bool;
    /// Whether the crawler saves a snapshot of the page of an error group's first error
    /// (`saveErrorSnapshots`).
    fn save_error_snapshots(&self) -> bool {
        false
    }
    /// The public URL of an error group's snapshot.
    fn set_error_snapshot(&self, _retry: bool, _message: &str, _url: String) {}
    /// The statistics so far, with what is derived from them (`state` and `calculate()`).
    fn snapshot(&self) -> FinalStatistics;
    /// Requests that succeeded or failed.
    fn requests_handled(&self) -> u64;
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

    fn add_error(&self, message: &str) -> bool {
        self.record_error(message)
    }

    fn add_retry_error(&self, message: &str) -> bool {
        self.record_retry(message)
    }

    fn save_error_snapshots(&self) -> bool {
        Statistics::save_error_snapshots(self)
    }

    fn set_error_snapshot(&self, retry: bool, message: &str, url: String) {
        Statistics::set_error_snapshot(self, retry, message, url);
    }

    fn snapshot(&self) -> FinalStatistics {
        Statistics::snapshot(self)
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

impl PersistedState for Statistics {
    fn to_record(&self) -> Value {
        let mut record = serde_json::to_value(self.record()).unwrap_or_default();
        if let (Some(extension), Value::Object(record)) = (&self.extension, &mut record) {
            record.extend(extension.fields());
        }
        record
    }

    /// Restores a record written by crawlee-rs or Crawlee for JS (3 or later). A record missing any field is
    /// discarded whole with a warning, starting from scratch, as statistics are bookkeeping and not
    /// worth failing a crawl over (JS `#deserializeState`). Error groups are kept only if they have
    /// the flat shape crawlee-rs writes, with the leaves of JS (`{ count, firstErrorHtmlUrl }`) or
    /// the plain counts of earlier versions (JS groups errors differently).
    fn restore(&self, record: Value) -> Result<(), BoxError> {
        if let Err(err) = self.restore_record(record.clone()) {
            tracing::warn!(
                persist_state_key = %self.persist_state_key(),
                "Received invalid state from Key-value store, starting the statistics from scratch: {err}"
            );
            self.reset();
            return Ok(());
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
        Ok(())
    }

    fn reset(&self) {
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
        *self.times.lock() = Times::default();
        self.restored.store(false, Ordering::Release);
        if let Some(extension) = &self.extension {
            extension.reset();
        }
    }
}

/// Statistics returned by `run()`.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FinalStatistics {
    pub requests_succeeded: u64,
    pub requests_failed: u64,
    pub requests_total: u64,
    pub requests_retries: u64,
    pub request_avg_succeeded_duration_millis: u64,
    pub request_avg_failed_duration_millis: u64,
    pub request_min_duration_millis: u64,
    pub request_max_duration_millis: u64,
    pub requests_succeeded_per_minute: u64,
    pub requests_failed_per_minute: u64,
    pub request_total_duration_millis: u64,
    pub crawler_runtime_millis: u64,
    pub retry_histogram: Vec<u64>,
    pub status_codes: BTreeMap<u16, u64>,
    pub errors: BTreeMap<String, u64>,
    pub retry_errors: BTreeMap<String, u64>,
    /// The public URL of the snapshot of the first occurrence of each error group in `errors`, with
    /// [`Statistics::with_save_error_snapshots`] (`firstErrorHtmlUrl`).
    pub error_snapshots: BTreeMap<String, String>,
    /// The same for `retry_errors`.
    pub retry_error_snapshots: BTreeMap<String, String>,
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
        let stats = Statistics::with_id("x").with_state_extension(Products::default);
        stats.record_success(Duration::from_millis(5), 0);
        {
            let mut products = stats.state_extension::<Products>().unwrap();
            products.products_found = 3;
            products.last_category = Some("tea".into());
        }
        assert!(stats.state_extension::<u32>().is_none(), "another type");
        let record = stats.to_record();
        assert_eq!(record["productsFound"], 3);
        assert_eq!(record["lastCategory"], "tea");
        assert_eq!(record["requestsSucceeded"], 1);

        let restored = Statistics::with_id("x").with_state_extension(Products::default);
        restored.restore(record.clone()).unwrap();
        assert_eq!(restored.requests_succeeded(), 1);
        assert_eq!(
            *restored.state_extension::<Products>().unwrap(),
            Products { products_found: 3, last_category: Some("tea".into()) }
        );

        // Invalid custom fields cost only themselves.
        let mut corrupt = record;
        corrupt["productsFound"] = serde_json::json!("many");
        let restored =
            Statistics::with_id("x").with_state_extension(|| Products { products_found: 7, ..Default::default() });
        restored.restore(corrupt).unwrap();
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
        let _ = Statistics::new().with_state_extension(|| Clash { requests_failed: 0 });
    }

    #[test]
    fn error_groups_are_saved_with_the_leaves_of_js() {
        let stats = Statistics::with_id("x").with_save_error_snapshots(true);
        assert!(stats.record_error("Price not found"));
        assert!(!stats.record_error("Price not found"));
        stats.set_error_snapshot(false, "Price not found", "file:///snap.html".into());
        stats.record_retry("timeout 5");
        let record = stats.to_record();
        assert_eq!(
            record["errors"],
            json!({ "Price not found": { "count": 2, "firstErrorHtmlUrl": "file:///snap.html" } })
        );
        assert_eq!(record["retryErrors"], json!({ "timeout _": { "count": 1 } }));

        let restored = Statistics::with_id("x");
        restored.restore(record).unwrap();
        let snapshot = restored.snapshot();
        assert_eq!(snapshot.errors["Price not found"], 2);
        assert_eq!(snapshot.error_snapshots["Price not found"], "file:///snap.html");
        assert_eq!(snapshot.retry_errors["timeout _"], 1);
    }

    #[test]
    fn error_groups_of_earlier_records_are_read() {
        let stats = Statistics::with_id("x");
        stats.record_error("boom");
        let mut record = stats.to_record();
        // Earlier versions saved plain counts.
        record["errors"] = json!({ "boom": 3 });
        // Crawlee for JS saves a tree, which is dropped.
        record["retryErrors"] = json!({ "undefined": { "Error": { "at x": { "boom": { "count": 1 } } } } });
        let restored = Statistics::with_id("x");
        restored.restore(record).unwrap();
        let snapshot = restored.snapshot();
        assert_eq!(snapshot.errors["boom"], 3);
        assert!(snapshot.retry_errors.is_empty());
    }

    #[test]
    fn options_have_the_defaults_of_crawlee() {
        let stats = Statistics::new();
        assert_eq!(stats.log_interval(), Duration::from_secs(60));
        assert_eq!(stats.log_message(), "Statistics");
        assert!(stats.persistence_enabled());
        assert_eq!(stats.key_value_store(), &StorageIdentifier::Default);
    }

    #[test]
    fn counts_and_groups() {
        let stats = Statistics::new();
        stats.start();
        stats.record_success(Duration::from_millis(100), 0);
        stats.record_success(Duration::from_millis(300), 2);
        stats.record_failure(Duration::from_millis(500), 3);
        stats.record_error("timed out after 1234 ms");
        stats.record_error("timed out after 99 ms");
        stats.record_status_code(404);
        stats.finish();

        let snapshot = stats.snapshot();
        assert_eq!(snapshot.requests_succeeded, 2);
        assert_eq!(snapshot.requests_total, 3);
        assert_eq!(snapshot.request_avg_succeeded_duration_millis, 200);
        // As in JS, only successes count toward the shortest and longest durations.
        assert_eq!(snapshot.request_min_duration_millis, 100);
        assert_eq!(snapshot.request_max_duration_millis, 300);
        assert_eq!(snapshot.retry_histogram, vec![1, 0, 1, 1]);
        assert_eq!(snapshot.errors.get("timed out after _ ms"), Some(&2));
        assert_eq!(snapshot.status_codes.get(&404), Some(&1));
    }

    #[test]
    fn retries_are_registered_as_they_happen() {
        let stats = Statistics::with_id("0");
        stats.start();
        stats.register_retry(1);
        assert_eq!((stats.snapshot().requests_retries, stats.snapshot().retry_histogram), (1, vec![0, 1]));
        stats.register_retry(2);
        assert_eq!((stats.snapshot().requests_retries, stats.snapshot().retry_histogram), (1, vec![0, 0, 1]));
        // Finishing a request that was registered changes nothing more.
        stats.record_success(Duration::from_millis(10), 2);
        assert_eq!((stats.snapshot().requests_retries, stats.snapshot().retry_histogram), (1, vec![0, 0, 1]));
        stats.record_success(Duration::from_millis(10), 0);
        assert_eq!(stats.snapshot().retry_histogram, vec![1, 0, 1]);
    }

    #[test]
    fn record_has_the_js_shape_and_round_trips() {
        let stats = Statistics::with_id("7");
        stats.start();
        stats.record_success(Duration::from_millis(100), 0);
        stats.record_failure(Duration::from_millis(50), 2);
        stats.record_retry("boom 1");
        stats.record_status_code(200);

        let record = stats.to_record();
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
        restored.restore(record).unwrap();
        restored.start();
        let snapshot = restored.snapshot();
        // The retried request was not registered as it retried, so its 2 retries are added at the end.
        assert_eq!((snapshot.requests_succeeded, snapshot.requests_failed, snapshot.requests_retries), (1, 1, 2));
        assert_eq!(snapshot.request_min_duration_millis, 100, "from the success only");
        assert_eq!(snapshot.retry_errors.get("boom _"), Some(&1));

        // Failures alone set no shortest duration: JS saves its `Infinity` as `null`.
        let failed_only = Statistics::new();
        failed_only.record_failure(Duration::from_millis(50), 0);
        let record = failed_only.to_record();
        assert!(record["requestMinDurationMillis"].is_null());
        assert_eq!(record["requestMaxDurationMillis"], 0);
        assert_eq!(snapshot.status_codes.get(&200), Some(&1));

        // A record missing a field is not ours: discarded whole, starting from scratch rather than
        // failing the crawl.
        let mut broken = stats.to_record();
        broken.as_object_mut().unwrap().remove("requestsTotal");
        let fresh = Statistics::new();
        fresh.restore(broken).unwrap();
        assert_eq!(fresh.snapshot().requests_succeeded, 0);
    }

    /// A record saved by Crawlee for JS 3 (`Statistics.toJSON`), which says "finished" for
    /// "succeeded" and has a numeric `statsId`.
    #[test]
    fn restores_a_record_of_crawlee_for_js_3() {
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
        let stats = Statistics::with_id("0").with_persist_state_key("SDK_CRAWLER_STATISTICS_0");
        stats.restore(record).unwrap();
        let snapshot = stats.snapshot();
        assert_eq!((snapshot.requests_succeeded, snapshot.requests_failed, snapshot.requests_retries), (5, 2, 1));
        assert_eq!(snapshot.request_avg_succeeded_duration_millis, 300);
        assert_eq!((snapshot.request_min_duration_millis, snapshot.request_max_duration_millis), (40, 900));
        assert_eq!(snapshot.retry_histogram, [6, 1]);
        assert_eq!(snapshot.status_codes, BTreeMap::from([(200, 5), (404, 2)]));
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

    #[test]
    fn empty_record_uses_nulls_for_infinity() {
        let record = Statistics::new().to_record();
        assert!(record["requestMinDurationMillis"].is_null());
        assert!(record["requestAvgSucceededDurationMillis"].is_null());
        assert!(record["crawlerStartedAt"].is_null());
    }
}
