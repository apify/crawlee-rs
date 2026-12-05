//! Load signals: each keeps a short history of snapshots saying whether one resource was
//! overloaded at that moment. Ported from `load_signal.ts` and the four built-in signals of
//! Crawlee for JS.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use tokio::task::JoinHandle;

use crawlee_core::recoverable_state::BoxError;
use crawlee_core::{Event, EventKind, EventManager, Services, SystemInfo};

/// Whether a resource was overloaded at `created_at`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LoadSnapshot {
    pub created_at: DateTime<Utc>,
    pub is_overloaded: bool,
}

/// What a [`SnapshotStore`] keeps: a [`LoadSnapshot`], or a signal's own snapshot that adds its
/// measurement to one (`T extends LoadSnapshot` in JS).
pub trait Snapshot: Clone + Send + 'static {
    fn load(&self) -> LoadSnapshot;
}

impl Snapshot for LoadSnapshot {
    fn load(&self) -> LoadSnapshot {
        *self
    }
}

/// A snapshot of [`MemoryLoadSignal`] (`MemorySnapshot`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MemorySnapshot {
    pub load: LoadSnapshot,
    /// The memory in use, when the `SystemInfo` event had it.
    pub used_bytes: Option<u64>,
}

/// A snapshot of [`CpuLoadSignal`] (`CpuSnapshot`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CpuSnapshot {
    pub load: LoadSnapshot,
    /// `Math.ceil(cpuCurrentUsage / 100)`, as in JS.
    pub used_ratio: f64,
}

/// A snapshot of [`EventLoopLoadSignal`] (`EventLoopSnapshot`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct EventLoopSnapshot {
    pub load: LoadSnapshot,
    /// How much later than `max_blocked` the snapshot came (`exceededMillis`).
    pub exceeded: Duration,
}

/// A snapshot of [`StorageBackendLoadSignal`] (`StorageBackendSnapshot`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct StorageBackendSnapshot {
    pub load: LoadSnapshot,
    /// The rate-limit errors the backend had counted by then (`rateLimitErrorCount`).
    pub rate_limit_error_count: u64,
}

macro_rules! snapshot {
    ($($name:ident),*) => {
        $(impl Snapshot for $name {
            fn load(&self) -> LoadSnapshot {
                self.load
            }
        })*
    };
}
snapshot!(MemorySnapshot, CpuSnapshot, EventLoopSnapshot, StorageBackendSnapshot);

/// How loaded a resource was over a time window.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LoadSignalInfo {
    pub is_overloaded: bool,
    /// The share of overloaded time above which the resource counts as overloaded.
    pub limit_ratio: f64,
    /// The share of overloaded time in the window, rounded to 3 decimals.
    pub actual_ratio: f64,
    /// [`LoadSignal::gates_task_start`] of the signal. When `false`, the signal only steers
    /// scaling: its overload does not count in the
    /// [current status](super::ConcurrencySystem::current_status). [`evaluate_sample`] sets `true`.
    pub gates_task_start: bool,
}

impl Default for LoadSignalInfo {
    fn default() -> Self {
        LoadSignalInfo { is_overloaded: false, limit_ratio: 0.0, actual_ratio: 0.0, gates_task_start: true }
    }
}

/// What a load signal is told when its concurrency system starts (`LoadSignalStartContext`).
#[derive(Clone, Copy)]
pub struct LoadSignalStartContext<'a> {
    /// Where the system runs: its event manager, configuration and storage.
    pub services: &'a Services,
    /// The longest window the signal will be sampled over (`maxSampleWindowMillis`); older
    /// snapshots can be dropped.
    pub max_sample_window: Duration,
}

/// A source of [`LoadSnapshot`]s. The built-in ones measure memory, CPU, runtime responsiveness
/// and storage rate limiting; custom ones can be added through
/// [`LoadSignalsOptions::custom`](super::LoadSignalsOptions::custom).
pub trait LoadSignal: Send + Sync + 'static {
    /// Unique among the signals of one concurrency system.
    fn name(&self) -> &str;
    /// Overloaded when more than this share of the sampled time was overloaded.
    fn overloaded_ratio(&self) -> f64;
    /// Starts collecting snapshots (`start(ctx)`). A signal that cannot start fails the start of
    /// its concurrency system.
    fn start(&self, context: &LoadSignalStartContext<'_>) -> Result<(), BoxError>;
    fn stop(&self);
    /// Snapshots of the last `duration` before the newest one (all of them for `None`), oldest first.
    fn sample(&self, duration: Option<Duration>) -> Vec<LoadSnapshot>;
    /// Whether this signal can hold back the start of a request. Defaults to `true`, as every
    /// signal in Crawlee for JS.
    ///
    /// - `true`: the signal counts in both decisions. A request starts only if the signal was
    ///   idle over the current window (`current_history`, 20 s), and autoscaling scales down when
    ///   it was overloaded over the historical window (`snapshot_history`, 30 s).
    /// - `false`: the signal only steers scaling. It counts in the historical status, but not in
    ///   the current one, so its overload never stops a request from starting. Use it for
    ///   signals that are only meaningful over the longer window, such as one that flags
    ///   overload when added concurrency stops adding throughput; gating starts on such a signal
    ///   makes the crawl stop and go.
    ///
    /// Not in Crawlee for JS, where every signal gates request starts.
    fn gates_task_start(&self) -> bool {
        true
    }
}

/// Snapshots of one signal, pruned to the longest sample window.
#[derive(Debug)]
pub struct SnapshotStore<T = LoadSnapshot> {
    snapshots: VecDeque<T>,
    history: Option<Duration>,
}

impl<T> Default for SnapshotStore<T> {
    fn default() -> Self {
        SnapshotStore { snapshots: VecDeque::new(), history: None }
    }
}

impl<T: Snapshot> SnapshotStore<T> {
    /// Keeps the snapshots within `window` of the newest (`useSampleWindow`); until called,
    /// nothing is pruned.
    pub fn use_sample_window(&mut self, window: Duration) {
        self.history = Some(window);
    }

    /// Adds `snapshot`, pruning those older than the window before its creation time.
    pub fn push(&mut self, snapshot: T) {
        let now = snapshot.load().created_at;
        self.push_at(snapshot, now);
    }

    /// Adds `snapshot`, pruning those older than the window before `now` (`push(snapshot, now)`).
    pub fn push_at(&mut self, snapshot: T, now: DateTime<Utc>) {
        if let Some(history) = self.history {
            let limit = chrono::Duration::from_std(history).unwrap_or(chrono::Duration::MAX);
            while self.snapshots.front().is_some_and(|oldest| now - oldest.load().created_at > limit) {
                self.snapshots.pop_front();
            }
        }
        self.snapshots.push_back(snapshot);
    }

    /// Snapshots within `duration` of the newest one (`getSample`); the window is relative to
    /// the newest snapshot, not to now. All of them without a duration.
    pub fn sample(&self, duration: Option<Duration>) -> Vec<T> {
        let Some(duration) = duration.filter(|duration| !duration.is_zero()) else {
            return self.snapshots.iter().cloned().collect();
        };
        let Some(latest) = self.snapshots.back().map(|latest| latest.load().created_at) else {
            return Vec::new();
        };
        let limit = chrono::Duration::from_std(duration).unwrap_or(chrono::Duration::MAX);
        let start = self.snapshots.iter().rposition(|s| latest - s.load().created_at > limit).map_or(0, |i| i + 1);
        self.snapshots.range(start..).cloned().collect()
    }

    /// Every snapshot kept, oldest first (`getAll`).
    pub fn all(&self) -> &VecDeque<T> {
        &self.snapshots
    }

    pub fn last(&self) -> Option<&T> {
        self.snapshots.back()
    }

    /// Drops every snapshot (`clear`).
    pub fn clear(&mut self) {
        self.snapshots.clear();
    }
}

/// The base snapshots of `snapshots`, as [`LoadSignal::sample`] gives them.
fn loads<T: Snapshot>(snapshots: Vec<T>) -> Vec<LoadSnapshot> {
    snapshots.iter().map(Snapshot::load).collect()
}

/// The time-weighted share of overloaded snapshots. Each snapshot but the first weighs as much
/// as the time since the one before it; the first only anchors the timeline.
pub fn evaluate_sample(sample: &[LoadSnapshot], overloaded_ratio: f64) -> LoadSignalInfo {
    let ratio = match sample {
        [] => return LoadSignalInfo { limit_ratio: overloaded_ratio, ..LoadSignalInfo::default() },
        [only] => f64::from(u8::from(only.is_overloaded)),
        _ => {
            let (mut weighted, mut total) = (0.0, 0.0);
            for pair in sample.windows(2) {
                // Snapshots taken in the same millisecond still count.
                let weight = ((pair[1].created_at - pair[0].created_at).num_milliseconds() as f64).max(0.0);
                let weight = if weight == 0.0 { 1.0 } else { weight };
                weighted += weight * f64::from(u8::from(pair[1].is_overloaded));
                total += weight;
            }
            weighted / total
        }
    };
    LoadSignalInfo {
        is_overloaded: ratio > overloaded_ratio,
        limit_ratio: overloaded_ratio,
        actual_ratio: (ratio * 1000.0).round() / 1000.0,
        gates_task_start: true,
    }
}

/// The `SystemInfo` listener of a signal, removed on stop.
#[derive(Default)]
struct Subscription(Mutex<Option<(EventManager, crawlee_core::events::ListenerId)>>);

impl Subscription {
    fn subscribe(&self, events: &EventManager, handle: impl Fn(SystemInfo) + Send + Sync + 'static) {
        let id = events.on(EventKind::SystemInfo, move |event| {
            if let Event::SystemInfo(info) = event {
                handle(info);
            }
            async {}
        });
        if let Some((events, previous)) = self.0.lock().replace((events.clone(), id)) {
            events.off(previous);
        }
    }

    fn unsubscribe(&self) {
        if let Some((events, id)) = self.0.lock().take() {
            events.off(id);
        }
    }
}

/// A task that takes snapshots on an interval, aborted on stop.
#[derive(Default)]
struct Ticker(Mutex<Option<JoinHandle<()>>>);

impl Ticker {
    fn start(&self, interval: Duration, mut tick: impl FnMut() + Send + 'static) {
        let task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(interval.max(Duration::from_millis(1)));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                tick();
            }
        });
        if let Some(previous) = self.0.lock().replace(task) {
            previous.abort();
        }
    }

    fn stop(&self) {
        if let Some(task) = self.0.lock().take() {
            task.abort();
        }
    }
}

impl Drop for Ticker {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Clone, Copy, Debug)]
pub struct MemoryLoadSignalOptions {
    /// A snapshot is overloaded when the used memory exceeds this share of the allowed memory.
    pub max_used_ratio: f64,
    pub overloaded_ratio: f64,
}

impl Default for MemoryLoadSignalOptions {
    fn default() -> Self {
        MemoryLoadSignalOptions { max_used_ratio: 0.9, overloaded_ratio: 0.2 }
    }
}

/// Memory of this process and its children against the allowed memory:
/// [`memory_mbytes`](crawlee_core::Configuration::memory_mbytes), or
/// [`available_memory_ratio`](crawlee_core::Configuration::available_memory_ratio) of the total.
pub struct MemoryLoadSignal {
    options: MemoryLoadSignalOptions,
    store: Arc<Mutex<SnapshotStore<MemorySnapshot>>>,
    subscription: Subscription,
}

const CRITICAL_OVERLOAD_LOG_INTERVAL: chrono::Duration = chrono::Duration::seconds(10);
const RESERVE_MEMORY_RATIO: f64 = 0.5;

impl MemoryLoadSignal {
    pub fn new(options: MemoryLoadSignalOptions) -> Self {
        MemoryLoadSignal { options, store: Arc::default(), subscription: Subscription::default() }
    }
}

impl LoadSignal for MemoryLoadSignal {
    fn name(&self) -> &str {
        "memInfo"
    }

    fn overloaded_ratio(&self) -> f64 {
        self.options.overloaded_ratio
    }

    fn start(&self, context: &LoadSignalStartContext<'_>) -> Result<(), BoxError> {
        let (services, max_sample_window) = (context.services, context.max_sample_window);

        {
            let mut store = self.store.lock();
            store.use_sample_window(max_sample_window);
            store.clear();
        }
        let configuration = &services.configuration;
        let fixed_max_bytes = configuration.memory_mbytes.filter(|&mb| mb > 0).map(|mb| (mb * 1024 * 1024) as f64);
        let ratio = configuration.available_memory_ratio;
        // `!availableMemoryRatio` in JS: 0 or NaN.
        if fixed_max_bytes.is_none() && (ratio == 0.0 || ratio.is_nan()) {
            return Err("availableMemoryRatio is not set in configuration.".into());
        }
        if fixed_max_bytes.is_none() {
            tracing::debug!(
                "Setting max memory of this run to {} % of available memory. Use the CRAWLEE_MEMORY_MBYTES or \
                 CRAWLEE_AVAILABLE_MEMORY_RATIO environment variable to override it.",
                ratio * 100.0
            );
        }
        // Measured here in case `SystemInfo` comes without the total memory (memory_load_signal.ts).
        let local_total = match fixed_max_bytes {
            Some(_) => None,
            None => crawlee_core::system_info::SystemInfoSampler::new(configuration.containerized, 1.0).total_memory(),
        };
        let max_used_ratio = self.options.max_used_ratio;
        let store = self.store.clone();
        let last_warning: Mutex<Option<DateTime<Utc>>> = Mutex::new(None);
        self.subscription.subscribe(&services.events, move |info| {
            let Some(max_bytes) = fixed_max_bytes
                .or_else(|| info.mem_total_bytes.or(local_total).map(|total| ratio * total as f64))
            else {
                return;
            };
            // Without the used memory, JS compares `undefined`: never overloaded, but still recorded.
            let used = info.mem_current_bytes.map_or(f64::NAN, |used| used as f64);
            store.lock().push(MemorySnapshot {
                load: LoadSnapshot { created_at: info.created_at, is_overloaded: used / max_bytes > max_used_ratio },
                used_bytes: info.mem_current_bytes,
            });

            let critical = max_bytes * max_used_ratio + max_bytes * (1.0 - max_used_ratio) * RESERVE_MEMORY_RATIO;
            let mut last_warning = last_warning.lock();
            let rate_limited = last_warning.is_some_and(|at| info.created_at < at + CRITICAL_OVERLOAD_LOG_INTERVAL);
            if used > critical && !rate_limited {
                let mb = |bytes: f64| (bytes / (1024.0 * 1024.0)).round();
                tracing::warn!(
                    "Memory is critically overloaded. Using {} MB of {} MB ({}%). Consider increasing available memory.",
                    mb(used),
                    mb(max_bytes),
                    (used / max_bytes * 100.0).round()
                );
                *last_warning = Some(info.created_at);
            }
        });
        Ok(())
    }

    fn stop(&self) {
        self.subscription.unsubscribe();
    }

    fn sample(&self, duration: Option<Duration>) -> Vec<LoadSnapshot> {
        loads(self.store.lock().sample(duration))
    }
}

#[derive(Clone, Copy, Debug)]
pub struct CpuLoadSignalOptions {
    /// 0.95, not Crawlee for JS's 0.4: overloaded only when the CPU was flagged nearly all of the
    /// window. The Apify platform flags a run that uses about its whole CPU share, which a run
    /// near its best throughput does most of the time, so 0.4 kept the concurrency far below it.
    pub overloaded_ratio: f64,
}

impl Default for CpuLoadSignalOptions {
    fn default() -> Self {
        CpuLoadSignalOptions { overloaded_ratio: 0.95 }
    }
}

/// CPU usage from the `SystemInfo` events: overloaded above
/// [`max_used_cpu_ratio`](crawlee_core::Configuration::max_used_cpu_ratio).
pub struct CpuLoadSignal {
    options: CpuLoadSignalOptions,
    store: Arc<Mutex<SnapshotStore<CpuSnapshot>>>,
    subscription: Subscription,
}

impl CpuLoadSignal {
    pub fn new(options: CpuLoadSignalOptions) -> Self {
        CpuLoadSignal { options, store: Arc::default(), subscription: Subscription::default() }
    }
}

impl LoadSignal for CpuLoadSignal {
    fn name(&self) -> &str {
        "cpuInfo"
    }

    fn overloaded_ratio(&self) -> f64 {
        self.options.overloaded_ratio
    }

    fn start(&self, context: &LoadSignalStartContext<'_>) -> Result<(), BoxError> {
        let (services, max_sample_window) = (context.services, context.max_sample_window);

        {
            let mut store = self.store.lock();
            store.use_sample_window(max_sample_window);
            store.clear();
        }
        let store = self.store.clone();
        self.subscription.subscribe(&services.events, move |info| {
            store.lock().push(CpuSnapshot {
                load: LoadSnapshot { created_at: info.created_at, is_overloaded: info.is_cpu_overloaded },
                used_ratio: (info.cpu_current_usage / 100.0).ceil(),
            });
        });
        Ok(())
    }

    fn stop(&self) {
        self.subscription.unsubscribe();
    }

    fn sample(&self, duration: Option<Duration>) -> Vec<LoadSnapshot> {
        loads(self.store.lock().sample(duration))
    }
}

#[derive(Clone, Copy, Debug)]
pub struct EventLoopLoadSignalOptions {
    pub snapshot_interval: Duration,
    /// A snapshot is overloaded when it comes this much later than scheduled.
    pub max_blocked: Duration,
    pub overloaded_ratio: f64,
}

impl Default for EventLoopLoadSignalOptions {
    fn default() -> Self {
        EventLoopLoadSignalOptions {
            snapshot_interval: Duration::from_millis(500),
            max_blocked: Duration::from_millis(50),
            overloaded_ratio: 0.6,
        }
    }
}

/// Responsiveness of the async runtime, the counterpart of the event loop signal of JS: a timer
/// task that fires late means the runtime's worker threads are busy (for example with CPU-heavy
/// handler code that does not yield).
pub struct EventLoopLoadSignal {
    options: EventLoopLoadSignalOptions,
    store: Arc<Mutex<SnapshotStore<EventLoopSnapshot>>>,
    ticker: Ticker,
}

impl EventLoopLoadSignal {
    pub fn new(options: EventLoopLoadSignalOptions) -> Self {
        EventLoopLoadSignal { options, store: Arc::default(), ticker: Ticker::default() }
    }
}

impl LoadSignal for EventLoopLoadSignal {
    fn name(&self) -> &str {
        "eventLoopInfo"
    }

    fn overloaded_ratio(&self) -> f64 {
        self.options.overloaded_ratio
    }

    fn start(&self, context: &LoadSignalStartContext<'_>) -> Result<(), BoxError> {
        let max_sample_window = context.max_sample_window;

        {
            let mut store = self.store.lock();
            store.use_sample_window(max_sample_window);
            store.clear();
        }
        let store = self.store.clone();
        let (interval, max_blocked) = (self.options.snapshot_interval, self.options.max_blocked);
        let mut previous: Option<tokio::time::Instant> = None;
        self.ticker.start(interval, move || {
            let now = tokio::time::Instant::now();
            let late = previous.map(|previous| now.duration_since(previous).saturating_sub(interval));
            previous = Some(now);
            store.lock().push(EventLoopSnapshot {
                load: LoadSnapshot {
                    created_at: Utc::now(),
                    is_overloaded: late.is_some_and(|late| late > max_blocked),
                },
                exceeded: late.map_or(Duration::ZERO, |late| late.saturating_sub(max_blocked)),
            });
        });
        Ok(())
    }

    fn stop(&self) {
        self.ticker.stop();
    }

    fn sample(&self, duration: Option<Duration>) -> Vec<LoadSnapshot> {
        loads(self.store.lock().sample(duration))
    }
}

#[derive(Clone, Copy, Debug)]
pub struct StorageBackendLoadSignalOptions {
    pub snapshot_interval: Duration,
    /// A snapshot is overloaded when the storage hit more rate-limit errors than this since
    /// the previous one.
    pub max_errors: u64,
    pub overloaded_ratio: f64,
}

impl Default for StorageBackendLoadSignalOptions {
    fn default() -> Self {
        StorageBackendLoadSignalOptions {
            snapshot_interval: Duration::from_secs(1),
            max_errors: 3,
            overloaded_ratio: 0.3,
        }
    }
}

/// The retry whose rate-limit errors the storage signal counts (`RATE_LIMIT_ERROR_RETRY_COUNT`).
const RATE_LIMIT_ERROR_RETRY_COUNT: usize = 2;

/// Rate-limit errors of the storage backend (from
/// [`StorageBackend::rate_limit_errors`](crawlee_core::StorageBackend::rate_limit_errors)). Local
/// storages never report any; a platform storage does.
pub struct StorageBackendLoadSignal {
    options: StorageBackendLoadSignalOptions,
    store: Arc<Mutex<SnapshotStore<StorageBackendSnapshot>>>,
    ticker: Ticker,
}

impl StorageBackendLoadSignal {
    pub fn new(options: StorageBackendLoadSignalOptions) -> Self {
        StorageBackendLoadSignal { options, store: Arc::default(), ticker: Ticker::default() }
    }
}

impl LoadSignal for StorageBackendLoadSignal {
    fn name(&self) -> &str {
        "storageBackendInfo"
    }

    fn overloaded_ratio(&self) -> f64 {
        self.options.overloaded_ratio
    }

    fn start(&self, context: &LoadSignalStartContext<'_>) -> Result<(), BoxError> {
        let (services, max_sample_window) = (context.services, context.max_sample_window);

        {
            let mut store = self.store.lock();
            store.use_sample_window(max_sample_window);
            store.clear();
        }
        let store = self.store.clone();
        let storage = services.storage.clone();
        let max_errors = self.options.max_errors;
        self.ticker.start(self.options.snapshot_interval, move || {
            // The errors of requests that failed on their third attempt, as in JS.
            let errors = storage.rate_limit_errors().get(RATE_LIMIT_ERROR_RETRY_COUNT).copied().unwrap_or(0);
            let mut store = store.lock();
            let delta = store.last().map(|previous| errors.saturating_sub(previous.rate_limit_error_count));
            store.push(StorageBackendSnapshot {
                load: LoadSnapshot {
                    created_at: Utc::now(),
                    is_overloaded: delta.is_some_and(|delta| delta > max_errors),
                },
                rate_limit_error_count: errors,
            });
        });
        Ok(())
    }

    fn stop(&self) {
        self.ticker.stop();
    }

    fn sample(&self, duration: Option<Duration>) -> Vec<LoadSnapshot> {
        loads(self.store.lock().sample(duration))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(millis: i64, is_overloaded: bool) -> LoadSnapshot {
        LoadSnapshot { created_at: DateTime::from_timestamp_millis(1_000_000 + millis).unwrap(), is_overloaded }
    }

    #[test]
    fn store_prunes_and_samples_relative_to_the_newest_snapshot() {
        let mut store = SnapshotStore::default();
        store.use_sample_window(Duration::from_secs(30));
        for second in 0..40 {
            store.push(at(second * 1000, second % 2 == 0));
        }
        assert_eq!(store.sample(None).len(), 31, "older than 30 s before the newest are pruned");
        let recent = store.sample(Some(Duration::from_secs(5)));
        assert_eq!(recent.first().unwrap().created_at, at(34_000, false).created_at);
        assert_eq!(recent.len(), 6);
    }

    #[test]
    fn evaluation_is_time_weighted() {
        assert_eq!(
            evaluate_sample(&[], 0.2),
            LoadSignalInfo { is_overloaded: false, limit_ratio: 0.2, actual_ratio: 0.0, gates_task_start: true }
        );
        assert!(evaluate_sample(&[at(0, true)], 0.2).is_overloaded);
        // The first snapshot only anchors: 1 s overloaded out of 4 s.
        let sample = [at(0, true), at(1000, true), at(4000, false)];
        let info = evaluate_sample(&sample, 0.2);
        assert_eq!(info.actual_ratio, 0.25);
        assert!(info.is_overloaded);
        assert!(!evaluate_sample(&sample, 0.3).is_overloaded);
    }

    /// Not Crawlee for JS's 0.4: overloaded only when the CPU was flagged nearly all of the window,
    /// since a run near its best throughput uses its whole CPU share most of the time.
    #[tokio::test]
    async fn the_cpu_signal_is_overloaded_only_when_flagged_nearly_all_of_the_window() {
        let services = Services::in_memory();
        let signal = CpuLoadSignal::new(CpuLoadSignalOptions::default());
        assert_eq!(signal.overloaded_ratio(), 0.95);
        signal
            .start(&LoadSignalStartContext { services: &services, max_sample_window: Duration::from_secs(60) })
            .unwrap();
        let info = |second: i64, flagged: bool| {
            Event::SystemInfo(SystemInfo {
                created_at: DateTime::from_timestamp_millis(1_000_000 + second * 1000).unwrap(),
                cpu_current_usage: if flagged { 100.0 } else { 50.0 },
                is_cpu_overloaded: flagged,
                mem_total_bytes: None,
                mem_current_bytes: None,
            })
        };
        // One event a second, as on the Apify platform: 19 of the last 20 s flagged.
        for second in 0..=20 {
            services.events.emit(info(second, second != 10));
        }
        services.events.wait_for_all_listeners_to_complete().await;
        let window = Some(Duration::from_secs(20));
        assert!(!evaluate_sample(&signal.sample(window), signal.overloaded_ratio()).is_overloaded);
        // 20 of 20.
        for second in 21..=40 {
            services.events.emit(info(second, true));
        }
        services.events.wait_for_all_listeners_to_complete().await;
        signal.stop();
        assert!(evaluate_sample(&signal.sample(window), signal.overloaded_ratio()).is_overloaded);
    }

    /// Like JS, a `SystemInfo` without the total memory (as some platforms send it) is measured
    /// against the memory this machine reports, instead of being dropped.
    #[tokio::test]
    async fn memory_without_a_total_falls_back_to_the_local_total() {
        let services = Services::in_memory();
        let signal = MemoryLoadSignal::new(MemoryLoadSignalOptions::default());
        signal
            .start(&LoadSignalStartContext { services: &services, max_sample_window: Duration::from_secs(60) })
            .unwrap();
        let info = |millis: i64, used: Option<u64>| {
            Event::SystemInfo(SystemInfo {
                created_at: DateTime::from_timestamp_millis(1_000_000 + millis).unwrap(),
                cpu_current_usage: 0.0,
                is_cpu_overloaded: false,
                mem_total_bytes: None,
                mem_current_bytes: used,
            })
        };
        services.events.emit(info(0, Some(1 << 20)));
        services.events.emit(info(1000, Some(u64::MAX / 4)));
        // Without the used memory, JS compares `undefined` (never overloaded) and still records it.
        services.events.emit(info(2000, None));
        services.events.wait_for_all_listeners_to_complete().await;
        signal.stop();

        let overloaded: Vec<bool> = signal.sample(None).iter().map(|snapshot| snapshot.is_overloaded).collect();
        assert_eq!(overloaded, [false, true, false]);
    }

    /// The memory snapshots keep the used memory, and a ratio of 0 cannot start, as in JS.
    #[tokio::test]
    async fn memory_snapshots_keep_the_used_bytes_and_a_zero_ratio_fails() {
        let services = Services::in_memory();
        let signal = MemoryLoadSignal::new(MemoryLoadSignalOptions::default());
        let context = LoadSignalStartContext { services: &services, max_sample_window: Duration::from_secs(60) };
        signal.start(&context).unwrap();
        services.events.emit(Event::SystemInfo(SystemInfo {
            created_at: Utc::now(),
            cpu_current_usage: 0.0,
            is_cpu_overloaded: false,
            mem_total_bytes: Some(1 << 30),
            mem_current_bytes: Some(1 << 20),
        }));
        services.events.wait_for_all_listeners_to_complete().await;
        signal.stop();
        assert_eq!(signal.store.lock().all().iter().map(|s| s.used_bytes).collect::<Vec<_>>(), [Some(1 << 20)]);

        let mut configuration = (*services.configuration).clone();
        configuration.available_memory_ratio = 0.0;
        let zero = Services::from_parts(configuration, services.storage.clone(), services.events.clone());
        let context = LoadSignalStartContext { services: &zero, max_sample_window: Duration::from_secs(60) };
        let error = MemoryLoadSignal::new(MemoryLoadSignalOptions::default()).start(&context).unwrap_err();
        assert_eq!(error.to_string(), "availableMemoryRatio is not set in configuration.");
    }

    #[test]
    fn stores_prune_against_the_time_given() {
        let mut store = SnapshotStore::default();
        store.use_sample_window(Duration::from_secs(1));
        store.push(at(0, false));
        store.push(at(500, true));
        store.push_at(at(600, false), at(1_200, false).created_at);
        assert_eq!(store.all().len(), 2, "the first is over 1 s before the time given");
        assert_eq!(store.last(), Some(&at(600, false)));
    }
}
