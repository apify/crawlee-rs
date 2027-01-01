//! Autoscaling: the [`ConcurrencySystem`] decides how many requests run at once, from the load of
//! the system. It is a port of `ConcurrencySystem`, `SystemStatus` and the load signals of Crawlee
//! for JS, with the same algorithm and the same defaults except two, for the CPU signal (below):
//!
//! - **Starting a request.** A new request may start while fewer than `desired` requests run, and
//!   only if the system was idle over the last 20 s (5 s in Crawlee for JS). The exception is below
//!   [`min_concurrency`](ConcurrencyOptions::min_concurrency), where a request may always start.
//! - **Scaling up.** Every 10 s, `desired` grows by 5 % when the system was idle over the last
//!   30 s and at least 90 % of `desired` is in use.
//! - **Scaling down.** On the same tick, `desired` shrinks by 5 % when the system was overloaded.
//! - **What "overloaded" means.** The system is overloaded when any load signal is: memory,
//!   CPU, runtime responsiveness or storage rate limits. A signal is overloaded when more than
//!   its ratio of the sampled time was.
//! - **The CPU signal** is overloaded when the CPU was flagged over 95 % of the window (40 % in
//!   Crawlee for JS). The Apify platform flags a run that uses about its whole CPU share, which a
//!   run near its best throughput does most of the time: with 0.4 over 5 s, requests started in
//!   stop-and-go and the concurrency stayed far below the best throughput.
//!
//! For a fixed concurrency, set `min_concurrency` and `max_concurrency` to the same value.

mod signals;

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::task::JoinHandle;

use crawlee_core::Services;

pub use self::signals::{
    CpuLoadSignal, CpuLoadSignalOptions, CpuSnapshot, EventLoopLoadSignal, EventLoopLoadSignalOptions,
    EventLoopSnapshot, LoadSignal, LoadSignalInfo, LoadSignalStartContext, LoadSnapshot, MemoryLoadSignal,
    MemoryLoadSignalOptions, MemorySnapshot, Snapshot, SnapshotStore, StorageBackendLoadSignal,
    StorageBackendLoadSignalOptions, StorageBackendSnapshot, evaluate_sample,
};

/// The built-in load signals (`None` switches one off) and custom ones.
#[derive(Clone)]
pub struct LoadSignalsOptions {
    pub memory: Option<MemoryLoadSignalOptions>,
    pub event_loop: Option<EventLoopLoadSignalOptions>,
    pub cpu: Option<CpuLoadSignalOptions>,
    /// `storageBackend`.
    pub storage_backend: Option<StorageBackendLoadSignalOptions>,
    pub custom: Vec<Arc<dyn LoadSignal>>,
}

impl Default for LoadSignalsOptions {
    fn default() -> Self {
        LoadSignalsOptions {
            memory: Some(MemoryLoadSignalOptions::default()),
            event_loop: Some(EventLoopLoadSignalOptions::default()),
            cpu: Some(CpuLoadSignalOptions::default()),
            storage_backend: Some(StorageBackendLoadSignalOptions::default()),
            custom: Vec::new(),
        }
    }
}

impl std::fmt::Debug for LoadSignalsOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoadSignalsOptions")
            .field("memory", &self.memory)
            .field("event_loop", &self.event_loop)
            .field("cpu", &self.cpu)
            .field("storage_backend", &self.storage_backend)
            .field("custom", &self.custom.iter().map(|signal| signal.name().to_owned()).collect::<Vec<_>>())
            .finish()
    }
}

/// Options of a [`ConcurrencySystem`], with the defaults of Crawlee for JS.
#[derive(Clone, Debug)]
pub struct ConcurrencyOptions {
    pub min_concurrency: usize,
    pub max_concurrency: usize,
    /// Where autoscaling starts. Defaults to `min_concurrency`.
    pub desired_concurrency: Option<usize>,
    /// Scale up only when at least this share of the desired concurrency is in use.
    pub desired_concurrency_ratio: f64,
    pub scale_up_step_ratio: f64,
    pub scale_down_step_ratio: f64,
    pub autoscale_interval: Duration,
    /// How often the state is logged; `None` never.
    pub logging_interval: Option<Duration>,
    /// Requests started per minute at most (`maxRequestsPerMinute`); `None` for no limit.
    pub max_tasks_per_minute: Option<u64>,
    pub load_signals: LoadSignalsOptions,
    /// The window of the scaling decisions.
    pub snapshot_history: Duration,
    /// The window of the decision to start a request: 20 s, not Crawlee for JS's 5 s, for the
    /// CPU signal's ratio of 0.95 (see [`CpuLoadSignalOptions`]).
    pub current_history: Duration,
}

impl Default for ConcurrencyOptions {
    fn default() -> Self {
        ConcurrencyOptions {
            min_concurrency: 1,
            max_concurrency: 200,
            desired_concurrency: None,
            desired_concurrency_ratio: 0.9,
            scale_up_step_ratio: 0.05,
            scale_down_step_ratio: 0.05,
            autoscale_interval: Duration::from_secs(10),
            logging_interval: Some(Duration::from_secs(60)),
            max_tasks_per_minute: None,
            load_signals: LoadSignalsOptions::default(),
            snapshot_history: Duration::from_secs(30),
            current_history: Duration::from_secs(20),
        }
    }
}

/// The check of the concurrency setters (`z.number().int().gte(1)`).
fn check_concurrency(value: usize) -> Result<(), ConcurrencyError> {
    if value == 0 {
        return Err(ConcurrencyError::InvalidOptions("Too small: expected number to be >=1, got `0`".to_owned()));
    }
    Ok(())
}

impl ConcurrencyOptions {
    /// Checks the options as JS's `concurrencySystemOptionsSchema` does, in its order.
    fn validate(&self) -> Result<(), ConcurrencyError> {
        let number = crawlee_utils::js::number_to_string;
        let mut issues = Vec::new();
        let mut issue = |message: &str, path: &str, value: f64| {
            issues.push(format!("{message} at `{path}`, got `{}` in `ConcurrencySystemOptions`", number(value)));
        };
        let at_least_one = "Too small: expected number to be >=1";
        let ratio = |issue: &mut dyn FnMut(&str, &str, f64), path: &str, value: f64| {
            if value.is_nan() || value <= 0.0 {
                issue("Too small: expected number to be >0", path, value);
            } else if value >= 1.0 {
                issue("Too big: expected number to be <1", path, value);
            }
        };
        let positive = "Expected a number greater than 0";
        if self.max_concurrency == 0 {
            issue(at_least_one, "maxConcurrency", 0.0);
        }
        if self.min_concurrency == 0 {
            issue(at_least_one, "minConcurrency", 0.0);
        }
        if self.desired_concurrency == Some(0) {
            issue(at_least_one, "desiredConcurrency", 0.0);
        }
        ratio(&mut issue, "desiredConcurrencyRatio", self.desired_concurrency_ratio);
        ratio(&mut issue, "scaleUpStepRatio", self.scale_up_step_ratio);
        ratio(&mut issue, "scaleDownStepRatio", self.scale_down_step_ratio);
        if self.logging_interval.is_some_and(|interval| interval.is_zero()) {
            issue(positive, "loggingIntervalSecs", 0.0);
        }
        if self.autoscale_interval.is_zero() {
            issue(positive, "autoscaleIntervalSecs", 0.0);
        }
        if self.snapshot_history.is_zero() {
            issue(positive, "snapshotHistorySecs", 0.0);
        }
        if self.current_history.is_zero() {
            issue(positive, "currentHistorySecs", 0.0);
        }
        if self.max_tasks_per_minute == Some(0) {
            issue(at_least_one, "maxTasksPerMinute", 0.0);
        }
        if issues.is_empty() { Ok(()) } else { Err(ConcurrencyError::InvalidOptions(issues.join("\n"))) }
    }

    /// The defaults of HTTP crawlers (`HTTP_OPTIMIZED_CONCURRENCY_SYSTEM_OPTIONS`): start at 10,
    /// and tolerate a busier runtime, since parsing responses keeps it busy by design.
    pub fn http_optimized() -> Self {
        ConcurrencyOptions {
            desired_concurrency: Some(10),
            load_signals: LoadSignalsOptions {
                event_loop: Some(EventLoopLoadSignalOptions {
                    snapshot_interval: Duration::from_secs(2),
                    max_blocked: Duration::from_millis(100),
                    overloaded_ratio: 0.7,
                }),
                ..LoadSignalsOptions::default()
            },
            ..ConcurrencyOptions::default()
        }
    }
}

/// The load of every signal over one window.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SystemStatusInfo {
    /// No signal is overloaded.
    pub is_system_idle: bool,
    /// `(signal name, info)`, e.g. `("memInfo", ...)`, for every signal.
    pub signals: Vec<(String, LoadSignalInfo)>,
}

impl SystemStatusInfo {
    pub fn signal(&self, name: &str) -> Option<&LoadSignalInfo> {
        self.signals.iter().find(|(signal, _)| signal == name).map(|(_, info)| info)
    }
}

/// Evaluates the signals over the current (20 s) and historical (30 s) windows.
pub(crate) struct SystemStatus {
    signals: Vec<Arc<dyn LoadSignal>>,
    current_history: Duration,
    history: Duration,
}

impl SystemStatus {
    /// Fails when two signals share a name.
    pub fn new(
        signals: Vec<Arc<dyn LoadSignal>>,
        current_history: Duration,
        history: Duration,
    ) -> Result<Self, ConcurrencyError> {
        let mut names = std::collections::HashSet::new();
        for signal in &signals {
            if !names.insert(signal.name().to_owned()) {
                return Err(ConcurrencyError::DuplicateSignal(signal.name().to_owned()));
            }
        }
        Ok(SystemStatus { signals, current_history, history })
    }

    pub fn max_sample_window(&self) -> Duration {
        self.current_history.max(self.history)
    }

    /// The status over the current window, which decides whether a request may start.
    pub fn current_status(&self) -> SystemStatusInfo {
        self.status(self.current_history)
    }

    /// The status over the historical window, which drives the scaling.
    pub(crate) fn historical_status(&self) -> SystemStatusInfo {
        self.status(self.history)
    }

    /// `current_status().is_system_idle`.
    fn is_idle_for_task_start(&self) -> bool {
        self.signals.iter().all(|signal| {
            !evaluate_sample(&signal.sample(Some(self.current_history)), signal.overloaded_ratio()).is_overloaded
        })
    }

    fn status(&self, window: Duration) -> SystemStatusInfo {
        let signals: Vec<(String, LoadSignalInfo)> = self
            .signals
            .iter()
            .map(|signal| {
                (signal.name().to_owned(), evaluate_sample(&signal.sample(Some(window)), signal.overloaded_ratio()))
            })
            .collect();
        let is_system_idle = signals.iter().all(|(_, info)| !info.is_overloaded);
        SystemStatusInfo { is_system_idle, signals }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConcurrencyError {
    /// Options out of their range, one line each, with the texts of JS's validation.
    #[error("{0}")]
    InvalidOptions(String),
    #[error("duplicate load signal name {0:?}; switch the built-in signal off to replace it, or rename yours")]
    DuplicateSignal(String),
}

#[derive(Debug)]
struct State {
    min: usize,
    max: usize,
    desired: usize,
    current: usize,
    /// Tasks started in each of the last 60 seconds, newest first.
    tasks_per_minute: VecDeque<u64>,
    last_logged: Option<Instant>,
}

impl State {
    fn clamp_desired(&mut self) {
        self.desired = self.desired.max(self.min).min(self.max);
    }

    fn over_max_tasks_per_minute(&self, limit: Option<u64>) -> bool {
        limit.is_some_and(|limit| self.tasks_per_minute.iter().sum::<u64>() >= limit)
    }

    /// Counts a task as started, whatever the capacity.
    fn register_task_start(&mut self) {
        self.current += 1;
        if let Some(this_second) = self.tasks_per_minute.front_mut() {
            *this_second += 1;
        }
    }
}

/// The concurrency "governor" a crawler books its tasks against (`IConcurrencySystem`): a
/// [`ConcurrencySystem`], or an implementation of one's own, such as one that shares the
/// capacity fairly between crawlers. `consumer` is the id of the asking crawler; `task_id` pairs
/// a task's start with its end, among the tasks that consumer has running.
pub trait ConcurrencyGovernor: std::any::Any + Send + Sync {
    /// How many tasks should run at once; at least 1.
    fn desired_concurrency(&self) -> usize;
    /// How many tasks are booked, by whichever consumer.
    fn current_concurrency(&self) -> usize;
    /// Ready to be booked against; a crawler does not run on a governor that is not. One without
    /// a lifecycle says `true`.
    fn is_running(&self) -> bool;
    /// May one more task start now for `consumer`? Checked before the crawler looks for a ready
    /// request, so it must not apply limits that only make sense for a ready task (such as a
    /// per-minute cap), and must say yes while `consumer` has nothing running.
    fn has_capacity_for_task(&self, consumer: &str) -> bool;
    /// Books a task for `consumer`, atomically; `false` (and nothing booked) when there is no
    /// room.
    fn try_register_task_start(&self, consumer: &str, task_id: &str) -> bool;
    /// Gives a booked task's slot back, once the task is over however it ended.
    fn register_task_end(&self, consumer: &str, task_id: &str);
}

impl dyn ConcurrencyGovernor {
    /// The governor as its concrete type, such as [`ConcurrencySystem`] (what JS gets by casting
    /// `crawler.concurrencySystem`), to change its limits while the crawler runs.
    pub fn downcast<T: ConcurrencyGovernor>(self: Arc<Self>) -> Result<Arc<T>, Arc<Self>> {
        let any: Arc<dyn std::any::Any + Send + Sync> = self.clone();
        any.downcast().map_err(|_| self)
    }

    /// A reference to the governor as its concrete type, such as [`ConcurrencySystem`].
    pub fn downcast_ref<T: ConcurrencyGovernor>(&self) -> Option<&T> {
        (self as &dyn std::any::Any).downcast_ref()
    }
}

/// One budget for the whole machine: the consumer and the task id are not used, and whoever asks
/// first is served, as in JS.
impl ConcurrencyGovernor for ConcurrencySystem {
    fn desired_concurrency(&self) -> usize {
        ConcurrencySystem::desired_concurrency(self)
    }

    fn current_concurrency(&self) -> usize {
        ConcurrencySystem::current_concurrency(self)
    }

    fn is_running(&self) -> bool {
        ConcurrencySystem::is_running(self)
    }

    fn has_capacity_for_task(&self, _consumer: &str) -> bool {
        ConcurrencySystem::has_capacity_for_task(self)
    }

    fn try_register_task_start(&self, _consumer: &str, _task_id: &str) -> bool {
        ConcurrencySystem::try_register_task_start(self)
    }

    fn register_task_end(&self, _consumer: &str, _task_id: &str) {
        ConcurrencySystem::register_task_end(self)
    }
}

/// Decides how many tasks run at once; see the [module documentation](self).
pub struct ConcurrencySystem {
    options: ConcurrencyOptions,
    state: Mutex<State>,
    signals: Vec<Arc<dyn LoadSignal>>,
    status: SystemStatus,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    /// Held while the system starts or stops, so that a second start waits for the first one and a
    /// stop for the startup, which it then undoes.
    lifecycle: tokio::sync::Mutex<()>,
    running: AtomicBool,
    /// Capacity was asked for while the system was not running, and said so (`#warnIfNotRunning`).
    warned_not_running: AtomicBool,
}

impl std::fmt::Debug for ConcurrencySystem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConcurrencySystem").field("state", &*self.state.lock()).finish_non_exhaustive()
    }
}

impl ConcurrencySystem {
    pub fn new(options: ConcurrencyOptions) -> Result<Self, ConcurrencyError> {
        // min > max is allowed: the desired concurrency is clamped to the max (concurrency_system.ts).
        options.validate()?;
        let signal_options = &options.load_signals;
        let mut signals: Vec<Arc<dyn LoadSignal>> = Vec::new();
        if let Some(memory) = signal_options.memory {
            signals.push(Arc::new(MemoryLoadSignal::new(memory)));
        }
        if let Some(event_loop) = signal_options.event_loop {
            signals.push(Arc::new(EventLoopLoadSignal::new(event_loop)));
        }
        if let Some(cpu) = signal_options.cpu {
            signals.push(Arc::new(CpuLoadSignal::new(cpu)));
        }
        if let Some(storage) = signal_options.storage_backend {
            signals.push(Arc::new(StorageBackendLoadSignal::new(storage)));
        }
        signals.extend(signal_options.custom.iter().cloned());
        let status = SystemStatus::new(signals.clone(), options.current_history, options.snapshot_history)?;

        let mut state = State {
            min: options.min_concurrency,
            max: options.max_concurrency,
            desired: options.desired_concurrency.unwrap_or(options.min_concurrency),
            current: 0,
            tasks_per_minute: VecDeque::from(vec![0; 60]),
            last_logged: None,
        };
        state.clamp_desired();
        Ok(ConcurrencySystem {
            options,
            state: Mutex::new(state),
            signals,
            status,
            tasks: Mutex::new(Vec::new()),
            lifecycle: tokio::sync::Mutex::new(()),
            running: AtomicBool::new(false),
            warned_not_running: AtomicBool::new(false),
        })
    }

    pub fn desired_concurrency(&self) -> usize {
        self.state.lock().desired
    }

    pub fn current_concurrency(&self) -> usize {
        self.state.lock().current
    }

    pub fn min_concurrency(&self) -> usize {
        self.state.lock().min
    }

    pub fn max_concurrency(&self) -> usize {
        self.state.lock().max
    }

    /// Sets the minimum concurrency; 0 is refused, as in JS.
    pub fn set_min_concurrency(&self, min: usize) -> Result<(), ConcurrencyError> {
        check_concurrency(min)?;
        let mut state = self.state.lock();
        state.min = min;
        state.clamp_desired();
        Ok(())
    }

    /// Sets the maximum concurrency, pulling the desired one down to it; 0 is refused, as in JS.
    pub fn set_max_concurrency(&self, max: usize) -> Result<(), ConcurrencyError> {
        check_concurrency(max)?;
        let mut state = self.state.lock();
        state.max = max;
        state.clamp_desired();
        Ok(())
    }

    #[cfg(test)]
    /// Sets the desired concurrency (`desiredConcurrency = value` in JS), up or down. Unlike JS,
    /// it is kept within the minimum and the maximum concurrency, as the autoscaling keeps it.
    pub(crate) fn set_desired_concurrency(&self, desired: usize) {
        let mut state = self.state.lock();
        state.desired = desired;
        state.clamp_desired();
    }

    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// Starts the load signals and the autoscaling. Does nothing when already running, and waits
    /// for a start in progress. A signal
    /// that fails to start fails it, with the signals started before it stopped again, so that a
    /// later call can retry (as in JS).
    pub async fn start(self: &Arc<Self>, services: &Services) -> anyhow::Result<()> {
        let _lifecycle = self.lifecycle.lock().await;
        if self.is_running() {
            return Ok(());
        }
        {
            let mut state = self.state.lock();
            state.tasks_per_minute = VecDeque::from(vec![0; 60]);
            state.last_logged = None;
        }
        // A restarted system warns again when queried after its next stop, as in JS.
        self.warned_not_running.store(false, Ordering::Relaxed);
        let context = LoadSignalStartContext { services, max_sample_window: self.status.max_sample_window() };
        for (started, signal) in self.signals.iter().enumerate() {
            if let Err(err) = signal.start(&context).await {
                for signal in &self.signals[..started] {
                    signal.stop().await;
                }
                return Err(anyhow::anyhow!("Load signal '{}' failed to start: {err}", signal.name()));
            }
        }

        let mut tasks = self.tasks.lock();
        let system = Arc::downgrade(self);
        let interval = self.options.autoscale_interval;
        tasks.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval.max(Duration::from_millis(1)));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                let Some(system) = system.upgrade() else { return };
                system.autoscale();
            }
        }));
        if self.options.max_tasks_per_minute.is_some() {
            let system = Arc::downgrade(self);
            tasks.push(tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(1));
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    let Some(system) = system.upgrade() else { return };
                    let mut state = system.state.lock();
                    state.tasks_per_minute.push_front(0);
                    state.tasks_per_minute.pop_back();
                }
            }));
        }
        // Last, as the signals collect by now.
        self.running.store(true, Ordering::Release);
        Ok(())
    }

    /// Stops the load signals and the autoscaling, once a start in progress is done. Does nothing
    /// when not running.
    pub async fn stop(&self) {
        let _lifecycle = self.lifecycle.lock().await;
        if !self.running.swap(false, Ordering::AcqRel) {
            return;
        }
        for task in self.tasks.lock().drain(..) {
            task.abort();
        }
        for signal in &self.signals {
            signal.stop().await;
        }
    }

    /// Whether a task may start now: fewer than `desired` are running, and the system is idle
    /// in the [current status](Self::current_status) (or fewer than `min` are running).
    pub fn has_capacity_for_task(&self) -> bool {
        self.warn_if_not_running();
        self.has_capacity(&self.state.lock())
    }

    fn has_capacity(&self, state: &State) -> bool {
        if state.current >= state.desired {
            return false;
        }
        if state.current >= state.min && !self.status.is_idle_for_task_start() {
            tracing::trace!("Task will not run. System is overloaded.");
            return false;
        }
        true
    }

    /// Says once that capacity is asked for while the system is not running: its load and
    /// desired concurrency are frozen then, so whoever borrows it would quietly mis-scale.
    fn warn_if_not_running(&self) {
        if self.is_running() || self.warned_not_running.swap(true, Ordering::Relaxed) {
            return;
        }
        tracing::warn!(
            "Capacity is being queried on a ConcurrencySystem that is not running, so system load is no longer being \
             monitored and the concurrency will no longer be adjusted. Whoever creates a ConcurrencySystem owns its \
             lifecycle: call `concurrency_system.stop()` only once every crawler borrowing it has finished."
        );
    }

    /// Registers a task start if there is capacity for it
    /// ([`has_capacity_for_task`](Self::has_capacity_for_task)) and the per-minute limit is not
    /// reached. Checked and registered at once, so that crawlers that share the system do not pass
    /// its limits together.
    pub fn try_register_task_start(&self) -> bool {
        self.warn_if_not_running();
        let mut state = self.state.lock();
        let can_start =
            self.has_capacity(&state) && !state.over_max_tasks_per_minute(self.options.max_tasks_per_minute);
        if can_start {
            state.register_task_start();
        }
        can_start
    }

    pub fn register_task_end(&self) {
        let mut state = self.state.lock();
        state.current = state.current.saturating_sub(1);
    }

    /// The load over the current window (`current_history`, 20 s), which decides whether a task
    /// may start.
    pub fn current_status(&self) -> SystemStatusInfo {
        self.status.current_status()
    }

    #[cfg(test)]
    /// The load over the historical window (`snapshot_history`, 30 s), which
    /// [`autoscale`](Self::autoscale) scales on.
    pub(crate) fn historical_status(&self) -> SystemStatusInfo {
        self.status.historical_status()
    }

    /// One autoscaling step; runs every `autoscale_interval` while started.
    pub(crate) fn autoscale(&self) {
        let status = self.status.historical_status();
        let mut state = self.state.lock();
        if state.over_max_tasks_per_minute(self.options.max_tasks_per_minute) {
            return;
        }
        let reaching_desired =
            state.current as f64 >= (state.desired as f64 * self.options.desired_concurrency_ratio).floor();
        if status.is_system_idle && state.desired < state.max && reaching_desired {
            let step = (state.desired as f64 * self.options.scale_up_step_ratio).ceil() as usize;
            let old = state.desired;
            state.desired = (state.desired + step).min(state.max);
            tracing::debug!(old, new = state.desired, "Scaling up.");
        }
        if !status.is_system_idle && state.desired > state.min {
            let step = (state.desired as f64 * self.options.scale_down_step_ratio).ceil() as usize;
            let old = state.desired;
            state.desired = state.desired.saturating_sub(step).max(state.min);
            tracing::debug!(old, new = state.desired, ?status, "Scaling down.");
        }
        if let Some(interval) = self.options.logging_interval {
            let now = Instant::now();
            match state.last_logged {
                None => state.last_logged = Some(now),
                Some(last) if now.duration_since(last) > interval => {
                    state.last_logged = Some(now);
                    let overloaded: Vec<String> = status
                        .signals
                        .iter()
                        .filter(|(_, info)| info.is_overloaded)
                        .map(|(name, _)| name.clone())
                        .collect();
                    tracing::info!(
                        current_concurrency = state.current,
                        desired_concurrency = state.desired,
                        is_system_idle = status.is_system_idle,
                        ?overloaded,
                        "ConcurrencySystem state"
                    );
                }
                Some(_) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use crawlee_core::recoverable_state::BoxError;

    use super::*;

    /// A signal whose overload the test sets.
    #[derive(Default)]
    struct Switch {
        overloaded: AtomicBool,
    }

    #[async_trait::async_trait]
    impl LoadSignal for Switch {
        fn name(&self) -> &str {
            "switch"
        }
        fn overloaded_ratio(&self) -> f64 {
            0.5
        }
        async fn start(&self, _: &LoadSignalStartContext<'_>) -> Result<(), BoxError> {
            Ok(())
        }
        async fn stop(&self) {}
        fn sample(&self, _: Option<Duration>) -> Vec<LoadSnapshot> {
            vec![LoadSnapshot { created_at: Utc::now(), is_overloaded: self.overloaded.load(Ordering::SeqCst) }]
        }
    }

    fn system(options: ConcurrencyOptions, switch: &Arc<Switch>) -> ConcurrencySystem {
        let custom: Arc<dyn LoadSignal> = switch.clone();
        system_with(options, vec![custom])
    }

    fn system_with(options: ConcurrencyOptions, custom: Vec<Arc<dyn LoadSignal>>) -> ConcurrencySystem {
        ConcurrencySystem::new(ConcurrencyOptions {
            load_signals: LoadSignalsOptions {
                memory: None,
                event_loop: None,
                cpu: None,
                storage_backend: None,
                custom,
            },
            ..options
        })
        .unwrap()
    }

    #[test]
    fn the_desired_concurrency_can_be_set_up_and_down_within_the_limits() {
        let system = system(
            ConcurrencyOptions { min_concurrency: 2, max_concurrency: 20, ..Default::default() },
            &Arc::new(Switch::default()),
        );
        assert_eq!(system.desired_concurrency(), 2);

        system.set_desired_concurrency(15);
        assert_eq!(system.desired_concurrency(), 15, "raised, not only capped");
        system.set_desired_concurrency(5);
        assert_eq!(system.desired_concurrency(), 5);

        system.set_desired_concurrency(50);
        assert_eq!(system.desired_concurrency(), 20, "kept at the maximum");
        system.set_desired_concurrency(0);
        assert_eq!(system.desired_concurrency(), 2, "kept at the minimum");

        // `desiredConcurrency = maxConcurrency = n` in JS, after the concurrency was lowered
        system.set_max_concurrency(3).unwrap();
        system.set_max_concurrency(12).unwrap();
        system.set_desired_concurrency(12);
        assert_eq!(system.desired_concurrency(), 12);
    }

    #[test]
    fn an_overloaded_signal_holds_back_tasks_and_scales_down() {
        let switch = Arc::new(Switch::default());
        let system = system(ConcurrencyOptions { desired_concurrency: Some(10), ..Default::default() }, &switch);
        system.state.lock().register_task_start();
        assert!(system.has_capacity_for_task());
        switch.overloaded.store(true, Ordering::SeqCst);

        assert!(!system.has_capacity_for_task());
        assert!(!system.current_status().is_system_idle);
        assert!(!system.historical_status().is_system_idle);
        system.autoscale();
        assert_eq!(system.desired_concurrency(), 9);
    }

    /// Asking a system that is not running for capacity warns once, as in JS.
    #[test]
    fn a_governor_downcasts_to_its_concrete_type() {
        let system = Arc::new(ConcurrencySystem::new(ConcurrencyOptions::default()).unwrap());
        let governor: Arc<dyn ConcurrencyGovernor> = system.clone();
        assert!(governor.downcast_ref::<ConcurrencySystem>().is_some());
        let concrete = governor.downcast::<ConcurrencySystem>().ok().unwrap();
        assert!(Arc::ptr_eq(&concrete, &system));
    }

    #[test]
    fn capacity_asked_of_a_stopped_system_warns_once() {
        let system = ConcurrencySystem::new(ConcurrencyOptions::default()).unwrap();
        assert!(!system.warned_not_running.load(Ordering::Relaxed));
        system.has_capacity_for_task();
        assert!(system.warned_not_running.load(Ordering::Relaxed));
        system.has_capacity_for_task();
    }

    #[test]
    fn the_default_signals_are_listed_in_both_windows() {
        let system = ConcurrencySystem::new(ConcurrencyOptions::default()).unwrap();
        for status in [system.current_status(), system.historical_status()] {
            let names: Vec<&str> = status.signals.iter().map(|(name, _)| name.as_str()).collect();
            assert_eq!(names, ["memInfo", "eventLoopInfo", "cpuInfo", "storageBackendInfo"]);
        }
    }

    /// A contradictory pair (min above max) resolves in favour of the maximum, as in JS.
    /// Not Crawlee for JS's 5 s: the window of the CPU signal's ratio of 0.95 (see
    /// `CpuLoadSignalOptions`), long enough that a short pause in the CPU use does not count.
    #[test]
    fn a_task_starts_unless_a_signal_was_overloaded_over_the_last_20_s() {
        let options = ConcurrencyOptions::default();
        assert_eq!(options.current_history, Duration::from_secs(20));
        assert_eq!(options.snapshot_history, Duration::from_secs(30));
        assert_eq!(options.load_signals.cpu.unwrap().overloaded_ratio, 0.95);
        assert_eq!(ConcurrencyOptions::http_optimized().current_history, Duration::from_secs(20));
    }

    #[test]
    fn min_above_max_clamps_the_desired_concurrency_to_the_max() {
        let system = ConcurrencySystem::new(ConcurrencyOptions {
            min_concurrency: 10,
            max_concurrency: 4,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(system.desired_concurrency(), 4);
    }

    #[test]
    fn capacity_follows_desired_and_load() {
        let switch = Arc::new(Switch::default());
        let system = system(
            ConcurrencyOptions { min_concurrency: 2, desired_concurrency: Some(3), ..Default::default() },
            &switch,
        );
        for _ in 0..3 {
            assert!(system.try_register_task_start());
        }
        assert!(!system.try_register_task_start(), "desired concurrency reached");
        system.register_task_end();
        system.register_task_end();
        switch.overloaded.store(true, Ordering::SeqCst);
        assert!(system.try_register_task_start(), "below min, tasks start even when overloaded");
        assert!(!system.has_capacity_for_task(), "at min and overloaded");
    }

    #[test]
    fn scales_up_when_idle_and_busy_and_down_when_overloaded() {
        let switch = Arc::new(Switch::default());
        let system = system(ConcurrencyOptions { desired_concurrency: Some(10), ..Default::default() }, &switch);

        // Idle but only 8 of 10 in use (less than 90 %): no change.
        for _ in 0..8 {
            system.state.lock().register_task_start();
        }
        system.autoscale();
        assert_eq!(system.desired_concurrency(), 10);

        system.state.lock().register_task_start();
        system.autoscale();
        assert_eq!(system.desired_concurrency(), 11, "ceil(10 * 0.05) = 1");

        switch.overloaded.store(true, Ordering::SeqCst);
        system.autoscale();
        assert_eq!(system.desired_concurrency(), 10);
        for _ in 0..20 {
            system.autoscale();
        }
        assert_eq!(system.desired_concurrency(), 1, "never below min");
    }

    /// A signal that takes a second to start, and knows whether it runs.
    #[derive(Default)]
    struct SlowStart {
        starts: std::sync::atomic::AtomicUsize,
        running: AtomicBool,
    }

    #[async_trait::async_trait]
    impl LoadSignal for SlowStart {
        fn name(&self) -> &str {
            "slow"
        }
        fn overloaded_ratio(&self) -> f64 {
            0.5
        }
        async fn start(&self, _: &LoadSignalStartContext<'_>) -> Result<(), BoxError> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_secs(1)).await;
            self.running.store(true, Ordering::SeqCst);
            Ok(())
        }
        async fn stop(&self) {
            self.running.store(false, Ordering::SeqCst);
        }
        fn sample(&self, _: Option<Duration>) -> Vec<LoadSnapshot> {
            Vec::new()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_starts_wait_for_a_single_startup() {
        let signal = Arc::new(SlowStart::default());
        let system = Arc::new(system_with(ConcurrencyOptions::default(), vec![signal.clone()]));
        let services = Services::in_memory();
        let second = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(!system.is_running(), "its signal is still starting");
            system.start(&services).await.unwrap();
            assert!(system.is_running() && signal.running.load(Ordering::SeqCst));
        };
        let (first, ()) = tokio::join!(system.start(&services), second);
        first.unwrap();
        assert_eq!(signal.starts.load(Ordering::SeqCst), 1);
        system.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn stopping_while_starting_still_stops_everything() {
        let signal = Arc::new(SlowStart::default());
        let system = Arc::new(system_with(ConcurrencyOptions::default(), vec![signal.clone()]));
        let services = Services::in_memory();
        let stop = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            system.stop().await;
        };
        let (started, ()) = tokio::join!(system.start(&services), stop);
        started.unwrap();
        assert!(!system.is_running());
        assert!(!signal.running.load(Ordering::SeqCst));
        assert!(system.tasks.lock().is_empty());
    }

    /// A signal that is slow to sample, so that the threads asking for a task wait for each other.
    struct SlowSample;

    #[async_trait::async_trait]
    impl LoadSignal for SlowSample {
        fn name(&self) -> &str {
            "slow"
        }
        fn overloaded_ratio(&self) -> f64 {
            0.5
        }
        async fn start(&self, _: &LoadSignalStartContext<'_>) -> Result<(), BoxError> {
            Ok(())
        }
        async fn stop(&self) {}
        fn sample(&self, _: Option<Duration>) -> Vec<LoadSnapshot> {
            std::thread::sleep(Duration::from_millis(10));
            Vec::new()
        }
    }

    /// Crawlers on several threads that share a system do not pass its limit together.
    #[test]
    fn a_task_is_checked_and_booked_at_once() {
        let options = ConcurrencyOptions {
            min_concurrency: 1,
            max_concurrency: 2,
            desired_concurrency: Some(2),
            ..Default::default()
        };
        let system = system_with(options, vec![Arc::new(SlowSample)]);
        assert!(system.try_register_task_start());
        let barrier = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    barrier.wait();
                    system.try_register_task_start();
                });
            }
        });
        assert_eq!(system.current_concurrency(), 2);
    }

    #[test]
    fn max_tasks_per_minute() {
        let switch = Arc::new(Switch::default());
        let system = system(
            ConcurrencyOptions { desired_concurrency: Some(10), max_tasks_per_minute: Some(2), ..Default::default() },
            &switch,
        );
        assert!(system.try_register_task_start());
        system.register_task_end();
        assert!(system.try_register_task_start());
        system.register_task_end();
        assert!(!system.try_register_task_start(), "2 tasks started this minute");
        system.state.lock().tasks_per_minute.rotate_right(59);
        assert!(!system.try_register_task_start(), "still within the minute");
        system.state.lock().tasks_per_minute = VecDeque::from(vec![0; 60]);
        assert!(system.try_register_task_start());
    }

    #[test]
    fn bounds_and_duplicate_names_are_rejected() {
        let error = |options: ConcurrencyOptions| ConcurrencySystem::new(options).unwrap_err().to_string();
        // The texts of JS's validation, every issue in the schema's order.
        assert_eq!(
            error(ConcurrencyOptions { max_concurrency: 0, desired_concurrency_ratio: 1.5, ..Default::default() }),
            "Too small: expected number to be >=1 at `maxConcurrency`, got `0` in `ConcurrencySystemOptions`\n\
             Too big: expected number to be <1 at `desiredConcurrencyRatio`, got `1.5` in `ConcurrencySystemOptions`"
        );
        assert_eq!(
            error(ConcurrencyOptions { logging_interval: Some(Duration::ZERO), ..Default::default() }),
            "Expected a number greater than 0 at `loggingIntervalSecs`, got `0` in `ConcurrencySystemOptions`"
        );
        assert_eq!(
            error(ConcurrencyOptions { max_tasks_per_minute: Some(0), scale_up_step_ratio: 0.0, ..Default::default() }),
            "Too small: expected number to be >0 at `scaleUpStepRatio`, got `0` in `ConcurrencySystemOptions`\n\
             Too small: expected number to be >=1 at `maxTasksPerMinute`, got `0` in `ConcurrencySystemOptions`"
        );
        let system = ConcurrencySystem::new(ConcurrencyOptions::default()).unwrap();
        assert_eq!(
            system.set_min_concurrency(0).unwrap_err().to_string(),
            "Too small: expected number to be >=1, got `0`"
        );
        assert_eq!(system.min_concurrency(), 1);
        let a: Arc<dyn LoadSignal> = Arc::new(Switch::default());
        let b: Arc<dyn LoadSignal> = Arc::new(Switch::default());
        let options = ConcurrencyOptions {
            load_signals: LoadSignalsOptions { custom: vec![a, b], ..Default::default() },
            ..Default::default()
        };
        assert!(
            matches!(ConcurrencySystem::new(options), Err(ConcurrencyError::DuplicateSignal(name)) if name == "switch")
        );
    }

    /// Fails to start, and records whether it was stopped.
    #[derive(Default)]
    struct Recording {
        fail: bool,
        started: AtomicBool,
    }

    #[async_trait::async_trait]
    impl LoadSignal for Recording {
        fn name(&self) -> &str {
            if self.fail { "failing" } else { "fine" }
        }
        fn overloaded_ratio(&self) -> f64 {
            0.5
        }
        async fn start(&self, context: &LoadSignalStartContext<'_>) -> Result<(), BoxError> {
            assert!(context.max_sample_window > Duration::ZERO);
            if self.fail {
                return Err("no data source".into());
            }
            self.started.store(true, Ordering::SeqCst);
            Ok(())
        }
        async fn stop(&self) {
            self.started.store(false, Ordering::SeqCst);
        }
        fn sample(&self, _: Option<Duration>) -> Vec<LoadSnapshot> {
            Vec::new()
        }
    }

    /// As in JS, a signal that cannot start fails the start of its system; the ones already
    /// started are stopped again.
    #[tokio::test]
    async fn a_signal_that_cannot_start_fails_the_start_of_the_system() {
        let fine = Arc::new(Recording::default());
        let failing = Arc::new(Recording { fail: true, ..Default::default() });
        let system = Arc::new(system_with(ConcurrencyOptions::default(), vec![fine.clone(), failing]));
        let err = system.start(&Services::in_memory()).await.unwrap_err();
        assert!(err.to_string().contains("failing") && err.to_string().contains("no data source"), "{err}");
        assert!(!fine.started.load(Ordering::SeqCst), "stopped again");
        assert!(!system.is_running());
    }
}
