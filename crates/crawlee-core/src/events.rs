//! [`EventManager`]: process-wide events, the counterpart of `EventManager` and
//! `LocalEventManager` in Crawlee for JS.
//!
//! The manager starts itself with its first listener (the first [`on`](EventManager::on) called
//! within a tokio runtime), and then emits:
//! - [`Event::PersistState`] every [`persist_state_interval`](crate::Configuration::persist_state_interval)
//!   (60 s by default), so that components save their state;
//! - [`Event::SystemInfo`] every [`system_info_interval`](crate::Configuration::system_info_interval)
//!   (1 s by default), which autoscaling reads, but only while something listens to it, as
//!   measuring it is not free.
//!
//! Both are also emitted right away. Other events (`Migrating`, `Aborting`, `Exit`) come from the
//! platform. A future Apify SDK crate will emit them, as the JS SDK does.
//!
//! One manager serves every crawler of a [`Services`](crate::Services), and outlives their runs: a
//! crawler neither starts nor closes it, it emits `PersistState` at the end of each run. Whoever
//! calls [`init`](EventManager::init) takes over the lifecycle and calls
//! [`close`](EventManager::close) as well. Unlike JS, a manager that started itself does not
//! emit a final `PersistState` before the process exits: a Rust process has no `beforeExit`, so
//! state kept outside a crawler (a `RequestList`, say) is saved last by `close()`.
//!
//! Listeners are async. Each emitted event runs its listeners concurrently, on the tokio runtime.
//! [`close`](EventManager::close) emits a final `PersistState` and waits until every listener has
//! finished, so the final state is on disk when it returns.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::configuration::Configuration;
use crate::system_info::{SystemInfo, SystemInfoSampler};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum EventKind {
    PersistState,
    SystemInfo,
    Migrating,
    Aborting,
    Exit,
    StatusMessage,
}

/// Log level of a [`StatusMessage`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StatusLevel {
    #[default]
    Debug,
    Info,
    Warning,
    Error,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StatusMessage {
    pub crawler_id: String,
    pub message: String,
    /// The last message of a run.
    pub is_terminal: bool,
    pub level: StatusLevel,
}

/// How a run ends: what [`Event::Exit`] carries (the `ExitOptions` of `Actor.exit()` in the
/// Apify SDK for JS, which emits the event with them, its defaults applied).
#[derive(Clone, Debug, PartialEq)]
pub struct ExitOptions {
    /// The last status message of the run.
    pub status_message: Option<String>,
    /// The exit code of the process, 0 by default.
    pub exit_code: i32,
    /// Whether the process exits, `true` by default.
    pub exit: bool,
    /// How long the listeners have to finish before the process exits anyway (`timeoutSecs`),
    /// 30 s by default.
    pub timeout: Duration,
}

impl Default for ExitOptions {
    fn default() -> Self {
        ExitOptions { status_message: None, exit_code: 0, exit: true, timeout: Duration::from_secs(30) }
    }
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Event {
    /// Save state now. `is_migrating` is set when the process is about to move to another host.
    PersistState {
        is_migrating: bool,
    },
    SystemInfo(SystemInfo),
    /// The process is about to be migrated to another host; crawlers pause and persist.
    Migrating,
    /// The run is being aborted; crawlers pause and persist.
    Aborting,
    /// The process is about to exit, as described by the options.
    Exit(ExitOptions),
    StatusMessage(StatusMessage),
}

impl Event {
    pub fn kind(&self) -> EventKind {
        match self {
            Event::PersistState { .. } => EventKind::PersistState,
            Event::SystemInfo(_) => EventKind::SystemInfo,
            Event::Migrating => EventKind::Migrating,
            Event::Aborting => EventKind::Aborting,
            Event::Exit(_) => EventKind::Exit,
            Event::StatusMessage(_) => EventKind::StatusMessage,
        }
    }
}

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
/// A listener added with [`EventManager::on`], as [`EventManager::listeners`] returns it.
pub type Listener = Arc<dyn Fn(Event) -> BoxFuture + Send + Sync>;

/// Returned by [`EventManager::on`]; pass it to [`EventManager::off`] to remove the listener.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ListenerId(u64);

struct Registered {
    id: ListenerId,
    kind: EventKind,
    listener: Listener,
}

#[derive(Clone, Copy, Debug)]
struct SystemInfoOptions {
    interval: Duration,
    containerized: Option<bool>,
    max_used_cpu_ratio: f64,
}

/// The listeners, and the events replayed to those that come later. Under one lock, so that a
/// listener added while an event is emitted gets it exactly once.
#[derive(Default)]
struct Listeners {
    registered: Vec<Registered>,
    /// See [`EventManager::replay_to_late_listeners`].
    replayed_kinds: Vec<EventKind>,
    /// The last event of each of those kinds.
    replayed: Vec<Event>,
}

impl Listeners {
    fn of(&self, kind: EventKind) -> Vec<Listener> {
        let registered = self.registered.iter().filter(|registered| registered.kind == kind);
        registered.map(|registered| registered.listener.clone()).collect()
    }
}

struct Inner {
    listeners: Mutex<Listeners>,
    next_id: AtomicU64,
    /// Listener invocations that have not finished yet.
    in_flight: AtomicUsize,
    idle: Notify,
    /// Emits the periodic `PersistState` events, once the manager started.
    persist_state_task: Mutex<Option<JoinHandle<()>>>,
    /// Emits the `SystemInfo` events, while the manager runs and something listens to them.
    system_info_task: Mutex<Option<JoinHandle<()>>>,
    /// Set by `init()`: whoever called it closes the manager.
    initialized: AtomicBool,
    /// Set by `stop_periodic_persist_state`: periodic `PersistState` events stop.
    persist_state_stopped: AtomicBool,
    persist_state_interval: Duration,
    system_info: Option<SystemInfoOptions>,
}

/// Emits events to async listeners. Cloning is cheap and clones share the manager.
#[derive(Clone)]
pub struct EventManager {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for EventManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventManager").field("initialized", &self.is_initialized()).finish_non_exhaustive()
    }
}

impl EventManager {
    fn with_options(persist_state_interval: Duration, system_info: Option<SystemInfoOptions>) -> Self {
        EventManager {
            inner: Arc::new(Inner {
                listeners: Mutex::default(),
                next_id: AtomicU64::new(0),
                in_flight: AtomicUsize::new(0),
                idle: Notify::new(),
                persist_state_task: Mutex::new(None),
                system_info_task: Mutex::new(None),
                initialized: AtomicBool::new(false),
                persist_state_stopped: AtomicBool::new(false),
                persist_state_interval,
                system_info,
            }),
        }
    }

    /// A manager that only emits `PersistState` on its own. System info comes from elsewhere,
    /// like the platform events of an Apify SDK.
    pub fn new(persist_state_interval: Duration) -> Self {
        Self::with_options(persist_state_interval, None)
    }

    /// Whether `other` is this manager (a clone of it).
    pub(crate) fn same_as(&self, other: &EventManager) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// The local manager: `PersistState`, plus `SystemInfo` measured on this machine
    /// (`LocalEventManager` in JS).
    pub fn local(configuration: &Configuration) -> Self {
        Self::with_options(
            configuration.persist_state_interval,
            Some(SystemInfoOptions {
                interval: configuration.system_info_interval,
                containerized: configuration.containerized,
                max_used_cpu_ratio: configuration.max_used_cpu_ratio,
            }),
        )
    }

    /// Adds a listener for events of `kind`, and starts the manager if it has not started yet
    /// (outside a tokio runtime, the next `on` within one does).
    pub fn on<F, Fut>(&self, kind: EventKind, listener: F) -> ListenerId
    where
        F: Fn(Event) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        // Before the listener is added, which gets its first periodic event an interval later.
        self.start_persist_state();
        let id = ListenerId(self.inner.next_id.fetch_add(1, Ordering::Relaxed));
        let listener: Listener = Arc::new(move |event| Box::pin(listener(event)));
        let replayed = {
            let mut listeners = self.inner.listeners.lock();
            listeners.registered.push(Registered { id, kind, listener: listener.clone() });
            listeners.replayed.iter().find(|event| event.kind() == kind).cloned()
        };
        self.start();
        if let Some(event) = replayed {
            self.call(vec![listener], event);
        }
        id
    }

    /// Remembers the last event of each of `kinds`, and calls the listeners added after it with it,
    /// until [`close`](Self::close). A listener is called within [`on`](Self::on), its future runs as
    /// a task. For the events of a platform that announce the fate of the run (`Migrating`,
    /// `Aborting`): they may come as soon as the connection opens, while a crawler listens only once
    /// it runs (`PlatformEventManager` of the Apify SDK for JS).
    pub fn replay_to_late_listeners(&self, kinds: impl IntoIterator<Item = EventKind>) {
        self.inner.listeners.lock().replayed_kinds.extend(kinds);
    }

    pub fn off(&self, id: ListenerId) {
        self.inner.listeners.lock().registered.retain(|registered| registered.id != id);
        self.stop_system_info_if_unheard();
    }

    /// Removes every listener of `kind` (`off(event)` without a listener in JS).
    pub fn off_all(&self, kind: EventKind) {
        self.inner.listeners.lock().registered.retain(|registered| registered.kind != kind);
        self.stop_system_info_if_unheard();
    }

    pub fn listener_count(&self, kind: EventKind) -> usize {
        self.inner.listeners.lock().registered.iter().filter(|registered| registered.kind == kind).count()
    }

    /// The listeners of `kind`, in the order they were added (`listeners`, internal in JS): for
    /// calling them directly and waiting for those calls only, as the Apify SDK does before a
    /// reboot.
    pub fn listeners(&self, kind: EventKind) -> Vec<Listener> {
        self.inner.listeners.lock().of(kind)
    }

    /// Runs every listener of the event's kind. Returns right away; the listeners run as tasks.
    /// Outside a tokio runtime, the event is dropped.
    pub fn emit(&self, event: Event) {
        let kind = event.kind();
        let listeners = {
            let mut listeners = self.inner.listeners.lock();
            if listeners.replayed_kinds.contains(&kind) {
                listeners.replayed.retain(|replayed| replayed.kind() != kind);
                listeners.replayed.push(event.clone());
            }
            listeners.of(kind)
        };
        self.call(listeners, event);
    }

    /// Runs `listeners` with `event`, as tasks the manager waits for.
    fn call(&self, listeners: Vec<Listener>, event: Event) {
        let kind = event.kind();
        if listeners.is_empty() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            tracing::debug!(?kind, "No tokio runtime; the event is not delivered.");
            return;
        };
        for listener in listeners {
            self.inner.in_flight.fetch_add(1, Ordering::AcqRel);
            let inner = self.inner.clone();
            let future = listener(event.clone());
            runtime.spawn(async move {
                // Counted down even if the listener panics.
                let _done = InFlightGuard(inner);
                future.await;
            });
        }
    }

    /// Waits until every listener started so far has finished.
    pub async fn wait_for_all_listeners_to_complete(&self) {
        loop {
            let idle = self.inner.idle.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if self.inner.in_flight.load(Ordering::Acquire) == 0 {
                return;
            }
            idle.await;
        }
    }

    /// Whether [`init`](Self::init) was called, and [`close`](Self::close) not since.
    pub fn is_initialized(&self) -> bool {
        self.inner.initialized.load(Ordering::Acquire)
    }

    /// Takes over the lifecycle of the manager: whoever calls this calls [`close`](Self::close)
    /// as well. Starts the periodic events now, rather than with the first listener.
    pub async fn init(&self) {
        if self.inner.initialized.swap(true, Ordering::AcqRel) {
            return;
        }
        self.start();
    }

    /// Starts the periodic `PersistState` events, and the `SystemInfo` events if something
    /// listens to them. Does nothing outside a tokio runtime.
    fn start(&self) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        self.start_persist_state();
        // Checked on every start, so that listeners which outlived a `close()` are served again.
        if let Some(options) = self.inner.system_info
            && self.listener_count(EventKind::SystemInfo) > 0
        {
            let mut task = self.inner.system_info_task.lock();
            if task.as_ref().is_none_or(tokio::task::JoinHandle::is_finished) {
                *task = Some(runtime.spawn(emit_system_info(Arc::downgrade(&self.inner), options)));
            }
        }
    }

    /// Starts the periodic `PersistState` events, the first one right away, as the timer of JS.
    fn start_persist_state(&self) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        {
            let mut task = self.inner.persist_state_task.lock();
            // A task that finished went down with the runtime it ran on: the process-wide manager
            // outlives a runtime (a test's, say), and the next one starts it again.
            if !task.as_ref().is_none_or(tokio::task::JoinHandle::is_finished) {
                return;
            }
            let inner = Arc::downgrade(&self.inner);
            *task = Some(runtime.spawn(emit_persist_state(inner, self.inner.persist_state_interval)));
        }
        if !self.inner.persist_state_stopped.load(Ordering::Acquire) {
            self.emit(Event::PersistState { is_migrating: false });
        }
    }

    fn stop_system_info_if_unheard(&self) {
        if self.listener_count(EventKind::SystemInfo) == 0
            && let Some(task) = self.inner.system_info_task.lock().take()
        {
            task.abort();
        }
    }

    /// Stops the periodic events without a final `PersistState`. The next `on` starts them again.
    /// Returns whether they were running.
    fn stop(&self) -> bool {
        if let Some(task) = self.inner.system_info_task.lock().take() {
            task.abort();
        }
        match self.inner.persist_state_task.lock().take() {
            Some(task) => {
                task.abort();
                true
            }
            None => false,
        }
    }

    /// Stops the periodic `PersistState` events, keeping the others. The platform does this when
    /// a run is about to migrate: state is saved once more (with `is_migrating`), then no more.
    pub fn stop_periodic_persist_state(&self) {
        self.inner.persist_state_stopped.store(true, Ordering::Release);
    }

    /// Stops the periodic events, emits a final `PersistState` and waits for all listeners.
    /// Does nothing when the manager has not started. The next [`on`](Self::on) starts it again.
    pub async fn close(&self) {
        self.inner.listeners.lock().replayed.clear();
        if !self.stop() {
            return;
        }
        self.emit(Event::PersistState { is_migrating: false });
        self.inner.initialized.store(false, Ordering::Release);
        self.wait_for_all_listeners_to_complete().await;
    }
}

/// Emits `PersistState` every `interval`, until the manager is dropped.
async fn emit_persist_state(inner: std::sync::Weak<Inner>, interval: Duration) {
    let interval = interval.max(Duration::from_millis(1));
    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        let Some(inner) = inner.upgrade() else {
            return;
        };
        if !inner.persist_state_stopped.load(Ordering::Acquire) {
            EventManager { inner }.emit(Event::PersistState { is_migrating: false });
        }
    }
}

/// Emits `SystemInfo` right away, then every `options.interval`, until the manager is dropped.
async fn emit_system_info(inner: std::sync::Weak<Inner>, options: SystemInfoOptions) {
    let mut sampler = SystemInfoSampler::new(options.containerized, options.max_used_cpu_ratio);
    let mut ticks = tokio::time::interval(options.interval.max(Duration::from_millis(1)));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        let Some(inner) = inner.upgrade() else {
            return;
        };
        // Reading /proc takes a few hundred microseconds; not worth a blocking thread.
        let info = sampler.sample();
        EventManager { inner }.emit(Event::SystemInfo(info));
    }
}

struct InFlightGuard(Arc<Inner>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if self.0.in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What the Apify SDK asks for (apify-sdk-js#967).
    #[tokio::test]
    async fn the_last_lifecycle_event_is_replayed_to_later_listeners() {
        let events = EventManager::new(Duration::from_secs(60));
        let calls = Arc::new(Mutex::new(Vec::new()));
        let listen = |kind, name: &'static str| {
            let calls = calls.clone();
            events.on(kind, move |event| {
                calls.lock().push((name, event));
                async {}
            })
        };
        events.emit(Event::Migrating);
        listen(EventKind::Migrating, "not replayed by default");
        assert!(calls.lock().is_empty());

        events.replay_to_late_listeners([EventKind::Migrating, EventKind::Aborting]);
        events.emit(Event::Aborting);
        events.emit(Event::Exit(ExitOptions::default()));
        listen(EventKind::Aborting, "late");
        assert_eq!(*calls.lock(), [("late", Event::Aborting)], "called before `on` returns");
        listen(EventKind::Exit, "late");
        listen(EventKind::Migrating, "late");
        assert_eq!(calls.lock().len(), 1, "other kinds, and those without an event yet, are not replayed");
        events.wait_for_all_listeners_to_complete().await;

        events.close().await;
        listen(EventKind::Aborting, "after close");
        assert_eq!(calls.lock().len(), 1);
    }

    #[test]
    fn off_all_removes_every_listener_of_a_kind() {
        let events = EventManager::new(Duration::from_secs(60));
        events.on(EventKind::PersistState, |_| async {});
        events.on(EventKind::PersistState, |_| async {});
        events.on(EventKind::SystemInfo, |_| async {});
        events.off_all(EventKind::PersistState);
        assert_eq!(events.listener_count(EventKind::PersistState), 0);
        assert_eq!(events.listener_count(EventKind::SystemInfo), 1);
    }

    /// Listeners called directly run in the caller, outside the in-flight count.
    #[tokio::test]
    async fn listeners_can_be_called_directly() {
        let events = EventManager::new(Duration::from_secs(60));
        let calls = Arc::new(AtomicUsize::new(0));
        for _ in 0..2 {
            let calls = calls.clone();
            events.on(EventKind::Migrating, move |event| {
                let calls = calls.clone();
                async move {
                    assert_eq!(event.kind(), EventKind::Migrating);
                    calls.fetch_add(1, Ordering::SeqCst);
                }
            });
        }
        events.on(EventKind::PersistState, |_| async {});
        let listeners = events.listeners(EventKind::Migrating);
        assert_eq!(listeners.len(), 2);
        futures::future::join_all(listeners.iter().map(|listener| listener(Event::Migrating))).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn periodic_events_and_close() {
        let configuration = Configuration {
            persist_state_interval: Duration::from_secs(60),
            system_info_interval: Duration::from_secs(1),
            ..Configuration::default()
        };
        let events = EventManager::local(&configuration);
        let persisted = Arc::new(AtomicUsize::new(0));
        let infos = Arc::new(AtomicUsize::new(0));
        let counter = persisted.clone();
        events.on(EventKind::PersistState, move |_| {
            let counter = counter.clone();
            async move {
                // A slow listener: close() has to wait for it.
                tokio::time::sleep(Duration::from_millis(500)).await;
                counter.fetch_add(1, Ordering::SeqCst);
            }
        });
        let counter = infos.clone();
        let info_listener = events.on(EventKind::SystemInfo, move |event| {
            assert!(matches!(event, Event::SystemInfo(_)));
            counter.fetch_add(1, Ordering::SeqCst);
            async {}
        });

        events.init().await;
        events.init().await;
        tokio::time::sleep(Duration::from_millis(2500)).await;
        // Emitted right away, then every second.
        assert_eq!(infos.load(Ordering::SeqCst), 3);
        assert_eq!(persisted.load(Ordering::SeqCst), 0);

        events.off(info_listener);
        assert_eq!(events.listener_count(EventKind::SystemInfo), 0);
        events.close().await;
        assert_eq!(persisted.load(Ordering::SeqCst), 1, "close() waits for the final PersistState");
        assert!(!events.is_initialized());
    }

    /// The first listener starts the manager; `SystemInfo` is measured only while something
    /// listens to it; `close()` stops it until the next listener.
    #[tokio::test(start_paused = true)]
    async fn the_manager_starts_with_its_first_listener() {
        let configuration = Configuration {
            persist_state_interval: Duration::from_secs(10),
            system_info_interval: Duration::from_secs(1),
            ..Configuration::default()
        };
        let events = EventManager::local(&configuration);
        let persisted = Arc::new(AtomicUsize::new(0));
        let counter = persisted.clone();
        events.on(EventKind::PersistState, move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
            async {}
        });
        assert!(!events.is_initialized(), "started, but nobody took over its lifecycle");
        tokio::time::sleep(Duration::from_secs(15)).await;
        assert_eq!(persisted.load(Ordering::SeqCst), 1, "after 10 s");
        assert!(events.inner.system_info_task.lock().is_none(), "nothing listens to SystemInfo");

        let infos = Arc::new(AtomicUsize::new(0));
        let counter = infos.clone();
        let info_listener = events.on(EventKind::SystemInfo, move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
            async {}
        });
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert_eq!(infos.load(Ordering::SeqCst), 3);
        events.off(info_listener);
        assert!(events.inner.system_info_task.lock().is_none(), "stopped with its last listener");

        events.close().await;
        assert_eq!(persisted.load(Ordering::SeqCst), 2, "close() saves once more");
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(persisted.load(Ordering::SeqCst), 2, "and stops the periodic events");
        events.on(EventKind::Exit, |_| async {});
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(persisted.load(Ordering::SeqCst), 3, "until the next listener starts it again");
    }

    /// A dropped manager stops its periodic events.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_manager_stops_emitting() {
        let events = EventManager::new(Duration::from_secs(1));
        events.on(EventKind::PersistState, |_| async {});
        let task = events.inner.persist_state_task.lock().take().unwrap();
        drop(events);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(task.is_finished());
    }

    #[tokio::test]
    async fn the_exit_event_carries_the_exit_options() {
        let events = EventManager::new(Duration::from_secs(60));
        let seen = Arc::new(parking_lot::Mutex::new(None));
        let log = seen.clone();
        events.on(EventKind::Exit, move |event| {
            if let Event::Exit(options) = event {
                *log.lock() = Some(options);
            }
            async {}
        });

        assert_eq!(
            ExitOptions::default(),
            ExitOptions { status_message: None, exit_code: 0, exit: true, timeout: Duration::from_secs(30) }
        );
        let options = ExitOptions { status_message: Some("Failed".into()), exit_code: 1, ..ExitOptions::default() };
        events.emit(Event::Exit(options.clone()));
        events.wait_for_all_listeners_to_complete().await;
        assert_eq!(seen.lock().clone(), Some(options));
    }

    #[tokio::test(start_paused = true)]
    async fn custom_events_and_stopping_periodic_persist_state() {
        let events = EventManager::new(Duration::from_secs(10));
        let persisted = Arc::new(AtomicUsize::new(0));
        let counter = persisted.clone();
        events.on(EventKind::PersistState, move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
            async {}
        });

        events.init().await;
        tokio::time::sleep(Duration::from_secs(15)).await;
        assert_eq!(persisted.load(Ordering::SeqCst), 1, "after 10 s");
        events.stop_periodic_persist_state();
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(persisted.load(Ordering::SeqCst), 1);

        events.close().await;
        assert_eq!(persisted.load(Ordering::SeqCst), 2, "close() still saves once more");
    }
}
