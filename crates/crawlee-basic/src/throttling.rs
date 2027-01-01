//! [`ThrottlingRequestManager`]: per-domain pacing, the counterpart of `ThrottlingRequestManager`
//! in Crawlee for JS.
//!
//! - **Queues.** Requests of throttled domains go to a queue of their own, aliased
//!   `throttled-<id>-<domain>`. Everything else goes to the inner manager.
//! - **Fetching.** A domain's queue is fetched from only when the domain is not held back. It
//!   can be held back by a 429 backoff, by its crawl delay, or by its concurrency cap.
//! - **429 backoff.** Starts at `base_delay` (2 s) and doubles with every consecutive 429, up to
//!   `max_delay` (60 s). A `Retry-After` header sets the delay instead. The count of consecutive
//!   429s resets once the backoff has been over for as long as it lasted.
//! - **Concurrency cap.** Each 429 caps the requests in flight to the domain at half of those in
//!   flight (at least 1), and each request dispatched after it and handled raises the cap by
//!   `1 / cap`, so that the idle slots do not all rush back in when the backoff ends.
//! - **Crawl delay.** From robots.txt, `min_crawl_delay`, or the crawler's `same_domain_delay`.
//!   It is the minimum time between two requests to the domain. The longest declared one wins; a
//!   longer one stretches the wait from the last dispatch.
//! - **Saved domains.** With `domains: All`, the domains discovered so far are saved under
//!   `CRAWLEE_THROTTLED_DOMAINS_<id>`, so a resumed crawl finds their queues.
//! - **Stalling.** A domain that answered 429 to every request for longer than
//!   `max_domain_stall` (15 min), and still does, makes the manager report itself
//!   [stalled](RequestSourceStatus::Stalled) once nothing else can be fetched. The crawler then
//!   gives up with a `PersistentRateLimitError`, leaving the domain's requests queued.
//!
//! The crawler offers 429s and crawl delays as [`PacingSignal`]s. A request whose domain answered
//! 429 is put back, at the front of its queue, without spending a retry.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use indexmap::{IndexMap, IndexSet};
use parking_lot::Mutex;
use tokio::sync::OnceCell;
use url::Url;

use crawlee_core::storage::backend::{ProcessedRequest, RequestQueueOperationInfo};
use crawlee_core::storage::batched_adds::{
    AddRequestsBatchedOptions, AddRequestsBatchedResult, InProgressBatches, RequestStream, drain_request_batches,
};
use crawlee_core::storage::ordered_names::{OrderedOwner, claim_ordered_name};
use crawlee_core::{
    KeyValueStore, PacingScope, PacingSignal, Request, RequestLoader, RequestManager, RequestQueue,
    RequestSourceStatus, Services, StorageError, StorageIdentifier, StorageResult,
};
use crawlee_utils::{encode_uri_component, registrable_domain};

use crate::crawler::{CrawlerDescription, component_owner};

const STATE_KEY: &str = "CRAWLEE_THROTTLED_DOMAINS";
/// Requests of held-back domains moved out of the inner manager per fetch, at most.
const MAX_INNER_MIGRATIONS: usize = 1000;

/// Which domains are throttled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ThrottledDomains {
    /// Every domain the crawl meets (up to `max_throttled_domains`).
    All,
    /// Only these hostnames (or registrable domains, with [`ThrottleBy::RegistrableDomain`]).
    List(Vec<String>),
}

/// How requests are grouped into domains.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ThrottleBy {
    #[default]
    Hostname,
    /// Subdomains share the clock of their site.
    RegistrableDomain,
}

#[derive(Clone, Debug)]
pub struct ThrottlingOptions {
    pub domains: ThrottledDomains,
    pub throttle_by: ThrottleBy,
    pub base_delay: Duration,
    pub max_delay: Duration,
    /// Minimum time between two requests to a domain, whatever robots.txt says.
    pub min_crawl_delay: Duration,
    /// With `domains: All`, how many domains get a queue at most; requests of further domains
    /// are refused.
    pub max_throttled_domains: usize,
    /// Identifies the manager in the aliases of its per-domain queues and in the default
    /// `persist_state_key`. Defaults to the next process-wide index: `"0"` for the first manager.
    pub id: Option<String>,
    /// Where the discovered domains are saved; `CRAWLEE_THROTTLED_DOMAINS_{id}` by default.
    pub persist_state_key: Option<String>,
    /// How long a domain may rate-limit every request before the manager reports itself stalled
    /// (`maxDomainStallSecs`). 15 min by default.
    pub max_domain_stall: Duration,
}

impl Default for ThrottlingOptions {
    fn default() -> Self {
        ThrottlingOptions {
            domains: ThrottledDomains::All,
            throttle_by: ThrottleBy::Hostname,
            base_delay: Duration::from_secs(2),
            max_delay: Duration::from_secs(60),
            min_crawl_delay: Duration::ZERO,
            max_throttled_domains: 100,
            id: None,
            persist_state_key: None,
            max_domain_stall: Duration::from_secs(900),
        }
    }
}

impl ThrottlingOptions {
    /// Checks the options as JS's `throttlingRequestManagerOptionsSchema` does, in its order.
    fn validate(&self) -> StorageResult<()> {
        let empty = "Too small: expected string to have >=1 characters";
        let positive = "Expected a number greater than 0";
        let mut issues = Vec::new();
        let mut issue = |message: &str, path: &str, value: &str| {
            issues.push(format!("{message} at `{path}`, got `{value}` in `ThrottlingRequestManagerOptions`"));
        };
        if let ThrottledDomains::List(domains) = &self.domains {
            for (index, _) in domains.iter().enumerate().filter(|(_, domain)| domain.is_empty()) {
                issue(empty, &format!("domains[{index}]"), "''");
            }
        }
        if self.base_delay.is_zero() {
            issue(positive, "baseDelaySecs", "0");
        }
        if self.max_delay.is_zero() {
            issue(positive, "maxDelaySecs", "0");
        }
        if self.max_domain_stall.is_zero() {
            issue(positive, "maxDomainStallSecs", "0");
        }
        if self.max_throttled_domains == 0 {
            issue(positive, "maxThrottledDomains", "0");
        }
        if self.persist_state_key.as_deref() == Some("") {
            issue(empty, "persistStateKey", "''");
        }
        if issues.is_empty() { Ok(()) } else { Err(StorageError::InvalidArgument(issues.join("\n"))) }
    }
}

/// Time in milliseconds since the Unix epoch.
fn now_millis() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[derive(Clone, Debug, Default)]
struct DomainState {
    backoff_until: i64,
    crawl_delay_until: i64,
    backoff_decays_at: i64,
    consecutive_429_count: u32,
    declared_crawl_delay: Option<i64>,
    /// When the current unbroken run of 429s began, or 0 when the domain is not rate-limiting.
    rate_limited_since: i64,
    /// When the domain last answered 429, or 0 if it never did.
    last_rate_limited_at: i64,
    /// Incremented whenever a fetch arms `crawl_delay_until` or a purge resets it, so that an empty
    /// or failed fetch rolls back only its own reservation.
    crawl_delay_reservation: u64,
    /// When the domain last dispatched a request, or `None` if it never did.
    last_dispatched_at: Option<i64>,
    /// Requests handed out (or being fetched) for this domain and not yet settled.
    in_flight: u32,
    /// The most requests in flight to this domain at once, halved on each 429 and raised by
    /// `1 / cap` on each request handled after it (AIMD); `None` before the first 429.
    concurrency_cap: Option<f64>,
    /// Incremented on each 429 that is not suppressed, so that requests dispatched before it do not
    /// raise the halved cap.
    rate_limit_epoch: u64,
}

impl DomainState {
    fn throttled_until(&self) -> i64 {
        self.backoff_until.max(self.crawl_delay_until)
    }

    fn crawl_delay(&self, min_crawl_delay: i64) -> i64 {
        self.declared_crawl_delay.unwrap_or(0).max(min_crawl_delay)
    }

    fn is_at_concurrency_cap(&self) -> bool {
        self.concurrency_cap.is_some_and(|cap| f64::from(self.in_flight) >= cap.floor())
    }

    fn is_dispatchable(&self, now: i64, max_stall: i64) -> bool {
        now >= self.throttled_until() && !self.is_stalling(now, max_stall) && !self.is_at_concurrency_cap()
    }

    /// Still refusing, and has been for longer than the window. Not dispatched to, so this lapses a
    /// window after the last 429 and the domain gets one burst to prove itself with.
    fn is_stalling(&self, now: i64, max_stall: i64) -> bool {
        self.rate_limited_since != 0
            && now - self.last_rate_limited_at <= max_stall
            && now - self.rate_limited_since > max_stall
    }
}

struct Inner {
    /// In the order domains were first seen; ties between fetchable domains go to the older one, as in JS.
    states: IndexMap<String, DomainState>,
    listed: HashSet<String>,
    /// In the order discovered, as JS's `Set` saves them.
    discovered: IndexSet<String>,
    /// Bumped on each discovery; the saved list is the one of `saved_discoveries`.
    discoveries: u64,
    queues: HashMap<String, Arc<RequestQueue>>,
    /// Requests handed out from the inner manager, by id or unique key.
    in_flight_from_inner: HashSet<String>,
    /// The domain and rate-limit epoch of each request handed out for a throttled domain, by id or
    /// unique key, so that settling a request twice counts it once.
    in_flight_by_request: HashMap<String, (String, u64)>,
    migrated_from_inner: u64,
    min_crawl_delay: i64,
}

/// Paces requests per domain; see the [module documentation](self).
pub struct ThrottlingRequestManager(Arc<Shared>);

/// Opens the manager a [`ThrottlingRequestManager`] wraps, on first use (`inner` as a factory).
pub type InnerFactory = crawlee_core::RequestManagerFactory;

/// The state of a [`ThrottlingRequestManager`], shared with its background batches.
struct Shared {
    options: ThrottlingOptions,
    /// [`ThrottlingOptions::id`], or the generated one.
    id: String,
    /// [`ThrottlingOptions::persist_state_key`], or the default.
    persist_state_key: String,
    /// Whom the id is claimed for, when it comes from the creation order.
    ordered_owner: Option<OrderedOwner>,
    services: Services,
    /// The wrapped manager, once opened.
    inner_manager: OnceCell<Arc<dyn RequestManager>>,
    /// Opens the wrapped manager on first use.
    inner_factory: InnerFactory,
    state: Mutex<Inner>,
    ready: OnceCell<Option<KeyValueStore>>,
    expected_processing_time: Mutex<Option<Duration>>,
    /// Batches still being added in the background, which keep the manager unfinished.
    in_progress_batches: InProgressBatches,
    /// How many discoveries the saved domain list holds. Its lock serializes the writes, so a
    /// slower, older one cannot overwrite a newer list, and lets one write cover the discoveries
    /// made while the one before it ran, as in JS.
    saved_discoveries: tokio::sync::Mutex<u64>,
    /// Whether requests were handed out from the inner manager, unthrottled, and warned about.
    warned_inner_not_throttled: std::sync::atomic::AtomicBool,
}

impl std::fmt::Debug for ThrottlingRequestManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThrottlingRequestManager").field("id", &self.0.id).finish_non_exhaustive()
    }
}

impl ThrottlingRequestManager {
    /// Wraps `inner`, which keeps the requests of unthrottled domains. Fails on a listed domain
    /// that isn't a hostname, as in JS.
    pub fn new(options: ThrottlingOptions, services: &Services, inner: Arc<dyn RequestManager>) -> StorageResult<Self> {
        let manager = Self::with_inner_factory(options, services, {
            let inner = inner.clone();
            Arc::new(move || {
                let inner = inner.clone();
                Box::pin(async move { Ok(inner) })
            })
        })?;
        // Nothing to open: resolved from the start, so `inner` sees it right away.
        let _ = manager.0.inner_manager.set(inner);
        Ok(manager)
    }

    /// Wraps the default request queue of `services`, opened on first use (`inner` omitted in
    /// Crawlee for JS): a manager nobody fetches from opens no storage.
    pub fn with_default_queue(options: ThrottlingOptions, services: &Services) -> StorageResult<Self> {
        let opener = services.clone();
        Self::with_inner_factory(
            options,
            services,
            Arc::new(move || {
                let services = opener.clone();
                Box::pin(async move {
                    let queue: Arc<dyn RequestManager> =
                        Arc::new(services.open_request_queue(&StorageIdentifier::Default).await?);
                    Ok(queue)
                })
            }),
        )
    }

    /// Wraps the manager `factory` opens on first use (`inner` as a factory in Crawlee for JS).
    pub fn with_inner_factory(
        options: ThrottlingOptions,
        services: &Services,
        factory: InnerFactory,
    ) -> StorageResult<Self> {
        Self::build(options, services, factory, None)
    }

    /// [`with_inner_factory`](Self::with_inner_factory) for the manager that `crawler` builds
    /// (`markBuiltBy`).
    pub(crate) fn built_by(
        crawler: &CrawlerDescription,
        options: ThrottlingOptions,
        services: &Services,
        factory: InnerFactory,
    ) -> StorageResult<Self> {
        Self::build(options, services, factory, Some(crawler))
    }

    fn build(
        options: ThrottlingOptions,
        services: &Services,
        factory: InnerFactory,
        crawler: Option<&CrawlerDescription>,
    ) -> StorageResult<Self> {
        options.validate()?;
        let mut state = Inner {
            states: IndexMap::new(),
            listed: HashSet::new(),
            discovered: IndexSet::new(),
            discoveries: 0,
            queues: HashMap::new(),
            in_flight_from_inner: HashSet::new(),
            in_flight_by_request: HashMap::new(),
            migrated_from_inner: 0,
            min_crawl_delay: options.min_crawl_delay.as_millis() as i64,
        };
        if let ThrottledDomains::List(domains) = &options.domains {
            for domain in domains {
                // Bare hostnames reach the URL parser, and with it IDNA, through a synthetic URL.
                let host = Url::parse(&format!("http://{domain}"))
                    .ok()
                    .and_then(|url| url.host_str().map(str::to_owned))
                    .ok_or_else(|| {
                        StorageError::InvalidArgument(format!(
                            "\"{domain}\" is not a valid hostname. The `domains` option takes bare hostnames such as \
                             \"example.com\"; an IPv6 address has to be bracketed, as in \"[::1]\"."
                        ))
                    })?;
                let key = domain_key(&host, options.throttle_by);
                state.listed.insert(key.clone());
                state.states.insert(key, DomainState::default());
            }
        }
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let id = options.id.clone().unwrap_or_else(|| NEXT_ID.fetch_add(1, Ordering::Relaxed).to_string());
        let persist_state_key = options.persist_state_key.clone().unwrap_or_else(|| format!("{STATE_KEY}_{id}"));
        let ordered_owner = options.id.is_none().then(|| component_owner("ThrottlingRequestManager", crawler));
        Ok(ThrottlingRequestManager(Arc::new(Shared {
            options,
            id,
            persist_state_key,
            ordered_owner,
            services: services.clone(),
            inner_manager: OnceCell::new(),
            inner_factory: factory,
            state: Mutex::new(state),
            ready: OnceCell::new(),
            expected_processing_time: Mutex::new(None),
            in_progress_batches: InProgressBatches::default(),
            saved_discoveries: tokio::sync::Mutex::new(0),
            warned_inner_not_throttled: std::sync::atomic::AtomicBool::new(false),
        })))
    }

    /// [`ThrottlingOptions::id`], or the one generated for this manager.
    pub fn id(&self) -> &str {
        &self.0.id
    }

    /// The wrapped manager, `None` until one passed as a factory is opened: reading it never
    /// opens it.
    pub fn inner(&self) -> Option<&Arc<dyn RequestManager>> {
        self.0.inner_manager.get()
    }
}

impl Shared {
    /// The wrapped manager, opened on first use, with the expected processing time set since.
    async fn inner(&self) -> StorageResult<Arc<dyn RequestManager>> {
        let inner = self
            .inner_manager
            .get_or_try_init(|| async {
                let inner = (self.inner_factory)().await?;
                let expected = *self.expected_processing_time.lock();
                if let Some(duration) = expected {
                    inner.set_expected_request_processing_time(duration).await?;
                }
                Ok::<_, StorageError>(inner)
            })
            .await?;
        Ok(inner.clone())
    }

    fn throttles_every_domain(&self) -> bool {
        self.options.domains == ThrottledDomains::All
    }

    fn domain_of(&self, url: &str) -> Option<String> {
        let host = Url::parse(url).ok()?.host_str()?.to_owned();
        Some(domain_key(&host, self.options.throttle_by))
    }

    fn is_throttled_domain(&self, domain: &str) -> bool {
        self.throttles_every_domain() || self.state.lock().listed.contains(domain)
    }

    /// Opens the queues of the listed domains and of the domains saved by a previous run.
    async fn ensure_ready(&self) -> StorageResult<()> {
        self.ready
            .get_or_try_init(|| async {
                // The queues of the domains are named by the id as well, not just the record.
                if let Some(owner) = &self.ordered_owner {
                    let name = |_: &_| format!("{STATE_KEY}_{}", self.id);
                    claim_ordered_name(&self.services, &owner.describe(), name).await?;
                }
                let store = if self.throttles_every_domain() {
                    let store = self.services.open_key_value_store(&StorageIdentifier::Default).await?;
                    let saved: Vec<String> = store.get_value(&self.persist_state_key).await?.unwrap_or_default();
                    self.state.lock().discovered.extend(saved);
                    Some(store)
                } else {
                    None
                };
                let domains: Vec<String> = {
                    let state = self.state.lock();
                    state.listed.iter().chain(&state.discovered).cloned().collect()
                };
                for domain in domains {
                    self.queue_for(&domain).await?;
                }
                Ok::<_, StorageError>(store)
            })
            .await?;
        Ok(())
    }

    async fn queue_for(&self, domain: &str) -> StorageResult<Arc<RequestQueue>> {
        if let Some(queue) = self.state.lock().queues.get(domain) {
            return Ok(queue.clone());
        }
        // The `-` of the id is escaped, so that the first `-` after it ends it.
        let alias = format!(
            "throttled-{}-{}",
            encode_uri_component(&self.id).replace('-', "%2D"),
            encode_uri_component(domain)
        );
        let queue = Arc::new(self.services.open_request_queue(&StorageIdentifier::Alias(alias)).await?);
        let expected = *self.expected_processing_time.lock();
        if let Some(duration) = expected {
            queue.set_expected_request_processing_time(duration).await?;
        }
        let mut state = self.state.lock();
        state.states.entry(domain.to_owned()).or_default();
        Ok(state.queues.entry(domain.to_owned()).or_insert(queue).clone())
    }

    /// The manager that keeps requests to `url`: a domain queue, or the inner manager.
    async fn select(&self, url: &str) -> StorageResult<Option<Arc<dyn RequestManager>>> {
        self.ensure_ready().await?;
        let Some(domain) = self.domain_of(url).filter(|domain| self.is_throttled_domain(domain)) else {
            return Ok(Some(self.inner().await?));
        };
        let newly_discovered = {
            let mut state = self.state.lock();
            if state.listed.contains(&domain) || state.discovered.contains(&domain) {
                false
            } else if state.discovered.len() >= self.options.max_throttled_domains {
                return Ok(None);
            } else {
                state.discovered.insert(domain.clone());
                state.discoveries += 1;
                true
            }
        };
        if newly_discovered && let Some(Some(store)) = self.ready.get() {
            // Saved before the request lands in the domain's queue: a crash in between would leave
            // that queue with nothing to reopen it.
            let mut saved = self.saved_discoveries.lock().await;
            let (discoveries, discovered) = {
                let state = self.state.lock();
                (state.discoveries, state.discovered.iter().cloned().collect::<Vec<String>>())
            };
            if *saved < discoveries {
                store.set_value(&self.persist_state_key, &discovered).await?;
                *saved = discoveries;
            }
        }
        let queue: Arc<dyn RequestManager> = self.queue_for(&domain).await?;
        Ok(Some(queue))
    }

    /// The error for a request of `url`, whose domain would be one more than
    /// `max_throttled_domains`.
    fn domain_limit_error(&self, url: &str) -> StorageError {
        self.domains_limit_error(&[self.domain_of(url).unwrap_or_default()])
    }

    /// The error for requests of `domains`, the first of which is named, then up to 10 others.
    fn domains_limit_error(&self, domains: &[String]) -> StorageError {
        let (first, rest) = domains.split_first().map_or(("", &[][..]), |(first, rest)| (first.as_str(), rest));
        let named = &rest[..rest.len().min(10)];
        let ellipsis = if rest.len() > named.len() { ", ..." } else { "" };
        let others = if rest.is_empty() {
            String::new()
        } else {
            format!(" (and {} other new domain(s): {}{ellipsis})", rest.len(), named.join(", "))
        };
        StorageError::InvalidArgument(format!(
            "Refusing to throttle \"{first}\"{others}: {} domains are already being throttled \
             (`maxThrottledDomains`). Each of them holds a request queue of its own, so a crawl that keeps \
             discovering new domains will bury the storage backend in them. Narrow the crawl down, pace it with \
             `maxRequestsPerMinute` instead, or raise `maxThrottledDomains` if you are prepared to pay for it.",
            self.options.max_throttled_domains
        ))
    }

    async fn holding(&self, request: &Request) -> StorageResult<Arc<dyn RequestManager>> {
        let key = request.id.clone().unwrap_or_else(|| request.unique_key.clone());
        let from_inner = self.state.lock().in_flight_from_inner.remove(&key);
        if from_inner {
            return self.inner().await;
        }
        self.select(&request.url).await?.ok_or_else(|| self.domain_limit_error(&request.url))
    }

    fn record_rate_limit(&self, url: &str, wait: Option<Duration>) -> bool {
        let Some(domain) = self.domain_of(url) else { return false };
        let mut state = self.state.lock();
        let Some(domain_state) = state.states.get_mut(&domain) else { return false };
        let now = now_millis();
        // Before the burst suppression: a suppressed 429 is still the domain turning us away.
        domain_state.last_rate_limited_at = now;
        if domain_state.rate_limited_since == 0 {
            domain_state.rate_limited_since = now;
        }
        if now < domain_state.backoff_until {
            return true;
        }
        if now >= domain_state.backoff_decays_at {
            domain_state.consecutive_429_count = 0;
        }
        domain_state.consecutive_429_count += 1;
        let base = self.options.base_delay.as_millis() as i64;
        let mut delay = match wait {
            Some(wait) => wait.as_millis() as i64,
            None => base.saturating_mul(1i64 << (domain_state.consecutive_429_count - 1).min(40)),
        };
        let max = self.options.max_delay.as_millis() as i64;
        if delay > max {
            let source = if wait.is_some() { "requested wait" } else { "exponential backoff" };
            tracing::warn!(
                "Capping {source} delay of {:.1}s for domain \"{domain}\" to max_delay ({:.1}s); the domain may \
                 continue to rate-limit. Consider increasing max_delay if this recurs.",
                delay as f64 / 1000.0,
                max as f64 / 1000.0
            );
            delay = max;
        }
        domain_state.backoff_until = now + delay;
        domain_state.backoff_decays_at = domain_state.backoff_until + delay;
        domain_state.rate_limit_epoch += 1;
        domain_state.concurrency_cap = Some(f64::from((domain_state.in_flight / 2).max(1)));
        tracing::info!(
            "Rate limit (429) detected for domain \"{domain}\" (consecutive: {}, delay: {:.1}s)",
            domain_state.consecutive_429_count,
            delay as f64 / 1000.0
        );
        true
    }

    /// A request of the domain of `url` got through, which ends its run of 429s, both the stall timing and
    /// the count the backoff doubles for, and raises the domain's concurrency cap by `1 / cap` when the
    /// request was dispatched after the last 429.
    fn record_progress(&self, url: &str, released: Option<(String, u64)>) {
        let mut state = self.state.lock();
        let domain_state = match &released {
            Some((domain, _)) => state.states.get_mut(domain),
            None => self.domain_of(url).and_then(|domain| state.states.get_mut(&domain)),
        };
        let Some(domain_state) = domain_state else { return };
        domain_state.rate_limited_since = 0;
        domain_state.consecutive_429_count = 0;
        if let (Some(cap), Some((_, epoch))) = (domain_state.concurrency_cap, released)
            && epoch == domain_state.rate_limit_epoch
        {
            domain_state.concurrency_cap = Some(cap + 1.0 / cap);
        }
    }

    /// Counts `request` in flight for `domain` (whose count the caller already raised), replacing
    /// an earlier dispatch of the same request.
    fn track_in_flight(state: &mut Inner, request: &Request, domain: &str) {
        let key = request.id.clone().unwrap_or_else(|| request.unique_key.clone());
        let epoch = state.states.get(domain).map_or(0, |s| s.rate_limit_epoch);
        if let Some((previous, _)) = state.in_flight_by_request.insert(key, (domain.to_owned(), epoch))
            && let Some(previous) = state.states.get_mut(&previous)
        {
            previous.in_flight = previous.in_flight.saturating_sub(1);
        }
    }

    /// Stops counting `request` in flight; its domain and dispatch epoch, if it was counted.
    fn release_in_flight(&self, request: &Request) -> Option<(String, u64)> {
        let key = request.id.clone().unwrap_or_else(|| request.unique_key.clone());
        let mut state = self.state.lock();
        let (domain, epoch) = state.in_flight_by_request.remove(&key)?;
        if let Some(domain_state) = state.states.get_mut(&domain) {
            domain_state.in_flight = domain_state.in_flight.saturating_sub(1);
        }
        Some((domain, epoch))
    }

    /// Whether any domain may end up throttled: listed up front, or discovered as the crawl runs.
    fn throttling_enabled(&self) -> bool {
        match &self.options.domains {
            ThrottledDomains::All => true,
            ThrottledDomains::List(domains) => !domains.is_empty(),
        }
    }

    /// Fails unless a signal scoped to `scope` can be honoured as declared or wider
    /// (`#assertScopeHonourable`): [`ThrottleBy`] is the widest group this manager can hold back,
    /// so a wider or unknown scope would leave part of what it covers unpaced.
    fn check_scope(&self, scope: Option<&PacingScope>) -> StorageResult<()> {
        let throttle_by = match self.options.throttle_by {
            ThrottleBy::Hostname => "hostname",
            ThrottleBy::RegistrableDomain => "registrableDomain",
        };
        let scope = match scope {
            None => return Ok(()),
            Some(PacingScope::Hostname) if self.options.throttle_by == ThrottleBy::RegistrableDomain => {
                tracing::debug!(
                    "Applying a pacing signal scoped to \"hostname\" across the whole registrable domain, because that \
                     is how this manager groups requests (`throttleBy`). Sibling subdomains are paced with it."
                );
                return Ok(());
            }
            Some(PacingScope::Hostname) => "hostname",
            Some(PacingScope::RegistrableDomain) => "registrableDomain",
            Some(PacingScope::Other(scope)) => scope.as_str(),
        };
        if scope == throttle_by {
            return Ok(());
        }
        let hint = if scope == "registrableDomain" {
            "Set `throttleBy: \"registrableDomain\"` to group requests that way.".to_owned()
        } else {
            format!(
                "This manager only understands the scopes \"hostname\" and \"registrableDomain\"; pace by \"{scope}\" \
                 with a request manager that groups requests by it."
            )
        };
        Err(StorageError::InvalidArgument(format!(
            "Cannot honour a pacing signal scoped to \"{scope}\": this manager groups requests by \"{throttle_by}\" and \
             holds one request queue per group, so that is the widest scope it can hold back at once. Applying the \
             signal anyway would leave part of what it covers unpaced. {hint}"
        )))
    }

    async fn fetch_from_inner(&self) -> StorageResult<Option<Request>> {
        for _ in 0..MAX_INNER_MIGRATIONS {
            let Some(mut request) = self.inner().await?.fetch_next_request().await? else { return Ok(None) };
            let max_stall = self.options.max_domain_stall.as_millis() as i64;
            {
                let mut state = self.state.lock();
                let domain = self.domain_of(&request.url).filter(|domain| state.states.contains_key(domain));
                let Some(domain) = domain else { return Ok(Some(request)) };
                let domain_state = state.states.get_mut(&domain).expect("checked above");
                if domain_state.is_dispatchable(now_millis(), max_stall) {
                    domain_state.in_flight += 1;
                    Self::track_in_flight(&mut state, &request, &domain);
                    return Ok(Some(request));
                }
            }
            // Its domain is held back, or at its concurrency cap: move it to the domain's queue.
            let target = match self.select(&request.url).await? {
                Some(target) => target,
                None => {
                    self.inner().await?.reclaim_request(&request, true).await?;
                    return Err(self.domain_limit_error(&request.url));
                }
            };
            let mut moved = request.clone();
            moved.id = None;
            if let Err(err) = target.add_request(moved, false).await {
                self.inner().await?.reclaim_request(&request, true).await?;
                return Err(err);
            }
            self.inner().await?.mark_request_as_handled(&mut request).await?;
            self.state.lock().migrated_from_inner += 1;
        }
        Ok(None)
    }

    /// Adds one batch, routed by domain: each target adds its slice as one batch. Requests of
    /// domains over `max_throttled_domains` are refused after the others are added.
    async fn add_batch(&self, chunk: Vec<Request>, forefront: bool) -> StorageResult<Vec<ProcessedRequest>> {
        let mut groups: Vec<(Arc<dyn RequestManager>, Vec<Request>)> = Vec::new();
        // Collected, not refused on sight, so that an overflow does not discard the requests that fit.
        let mut overflowing = IndexSet::new();
        for request in chunk {
            let Some(manager) = self.select(&request.url).await? else {
                overflowing.insert(self.domain_of(&request.url).unwrap_or_default());
                continue;
            };
            match groups
                .iter_mut()
                .find(|(existing, _)| std::ptr::addr_eq(Arc::as_ptr(existing), Arc::as_ptr(&manager)))
            {
                Some((_, slice)) => slice.push(request),
                None => groups.push((manager, vec![request])),
            }
        }
        let results = futures::future::try_join_all(groups.into_iter().map(|(manager, slice)| async move {
            let options = AddRequestsBatchedOptions {
                forefront,
                // The slice is one batch already, and is needed added before the next one.
                batch_size: slice.len(),
                wait_for_all_requests_to_be_added: true,
                ..AddRequestsBatchedOptions::default()
            };
            manager.add_requests_batched(slice.into(), options).await
        }))
        .await?;
        if !overflowing.is_empty() {
            return Err(self.domains_limit_error(&Vec::from_iter(overflowing)));
        }
        Ok(results.into_iter().flat_map(|result| result.added_requests).collect())
    }

    fn fetchable_domains(&self) -> Vec<(String, Arc<RequestQueue>)> {
        let state = self.state.lock();
        let now = now_millis();
        let max_stall = self.options.max_domain_stall.as_millis() as i64;
        let mut domains: Vec<(i64, String, Arc<RequestQueue>)> = state
            .states
            .iter()
            .filter(|(_, s)| s.is_dispatchable(now, max_stall))
            .filter_map(|(domain, s)| Some((s.throttled_until(), domain.clone(), state.queues.get(domain)?.clone())))
            .collect();
        // Stable, so equal deadlines keep the insertion order.
        domains.sort_by_key(|(until, _, _)| *until);
        domains.into_iter().map(|(_, domain, queue)| (domain, queue)).collect()
    }

    fn all_queues(&self) -> Vec<Arc<RequestQueue>> {
        self.state.lock().queues.values().cloned().collect()
    }
}

fn domain_key(host: &str, throttle_by: ThrottleBy) -> String {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    match throttle_by {
        ThrottleBy::Hostname => host,
        ThrottleBy::RegistrableDomain => registrable_domain(&host).unwrap_or(host),
    }
}

#[async_trait]
impl RequestLoader for ThrottlingRequestManager {
    async fn fetch_next_request(&self) -> StorageResult<Option<Request>> {
        self.0.ensure_ready().await?;
        let max_stall = self.0.options.max_domain_stall.as_millis() as i64;
        for (domain, queue) in self.0.fetchable_domains() {
            // Armed before fetching, so that a concurrent fetch cannot dispatch to the domain in the
            // same window or past its concurrency cap. `last_dispatched_at` waits for a request.
            let now = now_millis();
            let (before, reservation) = {
                let mut state = self.0.state.lock();
                let min = state.min_crawl_delay;
                let Some(domain_state) = state.states.get_mut(&domain) else { continue };
                if !domain_state.is_dispatchable(now, max_stall) {
                    continue;
                }
                let before = domain_state.crawl_delay_until;
                let mut reservation = None;
                let delay = domain_state.crawl_delay(min);
                if delay > 0 {
                    domain_state.crawl_delay_reservation += 1;
                    reservation = Some(domain_state.crawl_delay_reservation);
                    domain_state.crawl_delay_until = now + delay;
                }
                domain_state.in_flight += 1;
                (before, reservation)
            };
            let fetched = queue.fetch_next_request().await;
            let mut state = self.0.state.lock();
            let min = state.min_crawl_delay;
            if let Ok(Some(request)) = &fetched {
                Shared::track_in_flight(&mut state, request, &domain);
                if let Some(domain_state) = state.states.get_mut(&domain) {
                    domain_state.last_dispatched_at = Some(domain_state.last_dispatched_at.unwrap_or(0).max(now));
                    let delay = domain_state.crawl_delay(min);
                    if delay > 0 {
                        domain_state.crawl_delay_until = domain_state.crawl_delay_until.max(now + delay);
                    }
                }
            } else if let Some(domain_state) = state.states.get_mut(&domain) {
                domain_state.in_flight = domain_state.in_flight.saturating_sub(1);
                if reservation.is_some_and(|reservation| reservation == domain_state.crawl_delay_reservation) {
                    // Gives back this fetch's reservation, unless a newer one or a purge replaced it,
                    // keeping a raised crawl delay anchored to the last real dispatch.
                    let delay = domain_state.crawl_delay(min);
                    let last_dispatch_floor = match domain_state.last_dispatched_at {
                        Some(at) if delay > 0 => at + delay,
                        _ => 0,
                    };
                    domain_state.crawl_delay_until = before.max(last_dispatch_floor);
                }
            }
            drop(state);
            if let Some(request) = fetched? {
                return Ok(Some(request));
            }
        }
        let request = self.0.fetch_from_inner().await?;
        if let Some(request) = &request {
            let key = request.id.clone().unwrap_or_else(|| request.unique_key.clone());
            self.0.state.lock().in_flight_from_inner.insert(key);
            // Requests never routed by domain (a request list, a `requestsFromUrl` expansion) are
            // handed out as fast as the crawler asks: there is no domain queue to hold them in.
            if self.0.throttles_every_domain() && !self.0.warned_inner_not_throttled.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    "Requests read directly from the wrapped request manager (for instance from a `RequestList` or a \
                     `requestsFromUrl` list) are not throttled, because they are not stored per domain. Enqueue them \
                     through the crawler - `crawler.run(requests)` or `crawler.addRequests()` - to have their \
                     domains paced."
                );
            }
        }
        Ok(request)
    }

    async fn mark_request_as_handled(&self, request: &mut Request) -> StorageResult<Option<RequestQueueOperationInfo>> {
        let manager = self.0.holding(request).await?;
        let released = self.0.release_in_flight(request);
        // Succeeded or out of retries, the domain answered either way.
        self.0.record_progress(&request.url, released);
        manager.mark_request_as_handled(request).await
    }

    /// Ready when the inner manager or a domain that is not held back has a request; otherwise
    /// waiting until the earliest held-back domain with work left may be fetched again; otherwise
    /// stalled when a domain rate-limited every request for longer than `max_domain_stall`, and
    /// still does.
    async fn check_readiness(&self) -> StorageResult<RequestSourceStatus> {
        self.0.ensure_ready().await?;
        let now = now_millis();
        let max_stall = self.0.options.max_domain_stall.as_millis() as i64;
        let mut dispatchable = Vec::new();
        let mut stall_candidates = Vec::new();
        let mut cooling: Vec<(i64, Arc<RequestQueue>)> = Vec::new();
        let mut has_capped_domain = false;
        {
            let state = self.0.state.lock();
            for (domain, domain_state) in &state.states {
                // A crawl delay can give a domain a clock before it has a queue.
                let Some(queue) = state.queues.get(domain) else { continue };
                if domain_state.is_stalling(now, max_stall) {
                    // Not dispatchable even when its backoff lapsed: that is what it does between 429s.
                    stall_candidates.push((domain.clone(), domain_state.rate_limited_since, queue.clone()));
                    continue;
                }
                let until = domain_state.throttled_until();
                if now < until {
                    cooling.push((until, queue.clone()));
                } else if domain_state.is_at_concurrency_cap() {
                    // Waits for a request in flight to settle, which has no deadline.
                    has_capped_domain = true;
                } else {
                    dispatchable.push(queue.clone());
                }
            }
        }

        let mut probed = self.0.inner().await?.check_readiness().await?;
        for queue in dispatchable {
            probed = probed.join(queue.check_readiness().await?);
        }
        if has_capped_domain {
            probed = probed.join(RequestSourceStatus::Waiting { ready_at: None });
        }
        // Anything dispatchable outranks a stalled or held-back domain.
        if probed == RequestSourceStatus::Ready {
            return Ok(probed);
        }

        // A cooling domain with nothing left to dispatch is nothing to wait for. In deadline order,
        // the first with work left is the earliest wake-up.
        cooling.sort_by_key(|(until, _)| *until);
        for (until, queue) in cooling {
            if queue.check_readiness().await? != RequestSourceStatus::Finished {
                let wait = Duration::from_millis(u64::try_from(until - now).unwrap_or(0));
                let waiting = RequestSourceStatus::Waiting { ready_at: Some(std::time::Instant::now() + wait) };
                return Ok(probed.join(waiting));
            }
        }
        // Batches still being added in the background are work no queue shows yet.
        if self.0.in_progress_batches.any() && probed == RequestSourceStatus::Finished {
            return Ok(RequestSourceStatus::Waiting { ready_at: None });
        }

        let mut stalled = Vec::new();
        for (domain, since, queue) in stall_candidates {
            if queue.check_readiness().await? == RequestSourceStatus::Ready {
                stalled.push(format!("\"{domain}\" ({}s)", (now - since) / 1000));
            }
        }
        if !stalled.is_empty() {
            return Ok(probed.join(RequestSourceStatus::Stalled {
                reason: format!(
                    "{} rate-limited every request for longer than max_domain_stall ({}s). Waiting longer will not \
                     help - lower the crawler's concurrency, or drop these domains. Their requests are still queued, \
                     so re-running with `purge_on_start` disabled will resume them if the rate limit lifts.",
                    stalled.join(", "),
                    max_stall / 1000
                ),
            }));
        }

        Ok(probed)
    }

    async fn handled_count(&self) -> StorageResult<u64> {
        self.0.ensure_ready().await?;
        let mut total = self.0.inner().await?.handled_count().await?;
        for queue in self.0.all_queues() {
            total += queue.handled_count().await?;
        }
        Ok(total.saturating_sub(self.0.state.lock().migrated_from_inner))
    }

    async fn total_count(&self) -> StorageResult<u64> {
        self.0.ensure_ready().await?;
        let mut total = self.0.inner().await?.total_count().await?;
        for queue in self.0.all_queues() {
            total += queue.total_count().await?;
        }
        Ok(total.saturating_sub(self.0.state.lock().migrated_from_inner))
    }

    async fn pending_count(&self) -> StorageResult<u64> {
        self.0.ensure_ready().await?;
        let mut total = self.0.inner().await?.pending_count().await?;
        for queue in self.0.all_queues() {
            total += queue.pending_count().await?;
        }
        Ok(total)
    }
}

#[async_trait]
impl RequestManager for ThrottlingRequestManager {
    /// Empties the per-domain queues and their pacing (the domains' crawl delays stay), then the
    /// wrapped manager, as in JS.
    async fn purge(&self) -> StorageResult<()> {
        self.0.ensure_ready().await?;
        for queue in self.0.all_queues() {
            RequestManager::purge(&*queue).await?;
        }
        {
            let mut state = self.0.state.lock();
            state.migrated_from_inner = 0;
            state.in_flight_from_inner.clear();
            state.in_flight_by_request.clear();
            for domain in state.states.values_mut() {
                *domain = DomainState {
                    declared_crawl_delay: domain.declared_crawl_delay,
                    // Bumped, so that a fetch in progress does not roll the reset back.
                    crawl_delay_reservation: domain.crawl_delay_reservation + 1,
                    ..DomainState::default()
                };
            }
        }
        self.0.inner().await?.purge().await
    }

    /// Drops the wrapped manager and every domain queue (`drop`), opening the wrapped one first.
    async fn drop_storage(&self) -> StorageResult<()> {
        // The queues of the saved domains are opened, to be dropped too.
        self.0.ensure_ready().await?;
        let inner = self.0.inner().await?;
        let queues = self.0.all_queues();
        inner.drop_storage().await?;
        for queue in queues {
            queue.drop_storage().await?;
        }
        let mut state = self.0.state.lock();
        state.queues.clear();
        drop(state);
        Ok(())
    }

    /// Adds the request to the manager of its domain (`addRequest`).
    async fn add_request(&self, request: Request, forefront: bool) -> StorageResult<RequestQueueOperationInfo> {
        self.0.ensure_ready().await?;
        let manager = self.0.select(&request.url).await?.ok_or_else(|| self.0.domain_limit_error(&request.url))?;
        manager.add_request(request, forefront).await
    }

    /// Adds the requests in batches, each routed by domain (`addRequestsBatched`).
    async fn add_requests_batched(
        &self,
        requests: RequestStream,
        options: AddRequestsBatchedOptions,
    ) -> StorageResult<AddRequestsBatchedResult> {
        self.0.ensure_ready().await?;
        let shared = self.0.clone();
        let forefront = options.forefront;
        drain_request_batches(requests, &options, &self.0.in_progress_batches, move |chunk, _| {
            let shared = shared.clone();
            async move { shared.add_batch(chunk, forefront).await }
        })
        .await
    }

    async fn reclaim_request(
        &self,
        request: &Request,
        forefront: bool,
    ) -> StorageResult<Option<RequestQueueOperationInfo>> {
        let manager = self.0.holding(request).await?;
        self.0.release_in_flight(request);
        manager.reclaim_request(request, forefront).await
    }

    /// Extends the lock where the request is held, without consuming the marker that routes
    /// `mark_request_as_handled` and `reclaim_request` later.
    async fn extend_request_processing_time(&self, request: &Request, by: Duration) -> StorageResult<bool> {
        let key = request.id.clone().unwrap_or_else(|| request.unique_key.clone());
        let from_inner = self.0.state.lock().in_flight_from_inner.contains(&key);
        let manager = if from_inner {
            self.0.inner().await?
        } else {
            self.0.select(&request.url).await?.ok_or_else(|| self.0.domain_limit_error(&request.url))?
        };
        manager.extend_request_processing_time(request, by).await
    }

    async fn set_expected_request_processing_time(&self, duration: Duration) -> StorageResult<()> {
        *self.0.expected_processing_time.lock() = Some(duration);
        for queue in self.0.all_queues() {
            queue.set_expected_request_processing_time(duration).await?;
        }
        // Not worth opening a lazily opened inner manager for: it is set when it opens.
        match self.0.inner_manager.get() {
            Some(inner) => inner.set_expected_request_processing_time(duration).await,
            None => Ok(()),
        }
    }

    fn record_pacing_signal(&self, signal: &PacingSignal) -> StorageResult<bool> {
        match signal {
            PacingSignal::MinIntervalEverywhere { interval, scope } => {
                // Before the scope check: a manager that paces nothing has no grouping worth
                // objecting about, and `false` lets the caller pace it from outside.
                if !self.0.throttling_enabled() {
                    return Ok(false);
                }
                self.0.check_scope(scope.as_ref())?;
                if let ThrottledDomains::List(domains) = &self.0.options.domains {
                    return Err(StorageError::InvalidArgument(format!(
                        "Cannot honour a crawl-delay floor covering every domain: this manager only paces the domains \
                         it was given ({}), so everything else would run unpaced. Set `domains: 'all'` to pace \
                         whatever the crawl encounters, or declare the floor on this manager yourself via \
                         `minCrawlDelaySecs`.",
                        domains.join(", ")
                    )));
                }
                let mut state = self.0.state.lock();
                state.min_crawl_delay = state.min_crawl_delay.max(interval.as_millis() as i64);
                tracing::debug!(
                    "Crawl-delay floor for every domain set to {:.1}s",
                    state.min_crawl_delay as f64 / 1000.0
                );
                Ok(true)
            }
            PacingSignal::RateLimited { url, wait, scope } => {
                self.0.check_scope(scope.as_ref())?;
                Ok(self.0.record_rate_limit(url, *wait))
            }
            PacingSignal::MinInterval { url, interval, scope } => {
                self.0.check_scope(scope.as_ref())?;
                let Some(domain) = self.0.domain_of(url).filter(|domain| self.0.is_throttled_domain(domain)) else {
                    return Ok(false);
                };
                let interval = interval.as_millis() as i64;
                let mut state = self.0.state.lock();
                let min = state.min_crawl_delay;
                let domain_state = state.states.entry(domain.clone()).or_default();
                // The longest wins, and an active cooldown is stretched from the last dispatch to match.
                if domain_state.declared_crawl_delay.is_none_or(|declared| interval > declared) {
                    let verb = if domain_state.declared_crawl_delay.is_none() { "Set" } else { "Raised" };
                    domain_state.declared_crawl_delay = Some(interval);
                    tracing::debug!("{verb} crawl-delay for domain \"{domain}\" to {:.1}s", interval as f64 / 1000.0);
                    if let Some(at) = domain_state.last_dispatched_at {
                        let delay = domain_state.crawl_delay(min);
                        if delay > 0 {
                            domain_state.crawl_delay_until = domain_state.crawl_delay_until.max(at + delay);
                        }
                    }
                }
                Ok(true)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Adds requests one by one, as the batch adds of the tests before `add_request`.
    #[async_trait]
    trait AddAll {
        async fn add_requests(&self, requests: Vec<Request>, forefront: bool) -> StorageResult<()>;
    }

    #[async_trait]
    impl AddAll for ThrottlingRequestManager {
        async fn add_requests(&self, requests: Vec<Request>, forefront: bool) -> StorageResult<()> {
            for request in requests {
                self.add_request(request, forefront).await?;
            }
            Ok(())
        }
    }
    use crawlee_core::RequestSourceStatus;

    #[test]
    fn domain_keys() {
        assert_eq!(domain_key("WWW.Example.co.uk.", ThrottleBy::Hostname), "www.example.co.uk");
        assert_eq!(domain_key("www.example.co.uk", ThrottleBy::RegistrableDomain), "example.co.uk");
    }

    async fn manager(options: ThrottlingOptions) -> ThrottlingRequestManager {
        let services = Services::in_memory();
        let inner = Arc::new(services.open_request_queue(&StorageIdentifier::Default).await.unwrap());
        ThrottlingRequestManager::new(options, &services, inner).unwrap()
    }

    /// The id names the per-domain queues, with its `-` escaped, and the saved domains.
    #[tokio::test]
    async fn the_id_names_the_queues_and_the_saved_domains() {
        let services = Services::in_memory();
        let options = ThrottlingOptions {
            domains: ThrottledDomains::List(vec!["a.test".into()]),
            id: Some("my-crawler".into()),
            ..Default::default()
        };
        let manager = ThrottlingRequestManager::with_default_queue(options, &services).unwrap();
        assert_eq!(manager.id(), "my-crawler");
        assert_eq!(manager.0.persist_state_key, "CRAWLEE_THROTTLED_DOMAINS_my-crawler");
        manager.add_requests(vec!["https://a.test/1".into()], false).await.unwrap();
        let alias = StorageIdentifier::Alias("throttled-my%2Dcrawler-a.test".into());
        assert_eq!(services.open_request_queue(&alias).await.unwrap().total_count().await.unwrap(), 1);

        // Without one, managers number themselves.
        let first = ThrottlingRequestManager::with_default_queue(ThrottlingOptions::default(), &services).unwrap();
        let second = ThrottlingRequestManager::with_default_queue(ThrottlingOptions::default(), &services).unwrap();
        assert_ne!(first.id(), second.id());
        assert_eq!(second.0.persist_state_key, format!("CRAWLEE_THROTTLED_DOMAINS_{}", second.id()));
    }

    /// Dropping a manager drops the queues of the domains saved by an earlier run too.
    #[tokio::test]
    async fn dropping_a_reopened_manager_drops_its_saved_queues() {
        let services = Services::in_memory();
        let open = || {
            let options = ThrottlingOptions { id: Some("reopened".into()), ..Default::default() };
            ThrottlingRequestManager::with_default_queue(options, &services).unwrap()
        };
        open().add_requests(vec!["https://a.test/1".into()], false).await.unwrap();
        assert_eq!(open().pending_count().await.unwrap(), 1);
        open().drop_storage().await.unwrap();
        assert_eq!(open().pending_count().await.unwrap(), 0);
    }

    #[test]
    fn options_are_validated_as_in_js() {
        let options = ThrottlingOptions {
            domains: ThrottledDomains::List(vec!["a.test".into(), String::new()]),
            base_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
            max_domain_stall: Duration::ZERO,
            max_throttled_domains: 0,
            persist_state_key: Some(String::new()),
            ..Default::default()
        };
        let error = ThrottlingRequestManager::with_default_queue(options, &Services::in_memory()).unwrap_err();
        let expected = [
            "Too small: expected string to have >=1 characters at `domains[1]`, got `''`",
            "Expected a number greater than 0 at `baseDelaySecs`, got `0`",
            "Expected a number greater than 0 at `maxDelaySecs`, got `0`",
            "Expected a number greater than 0 at `maxDomainStallSecs`, got `0`",
            "Expected a number greater than 0 at `maxThrottledDomains`, got `0`",
            "Too small: expected string to have >=1 characters at `persistStateKey`, got `''`",
        ]
        .map(|issue| format!("{issue} in `ThrottlingRequestManagerOptions`"));
        assert_eq!(error.to_string(), expected.join("\n"));
    }

    #[tokio::test]
    async fn the_default_queue_is_opened_on_first_use() {
        let services = Services::in_memory();
        let options =
            ThrottlingOptions { domains: ThrottledDomains::List(vec!["a.test".into()]), ..Default::default() };
        let manager = ThrottlingRequestManager::with_default_queue(options, &services).unwrap();
        assert!(manager.inner().is_none(), "not opened by the constructor");
        // Telling it something does not open it either; it is applied once it opens.
        manager.set_expected_request_processing_time(Duration::from_secs(7)).await.unwrap();
        assert!(manager.inner().is_none());

        manager.add_requests(vec!["https://a.test/1".into(), "https://b.test/1".into()], false).await.unwrap();
        let inner = manager.inner().expect("opened by the first add").clone();
        let default_queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
        assert_eq!(default_queue.total_count().await.unwrap(), 1, "b.test went to the default queue");
        assert_eq!(inner.total_count().await.unwrap(), 1);
        assert_eq!(manager.total_count().await.unwrap(), 2);
    }

    #[tokio::test]
    async fn a_factory_inner_is_opened_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let services = Services::in_memory();
        let opened = Arc::new(AtomicUsize::new(0));
        let factory: InnerFactory = {
            let (services, opened) = (services.clone(), opened.clone());
            Arc::new(move || {
                let (services, opened) = (services.clone(), opened.clone());
                Box::pin(async move {
                    opened.fetch_add(1, Ordering::SeqCst);
                    let queue: Arc<dyn RequestManager> =
                        Arc::new(services.open_request_queue(&StorageIdentifier::name("inner")).await?);
                    Ok(queue)
                })
            })
        };
        let manager =
            ThrottlingRequestManager::with_inner_factory(ThrottlingOptions::default(), &services, factory).unwrap();
        assert_eq!(opened.load(Ordering::SeqCst), 0);
        // Counts include the wrapped manager, so they open it.
        assert_eq!(manager.pending_count().await.unwrap(), 0);
        manager.add_requests(vec!["https://b.test/1".into()], false).await.unwrap();
        let mut request = manager.fetch_next_request().await.unwrap().unwrap();
        manager.mark_request_as_handled(&mut request).await.unwrap();
        assert_eq!(opened.load(Ordering::SeqCst), 1);
        assert_eq!(manager.handled_count().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn backoff_holds_a_domain_back_and_doubles() {
        let manager = manager(ThrottlingOptions::default()).await;
        manager
            .add_requests(vec!["https://a.test/1".into(), "https://a.test/2".into(), "https://b.test/1".into()], false)
            .await
            .unwrap();

        let mut first = manager.fetch_next_request().await.unwrap().unwrap();
        assert!(
            manager
                .record_pacing_signal(&PacingSignal::RateLimited { url: first.url.clone(), wait: None, scope: None })
                .unwrap()
        );
        manager.reclaim_request(&first, true).await.unwrap();

        // a.test is held back; b.test is not.
        let next = manager.fetch_next_request().await.unwrap().unwrap();
        assert_eq!(next.url, "https://b.test/1");
        assert!(manager.fetch_next_request().await.unwrap().is_none());
        assert!(manager.check_readiness().await.unwrap() != RequestSourceStatus::Ready);
        assert!(manager.check_readiness().await.unwrap() != RequestSourceStatus::Finished);

        let until = manager.0.state.lock().states["a.test"].backoff_until;
        assert!((until - now_millis() - 2000).abs() < 200, "base delay 2 s");
        // While backing off, further 429s do not extend it.
        assert!(
            manager
                .record_pacing_signal(&PacingSignal::RateLimited { url: first.url.clone(), wait: None, scope: None })
                .unwrap()
        );
        assert_eq!(manager.0.state.lock().states["a.test"].consecutive_429_count, 1);
        // The next one after the backoff doubles it.
        manager.0.state.lock().states.get_mut("a.test").unwrap().backoff_until = 0;
        manager
            .record_pacing_signal(&PacingSignal::RateLimited { url: first.url.clone(), wait: None, scope: None })
            .unwrap();
        let state = manager.0.state.lock().states["a.test"].clone();
        assert_eq!(state.consecutive_429_count, 2);
        assert!((state.backoff_until - now_millis() - 4000).abs() < 200);

        manager.0.state.lock().states.get_mut("a.test").unwrap().backoff_until = 0;
        first = manager.fetch_next_request().await.unwrap().unwrap();
        assert_eq!(first.url, "https://a.test/1", "reclaimed to the front");
    }

    #[tokio::test]
    async fn retry_after_and_crawl_delay() {
        let manager = manager(ThrottlingOptions { max_delay: Duration::from_secs(10), ..Default::default() }).await;
        manager.add_requests(vec!["https://a.test/1".into(), "https://a.test/2".into()], false).await.unwrap();
        assert!(
            manager
                .record_pacing_signal(&PacingSignal::MinInterval {
                    url: "https://a.test/".into(),
                    interval: Duration::from_secs(5),
                    scope: Some(PacingScope::Hostname),
                })
                .unwrap()
        );
        assert!(manager.fetch_next_request().await.unwrap().is_some());
        assert!(manager.fetch_next_request().await.unwrap().is_none(), "crawl delay between the two");

        let state = manager.0.state.lock().states["a.test"].clone();
        assert!((state.crawl_delay_until - now_millis() - 5000).abs() < 200);
        manager
            .record_pacing_signal(&PacingSignal::RateLimited {
                url: "https://a.test/1".into(),
                wait: Some(Duration::from_secs(30)),
                scope: None,
            })
            .unwrap();
        let state = manager.0.state.lock().states["a.test"].clone();
        assert!((state.backoff_until - now_millis() - 10_000).abs() < 200, "capped at max_delay");
    }

    /// A rate limit scoped wider than the manager groups requests is an error, as in JS.
    #[tokio::test]
    async fn a_rate_limit_scope_the_manager_cannot_honour_is_an_error() {
        let manager = manager(ThrottlingOptions { throttle_by: ThrottleBy::Hostname, ..Default::default() }).await;
        manager.add_requests(vec!["https://a.test/1".into()], false).await.unwrap();
        for scope in [PacingScope::RegistrableDomain, PacingScope::Other("tenant".into())] {
            let signal = PacingSignal::RateLimited { url: "https://a.test/1".into(), wait: None, scope: Some(scope) };
            let error = manager.record_pacing_signal(&signal).unwrap_err().to_string();
            assert!(error.starts_with("Cannot honour a pacing signal scoped to"), "{error}");
        }
        let hostname = PacingSignal::RateLimited {
            url: "https://a.test/1".into(),
            wait: None,
            scope: Some(PacingScope::Hostname),
        };
        assert!(manager.record_pacing_signal(&hostname).unwrap());
    }

    #[tokio::test]
    async fn listed_domains_only_and_limits() {
        let manager =
            manager(ThrottlingOptions { domains: ThrottledDomains::List(vec!["a.test".into()]), ..Default::default() })
                .await;
        manager.add_requests(vec!["https://a.test/1".into(), "https://c.test/1".into()], false).await.unwrap();
        assert!(
            !manager
                .record_pacing_signal(&PacingSignal::RateLimited {
                    url: "https://c.test/1".into(),
                    wait: None,
                    scope: None
                })
                .unwrap()
        );
        let error = manager
            .record_pacing_signal(&PacingSignal::MinIntervalEverywhere {
                interval: Duration::from_secs(1),
                scope: None,
            })
            .unwrap_err()
            .to_string();
        assert!(error.starts_with("Cannot honour a crawl-delay floor covering every domain"), "{error}");
        assert_eq!(manager.inner().unwrap().handled_count().await.unwrap(), 0);

        let limited = manager_with_limit().await;
        limited.add_requests(vec!["https://a.test/1".into()], false).await.unwrap();
        assert!(limited.add_requests(vec!["https://b.test/1".into()], false).await.is_err());
    }

    #[tokio::test]
    async fn batches_are_routed_by_domain_and_keep_the_manager_unfinished() {
        let manager = manager(ThrottlingOptions::default()).await;
        let options = AddRequestsBatchedOptions {
            batch_size: 1,
            wait_between_batches: Duration::from_millis(200),
            ..Default::default()
        };
        let result = manager
            .add_requests_batched(vec!["https://a.test/1".into(), "https://b.test/1".into()].into(), options)
            .await
            .unwrap();
        assert_eq!(result.added_requests.len(), 1);
        let mut first = manager.fetch_next_request().await.unwrap().unwrap();
        assert_eq!(first.url, "https://a.test/1");
        manager.mark_request_as_handled(&mut first).await.unwrap();
        assert!(
            manager.check_readiness().await.unwrap() != RequestSourceStatus::Finished,
            "a batch is still being added"
        );

        assert_eq!(result.wait_for_all_requests_to_be_added.unwrap().await.unwrap().unwrap().len(), 1);
        let mut second = manager.fetch_next_request().await.unwrap().unwrap();
        assert_eq!(second.url, "https://b.test/1");
        manager.mark_request_as_handled(&mut second).await.unwrap();
        assert_eq!(manager.check_readiness().await.unwrap(), RequestSourceStatus::Finished);
        assert!(manager.0.state.lock().queues.contains_key("b.test"), "routed to the domain's queue");

        let options = AddRequestsBatchedOptions {
            max_new_requests: Some(1),
            wait_for_all_requests_to_be_added: true,
            ..Default::default()
        };
        let result = manager
            .add_requests_batched(
                vec!["https://a.test/1".into(), "https://a.test/2".into(), "https://c.test/1".into()].into(),
                options,
            )
            .await
            .unwrap();
        assert_eq!(result.added_requests.iter().filter(|added| !added.was_already_present).count(), 1);
        assert_eq!(result.requests_over_limit.len(), 1);
    }

    #[tokio::test]
    async fn progress_resets_the_429_count_and_a_finished_cooling_domain_is_not_waited_for() {
        let manager = manager(ThrottlingOptions::default()).await;
        manager.add_requests(vec!["https://a.test/1".into(), "https://a.test/2".into()], false).await.unwrap();
        let mut first = manager.fetch_next_request().await.unwrap().unwrap();
        manager
            .record_pacing_signal(&PacingSignal::RateLimited { url: first.url.clone(), wait: None, scope: None })
            .unwrap();
        assert_eq!(manager.0.state.lock().states["a.test"].consecutive_429_count, 1);
        manager.mark_request_as_handled(&mut first).await.unwrap();
        assert_eq!(manager.0.state.lock().states["a.test"].consecutive_429_count, 0, "progress resets the count");

        // a.test still cools down and has a request queued: waiting.
        assert!(matches!(manager.check_readiness().await.unwrap(), RequestSourceStatus::Waiting { ready_at: Some(_) }));
        // Once its queue has nothing left, the cooldown is not worth waiting for.
        manager.0.state.lock().states.get_mut("a.test").unwrap().backoff_until = 0;
        let mut second = manager.fetch_next_request().await.unwrap().unwrap();
        manager.0.state.lock().states.get_mut("a.test").unwrap().backoff_until = now_millis() + 60_000;
        manager.mark_request_as_handled(&mut second).await.unwrap();
        assert_eq!(manager.check_readiness().await.unwrap(), RequestSourceStatus::Finished);
    }

    #[tokio::test]
    async fn a_cooling_domain_outranks_a_stalling_one_and_a_stalling_domain_is_not_fetched() {
        let manager = manager(ThrottlingOptions {
            domains: ThrottledDomains::List(vec!["a.test".into(), "b.test".into()]),
            max_domain_stall: Duration::from_secs(10),
            ..Default::default()
        })
        .await;
        manager
            .add_requests(vec!["https://a.test/1".into(), "https://b.test/1".into(), "https://b.test/2".into()], false)
            .await
            .unwrap();
        {
            let mut state = manager.0.state.lock();
            let a = state.states.get_mut("a.test").unwrap();
            a.rate_limited_since = now_millis() - 11_000;
            a.last_rate_limited_at = now_millis();
            let b = state.states.get_mut("b.test").unwrap();
            b.crawl_delay_until = now_millis() + 60_000;
        }
        assert!(matches!(manager.check_readiness().await.unwrap(), RequestSourceStatus::Waiting { .. }));
        assert!(manager.fetch_next_request().await.unwrap().is_none(), "neither a.test nor b.test is fetched");
        manager.0.state.lock().states.get_mut("b.test").unwrap().crawl_delay_until = 0;
        assert_eq!(manager.fetch_next_request().await.unwrap().unwrap().url, "https://b.test/1");
    }

    #[tokio::test]
    async fn a_429_caps_the_requests_in_flight_to_its_domain() {
        let manager = manager(ThrottlingOptions::default()).await;
        let urls: Vec<Request> = (1..=6).map(|n| Request::from(format!("https://a.test/{n}"))).collect();
        manager.add_requests(urls, false).await.unwrap();
        let mut in_flight = Vec::new();
        for _ in 0..4 {
            in_flight.push(manager.fetch_next_request().await.unwrap().unwrap());
        }
        let rate_limited = PacingSignal::RateLimited { url: "https://a.test/1".into(), wait: None, scope: None };
        assert!(manager.record_pacing_signal(&rate_limited).unwrap());
        let state = manager.0.state.lock().states["a.test"].clone();
        assert_eq!((state.in_flight, state.concurrency_cap), (4, Some(2.0)), "half of what was in flight");

        // Once the backoff is over, the domain waits for its requests in flight, with no deadline.
        manager.0.state.lock().states.get_mut("a.test").unwrap().backoff_until = 0;
        assert!(manager.fetch_next_request().await.unwrap().is_none());
        assert_eq!(manager.check_readiness().await.unwrap(), RequestSourceStatus::Waiting { ready_at: None });

        // Requests dispatched before the 429 settle without raising the cap; a reclaim counts once.
        let mut stragglers = in_flight;
        manager.reclaim_request(&stragglers[0], false).await.unwrap();
        manager.reclaim_request(&stragglers[0], false).await.unwrap();
        for request in &mut stragglers[1..3] {
            manager.mark_request_as_handled(request).await.unwrap();
        }
        let state = manager.0.state.lock().states["a.test"].clone();
        assert_eq!((state.in_flight, state.concurrency_cap), (1, Some(2.0)));

        // One more fits under the cap; one dispatched after the 429 raises it by 1 / cap.
        let mut fresh = manager.fetch_next_request().await.unwrap().unwrap();
        assert!(manager.fetch_next_request().await.unwrap().is_none(), "at the cap of 2");
        manager.mark_request_as_handled(&mut fresh).await.unwrap();
        assert_eq!(manager.0.state.lock().states["a.test"].concurrency_cap, Some(2.5));

        manager.purge().await.unwrap();
        let state = manager.0.state.lock().states["a.test"].clone();
        assert_eq!((state.in_flight, state.concurrency_cap, state.rate_limit_epoch), (0, None, 0));
    }

    #[tokio::test]
    async fn the_longest_crawl_delay_wins_and_stretches_the_cooldown() {
        let manager = manager(ThrottlingOptions::default()).await;
        manager.add_requests(vec!["https://a.test/1".into(), "https://a.test/2".into()], false).await.unwrap();
        let declare = |secs| PacingSignal::MinInterval {
            url: "https://a.test/".into(),
            interval: Duration::from_secs(secs),
            scope: None,
        };
        assert!(manager.record_pacing_signal(&declare(1)).unwrap());
        assert!(manager.fetch_next_request().await.unwrap().is_some());
        let dispatched_at = manager.0.state.lock().states["a.test"].last_dispatched_at.unwrap();

        assert!(manager.record_pacing_signal(&declare(5)).unwrap());
        let state = manager.0.state.lock().states["a.test"].clone();
        assert_eq!(state.declared_crawl_delay, Some(5000));
        assert_eq!(state.crawl_delay_until, dispatched_at + 5000, "from the last dispatch");

        assert!(manager.record_pacing_signal(&declare(2)).unwrap());
        assert_eq!(
            manager.0.state.lock().states["a.test"].declared_crawl_delay,
            Some(5000),
            "a shorter one is ignored"
        );
        assert!(manager.fetch_next_request().await.unwrap().is_none());

        manager.purge().await.unwrap();
        let state = manager.0.state.lock().states["a.test"].clone();
        assert_eq!(
            (state.last_dispatched_at, state.crawl_delay_until, state.declared_crawl_delay),
            (None, 0, Some(5000))
        );
    }

    /// Listed domains are read as the hosts of URLs (so in punycode), and a domain that isn't one
    /// fails the construction, as in JS.
    #[tokio::test]
    async fn listed_domains_are_url_hosts() {
        let listed = manager(ThrottlingOptions {
            domains: ThrottledDomains::List(vec!["Bücher.Test".into(), "[::1]".into()]),
            ..Default::default()
        })
        .await;
        let mut keys: Vec<String> = listed.0.state.lock().listed.iter().cloned().collect();
        keys.sort();
        assert_eq!(keys, ["[::1]", "xn--bcher-kva.test"]);

        let services = Services::in_memory();
        let inner = Arc::new(services.open_request_queue(&StorageIdentifier::Default).await.unwrap());
        let options = ThrottlingOptions { domains: ThrottledDomains::List(vec!["::1".into()]), ..Default::default() };
        let error = ThrottlingRequestManager::new(options, &services, inner).unwrap_err().to_string();
        assert!(error.starts_with("\"::1\" is not a valid hostname."), "{error}");
    }

    /// A batch names every domain over the limit; the discovered domains are saved in the order
    /// found; `drop_storage` removes every queue.
    #[tokio::test]
    async fn the_domain_limit_names_the_refused_domains_and_drop_removes_the_queues() {
        let services = Services::in_memory();
        let options = ThrottlingOptions { max_throttled_domains: 2, ..Default::default() };
        let manager = ThrottlingRequestManager::with_default_queue(options, &services).unwrap();
        let urls: Vec<Request> =
            ["https://b.test/", "https://a.test/", "https://c.test/", "https://d.test/", "https://c.test/2"]
                .map(Request::from)
                .into();
        let options = AddRequestsBatchedOptions { wait_for_all_requests_to_be_added: true, ..Default::default() };
        let error = manager.add_requests_batched(urls.into(), options).await.unwrap_err().to_string();
        assert!(
            error.starts_with("Refusing to throttle \"c.test\" (and 1 other new domain(s): d.test): 2 domains are"),
            "{error}"
        );
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        let saved: Vec<String> = store.get_value(&manager.0.persist_state_key).await.unwrap().unwrap();
        assert_eq!(saved, ["b.test", "a.test"]);

        let queue = manager.0.state.lock().queues["a.test"].clone();
        assert_eq!(queue.total_count().await.unwrap(), 1);
        RequestManager::drop_storage(&manager).await.unwrap();
        assert!(manager.0.state.lock().queues.is_empty());
        let alias = StorageIdentifier::Alias(format!("throttled-{}-a.test", manager.id()));
        assert_eq!(services.open_request_queue(&alias).await.unwrap().total_count().await.unwrap(), 0);
    }

    async fn manager_with_limit() -> ThrottlingRequestManager {
        manager(ThrottlingOptions { max_throttled_domains: 1, ..Default::default() }).await
    }

    #[tokio::test]
    async fn a_domain_that_rate_limits_for_too_long_stalls() {
        let manager = manager(ThrottlingOptions {
            domains: ThrottledDomains::List(vec!["a.test".into(), "b.test".into()]),
            max_domain_stall: Duration::from_secs(10),
            ..Default::default()
        })
        .await;
        manager.add_requests(vec!["https://a.test/1".into(), "https://a.test/2".into()], false).await.unwrap();
        let first = manager.fetch_next_request().await.unwrap().unwrap();
        assert!(
            manager
                .record_pacing_signal(&PacingSignal::RateLimited { url: first.url.clone(), wait: None, scope: None })
                .unwrap()
        );
        manager.reclaim_request(&first, true).await.unwrap();
        assert!(matches!(manager.check_readiness().await.unwrap(), RequestSourceStatus::Waiting { ready_at: Some(_) }));

        // Rate-limited without a break for longer than the window, and still at it: stalled, even
        // though its backoff is over.
        {
            let mut state = manager.0.state.lock();
            let domain = state.states.get_mut("a.test").unwrap();
            domain.rate_limited_since = now_millis() - 11_000;
            domain.backoff_until = 0;
        }
        let RequestSourceStatus::Stalled { reason } = manager.check_readiness().await.unwrap() else {
            panic!("not stalled");
        };
        assert!(reason.starts_with("\"a.test\" (11s) rate-limited every request for longer than"), "{reason}");
        assert!(manager.check_readiness().await.unwrap() != RequestSourceStatus::Ready);

        // Another domain with something to fetch masks it.
        manager.add_requests(vec!["https://b.test/1".into()], false).await.unwrap();
        assert_eq!(manager.check_readiness().await.unwrap(), RequestSourceStatus::Ready);
        let mut other = manager.fetch_next_request().await.unwrap().unwrap();
        manager.mark_request_as_handled(&mut other).await.unwrap();

        // A domain quiet for longer than the window is merely being waited out.
        manager.0.state.lock().states.get_mut("a.test").unwrap().last_rate_limited_at = now_millis() - 10_500;
        assert_eq!(manager.check_readiness().await.unwrap(), RequestSourceStatus::Ready);

        // A request that gets through ends the run of 429s.
        let mut request = manager.fetch_next_request().await.unwrap().unwrap();
        manager.0.state.lock().states.get_mut("a.test").unwrap().last_rate_limited_at = now_millis();
        manager.mark_request_as_handled(&mut request).await.unwrap();
        assert_eq!(manager.0.state.lock().states["a.test"].rate_limited_since, 0);
        assert_eq!(manager.check_readiness().await.unwrap(), RequestSourceStatus::Ready);
    }
}
