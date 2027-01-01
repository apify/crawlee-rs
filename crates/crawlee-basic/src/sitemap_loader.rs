//! [`SitemapRequestLoader`]: crawls the pages listed in sitemaps, the counterpart of
//! `SitemapRequestLoader` in Crawlee for JS.
//!
//! - **Loading.** Sitemaps load in the background, nested ones included, `concurrency` at a time
//!   (one by default). Each sitemap is loaded once, even when sitemaps list each other. Pages are
//!   buffered, up to `max_buffer_size` at once, until the crawler takes them.
//! - **Filtering.** `include` / `exclude` patterns and the enqueue strategy decide which pages
//!   are kept.
//! - **Saved state.** The loading progress and the buffered pages are saved under
//!   `CRAWLEE_SITEMAP_REQUEST_LOADER_STATE` on every `PersistState`, so a resumed crawl
//!   continues where it stopped.
//!
//! Crawl it through a [`RequestManagerTandem`] with a request queue, which handles retries
//! ([`to_tandem`](SitemapRequestLoader::to_tandem), by default with the default queue):
//!
//! ```no_run
//! # use std::sync::Arc;
//! # use crawlee_basic::sitemap_loader::{SitemapRequestLoader, SitemapRequestLoaderOptions};
//! # use crawlee_core::Services;
//! # async fn run(services: Services) -> anyhow::Result<()> {
//! let loader = SitemapRequestLoader::open(
//!     SitemapRequestLoaderOptions::new(["https://crawlee.dev/sitemap.xml"]),
//!     &services,
//!     crawlee_http_client::default_client(),
//! )
//! .await?;
//! let manager = Arc::new(loader.to_tandem(None).await?);
//! # Ok(()) }
//! ```

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use indexmap::IndexSet;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crawlee_core::recoverable_state::{BoxError, RecoverableStateOptions};
use crawlee_core::storage::backend::RequestQueueOperationInfo;
use crawlee_core::{
    RecoverableState, Request, RequestLoader, RequestManager, RequestManagerTandem, RequestSourceStatus, Services,
    StorageIdentifier, StorageResult,
};
use crawlee_http_client::HttpClient;
use crawlee_utils::patterns::PatternError;
use crawlee_utils::{EnqueueStrategy, UrlFilter, UrlPattern};

use crate::sitemap::{ParsedSitemapItem, SitemapOptions, SitemapSource, parse_sitemap};

const STATE_KEY: &str = "CRAWLEE_SITEMAP_REQUEST_LOADER_STATE";

#[derive(Clone, Debug)]
pub struct SitemapRequestLoaderOptions {
    pub sitemap_urls: Vec<String>,
    /// Pages must match one of these (when there are any).
    pub include: Vec<UrlPattern>,
    /// Pages matching one of these are dropped.
    pub exclude: Vec<UrlPattern>,
    /// Pages buffered at most, waiting for the crawler.
    pub max_buffer_size: usize,
    pub enqueue_strategy: EnqueueStrategy,
    /// Fetching options. Nested sitemaps are always followed, whatever `max_depth` says.
    pub sitemap: SitemapOptions,
    /// Stop loading after this long; zero is no timeout, as in JS.
    pub timeout: Option<Duration>,
    /// Stop loading once this is cancelled (`signal`); with `timeout`, whichever comes first.
    pub signal: Option<tokio_util::sync::CancellationToken>,
    /// Sitemaps loaded at once, nested ones included. 1 by default.
    pub concurrency: usize,
    /// The key the loader's state is saved under (`persistStateKey`).
    pub persist_state_key: String,
    /// Whether the state is saved on `PersistState` events (`persistenceOptions.enable`, default
    /// `true`). As in JS, it is restored on [`open`](SitemapRequestLoader::open) and saved on
    /// [`teardown`](SitemapRequestLoader::teardown) either way.
    pub persistence_enabled: bool,
}

impl SitemapRequestLoaderOptions {
    pub fn new<I, S>(sitemap_urls: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        SitemapRequestLoaderOptions {
            sitemap_urls: sitemap_urls.into_iter().map(Into::into).collect(),
            include: Vec::new(),
            exclude: Vec::new(),
            max_buffer_size: 200,
            enqueue_strategy: EnqueueStrategy::SameHostname,
            sitemap: SitemapOptions::default(),
            timeout: None,
            signal: None,
            concurrency: 1,
            persist_state_key: STATE_KEY.to_owned(),
            persistence_enabled: true,
        }
    }
}

/// The saved record, in the shape Crawlee for JS writes. Fields JS restores leniently
/// (`new Set(undefined)`, `undefined` flags) default when missing.
#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Progress {
    pending_sitemap_urls: Vec<String>,
    in_progress_sitemap_urls: Vec<String>,
    /// The pages each sitemap being loaded has buffered already.
    in_progress_entries_per_sitemap: BTreeMap<String, Vec<String>>,
    /// `visitedSitemapUrls` in records of earlier versions of crawlee-rs.
    #[serde(alias = "visitedSitemapUrls")]
    processed_sitemap_urls: Vec<String>,
    /// The record of JS before parallel loading, which loaded one sitemap at a time; only read.
    #[serde(skip_serializing)]
    in_progress_sitemap_url: Option<String>,
    #[serde(skip_serializing)]
    in_progress_entries: Vec<String>,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Record {
    sitemap_parsing_progress: Progress,
    url_queue: Vec<String>,
    #[serde(default)]
    request_data: Vec<(String, Request)>,
    #[serde(default)]
    abort_loading: bool,
    #[serde(default)]
    closed: bool,
}

#[derive(Default)]
struct LoaderState {
    queue: VecDeque<String>,
    in_progress: IndexSet<String>,
    request_data: HashMap<String, Request>,
    pending_sitemaps: IndexSet<String>,
    in_progress_sitemaps: IndexSet<String>,
    /// Pages each sitemap being loaded already buffered, so a resumed load does not buffer them
    /// twice.
    in_progress_entries: HashMap<String, HashSet<String>>,
    /// Sitemaps loaded, as written, so that a nested sitemap listed again, as in a cycle, is not
    /// loaded again (`processedSitemapUrls`).
    processed_sitemaps: HashSet<String>,
    abort_loading: bool,
    closed: bool,
    handled: u64,
}

impl LoaderState {
    fn fully_loaded(&self) -> bool {
        self.in_progress_sitemaps.is_empty() && self.pending_sitemaps.is_empty()
    }

    /// The request for a page taken from the buffer, which is in progress from now on.
    fn start(&mut self, url: String, strategy: EnqueueStrategy) -> Option<Request> {
        let request = match self.request_data.get(&url) {
            Some(request) => request.clone(),
            None => match Request::builder(url.clone()).enqueue_strategy(strategy).build() {
                Ok(request) => request,
                Err(err) => {
                    tracing::warn!("Skipping sitemap URL {url}: {err}");
                    return None;
                }
            },
        };
        self.request_data.insert(url.clone(), request.clone());
        self.in_progress.insert(url);
        Some(request)
    }

    /// Whether a nested sitemap is loaded, being loaded or waiting to be.
    /// URLs are compared as written, as in JS.
    fn knows_sitemap(&self, url: &str) -> bool {
        self.processed_sitemaps.contains(url)
            || self.pending_sitemaps.contains(url)
            || self.in_progress_sitemaps.contains(url)
    }

    /// Whether a sitemap being loaded has buffered the page already.
    fn emitted(&self, page: &str) -> bool {
        self.in_progress_entries.values().any(|entries| entries.contains(page))
    }
}

struct Shared {
    state: Mutex<LoaderState>,
    /// Woken when the buffer has room or the loader closes.
    space: Notify,
    /// Woken when a page is buffered, a sitemap is loaded or the loading is aborted.
    progress: Notify,
    filter: UrlFilter,
    strategy: EnqueueStrategy,
    max_buffer_size: usize,
    initial_sitemaps: Vec<String>,
    concurrency: usize,
}

impl Shared {
    fn to_record(&self) -> Value {
        let state = self.state.lock();
        let record = Record {
            sitemap_parsing_progress: Progress {
                pending_sitemap_urls: state.pending_sitemaps.iter().cloned().collect(),
                in_progress_sitemap_urls: state.in_progress_sitemaps.iter().cloned().collect(),
                in_progress_entries_per_sitemap: state
                    .in_progress_entries
                    .iter()
                    .map(|(sitemap, entries)| (sitemap.clone(), entries.iter().cloned().collect()))
                    .collect(),
                processed_sitemap_urls: state.processed_sitemaps.iter().cloned().collect(),
                ..Progress::default()
            },
            // In-progress pages go back to the queue on restore: they may not have finished.
            url_queue: state.in_progress.iter().chain(&state.queue).cloned().collect(),
            request_data: state.request_data.iter().map(|(url, request)| (url.clone(), request.clone())).collect(),
            abort_loading: state.abort_loading,
            closed: state.closed,
        };
        serde_json::to_value(record).unwrap_or_default()
    }

    fn restore(&self, record: Value) -> Result<(), BoxError> {
        let record: Record = serde_json::from_value(record)?;
        let progress = record.sitemap_parsing_progress;
        let mut in_progress_entries: HashMap<String, HashSet<String>> = progress
            .in_progress_entries_per_sitemap
            .into_iter()
            .map(|(sitemap, entries)| (sitemap, entries.into_iter().collect()))
            .collect();
        let mut interrupted = progress.in_progress_sitemap_urls;
        // A record of JS before parallel loading.
        if let Some(sitemap) = progress.in_progress_sitemap_url
            && interrupted.is_empty()
        {
            in_progress_entries.entry(sitemap.clone()).or_default().extend(progress.in_progress_entries);
            interrupted.push(sitemap);
        }
        // Interrupted sitemaps are loaded again; their buffered pages are skipped.
        let mut pending_sitemaps: IndexSet<String> = progress.pending_sitemap_urls.into_iter().collect();
        pending_sitemaps.extend(interrupted);

        let mut state = self.state.lock();
        *state = LoaderState {
            queue: record.url_queue.into(),
            request_data: record.request_data.into_iter().collect(),
            pending_sitemaps,
            in_progress_entries,
            processed_sitemaps: progress.processed_sitemap_urls.into_iter().collect(),
            abort_loading: record.abort_loading,
            closed: record.closed,
            ..LoaderState::default()
        };
        Ok(())
    }

    fn reset(&self) {
        *self.state.lock() =
            LoaderState { pending_sitemaps: self.initial_sitemaps.iter().cloned().collect(), ..LoaderState::default() };
    }
}

impl Shared {
    /// Buffers a page, waiting while the buffer is full.
    async fn push_url(&self, url: String) {
        if !self.filter.is_allowed(&url) {
            return;
        }
        loop {
            let space = self.space.notified();
            tokio::pin!(space);
            space.as_mut().enable();
            {
                let mut state = self.state.lock();
                if state.closed {
                    return;
                }
                if state.queue.len() < self.max_buffer_size {
                    state.queue.push_back(url);
                    self.progress.notify_waiters();
                    return;
                }
            }
            space.await;
        }
    }

    /// Loads the sitemaps, `concurrency` at a time, until none is left or loading is aborted.
    async fn load(&self, client: Arc<dyn HttpClient>, options: SitemapOptions) {
        let options = SitemapOptions {
            max_depth: Some(0),
            emit_nested_sitemaps: true,
            enqueue_strategy: self.strategy,
            ..options
        };
        let mut active = FuturesUnordered::new();
        loop {
            while active.len() < self.concurrency {
                let sitemap = {
                    let mut state = self.state.lock();
                    if state.abort_loading {
                        break;
                    }
                    let Some(sitemap) = state.pending_sitemaps.shift_remove_index(0) else { break };
                    state.in_progress_sitemaps.insert(sitemap.clone());
                    state.in_progress_entries.entry(sitemap.clone()).or_default();
                    sitemap
                };
                active.push(self.load_sitemap(sitemap, client.as_ref(), &options));
            }
            if active.next().await.is_none() {
                break;
            }
        }
    }

    /// Loads one sitemap, as it is parsed: queues its nested sitemaps and buffers its pages
    /// (`#loadSingleSitemap`).
    async fn load_sitemap(&self, sitemap: String, client: &dyn HttpClient, options: &SitemapOptions) {
        let items = parse_sitemap([SitemapSource::Url(sitemap.clone())], client, options);
        futures::pin_mut!(items);
        while let Some(item) = items.next().await {
            // Left in progress, so that the loader keeps reporting it is not fully loaded.
            if self.state.lock().abort_loading {
                return;
            }
            let page = match item {
                ParsedSitemapItem::NestedSitemap(nested) => {
                    let mut state = self.state.lock();
                    if !state.knows_sitemap(&nested) {
                        state.pending_sitemaps.insert(nested);
                    }
                    continue;
                }
                ParsedSitemapItem::Url(entry) => entry.url,
            };
            if self.state.lock().emitted(&page.loc) {
                continue;
            }
            // Recorded once buffered, as in JS: a state saved while the buffer is full does not
            // count the page as buffered, so a resumed load buffers it.
            self.push_url(page.loc.clone()).await;
            if let Some(entries) = self.state.lock().in_progress_entries.get_mut(&sitemap) {
                entries.insert(page.loc);
            }
        }

        let mut state = self.state.lock();
        state.in_progress_sitemaps.shift_remove(&sitemap);
        state.pending_sitemaps.shift_remove(&sitemap);
        state.in_progress_entries.remove(&sitemap);
        state.processed_sitemaps.insert(sitemap);
        self.progress.notify_waiters();
    }

    fn abort_loading(&self) {
        self.state.lock().abort_loading = true;
        self.progress.notify_waiters();
    }
}

tokio::task_local! {
    /// Set for the fetches of a crawler, which come after a check that a request is ready. Several
    /// can follow one check, and those left without a request end, rather than hold a task (and
    /// the end of the crawl) until the sitemap has more, for as long as the internal timeout.
    pub(crate) static READY_ONLY: ();
}

/// Crawls the pages of sitemaps; see the [module documentation](self).
pub struct SitemapRequestLoader {
    /// Where [`to_tandem`](Self::to_tandem) opens the default request queue.
    services: Services,
    shared: Arc<Shared>,
    persistence: RecoverableState<()>,
    tasks: Vec<JoinHandle<()>>,
}

impl SitemapRequestLoader {
    /// Restores the saved state (unless the storages were purged on start) and starts loading.
    pub async fn open(
        options: SitemapRequestLoaderOptions,
        services: &Services,
        client: Arc<dyn HttpClient>,
    ) -> Result<Arc<Self>, SitemapLoaderError> {
        let shared = Arc::new(Shared {
            state: Mutex::new(LoaderState::default()),
            space: Notify::new(),
            filter: UrlFilter::new(&options.include, &options.exclude)?,
            progress: Notify::new(),
            strategy: options.enqueue_strategy,
            max_buffer_size: options.max_buffer_size.max(1),
            initial_sitemaps: options.sitemap_urls.clone(),
            concurrency: options.concurrency.max(1),
        });
        shared.reset();

        services.purge_on_start().await?;
        let (saving, restoring) = (shared.clone(), shared.clone());
        let persistence = RecoverableState::new(
            services,
            RecoverableStateOptions::new(options.persist_state_key.clone(), || ())
                .persistence_enabled(true)
                .serialize(move |_| Ok(saving.to_record()))
                .deserialize(move |record| restoring.restore(record)),
        );
        persistence.initialize().await?;
        // As in JS, `persistence_enabled` only decides whether the state is saved on events: it
        // is restored and saved on teardown either way.
        if !options.persistence_enabled {
            persistence.stop_persisting_on_events();
        }

        let mut tasks = Vec::new();
        let loader = shared.clone();
        tasks.push(tokio::spawn(async move { loader.load(client, options.sitemap).await }));
        if let Some(timeout) = options.timeout.filter(|timeout| !timeout.is_zero()) {
            let shared = shared.clone();
            tasks.push(tokio::spawn(async move {
                tokio::time::sleep(timeout).await;
                shared.abort_loading();
            }));
        }
        if let Some(signal) = options.signal {
            let shared = shared.clone();
            tasks.push(tokio::spawn(async move {
                signal.cancelled().await;
                shared.abort_loading();
            }));
        }
        Ok(Arc::new(SitemapRequestLoader { services: services.clone(), shared, persistence, tasks }))
    }

    /// The loader in front of `manager` (by default, the default request queue), which keeps
    /// the retries and the new requests (`toTandem`).
    pub async fn to_tandem(
        self: &Arc<Self>,
        manager: Option<Arc<dyn RequestManager>>,
    ) -> StorageResult<RequestManagerTandem> {
        let manager = match manager {
            Some(manager) => manager,
            None => Arc::new(self.services.open_request_queue(&StorageIdentifier::Default).await?),
        };
        Ok(RequestManagerTandem::new(self.clone(), manager))
    }

    /// Whether every sitemap has been loaded.
    pub fn is_sitemap_fully_loaded(&self) -> bool {
        self.shared.state.lock().fully_loaded()
    }

    /// Stops loading and saves the state.
    pub async fn teardown(&self) {
        self.shared.state.lock().closed = true;
        self.shared.abort_loading();
        self.shared.space.notify_waiters();
        self.persistence.teardown().await;
    }
}

impl Drop for SitemapRequestLoader {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SitemapLoaderError {
    #[error(transparent)]
    Pattern(#[from] PatternError),
    #[error(transparent)]
    Storage(#[from] crawlee_core::StorageError),
}

#[async_trait]
impl RequestLoader for SitemapRequestLoader {
    /// The next page, waiting for one while the sitemaps load; `None` once they are loaded, or the
    /// loading ended otherwise.
    async fn fetch_next_request(&self) -> StorageResult<Option<Request>> {
        let waits = READY_ONLY.try_with(|()| ()).is_err();
        loop {
            let progress = self.shared.progress.notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            {
                let mut state = self.shared.state.lock();
                if state.closed {
                    return Ok(None);
                }
                if let Some(url) = state.queue.pop_front() {
                    self.shared.space.notify_waiters();
                    return Ok(state.start(url, self.shared.strategy));
                }
                if !waits || state.fully_loaded() || state.abort_loading {
                    return Ok(None);
                }
            }
            progress.await;
        }
    }

    async fn mark_request_as_handled(&self, request: &mut Request) -> StorageResult<Option<RequestQueueOperationInfo>> {
        let mut state = self.shared.state.lock();
        if !state.in_progress.contains(&request.url) {
            return Err(crawlee_core::StorageError::InvalidArgument(format!(
                "The request is not being processed (url: {})",
                request.url
            )));
        }
        state.handled += 1;
        state.in_progress.shift_remove(&request.url);
        state.request_data.remove(&request.url);
        Ok(None)
    }

    async fn check_readiness(&self) -> StorageResult<RequestSourceStatus> {
        let state = self.shared.state.lock();
        Ok(if !state.queue.is_empty() && !state.closed {
            RequestSourceStatus::Ready
        } else if !state.fully_loaded() && !state.abort_loading {
            RequestSourceStatus::Waiting { ready_at: None }
        } else if state.in_progress.is_empty() {
            RequestSourceStatus::Finished
        } else {
            RequestSourceStatus::Waiting { ready_at: None }
        })
    }

    async fn handled_count(&self) -> StorageResult<u64> {
        Ok(self.shared.state.lock().handled)
    }

    async fn pending_count(&self) -> StorageResult<u64> {
        let state = self.shared.state.lock();
        Ok((state.queue.len() + state.in_progress.len()) as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loaded_sitemaps_are_compared_as_written_as_in_js() {
        // JS keeps `processedSitemapUrls` as written and compares nested sitemaps with them as
        // written, so another spelling of a loaded sitemap is loaded again.
        let mut state = LoaderState::default();
        state.processed_sitemaps.insert("https://a.test/a.xml".to_owned());
        assert!(state.knows_sitemap("https://a.test/a.xml"));
        assert!(!state.knows_sitemap("https://a.test:443/a.xml"));
        state.in_progress_sitemaps.insert("https://a.test/b.xml".to_owned());
        assert!(state.knows_sitemap("https://a.test/b.xml"));
        assert!(!state.knows_sitemap("HTTPS://a.test/b.xml"));
    }

    fn shared() -> Shared {
        let shared = Shared {
            state: Mutex::new(LoaderState::default()),
            space: Notify::new(),
            progress: Notify::new(),
            filter: UrlFilter::new(&[], &[]).unwrap(),
            strategy: EnqueueStrategy::SameHostname,
            max_buffer_size: 200,
            initial_sitemaps: vec!["https://a.test/sitemap.xml".into()],
            concurrency: 1,
        };
        shared.reset();
        shared
    }

    #[test]
    fn record_has_the_js_shape_and_round_trips() {
        let original = shared();
        {
            let mut state = original.state.lock();
            state.queue.push_back("https://a.test/2".into());
            state.in_progress.insert("https://a.test/1".into());
            state.request_data.insert("https://a.test/1".into(), Request::new("https://a.test/1"));
            state.processed_sitemaps.insert("https://a.test/index.xml".into());
            state.pending_sitemaps.shift_remove("https://a.test/sitemap.xml");
            state.in_progress_sitemaps.insert("https://a.test/sitemap.xml".into());
            state
                .in_progress_entries
                .entry("https://a.test/sitemap.xml".into())
                .or_default()
                .insert("https://a.test/0".into());
        }
        let record = original.to_record();
        let keys: Vec<&str> = record.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(keys, ["sitemapParsingProgress", "urlQueue", "requestData", "abortLoading", "closed"]);
        assert_eq!(record["urlQueue"], serde_json::json!(["https://a.test/1", "https://a.test/2"]));
        assert_eq!(
            record["sitemapParsingProgress"],
            serde_json::json!({
                "pendingSitemapUrls": [],
                "inProgressSitemapUrls": ["https://a.test/sitemap.xml"],
                "inProgressEntriesPerSitemap": { "https://a.test/sitemap.xml": ["https://a.test/0"] },
                "processedSitemapUrls": ["https://a.test/index.xml"],
            })
        );

        let restored = shared();
        restored.restore(record).unwrap();
        let state = restored.state.lock();
        assert_eq!(state.queue, ["https://a.test/1", "https://a.test/2"], "in-progress pages are queued again");
        assert!(state.request_data.contains_key("https://a.test/1"));
        assert!(state.processed_sitemaps.contains("https://a.test/index.xml"), "loaded sitemaps are not loaded again");
        assert_eq!(
            state.pending_sitemaps.iter().collect::<Vec<_>>(),
            ["https://a.test/sitemap.xml"],
            "an interrupted sitemap is loaded again"
        );
        assert!(state.in_progress_sitemaps.is_empty());
        assert!(state.emitted("https://a.test/0"), "without buffering its pages again");
        assert!(!state.fully_loaded());
    }

    /// Answers every sitemap after a second, with two pages.
    struct SlowSitemap;

    #[async_trait]
    impl HttpClient for SlowSitemap {
        async fn send_request(
            &self,
            request: crawlee_http_client::HttpRequest,
            _: &crawlee_http_client::SendOptions,
        ) -> Result<crawlee_http_client::HttpResponse, crawlee_http_client::HttpClientError> {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let body = "<urlset><url><loc>https://a.test/1</loc></url><url><loc>https://a.test/2</loc></url></urlset>";
            Ok(crawlee_http_client::HttpResponse {
                status: http::StatusCode::OK,
                headers: http::HeaderMap::new(),
                url: request.url,
                body: body.into(),
            })
        }
    }

    async fn open(timeout: Option<Duration>) -> Arc<SitemapRequestLoader> {
        let mut options = SitemapRequestLoaderOptions::new(["https://a.test/sitemap.xml"]);
        options.timeout = timeout;
        SitemapRequestLoader::open(options, &Services::in_memory(), Arc::new(SlowSitemap)).await.unwrap()
    }

    /// The pages fetched until there is none.
    async fn fetched(loader: &SitemapRequestLoader) -> Vec<String> {
        let mut urls = Vec::new();
        while let Some(mut request) = loader.fetch_next_request().await.unwrap() {
            loader.mark_request_as_handled(&mut request).await.unwrap();
            urls.push(request.url);
        }
        urls
    }

    #[tokio::test(start_paused = true)]
    async fn a_fetch_waits_for_the_sitemap_to_load() {
        let loader = open(None).await;
        assert_eq!(fetched(&loader).await, ["https://a.test/1", "https://a.test/2"]);
        assert!(loader.is_sitemap_fully_loaded());
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiting_fetch_ends_with_the_loading() {
        let loader = open(Some(Duration::from_millis(500))).await;
        assert!(fetched(&loader).await.is_empty(), "timed out");

        let loader = open(None).await;
        let teardown = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            loader.teardown().await;
        };
        let (urls, ()) = tokio::join!(fetched(&loader), teardown);
        assert!(urls.is_empty(), "torn down");
    }

    /// A crawler with nothing ready does not keep a task waiting for the sitemap.
    #[tokio::test(start_paused = true)]
    async fn a_fetch_of_a_crawler_does_not_wait() {
        let loader = open(None).await;
        assert!(READY_ONLY.scope((), loader.fetch_next_request()).await.unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_timeout_of_zero_is_none() {
        let loader = open(Some(Duration::ZERO)).await;
        assert_eq!(fetched(&loader).await.len(), 2);
    }

    /// The record of JS before parallel loading (crawlee#3571), and of earlier crawlee-rs versions.
    #[test]
    fn restores_a_record_of_one_sitemap_at_a_time() {
        let restored = shared();
        restored
            .restore(serde_json::json!({
                "urlQueue": [],
                "sitemapParsingProgress": {
                    "pendingSitemapUrls": ["https://a.test/2.xml"],
                    "inProgressSitemapUrl": "https://a.test/1.xml",
                    "inProgressEntries": ["https://a.test/page"],
                    "visitedSitemapUrls": ["https://a.test/index.xml"],
                },
            }))
            .unwrap();
        let state = restored.state.lock();
        assert_eq!(state.pending_sitemaps.iter().collect::<Vec<_>>(), ["https://a.test/2.xml", "https://a.test/1.xml"]);
        assert!(state.emitted("https://a.test/page"));
        assert!(state.knows_sitemap("https://a.test/index.xml"));
        assert!(!state.knows_sitemap("https://a.test/3.xml"));
    }

    #[test]
    fn restores_a_record_with_only_the_url_queue() {
        let restored = shared();
        restored
            .restore(serde_json::json!({ "urlQueue": ["https://a.test/1"], "sitemapParsingProgress": {} }))
            .unwrap();
        assert_eq!(restored.state.lock().queue, ["https://a.test/1"]);
    }
}
