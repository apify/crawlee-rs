//! [`RequestQueue`] and the [`RequestManager`] trait crawlers consume requests through.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use async_trait::async_trait;
use crawlee_http_client::HttpClient;
use parking_lot::Mutex;
use regex::{Regex, RegexBuilder};

use super::backend::{
    BatchAddRequestsResult, ProcessedRequest, RequestQueueBackend, RequestQueueInfo, RequestQueueOperationInfo,
    StorageBackend, StorageIdentity, StorageKind, StorageRef,
};
use super::batched_adds::{
    AddRequestsBatchedOptions, AddRequestsBatchedResult, InProgressBatches, RequestStream, drain_request_batches,
};
use crate::errors::{StorageError, StorageResult};
use crate::events::{EventKind, EventManager, ListenerId};
use crate::recoverable_state::BoxError;
use crate::request::{Request, RequestError, unique_key_to_request_id};
use crate::services::CacheLink;
use crate::storage::request_loader::{PacingSignal, RequestLoader, RequestSourceStatus};
use crate::transaction::{
    EnqueuedUrl, StorageTransaction, StorageWriteMode, active_storage_transaction, reject_operation_in_transaction,
};
use serde_json::Value;

/// Source and sink of requests for a crawler (`IRequestManager`): a [`RequestLoader`] that also
/// takes new requests and retries. [`RequestQueue`] is the default implementation; per-domain
/// throttling and a list in front of a queue implement it as well.
#[async_trait]
pub trait RequestManager: RequestLoader {
    /// Adds one request (`addRequest`).
    async fn add_request(&self, request: Request, forefront: bool) -> StorageResult<RequestQueueOperationInfo>;
    /// Adds the requests in batches: the first before returning, the rest in the background
    /// (`addRequestsBatched`). A manager that does not batch in the background adds every batch
    /// before returning. Either way, at most
    /// [`max_new_requests`](AddRequestsBatchedOptions::max_new_requests) new requests are added.
    async fn add_requests_batched(
        &self,
        requests: RequestStream,
        options: AddRequestsBatchedOptions,
    ) -> StorageResult<AddRequestsBatchedResult>;
    /// Returns a request whose processing failed, to be fetched again (`reclaimRequest`). `None`
    /// when there was nothing to reclaim.
    async fn reclaim_request(
        &self,
        request: &Request,
        forefront: bool,
    ) -> StorageResult<Option<RequestQueueOperationInfo>>;
    /// Empties the manager, so that the same requests can be crawled again (`purge`). A manager
    /// that cannot does nothing, as a call of the optional `purge?.()` on one in JS.
    async fn purge(&self) -> StorageResult<()> {
        Ok(())
    }
    /// Removes the manager's storages (`drop`). A manager that cannot does nothing, as a call of
    /// the optional `drop?.()` on one in JS.
    async fn drop_storage(&self) -> StorageResult<()> {
        Ok(())
    }
    async fn set_expected_request_processing_time(&self, _duration: Duration) -> StorageResult<()> {
        Ok(())
    }
    /// Prolongs the lock of a fetched request by `by` (`extendRequestProcessingTimeSecs`), for a
    /// handler that asked for more time. `false` when the manager holds no lock.
    async fn extend_request_processing_time(&self, _request: &Request, _by: Duration) -> StorageResult<bool> {
        Ok(false)
    }
    /// Offers a pacing signal (a 429, a crawl delay) (`recordPacingSignal`). Returns `true` when
    /// the manager paces the requests it covers; a plain queue does not, and returns `false`. An
    /// error when the manager cannot honour the signal's scope: pacing part of what it covers would
    /// leave the rest unpaced.
    /// Required, as in JS, so that a manager wrapping another one cannot drop the signals by
    /// forgetting to pass them on.
    fn record_pacing_signal(&self, signal: &super::request_loader::PacingSignal) -> StorageResult<bool>;
}

/// Downloads a URL list for [`RequestQueue::add_requests_from_url`] (the `httpClient` of
/// `downloadListOfUrls` in JS). Without one, the lists are downloaded with
/// [`HttpUrlListFetcher::plain`], as JS downloads them with a `FetchHttpClient`.
#[async_trait]
pub trait UrlListFetcher: Send + Sync {
    /// The body of a `GET` of `url`.
    async fn fetch(&self, url: &str, proxy_url: Option<&str>) -> Result<Vec<u8>, BoxError>;
}

/// Downloads the lists of URLs of `requestsFromUrl` sources with an [`HttpClient`] (the
/// `httpClient` of `downloadListOfUrls`): give it to a [`RequestList`](crate::RequestList) or a
/// [`RequestQueue`]. The body is read whatever the status, as in JS.
pub struct HttpUrlListFetcher(Arc<dyn HttpClient>);

impl HttpUrlListFetcher {
    pub fn new(client: Arc<dyn HttpClient>) -> Self {
        HttpUrlListFetcher(client)
    }

    /// The default: a plain client, without a browser fingerprint (`FetchHttpClient` in JS).
    pub fn plain() -> Self {
        HttpUrlListFetcher(crawlee_http_client::default_client())
    }
}

#[async_trait]
impl UrlListFetcher for HttpUrlListFetcher {
    async fn fetch(&self, url: &str, proxy_url: Option<&str>) -> Result<Vec<u8>, BoxError> {
        let options = crawlee_http_client::SendOptions {
            proxy_url: proxy_url.map(url::Url::parse).transpose()?,
            ..Default::default()
        };
        let request = crawlee_http_client::HttpRequest::get(url::Url::parse(url)?);
        Ok(self.0.send_request(request, &options).await?.bytes().await?.to_vec())
    }
}

/// The fetcher of the URL lists without one of their own.
fn default_url_list_fetcher() -> &'static HttpUrlListFetcher {
    static FETCHER: LazyLock<HttpUrlListFetcher> = LazyLock::new(HttpUrlListFetcher::plain);
    &FETCHER
}

/// The URLs [`RequestsFromUrl`] finds by default (`URL_NO_COMMAS_REGEX` of `@crawlee/utils`).
pub static URL_NO_COMMAS_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    RegexBuilder::new(
        r"https?://(www\.)?([\p{L}0-9]|[\p{L}0-9][-\p{L}\p{M}0-9@:%._+~#=]{0,254}[\p{L}\p{M}0-9])\.(xn--[a-z0-9-]{1,59}|[a-z]{2,63}|[\p{L}\p{M}]{2,63})(:[0-9]{1,5})?(/[-\p{L}\p{M}0-9@:%_+.~#?&/=()'*]*|[?#][-\p{L}\p{M}0-9@:%_+.~#?&/=()'*]+)?",
    )
    .case_insensitive(true)
    .size_limit(64 << 20)
    .build()
    .expect("a valid regex")
});

/// [`URL_NO_COMMAS_REGEX`] that also takes commas in the path and query
/// (`URL_WITH_COMMAS_REGEX` of `@crawlee/utils`). A comma-separated list of URLs then reads as one
/// URL.
pub static URL_WITH_COMMAS_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    RegexBuilder::new(
        r"https?://(www\.)?([\p{L}0-9]|[\p{L}0-9][-\p{L}\p{M}0-9@:%._+~#=]{0,254}[\p{L}\p{M}0-9])\.(xn--[a-z0-9-]{1,59}|[a-z]{2,63}|[\p{L}\p{M}]{2,63})(:[0-9]{1,5})?(/[-\p{L}\p{M}0-9@:%_+,.~#?&/=()'*]*|[?#][-\p{L}\p{M}0-9@:%_+,.~#?&/=()'*]+)?",
    )
    .case_insensitive(true)
    .size_limit(64 << 20)
    .build()
    .expect("a valid regex")
});

/// Downloads the list at `url` with `fetcher` ([`HttpUrlListFetcher::plain`] by default, through
/// `proxy_url`, if set), and returns the URLs
/// in it, as `downloadListOfUrls` of `@crawlee/utils`: the body is decoded with `encoding` (a
/// Node `Buffer` encoding, `utf8` by default), a leading byte order mark is dropped, and URLs are
/// what `regex` matches ([`URL_NO_COMMAS_REGEX`] by default).
pub async fn download_list_of_urls(
    fetcher: Option<&dyn UrlListFetcher>,
    url: &str,
    encoding: Option<&str>,
    regex: Option<&UrlRegex>,
    proxy_url: Option<&str>,
) -> Result<Vec<String>, BoxError> {
    if !crawlee_utils::is_allowed_url_scheme(url) {
        return Err(format!("Invalid URL '{url}': {}.", crawlee_utils::UNSUPPORTED_SCHEME_MESSAGE).into());
    }
    let fetcher = fetcher.unwrap_or_else(|| default_url_list_fetcher());
    let body = fetcher.fetch(url, proxy_url).await?;
    let encoding = encoding.unwrap_or("utf8");
    let text = crate::storage::key_value_store::buffer_to_string(&body, encoding)
        .ok_or_else(|| format!("Unknown encoding: {encoding}"))?;
    Ok(extract_urls(text.strip_prefix('\u{feff}').unwrap_or(&text), regex))
}

/// What the URLs of a remote list look like: a pattern in the syntax of a JS `RegExp`,
/// look-around and backreferences included, which matches what it matches in JS, or a compiled
/// pattern of `fancy_regex` or the `regex` crate.
#[derive(Clone, Debug)]
pub enum UrlRegex {
    Js(fancy_regex::Regex),
    RegexCrate(Regex),
}

impl UrlRegex {
    /// A pattern in JS `RegExp` syntax, with its flags in front of it: `(?i)` for `i`.
    pub fn new(pattern: &str) -> Result<Self, fancy_regex::Error> {
        Ok(UrlRegex::Js(crawlee_utils::js::parse_regex(pattern)?))
    }

    /// Every match in `line`. A JS pattern that hits the backtracking limit stops matching there.
    fn find_all(&self, line: &str) -> Vec<String> {
        match self {
            UrlRegex::Js(regex) => {
                regex.find_iter(line).map_while(Result::ok).map(|found| found.as_str().to_owned()).collect()
            }
            UrlRegex::RegexCrate(regex) => regex.find_iter(line).map(|found| found.as_str().to_owned()).collect(),
        }
    }
}

impl From<fancy_regex::Regex> for UrlRegex {
    fn from(regex: fancy_regex::Regex) -> Self {
        UrlRegex::Js(regex)
    }
}

impl From<Regex> for UrlRegex {
    fn from(regex: Regex) -> Self {
        UrlRegex::RegexCrate(regex)
    }
}

/// A request a backend handed out (`fetch_next_request`) as stored, read into a [`Request`]. When
/// the record cannot be read or its URL is not an `http(s)` one, the error is logged and `Err` holds the record to mark as handled
/// instead, with the error added to its `errorMessages` and a `handledAt`: the backend handed it
/// out, so it would otherwise stay in progress forever (`Request.fromSchema` failing in
/// `fetchNextRequest` of JS). The fetch then returns no request.
pub fn read_fetched_request(stored: Value) -> Result<Request, Value> {
    let read = serde_json::from_value::<Request>(stored.clone()).map_err(|err| err.to_string()).and_then(|request| {
        if crawlee_utils::is_allowed_url_scheme(&request.url) {
            Ok(request)
        } else {
            Err(RequestError::UnsupportedScheme(request.url).to_string())
        }
    });
    match read {
        Ok(request) => Ok(request),
        Err(error) => {
            let mut stored = stored;
            let message = error;
            tracing::error!(
                "Request {} could not be loaded and is marked as handled: {message}",
                stored.get("url").and_then(|url| url.as_str()).unwrap_or("(without a URL)")
            );
            if let Some(record) = stored.as_object_mut() {
                let mut messages = match record.remove("errorMessages") {
                    Some(Value::Array(messages)) => messages,
                    _ => Vec::new(),
                };
                messages.push(Value::String(message));
                record.insert("errorMessages".into(), Value::Array(messages));
                record.insert("handledAt".into(), Value::String(crate::now_iso()));
            }
            Err(stored)
        }
    }
}

/// Every match of `regex` (default [`URL_NO_COMMAS_REGEX`]) in `text`, line by line
/// (`extractUrls` in JS).
pub fn extract_urls(text: &str, regex: Option<&UrlRegex>) -> Vec<String> {
    match regex {
        Some(regex) => text.split('\n').flat_map(|line| regex.find_all(line)).collect(),
        None => text
            .split('\n')
            .flat_map(|line| URL_NO_COMMAS_REGEX.find_iter(line).map(|found| found.as_str().to_owned()))
            .collect(),
    }
}

type RequestTemplate = Arc<dyn Fn(&str) -> Result<Request, RequestError> + Send + Sync>;

/// Requests read from a remote list of URLs, the `{ requestsFromUrl, regex, ...options }` source
/// of Crawlee for JS.
#[derive(Clone)]
pub struct RequestsFromUrl {
    pub requests_from_url: String,
    /// What a URL looks like in the list; [`URL_NO_COMMAS_REGEX`] by default.
    pub regex: Option<UrlRegex>,
    request: RequestTemplate,
}

impl std::fmt::Debug for RequestsFromUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestsFromUrl")
            .field("requests_from_url", &self.requests_from_url)
            .field("regex", &self.regex)
            .finish_non_exhaustive()
    }
}

impl RequestsFromUrl {
    pub fn new(requests_from_url: impl Into<String>) -> Self {
        RequestsFromUrl {
            requests_from_url: requests_from_url.into(),
            regex: None,
            request: Arc::new(|url| Ok(Request::new(url))),
        }
    }

    /// What a URL looks like in the list: a [`UrlRegex`], such as `UrlRegex::new(pattern)?` for a
    /// pattern in JS syntax, or a `regex::Regex`.
    pub fn regex(mut self, regex: impl Into<UrlRegex>) -> Self {
        self.regex = Some(regex.into());
        self
    }

    /// Makes the request of each URL found, for the request options the URLs share (a label,
    /// user data, headers...). `Request::new` by default.
    pub fn request(mut self, make: impl Fn(&str) -> Result<Request, RequestError> + Send + Sync + 'static) -> Self {
        self.request = Arc::new(make);
        self
    }

    /// Downloads the list with `fetcher` (through `proxy_url`, if set), and makes a request of
    /// every URL in it (`#fetchRequestsFromUrl`). A list without URLs is warned about.
    pub(crate) async fn fetch_requests(
        &self,
        fetcher: Option<&dyn UrlListFetcher>,
        proxy_url: Option<&str>,
    ) -> StorageResult<Vec<Request>> {
        let requests_from_url = &self.requests_from_url;
        let cannot_fetch = |err: &dyn std::fmt::Display| {
            StorageError::Backend(format!("Cannot fetch a request list from {requests_from_url}: {err}").into())
        };
        let fetcher = fetcher.unwrap_or_else(|| default_url_list_fetcher());
        let body = fetcher.fetch(requests_from_url, proxy_url).await.map_err(|err| cannot_fetch(&err))?;
        let urls = extract_urls(&String::from_utf8_lossy(&body), self.regex.as_ref());
        if urls.is_empty() {
            tracing::warn!(requests_from_url, regex = ?self.regex, "The fetched list contains no valid URLs.");
            return Ok(Vec::new());
        }
        urls.iter()
            .map(|url| (self.request)(url))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| StorageError::InvalidArgument(err.to_string()))
    }

    /// The first five URLs of `requests`, for the log.
    pub(crate) fn sample(&self, requests: &[Request]) -> Vec<String> {
        requests.iter().take(5).map(|request| request.url.clone()).collect()
    }
}

/// Slots of the add-deduplication cache when it is first used: 8 KiB.
const DEDUP_CACHE_MIN_SLOTS: usize = 1 << 10;

/// The most slots the add-deduplication cache grows to: 32 MiB, which keeps every key exactly up to
/// about 3.1 million, more than the 2 million requests of the `requestCache` of JS.
const DEDUP_CACHE_MAX_SLOTS: usize = 1 << 22;

/// What [`DedupCache`] keeps about a request besides its key.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct CachedRequest {
    handled: bool,
    forefront: bool,
}

/// A cache of unique keys this client has already added, so repeated adds of the same URL (the
/// common case when every page links to the same navigation) skip the backend. It also remembers
/// whether each request was handled, as the backend last reported it, and whether it last went to
/// the forefront (the `requestCache` of `RequestQueue` in JS), so that a cached add and a request
/// marked handled report them.
///
/// It is a hash table of 64-bit fingerprints of the keys, not of the keys themselves: 8 bytes a
/// key, with the lowest two bits as the handled and forefront flags. It starts at 8 KiB on the first add and doubles
/// whenever it is 3/4 full, keeping every key, up to [`DEDUP_CACHE_MAX_SLOTS`]. From there a new
/// key replaces the one in its slot, so the table stays at most 3/4 full and a lookup a short
/// probe. A fingerprint collision would make the cache report an unseen request as present; with
/// 62-bit fingerprints and n keys cached, that is a chance of about n × 2^-62 a lookup (about
/// 2^-40 at 3M keys).
struct DedupCache {
    /// Empty slots are zero. A power of two long, or empty before the first add.
    slots: Box<[u64]>,
    /// The slots in use.
    len: usize,
    max_slots: usize,
}

impl Default for DedupCache {
    fn default() -> Self {
        Self::with_max_slots(DEDUP_CACHE_MAX_SLOTS)
    }
}

impl DedupCache {
    const HANDLED: u64 = 1;
    const FOREFRONT: u64 = 2;
    const FLAGS: u64 = Self::HANDLED | Self::FOREFRONT;

    fn with_max_slots(max_slots: usize) -> Self {
        DedupCache { slots: Box::default(), len: 0, max_slots }
    }

    fn fingerprint(unique_key: &str) -> u64 {
        // FNV-1a, 64-bit, without the flag bits. Zero marks an empty slot.
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in unique_key.bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        (hash & !Self::FLAGS).max(Self::FLAGS + 1)
    }

    /// The slot a fingerprint starts its probe at, in a table of `len` slots (a power of two).
    fn home(fingerprint: u64, len: usize) -> usize {
        // FNV-1a barely moves the high bits for keys that differ in their last bytes (URLs that
        // differ in a trailing digit), so they are mixed before picking the slot from them.
        (fingerprint.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> (64 - len.trailing_zeros())) as usize
    }

    /// Where the fingerprint is, or the empty slot where its probe ends.
    fn probe(slots: &[u64], fingerprint: u64) -> usize {
        let mask = slots.len() - 1;
        let mut index = Self::home(fingerprint, slots.len());
        while slots[index] != 0 && slots[index] & !Self::FLAGS != fingerprint {
            index = (index + 1) & mask;
        }
        index
    }

    /// Whether the request was handled and whether it last went to the forefront, or `None` if it
    /// is not cached.
    fn get(&self, unique_key: &str) -> Option<CachedRequest> {
        if self.slots.is_empty() {
            return None;
        }
        let slot = self.slots[Self::probe(&self.slots, Self::fingerprint(unique_key))];
        (slot != 0)
            .then_some(CachedRequest { handled: slot & Self::HANDLED != 0, forefront: slot & Self::FOREFRONT != 0 })
    }

    fn insert(&mut self, unique_key: &str, cached: CachedRequest) {
        let fingerprint = Self::fingerprint(unique_key);
        let entry = fingerprint
            | if cached.handled { Self::HANDLED } else { 0 }
            | if cached.forefront { Self::FOREFRONT } else { 0 };
        if self.slots.is_empty() {
            self.slots = vec![0; DEDUP_CACHE_MIN_SLOTS.min(self.max_slots)].into_boxed_slice();
        }
        let index = Self::probe(&self.slots, fingerprint);
        if self.slots[index] != 0 {
            // Cached already: only its flags change.
            self.slots[index] = entry;
            return;
        }
        if (self.len + 1) * 4 <= self.slots.len() * 3 {
            self.slots[index] = entry;
            self.len += 1;
        } else if self.slots.len() < self.max_slots {
            self.grow();
            let index = Self::probe(&self.slots, fingerprint);
            self.slots[index] = entry;
            self.len += 1;
        } else {
            // At its largest and 3/4 full: the key replaces the one in its home slot. Replacing a
            // key in use leaves every probe as it was; when the home slot is empty, the key is not
            // cached, and a later add of it asks the backend.
            let home = Self::home(fingerprint, self.slots.len());
            if self.slots[home] != 0 {
                self.slots[home] = entry;
            }
        }
    }

    /// Doubles the table, placing every key again from its fingerprint.
    fn grow(&mut self) {
        let mut slots = vec![0; self.slots.len() * 2].into_boxed_slice();
        for &entry in self.slots.iter().filter(|&&entry| entry != 0) {
            let index = Self::probe(&slots, entry & !Self::FLAGS);
            slots[index] = entry;
        }
        self.slots = slots;
    }

    fn clear(&mut self) {
        self.slots = Box::default();
        self.len = 0;
    }

    #[cfg(test)]
    fn allocated_bytes(&self) -> usize {
        std::mem::size_of_val(&*self.slots)
    }
}

/// The operations a request queue handle (and its clones) issued to the backend, counted per
/// backend call (`RequestQueueStats` in JS).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RequestQueueStats {
    /// Adds, `mark_request_as_handled` and `reclaim_request` calls.
    pub write_count: u64,
    /// `fetch_next_request` calls.
    pub head_item_read_count: u64,
}

#[derive(Default)]
struct RequestQueueCounters {
    write: AtomicU64,
    head_item_read: AtomicU64,
}

/// A queue of requests to crawl, deduplicated by unique key. Cloning is cheap and clones share
/// the queue.
#[derive(Clone)]
pub struct RequestQueue {
    identity: Arc<StorageIdentity>,
    backend: Arc<dyn RequestQueueBackend>,
    cache_link: CacheLink,
    added: Arc<Mutex<DedupCache>>,
    /// The highest expected processing time passed on to the backend.
    expected_processing_time: Arc<Mutex<Duration>>,
    counters: Arc<RequestQueueCounters>,
    url_list_fetcher: Arc<Mutex<Option<Arc<dyn UrlListFetcher>>>>,
    /// The proxy each remote list is downloaded through (`proxyConfiguration` in JS).
    url_list_proxy: Arc<Mutex<Option<crate::storage::request_list::ProxyUrlFunction>>>,
    in_progress_batches: InProgressBatches,
    /// Set on the `Migrating` event: nothing is fetched any more (`#queuePausedForMigration`).
    paused_for_migration: Arc<AtomicBool>,
    /// The `Migrating` listener [`with_events`](Self::with_events) registered, which
    /// [`drop_storage`](Self::drop_storage) removes (`#onMigrating`).
    migration_listener: Arc<Mutex<Option<(EventManager, ListenerId)>>>,
}

impl std::fmt::Debug for RequestQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestQueue").finish_non_exhaustive()
    }
}

impl RequestQueue {
    /// Opens a new handle on `storage`, outside the instance cache of [`Services`](crate::Services);
    /// [`Services::open_request_queue`](crate::Services::open_request_queue)
    /// returns the same instance on every call.
    pub async fn open(storage: &dyn StorageBackend, id: impl Into<StorageRef>) -> StorageResult<Self> {
        let id = &id.into().resolve(storage, StorageKind::RequestQueue).await?;
        let backend = storage.create_request_queue_backend(id).await?;
        let info = backend.get_metadata().await?;
        Ok(Self::from_backend(info.id, info.name, backend))
    }

    /// A handle on `backend`, the queue with this `id` and `name` (`new RequestQueue({ id,
    /// name, client })`).
    pub fn from_backend(id: impl Into<String>, name: Option<String>, backend: Arc<dyn RequestQueueBackend>) -> Self {
        RequestQueue {
            identity: StorageIdentity::new(id, name),
            backend,
            cache_link: CacheLink::default(),
            added: Arc::default(),
            expected_processing_time: Arc::default(),
            counters: Arc::default(),
            url_list_fetcher: Arc::default(),
            url_list_proxy: Arc::default(),
            in_progress_batches: InProgressBatches::default(),
            paused_for_migration: Arc::default(),
            migration_listener: Arc::default(),
        }
    }

    /// The id the storage backend gave this storage (`id`).
    pub fn id(&self) -> &str {
        &self.identity.id
    }

    /// The name of a named storage (`name`); `None` for the default and aliased ones.
    pub fn name(&self) -> Option<&str> {
        self.identity.name.as_deref()
    }

    /// Stops fetching requests once `events` emits [`Event::Migrating`](crate::Event::Migrating),
    /// as the queues of Crawlee for JS do: the run is about to move to another host, where the
    /// requests are fetched again. Queues opened through [`Services`](crate::Services) listen to
    /// its events.
    pub fn with_events(self, events: &EventManager) -> Self {
        let paused = self.paused_for_migration.clone();
        let id = events.on(EventKind::Migrating, move |_| {
            paused.store(true, Ordering::Release);
            async {}
        });
        if let Some((events, id)) = self.migration_listener.lock().replace((events.clone(), id)) {
            events.off(id);
        }
        self
    }

    pub(crate) fn with_cache_link(mut self, link: CacheLink) -> Self {
        self.cache_link = link;
        self
    }

    pub fn backend(&self) -> &Arc<dyn RequestQueueBackend> {
        &self.backend
    }

    /// Whether two handles point at the same storage.
    pub fn same_storage(&self, other: &RequestQueue) -> bool {
        Arc::ptr_eq(&self.backend, &other.backend)
    }

    /// Adds one request (`addRequest`). Fails with [`StorageError::InvalidArgument`] when the
    /// backend rejects it (reports it as unprocessed), as it does with malformed request data.
    /// Crawlee for JS returns a result without an id there, which reads as "added".
    pub async fn add_request(
        &self,
        request: impl Into<Request>,
        forefront: bool,
    ) -> StorageResult<RequestQueueOperationInfo> {
        let request = request.into();
        reject_request_with_id(&request)?;
        let (url, unique_key) = (request.url.clone(), request.unique_key.clone());
        let mut result = self.add_requests(vec![request], forefront).await?;
        let processed = result.processed_requests.pop().ok_or_else(|| {
            StorageError::InvalidArgument(format!(
                "the request queue rejected the request {url} (unique key {unique_key})"
            ))
        })?;
        Ok(RequestQueueOperationInfo::from_processed(processed, forefront))
    }

    /// Adds requests in one batch (`addRequests`), deduplicated by unique key: the first request
    /// of each key in the batch, and none this handle added before.
    ///
    /// In an open storage transaction, the requests are recorded in it. Under the `deferred`
    /// request queue policy, they are added when it commits: until then, a request is reported as
    /// already present when the transaction already holds it, when this handle added it before,
    /// or when the queue has it (one lookup a request), and as new otherwise, with the id its
    /// unique key gives. [`get_request`](Self::get_request) in the transaction sees the requests
    /// it holds.
    pub async fn add_requests(&self, requests: Vec<Request>, forefront: bool) -> StorageResult<BatchAddRequestsResult> {
        // Before anything is added, as the `Request` constructor throws in JS.
        if let Some(request) = requests.iter().find(|request| !crawlee_utils::is_allowed_url_scheme(&request.url)) {
            return Err(StorageError::InvalidArgument(format!(
                "Invalid request URL '{}': {}.",
                request.url,
                crawlee_utils::UNSUPPORTED_SCHEME_MESSAGE
            )));
        }
        if let Some(transaction) = active_storage_transaction() {
            if transaction.policy().request_queue == StorageWriteMode::Deferred {
                return self.add_requests_deferred(&transaction, requests, forefront).await;
            }
            transaction.record_enqueued(requests.iter().map(enqueued_url));
        }
        self.add_requests_now(requests, forefront).await
    }

    /// [`add_requests`](Self::add_requests) under the `deferred` policy (`#addRequestDeferred`),
    /// one request after the other, as each may need a lookup in the queue.
    async fn add_requests_deferred(
        &self,
        transaction: &StorageTransaction,
        requests: Vec<Request>,
        forefront: bool,
    ) -> StorageResult<BatchAddRequestsResult> {
        let mut result = BatchAddRequestsResult::default();
        for request in requests {
            let present = |handled: bool, request_id: Option<String>| ProcessedRequest {
                request_id: request_id.unwrap_or_else(|| unique_key_to_request_id(&request.unique_key)),
                unique_key: request.unique_key.clone(),
                was_already_present: true,
                was_already_handled: handled,
            };
            // This transaction's own requests, then those this handle added, then a lookup: the
            // cache is bounded, so a miss does not prove the queue lacks the request.
            let known = if transaction.buffered_request(self, &request.unique_key).is_some() {
                Some(present(false, None))
            } else if let Some(cached) = self.added.lock().get(&request.unique_key) {
                Some(present(cached.handled, None))
            } else {
                let existing = self.backend.get_request(&request.unique_key).await?;
                existing.map(|existing| present(existing.handled_at.is_some(), existing.id))
            };
            if let Some(known) = known {
                transaction.record_enqueued([enqueued_url(&request)]);
                result.processed_requests.push(known);
                continue;
            }
            let processed = ProcessedRequest {
                request_id: unique_key_to_request_id(&request.unique_key),
                unique_key: request.unique_key.clone(),
                was_already_present: false,
                was_already_handled: false,
            };
            if transaction.buffer_request(self, request.clone(), forefront) {
                result.processed_requests.push(processed);
                continue;
            }
            // The transaction closed during the lookup: the request is added now, as a
            // transaction that is closed takes no more writes.
            let added = self.add_requests_now(vec![request], forefront).await?;
            result.processed_requests.extend(added.processed_requests);
            result.unprocessed_requests.extend(added.unprocessed_requests);
        }
        Ok(result)
    }

    /// Adds the requests a transaction held (`commitJournalEntries`): those for the back of the
    /// queue in one call, then those for the forefront in another. The requests the backend
    /// rejects are warned about and skipped, as retrying them would fail again.
    pub(crate) async fn commit_buffered_requests(
        &self,
        requests: indexmap::IndexMap<String, (Request, bool)>,
    ) -> StorageResult<()> {
        let (forefront, back): (Vec<_>, Vec<_>) = requests.into_values().partition(|(_, forefront)| *forefront);
        for (requests, forefront) in [(back, false), (forefront, true)] {
            if requests.is_empty() {
                continue;
            }
            let requests = requests.into_iter().map(|(request, _)| request).collect();
            self.count_write();
            let added = self.backend.add_batch_of_requests(requests, forefront).await?;
            {
                let mut cache = self.added.lock();
                for processed in &added.processed_requests {
                    cache.insert(
                        &processed.unique_key,
                        CachedRequest { handled: processed.was_already_handled, forefront },
                    );
                }
            }
            if !added.unprocessed_requests.is_empty() {
                tracing::warn!(
                    unprocessed_requests = ?added.unprocessed_requests,
                    "Some requests were rejected by the request queue while committing a storage transaction and \
                     will be skipped. This usually means the request data is malformed (e.g. an invalid 'userData' \
                     shape)."
                );
            }
        }
        Ok(())
    }

    /// Adds the requests to the backend, those this handle added before aside.
    async fn add_requests_now(&self, requests: Vec<Request>, forefront: bool) -> StorageResult<BatchAddRequestsResult> {
        let mut result = BatchAddRequestsResult::default();
        let mut to_add = Vec::with_capacity(requests.len());
        // A batch keeps the first request of each unique key, as in Crawlee for JS: the Apify
        // platform rejects a whole batch that repeats one.
        let mut in_batch = std::collections::HashSet::with_capacity(requests.len());
        {
            let cache = self.added.lock();
            for request in requests {
                // As in JS, a cached request is not added again, not even to the forefront.
                if let Some(cached) = cache.get(&request.unique_key) {
                    result.processed_requests.push(ProcessedRequest {
                        request_id: unique_key_to_request_id(&request.unique_key),
                        unique_key: request.unique_key,
                        was_already_present: true,
                        was_already_handled: cached.handled,
                    });
                } else if in_batch.insert(request.unique_key.clone()) {
                    to_add.push(request);
                }
            }
        }

        if to_add.is_empty() {
            return Ok(result);
        }

        self.count_write();
        let added = self.backend.add_batch_of_requests(to_add, forefront).await?;
        {
            let mut cache = self.added.lock();
            for processed in &added.processed_requests {
                cache
                    .insert(&processed.unique_key, CachedRequest { handled: processed.was_already_handled, forefront });
            }
        }
        result.processed_requests.extend(added.processed_requests);
        result.unprocessed_requests.extend(added.unprocessed_requests);
        Ok(result)
    }

    /// The request with `unique_key` (`getRequest`): in a storage transaction, one it adds on
    /// commit (the `deferred` policy) as well.
    pub async fn get_request(&self, unique_key: &str) -> StorageResult<Option<Request>> {
        if let Some(buffered) =
            active_storage_transaction().and_then(|transaction| transaction.buffered_request(self, unique_key))
        {
            return Ok(Some(buffered));
        }
        self.backend.get_request(unique_key).await
    }

    /// The queue's metadata. Within a storage transaction, the requests it adds when it commits
    /// count as pending, as in JS.
    pub async fn get_info(&self) -> StorageResult<RequestQueueInfo> {
        let mut info = self.backend.get_metadata().await?;
        let buffered = self.buffered_request_count();
        info.total_request_count += buffered;
        info.pending_request_count += buffered;
        Ok(info)
    }

    /// The requests the current task's storage transaction adds to this queue when it commits.
    fn buffered_request_count(&self) -> u64 {
        active_storage_transaction().map_or(0, |transaction| transaction.buffered_request_count(self))
    }

    /// Removes every request, and forgets what this client cached about them, so the queue behaves
    /// as if freshly opened. Fails within a storage transaction.
    pub async fn purge(&self) -> StorageResult<()> {
        reject_operation_in_transaction("RequestQueue::purge()", None)?;
        self.backend.purge().await?;
        self.added.lock().clear();
        self.in_progress_batches.reset();
        *self.expected_processing_time.lock() = Duration::ZERO;
        Ok(())
    }

    /// Sets how [`add_requests_from_url`](Self::add_requests_from_url) downloads its lists.
    pub fn set_url_list_fetcher(&self, fetcher: Arc<dyn UrlListFetcher>) {
        *self.url_list_fetcher.lock() = Some(fetcher);
    }

    /// Sets the proxy that [`add_requests_from_url`](Self::add_requests_from_url) downloads each
    /// list through: a new one for each list, as JS asks `proxyConfiguration.newProxyInfo()`.
    pub fn set_url_list_proxy(&self, proxy_url: impl Fn() -> Option<String> + Send + Sync + 'static) {
        *self.url_list_proxy.lock() = Some(Arc::new(proxy_url));
    }

    /// Downloads the list at `source.requests_from_url`, and adds a request for every URL in it
    /// with [`add_requests_batched`](RequestManager::add_requests_batched): the first batch before
    /// returning, the rest in the background (`addRequest({ requestsFromUrl })` in JS). Returns
    /// the requests of the first batch.
    pub async fn add_requests_from_url(
        &self,
        source: RequestsFromUrl,
        forefront: bool,
    ) -> StorageResult<Vec<ProcessedRequest>> {
        let fetcher = self.url_list_fetcher.lock().clone();
        let proxy_url = self.url_list_proxy.lock().clone().and_then(|proxy_url| proxy_url());
        let requests = source.fetch_requests(fetcher.as_deref(), proxy_url.as_deref()).await?;
        let fetched_count = requests.len();
        let sample = source.sample(&requests);
        let added = if requests.is_empty() {
            Vec::new()
        } else {
            let options = AddRequestsBatchedOptions { forefront, ..Default::default() };
            self.add_requests_batched(requests.into(), options).await?.added_requests
        };
        tracing::info!(
            requests_from_url = source.requests_from_url,
            regex = ?source.regex,
            fetched_count,
            imported_count = added.len(),
            duplicate_count = fetched_count.saturating_sub(added.len()),
            sample = ?sample,
            "Fetched and loaded Requests from a remote resource."
        );
        Ok(added)
    }

    pub fn stats(&self) -> RequestQueueStats {
        RequestQueueStats {
            write_count: self.counters.write.load(Ordering::Relaxed),
            head_item_read_count: self.counters.head_item_read.load(Ordering::Relaxed),
        }
    }

    fn count_write(&self) {
        self.counters.write.fetch_add(1, Ordering::Relaxed);
    }

    fn cache_request(&self, unique_key: &str, handled: bool, forefront: bool) {
        self.added.lock().insert(unique_key, CachedRequest { handled, forefront });
    }

    /// Removes the queue from its storage (`drop`). Fails within a storage transaction.
    pub async fn drop_storage(&self) -> StorageResult<()> {
        reject_operation_in_transaction("RequestQueue::drop_storage()", None)?;
        self.added.lock().clear();
        self.backend.drop_storage().await?;
        // The event manager outlives the queue, as in JS, which removes its listener here too.
        if let Some((events, id)) = self.migration_listener.lock().take() {
            events.off(id);
        }
        self.cache_link.evict(Arc::as_ptr(&self.backend) as *const ());
        Ok(())
    }
}

/// A request that has an id already is one of a queue (`addRequest` and `addRequestsBatched`
/// reject it in JS; `addRequests` doesn't).
fn reject_request_with_id(request: &Request) -> StorageResult<()> {
    match request.id {
        Some(_) => Err(StorageError::InvalidArgument(format!(
            "Request options are not valid, the 'id' property must not be present. Input: {}",
            serde_json::to_string(request).unwrap_or_else(|_| request.url.clone())
        ))),
        None => Ok(()),
    }
}

/// How a transaction records an added request.
fn enqueued_url(request: &Request) -> EnqueuedUrl {
    EnqueuedUrl { url: request.url.clone(), label: request.label().map(str::to_owned) }
}

/// Why the queue operations the crawler processes requests with fail within a storage
/// transaction.
const BOOKKEEPING: &str =
    "it is part of the crawler request-processing bookkeeping, which a transaction must not affect.";

#[async_trait]
impl RequestLoader for RequestQueue {
    /// Fails within a storage transaction.
    async fn fetch_next_request(&self) -> StorageResult<Option<Request>> {
        reject_operation_in_transaction("RequestQueue::fetch_next_request()", Some(BOOKKEEPING))?;
        if self.paused_for_migration.load(Ordering::Acquire) {
            return Ok(None);
        }
        self.counters.head_item_read.fetch_add(1, Ordering::Relaxed);
        self.backend.fetch_next_request().await
    }

    /// Fails within a storage transaction.
    async fn mark_request_as_handled(&self, request: &mut Request) -> StorageResult<Option<RequestQueueOperationInfo>> {
        reject_operation_in_transaction("RequestQueue::mark_request_as_handled()", Some(BOOKKEEPING))?;
        let previous = request.handled_at.clone();
        if request.handled_at.is_none() {
            request.handled_at = Some(crate::now_iso());
        }
        // As in JS, where the request last went (by this handle's cache), or the back.
        let forefront = self.added.lock().get(&request.unique_key).is_some_and(|cached| cached.forefront);
        self.count_write();
        let Some(info) = self.backend.mark_request_as_handled(request).await? else {
            // The request was not in progress: nothing changed, the request included.
            request.handled_at = previous;
            return Ok(None);
        };
        self.cache_request(&request.unique_key, info.was_already_handled, forefront);
        Ok(Some(RequestQueueOperationInfo::new(info, request.unique_key.clone(), forefront)))
    }

    async fn check_readiness(&self) -> StorageResult<RequestSourceStatus> {
        // The requests the transaction adds are pending from its point of view.
        if self.buffered_request_count() > 0 || !self.backend.is_empty().await? {
            return Ok(RequestSourceStatus::Ready);
        }
        // Not finished while requests are still being added in the background.
        if !self.in_progress_batches.any() && self.backend.is_finished().await? {
            return Ok(RequestSourceStatus::Finished);
        }
        Ok(RequestSourceStatus::Waiting { ready_at: None })
    }

    async fn handled_count(&self) -> StorageResult<u64> {
        Ok(self.backend.get_metadata().await?.handled_request_count)
    }

    async fn total_count(&self) -> StorageResult<u64> {
        Ok(self.get_info().await?.total_request_count)
    }

    async fn pending_count(&self) -> StorageResult<u64> {
        let info = self.get_info().await?;
        Ok(info.total_request_count.saturating_sub(info.handled_request_count))
    }
}

#[async_trait]
impl RequestManager for RequestQueue {
    /// A plain queue paces nothing.
    fn record_pacing_signal(&self, _signal: &PacingSignal) -> StorageResult<bool> {
        Ok(false)
    }

    async fn purge(&self) -> StorageResult<()> {
        RequestQueue::purge(self).await
    }

    async fn drop_storage(&self) -> StorageResult<()> {
        RequestQueue::drop_storage(self).await
    }

    async fn add_request(&self, request: Request, forefront: bool) -> StorageResult<RequestQueueOperationInfo> {
        RequestQueue::add_request(self, request, forefront).await
    }

    async fn add_requests_batched(
        &self,
        requests: RequestStream,
        options: AddRequestsBatchedOptions,
    ) -> StorageResult<AddRequestsBatchedResult> {
        let queue = self.clone();
        let forefront = options.forefront;
        drain_request_batches(requests, &options, &self.in_progress_batches, move |chunk, _is_initial| {
            let queue = queue.clone();
            async move {
                chunk.iter().try_for_each(reject_request_with_id)?;
                let added = queue.add_requests(chunk, forefront).await?;
                // What the backend reports as unprocessed is a rejection, not a transient failure
                // (the backend retries those): warned about and skipped.
                if !added.unprocessed_requests.is_empty() {
                    tracing::warn!(
                        unprocessed_requests = ?added.unprocessed_requests,
                        "Some requests were rejected by the request queue and will be skipped. This usually means \
                         the request data is malformed (e.g. an invalid 'userData' shape)."
                    );
                }
                Ok(added.processed_requests)
            }
        })
        .await
    }

    async fn reclaim_request(
        &self,
        request: &Request,
        forefront: bool,
    ) -> StorageResult<Option<RequestQueueOperationInfo>> {
        reject_operation_in_transaction("RequestQueue::reclaim_request()", Some(BOOKKEEPING))?;
        self.count_write();
        let Some(info) = self.backend.reclaim_request(request, forefront).await? else { return Ok(None) };
        self.cache_request(&request.unique_key, info.was_already_handled, forefront);
        Ok(Some(RequestQueueOperationInfo::new(info, request.unique_key.clone(), forefront)))
    }

    async fn extend_request_processing_time(&self, request: &Request, by: Duration) -> StorageResult<bool> {
        let Some(id) = &request.id else { return Ok(false) };
        self.backend.extend_request_processing_time(id, by).await
    }

    /// Passed on to the backend only when it raises the highest time so far.
    async fn set_expected_request_processing_time(&self, duration: Duration) -> StorageResult<()> {
        {
            let mut expected = self.expected_processing_time.lock();
            if duration <= *expected {
                return Ok(());
            }
            *expected = duration;
        }
        self.backend.set_expected_request_processing_time(duration).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::backend::{QueueOperationInfo, StorageIdentifier};

    #[tokio::test]
    async fn downloads_a_list_of_urls_as_in_js() {
        // A byte order mark first, and a Latin-1 body, as `downloadListOfUrls({ encoding })`.
        let fetcher = FixedFetcher { body: "\u{feff}https://a.com/x,y https://b.com/", ..Default::default() };
        let urls = download_list_of_urls(Some(&fetcher), "https://list.test/", None, None, Some("http://p.test"))
            .await
            .unwrap();
        assert_eq!(urls, ["https://a.com/x", "https://b.com/"]);
        assert_eq!(*fetcher.proxies.lock(), [Some("http://p.test".to_owned())]);

        let with_commas: UrlRegex = URL_WITH_COMMAS_REGEX.clone().into();
        let urls =
            download_list_of_urls(Some(&fetcher), "https://list.test/", None, Some(&with_commas), None).await.unwrap();
        assert_eq!(urls, ["https://a.com/x,y", "https://b.com/"]);

        // The two UTF-8 bytes of `é` read as Latin-1 are `Ã©`, and `©` ends the URL.
        let latin1 = FixedFetcher { body: "https://a.com/\u{e9}", ..Default::default() };
        let urls = download_list_of_urls(Some(&latin1), "https://list.test/", None, None, None).await.unwrap();
        assert_eq!(urls, ["https://a.com/\u{e9}"]);
        let urls =
            download_list_of_urls(Some(&latin1), "https://list.test/", Some("latin1"), None, None).await.unwrap();
        assert_eq!(urls, ["https://a.com/\u{c3}"]);
        assert!(download_list_of_urls(Some(&latin1), "https://list.test/", Some("koi8-r"), None, None).await.is_err());
    }
    use crate::storage::batched_adds::AddRequestsBatchedOptions;
    use crate::storage::memory::MemoryStorageBackend;

    #[test]
    fn a_fetched_request_that_cannot_be_read_is_to_be_marked_handled() {
        let ok = serde_json::json!({ "url": "https://a.dev/", "uniqueKey": "https://a.dev" });
        assert_eq!(read_fetched_request(ok).unwrap().url, "https://a.dev/");

        let broken = serde_json::json!({ "url": "https://a.dev/", "uniqueKey": 42, "errorMessages": ["first"] });
        let handled = read_fetched_request(broken).unwrap_err();
        assert_eq!(handled["errorMessages"][0], "first");
        assert_eq!(handled["errorMessages"].as_array().unwrap().len(), 2);
        assert!(handled["handledAt"].is_string());
        assert_eq!(handled["url"], "https://a.dev/");

        let ftp = serde_json::json!({ "url": "ftp://a.dev/", "uniqueKey": "ftp://a.dev/" });
        let handled = read_fetched_request(ftp).unwrap_err();
        assert!(handled["errorMessages"][0].as_str().unwrap().contains("unsupported URL scheme"), "{handled}");
    }

    #[tokio::test]
    async fn a_batch_with_another_scheme_than_http_is_refused_whole() {
        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let requests = vec![Request::new("https://example.com/a"), Request::new("javascript:alert(1)")];
        let err = queue.add_requests(requests, false).await.unwrap_err();
        assert!(err.to_string().contains("Invalid request URL 'javascript:alert(1)'"), "{err}");
        assert!(queue.check_readiness().await.unwrap() != RequestSourceStatus::Ready, "nothing added");
    }

    /// As `RequestQueueOperationInfo` in JS: the unique key, and the forefront flag of the call,
    /// or for a request marked handled, of its last add or reclaim.
    #[tokio::test]
    async fn operations_report_the_unique_key_and_the_forefront() {
        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let added = RequestManager::add_request(&queue, Request::new("https://a.dev/1"), true).await.unwrap();
        assert_eq!(
            (added.unique_key.as_str(), added.forefront, added.was_already_present),
            ("https://a.dev/1", true, false)
        );
        let again = queue.add_request("https://a.dev/1", false).await.unwrap();
        assert_eq!((again.forefront, again.was_already_present), (false, true), "the call's flag, from the cache");

        let mut request = queue.fetch_next_request().await.unwrap().unwrap();
        let reclaimed = queue.reclaim_request(&request, false).await.unwrap().unwrap();
        assert_eq!((reclaimed.unique_key.as_str(), reclaimed.forefront), ("https://a.dev/1", false));
        request = queue.fetch_next_request().await.unwrap().unwrap();
        let handled = queue.mark_request_as_handled(&mut request).await.unwrap().unwrap();
        assert_eq!((handled.forefront, handled.was_already_handled), (false, false), "as last reclaimed");

        queue.add_request("https://a.dev/2", true).await.unwrap();
        let mut second = queue.fetch_next_request().await.unwrap().unwrap();
        let handled = queue.mark_request_as_handled(&mut second).await.unwrap().unwrap();
        assert_eq!((handled.unique_key.as_str(), handled.forefront), ("https://a.dev/2", true), "as added");
    }

    #[tokio::test]
    async fn repeated_adds_are_served_from_the_cache() {
        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();

        let first = queue.add_request("https://example.com/a", false).await.unwrap();
        assert!(!first.was_already_present);
        let second = queue.add_request("https://example.com/a/", false).await.unwrap();
        assert!(second.was_already_present);
        assert_eq!(first.request_id, second.request_id);

        let mut request = queue.fetch_next_request().await.unwrap().unwrap();
        queue.mark_request_as_handled(&mut request).await.unwrap();
        assert!(request.handled_at.is_some());
        assert_eq!(queue.check_readiness().await.unwrap(), RequestSourceStatus::Finished);
        assert_eq!(queue.handled_count().await.unwrap(), 1);
    }

    fn urls(count: usize) -> Vec<Request> {
        (0..count).map(|i| Request::from(format!("https://example.com/{i}"))).collect()
    }

    #[tokio::test]
    async fn batched_adds_return_after_the_first_batch_and_keep_the_queue_unfinished() {
        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let options = AddRequestsBatchedOptions {
            batch_size: 10,
            wait_between_batches: Duration::from_millis(50),
            ..Default::default()
        };

        let result = queue.add_requests_batched(urls(25).into(), options).await.unwrap();
        assert_eq!(result.added_requests.len(), 10);
        let remainder = result.wait_for_all_requests_to_be_added.expect("background batches");

        // While batches are still being added, the queue is not finished, even when nothing is
        // pending or in progress.
        while let Some(mut request) = queue.fetch_next_request().await.unwrap() {
            queue.mark_request_as_handled(&mut request).await.unwrap();
        }
        assert!(queue.check_readiness().await.unwrap() != RequestSourceStatus::Finished);

        assert_eq!(remainder.await.unwrap().unwrap().len(), 15);
        while let Some(mut request) = queue.fetch_next_request().await.unwrap() {
            queue.mark_request_as_handled(&mut request).await.unwrap();
        }
        assert_eq!(queue.check_readiness().await.unwrap(), RequestSourceStatus::Finished);
        assert_eq!(queue.handled_count().await.unwrap(), 25);
    }

    #[tokio::test]
    async fn batched_adds_can_wait_for_every_batch() {
        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let options = AddRequestsBatchedOptions {
            batch_size: 10,
            wait_between_batches: Duration::ZERO,
            wait_for_all_requests_to_be_added: true,
            ..Default::default()
        };

        let result = queue.add_requests_batched(urls(25).into(), options).await.unwrap();
        assert_eq!(result.added_requests.len(), 25);
        assert!(result.wait_for_all_requests_to_be_added.is_none());
        assert_eq!(queue.get_info().await.unwrap().total_request_count, 25);
    }

    #[tokio::test]
    async fn a_single_batch_adds_nothing_in_the_background() {
        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();

        let result = queue.add_requests_batched(urls(5).into(), AddRequestsBatchedOptions::default()).await.unwrap();
        assert_eq!(result.added_requests.len(), 5);
        assert!(result.wait_for_all_requests_to_be_added.is_none());
    }

    /// A backend that records the unique keys of each batch it gets, as the Apify platform sees them
    /// (it rejects a batch that repeats one).
    struct RecordingBackend {
        inner: Arc<dyn RequestQueueBackend>,
        batches: Mutex<Vec<Vec<String>>>,
        expected_times: Mutex<Vec<Duration>>,
        /// Reports every request as unprocessed, as a backend rejecting malformed data does.
        reject: std::sync::atomic::AtomicBool,
    }

    impl RecordingBackend {
        async fn new(storage: &MemoryStorageBackend) -> Arc<Self> {
            let inner = storage.create_request_queue_backend(&StorageIdentifier::Default).await.unwrap();
            Arc::new(RecordingBackend {
                inner,
                batches: Mutex::default(),
                expected_times: Mutex::default(),
                reject: Default::default(),
            })
        }
    }

    #[async_trait]
    impl RequestQueueBackend for RecordingBackend {
        async fn get_metadata(&self) -> StorageResult<RequestQueueInfo> {
            self.inner.get_metadata().await
        }
        async fn drop_storage(&self) -> StorageResult<()> {
            self.inner.drop_storage().await
        }
        async fn purge(&self) -> StorageResult<()> {
            self.inner.purge().await
        }
        async fn add_batch_of_requests(
            &self,
            requests: Vec<Request>,
            forefront: bool,
        ) -> StorageResult<BatchAddRequestsResult> {
            self.batches.lock().push(requests.iter().map(|request| request.unique_key.clone()).collect());
            if self.reject.load(Ordering::Relaxed) {
                let unprocessed_requests = requests
                    .into_iter()
                    .map(|request| crate::storage::backend::UnprocessedRequest {
                        unique_key: request.unique_key,
                        url: request.url,
                        method: Some(request.method),
                    })
                    .collect();
                return Ok(BatchAddRequestsResult { processed_requests: Vec::new(), unprocessed_requests });
            }
            self.inner.add_batch_of_requests(requests, forefront).await
        }
        async fn get_request(&self, unique_key: &str) -> StorageResult<Option<Request>> {
            self.inner.get_request(unique_key).await
        }
        async fn fetch_next_request(&self) -> StorageResult<Option<Request>> {
            self.inner.fetch_next_request().await
        }
        async fn mark_request_as_handled(&self, request: &Request) -> StorageResult<Option<QueueOperationInfo>> {
            self.inner.mark_request_as_handled(request).await
        }
        async fn reclaim_request(
            &self,
            request: &Request,
            forefront: bool,
        ) -> StorageResult<Option<QueueOperationInfo>> {
            self.inner.reclaim_request(request, forefront).await
        }
        async fn is_empty(&self) -> StorageResult<bool> {
            self.inner.is_empty().await
        }
        async fn is_finished(&self) -> StorageResult<bool> {
            self.inner.is_finished().await
        }
        async fn set_expected_request_processing_time(&self, duration: Duration) -> StorageResult<()> {
            self.expected_times.lock().push(duration);
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_request_the_backend_rejects_is_an_error_not_already_present() {
        let storage = MemoryStorageBackend::new();
        let backend = RecordingBackend::new(&storage).await;
        let queue = RequestQueue::from_backend("test", None, backend.clone());

        backend.reject.store(true, Ordering::Relaxed);
        let err = queue.add_request("https://example.com/a", false).await.unwrap_err();
        assert!(matches!(err, StorageError::InvalidArgument(_)), "{err}");
        assert!(err.to_string().contains("https://example.com/a"), "{err}");

        // Nothing was cached: once the backend takes it, the request is added.
        backend.reject.store(false, Ordering::Relaxed);
        assert!(!queue.add_request("https://example.com/a", false).await.unwrap().was_already_present);
    }

    #[tokio::test]
    async fn a_batch_reaches_the_backend_without_repeated_unique_keys() {
        let storage = MemoryStorageBackend::new();
        let backend = RecordingBackend::new(&storage).await;
        let queue = RequestQueue::from_backend("test", None, backend.clone());

        for forefront in [false, true] {
            let requests = ["https://example.com/a", "https://example.com/a/", "https://example.com/b"]
                .map(|url| Request::new(format!("{url}?forefront={forefront}")));
            let result = queue.add_requests(requests.to_vec(), forefront).await.unwrap();
            assert!(result.unprocessed_requests.is_empty());
        }

        let batches = backend.batches.lock().clone();
        assert_eq!(batches.len(), 2);
        for batch in batches {
            let mut unique = batch.clone();
            unique.dedup();
            assert_eq!(batch.len(), 2, "{batch:?}");
            assert_eq!(unique, batch);
        }
    }

    #[tokio::test]
    async fn a_cached_add_reports_whether_the_request_was_handled() {
        let storage = MemoryStorageBackend::new();
        let first = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        first.add_request("https://example.com/a", false).await.unwrap();
        let mut request = first.fetch_next_request().await.unwrap().unwrap();
        first.mark_request_as_handled(&mut request).await.unwrap();

        // A new client learns from the backend that the request was handled, and remembers it.
        let backend = RecordingBackend::new(&storage).await;
        let queue = RequestQueue::from_backend("test", None, backend.clone());
        for _ in 0..2 {
            let added = queue.add_request("https://example.com/a", false).await.unwrap();
            assert!(added.was_already_present && added.was_already_handled);
        }
        assert_eq!(backend.batches.lock().len(), 1, "the second add is served from the cache");
    }

    #[tokio::test]
    async fn a_cached_forefront_add_is_served_from_the_cache() {
        let storage = MemoryStorageBackend::new();
        let backend = RecordingBackend::new(&storage).await;
        let queue = RequestQueue::from_backend("test", None, backend.clone());
        queue.add_request("https://example.com/a", false).await.unwrap();
        let again = queue.add_request("https://example.com/a", true).await.unwrap();
        assert!(again.was_already_present);
        assert_eq!(backend.batches.lock().len(), 1);
    }

    #[tokio::test]
    async fn marking_and_reclaiming_update_the_cache() {
        let storage = MemoryStorageBackend::new();
        let backend = RecordingBackend::new(&storage).await;
        let queue = RequestQueue::from_backend("test", None, backend.clone());
        queue.add_request("https://example.com/a", false).await.unwrap();
        let mut request = queue.fetch_next_request().await.unwrap().unwrap();
        // As in JS, the cache keeps the `was_already_handled` the backend reports: the state
        // before the request was marked.
        queue.mark_request_as_handled(&mut request).await.unwrap();
        assert!(!queue.add_request("https://example.com/a", false).await.unwrap().was_already_handled);
        queue.mark_request_as_handled(&mut request).await.unwrap();
        assert!(queue.add_request("https://example.com/a", false).await.unwrap().was_already_handled);
        assert_eq!(backend.batches.lock().len(), 1);
    }

    #[tokio::test]
    async fn a_request_the_backend_does_not_mark_keeps_no_handled_at() {
        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let mut request = Request::new("https://example.com/unknown");
        assert!(queue.mark_request_as_handled(&mut request).await.unwrap().is_none());
        assert!(request.handled_at.is_none());
    }

    #[tokio::test]
    async fn the_expected_processing_time_is_only_raised() {
        let storage = MemoryStorageBackend::new();
        let backend = RecordingBackend::new(&storage).await;
        let queue = RequestQueue::from_backend("test", None, backend.clone());
        for secs in [60, 30, 90, 90] {
            queue.set_expected_request_processing_time(Duration::from_secs(secs)).await.unwrap();
        }
        assert_eq!(*backend.expected_times.lock(), [Duration::from_secs(60), Duration::from_secs(90)]);

        queue.purge().await.unwrap();
        queue.set_expected_request_processing_time(Duration::from_secs(30)).await.unwrap();
        assert_eq!(backend.expected_times.lock().last(), Some(&Duration::from_secs(30)));
    }

    #[tokio::test]
    async fn purge_empties_the_queue_and_its_caches() {
        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        queue.add_request("https://example.com/a", false).await.unwrap();
        queue.purge().await.unwrap();
        assert_eq!(queue.check_readiness().await.unwrap(), RequestSourceStatus::Finished);
        assert!(!queue.add_request("https://example.com/a", false).await.unwrap().was_already_present);
    }

    #[tokio::test]
    async fn purge_forgets_the_batches_still_being_added() {
        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let options = AddRequestsBatchedOptions {
            batch_size: 1,
            wait_between_batches: Duration::from_secs(60),
            ..Default::default()
        };
        let result = queue.add_requests_batched(urls(3).into(), options).await.unwrap();
        assert!(result.wait_for_all_requests_to_be_added.is_some());
        // The second batch is added right away, the third after a minute.
        while queue.get_info().await.unwrap().total_request_count < 2 {
            tokio::task::yield_now().await;
        }
        assert!(queue.check_readiness().await.unwrap() != RequestSourceStatus::Finished);

        // As if freshly opened: the batches of before do not keep it unfinished.
        queue.purge().await.unwrap();
        assert_eq!(queue.check_readiness().await.unwrap(), RequestSourceStatus::Finished);
    }

    #[tokio::test]
    async fn a_migration_pauses_fetching() {
        let services = crate::Services::in_memory();
        let queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
        queue.add_request("https://example.com/a", false).await.unwrap();

        services.events.emit(crate::Event::Migrating);
        services.events.wait_for_all_listeners_to_complete().await;
        assert!(queue.fetch_next_request().await.unwrap().is_none());
        assert_eq!(queue.stats().head_item_read_count, 0);
        assert!(queue.check_readiness().await.unwrap() != RequestSourceStatus::Finished);
    }

    /// As `addRequest` and `addRequestsBatched` in JS, a request with an id is rejected;
    /// `add_requests` (`addRequests`) takes it.
    #[tokio::test]
    async fn a_request_with_an_id_is_rejected() {
        let services = crate::Services::in_memory();
        let queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
        let mut request = Request::new("https://example.com/a");
        request.id = Some(unique_key_to_request_id(&request.unique_key));
        let err = queue.add_request(request.clone(), false).await.unwrap_err();
        assert!(err.to_string().contains("the 'id' property must not be present"), "{err}");
        let batched =
            queue.add_requests_batched(vec![request.clone()].into(), AddRequestsBatchedOptions::default()).await;
        assert!(batched.is_err());
        assert_eq!(queue.add_requests(vec![request], false).await.unwrap().processed_requests.len(), 1);
    }

    /// As JS, dropping a queue removes its `Migrating` listener from the event manager, which
    /// outlives it.
    #[tokio::test]
    async fn a_dropped_queue_stops_listening_for_migration() {
        let services = crate::Services::in_memory();
        let before = services.events.listener_count(EventKind::Migrating);
        let queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
        assert_eq!(services.events.listener_count(EventKind::Migrating), before + 1);
        queue.drop_storage().await.unwrap();
        assert_eq!(services.events.listener_count(EventKind::Migrating), before);
    }

    #[tokio::test]
    async fn counts_backend_calls() {
        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        queue.add_requests(urls(2), false).await.unwrap();
        queue.add_requests(urls(2), false).await.unwrap(); // served from the cache
        let mut request = queue.fetch_next_request().await.unwrap().unwrap();
        queue.reclaim_request(&request, false).await.unwrap();
        request = queue.fetch_next_request().await.unwrap().unwrap();
        queue.mark_request_as_handled(&mut request).await.unwrap();
        assert_eq!(queue.stats(), RequestQueueStats { write_count: 3, head_item_read_count: 2 });
    }

    /// Serves fixed bodies and records the URLs it fetched.
    #[derive(Default)]
    struct FixedFetcher {
        body: &'static str,
        fetched: Mutex<Vec<String>>,
        proxies: Mutex<Vec<Option<String>>>,
    }

    #[async_trait]
    impl UrlListFetcher for FixedFetcher {
        async fn fetch(&self, url: &str, proxy_url: Option<&str>) -> Result<Vec<u8>, BoxError> {
            self.fetched.lock().push(url.to_owned());
            self.proxies.lock().push(proxy_url.map(str::to_owned));
            if self.body == "fail" {
                return Err("connection refused".into());
            }
            Ok(self.body.as_bytes().to_vec())
        }
    }

    #[test]
    fn extracts_urls_line_by_line() {
        let text = "https://a.com/x, https://b.com/y\nnot a url\nhttp://www.příklad.cz:8080/z?q=1";
        assert_eq!(
            extract_urls(text, None),
            ["https://a.com/x", "https://b.com/y", "http://www.příklad.cz:8080/z?q=1"]
        );
        let only_b: UrlRegex = regex::Regex::new("https://b[^,]+").unwrap().into();
        assert_eq!(extract_urls(text, Some(&only_b)), ["https://b.com/y"]);
    }

    /// crawlee#4622.
    #[test]
    fn extracts_a_query_or_fragment_right_after_the_host() {
        let urls = [
            "https://example.com?q=crawlee&page=2",
            "https://example.com#section",
            "https://example.com:8080?q=crawlee",
        ];
        let text = urls.join("\n");
        assert_eq!(extract_urls(&text, None), urls);
        assert_eq!(extract_urls(&text, Some(&URL_WITH_COMMAS_REGEX.clone().into())), urls);
        assert_eq!(extract_urls("Have you seen https://example.com? It is great.", None), ["https://example.com"]);
    }

    #[test]
    fn a_list_regex_takes_js_syntax() {
        // Look-ahead and backreferences, as in the `RegExp` of a JS `requestsFromUrl` source.
        let text = "https://a.com/draft-1 https://a.com/page-2\nhttps://b.com/b/b/x https://b.com/a/b/x";
        let not_draft = UrlRegex::new(r"https://a\.com/(?!draft-)\S+").unwrap();
        assert_eq!(extract_urls(text, Some(&not_draft)), ["https://a.com/page-2"]);
        let repeated = UrlRegex::new(r"https://b\.com/(\w)/\1/\S*").unwrap();
        assert_eq!(extract_urls(text, Some(&repeated)), ["https://b.com/b/b/x"]);
        // `\w` is ASCII only, and `[^]` is any character.
        let text = "https://a.com/caf\u{e9} https://b.com/{id}";
        assert_eq!(extract_urls(text, Some(&UrlRegex::new(r"https://a\.com/\w+").unwrap())), ["https://a.com/caf"]);
        assert_eq!(extract_urls(text, Some(&UrlRegex::new(r"https://b[^]*{id}").unwrap())), ["https://b.com/{id}"]);
        assert!(UrlRegex::new(r"\p{L}").is_err());
    }

    /// crawlee#4380: internationalized and punycode top-level domains, and combining marks.
    #[test]
    fn extracts_urls_with_internationalized_top_level_domains() {
        let urls = [
            "https://пример.рф/путь",
            "https://xn--e1afmkfd.xn--p1ai/path",
            "https://例子.中国/",
            "https://उदाहरण.भारत/page",
            "https://test.みんな/",
        ];
        assert_eq!(extract_urls(&urls.join(" "), None), urls);

        // An ASCII top-level domain does not run into the text after it.
        let text = "詳細はhttps://example.comをご覧ください 请访问https://www.google.com获取更多信息";
        let expected = ["https://example.com", "https://www.google.com"];
        assert_eq!(extract_urls(text, None), expected);
    }

    #[tokio::test]
    async fn a_remote_list_is_downloaded_through_the_queues_proxy() {
        // `RequestQueue.open({ proxyConfiguration })` in JS.
        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let fetcher = Arc::new(FixedFetcher { body: "https://a.com/1", ..Default::default() });
        queue.set_url_list_fetcher(fetcher.clone());
        queue.add_requests_from_url(RequestsFromUrl::new("https://example.com/a.txt"), false).await.unwrap();
        queue.set_url_list_proxy(|| Some("http://proxy.test:8000".to_owned()));
        queue.add_requests_from_url(RequestsFromUrl::new("https://example.com/b.txt"), false).await.unwrap();
        assert_eq!(*fetcher.proxies.lock(), [None, Some("http://proxy.test:8000".to_owned())]);
    }

    #[tokio::test]
    async fn adds_the_requests_of_a_remote_list() {
        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let source = RequestsFromUrl::new("https://example.com/list.txt")
            .request(|url| Request::builder(url).label("LIST").build());

        // Without a fetcher, with a plain HTTP client, as JS's `FetchHttpClient`.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = socket.read(&mut [0; 4096]).await.unwrap();
            let body = "https://plain.com/1";
            let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
            socket.write_all(format!("{head}{body}").as_bytes()).await.unwrap();
        });
        let plain = RequestsFromUrl::new(format!("http://{address}/list.txt"));
        let added = queue.add_requests_from_url(plain, false).await.unwrap();
        assert_eq!(added.len(), 1);
        assert_eq!(queue.fetch_next_request().await.unwrap().unwrap().url, "https://plain.com/1");

        let fetcher =
            Arc::new(FixedFetcher { body: "https://a.com/1\nhttps://a.com/2 https://a.com/1", ..Default::default() });
        queue.set_url_list_fetcher(fetcher.clone());
        let added = queue.add_requests_from_url(source, false).await.unwrap();
        assert_eq!(added.len(), 2);
        let request = queue.fetch_next_request().await.unwrap().unwrap();
        assert_eq!((request.url.as_str(), request.label()), ("https://a.com/1", Some("LIST")));

        // A Google Sheets sharing link is fetched as it is (crawlee#4377). The Apify SDK rewrites
        // it in the Actor input.
        queue
            .add_requests_from_url(
                RequestsFromUrl::new("https://docs.google.com/spreadsheets/d/abc-1_x/edit#gid=0"),
                false,
            )
            .await
            .unwrap();
        assert_eq!(
            fetcher.fetched.lock().last().map(String::as_str),
            Some("https://docs.google.com/spreadsheets/d/abc-1_x/edit#gid=0")
        );

        let failing = RequestQueue::open(&storage, &StorageIdentifier::alias("other")).await.unwrap();
        failing.set_url_list_fetcher(Arc::new(FixedFetcher { body: "fail", ..Default::default() }));
        let err = failing.add_requests_from_url(RequestsFromUrl::new("https://x.com/l"), false).await.unwrap_err();
        assert!(err.to_string().ends_with("Cannot fetch a request list from https://x.com/l: connection refused"));
    }

    fn handled(handled: bool) -> CachedRequest {
        CachedRequest { handled, forefront: false }
    }

    #[test]
    fn dedup_cache_fingerprints() {
        let mut cache = DedupCache::default();
        assert_eq!(cache.get("https://a.dev"), None);
        cache.insert("https://a.dev", handled(false));
        assert_eq!(cache.get("https://a.dev"), Some(handled(false)));
        cache.insert("https://a.dev", handled(true));
        assert_eq!(cache.get("https://a.dev"), Some(handled(true)));
        cache.insert("https://a.dev", CachedRequest { handled: true, forefront: true });
        assert_eq!(cache.get("https://a.dev"), Some(CachedRequest { handled: true, forefront: true }));
        assert_eq!(cache.get("https://b.dev"), None);

        // Keys that differ only in their last character land in different slots.
        for i in 0..100 {
            cache.insert(&format!("https://example.com/{i}"), handled(false));
        }
        assert!((0..100).all(|i| cache.get(&format!("https://example.com/{i}")).is_some()));
    }

    #[test]
    fn the_dedup_cache_keeps_every_key_of_a_large_crawl() {
        let mut cache = DedupCache::default();
        let key = |i: usize| format!("https://example.com/page/{i}");
        for i in 0..300_000 {
            cache.insert(&key(i), handled(i % 3 == 0));
        }
        assert!((0..300_000).all(|i| cache.get(&key(i)) == Some(handled(i % 3 == 0))));
        assert_eq!(cache.get("https://example.com/other"), None);
    }

    #[test]
    fn the_dedup_cache_starts_small_and_grows_with_the_keys() {
        let mut cache = DedupCache::default();
        assert_eq!(cache.allocated_bytes(), 0, "nothing is allocated before the first add");
        cache.insert("https://a.dev", handled(false));
        assert_eq!(cache.allocated_bytes(), 8 * 1024);
        for i in 0..10_000 {
            cache.insert(&format!("https://example.com/{i}"), handled(false));
        }
        // 10,001 keys at most 3/4 full: 16,384 slots of 8 bytes.
        assert_eq!(cache.allocated_bytes(), 16_384 * 8);
        cache.clear();
        assert_eq!(cache.allocated_bytes(), 0);
        assert_eq!(cache.get("https://a.dev"), None);
    }

    #[test]
    fn at_its_largest_the_dedup_cache_replaces_keys_instead_of_growing() {
        let mut cache = DedupCache::with_max_slots(1 << 12);
        let key = |i: usize| format!("https://example.com/{i}");
        for i in 0..50_000 {
            cache.insert(&key(i), handled(false));
        }
        assert_eq!(cache.allocated_bytes(), (1 << 12) * 8);
        // Never more than 3/4 full, so a miss stays a short probe.
        assert!(cache.len <= 3 << 10);
        // The latest keys are kept, as far as they replaced older ones.
        let kept = (49_000..50_000).filter(|&i| cache.get(&key(i)).is_some()).count();
        assert!(kept > 500, "{kept}");
        // Updating a key that is cached does not replace another one.
        let len = cache.len;
        cache.insert(&key(49_999), handled(true));
        assert_eq!(cache.get(&key(49_999)), Some(handled(true)));
        assert_eq!(cache.len, len);
    }
}
