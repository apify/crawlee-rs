//! In-memory storage backend, a port of `MemoryStorageBackend` from Crawlee for JS.
//!
//! State is guarded by synchronous mutexes that are never held across an `.await`, so operations
//! are short critical sections rather than an async queue.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use parking_lot::Mutex;

use super::backend::*;
use crate::errors::{StorageError, StorageResult};
use crate::request::{Request, unique_key_to_request_id};

const DEFAULT_STORAGE_KEY: &str = "default";

fn now() -> DateTime<Utc> {
    Utc::now()
}

#[derive(Clone, Debug)]
struct Timestamps {
    created_at: DateTime<Utc>,
    modified_at: DateTime<Utc>,
    accessed_at: DateTime<Utc>,
}

impl Timestamps {
    fn new() -> Self {
        let now = now();
        Timestamps { created_at: now, modified_at: now, accessed_at: now }
    }

    fn touch(&mut self, modified: bool) {
        let now = now();
        self.accessed_at = now;
        if modified {
            self.modified_at = now;
        }
    }
}

/// Where a storage was opened from. `name` is `None` for run-scoped (default or aliased) storages.
#[derive(Clone, Debug)]
struct StorageKey {
    id: String,
    name: Option<String>,
    cache_key: String,
}

impl StorageKey {
    fn resolve(identifier: &StorageIdentifier) -> (bool, String) {
        match identifier {
            StorageIdentifier::Default => (true, DEFAULT_STORAGE_KEY.to_owned()),
            StorageIdentifier::Alias(alias) if alias == "__default__" => (true, DEFAULT_STORAGE_KEY.to_owned()),
            StorageIdentifier::Alias(alias) => (true, alias.clone()),
            StorageIdentifier::Name(name) => (false, name.clone()),
            StorageIdentifier::Id(id) => (false, id.clone()),
        }
    }

    fn matches(&self, key: &str) -> bool {
        self.id == key
            || self.name.as_deref().is_some_and(|n| n.eq_ignore_ascii_case(key))
            || self.cache_key.eq_ignore_ascii_case(key)
    }

    fn is_run_scoped(&self) -> bool {
        self.name.is_none() || self.name.as_deref() == Some(DEFAULT_STORAGE_KEY)
    }
}

type Registry<T> = Mutex<Vec<Arc<T>>>;

/// Keeps every storage in process memory. Useful for tests and for crawls whose results are
/// exported at the end.
#[derive(Default)]
pub struct MemoryStorageBackend {
    datasets: Registry<MemoryDataset>,
    key_value_stores: Registry<MemoryKeyValueStore>,
    request_queues: Registry<MemoryRequestQueue>,
}

impl MemoryStorageBackend {
    pub fn new() -> Self {
        Self::default()
    }
}

/// Implemented by every in-memory storage so the registry can find it and prune dropped ones.
trait Registered {
    fn key(&self) -> &StorageKey;
    fn is_dropped(&self) -> bool;
}

fn open<T: Registered>(
    registry: &Registry<T>,
    identifier: &StorageIdentifier,
    create: impl FnOnce(StorageKey) -> T,
) -> Arc<T> {
    let (is_alias, cache_key) = StorageKey::resolve(identifier);
    let mut entries = registry.lock();
    // A dropped storage is forgotten, so opening it again creates a fresh one.
    entries.retain(|entry| !entry.is_dropped());
    if let Some(found) = entries.iter().find(|entry| entry.key().matches(&cache_key)) {
        return found.clone();
    }
    let key = StorageKey {
        id: uuid::Uuid::new_v4().to_string(),
        name: if is_alias { None } else { Some(cache_key.clone()) },
        cache_key,
    };
    let created = Arc::new(create(key));
    entries.push(created.clone());
    created
}

#[async_trait]
impl StorageBackend for MemoryStorageBackend {
    async fn create_dataset_backend(&self, id: &StorageIdentifier) -> StorageResult<Arc<dyn DatasetBackend>> {
        let backend: Arc<MemoryDataset> = open(&self.datasets, id, MemoryDataset::new);
        Ok(backend)
    }

    async fn create_key_value_store_backend(
        &self,
        id: &StorageIdentifier,
    ) -> StorageResult<Arc<dyn KeyValueStoreBackend>> {
        let backend: Arc<MemoryKeyValueStore> = open(&self.key_value_stores, id, MemoryKeyValueStore::new);
        Ok(backend)
    }

    async fn create_request_queue_backend(
        &self,
        id: &StorageIdentifier,
    ) -> StorageResult<Arc<dyn RequestQueueBackend>> {
        let backend: Arc<MemoryRequestQueue> = open(&self.request_queues, id, MemoryRequestQueue::new);
        Ok(backend)
    }

    async fn storage_exists(&self, id: &str, kind: StorageKind) -> StorageResult<bool> {
        Ok(match kind {
            StorageKind::Dataset => self.datasets.lock().iter().any(|d| d.key.id == id && !d.is_dropped()),
            StorageKind::KeyValueStore => {
                self.key_value_stores.lock().iter().any(|s| s.key.id == id && !s.is_dropped())
            }
            StorageKind::RequestQueue => self.request_queues.lock().iter().any(|q| q.key.id == id && !q.is_dropped()),
        })
    }

    async fn purge(&self) -> StorageResult<()> {
        let datasets: Vec<_> = self.datasets.lock().iter().filter(|d| d.key.is_run_scoped()).cloned().collect();
        for dataset in datasets {
            dataset.purge_now();
        }
        let stores: Vec<_> = self.key_value_stores.lock().iter().filter(|s| s.key.is_run_scoped()).cloned().collect();
        for store in stores {
            store.purge_now();
        }
        let queues: Vec<_> = self.request_queues.lock().iter().filter(|q| q.key.is_run_scoped()).cloned().collect();
        for queue in queues {
            queue.purge_now();
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// Dataset
// ---------------------------------------------------------------------------------------------

struct MemoryDataset {
    key: StorageKey,
    state: Mutex<DatasetState>,
}

struct DatasetState {
    items: Vec<DatasetItem>,
    timestamps: Timestamps,
    dropped: bool,
}

impl MemoryDataset {
    fn new(key: StorageKey) -> Self {
        MemoryDataset {
            key,
            state: Mutex::new(DatasetState { items: Vec::new(), timestamps: Timestamps::new(), dropped: false }),
        }
    }

    fn purge_now(&self) {
        let mut state = self.state.lock();
        state.items.clear();
        state.timestamps.touch(true);
    }
}

#[async_trait]
impl DatasetBackend for MemoryDataset {
    async fn get_metadata(&self) -> StorageResult<DatasetInfo> {
        let mut state = self.state.lock();
        state.timestamps.touch(false);
        Ok(DatasetInfo {
            id: self.key.id.clone(),
            name: self.key.name.clone(),
            created_at: state.timestamps.created_at,
            modified_at: state.timestamps.modified_at,
            accessed_at: state.timestamps.accessed_at,
            item_count: state.items.len() as u64,
            extra: Default::default(),
        })
    }

    async fn drop_storage(&self) -> StorageResult<()> {
        let mut state = self.state.lock();
        state.dropped = true;
        state.items = Vec::new();
        Ok(())
    }

    async fn purge(&self) -> StorageResult<()> {
        self.purge_now();
        Ok(())
    }

    async fn push_data(&self, items: Vec<DatasetItem>) -> StorageResult<()> {
        let mut state = self.state.lock();
        state.items.extend(items);
        state.timestamps.touch(true);
        Ok(())
    }

    async fn get_data(&self, options: DatasetListOptions) -> StorageResult<PaginatedList<DatasetItem>> {
        let mut state = self.state.lock();
        state.timestamps.touch(false);
        let total = state.items.len();
        // At most `LIST_ITEMS_LIMIT`, which is also the limit reported without one, as in JS.
        let limit = options.limit.unwrap_or(LIST_ITEMS_LIMIT).min(LIST_ITEMS_LIMIT);
        let items: Vec<DatasetItem> = if options.desc {
            state.items.iter().rev().skip(options.offset).take(limit).cloned().collect()
        } else {
            state.items.iter().skip(options.offset).take(limit).cloned().collect()
        };
        Ok(PaginatedList {
            total,
            count: items.len(),
            offset: options.offset,
            limit: Some(limit),
            desc: options.desc,
            items,
        })
    }
}

/// The most items a page of the in-memory dataset holds (`LIST_ITEMS_LIMIT`).
const LIST_ITEMS_LIMIT: usize = if usize::BITS >= 64 { 999_999_999_999u64 as usize } else { usize::MAX };

// ---------------------------------------------------------------------------------------------
// Key-value store
// ---------------------------------------------------------------------------------------------

struct MemoryKeyValueStore {
    key: StorageKey,
    state: Mutex<KeyValueStoreState>,
}

struct KeyValueStoreState {
    records: BTreeMap<String, KeyValueStoreRecord>,
    timestamps: Timestamps,
    dropped: bool,
}

impl MemoryKeyValueStore {
    fn new(key: StorageKey) -> Self {
        MemoryKeyValueStore {
            key,
            state: Mutex::new(KeyValueStoreState {
                records: BTreeMap::new(),
                timestamps: Timestamps::new(),
                dropped: false,
            }),
        }
    }

    fn purge_now(&self) {
        let mut state = self.state.lock();
        state.records.clear();
        state.timestamps.touch(true);
    }
}

#[async_trait]
impl KeyValueStoreBackend for MemoryKeyValueStore {
    async fn get_metadata(&self) -> StorageResult<KeyValueStoreInfo> {
        let mut state = self.state.lock();
        state.timestamps.touch(false);
        Ok(KeyValueStoreInfo {
            id: self.key.id.clone(),
            name: self.key.name.clone(),
            created_at: state.timestamps.created_at,
            modified_at: state.timestamps.modified_at,
            accessed_at: state.timestamps.accessed_at,
            extra: Default::default(),
        })
    }

    async fn drop_storage(&self) -> StorageResult<()> {
        let mut state = self.state.lock();
        state.dropped = true;
        state.records.clear();
        Ok(())
    }

    async fn purge(&self) -> StorageResult<()> {
        self.purge_now();
        Ok(())
    }

    async fn get_value(&self, key: &str) -> StorageResult<Option<KeyValueStoreRecord>> {
        let mut state = self.state.lock();
        state.timestamps.touch(false);
        Ok(state.records.get(key).cloned())
    }

    async fn set_value(&self, record: KeyValueStoreRecord) -> StorageResult<()> {
        let mut state = self.state.lock();
        state.records.insert(record.key.clone(), record);
        state.timestamps.touch(true);
        Ok(())
    }

    async fn delete_value(&self, key: &str) -> StorageResult<()> {
        let mut state = self.state.lock();
        state.records.remove(key);
        state.timestamps.touch(true);
        Ok(())
    }

    async fn list_keys(&self, options: KeyValueStoreListKeysOptions) -> StorageResult<KeyValueStoreListKeysResult> {
        let mut state = self.state.lock();
        state.timestamps.touch(false);
        let limit = options.limit.map(|limit| limit.max(1));
        let mut matching: Vec<&KeyValueStoreRecord> = state
            .records
            .values()
            .filter(|record| options.prefix.as_deref().is_none_or(|prefix| record.key.starts_with(prefix)))
            .collect();
        if let Some(start) = options.exclusive_start_key.as_deref().filter(|start| !start.is_empty()) {
            let Some(position) = matching.iter().position(|record| record.key == start) else {
                return Err(StorageError::InvalidArgument(format!(
                    "exclusiveStartKey \"{start}\" was not found in the key-value store. This is likely a bug — the \
                     key may have been deleted between paginated listKeys calls."
                )));
            };
            matching.drain(..=position);
        }
        let is_truncated = limit.is_some_and(|limit| matching.len() > limit);
        let items: Vec<KeyValueStoreItemData> = matching
            .into_iter()
            .take(limit.unwrap_or(usize::MAX))
            .map(|record| KeyValueStoreItemData {
                key: record.key.clone(),
                size: record.value.len(),
                content_type: record.content_type.clone().unwrap_or_else(|| "application/octet-stream".to_owned()),
            })
            .collect();

        Ok(KeyValueStoreListKeysResult {
            count: items.len(),
            limit: limit.unwrap_or(items.len()),
            exclusive_start_key: options.exclusive_start_key,
            is_truncated,
            next_exclusive_start_key: if is_truncated { items.last().map(|item| item.key.clone()) } else { None },
            items,
        })
    }

    async fn record_exists(&self, key: &str) -> StorageResult<bool> {
        Ok(self.state.lock().records.contains_key(key))
    }
}

// ---------------------------------------------------------------------------------------------
// Request queue
// ---------------------------------------------------------------------------------------------

/// The order number of a request added or reclaimed now: `±Date.now()`, as in Crawlee for JS, so
/// regular requests are served oldest first and forefront ones newest first. Requests numbered in
/// the same millisecond keep the order JS's stable sort leaves them in: regular ones in the order
/// they came, forefront ones last first.
type OrderNo = (i64, i64);

static ORDER_SEQUENCE: AtomicI64 = AtomicI64::new(1);

fn next_order_no(forefront: bool) -> OrderNo {
    let now = Utc::now().timestamp_millis();
    let sequence = ORDER_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    if forefront { (-now, -sequence) } else { (now, sequence) }
}

struct StoredRequest {
    /// `None` once handled.
    order_no: Option<OrderNo>,
    request: Request,
}

struct QueueState {
    requests: HashMap<String, StoredRequest>,
    /// Unhandled requests (pending or in progress), keyed by order number.
    pending: BTreeMap<OrderNo, String>,
    in_progress: HashSet<String>,
    handled_count: u64,
    timestamps: Timestamps,
    dropped: bool,
}

impl QueueState {
    fn next_pending(&self) -> Option<&String> {
        self.pending.values().find(|id| !self.in_progress.contains(*id))
    }
}

pub(crate) struct MemoryRequestQueue {
    key: StorageKey,
    state: Mutex<QueueState>,
}

/// What a request queue holds, for a [spilling queue](super::spilling) to commit elsewhere.
pub(crate) struct QueueSnapshot {
    /// The requests to fetch, in the order they would be fetched, each with whether it was added
    /// (or reclaimed) to the forefront.
    pub(crate) pending: Vec<(Request, bool)>,
    /// The requests fetched and not handled yet, in queue order.
    pub(crate) in_progress: Vec<Request>,
    pub(crate) handled: Vec<Request>,
}

impl MemoryRequestQueue {
    fn new(key: StorageKey) -> Self {
        MemoryRequestQueue {
            key,
            state: Mutex::new(QueueState {
                requests: HashMap::new(),
                pending: BTreeMap::new(),
                in_progress: HashSet::new(),
                handled_count: 0,
                timestamps: Timestamps::new(),
                dropped: false,
            }),
        }
    }

    /// A queue outside any registry, for a [spilling queue](super::spilling).
    pub(crate) fn standalone() -> Self {
        let id = uuid::Uuid::new_v4().to_string();
        MemoryRequestQueue::new(StorageKey { cache_key: id.clone(), id, name: None })
    }

    /// The number of requests ever added, handled ones included.
    pub(crate) fn request_count(&self) -> usize {
        self.state.lock().requests.len()
    }

    /// The number of requests not handled yet, those in progress included.
    pub(crate) fn unhandled_count(&self) -> usize {
        self.state.lock().pending.len()
    }

    pub(crate) fn snapshot(&self) -> QueueSnapshot {
        let state = self.state.lock();
        let mut snapshot = QueueSnapshot { pending: Vec::new(), in_progress: Vec::new(), handled: Vec::new() };
        for (&order_no, id) in &state.pending {
            let request = state.requests[id].request.clone();
            if state.in_progress.contains(id) {
                snapshot.in_progress.push(request);
            } else {
                snapshot.pending.push((request, order_no.0 < 0));
            }
        }
        snapshot.handled =
            state.requests.values().filter(|stored| stored.order_no.is_none()).map(|s| s.request.clone()).collect();
        snapshot
    }

    pub(crate) fn purge_now(&self) {
        let mut state = self.state.lock();
        state.requests.clear();
        state.pending.clear();
        state.in_progress.clear();
        state.handled_count = 0;
        state.timestamps.touch(true);
    }
}

fn with_id(request: &Request, id: &str) -> StorageResult<Request> {
    if let Some(existing) = &request.id
        && existing != id
    {
        return Err(StorageError::InvalidArgument("Request ID does not match its uniqueKey.".to_owned()));
    }
    let mut request = request.clone();
    request.id = Some(id.to_owned());
    Ok(request)
}

#[async_trait]
impl RequestQueueBackend for MemoryRequestQueue {
    async fn get_metadata(&self) -> StorageResult<RequestQueueInfo> {
        let mut state = self.state.lock();
        state.timestamps.touch(false);
        Ok(RequestQueueInfo {
            id: self.key.id.clone(),
            name: self.key.name.clone(),
            created_at: state.timestamps.created_at,
            modified_at: state.timestamps.modified_at,
            accessed_at: state.timestamps.accessed_at,
            total_request_count: state.requests.len() as u64,
            handled_request_count: state.handled_count,
            pending_request_count: state.pending.len() as u64,
            extra: Default::default(),
        })
    }

    async fn drop_storage(&self) -> StorageResult<()> {
        self.purge_now();
        self.state.lock().dropped = true;
        Ok(())
    }

    async fn purge(&self) -> StorageResult<()> {
        self.purge_now();
        Ok(())
    }

    async fn add_batch_of_requests(
        &self,
        requests: Vec<Request>,
        forefront: bool,
    ) -> StorageResult<BatchAddRequestsResult> {
        let mut state = self.state.lock();
        let mut result = BatchAddRequestsResult::default();

        for request in requests {
            let id = unique_key_to_request_id(&request.unique_key);
            if let Some(existing) = state.requests.get(&id) {
                result.processed_requests.push(ProcessedRequest {
                    unique_key: existing.request.unique_key.clone(),
                    request_id: id,
                    was_already_present: true,
                    was_already_handled: existing.order_no.is_none(),
                });
                continue;
            }

            let request = with_id(&request, &id)?;
            let order_no = if request.handled_at.is_some() { None } else { Some(next_order_no(forefront)) };
            match order_no {
                Some(order_no) => {
                    state.pending.insert(order_no, id.clone());
                }
                None => state.handled_count += 1,
            }
            result.processed_requests.push(ProcessedRequest {
                unique_key: request.unique_key.clone(),
                request_id: id.clone(),
                was_already_present: false,
                // Matches the platform API: newly added requests report `false` even when added
                // as handled.
                was_already_handled: false,
            });
            state.requests.insert(id, StoredRequest { order_no, request });
        }

        state.timestamps.touch(true);
        Ok(result)
    }

    async fn get_request(&self, unique_key: &str) -> StorageResult<Option<Request>> {
        let id = unique_key_to_request_id(unique_key);
        let mut state = self.state.lock();
        state.timestamps.touch(false);
        Ok(state.requests.get(&id).map(|stored| stored.request.clone()))
    }

    async fn fetch_next_request(&self) -> StorageResult<Option<Request>> {
        let mut state = self.state.lock();
        state.timestamps.touch(false);
        let Some(id) = state.next_pending().cloned() else {
            return Ok(None);
        };
        state.in_progress.insert(id.clone());
        Ok(state.requests.get(&id).map(|stored| stored.request.clone()))
    }

    async fn mark_request_as_handled(&self, request: &Request) -> StorageResult<Option<QueueOperationInfo>> {
        let id = unique_key_to_request_id(&request.unique_key);
        let mut state = self.state.lock();
        let Some(existing) = state.requests.get(&id) else {
            return Ok(None);
        };
        let was_already_handled = existing.order_no.is_none();
        let previous_order_no = existing.order_no;

        let mut updated = with_id(request, &id)?;
        if updated.handled_at.is_none() {
            updated.handled_at = Some(crate::now_iso());
        }

        if let Some(order_no) = previous_order_no {
            state.pending.remove(&order_no);
        }
        let was_in_progress = state.in_progress.remove(&id);
        if !was_already_handled {
            state.handled_count += 1;
        }
        state.requests.insert(id.clone(), StoredRequest { order_no: None, request: updated });
        state.timestamps.touch(true);

        // Marked all the same, so that a released request is not handed out again; the result
        // still follows the backend contract: nothing for a request that was not in progress.
        if !was_in_progress && !was_already_handled {
            return Ok(None);
        }
        Ok(Some(QueueOperationInfo { request_id: id, was_already_present: true, was_already_handled }))
    }

    async fn reclaim_request(&self, request: &Request, forefront: bool) -> StorageResult<Option<QueueOperationInfo>> {
        let id = unique_key_to_request_id(&request.unique_key);
        let mut state = self.state.lock();
        let Some(previous_order_no) = state.requests.get(&id).and_then(|existing| existing.order_no) else {
            return Ok(None);
        };

        let updated = with_id(request, &id)?;
        let order_no = next_order_no(forefront);
        state.pending.remove(&previous_order_no);
        state.pending.insert(order_no, id.clone());
        let was_in_progress = state.in_progress.remove(&id);
        state.requests.insert(id.clone(), StoredRequest { order_no: Some(order_no), request: updated });
        state.timestamps.touch(true);

        // Reclaimed all the same (a forefront reorder still applies); nothing for a request that
        // was not in progress, as the backend contract says.
        if !was_in_progress {
            return Ok(None);
        }
        Ok(Some(QueueOperationInfo { request_id: id, was_already_present: true, was_already_handled: false }))
    }

    async fn is_empty(&self) -> StorageResult<bool> {
        Ok(self.state.lock().next_pending().is_none())
    }

    async fn is_finished(&self) -> StorageResult<bool> {
        Ok(self.state.lock().pending.is_empty())
    }
}

impl Registered for MemoryDataset {
    fn key(&self) -> &StorageKey {
        &self.key
    }
    fn is_dropped(&self) -> bool {
        self.state.lock().dropped
    }
}

impl Registered for MemoryKeyValueStore {
    fn key(&self) -> &StorageKey {
        &self.key
    }
    fn is_dropped(&self) -> bool {
        self.state.lock().dropped
    }
}

impl Registered for MemoryRequestQueue {
    fn key(&self) -> &StorageKey {
        &self.key
    }
    fn is_dropped(&self) -> bool {
        self.state.lock().dropped
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn queue() -> Arc<dyn RequestQueueBackend> {
        MemoryStorageBackend::new().create_request_queue_backend(&StorageIdentifier::Default).await.unwrap()
    }

    /// As JS's memory client: a dataset page without a limit reports `LIST_ITEMS_LIMIT`, and a
    /// dropped dataset is emptied and evicted, but its handle still works.
    #[tokio::test]
    async fn a_dataset_follows_js_without_a_limit_and_after_a_drop() {
        let backend = MemoryStorageBackend::new();
        let dataset = backend.create_dataset_backend(&StorageIdentifier::Default).await.unwrap();
        let item = || serde_json::value::RawValue::from_string("{\"a\":1}".to_owned()).unwrap();
        dataset.push_data(vec![item()]).await.unwrap();
        let page = dataset.get_data(DatasetListOptions::default()).await.unwrap();
        assert_eq!((page.count, page.limit), (1, Some(999_999_999_999)));

        dataset.drop_storage().await.unwrap();
        assert_eq!(dataset.get_metadata().await.unwrap().item_count, 0);
        dataset.push_data(vec![item()]).await.unwrap();
        assert_eq!(dataset.get_data(DatasetListOptions::default()).await.unwrap().count, 1);
    }

    /// As JS's memory client: all keys without a limit, and an unknown start key is an error.
    #[tokio::test]
    async fn listing_keys_follows_js() {
        let store =
            MemoryStorageBackend::new().create_key_value_store_backend(&StorageIdentifier::Default).await.unwrap();
        for i in 0..1005 {
            let record = KeyValueStoreRecord { key: format!("k{i:04}"), value: "v".into(), content_type: None };
            store.set_value(record).await.unwrap();
        }
        let all = store.list_keys(KeyValueStoreListKeysOptions::default()).await.unwrap();
        assert_eq!((all.count, all.limit, all.is_truncated, all.next_exclusive_start_key), (1005, 1005, false, None));

        let options = |start: &str, limit| KeyValueStoreListKeysOptions {
            exclusive_start_key: Some(start.to_owned()),
            limit,
            prefix: None,
        };
        let page = store.list_keys(options("k1000", Some(2))).await.unwrap();
        let keys: Vec<_> = page.items.iter().map(|item| item.key.as_str()).collect();
        assert_eq!(
            (keys, page.is_truncated, page.next_exclusive_start_key.as_deref()),
            (vec!["k1001", "k1002"], true, Some("k1002"))
        );
        let error = store.list_keys(options("k0000x", None)).await.unwrap_err();
        assert!(error.to_string().starts_with("exclusiveStartKey \"k0000x\" was not found"), "{error}");
        assert_eq!(store.list_keys(options("", Some(1))).await.unwrap().items[0].key, "k0000");
    }

    #[tokio::test]
    async fn fifo_with_forefront() {
        let queue = queue().await;
        queue
            .add_batch_of_requests(vec![Request::new("https://a.dev/1"), Request::new("https://a.dev/2")], false)
            .await
            .unwrap();
        queue.add_batch_of_requests(vec![Request::new("https://a.dev/front")], true).await.unwrap();

        let order: Vec<String> = [
            queue.fetch_next_request().await.unwrap().unwrap(),
            queue.fetch_next_request().await.unwrap().unwrap(),
            queue.fetch_next_request().await.unwrap().unwrap(),
        ]
        .into_iter()
        .map(|r| r.url)
        .collect();
        assert_eq!(order, ["https://a.dev/front", "https://a.dev/1", "https://a.dev/2"]);
        assert!(queue.fetch_next_request().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn dedup_handle_reclaim_and_finish() {
        let queue = queue().await;
        let added = queue
            .add_batch_of_requests(vec![Request::new("https://a.dev/x"), Request::new("https://a.dev/x/")], false)
            .await
            .unwrap();
        assert!(!added.processed_requests[0].was_already_present);
        assert!(added.processed_requests[1].was_already_present);

        let fetched = queue.fetch_next_request().await.unwrap().unwrap();
        assert!(queue.is_empty().await.unwrap());
        assert!(!queue.is_finished().await.unwrap());

        queue.reclaim_request(&fetched, false).await.unwrap().unwrap();
        let fetched = queue.fetch_next_request().await.unwrap().unwrap();
        let info = queue.mark_request_as_handled(&fetched).await.unwrap().unwrap();
        assert!(!info.was_already_handled);
        assert!(queue.is_finished().await.unwrap());

        let stored = queue.get_request(&fetched.unique_key).await.unwrap().unwrap();
        assert!(stored.handled_at.is_some());
        assert_eq!(queue.get_metadata().await.unwrap().handled_request_count, 1);

        let again = queue.add_batch_of_requests(vec![Request::new("https://a.dev/x")], false).await.unwrap();
        assert!(again.processed_requests[0].was_already_handled);
    }

    #[tokio::test]
    async fn requests_not_in_progress_are_still_finished_but_report_nothing() {
        let queue = queue().await;
        let requests = vec![Request::new("https://a.dev/1"), Request::new("https://a.dev/2")];
        queue.add_batch_of_requests(requests, false).await.unwrap();
        let second = queue.get_request("https://a.dev/2").await.unwrap().unwrap();

        // Reclaimed to the front without being fetched: reordered, with nothing reported.
        assert!(queue.reclaim_request(&second, true).await.unwrap().is_none());
        assert_eq!(queue.fetch_next_request().await.unwrap().unwrap().url, "https://a.dev/2");
        queue.reclaim_request(&second, false).await.unwrap().unwrap();

        // Marked handled without being fetched: handled, with nothing reported, then reported as
        // already handled.
        let first = queue.get_request("https://a.dev/1").await.unwrap().unwrap();
        assert!(queue.mark_request_as_handled(&first).await.unwrap().is_none());
        assert!(queue.mark_request_as_handled(&first).await.unwrap().unwrap().was_already_handled);
        assert_eq!(queue.fetch_next_request().await.unwrap().unwrap().url, "https://a.dev/2");
        assert!(queue.fetch_next_request().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn named_storages_are_shared_and_default_is_purged() {
        let backend = MemoryStorageBackend::new();
        let a = backend.create_dataset_backend(&StorageIdentifier::name("results")).await.unwrap();
        let b = backend.create_dataset_backend(&StorageIdentifier::name("RESULTS")).await.unwrap();
        let default = backend.create_dataset_backend(&StorageIdentifier::Default).await.unwrap();
        let item = serde_json::value::to_raw_value(&serde_json::json!({ "a": 1 })).unwrap();
        a.push_data(vec![item.clone()]).await.unwrap();
        default.push_data(vec![item]).await.unwrap();
        assert_eq!(b.get_metadata().await.unwrap().item_count, 1);

        backend.purge().await.unwrap();
        assert_eq!(default.get_metadata().await.unwrap().item_count, 0);
        assert_eq!(a.get_metadata().await.unwrap().item_count, 1);
    }
}
