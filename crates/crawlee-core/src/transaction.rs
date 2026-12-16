//! Request-scoped storage transactions.
//!
//! The crawler runs each request in a transaction of its own, installed for the task
//! ([`StorageTransaction::run`]): the dataset and key-value store writes made in it are journaled
//! and applied only after the handler succeeds, so a failed attempt leaves nothing behind and its
//! retry does not duplicate data (at-least-once processing, exactly-once effects per successful
//! attempt). Reads in the transaction see its own writes.
//!
//! Items are journaled already serialized, so committing is a move, not a copy: there is no
//! `structuredClone` equivalent on this path.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use indexmap::IndexMap;
use parking_lot::Mutex;

use crate::errors::{AfterCommitError, NonRetryableError, StorageError, StorageResult};
use crate::storage::backend::{DatasetItem, KeyValueStoreRecord};
use crate::storage::dataset::Dataset;
use crate::storage::key_value_store::KeyValueStore;
use crate::storage::request_queue::RequestQueue;

/// A key-value write recorded in a transaction. `value: None` is a deletion.
#[derive(Clone, Debug)]
pub struct KeyValueWrite {
    pub store: KeyValueStore,
    pub key: String,
    pub value: Option<(Bytes, String)>,
}

/// A value to write (bytes and content type), or `None` for a deletion.
type PendingValue = Option<(Bytes, String)>;

/// A callback of [`StorageTransaction::after_commit`].
type AfterCommit =
    Box<dyn FnOnce(Option<Arc<anyhow::Error>>) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>> + Send>;

/// How a transaction treats requests added to a request queue (`StorageWriteMode`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StorageWriteMode {
    /// Added right away, and not rolled back (`writeThrough`, the default): adds are deduplicated
    /// by unique key, so a retry adds nothing twice, and the crawler sees new requests while the
    /// handler still runs.
    #[default]
    WriteThrough,
    /// Added when the transaction commits, and dropped on rollback (`deferred`): all or nothing,
    /// at the cost of the crawler seeing the requests only once the handler finished.
    Deferred,
}

/// The write mode of each kind of storage a transaction covers (`StorageWritePolicy`). Dataset
/// and key-value store writes are always deferred.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageWritePolicy {
    pub request_queue: StorageWriteMode,
}

/// How long a commit may take by default (`commitTimeoutMillis`).
const DEFAULT_COMMIT_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Default)]
struct Journal {
    datasets: Vec<(Dataset, Vec<DatasetItem>)>,
    /// When each dataset was last pushed to (`recordedAt` of its last journal entry).
    dataset_pushed_at: Vec<(Dataset, chrono::DateTime<chrono::Utc>)>,
    /// The URLs and labels of the requests added during the transaction, under either policy.
    enqueued: Vec<EnqueuedUrl>,
    key_value: Vec<KeyValueWrite>,
    /// The requests to add on commit (the `deferred` policy), by queue.
    request_queues: Vec<BufferedRequests>,
    after_commit: Vec<AfterCommit>,
}

/// The requests a transaction adds to a queue when it commits: snapshots without the `id` and
/// `handled_at` the backend owns, by unique key, each with whether it goes to the forefront.
#[derive(Clone)]
pub(crate) struct BufferedRequests {
    pub(crate) queue: RequestQueue,
    pub(crate) requests: IndexMap<String, (crate::Request, bool)>,
}

/// Where a transaction is in its life (`StorageTransactionState`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TransactionState {
    /// Recording writes.
    #[default]
    Open,
    Committing,
    Committed,
    /// The commit failed.
    Failed,
    RolledBack,
}

impl TransactionState {
    /// The state's name in Crawlee for JS (`open`, `committing`, `committed`, `failed`,
    /// `rolledBack`).
    pub fn as_str(self) -> &'static str {
        match self {
            TransactionState::Open => "open",
            TransactionState::Committing => "committing",
            TransactionState::Committed => "committed",
            TransactionState::Failed => "failed",
            TransactionState::RolledBack => "rolledBack",
        }
    }
}

impl std::fmt::Display for TransactionState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The journal of one request handler attempt (`StorageTransaction`).
pub struct StorageTransaction {
    journal: Mutex<Journal>,
    policy: StorageWritePolicy,
    commit_timeout: Duration,
    state: Mutex<TransactionState>,
}

/// How a transaction is opened (`StorageTransactionOptions`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageTransactionOptions {
    /// How each kind of storage is written to.
    pub policy: StorageWritePolicy,
    /// How long a commit may take (`commitTimeoutMillis`); 300 s if unset. The crawler sets its
    /// internal timeout.
    pub commit_timeout: Option<Duration>,
}

impl Default for StorageTransaction {
    fn default() -> Self {
        Self::with_options(StorageTransactionOptions::default())
    }
}

impl std::fmt::Debug for StorageTransaction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageTransaction").finish_non_exhaustive()
    }
}

/// A read-only view of a transaction (`StorageTransactionView`): its state and what it recorded,
/// for example to compare two attempts at a request.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TransactionView {
    pub state: TransactionState,
    /// The items pushed to datasets, in push order.
    pub dataset_items: Vec<TransactionDatasetItem>,
    /// The requests added to the request queue, as they were added: filtered, but with duplicates
    /// and requests already in the queue.
    ///
    /// One gap, as in JS: unless the caller of `add_requests_batched` waits for every batch
    /// (`wait_for_all_requests_to_be_added`, which `enqueue_links` sets when a crawl limit
    /// applies), the batches after the first are added by a background writer that outlives the
    /// transaction and are not recorded here.
    pub enqueued_urls: Vec<EnqueuedUrl>,
    /// The key-value store changes, by store id and key, the last one of each key.
    pub key_value_store_changes: BTreeMap<String, BTreeMap<String, KeyValueChange>>,
}

/// An item pushed to a dataset during a transaction.
#[derive(Clone, Debug, PartialEq)]
pub struct TransactionDatasetItem {
    pub item: serde_json::Value,
    pub dataset_id: String,
}

/// A request added during a transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnqueuedUrl {
    pub url: String,
    pub label: Option<String>,
}

/// A key-value store change made during a transaction: the value written and its content type,
/// or `None` for a deletion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyValueChange {
    pub value: Option<(Bytes, String)>,
}

impl StorageTransaction {
    pub fn new() -> Self {
        Self::default()
    }

    /// A transaction opened with `options` (`createStorageTransaction`). The caller runs it
    /// ([`run`](Self::run)) and then commits or rolls it back; [`with_storage_transaction`] does
    /// all three.
    pub fn with_options(options: StorageTransactionOptions) -> Self {
        StorageTransaction {
            journal: Mutex::default(),
            policy: options.policy,
            commit_timeout: options.commit_timeout.unwrap_or(DEFAULT_COMMIT_TIMEOUT),
            state: Mutex::default(),
        }
    }

    /// Whether the transaction records writes (`isActive`): only while it is
    /// [`Open`](TransactionState::Open). Writes made through it once it is closed (committed,
    /// failed or rolled back) go to the storage right away, as in JS.
    pub fn is_active(&self) -> bool {
        self.state() == TransactionState::Open
    }

    /// Journals items pushed to `dataset` (`recordJournalEntry`), already validated and
    /// serialized. Fails unless the transaction is open.
    pub(crate) fn record_dataset_items(&self, dataset: &Dataset, items: Vec<DatasetItem>) -> StorageResult<()> {
        let mut journal = self.journal.lock();
        self.ensure_active("record a journal entry")?;
        match journal.datasets.last_mut() {
            Some((last, pending)) if last.same_storage(dataset) => pending.extend(items),
            _ => journal.datasets.push((dataset.clone(), items)),
        }
        let now = chrono::Utc::now();
        match journal.dataset_pushed_at.iter_mut().find(|(pushed_to, _)| pushed_to.same_storage(dataset)) {
            Some((_, at)) => *at = now,
            None => journal.dataset_pushed_at.push((dataset.clone(), now)),
        }
        Ok(())
    }

    /// How many items this transaction pushed to `dataset`, and when it last did; `None` when it
    /// pushed none.
    pub(crate) fn buffered_item_count(&self, dataset: &Dataset) -> Option<(u64, chrono::DateTime<chrono::Utc>)> {
        let journal = self.journal.lock();
        let (_, pushed_at) = journal.dataset_pushed_at.iter().find(|(pushed_to, _)| pushed_to.same_storage(dataset))?;
        let pushed = journal.datasets.iter().filter(|(pushed_to, _)| pushed_to.same_storage(dataset));
        let count = pushed.map(|(_, items)| items.len() as u64).sum::<u64>();
        (count > 0).then_some((count, *pushed_at))
    }

    /// Journals a key-value write, already validated and serialized: `None` is a deletion. Fails
    /// unless the transaction is open.
    pub(crate) fn record_key_value_write(
        &self,
        store: &KeyValueStore,
        key: &str,
        value: Option<(Bytes, String)>,
    ) -> StorageResult<()> {
        let mut journal = self.journal.lock();
        self.ensure_active("record a journal entry")?;
        journal.key_value.push(KeyValueWrite { store: store.clone(), key: key.to_owned(), value });
        Ok(())
    }

    /// The items this transaction pushed to `dataset`, in push order.
    pub(crate) fn buffered_items(&self, dataset: &Dataset) -> Vec<DatasetItem> {
        let journal = self.journal.lock();
        let pushed = journal.datasets.iter().filter(|(pushed_to, _)| pushed_to.same_storage(dataset));
        pushed.flat_map(|(_, items)| items.iter().cloned()).collect()
    }

    /// The last write of each key of `store` this transaction made, in the order the keys were
    /// first written; `None` is a deletion.
    pub(crate) fn buffered_writes(&self, store: &KeyValueStore) -> IndexMap<String, PendingValue> {
        let journal = self.journal.lock();
        let mut writes = IndexMap::new();
        for write in journal.key_value.iter().filter(|write| write.store.same_storage(store)) {
            writes.insert(write.key.clone(), write.value.clone());
        }
        writes
    }

    /// The last write of `key` of `store` this transaction made, if any; `Some(None)` is a
    /// deletion.
    pub(crate) fn buffered_write(&self, store: &KeyValueStore, key: &str) -> Option<PendingValue> {
        let journal = self.journal.lock();
        let mut writes = journal.key_value.iter().rev();
        writes.find(|write| write.key == key && write.store.same_storage(store)).map(|write| write.value.clone())
    }

    /// Fails unless the transaction is open, with JS's message for `what`.
    fn ensure_active(&self, what: &str) -> StorageResult<()> {
        let state = self.state();
        if state == TransactionState::Open {
            return Ok(());
        }
        Err(StorageError::InvalidArgument(format!("Cannot {what} on a transaction in the '{state}' state")))
    }

    /// Runs `future` with this transaction installed as the task's transaction (`run`): the
    /// dataset and key-value store operations it makes, and the requests it adds through a
    /// crawler, go through the transaction while it is open.
    ///
    /// Unlike JS's async context, a task-local does not carry over into tasks spawned by
    /// `future`: their operations go to the storages directly.
    pub async fn run<F: Future>(self: &Arc<Self>, future: F) -> F::Output {
        TRANSACTION.scope(Some(self.clone()), future).await
    }

    /// The write policy the transaction was opened with.
    pub fn policy(&self) -> StorageWritePolicy {
        self.policy
    }

    /// Runs `callback` once a commit has been attempted (`afterCommit`): with `None` when it
    /// succeeded, with the error when it failed. Callbacks run in registration order; not on
    /// rollback, as nothing was written.
    ///
    /// The first callback that fails stops the others. After a failed commit, its error replaces
    /// the commit's. After a successful one, the commit fails with an [`AfterCommitError`], which
    /// is not retried (the writes are durable), unless the callback failed with a
    /// [`NonRetryableError`] of its own.
    ///
    /// Fails once the transaction is closed, as there is no commit to come.
    pub fn after_commit<F, Fut>(&self, callback: F) -> StorageResult<()>
    where
        F: FnOnce(Option<Arc<anyhow::Error>>) -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.ensure_active("register a commit callback")?;
        self.journal.lock().after_commit.push(Box::new(move |error| Box::pin(callback(error))));
        Ok(())
    }

    /// Journals a request to add to `queue` on commit (the `deferred` policy), with the `id` and
    /// `handled_at` the backend owns removed, and records it for [`view`](Self::view). Returns
    /// `false`, recording nothing, once the transaction is closed: the request is added right
    /// away then.
    pub(crate) fn buffer_request(&self, queue: &RequestQueue, mut request: crate::Request, forefront: bool) -> bool {
        let mut journal = self.journal.lock();
        if !self.is_active() {
            return false;
        }
        journal.enqueued.push(EnqueuedUrl { url: request.url.clone(), label: request.label().map(str::to_owned) });
        request.id = None;
        request.handled_at = None;
        let position = match journal.request_queues.iter().position(|buffered| buffered.queue.same_storage(queue)) {
            Some(position) => position,
            None => {
                journal.request_queues.push(BufferedRequests { queue: queue.clone(), requests: IndexMap::new() });
                journal.request_queues.len() - 1
            }
        };
        journal.request_queues[position].requests.insert(request.unique_key.clone(), (request, forefront));
        true
    }

    /// The request with `unique_key` this transaction adds to `queue` when it commits, if any.
    pub(crate) fn buffered_request(&self, queue: &RequestQueue, unique_key: &str) -> Option<crate::Request> {
        let journal = self.journal.lock();
        let buffered = journal.request_queues.iter().find(|buffered| buffered.queue.same_storage(queue))?;
        buffered.requests.get(unique_key).map(|(request, _)| request.clone())
    }

    /// How many requests this transaction adds to `queue` when it commits.
    pub(crate) fn buffered_request_count(&self, queue: &RequestQueue) -> u64 {
        let journal = self.journal.lock();
        journal
            .request_queues
            .iter()
            .find(|buffered| buffered.queue.same_storage(queue))
            .map_or(0, |buffered| buffered.requests.len() as u64)
    }

    /// Whether the transaction recorded no writes.
    pub fn is_empty(&self) -> bool {
        let journal = self.journal.lock();
        journal.datasets.is_empty() && journal.key_value.is_empty() && journal.request_queues.is_empty()
    }

    /// Where the transaction is in its life.
    pub fn state(&self) -> TransactionState {
        *self.state.lock()
    }

    /// What the transaction recorded (`StorageTransactionView`). It stays readable after a
    /// commit or a rollback, until the transaction is dropped (`dispose` in JS).
    pub fn view(&self) -> TransactionView {
        let journal = self.journal.lock();
        let mut key_value_store_changes: BTreeMap<String, BTreeMap<String, KeyValueChange>> = BTreeMap::new();
        for write in &journal.key_value {
            key_value_store_changes
                .entry(write.store.id().to_owned())
                .or_default()
                .insert(write.key.clone(), KeyValueChange { value: write.value.clone() });
        }
        TransactionView {
            state: self.state(),
            dataset_items: journal
                .datasets
                .iter()
                .flat_map(|(dataset, items)| items.iter().map(move |item| (dataset, item)))
                .filter_map(|(dataset, item)| {
                    let item = crawlee_utils::js::from_json(item.get()).ok()?;
                    Some(TransactionDatasetItem { item, dataset_id: dataset.id().to_owned() })
                })
                .collect(),
            enqueued_urls: journal.enqueued.clone(),
            key_value_store_changes,
        }
    }

    /// Records requests added to a request queue during the transaction, for
    /// [`view`](Self::view). Nothing is recorded once the transaction is closed.
    pub(crate) fn record_enqueued(&self, urls: impl IntoIterator<Item = EnqueuedUrl>) {
        if self.is_active() {
            self.journal.lock().enqueued.extend(urls);
        }
    }

    /// Applies the journal to the storages: key-value stores first, one write per key (the last
    /// one), then datasets, each with one push of all its items in order. Key-value writes are
    /// idempotent under retry and dataset pushes are not, so a commit that fails half-way is
    /// retried with as little duplication as possible (`StorageTransaction.flush` in JS).
    ///
    /// Then runs the [`after_commit`](Self::after_commit) callbacks. A commit that takes longer
    /// than the commit timeout fails.
    ///
    /// A no-op unless the transaction is open: a closed transaction is not committed again.
    pub async fn commit(&self) -> anyhow::Result<()> {
        {
            let mut state = self.state.lock();
            if *state != TransactionState::Open {
                return Ok(());
            }
            *state = TransactionState::Committing;
        }
        // The journal stays for `view` until the transaction is dropped; the commit replays a copy.
        let (journal, callbacks) = {
            let mut recorded = self.journal.lock();
            let callbacks = std::mem::take(&mut recorded.after_commit);
            let journal = Journal {
                datasets: recorded.datasets.clone(),
                dataset_pushed_at: Vec::new(),
                enqueued: Vec::new(),
                key_value: recorded.key_value.clone(),
                request_queues: recorded.request_queues.clone(),
                after_commit: Vec::new(),
            };
            (journal, callbacks)
        };
        let timeout = self.commit_timeout;
        let flushed = match tokio::time::timeout(timeout, Self::flush(journal)).await {
            Ok(flushed) => flushed,
            Err(_) => Err(anyhow::anyhow!(
                "Committing the storage transaction timed out after {} seconds.",
                timeout.as_secs_f64()
            )),
        };
        *self.state.lock() = if flushed.is_ok() { TransactionState::Committed } else { TransactionState::Failed };
        match flushed {
            Err(error) => {
                let error = Arc::new(error);
                for callback in callbacks {
                    // A callback that fails was handed the failure and decided what the request
                    // fails with.
                    callback(Some(error.clone())).await?;
                }
                Err(Arc::try_unwrap(error).unwrap_or_else(|shared| anyhow::anyhow!("{shared:#}")))
            }
            Ok(()) => {
                for callback in callbacks {
                    if let Err(error) = callback(None).await {
                        return Err(if error.is::<NonRetryableError>() {
                            error
                        } else {
                            AfterCommitError::new(error).into()
                        });
                    }
                }
                Ok(())
            }
        }
    }

    async fn flush(journal: Journal) -> anyhow::Result<()> {
        let mut stores: Vec<(KeyValueStore, IndexMap<String, PendingValue>)> = Vec::new();
        for write in journal.key_value {
            let position = match stores.iter().position(|(store, _)| store.same_storage(&write.store)) {
                Some(position) => position,
                None => {
                    stores.push((write.store, IndexMap::new()));
                    stores.len() - 1
                }
            };
            stores[position].1.insert(write.key, write.value);
        }
        let mut datasets: Vec<(Dataset, Vec<DatasetItem>)> = Vec::new();
        for (dataset, items) in journal.datasets {
            match datasets.iter_mut().find(|(existing, _)| existing.same_storage(&dataset)) {
                Some((_, pending)) => pending.extend(items),
                None => datasets.push((dataset, items)),
            }
        }

        for (store, writes) in stores {
            for (key, value) in writes {
                match value {
                    Some((value, content_type)) => {
                        // As the replay through `setValue` in JS does.
                        let written = store.update_auto_saved(&key, || {
                            std::str::from_utf8(&value).ok().and_then(|text| crawlee_utils::js::from_json(text).ok())
                        });
                        store
                            .write_record(KeyValueStoreRecord { key, value, content_type: Some(content_type) })
                            .await?;
                        KeyValueStore::mark_auto_saved(written);
                    }
                    None => store.delete_record(&key).await?,
                }
            }
        }
        for buffered in journal.request_queues {
            buffered.queue.commit_buffered_requests(buffered.requests).await?;
        }
        for (dataset, items) in datasets {
            if !items.is_empty() {
                dataset.push_items(items).await?;
            }
        }
        Ok(())
    }

    /// Drops the recorded writes: nothing is written and the commit callbacks are discarded. The
    /// [`view`](Self::view) still shows them. A no-op unless the transaction is open, so a rollback
    /// after a commit leaves it committed.
    pub fn rollback(&self) {
        let mut state = self.state.lock();
        if *state != TransactionState::Open {
            return;
        }
        *state = TransactionState::RolledBack;
        drop(state);
        // The recorded writes stay for `view` until the transaction is dropped.
        self.journal.lock().after_commit.clear();
    }
}

tokio::task_local! {
    /// The transaction of the current task (`transactionStorage`), set by
    /// [`StorageTransaction::run`]; `None` within [`with_direct_storage_access`].
    static TRANSACTION: Option<Arc<StorageTransaction>>;
}

/// Runs `callback` in a new transaction (`withStorageTransaction`): the storage writes it makes
/// are committed when it returns `Ok` and rolled back when it fails. Within an open transaction,
/// `callback` runs in that one, whose owner decides its outcome, and `options` are ignored: there
/// are no nested transactions.
pub async fn with_storage_transaction<T, F, Fut>(callback: F, options: StorageTransactionOptions) -> anyhow::Result<T>
where
    F: FnOnce(Arc<StorageTransaction>) -> Fut,
    Fut: Future<Output = anyhow::Result<T>>,
{
    if let Some(existing) = active_storage_transaction() {
        return callback(existing).await;
    }
    let transaction = Arc::new(StorageTransaction::with_options(options));
    let handed = transaction.clone();
    let result = match transaction.run(async move { callback(handed).await }).await {
        Ok(value) => transaction.commit().await.map(|()| value),
        Err(error) => Err(error),
    };
    // A no-op after a commit, failed or not.
    transaction.rollback();
    result
}

/// Runs `future` outside of any storage transaction (`withDirectStorageAccess`): its storage
/// operations are applied right away and not rolled back, and the operations a transaction
/// rejects (dropping or purging a storage, the request queue's bookkeeping) are allowed.
pub async fn with_direct_storage_access<F: Future>(future: F) -> F::Output {
    TRANSACTION.scope(None, future).await
}

/// The transaction of the current task while it is open (`activeStorageTransaction`): the one the
/// storage operations go through. Once it is closed, they go to the storages directly.
pub fn active_storage_transaction() -> Option<Arc<StorageTransaction>> {
    current_storage_transaction().filter(|transaction| transaction.is_active())
}

/// The transaction of the current task, whatever its state (`currentStorageTransaction`).
pub fn current_storage_transaction() -> Option<Arc<StorageTransaction>> {
    TRANSACTION.try_with(Clone::clone).ok().flatten()
}

/// Fails when the current task has an open transaction (`rejectOperationInTransaction`): for
/// `operation`s that cannot be rolled back.
pub fn reject_operation_in_transaction(operation: &str, reason: Option<&str>) -> StorageResult<()> {
    match active_storage_transaction() {
        None => Ok(()),
        Some(_) => Err(operation_rejected_in_transaction(operation, reason)),
    }
}

/// The error of an operation that cannot run in a transaction (`operationRejectedInTransaction`).
pub(crate) fn operation_rejected_in_transaction(operation: &str, reason: Option<&str>) -> StorageError {
    StorageError::InvalidArgument(format!(
        "{operation} cannot be used inside a storage transaction: {} If you really need it, wrap the call in \
         with_direct_storage_access(...) - operations performed there are applied immediately and are not rolled \
         back.",
        reason.unwrap_or("it cannot be rolled back.")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::backend::{DatasetListOptions, StorageIdentifier};
    use crate::storage::dataset::DatasetPage;
    use crate::storage::memory::MemoryStorageBackend;
    use serde_json::json;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// As `#addRequestDeferred` in JS: a request already in the queue is found by a lookup, even
    /// when this handle never added it, and the new ones wait for the commit.
    #[tokio::test]
    async fn deferred_adds_look_up_the_queue_and_wait_for_the_commit() {
        use crate::Request;
        use crate::storage::request_queue::RequestQueue;

        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        // In the queue, but not through this handle, so not in its cache.
        let (old, done) = (Request::new("https://a.dev/old"), Request::new("https://a.dev/done"));
        queue.backend().add_batch_of_requests(vec![old.clone(), done.clone()], false).await.unwrap();
        while let Some(fetched) = queue.backend().fetch_next_request().await.unwrap() {
            if fetched.unique_key == done.unique_key {
                queue.backend().mark_request_as_handled(&fetched).await.unwrap();
            }
        }

        let options = StorageTransactionOptions {
            policy: StorageWritePolicy { request_queue: StorageWriteMode::Deferred },
            ..Default::default()
        };
        let tx = Arc::new(StorageTransaction::with_options(options));
        let new = Request::new("https://a.dev/new");
        let requests = vec![new.clone(), new.clone(), old, done];
        let added = tx.run(queue.add_requests(requests, false)).await.unwrap().processed_requests;
        let flags: Vec<(bool, bool)> =
            added.iter().map(|added| (added.was_already_present, added.was_already_handled)).collect();
        assert_eq!(flags, [(false, false), (true, false), (true, false), (true, true)]);
        assert_eq!(tx.view().enqueued_urls.len(), 4, "recorded as requested");
        assert!(tx.run(queue.get_request(&new.unique_key)).await.unwrap().is_some(), "the transaction sees it");
        assert!(queue.get_request(&new.unique_key).await.unwrap().is_none(), "nothing else does");
        let writes = queue.stats().write_count;
        tx.commit().await.unwrap();
        assert!(queue.get_request(&new.unique_key).await.unwrap().is_some());
        assert_eq!(queue.stats().write_count, writes + 1, "one call for the requests at the back");

        let rolled_back = Arc::new(StorageTransaction::with_options(options));
        let later = Request::new("https://a.dev/later");
        rolled_back.run(queue.add_request(later.clone(), true)).await.unwrap();
        rolled_back.rollback();
        assert!(queue.get_request(&later.unique_key).await.unwrap().is_none());
    }

    /// As in JS, the requests a deferred transaction adds count as pending from its point of
    /// view: in the queue's info, its counts and its readiness.
    #[tokio::test]
    async fn a_queue_counts_the_deferred_adds_within_their_transaction() {
        use crate::storage::request_loader::{RequestLoader, RequestSourceStatus};
        use crate::storage::request_queue::RequestQueue;

        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let options = StorageTransactionOptions {
            policy: StorageWritePolicy { request_queue: StorageWriteMode::Deferred },
            ..Default::default()
        };
        let tx = Arc::new(StorageTransaction::with_options(options));
        let (info, total, pending, readiness) = tx
            .run(async {
                queue
                    .add_requests(
                        vec![crate::Request::new("https://a.dev/1"), crate::Request::new("https://a.dev/2")],
                        false,
                    )
                    .await
                    .unwrap();
                let info = queue.get_info().await.unwrap();
                (
                    info,
                    queue.total_count().await.unwrap(),
                    queue.pending_count().await.unwrap(),
                    queue.check_readiness().await.unwrap(),
                )
            })
            .await;
        assert_eq!((info.total_request_count, info.pending_request_count), (2, 2));
        assert_eq!((total, pending), (2, 2));
        assert_eq!(readiness, RequestSourceStatus::Ready);
        assert_eq!(queue.get_info().await.unwrap().total_request_count, 0, "outside, only what is stored");
        assert_eq!(queue.check_readiness().await.unwrap(), RequestSourceStatus::Finished);
    }

    #[tokio::test]
    async fn the_info_of_a_dataset_counts_the_buffered_items() {
        let storage = MemoryStorageBackend::new();
        let dataset = Dataset::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let other = Dataset::open(&storage, &StorageIdentifier::name("other")).await.unwrap();
        dataset.push_data(&json!({ "n": 0 })).await.unwrap();
        let before = dataset.get_info().await.unwrap();

        let tx = Arc::new(StorageTransaction::new());
        let info = tx
            .run(async {
                dataset.push_data(&json!([{ "n": 1 }, { "n": 2 }])).await.unwrap();
                other.push_data(&json!({ "n": 3 })).await.unwrap();
                dataset.push_data(&json!({ "n": 4 })).await.unwrap();
                (dataset.get_info().await.unwrap(), other.get_info().await.unwrap())
            })
            .await;
        assert_eq!((info.0.item_count, info.1.item_count), (4, 1));
        assert!(info.0.modified_at >= before.modified_at);
        assert_eq!(dataset.get_info().await.unwrap().item_count, 1, "outside, only what is stored");
        tx.commit().await.unwrap();
        assert_eq!(dataset.get_info().await.unwrap().item_count, 4);
    }

    #[tokio::test]
    async fn a_closed_transaction_keeps_its_state_and_passes_writes_through() {
        let storage = MemoryStorageBackend::new();
        let dataset = Dataset::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let store = KeyValueStore::open(&storage, &StorageIdentifier::Default).await.unwrap();

        let tx = Arc::new(StorageTransaction::new());
        tx.run(dataset.push_data(&json!({ "n": 1 }))).await.unwrap();
        tx.commit().await.unwrap();
        tx.rollback();
        assert_eq!(tx.state(), TransactionState::Committed, "a rollback after a commit is a no-op");
        assert!(!tx.is_active());
        tx.commit().await.unwrap();
        assert_eq!(dataset.get_info().await.unwrap().item_count, 1, "a second commit writes nothing");

        let error = tx.after_commit(|_| async { Ok(()) }).unwrap_err();
        assert_eq!(error.to_string(), "Cannot register a commit callback on a transaction in the 'committed' state");

        // Writes in a closed transaction are not journaled but made right away.
        tx.run(async {
            assert!(current_storage_transaction().is_some());
            assert!(active_storage_transaction().is_none());
            dataset.push_data(&json!({ "n": 2 })).await.unwrap();
            store.set_value("LATE", &json!(true)).await.unwrap();
        })
        .await;
        assert_eq!(tx.view().dataset_items.len(), 1, "the view shows the writes made while it was open");
        assert_eq!(dataset.get_info().await.unwrap().item_count, 2);
        assert_eq!(store.get_value::<bool>("LATE").await.unwrap(), Some(true));

        let rolled_back = StorageTransaction::new();
        rolled_back.rollback();
        rolled_back.commit().await.unwrap();
        assert_eq!(rolled_back.state(), TransactionState::RolledBack);
    }

    #[tokio::test]
    async fn commit_applies_and_rollback_discards() {
        let storage = MemoryStorageBackend::new();
        let dataset = Dataset::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let store = KeyValueStore::open(&storage, &StorageIdentifier::Default).await.unwrap();

        let failed = Arc::new(StorageTransaction::new());
        failed.run(dataset.push_data(&json!({ "attempt": 1 }))).await.unwrap();
        failed.rollback();
        failed.commit().await.unwrap();
        assert_eq!(dataset.get_info().await.unwrap().item_count, 0);
        assert_eq!(failed.view().dataset_items.len(), 1, "a rolled-back view still shows the writes");

        let tx = Arc::new(StorageTransaction::new());
        tx.run(async {
            dataset.push_data(&json!({ "attempt": 2 })).await.unwrap();
            store.set_value("STATE", &json!({ "n": 1 })).await.unwrap();
            assert_eq!(store.get_value::<serde_json::Value>("STATE").await.unwrap(), Some(json!({ "n": 1 })));
            store.set_bytes("NOTE", Bytes::from_static(b"hi"), Some("text/plain")).await.unwrap();
            assert_eq!(store.get_value::<String>("NOTE").await.unwrap().as_deref(), Some("hi"));
            store.set_value("TEXT", "plain").await.unwrap();
            assert_eq!(store.get_text("TEXT").await.unwrap().as_deref(), Some("plain"));
            store.set_value("GONE", &1).await.unwrap();
            assert!(store.record_exists("GONE").await.unwrap());
            store.set_value("GONE", &None::<u32>).await.unwrap();
            assert_eq!(store.get_value::<u32>("GONE").await.unwrap(), None, "null is a deletion");
            assert!(!store.record_exists("GONE").await.unwrap());
            assert_eq!(store.keys(None).await.unwrap(), ["NOTE", "STATE", "TEXT"]);
            assert_eq!(store.keys(Some("S")).await.unwrap(), ["STATE"]);
            // Outside of the transaction, nothing is written yet.
            assert!(with_direct_storage_access(store.get_record("STATE")).await.unwrap().is_none());
        })
        .await;

        let committed = Arc::new(AtomicBool::new(false));
        let flag = committed.clone();
        tx.after_commit(move |error| async move {
            assert!(error.is_none());
            flag.store(true, Ordering::SeqCst);
            Ok(())
        })
        .unwrap();
        tx.record_enqueued([EnqueuedUrl { url: "https://a.dev/".into(), label: Some("DETAIL".into()) }]);
        let view = tx.view();
        assert_eq!(view.state, TransactionState::Open);
        let pushed = TransactionDatasetItem { item: json!({ "attempt": 2 }), dataset_id: dataset.id().to_owned() };
        assert_eq!(view.dataset_items, vec![pushed]);
        assert_eq!(view.enqueued_urls[0].label.as_deref(), Some("DETAIL"));
        let changes = &view.key_value_store_changes[store.id()];
        assert_eq!(changes["GONE"], KeyValueChange { value: None }, "the last write of a key");
        assert_eq!(changes["NOTE"].value, Some((Bytes::from_static(b"hi"), "text/plain".to_owned())));

        tx.commit().await.unwrap();
        assert_eq!(tx.state(), TransactionState::Committed);
        assert!(committed.load(Ordering::SeqCst));
        let after = tx.view();
        assert_eq!(after.state, TransactionState::Committed);
        assert_eq!(
            (after.dataset_items, after.enqueued_urls, after.key_value_store_changes),
            (view.dataset_items, view.enqueued_urls, view.key_value_store_changes),
            "a view is valid until the transaction is dropped"
        );
        assert_eq!(
            dataset.values::<serde_json::Value>(Default::default()).await.unwrap(),
            vec![json!({ "attempt": 2 })]
        );
        assert_eq!(store.get_value::<serde_json::Value>("STATE").await.unwrap(), Some(json!({ "n": 1 })));
    }

    /// Reads see the items the transaction pushed after the stored ones, `offset` and `limit`
    /// applying across both, as `getData()` within a transaction in JS.
    #[tokio::test]
    async fn dataset_reads_see_the_pushed_items() {
        let storage = MemoryStorageBackend::new();
        let dataset = Dataset::open(&storage, &StorageIdentifier::Default).await.unwrap();
        dataset.push_data(&json!([{ "n": 1 }, { "n": 2 }])).await.unwrap();
        let tx = Arc::new(StorageTransaction::new());
        tx.run(dataset.push_data(&json!([{ "n": 3 }, { "n": 4 }]))).await.unwrap();
        let read = |offset, limit, desc| {
            let tx = &tx;
            let dataset = &dataset;
            tx.run(async move {
                let options = DatasetListOptions { offset, limit, desc, ..Default::default() };
                let page: DatasetPage<serde_json::Value> = dataset.get_data(options).await.unwrap();
                (page.total, page.items.iter().map(|item| item["n"].as_u64().unwrap()).collect::<Vec<_>>())
            })
        };
        assert_eq!(read(0, None, false).await, (4, vec![1, 2, 3, 4]));
        assert_eq!(read(1, Some(2), false).await, (4, vec![2, 3]));
        assert_eq!(read(3, Some(5), false).await, (4, vec![4]));
        assert_eq!(read(0, Some(1), true).await, (4, vec![4]));
        assert_eq!(read(1, Some(2), true).await, (4, vec![3, 2]));
        assert_eq!(read(3, None, true).await, (4, vec![1]));
        assert_eq!(dataset.get_info().await.unwrap().item_count, 2, "nothing is written before the commit");
        tx.rollback();
        assert_eq!(tx.state(), TransactionState::RolledBack);
        assert_eq!(read(0, None, false).await, (2, vec![1, 2]));
    }

    #[tokio::test]
    async fn with_storage_transaction_commits_on_ok_and_reuses_an_open_one() {
        let storage = MemoryStorageBackend::new();
        let dataset = Dataset::open(&storage, &StorageIdentifier::Default).await.unwrap();

        let error = with_storage_transaction::<(), _, _>(
            |_| async {
                dataset.push_data(&json!({ "n": 1 })).await?;
                anyhow::bail!("failed")
            },
            StorageTransactionOptions::default(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), "failed");
        assert_eq!(dataset.get_info().await.unwrap().item_count, 0, "rolled back");

        let in_transaction = dataset.clone();
        with_storage_transaction(
            |outer| async move {
                let dataset = in_transaction;
                dataset.push_data(&json!({ "n": 2 })).await?;
                with_storage_transaction(
                    |inner| async move {
                        assert!(Arc::ptr_eq(&inner, &outer), "the open transaction is reused");
                        Ok(())
                    },
                    StorageTransactionOptions::default(),
                )
                .await?;
                // The direct write survives a rollback.
                with_direct_storage_access(dataset.push_data(&json!({ "n": 0 }))).await?;
                assert_eq!(with_direct_storage_access(dataset.get_info()).await?.item_count, 1);
                Ok(())
            },
            StorageTransactionOptions::default(),
        )
        .await
        .unwrap();
        let items: Vec<serde_json::Value> = dataset.values(Default::default()).await.unwrap();
        assert_eq!(items, [json!({ "n": 0 }), json!({ "n": 2 })]);
    }

    #[tokio::test]
    async fn operations_that_cannot_be_rolled_back_fail_in_a_transaction() {
        let storage = MemoryStorageBackend::new();
        let dataset = Dataset::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let store = KeyValueStore::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let tx = Arc::new(StorageTransaction::new());
        tx.run(async {
            let error = dataset.purge().await.unwrap_err().to_string();
            assert!(error.starts_with("Dataset::purge() cannot be used inside a storage transaction"), "{error}");
            assert!(dataset.clone().drop_storage().await.is_err());
            assert!(store.purge().await.is_err());
            assert!(store.clear_cache().is_err());
            with_direct_storage_access(dataset.purge()).await.unwrap();
        })
        .await;
    }

    #[tokio::test]
    async fn the_request_queue_bookkeeping_fails_in_a_transaction() {
        use crate::storage::request_loader::RequestLoader;
        use crate::storage::request_queue::{RequestManager, RequestQueue};

        let storage = MemoryStorageBackend::new();
        let queue = RequestQueue::open(&storage, &StorageIdentifier::Default).await.unwrap();
        queue.add_request(crate::Request::new("https://a.dev/"), false).await.unwrap();
        let mut fetched = queue.fetch_next_request().await.unwrap().unwrap();
        let tx = Arc::new(StorageTransaction::new());
        tx.run(async {
            let error = queue.fetch_next_request().await.unwrap_err().to_string();
            assert!(error.starts_with("RequestQueue::fetch_next_request() cannot be used inside a storage transaction: it is part of the crawler request-processing bookkeeping"), "{error}");
            assert!(queue.mark_request_as_handled(&mut fetched).await.is_err());
            assert!(RequestManager::reclaim_request(&queue, &fetched, false).await.is_err());
            assert!(queue.purge().await.is_err());
            assert!(queue.drop_storage().await.is_err());
            with_direct_storage_access(RequestManager::reclaim_request(&queue, &fetched, false)).await.unwrap();
        })
        .await;
    }

    /// Auto-saved values are not transactional: a write in a transaction reaches them only when it
    /// is committed.
    #[tokio::test]
    async fn auto_saved_values_bypass_the_transaction() {
        let storage = MemoryStorageBackend::new();
        let store = KeyValueStore::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let tx = Arc::new(StorageTransaction::new());
        tx.run(async {
            store.set_value("STATE", &json!({ "poisoned": true })).await.unwrap();
            let state = store.get_auto_saved_value("STATE", || json!({})).await.unwrap();
            assert_eq!(*state.lock(), json!({}));
        })
        .await;
        tx.rollback();

        let warm = store.get_auto_saved_value("WARM", || json!({ "a": 1 })).await.unwrap();
        let tx = Arc::new(StorageTransaction::new());
        tx.run(store.set_value("WARM", &json!({ "a": 2 }))).await.unwrap();
        assert_eq!(*warm.lock(), json!({ "a": 1 }), "not before the commit");
        tx.commit().await.unwrap();
        assert_eq!(*warm.lock(), json!({ "a": 2 }));
    }

    /// A dataset whose pushes fail, or never finish.
    struct BrokenDataset {
        hangs: bool,
    }

    #[async_trait::async_trait]
    impl crate::storage::backend::DatasetBackend for BrokenDataset {
        async fn get_metadata(&self) -> StorageResult<crate::storage::backend::DatasetInfo> {
            unimplemented!()
        }
        async fn drop_storage(&self) -> StorageResult<()> {
            Ok(())
        }
        async fn purge(&self) -> StorageResult<()> {
            Ok(())
        }
        async fn push_data(&self, _items: Vec<DatasetItem>) -> StorageResult<()> {
            if self.hangs {
                std::future::pending::<()>().await;
            }
            Err(crate::errors::StorageError::InvalidArgument("the backend is down".into()))
        }
        async fn get_data(
            &self,
            _options: crate::storage::backend::DatasetListOptions,
        ) -> StorageResult<crate::storage::backend::PaginatedList<DatasetItem>> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn callbacks_see_a_failed_commit_and_may_replace_its_error() {
        let dataset = Dataset::from_backend("test", None, Arc::new(BrokenDataset { hangs: false }));
        let seen = Arc::new(Mutex::new(Vec::new()));

        let tx = Arc::new(StorageTransaction::new());
        tx.run(dataset.push_data(&json!({ "a": 1 }))).await.unwrap();
        for n in [1, 2] {
            let seen = seen.clone();
            tx.after_commit(move |error| async move {
                seen.lock().push(format!("{n}: {}", error.map_or("ok".to_owned(), |e| e.to_string())));
                Ok(())
            })
            .unwrap();
        }
        let err = tx.commit().await.unwrap_err();
        assert_eq!(err.to_string(), "the backend is down");
        assert_eq!(*seen.lock(), ["1: the backend is down", "2: the backend is down"]);

        let tx = Arc::new(StorageTransaction::new());
        tx.run(dataset.push_data(&json!({ "a": 1 }))).await.unwrap();
        tx.after_commit(|_| async { anyhow::bail!("my own error") }).unwrap();
        assert_eq!(tx.commit().await.unwrap_err().to_string(), "my own error");
    }

    #[tokio::test]
    async fn a_callback_failing_after_a_commit_is_not_retryable() {
        let tx = StorageTransaction::new();
        tx.after_commit(|_| async { anyhow::bail!("notify failed") }).unwrap();
        let ran_after = Arc::new(AtomicBool::new(false));
        let flag = ran_after.clone();
        tx.after_commit(move |_| async move {
            flag.store(true, Ordering::SeqCst);
            Ok(())
        })
        .unwrap();
        let err = tx.commit().await.unwrap_err();
        assert!(err.is::<AfterCommitError>(), "{err:?}");
        assert_eq!(err.to_string(), "notify failed");
        assert!(!ran_after.load(Ordering::SeqCst), "the first failure stops the others");

        let tx = StorageTransaction::new();
        tx.after_commit(|_| async { Err(NonRetryableError::new("mine").into()) }).unwrap();
        assert!(tx.commit().await.unwrap_err().is::<NonRetryableError>());

        // Rolled back: the callbacks never run.
        let tx = StorageTransaction::new();
        tx.after_commit(|_| async { panic!("not run") }).unwrap();
        tx.rollback();
        tx.commit().await.unwrap();
    }

    #[tokio::test]
    async fn a_commit_has_a_time_limit() {
        let dataset = Dataset::from_backend("test", None, Arc::new(BrokenDataset { hangs: true }));
        let options =
            StorageTransactionOptions { commit_timeout: Some(Duration::from_millis(20)), ..Default::default() };
        let tx = Arc::new(StorageTransaction::with_options(options));
        tx.run(dataset.push_data(&json!({ "a": 1 }))).await.unwrap();
        let err = tx.commit().await.unwrap_err();
        assert_eq!(err.to_string(), "Committing the storage transaction timed out after 0.02 seconds.");
    }

    /// Logs every write that reaches a backend, in order.
    #[derive(Clone, Default)]
    struct WriteLog(Arc<Mutex<Vec<String>>>);

    struct LoggingDataset {
        name: &'static str,
        log: WriteLog,
    }

    #[async_trait::async_trait]
    impl crate::storage::backend::DatasetBackend for LoggingDataset {
        async fn get_metadata(&self) -> StorageResult<crate::storage::backend::DatasetInfo> {
            unimplemented!()
        }
        async fn drop_storage(&self) -> StorageResult<()> {
            Ok(())
        }
        async fn purge(&self) -> StorageResult<()> {
            Ok(())
        }
        async fn push_data(&self, items: Vec<DatasetItem>) -> StorageResult<()> {
            let items: Vec<&str> = items.iter().map(|item| item.get()).collect();
            self.log.0.lock().push(format!("{}.push({})", self.name, items.join(",")));
            Ok(())
        }
        async fn get_data(
            &self,
            _options: crate::storage::backend::DatasetListOptions,
        ) -> StorageResult<crate::storage::backend::PaginatedList<DatasetItem>> {
            unimplemented!()
        }
    }

    struct LoggingStore {
        name: &'static str,
        log: WriteLog,
    }

    #[async_trait::async_trait]
    impl crate::storage::backend::KeyValueStoreBackend for LoggingStore {
        async fn get_metadata(&self) -> StorageResult<crate::storage::backend::KeyValueStoreInfo> {
            unimplemented!()
        }
        async fn drop_storage(&self) -> StorageResult<()> {
            Ok(())
        }
        async fn purge(&self) -> StorageResult<()> {
            Ok(())
        }
        async fn get_value(&self, _key: &str) -> StorageResult<Option<KeyValueStoreRecord>> {
            Ok(None)
        }
        async fn set_value(&self, record: KeyValueStoreRecord) -> StorageResult<()> {
            let value = String::from_utf8_lossy(&record.value).replace([' ', '\n'], "");
            self.log.0.lock().push(format!("{}.set({}={value})", self.name, record.key));
            Ok(())
        }
        async fn delete_value(&self, key: &str) -> StorageResult<()> {
            self.log.0.lock().push(format!("{}.delete({key})", self.name));
            Ok(())
        }
        async fn list_keys(
            &self,
            _options: crate::storage::backend::KeyValueStoreListKeysOptions,
        ) -> StorageResult<crate::storage::backend::KeyValueStoreListKeysResult> {
            unimplemented!()
        }
        async fn record_exists(&self, _key: &str) -> StorageResult<bool> {
            Ok(false)
        }
    }

    #[tokio::test]
    async fn commit_writes_stores_first_then_one_push_per_dataset() {
        let log = WriteLog::default();
        let a = Dataset::from_backend("test", None, Arc::new(LoggingDataset { name: "a", log: log.clone() }));
        let b = Dataset::from_backend("test", None, Arc::new(LoggingDataset { name: "b", log: log.clone() }));
        let s = KeyValueStore::from_backend("test", None, Arc::new(LoggingStore { name: "s", log: log.clone() }));
        let t = KeyValueStore::from_backend("test", None, Arc::new(LoggingStore { name: "t", log: log.clone() }));

        let tx = Arc::new(StorageTransaction::new());
        tx.run(async {
            a.push_data(&json!({ "n": 1 })).await.unwrap();
            s.set_value("X", &1).await.unwrap();
            b.push_data(&json!({ "n": 2 })).await.unwrap();
            t.set_value("Y", &1).await.unwrap();
            a.push_data(&json!([{ "n": 3 }, { "n": 4 }])).await.unwrap();
            s.set_value("Z", &1).await.unwrap();
            s.set_value("X", &2).await.unwrap();
            t.delete_value("Y").await.unwrap();
        })
        .await;
        tx.commit().await.unwrap();

        assert_eq!(
            *log.0.lock(),
            ["s.set(X=2)", "s.set(Z=1)", "t.delete(Y)", r#"a.push({"n":1},{"n":3},{"n":4})"#, r#"b.push({"n":2})"#,]
        );
    }
}
