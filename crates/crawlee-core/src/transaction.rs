//! Request-scoped storage transactions.
//!
//! Writes a request handler makes through its context are journaled and applied only after the
//! handler succeeds, so a failed attempt leaves nothing behind and its retry does not duplicate
//! data (at-least-once processing, exactly-once effects per successful attempt).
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
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::errors::{AfterCommitError, NonRetryableError, StorageError, StorageResult};
use crate::storage::backend::{DatasetItem, DatasetListOptions, KeyValueStoreRecord};
use crate::storage::dataset::{Dataset, DatasetPage, serialize_items};
use crate::storage::key_value_store::{KeyValueStore, read_typed, serialize_value, validate_key};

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

/// Requests added when the transaction commits (the `deferred` request queue policy).
type DeferredAdd = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>> + Send>;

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
    /// The URLs and labels of the requests added during the transaction, under either policy.
    enqueued: Vec<EnqueuedUrl>,
    key_value: Vec<KeyValueWrite>,
    /// Requests to add on commit, and their unique keys.
    request_adds: Vec<DeferredAdd>,
    deferred_requests: std::collections::HashSet<String>,
    after_commit: Vec<AfterCommit>,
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

/// The journal of one request handler attempt.
pub struct StorageTransaction {
    journal: Mutex<Journal>,
    commit_timeout: Mutex<Duration>,
    state: Mutex<TransactionState>,
}

impl Default for StorageTransaction {
    fn default() -> Self {
        StorageTransaction {
            journal: Mutex::default(),
            commit_timeout: Mutex::new(DEFAULT_COMMIT_TIMEOUT),
            state: Mutex::default(),
        }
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

    /// Whether the transaction records writes (`isActive`): only while it is
    /// [`Open`](TransactionState::Open). Writes made through it once it is closed (committed,
    /// failed or rolled back) go to the storage right away, as in JS.
    pub fn is_active(&self) -> bool {
        self.state() == TransactionState::Open
    }

    /// Journals items for `dataset`. The data is serialized (and validated) now. Once the
    /// transaction is closed, the items are pushed right away instead (in the background, as the
    /// call does not wait; a failure is logged).
    pub fn push_data<T: Serialize + ?Sized>(&self, dataset: &Dataset, data: &T) -> StorageResult<()> {
        let items = serialize_items(data)?;
        let mut journal = self.journal.lock();
        if !self.is_active() {
            drop(journal);
            let dataset = dataset.clone();
            return write_through(async move { dataset.push_items(items).await });
        }
        match journal.datasets.last_mut() {
            Some((last, pending)) if last.same_storage(dataset) => pending.extend(items),
            _ => journal.datasets.push((dataset.clone(), items)),
        }
        Ok(())
    }

    pub fn set_value<T: Serialize + ?Sized>(&self, store: &KeyValueStore, key: &str, value: &T) -> StorageResult<()> {
        validate_key(key)?;
        let value = serialize_value(value)?.map(|(bytes, content_type)| (bytes, content_type.to_owned()));
        self.record_write(store, key, value)
    }

    pub fn set_bytes(&self, store: &KeyValueStore, key: &str, value: Bytes, content_type: &str) -> StorageResult<()> {
        validate_key(key)?;
        self.record_write(store, key, Some((value, content_type.to_owned())))
    }

    pub fn delete_value(&self, store: &KeyValueStore, key: &str) -> StorageResult<()> {
        validate_key(key)?;
        self.record_write(store, key, None)
    }

    /// Journals a key-value write, or once the transaction is closed, makes it right away (in the
    /// background, a failure logged).
    fn record_write(&self, store: &KeyValueStore, key: &str, value: Option<(Bytes, String)>) -> StorageResult<()> {
        let mut journal = self.journal.lock();
        if !self.is_active() {
            drop(journal);
            let (store, key) = (store.clone(), key.to_owned());
            return write_through(async move {
                match value {
                    Some((value, content_type)) => store.set_bytes(&key, value, Some(&content_type)).await,
                    None => store.delete_value(&key).await,
                }
            });
        }
        journal.key_value.push(KeyValueWrite { store: store.clone(), key: key.to_owned(), value });
        Ok(())
    }

    /// Fails unless the transaction is open, with JS's message for `what`.
    fn ensure_active(&self, what: &str) -> StorageResult<()> {
        let state = self.state();
        if state == TransactionState::Open {
            return Ok(());
        }
        Err(StorageError::InvalidArgument(format!("Cannot {what} on a transaction in the '{state}' state")))
    }

    /// Reads a JSON value, seeing this transaction's own uncommitted writes first.
    pub async fn get_value<T: DeserializeOwned>(&self, store: &KeyValueStore, key: &str) -> StorageResult<Option<T>> {
        let pending = self
            .journal
            .lock()
            .key_value
            .iter()
            .rev()
            .find(|write| write.key == key && write.store.same_storage(store))
            .map(|write| write.value.clone());
        match pending {
            Some(Some((bytes, content_type))) => Ok(Some(read_typed(key, &bytes, Some(&content_type))?)),
            Some(None) => Ok(None),
            None => store.get_value(key).await,
        }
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

    /// Adds requests when the transaction commits (the `deferred` policy): `add` runs after the
    /// key-value store writes and before the dataset pushes, as in JS. `unique_keys` are the
    /// requests it adds, which [`is_request_deferred`](Self::is_request_deferred) then reports.
    ///
    /// Fails once the transaction is closed: add the requests right away then.
    pub fn defer_request_adds<F, Fut>(&self, unique_keys: impl IntoIterator<Item = String>, add: F) -> StorageResult<()>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.ensure_active("record a journal entry")?;
        let mut journal = self.journal.lock();
        journal.deferred_requests.extend(unique_keys);
        journal.request_adds.push(Box::new(move || Box::pin(add())));
        Ok(())
    }

    /// Whether a request with `unique_key` is waiting for the commit to be added.
    pub fn is_request_deferred(&self, unique_key: &str) -> bool {
        self.journal.lock().deferred_requests.contains(unique_key)
    }

    /// How long a commit may take (`commitTimeoutMillis`, 300 s); the crawler sets its internal
    /// timeout.
    pub fn set_commit_timeout(&self, timeout: Duration) {
        *self.commit_timeout.lock() = timeout;
    }

    pub fn is_empty(&self) -> bool {
        let journal = self.journal.lock();
        journal.datasets.is_empty() && journal.key_value.is_empty() && journal.request_adds.is_empty()
    }

    /// Where the transaction is in its life.
    pub fn state(&self) -> TransactionState {
        *self.state.lock()
    }

    /// What the transaction recorded so far (`StorageTransactionView`). A commit or a rollback
    /// empties it.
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

    /// Records requests added to the request queue during the transaction, for
    /// [`view`](Self::view). The crawler records the requests its context adds. Nothing is
    /// recorded once the transaction is closed.
    pub fn record_enqueued(&self, urls: impl IntoIterator<Item = EnqueuedUrl>) {
        if self.is_active() {
            self.journal.lock().enqueued.extend(urls);
        }
    }

    /// A page of `dataset` as [`Dataset::get_data`] reads it, followed by the items this
    /// transaction pushed to it (newest first with `desc`), `offset` and `limit` applying across
    /// both, as `getData()` reads within a transaction in JS. The pushed items are not shaped by
    /// `fields`, `unwind` or `clean`.
    pub async fn get_data<T: DeserializeOwned>(
        &self,
        dataset: &Dataset,
        options: DatasetListOptions,
    ) -> StorageResult<DatasetPage<T>> {
        let buffered: Vec<T> = {
            let journal = self.journal.lock();
            let items = journal
                .datasets
                .iter()
                .filter(|(pushed_to, _)| pushed_to.same_storage(dataset))
                .flat_map(|(_, items)| items.iter());
            items.map(|item| crawlee_utils::js::from_json(item.get())).collect::<Result<_, _>>()?
        };
        if buffered.is_empty() {
            return dataset.get_data(options).await;
        }
        let (offset, limit, desc) = (options.offset, options.limit, options.desc);
        if !desc {
            let mut page: DatasetPage<T> = dataset.get_data(options).await?;
            // The pushed items come after the stored ones.
            let start = offset.saturating_sub(page.total).min(buffered.len());
            let end = limit.map_or(buffered.len(), |limit| (offset + limit).saturating_sub(page.total));
            let end = end.clamp(start, buffered.len());
            let total = page.total + buffered.len();
            page.items.extend(buffered.into_iter().skip(start).take(end - start));
            return Ok(DatasetPage {
                total,
                offset,
                count: page.items.len(),
                limit: limit.or(page.limit),
                desc,
                items: page.items,
            });
        }
        // Newest first: the pushed items, reversed, then the stored ones.
        let pushed = buffered.len();
        let mut items: Vec<T> = buffered.into_iter().rev().skip(offset).collect();
        if let Some(limit) = limit {
            items.truncate(limit);
        }
        let needed = limit.map(|limit| limit - items.len());
        if needed == Some(0) {
            let stored = usize::try_from(dataset.get_info().await?.item_count).unwrap_or(usize::MAX);
            return Ok(DatasetPage { total: stored + pushed, offset, count: items.len(), limit, desc, items });
        }
        let page: DatasetPage<T> = dataset
            .get_data(DatasetListOptions { offset: offset.saturating_sub(pushed), limit: needed, ..options })
            .await?;
        let total = page.total + pushed;
        items.extend(page.items);
        Ok(DatasetPage { total, offset, count: items.len(), limit: limit.or(page.limit), desc, items })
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
        let mut journal = std::mem::take(&mut *self.journal.lock());
        let callbacks = std::mem::take(&mut journal.after_commit);
        let timeout = *self.commit_timeout.lock();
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
                        store.update_auto_saved(&key, || {
                            std::str::from_utf8(&value).ok().and_then(|text| crawlee_utils::js::from_json(text).ok())
                        });
                        store.write_record(KeyValueStoreRecord { key, value, content_type: Some(content_type) }).await?
                    }
                    None => store.delete_record(&key).await?,
                }
            }
        }
        for add in journal.request_adds {
            add().await?;
        }
        for (dataset, items) in datasets {
            if !items.is_empty() {
                dataset.push_items(items).await?;
            }
        }
        Ok(())
    }

    /// Discards the journal and the commit callbacks. A no-op unless the transaction is open, so a
    /// rollback after a commit leaves it committed.
    pub fn rollback(&self) {
        let mut state = self.state.lock();
        if *state != TransactionState::Open {
            return;
        }
        *state = TransactionState::RolledBack;
        drop(state);
        *self.journal.lock() = Journal::default();
    }
}

/// Makes a write of a closed transaction right away: in the background, as the write methods are
/// synchronous, with a failure logged.
fn write_through(write: impl Future<Output = StorageResult<()>> + Send + 'static) -> StorageResult<()> {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return Err(StorageError::InvalidArgument(
            "Writing through a closed storage transaction needs a Tokio runtime.".to_owned(),
        ));
    };
    runtime.spawn(async move {
        if let Err(error) = write.await {
            tracing::warn!("A storage write made after the request's transaction was closed failed: {error}");
        }
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::backend::StorageIdentifier;
    use crate::storage::memory::MemoryStorageBackend;
    use serde_json::json;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test]
    async fn a_closed_transaction_keeps_its_state_and_writes_through() {
        let storage = MemoryStorageBackend::new();
        let dataset = Dataset::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let store = KeyValueStore::open(&storage, &StorageIdentifier::Default).await.unwrap();

        let tx = StorageTransaction::new();
        tx.push_data(&dataset, &json!({ "n": 1 })).unwrap();
        tx.commit().await.unwrap();
        tx.rollback();
        assert_eq!(tx.state(), TransactionState::Committed, "a rollback after a commit is a no-op");
        assert!(!tx.is_active());
        tx.commit().await.unwrap();
        assert_eq!(dataset.get_info().await.unwrap().item_count, 1, "a second commit writes nothing");

        let error = tx.after_commit(|_| async { Ok(()) }).unwrap_err();
        assert_eq!(error.to_string(), "Cannot register a commit callback on a transaction in the 'committed' state");

        // Writes after the close are not journaled but made right away.
        tx.push_data(&dataset, &json!({ "n": 2 })).unwrap();
        tx.set_value(&store, "LATE", &json!(true)).unwrap();
        assert!(tx.is_empty());
        for _ in 0..100 {
            if dataset.get_info().await.unwrap().item_count == 2 && store.get_record("LATE").await.unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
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

        let failed = StorageTransaction::new();
        failed.push_data(&dataset, &json!({ "attempt": 1 })).unwrap();
        failed.rollback();
        failed.commit().await.unwrap();
        assert_eq!(dataset.get_info().await.unwrap().item_count, 0);

        let tx = StorageTransaction::new();
        tx.push_data(&dataset, &json!({ "attempt": 2 })).unwrap();
        tx.set_value(&store, "STATE", &json!({ "n": 1 })).unwrap();
        assert_eq!(tx.get_value::<serde_json::Value>(&store, "STATE").await.unwrap(), Some(json!({ "n": 1 })));
        tx.set_bytes(&store, "NOTE", Bytes::from_static(b"hi"), "text/plain").unwrap();
        assert_eq!(tx.get_value::<String>(&store, "NOTE").await.unwrap().as_deref(), Some("hi"));
        tx.set_value(&store, "TEXT", "plain").unwrap();
        assert_eq!(tx.get_value::<String>(&store, "TEXT").await.unwrap().as_deref(), Some("plain"));
        tx.set_value(&store, "GONE", &1).unwrap();
        tx.set_value(&store, "GONE", &None::<u32>).unwrap();
        assert_eq!(tx.get_value::<u32>(&store, "GONE").await.unwrap(), None, "null is a deletion");
        assert!(store.get_record("STATE").await.unwrap().is_none());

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
        let tx = StorageTransaction::new();
        tx.push_data(&dataset, &json!([{ "n": 3 }, { "n": 4 }])).unwrap();
        let read = |offset, limit, desc| {
            let tx = &tx;
            let dataset = &dataset;
            async move {
                let options = DatasetListOptions { offset, limit, desc, ..Default::default() };
                let page: DatasetPage<serde_json::Value> = tx.get_data(dataset, options).await.unwrap();
                (page.total, page.items.iter().map(|item| item["n"].as_u64().unwrap()).collect::<Vec<_>>())
            }
        };
        assert_eq!(read(0, None, false).await, (4, vec![1, 2, 3, 4]));
        assert_eq!(read(1, Some(2), false).await, (4, vec![2, 3]));
        assert_eq!(read(3, Some(5), false).await, (4, vec![4]));
        assert_eq!(read(0, Some(1), true).await, (4, vec![4]));
        assert_eq!(read(1, Some(2), true).await, (4, vec![3, 2]));
        assert_eq!(read(3, None, true).await, (4, vec![1]));
        tx.rollback();
        assert_eq!(tx.state(), TransactionState::RolledBack);
        assert_eq!(read(0, None, false).await, (2, vec![1, 2]));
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

        let tx = StorageTransaction::new();
        tx.push_data(&dataset, &json!({ "a": 1 })).unwrap();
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

        let tx = StorageTransaction::new();
        tx.push_data(&dataset, &json!({ "a": 1 })).unwrap();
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
        let tx = StorageTransaction::new();
        tx.set_commit_timeout(Duration::from_millis(20));
        tx.push_data(&dataset, &json!({ "a": 1 })).unwrap();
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

        let tx = StorageTransaction::new();
        tx.push_data(&a, &json!({ "n": 1 })).unwrap();
        tx.set_value(&s, "X", &1).unwrap();
        tx.push_data(&b, &json!({ "n": 2 })).unwrap();
        tx.set_value(&t, "Y", &1).unwrap();
        tx.push_data(&a, &json!([{ "n": 3 }, { "n": 4 }])).unwrap();
        tx.set_value(&s, "Z", &1).unwrap();
        tx.set_value(&s, "X", &2).unwrap();
        tx.delete_value(&t, "Y").unwrap();
        tx.commit().await.unwrap();

        assert_eq!(
            *log.0.lock(),
            ["s.set(X=2)", "s.set(Z=1)", "t.delete(Y)", r#"a.push({"n":1},{"n":3},{"n":4})"#, r#"b.push({"n":2})"#,]
        );
    }
}
