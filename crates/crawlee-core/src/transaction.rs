//! Request-scoped storage transactions.
//!
//! Writes a request handler makes through its context are journaled and applied only after the
//! handler succeeds, so a failed attempt leaves nothing behind and its retry does not duplicate
//! data (at-least-once processing, exactly-once effects per successful attempt).
//!
//! Items are journaled already serialized, so committing is a move, not a copy: there is no
//! `structuredClone` equivalent on this path.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use indexmap::IndexMap;
use parking_lot::Mutex;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::errors::{AfterCommitError, NonRetryableError, StorageResult};
use crate::storage::backend::{DatasetItem, KeyValueStoreRecord};
use crate::storage::dataset::{Dataset, serialize_items};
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
    key_value: Vec<KeyValueWrite>,
    /// Requests to add on commit, and their unique keys.
    request_adds: Vec<DeferredAdd>,
    deferred_requests: std::collections::HashSet<String>,
    after_commit: Vec<AfterCommit>,
}

/// The journal of one request handler attempt.
pub struct StorageTransaction {
    journal: Mutex<Journal>,
    commit_timeout: Mutex<Duration>,
}

impl Default for StorageTransaction {
    fn default() -> Self {
        StorageTransaction { journal: Mutex::default(), commit_timeout: Mutex::new(DEFAULT_COMMIT_TIMEOUT) }
    }
}

impl std::fmt::Debug for StorageTransaction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageTransaction").finish_non_exhaustive()
    }
}

/// Read-only view of what a transaction would write, for comparing attempts (used by the adaptive
/// crawler to check whether an HTTP-only run produced the same result as a browser run).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TransactionView {
    pub dataset_items: Vec<serde_json::Value>,
    pub key_value_writes: Vec<(String, Option<Bytes>)>,
}

impl StorageTransaction {
    pub fn new() -> Self {
        Self::default()
    }

    /// Journals items for `dataset`. The data is serialized (and validated) now.
    pub fn push_data<T: Serialize + ?Sized>(&self, dataset: &Dataset, data: &T) -> StorageResult<()> {
        let items = serialize_items(data)?;
        let mut journal = self.journal.lock();
        match journal.datasets.last_mut() {
            Some((last, pending)) if last.same_storage(dataset) => pending.extend(items),
            _ => journal.datasets.push((dataset.clone(), items)),
        }
        Ok(())
    }

    pub fn set_value<T: Serialize + ?Sized>(&self, store: &KeyValueStore, key: &str, value: &T) -> StorageResult<()> {
        validate_key(key)?;
        let value = serialize_value(value)?.map(|(bytes, content_type)| (bytes, content_type.to_owned()));
        self.record_write(store, key, value);
        Ok(())
    }

    pub fn set_bytes(&self, store: &KeyValueStore, key: &str, value: Bytes, content_type: &str) -> StorageResult<()> {
        validate_key(key)?;
        self.record_write(store, key, Some((value, content_type.to_owned())));
        Ok(())
    }

    pub fn delete_value(&self, store: &KeyValueStore, key: &str) -> StorageResult<()> {
        validate_key(key)?;
        self.record_write(store, key, None);
        Ok(())
    }

    fn record_write(&self, store: &KeyValueStore, key: &str, value: Option<(Bytes, String)>) {
        self.journal.lock().key_value.push(KeyValueWrite { store: store.clone(), key: key.to_owned(), value });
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
    pub fn after_commit<F, Fut>(&self, callback: F)
    where
        F: FnOnce(Option<Arc<anyhow::Error>>) -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.journal.lock().after_commit.push(Box::new(move |error| Box::pin(callback(error))));
    }

    /// Adds requests when the transaction commits (the `deferred` policy): `add` runs after the
    /// key-value store writes and before the dataset pushes, as in JS. `unique_keys` are the
    /// requests it adds, which [`is_request_deferred`](Self::is_request_deferred) then reports.
    pub fn defer_request_adds<F, Fut>(&self, unique_keys: impl IntoIterator<Item = String>, add: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let mut journal = self.journal.lock();
        journal.deferred_requests.extend(unique_keys);
        journal.request_adds.push(Box::new(move || Box::pin(add())));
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

    pub fn view(&self) -> TransactionView {
        let journal = self.journal.lock();
        TransactionView {
            dataset_items: journal
                .datasets
                .iter()
                .flat_map(|(_, items)| items.iter())
                .filter_map(|item| serde_json::from_str(item.get()).ok())
                .collect(),
            key_value_writes: journal
                .key_value
                .iter()
                .map(|write| (write.key.clone(), write.value.as_ref().map(|(bytes, _)| bytes.clone())))
                .collect(),
        }
    }

    /// Applies the journal to the storages: key-value stores first, one write per key (the last
    /// one), then datasets, each with one push of all its items in order. Key-value writes are
    /// idempotent under retry and dataset pushes are not, so a commit that fails half-way is
    /// retried with as little duplication as possible (`StorageTransaction.flush` in JS).
    ///
    /// Then runs the [`after_commit`](Self::after_commit) callbacks. A commit that takes longer
    /// than the commit timeout fails.
    pub async fn commit(&self) -> anyhow::Result<()> {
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
                        store.update_auto_saved(&key, || serde_json::from_slice(&value).ok());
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

    /// Discards the journal and the commit callbacks.
    pub fn rollback(&self) {
        *self.journal.lock() = Journal::default();
    }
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
        });
        assert_eq!(tx.view().dataset_items, vec![json!({ "attempt": 2 })]);

        tx.commit().await.unwrap();
        assert!(committed.load(Ordering::SeqCst));
        assert_eq!(dataset.get_all::<serde_json::Value>().await.unwrap(), vec![json!({ "attempt": 2 })]);
        assert_eq!(store.get_value::<serde_json::Value>("STATE").await.unwrap(), Some(json!({ "n": 1 })));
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
            });
        }
        let err = tx.commit().await.unwrap_err();
        assert_eq!(err.to_string(), "the backend is down");
        assert_eq!(*seen.lock(), ["1: the backend is down", "2: the backend is down"]);

        let tx = StorageTransaction::new();
        tx.push_data(&dataset, &json!({ "a": 1 })).unwrap();
        tx.after_commit(|_| async { anyhow::bail!("my own error") });
        assert_eq!(tx.commit().await.unwrap_err().to_string(), "my own error");
    }

    #[tokio::test]
    async fn a_callback_failing_after_a_commit_is_not_retryable() {
        let tx = StorageTransaction::new();
        tx.after_commit(|_| async { anyhow::bail!("notify failed") });
        let ran_after = Arc::new(AtomicBool::new(false));
        let flag = ran_after.clone();
        tx.after_commit(move |_| async move {
            flag.store(true, Ordering::SeqCst);
            Ok(())
        });
        let err = tx.commit().await.unwrap_err();
        assert!(err.is::<AfterCommitError>(), "{err:?}");
        assert_eq!(err.to_string(), "notify failed");
        assert!(!ran_after.load(Ordering::SeqCst), "the first failure stops the others");

        let tx = StorageTransaction::new();
        tx.after_commit(|_| async { Err(NonRetryableError::new("mine").into()) });
        assert!(tx.commit().await.unwrap_err().is::<NonRetryableError>());

        // Rolled back: the callbacks never run.
        let tx = StorageTransaction::new();
        tx.after_commit(|_| async { panic!("not run") });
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
