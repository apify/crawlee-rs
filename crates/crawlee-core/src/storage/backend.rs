//! The storage backend contract, mirroring `StorageBackend` in `@crawlee/types`.
//!
//! A backend is four traits: a factory ([`StorageBackend`]) and one trait per storage type. The
//! traits move bytes and already-serialized JSON; parsing and serialization happen in the
//! frontends ([`Dataset`](crate::Dataset), [`KeyValueStore`](crate::KeyValueStore),
//! [`RequestQueue`](crate::RequestQueue)). That keeps the hot path copy-free: a dataset item is
//! serialized once, in the request handler, and a backend that talks to an HTTP API (such as the
//! Apify platform) can send those bytes as they are.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::errors::StorageResult;
use crate::request::Request;

/// The id and name a storage was opened with (`readonly id`, `readonly name` in JS).
#[derive(Debug, Default)]
pub(crate) struct StorageIdentity {
    pub(crate) id: String,
    pub(crate) name: Option<String>,
}

impl StorageIdentity {
    pub(crate) fn new(id: impl Into<String>, name: Option<String>) -> std::sync::Arc<Self> {
        std::sync::Arc::new(StorageIdentity { id: id.into(), name })
    }
}

/// Identifies a storage. The default storage is run-scoped (emptied on start), as are aliased
/// storages; named storages persist across runs.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub enum StorageIdentifier {
    #[default]
    Default,
    Id(String),
    Name(String),
    Alias(String),
}

impl StorageIdentifier {
    pub fn id(id: impl Into<String>) -> Self {
        StorageIdentifier::Id(id.into())
    }

    pub fn name(name: impl Into<String>) -> Self {
        StorageIdentifier::Name(name.into())
    }

    pub fn alias(alias: impl Into<String>) -> Self {
        StorageIdentifier::Alias(alias.into())
    }
}

/// Whether two storage names are the same: their case does not matter (`toLowerCase()` in JS).
pub(crate) fn same_name(a: &str, b: &str) -> bool {
    a == b || a.to_lowercase() == b.to_lowercase()
}

/// What the `open` functions take (`string | StorageIdentifier` in JS): an explicit
/// [`StorageIdentifier`], or a bare string, which is the id of a storage when the backend has
/// one with that id ([`StorageBackend::storage_exists`]) and its name otherwise.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum StorageRef {
    Identifier(StorageIdentifier),
    IdOrName(String),
}

impl StorageRef {
    /// The explicit identifier this stands for in `storage` (`resolveStorageIdentifier`). An
    /// identifier with an empty id, name or alias is that of the default storage.
    pub async fn resolve(self, storage: &dyn StorageBackend, kind: StorageKind) -> StorageResult<StorageIdentifier> {
        Ok(match self {
            StorageRef::Identifier(
                StorageIdentifier::Id(value) | StorageIdentifier::Name(value) | StorageIdentifier::Alias(value),
            ) if value.is_empty() => StorageIdentifier::Default,
            StorageRef::Identifier(identifier) => identifier,
            StorageRef::IdOrName(value) if storage.storage_exists(&value, kind).await? => StorageIdentifier::Id(value),
            StorageRef::IdOrName(value) => StorageIdentifier::Name(value),
        })
    }
}

impl From<StorageIdentifier> for StorageRef {
    fn from(identifier: StorageIdentifier) -> Self {
        StorageRef::Identifier(identifier)
    }
}

impl From<&StorageIdentifier> for StorageRef {
    fn from(identifier: &StorageIdentifier) -> Self {
        StorageRef::Identifier(identifier.clone())
    }
}

impl From<&str> for StorageRef {
    fn from(id_or_name: &str) -> Self {
        StorageRef::IdOrName(id_or_name.to_owned())
    }
}

impl From<String> for StorageRef {
    fn from(id_or_name: String) -> Self {
        StorageRef::IdOrName(id_or_name)
    }
}

impl From<&String> for StorageRef {
    fn from(id_or_name: &String) -> Self {
        StorageRef::IdOrName(id_or_name.clone())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StorageKind {
    Dataset,
    KeyValueStore,
    RequestQueue,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DatasetInfo {
    pub id: String,
    pub name: Option<String>,
    pub created_at: DateTime<Utc>,
    pub modified_at: DateTime<Utc>,
    pub accessed_at: DateTime<Utc>,
    pub item_count: u64,
    /// The backend's other metadata, as it gives it: on the Apify platform, the whole storage
    /// resource (`hadMultipleClients`, `stats`, ...). Empty for the local backends.
    #[serde(flatten, default)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyValueStoreInfo {
    pub id: String,
    pub name: Option<String>,
    pub created_at: DateTime<Utc>,
    pub modified_at: DateTime<Utc>,
    pub accessed_at: DateTime<Utc>,
    /// The backend's other metadata, as it gives it: on the Apify platform, the whole storage
    /// resource (`hadMultipleClients`, `stats`, ...). Empty for the local backends.
    #[serde(flatten, default)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestQueueInfo {
    pub id: String,
    pub name: Option<String>,
    pub created_at: DateTime<Utc>,
    pub modified_at: DateTime<Utc>,
    pub accessed_at: DateTime<Utc>,
    pub total_request_count: u64,
    pub handled_request_count: u64,
    pub pending_request_count: u64,
    /// The backend's other metadata, as it gives it: on the Apify platform, the whole storage
    /// resource (`hadMultipleClients`, `stats`, ...). Empty for the local backends.
    #[serde(flatten, default)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Options of [`DatasetBackend::get_data`] (`DatasetDataOptions` in JS): offset pagination, and
/// item transformations that a backend applies if it can. The Apify platform does; the in-memory
/// and file-system backends ignore them, as in JS.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DatasetListOptions {
    pub offset: usize,
    /// `None` means no limit.
    pub limit: Option<usize>,
    pub desc: bool,
    /// Only these fields of each item, in this order.
    pub fields: Option<Vec<String>>,
    /// The field to unwind: an array becomes one item per element, an object is merged into
    /// the item.
    pub unwind: Option<String>,
    /// Shortcut for `skip_hidden` and `skip_empty`.
    pub clean: bool,
    /// Leaves out the fields whose names start with `#`.
    pub skip_hidden: bool,
    /// Leaves out empty items (a page can then hold fewer items than the limit).
    pub skip_empty: bool,
}

/// One page of dataset items.
#[derive(Clone, Debug)]
pub struct PaginatedList<T> {
    pub total: usize,
    pub count: usize,
    pub offset: usize,
    pub limit: Option<usize>,
    pub desc: bool,
    pub items: Vec<T>,
}

/// A dataset item as JSON text. Backends store it verbatim.
pub type DatasetItem = Box<RawValue>;

#[async_trait]
pub trait DatasetBackend: Send + Sync {
    async fn get_metadata(&self) -> StorageResult<DatasetInfo>;
    /// Removes the dataset and its items.
    async fn drop_storage(&self) -> StorageResult<()>;
    /// Removes all items, keeping the dataset.
    async fn purge(&self) -> StorageResult<()>;
    /// Appends items. Every item is a serialized JSON object.
    async fn push_data(&self, items: Vec<DatasetItem>) -> StorageResult<()>;
    async fn get_data(&self, options: DatasetListOptions) -> StorageResult<PaginatedList<DatasetItem>>;
}

/// A key-value store record as the backend stores it: raw bytes plus a content type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyValueStoreRecord {
    pub key: String,
    pub value: Bytes,
    pub content_type: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyValueStoreListKeysOptions {
    pub prefix: Option<String>,
    pub exclusive_start_key: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyValueStoreItemData {
    pub key: String,
    pub size: usize,
    pub content_type: String,
}

/// One page of keys, with a cursor for the next page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyValueStoreListKeysResult {
    pub items: Vec<KeyValueStoreItemData>,
    pub count: usize,
    pub limit: usize,
    pub exclusive_start_key: Option<String>,
    pub is_truncated: bool,
    pub next_exclusive_start_key: Option<String>,
}

#[async_trait]
pub trait KeyValueStoreBackend: Send + Sync {
    async fn get_metadata(&self) -> StorageResult<KeyValueStoreInfo>;
    async fn drop_storage(&self) -> StorageResult<()>;
    async fn purge(&self) -> StorageResult<()>;
    /// Returns the raw record, never parsing it.
    async fn get_value(&self, key: &str) -> StorageResult<Option<KeyValueStoreRecord>>;
    async fn set_value(&self, record: KeyValueStoreRecord) -> StorageResult<()>;
    async fn delete_value(&self, key: &str) -> StorageResult<()>;
    async fn list_keys(&self, options: KeyValueStoreListKeysOptions) -> StorageResult<KeyValueStoreListKeysResult>;
    /// The public URL a record with this key has, derived from the key only.
    async fn get_public_url(&self, _key: &str) -> StorageResult<Option<String>> {
        Ok(None)
    }
    async fn record_exists(&self, key: &str) -> StorageResult<bool>;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessedRequest {
    pub unique_key: String,
    pub request_id: String,
    pub was_already_present: bool,
    pub was_already_handled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnprocessedRequest {
    pub unique_key: String,
    pub url: String,
    pub method: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchAddRequestsResult {
    pub processed_requests: Vec<ProcessedRequest>,
    pub unprocessed_requests: Vec<UnprocessedRequest>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueOperationInfo {
    pub request_id: String,
    pub was_already_present: bool,
    pub was_already_handled: bool,
}

/// What a request manager reports about an add, a reclaim or a request marked handled
/// (`RequestQueueOperationInfo`): the backend's [`QueueOperationInfo`] with the request's unique
/// key and whether it went to the forefront.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestQueueOperationInfo {
    pub request_id: String,
    pub was_already_present: bool,
    pub was_already_handled: bool,
    pub unique_key: String,
    pub forefront: bool,
}

impl RequestQueueOperationInfo {
    /// The backend's report, with the unique key and the forefront flag.
    pub fn new(info: QueueOperationInfo, unique_key: impl Into<String>, forefront: bool) -> Self {
        RequestQueueOperationInfo {
            request_id: info.request_id,
            was_already_present: info.was_already_present,
            was_already_handled: info.was_already_handled,
            unique_key: unique_key.into(),
            forefront,
        }
    }

    /// An add's report, with the forefront flag.
    pub fn from_processed(processed: ProcessedRequest, forefront: bool) -> Self {
        RequestQueueOperationInfo {
            request_id: processed.request_id,
            was_already_present: processed.was_already_present,
            was_already_handled: processed.was_already_handled,
            unique_key: processed.unique_key,
            forefront,
        }
    }
}

/// Operations on one request queue. The backend owns all bookkeeping (pending, in progress,
/// handled) and any locking needed when several clients share a queue.
#[async_trait]
pub trait RequestQueueBackend: Send + Sync {
    async fn get_metadata(&self) -> StorageResult<RequestQueueInfo>;
    async fn drop_storage(&self) -> StorageResult<()>;
    async fn purge(&self) -> StorageResult<()>;
    /// Adds requests, deduplicated by `unique_key`.
    async fn add_batch_of_requests(
        &self,
        requests: Vec<Request>,
        forefront: bool,
    ) -> StorageResult<BatchAddRequestsResult>;
    async fn get_request(&self, unique_key: &str) -> StorageResult<Option<Request>>;
    /// Returns the next pending request and marks it in progress.
    async fn fetch_next_request(&self) -> StorageResult<Option<Request>>;
    /// Returns `None` when the request is not known to the queue.
    async fn mark_request_as_handled(&self, request: &Request) -> StorageResult<Option<QueueOperationInfo>>;
    /// Returns an in-progress request to the queue. Returns `None` when there was nothing to reclaim.
    async fn reclaim_request(&self, request: &Request, forefront: bool) -> StorageResult<Option<QueueOperationInfo>>;
    /// No request can be fetched right now (in-progress requests are not counted).
    async fn is_empty(&self) -> StorageResult<bool>;
    /// Nothing pending and nothing in progress.
    async fn is_finished(&self) -> StorageResult<bool>;
    /// Sizing hint for backends that lock fetched requests.
    async fn set_expected_request_processing_time(&self, _duration: Duration) -> StorageResult<()> {
        Ok(())
    }
    /// Prolongs the lock of a fetched request. `false` means the backend does not hold a lock.
    async fn extend_request_processing_time(&self, _request_id: &str, _duration: Duration) -> StorageResult<bool> {
        Ok(false)
    }
}

/// Factory of storage backends: opens (or creates) a storage by its identifier.
#[async_trait]
pub trait StorageBackend: Send + Sync {
    async fn create_dataset_backend(&self, id: &StorageIdentifier) -> StorageResult<Arc<dyn DatasetBackend>>;
    async fn create_key_value_store_backend(
        &self,
        id: &StorageIdentifier,
    ) -> StorageResult<Arc<dyn KeyValueStoreBackend>>;
    async fn create_request_queue_backend(&self, id: &StorageIdentifier)
    -> StorageResult<Arc<dyn RequestQueueBackend>>;
    async fn storage_exists(&self, _id: &str, _kind: StorageKind) -> StorageResult<bool> {
        Ok(false)
    }
    /// Empties run-scoped storages (the default one and aliased ones).
    async fn purge(&self) -> StorageResult<()> {
        Ok(())
    }
    async fn teardown(&self) -> StorageResult<()> {
        Ok(())
    }
    /// The rate-limit errors the backend has hit, by the attempt on which they came: index `i`
    /// counts the requests that hit one on their attempt `i + 1` (`stats.rateLimitErrors`). The
    /// storage load signal reads index 2.
    fn rate_limit_errors(&self) -> Vec<u64> {
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_metadata_keeps_the_fields_it_does_not_name() {
        let resource = serde_json::json!({
            "id": "q", "name": null, "createdAt": "2026-01-01T00:00:00Z", "modifiedAt": "2026-01-01T00:00:00Z",
            "accessedAt": "2026-01-01T00:00:00Z", "totalRequestCount": 3, "handledRequestCount": 1,
            "pendingRequestCount": 2, "hadMultipleClients": true, "stats": { "readCount": 5 },
        });
        let info: RequestQueueInfo = serde_json::from_value(resource.clone()).unwrap();
        assert_eq!(info.extra["hadMultipleClients"], true);
        assert_eq!(info.extra["stats"]["readCount"], 5);
        assert_eq!(serde_json::to_value(&info).unwrap(), resource, "written back as read");
    }
}
