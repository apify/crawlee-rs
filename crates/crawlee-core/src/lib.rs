//! Core types of crawlee-rs: [`Request`], the storages ([`Dataset`], [`KeyValueStore`],
//! [`RequestQueue`]), the storage backend contract and request-scoped storage transactions.

pub mod configuration;
pub mod errors;
pub mod events;
pub mod global_storages;
pub mod recoverable_state;
pub mod request;
pub mod serialization;
pub mod services;
pub mod storage;
pub mod system_info;
pub mod transaction;

pub use crate::configuration::{Configuration, ConfigurationError, LogLevel};
pub use crate::errors::{
    CriticalError, NonRetryableError, RequestThrottledError, RetryRequestError, SessionError, StateValidationError,
    StorageError, StorageResult,
};
pub use crate::events::{Event, EventKind, EventManager, ExitOptions, Listener, StatusLevel, StatusMessage};
pub use crate::recoverable_state::{RecoverableState, RecoverableStateOptions};
pub use crate::request::{Request, RequestOptions, RequestState};
pub use crate::services::Services;
pub use crate::storage::backend::{StorageBackend, StorageIdentifier, StorageRef};
pub use crate::storage::dataset::{Dataset, DatasetExportOptions, DatasetItems, DatasetStats};
#[cfg(feature = "fs-storage")]
pub use crate::storage::file_system::FileSystemStorageBackend;
pub use crate::storage::key_value_store::{AutoSavedValue, KeyValueStore, KeyValueStoreStats, RecordValue};
pub use crate::storage::list_and_queue::RequestListAndQueue;
pub use crate::storage::memory::MemoryStorageBackend;
pub use crate::storage::request_list::{RequestList, RequestListOptions, RequestListSource, RequestListState};
pub use crate::storage::request_loader::{
    PacingScope, PacingSignal, RequestLoader, RequestManagerFactory, RequestManagerTandem, RequestSourceStatus,
};
pub use crate::storage::request_queue::{
    HttpUrlListFetcher, RequestManager, RequestQueue, RequestQueueStats, RequestsFromUrl, URL_NO_COMMAS_REGEX,
    URL_WITH_COMMAS_REGEX, UrlListFetcher, UrlRegex, download_list_of_urls, extract_urls,
};
pub use crate::storage::spilling::{SpillingOptions, SpillingRequestQueueBackend};
pub use crate::system_info::SystemInfo;
pub use crate::transaction::{
    EnqueuedUrl, KeyValueChange, StorageTransaction, StorageTransactionOptions, StorageWriteMode, StorageWritePolicy,
    TransactionDatasetItem, TransactionState, TransactionView, active_storage_transaction, current_storage_transaction,
    reject_operation_in_transaction, with_direct_storage_access, with_storage_transaction,
};

pub use crawlee_utils::EnqueueStrategy;

/// The current time as an ISO 8601 string with millisecond precision, like `Date.toISOString()`.
pub fn now_iso() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
