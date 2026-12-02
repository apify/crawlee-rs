//! The static methods of `Dataset` and `KeyValueStore` in Crawlee for JS (`Dataset.pushData()`,
//! `KeyValueStore.getValue()`, ...): the same operations on the storages of
//! [`Services::global()`](crate::Services::global), the default ones unless an identifier is given.
//!
//! The facade crate re-exports these as `crawlee::dataset` and `crawlee::key_value_store`.

/// `Dataset.open()`, `Dataset.pushData()`, `Dataset.getData()`, `Dataset.exportToJSON()` and
/// `Dataset.exportToCSV()` of Crawlee for JS.
pub mod dataset {
    use serde::Serialize;
    use serde::de::DeserializeOwned;
    use serde_json::Value;

    use crate::Services;
    use crate::errors::StorageResult;
    use crate::storage::backend::{DatasetListOptions, StorageIdentifier, StorageRef};
    use crate::storage::dataset::{Dataset, DatasetExportOptions, DatasetPage};

    /// Options of [`export_to_json`] and [`export_to_csv`] (`DatasetExportToOptions` in JS).
    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    pub struct DatasetExportToOptions {
        /// The dataset to export (`fromDataset`); the default one by default.
        pub from_dataset: StorageIdentifier,
        /// The key-value store to save the export in (`toKVS`); the default one by default.
        pub to_key_value_store: StorageIdentifier,
        pub export: DatasetExportOptions,
    }

    /// Opens a dataset of the global services (`Dataset.open()`).
    pub async fn open(id: impl Into<StorageRef>) -> StorageResult<Dataset> {
        Services::global().open_dataset(id).await
    }

    /// Appends an item, or each item of an array, to the default dataset (`Dataset.pushData()`).
    pub async fn push_data<T: Serialize + ?Sized>(data: &T) -> StorageResult<()> {
        open(&StorageIdentifier::Default).await?.push_data(data).await
    }

    /// A page of the default dataset (`Dataset.getData()`).
    pub async fn get_data<T: DeserializeOwned>(options: DatasetListOptions) -> StorageResult<DatasetPage<T>> {
        open(&StorageIdentifier::Default).await?.get_data(options).await
    }

    /// Saves the items of a dataset as one JSON record under `key` (`Dataset.exportToJSON()`).
    pub async fn export_to_json(key: &str, options: DatasetExportToOptions) -> StorageResult<Vec<Value>> {
        let (dataset, store) = endpoints(&options).await?;
        dataset.export_to_json(key, &store, options.export).await
    }

    /// Saves the items of a dataset as one CSV record under `key` (`Dataset.exportToCSV()`).
    pub async fn export_to_csv(key: &str, options: DatasetExportToOptions) -> StorageResult<Vec<Value>> {
        let (dataset, store) = endpoints(&options).await?;
        dataset.export_to_csv(key, &store, options.export).await
    }

    async fn endpoints(options: &DatasetExportToOptions) -> StorageResult<(Dataset, crate::KeyValueStore)> {
        let dataset = open(&options.from_dataset).await?;
        let store = Services::global().open_key_value_store(&options.to_key_value_store).await?;
        Ok((dataset, store))
    }
}

/// `KeyValueStore.open()`, `getValue()`, `getRecord()`, `recordExists()`, `getAutoSavedValue()` and
/// `setValue()` of Crawlee for JS, on the default store.
pub mod key_value_store {
    use std::sync::Arc;

    use serde::Serialize;
    use serde::de::DeserializeOwned;

    use crate::Services;
    use crate::errors::StorageResult;
    use crate::recoverable_state::SerdeState;
    use crate::storage::backend::StorageRef;
    use crate::storage::backend::{KeyValueStoreRecord, StorageIdentifier};
    use crate::storage::key_value_store::KeyValueStore;

    /// Opens a key-value store of the global services (`KeyValueStore.open()`).
    pub async fn open(id: impl Into<StorageRef>) -> StorageResult<KeyValueStore> {
        Services::global().open_key_value_store(id).await
    }

    async fn default_store() -> StorageResult<KeyValueStore> {
        open(&StorageIdentifier::Default).await
    }

    /// A value of the default store (`KeyValueStore.getValue()`); `None` when the record is
    /// missing, where JS gives the default value (`.unwrap_or(default)` here).
    pub async fn get_value<T: DeserializeOwned>(key: &str) -> StorageResult<Option<T>> {
        default_store().await?.get_value(key).await
    }

    /// A raw record of the default store (`KeyValueStore.getRecord()`).
    pub async fn get_record(key: &str) -> StorageResult<Option<KeyValueStoreRecord>> {
        default_store().await?.get_record(key).await
    }

    /// Whether the default store holds `key` (`KeyValueStore.recordExists()`).
    pub async fn record_exists(key: &str) -> StorageResult<bool> {
        default_store().await?.record_exists(key).await
    }

    /// Stores a value in the default store as [`KeyValueStore::set_value`] does
    /// (`KeyValueStore.setValue()`): a string as text, `None` deletes the record.
    pub async fn set_value<T: Serialize + ?Sized>(key: &str, value: &T) -> StorageResult<()> {
        default_store().await?.set_value(key, value).await
    }

    /// A value of the default store saved on every `PersistState` event
    /// (`KeyValueStore.getAutoSavedValue()`).
    pub async fn get_auto_saved_value<T>(
        key: &str,
        default: impl Fn() -> T + Send + Sync + 'static,
    ) -> StorageResult<Arc<SerdeState<T>>>
    where
        T: Serialize + DeserializeOwned + Send + Sync + 'static,
    {
        default_store().await?.get_auto_saved_value(key, default).await
    }
}
