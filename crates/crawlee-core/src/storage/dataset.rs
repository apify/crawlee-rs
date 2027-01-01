//! [`Dataset`]: an append-only table of JSON objects, typically the crawl results.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use crawlee_utils::js;
use futures::future::{BoxFuture, FutureExt as _};
use futures::stream::{self, BoxStream, Stream, StreamExt as _, TryStreamExt as _};
use indexmap::IndexSet;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::backend::{
    DatasetBackend, DatasetInfo, DatasetItem, DatasetListOptions, StorageBackend, StorageIdentifier, StorageIdentity,
    StorageKind, StorageRef,
};
use crate::errors::{StorageError, StorageResult};
use crate::services::CacheLink;
use crate::transaction::{active_storage_transaction, reject_operation_in_transaction};

/// Page size of the dataset iterators and exports.
pub const DATASET_ITERATORS_DEFAULT_LIMIT: usize = 10_000;

/// Handle to a dataset. Cloning is cheap and clones share the storage.
#[derive(Clone)]
pub struct Dataset {
    identity: Arc<StorageIdentity>,
    backend: Arc<dyn DatasetBackend>,
    cache_link: CacheLink,
    counters: Arc<DatasetCounters>,
}

/// The operations a dataset handle (and its clones) issued to the backend, counted per backend
/// call (`DatasetStats` in JS).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DatasetStats {
    /// `get_data` calls.
    pub read_count: u64,
    /// `push_data` calls.
    pub write_count: u64,
}

#[derive(Default)]
struct DatasetCounters {
    read: AtomicU64,
    write: AtomicU64,
}

impl std::fmt::Debug for Dataset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Dataset").finish_non_exhaustive()
    }
}

/// A page of typed dataset items.
#[derive(Clone, Debug)]
pub struct DatasetPage<T> {
    pub total: usize,
    pub offset: usize,
    /// The number of items on the page.
    pub count: usize,
    /// The limit the backend applied; `None` when it has none.
    pub limit: Option<usize>,
    pub desc: bool,
    pub items: Vec<T>,
}

impl Dataset {
    /// Opens a new handle on `storage`, outside the instance cache of [`Services`](crate::Services);
    /// [`Services::open_dataset`](crate::Services::open_dataset)
    /// returns the same instance on every call.
    pub async fn open(storage: &dyn StorageBackend, id: impl Into<StorageRef>) -> StorageResult<Self> {
        let id = &id.into().resolve(storage, StorageKind::Dataset).await?;
        let backend = storage.create_dataset_backend(id).await?;
        let info = backend.get_metadata().await?;
        Ok(Dataset::from_backend(info.id, info.name, backend))
    }

    /// A handle on `backend`, the storage with this `id` and `name` (`new Dataset({ id, name,
    /// client })`).
    pub fn from_backend(id: impl Into<String>, name: Option<String>, backend: Arc<dyn DatasetBackend>) -> Self {
        Dataset {
            identity: StorageIdentity::new(id, name),
            backend,
            cache_link: CacheLink::default(),
            counters: Arc::default(),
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

    pub(crate) fn with_cache_link(mut self, link: CacheLink) -> Self {
        self.cache_link = link;
        self
    }

    pub fn backend(&self) -> &Arc<dyn DatasetBackend> {
        &self.backend
    }

    /// Whether two handles point at the same storage.
    pub fn same_storage(&self, other: &Dataset) -> bool {
        Arc::ptr_eq(&self.backend, &other.backend)
    }

    pub fn stats(&self) -> DatasetStats {
        DatasetStats {
            read_count: self.counters.read.load(Ordering::Relaxed),
            write_count: self.counters.write.load(Ordering::Relaxed),
        }
    }

    /// Appends one object, or every object of an array. Within a storage transaction, the items
    /// are journaled (serialized now) and pushed when it commits.
    pub async fn push_data<T: Serialize + ?Sized>(&self, data: &T) -> StorageResult<()> {
        let transaction = active_storage_transaction();
        let items = serialize_items(data)?;
        match transaction {
            Some(transaction) => transaction.record_dataset_items(self, items),
            None => self.push_items(items).await,
        }
    }

    /// Appends already-serialized items.
    pub(crate) async fn push_items(&self, items: Vec<DatasetItem>) -> StorageResult<()> {
        self.counters.write.fetch_add(1, Ordering::Relaxed);
        self.backend.push_data(items).await
    }

    /// A page of items. Within a storage transaction, the items it pushed follow the stored ones
    /// (newest first with `desc`), `offset` and `limit` applying across both; they are not shaped
    /// by `fields`, `unwind` or `clean`.
    pub async fn get_data<T: DeserializeOwned>(&self, options: DatasetListOptions) -> StorageResult<DatasetPage<T>> {
        let buffered = active_storage_transaction().map(|transaction| transaction.buffered_items(self));
        let buffered: Vec<T> = match buffered {
            Some(items) if !items.is_empty() => {
                items.iter().map(|item| js::from_json(item.get())).collect::<Result<_, _>>()?
            }
            _ => return self.read_page(options).await,
        };
        let (offset, limit, desc) = (options.offset, options.limit, options.desc);
        if !desc {
            let mut page: DatasetPage<T> = self.read_page(options).await?;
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
            self.counters.read.fetch_add(1, Ordering::Relaxed);
            let stored = usize::try_from(self.backend.get_metadata().await?.item_count).unwrap_or(usize::MAX);
            return Ok(DatasetPage { total: stored + pushed, offset, count: items.len(), limit, desc, items });
        }
        let page: DatasetPage<T> = self
            .read_page(DatasetListOptions { offset: offset.saturating_sub(pushed), limit: needed, ..options })
            .await?;
        let total = page.total + pushed;
        items.extend(page.items);
        Ok(DatasetPage { total, offset, count: items.len(), limit: limit.or(page.limit), desc, items })
    }

    /// A page of the stored items.
    async fn read_page<T: DeserializeOwned>(&self, options: DatasetListOptions) -> StorageResult<DatasetPage<T>> {
        self.counters.read.fetch_add(1, Ordering::Relaxed);
        let page = self.backend.get_data(options).await?;
        let items = page.items.iter().map(|item| js::from_json(item.get())).collect::<Result<Vec<T>, _>>()?;
        Ok(DatasetPage {
            total: page.total,
            offset: page.offset,
            count: items.len(),
            limit: page.limit,
            desc: page.desc,
            items,
        })
    }

    /// Calls `f` with every item from `options.offset` on, and its index. As in JS
    /// (`Dataset.forEach`), `options.limit` is the page size (default
    /// [`DATASET_ITERATORS_DEFAULT_LIMIT`]), not a cap on the number of items.
    pub async fn for_each<T, F, Fut, E>(&self, options: DatasetListOptions, mut f: F) -> Result<(), E>
    where
        T: DeserializeOwned,
        F: FnMut(T, usize) -> Fut,
        Fut: Future<Output = Result<(), E>>,
        E: From<StorageError>,
    {
        let mut pages = IterationPages::new(options);
        let mut index = 0;
        while let Some(items) = pages.next::<T>(self).await? {
            for item in items {
                f(item, index).await?;
                index += 1;
            }
        }
        Ok(())
    }

    /// The results of `f` for every item, as [`for_each`](Self::for_each) visits them.
    pub async fn map<T, R, F, Fut, E>(&self, options: DatasetListOptions, mut f: F) -> Result<Vec<R>, E>
    where
        T: DeserializeOwned,
        F: FnMut(T, usize) -> Fut,
        Fut: Future<Output = Result<R, E>>,
        E: From<StorageError>,
    {
        let mut pages = IterationPages::new(options);
        let mut out = Vec::new();
        while let Some(items) = pages.next::<T>(self).await? {
            for item in items {
                let index = out.len();
                out.push(f(item, index).await?);
            }
        }
        Ok(out)
    }

    /// [`reduce`](Self::reduce) without a memo: the first item is the memo, and `f` gets the items
    /// from the second (index 1) on, as `dataset.reduce(f)` in JS. `None` for an empty dataset.
    pub async fn reduce_first<T, F, Fut, E>(&self, options: DatasetListOptions, mut f: F) -> Result<Option<T>, E>
    where
        T: DeserializeOwned,
        F: FnMut(T, T, usize) -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: From<StorageError>,
    {
        let mut pages = IterationPages::new(options);
        let mut index = 0;
        let mut memo: Option<T> = None;
        while let Some(items) = pages.next::<T>(self).await? {
            for item in items {
                memo = Some(match memo.take() {
                    None => item,
                    Some(memo) => f(memo, item, index).await?,
                });
                index += 1;
            }
        }
        Ok(memo)
    }

    /// Folds the items into `memo`, as [`for_each`](Self::for_each) visits them.
    pub async fn reduce<T, M, F, Fut, E>(&self, options: DatasetListOptions, mut memo: M, mut f: F) -> Result<M, E>
    where
        T: DeserializeOwned,
        F: FnMut(M, T, usize) -> Fut,
        Fut: Future<Output = Result<M, E>>,
        E: From<StorageError>,
    {
        let mut pages = IterationPages::new(options);
        let mut index = 0;
        while let Some(items) = pages.next::<T>(self).await? {
            for item in items {
                memo = f(memo, item, index).await?;
                index += 1;
            }
        }
        Ok(memo)
    }

    /// The items from `options.offset` on, at most `options.limit` of them, fetched in pages of
    /// [`DATASET_ITERATORS_DEFAULT_LIMIT`] (`Dataset.values` in JS). As in JS, the result is both
    /// a stream that reads one page at a time and, awaited, all of the items:
    ///
    /// ```no_run
    /// # async fn example(dataset: crawlee_core::Dataset) -> crawlee_core::errors::StorageResult<()> {
    /// use futures::TryStreamExt as _;
    ///
    /// let mut items = dataset.values::<serde_json::Value>(Default::default());
    /// while let Some(item) = items.try_next().await? {
    ///     println!("{item}");
    /// }
    /// let all: Vec<serde_json::Value> = dataset.values(Default::default()).await?;
    /// # Ok(()) }
    /// ```
    pub fn values<T: DeserializeOwned + Send + 'static>(&self, options: DatasetListOptions) -> DatasetItems<T> {
        DatasetItems::new(
            self.pages::<T>(options).map_ok(|items| stream::iter(items.into_iter().map(Ok))).try_flatten(),
        )
    }

    /// Like [`values`](Self::values), each item with its index (starting at `options.offset`):
    /// `Dataset.entries` in JS.
    pub fn entries<T: DeserializeOwned + Send + 'static>(
        &self,
        options: DatasetListOptions,
    ) -> DatasetItems<(usize, T)> {
        let offset = options.offset;
        DatasetItems::new(
            self.values::<T>(options).enumerate().map(move |(index, item)| item.map(|item| (offset + index, item))),
        )
    }

    /// The pages of [`values`](Self::values) (`#fetchPages`). An error ends them.
    fn pages<T: DeserializeOwned + Send + 'static>(
        &self,
        options: DatasetListOptions,
    ) -> impl Stream<Item = StorageResult<Vec<T>>> + Send + 'static {
        let offset = options.offset;
        stream::try_unfold(
            (self.clone(), options, offset, 0usize, false),
            |(dataset, options, offset, yielded, done)| async move {
                if done {
                    return Ok(None);
                }
                let fetch_limit = match options.limit {
                    Some(limit) => DATASET_ITERATORS_DEFAULT_LIMIT.min(limit - yielded),
                    None => DATASET_ITERATORS_DEFAULT_LIMIT,
                };
                if fetch_limit == 0 {
                    return Ok(None);
                }
                let page: DatasetPage<T> = dataset
                    .get_data(DatasetListOptions { offset, limit: Some(fetch_limit), ..options.clone() })
                    .await?;
                let received = page.items.len();
                let done = received < fetch_limit || offset + received >= page.total;
                Ok(Some((page.items, (dataset, options, offset + received, yielded + received, done))))
            },
        )
    }

    /// Every item, as `Dataset.export` in JS.
    pub async fn export<T: DeserializeOwned + Send + 'static>(
        &self,
        options: &DatasetExportOptions,
    ) -> StorageResult<Vec<T>> {
        self.values(options.list_options()).await
    }

    /// Exports every item under `key` of the key-value store `options.to_key_value_store` of the
    /// global services, as `application/json` or `text/csv`, and returns them (`exportTo`).
    pub async fn export_to(
        &self,
        key: &str,
        options: DatasetExportToOptions,
        content_type: &str,
    ) -> StorageResult<Vec<Value>> {
        let store = crate::Services::global().open_key_value_store(&options.to_key_value_store).await?;
        let items: Vec<Value> = match content_type {
            "text/csv" | "application/json" => self.export(&options.export).await?,
            _ => return Err(StorageError::InvalidArgument(format!("Unsupported content type: {content_type}"))),
        };
        if content_type == "application/json" {
            store.set_value(key, &items).await?;
        } else {
            let csv = items_to_csv(&items, options.export.collect_all_keys);
            store.set_bytes(key, Bytes::from(csv), Some(content_type)).await?;
        }
        Ok(items)
    }

    /// [`export_to`](Self::export_to) as JSON (`exportToJSON`).
    pub async fn export_to_json(&self, key: &str, options: DatasetExportToOptions) -> StorageResult<Vec<Value>> {
        self.export_to(key, options, "application/json").await
    }

    /// [`export_to`](Self::export_to) as CSV (`exportToCSV`).
    pub async fn export_to_csv(&self, key: &str, options: DatasetExportToOptions) -> StorageResult<Vec<Value>> {
        self.export_to(key, options, "text/csv").await
    }

    /// Removes every item, keeping the dataset. Fails within a storage transaction.
    pub async fn purge(&self) -> StorageResult<()> {
        reject_operation_in_transaction("Dataset::purge()", None)?;
        self.backend.purge().await
    }

    /// The dataset's metadata. Within a storage transaction, the items pushed in it count too, and
    /// the last push is a modification, as in JS.
    pub async fn get_info(&self) -> StorageResult<DatasetInfo> {
        let buffered = active_storage_transaction().and_then(|transaction| transaction.buffered_item_count(self));
        let mut info = self.backend.get_metadata().await?;
        if let Some((count, pushed_at)) = buffered {
            info.item_count += count;
            info.modified_at = info.modified_at.max(pushed_at);
        }
        Ok(info)
    }

    /// Removes the dataset. Fails within a storage transaction.
    pub async fn drop_storage(self) -> StorageResult<()> {
        reject_operation_in_transaction("Dataset::drop_storage()", None)?;
        self.backend.drop_storage().await?;
        self.cache_link.evict(Arc::as_ptr(&self.backend) as *const ());
        Ok(())
    }
}

/// Items of a dataset, read one page at a time: what [`Dataset::values`] and
/// [`Dataset::entries`] return. A [`Stream`] of the items, or, awaited, all of them (the
/// `AsyncIterable & Promise` of JS).
#[must_use = "a stream does nothing unless polled or awaited"]
pub struct DatasetItems<T> {
    stream: BoxStream<'static, StorageResult<T>>,
}

impl<T> DatasetItems<T> {
    fn new(stream: impl Stream<Item = StorageResult<T>> + Send + 'static) -> Self {
        DatasetItems { stream: stream.boxed() }
    }
}

impl<T> std::fmt::Debug for DatasetItems<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatasetItems").finish_non_exhaustive()
    }
}

impl<T> Stream for DatasetItems<T> {
    type Item = StorageResult<T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.stream.poll_next_unpin(cx)
    }
}

impl<T: Send + 'static> IntoFuture for DatasetItems<T> {
    type Output = StorageResult<Vec<T>>;
    type IntoFuture = BoxFuture<'static, StorageResult<Vec<T>>>;

    fn into_future(self) -> Self::IntoFuture {
        self.stream.try_collect().boxed()
    }
}

/// The pages [`Dataset::for_each`] walks: `limit` items at a time from `offset`, until
/// `offset + limit` reaches the total.
struct IterationPages {
    options: Option<DatasetListOptions>,
}

impl IterationPages {
    fn new(mut options: DatasetListOptions) -> Self {
        options.limit = Some(options.limit.filter(|&limit| limit > 0).unwrap_or(DATASET_ITERATORS_DEFAULT_LIMIT));
        IterationPages { options: Some(options) }
    }

    async fn next<T: DeserializeOwned>(&mut self, dataset: &Dataset) -> StorageResult<Option<Vec<T>>> {
        let Some(options) = self.options.take() else {
            return Ok(None);
        };
        let page_size = options.limit.unwrap_or(DATASET_ITERATORS_DEFAULT_LIMIT);
        let page: DatasetPage<T> = dataset.get_data(options.clone()).await?;
        let offset = page.offset + page_size;
        if offset < page.total {
            self.options = Some(DatasetListOptions { offset, ..options });
        }
        Ok(Some(page.items))
    }
}

/// Options of [`Dataset::export`] and [`Dataset::export_to`] (`DatasetExportOptions` in JS).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DatasetExportOptions {
    pub desc: bool,
    pub fields: Option<Vec<String>>,
    pub unwind: Option<String>,
    pub clean: bool,
    pub skip_hidden: bool,
    pub skip_empty: bool,
    /// The CSV columns are the keys of all items, not only of the first one.
    pub collect_all_keys: bool,
}

/// Options of [`Dataset::export_to`] (`DatasetExportToOptions` in JS).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DatasetExportToOptions {
    /// The dataset to export (`fromDataset`), for the static
    /// [`export_to_json`](crate::global_storages::dataset::export_to_json) and
    /// [`export_to_csv`](crate::global_storages::dataset::export_to_csv); the default one by
    /// default.
    pub from_dataset: StorageIdentifier,
    /// The key-value store to save the export in (`toKVS`); the default one by default.
    pub to_key_value_store: StorageIdentifier,
    pub export: DatasetExportOptions,
}

impl DatasetExportOptions {
    fn list_options(&self) -> DatasetListOptions {
        DatasetListOptions {
            desc: self.desc,
            fields: self.fields.clone(),
            unwind: self.unwind.clone(),
            clean: self.clean,
            skip_hidden: self.skip_hidden,
            skip_empty: self.skip_empty,
            ..Default::default()
        }
    }
}

/// Items as CSV, as `csv-stringify` writes them with its defaults: a header row, `,` between
/// fields, `\n` after every row, a field quoted when it holds `,`, `"`, `\n` or `\r`, `true` as
/// `1`, `false`, `null` and missing fields empty, numbers as JavaScript writes them, and objects
/// as JSON.
pub fn items_to_csv(items: &[Value], collect_all_keys: bool) -> String {
    let Some(first) = items.first() else {
        return String::new();
    };
    let mut keys: IndexSet<&str> = IndexSet::new();
    for item in if collect_all_keys { items } else { std::slice::from_ref(first) } {
        if let Some(object) = item.as_object() {
            keys.extend(object.keys().map(String::as_str));
        }
    }
    let mut out = String::new();
    let mut write_row = |fields: &mut dyn Iterator<Item = String>| {
        for (i, field) in fields.enumerate() {
            if i > 0 {
                out.push(',');
            }
            if field.contains([',', '"', '\n', '\r']) {
                out.push('"');
                out.push_str(&field.replace('"', "\"\""));
                out.push('"');
            } else {
                out.push_str(&field);
            }
        }
        out.push('\n');
    };
    write_row(&mut keys.iter().map(|key| (*key).to_owned()));
    for item in items {
        write_row(&mut keys.iter().map(|key| {
            match item.get(*key) {
                None | Some(Value::Null) | Some(Value::Bool(false)) => String::new(),
                Some(Value::Bool(true)) => "1".to_owned(),
                Some(Value::String(text)) => text.clone(),
                Some(Value::Number(number)) => match number.as_f64() {
                    // A float as JavaScript writes the number; integers exactly.
                    Some(float) if number.is_f64() => crawlee_utils::js::number_to_string(float),
                    _ => number.to_string(),
                },
                Some(other) => crawlee_utils::js::to_json(other, false)
                    .ok()
                    .and_then(|json| String::from_utf8(json).ok())
                    .unwrap_or_else(|| other.to_string()),
            }
        }));
    }
    out
}

/// Serializes one object or an array of objects into dataset items, rejecting anything else. Each
/// element of a sequence is serialized on its own, so that items are never serialized as one
/// array and parsed again to split them.
pub fn serialize_items<T: Serialize + ?Sized>(data: &T) -> StorageResult<Vec<DatasetItem>> {
    let items = match data.serialize(SequenceItems) {
        Ok(items) => items,
        Err(SequenceError::NotASequence) => {
            let item = raw_item(data)?;
            if !item.get().starts_with('{') {
                return Err(not_an_object(item.get()));
            }
            vec![item]
        }
        Err(SequenceError::Json(err)) => return Err(err.into()),
    };
    if let Some(index) = items.iter().position(|item| !item.get().starts_with('{')) {
        return Err(StorageError::InvalidArgument(format!(
            "Data item at index {index} is not an object. You can push only objects into a dataset."
        )));
    }
    Ok(items)
}

/// One dataset item, with its keys in JavaScript's order, as `JSON.stringify` writes an object.
fn raw_item<T: Serialize + ?Sized>(data: &T) -> serde_json::Result<DatasetItem> {
    let json = js::to_json(data, false)?;
    serde_json::value::RawValue::from_string(String::from_utf8(json).expect("serde_json writes UTF-8"))
}

/// Serializes the elements of a sequence (a slice, a `Vec`, a tuple, `Value::Array`...) into one
/// dataset item each. Anything else is [`SequenceError::NotASequence`], to be serialized whole.
struct SequenceItems;

#[derive(Debug)]
enum SequenceError {
    NotASequence,
    Json(serde_json::Error),
}

impl std::fmt::Display for SequenceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SequenceError::NotASequence => f.write_str("not a sequence"),
            SequenceError::Json(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for SequenceError {}

impl serde::ser::Error for SequenceError {
    fn custom<T: std::fmt::Display>(msg: T) -> Self {
        SequenceError::Json(serde_json::Error::custom(msg))
    }
}

/// The items of a sequence, serialized one by one.
struct SequenceCollector(Vec<DatasetItem>);

impl SequenceCollector {
    fn push<T: Serialize + ?Sized>(&mut self, element: &T) -> Result<(), SequenceError> {
        self.0.push(raw_item(element).map_err(SequenceError::Json)?);
        Ok(())
    }
}

impl serde::ser::SerializeSeq for SequenceCollector {
    type Ok = Vec<DatasetItem>;
    type Error = SequenceError;
    fn serialize_element<T: Serialize + ?Sized>(&mut self, element: &T) -> Result<(), SequenceError> {
        self.push(element)
    }
    fn end(self) -> Result<Vec<DatasetItem>, SequenceError> {
        Ok(self.0)
    }
}

impl serde::ser::SerializeTuple for SequenceCollector {
    type Ok = Vec<DatasetItem>;
    type Error = SequenceError;
    fn serialize_element<T: Serialize + ?Sized>(&mut self, element: &T) -> Result<(), SequenceError> {
        self.push(element)
    }
    fn end(self) -> Result<Vec<DatasetItem>, SequenceError> {
        Ok(self.0)
    }
}

/// Every value that is not a sequence, nor a wrapper around one.
macro_rules! not_a_sequence {
    ($($method:ident($($ty:ty),*)),* $(,)?) => {
        $(fn $method(self, $(_: $ty),*) -> Result<Vec<DatasetItem>, SequenceError> {
            Err(SequenceError::NotASequence)
        })*
    };
}

impl serde::Serializer for SequenceItems {
    type Ok = Vec<DatasetItem>;
    type Error = SequenceError;
    type SerializeSeq = SequenceCollector;
    type SerializeTuple = SequenceCollector;
    type SerializeTupleStruct = serde::ser::Impossible<Vec<DatasetItem>, SequenceError>;
    type SerializeTupleVariant = serde::ser::Impossible<Vec<DatasetItem>, SequenceError>;
    type SerializeMap = serde::ser::Impossible<Vec<DatasetItem>, SequenceError>;
    type SerializeStruct = serde::ser::Impossible<Vec<DatasetItem>, SequenceError>;
    type SerializeStructVariant = serde::ser::Impossible<Vec<DatasetItem>, SequenceError>;

    fn serialize_seq(self, len: Option<usize>) -> Result<SequenceCollector, SequenceError> {
        Ok(SequenceCollector(Vec::with_capacity(len.unwrap_or(0))))
    }

    fn serialize_tuple(self, len: usize) -> Result<SequenceCollector, SequenceError> {
        Ok(SequenceCollector(Vec::with_capacity(len)))
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Vec<DatasetItem>, SequenceError> {
        value.serialize(self)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<Vec<DatasetItem>, SequenceError> {
        value.serialize(self)
    }

    not_a_sequence!(
        serialize_bool(bool),
        serialize_i8(i8),
        serialize_i16(i16),
        serialize_i32(i32),
        serialize_i64(i64),
        serialize_i128(i128),
        serialize_u8(u8),
        serialize_u16(u16),
        serialize_u32(u32),
        serialize_u64(u64),
        serialize_u128(u128),
        serialize_f32(f32),
        serialize_f64(f64),
        serialize_char(char),
        serialize_str(&str),
        serialize_bytes(&[u8]),
        serialize_none(),
        serialize_unit(),
        serialize_unit_struct(&'static str),
        serialize_unit_variant(&'static str, u32, &'static str),
    );

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> Result<Vec<DatasetItem>, SequenceError> {
        Err(SequenceError::NotASequence)
    }

    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self::SerializeTupleStruct, SequenceError> {
        Err(SequenceError::NotASequence)
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, SequenceError> {
        Err(SequenceError::NotASequence)
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, SequenceError> {
        Err(SequenceError::NotASequence)
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self::SerializeStruct, SequenceError> {
        Err(SequenceError::NotASequence)
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, SequenceError> {
        Err(SequenceError::NotASequence)
    }
}

/// The data pushed is neither an object nor an array (the message of `@apify/validations`).
fn not_an_object(json: &str) -> StorageError {
    let received = match serde_json::from_str::<Value>(json) {
        Ok(Value::Null) => "received null".to_owned(),
        Ok(Value::String(text)) if text.is_empty() => "received an empty string".to_owned(),
        Ok(Value::String(text)) => {
            const MAX: usize = 200;
            let units: Vec<u16> = text.encode_utf16().collect();
            let text = match units.len() > MAX {
                true => format!("{}… ({} more characters)", String::from_utf16_lossy(&units[..MAX]), units.len() - MAX),
                false => text,
            };
            format!("received the string `{text}`")
        }
        Ok(Value::Number(number)) => format!(
            "received the number `{}`",
            crawlee_utils::js::number_to_string(number.as_f64().unwrap_or(f64::NAN))
        ),
        Ok(Value::Bool(value)) => format!("received the boolean `{value}`"),
        _ => "received object".to_owned(),
    };
    StorageError::InvalidArgument(format!("Invalid input: expected object, {received}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::backend::StorageIdentifier;

    #[test]
    fn csv_numbers_are_written_as_javascript_does() {
        let items = [serde_json::json!({ "a": 1.0, "b": 1e21, "c": 7, "d": { "x": 2.0 } })];
        assert_eq!(items_to_csv(&items, false), "a,b,c,d\n1,1e+21,7,\"{\"\"x\"\":2}\"\n");
    }

    #[test]
    fn items_have_their_keys_in_javascript_order() {
        let items =
            serialize_items(&serde_json::json!([{ "b": 1, "2": 2, "1": { "z": 0, "0": 0 } }, { "a": 1 }])).unwrap();
        let items: Vec<&str> = items.iter().map(|item| item.get()).collect();
        assert_eq!(items, [r#"{"1":{"0":0,"z":0},"2":2,"b":1}"#, r#"{"a":1}"#]);
    }

    #[test]
    fn items_that_are_not_objects_are_rejected_with_the_messages_of_js() {
        let message = |error: StorageError| match error {
            StorageError::InvalidArgument(message) => message,
            other => panic!("{other}"),
        };
        assert_eq!(
            message(serialize_items(&serde_json::json!([{ "a": 1 }, [1]])).unwrap_err()),
            "Data item at index 1 is not an object. You can push only objects into a dataset."
        );
        assert_eq!(
            message(serialize_items("abc").unwrap_err()),
            "Invalid input: expected object, received the string `abc`"
        );
        assert_eq!(
            message(serialize_items(&5).unwrap_err()),
            "Invalid input: expected object, received the number `5`"
        );
        assert_eq!(message(serialize_items(&()).unwrap_err()), "Invalid input: expected object, received null");
    }

    #[tokio::test]
    async fn pages_and_reduce_without_a_memo_as_in_js() {
        let storage = MemoryStorageBackend::new();
        let dataset = Dataset::open(&storage, &StorageIdentifier::Default).await.unwrap();
        for n in 1..=4 {
            dataset.push_data(&serde_json::json!({ "n": n })).await.unwrap();
        }
        let options = DatasetListOptions { offset: 1, limit: Some(2), ..Default::default() };
        let page: DatasetPage<Value> = dataset.get_data(options).await.unwrap();
        assert_eq!((page.total, page.offset, page.count, page.limit, page.desc), (4, 1, 2, Some(2), false));

        // Without a memo, the first item is the memo and the reducer starts at the second (index 1).
        let sum = dataset
            .reduce_first(DatasetListOptions::default(), |memo: Value, item: Value, index| async move {
                let n = memo["n"].as_i64().unwrap() + item["n"].as_i64().unwrap();
                Ok::<_, StorageError>(serde_json::json!({ "n": n, "last": index }))
            })
            .await
            .unwrap();
        assert_eq!(sum, Some(serde_json::json!({ "n": 10, "last": 3 })));

        let empty = Dataset::open(&storage, &StorageIdentifier::name("empty")).await.unwrap();
        let none = empty
            .reduce_first(DatasetListOptions::default(), |memo: Value, _: Value, _| async move {
                Ok::<_, StorageError>(memo)
            })
            .await
            .unwrap();
        assert_eq!(none, None);
    }
    use crate::storage::memory::MemoryStorageBackend;
    use serde::Deserialize;
    use serde_json::json;

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct Item {
        title: String,
    }

    #[tokio::test]
    async fn push_and_read_typed_items() {
        let storage = MemoryStorageBackend::new();
        let dataset = Dataset::open(&storage, &StorageIdentifier::Default).await.unwrap();
        dataset.push_data(&Item { title: "a".into() }).await.unwrap();
        dataset.push_data(&json!([{ "title": "b" }, { "title": "c" }])).await.unwrap();

        let all: Vec<Item> = dataset.values(Default::default()).await.unwrap();
        assert_eq!(all.iter().map(|i| i.title.as_str()).collect::<Vec<_>>(), ["a", "b", "c"]);

        let page: DatasetPage<Item> = dataset
            .get_data(DatasetListOptions { offset: 1, limit: Some(1), desc: true, ..Default::default() })
            .await
            .unwrap();
        assert_eq!(page.items, vec![Item { title: "b".into() }]);
        assert_eq!(page.total, 3);
    }

    /// Records the options of every `get_data` call.
    struct RecordingDataset {
        inner: Arc<dyn DatasetBackend>,
        calls: parking_lot::Mutex<Vec<DatasetListOptions>>,
    }

    #[async_trait::async_trait]
    impl DatasetBackend for RecordingDataset {
        async fn get_metadata(&self) -> StorageResult<DatasetInfo> {
            self.inner.get_metadata().await
        }
        async fn drop_storage(&self) -> StorageResult<()> {
            self.inner.drop_storage().await
        }
        async fn purge(&self) -> StorageResult<()> {
            self.inner.purge().await
        }
        async fn push_data(&self, items: Vec<DatasetItem>) -> StorageResult<()> {
            self.inner.push_data(items).await
        }
        async fn get_data(
            &self,
            options: DatasetListOptions,
        ) -> StorageResult<crate::storage::backend::PaginatedList<DatasetItem>> {
            self.calls.lock().push(options.clone());
            self.inner.get_data(options).await
        }
    }

    async fn recording(storage: &MemoryStorageBackend) -> (Dataset, Arc<RecordingDataset>) {
        let inner = storage.create_dataset_backend(&StorageIdentifier::Default).await.unwrap();
        let backend = Arc::new(RecordingDataset { inner, calls: parking_lot::Mutex::new(Vec::new()) });
        (Dataset::from_backend("test", None, backend.clone()), backend)
    }

    #[tokio::test]
    async fn values_reads_pages_of_ten_thousand_items() {
        let storage = MemoryStorageBackend::new();
        let (dataset, backend) = recording(&storage).await;
        let items: Vec<_> = (0..10_001).map(|i| json!({ "i": i })).collect();
        dataset.push_data(&items).await.unwrap();

        assert_eq!(dataset.values::<serde_json::Value>(Default::default()).await.unwrap().len(), 10_001);
        let limits: Vec<_> = backend.calls.lock().iter().map(|call| (call.offset, call.limit)).collect();
        assert_eq!(limits, [(0, Some(10_000)), (10_000, Some(10_000))]);
    }

    /// As a stream, `values` reads a page only when the items before it were taken.
    #[tokio::test]
    async fn values_stream_one_page_at_a_time() {
        use futures::TryStreamExt as _;

        let storage = MemoryStorageBackend::new();
        let (dataset, backend) = recording(&storage).await;
        let items: Vec<_> = (0..10_001).map(|i| json!({ "i": i })).collect();
        dataset.push_data(&items).await.unwrap();

        let mut values = dataset.values::<serde_json::Value>(Default::default());
        assert_eq!(values.try_next().await.unwrap(), Some(json!({ "i": 0 })));
        assert_eq!(backend.calls.lock().len(), 1, "only the first page was read");
        let rest: Vec<_> = values.try_collect().await.unwrap();
        assert_eq!(rest.len(), 10_000);
        assert_eq!(backend.calls.lock().len(), 2);

        let mut entries =
            dataset.entries::<serde_json::Value>(DatasetListOptions { offset: 10_000, ..Default::default() });
        assert_eq!(entries.try_next().await.unwrap(), Some((10_000, json!({ "i": 10_000 }))));
        assert_eq!(entries.try_next().await.unwrap(), None);
    }

    #[tokio::test]
    async fn counts_backend_calls() {
        let storage = MemoryStorageBackend::new();
        let dataset = Dataset::open(&storage, &StorageIdentifier::Default).await.unwrap();
        dataset.push_data(&json!([{ "a": 1 }, { "a": 2 }])).await.unwrap();
        dataset.clone().push_data(&json!({ "a": 3 })).await.unwrap();
        dataset.values::<serde_json::Value>(Default::default()).await.unwrap();
        assert_eq!(dataset.stats(), DatasetStats { read_count: 1, write_count: 2 });
    }

    async fn numbers(count: usize) -> (Dataset, Arc<RecordingDataset>) {
        let storage = MemoryStorageBackend::new();
        let (dataset, backend) = recording(&storage).await;
        let items: Vec<_> = (0..count).map(|i| json!({ "i": i })).collect();
        dataset.push_data(&items).await.unwrap();
        (dataset, backend)
    }

    #[tokio::test]
    async fn get_data_options_reach_the_backend() {
        let (dataset, backend) = numbers(1).await;
        let options = DatasetListOptions {
            fields: Some(vec!["i".into()]),
            unwind: Some("tags".into()),
            clean: true,
            skip_hidden: true,
            skip_empty: true,
            ..Default::default()
        };
        // The memory backend ignores them, as in JS.
        let page: DatasetPage<serde_json::Value> = dataset.get_data(options.clone()).await.unwrap();
        assert_eq!(page.items, [json!({ "i": 0 })]);
        assert_eq!(backend.calls.lock().last(), Some(&options));
    }

    #[tokio::test]
    async fn for_each_pages_through_everything_from_the_offset() {
        let (dataset, backend) = numbers(5).await;
        let mut seen = Vec::new();
        let options = DatasetListOptions { offset: 1, limit: Some(2), ..Default::default() };
        dataset
            .for_each(options, |item: serde_json::Value, index| {
                seen.push((index, item["i"].as_u64().unwrap()));
                async { Ok::<_, StorageError>(()) }
            })
            .await
            .unwrap();
        // As in JS, the limit of `forEach` is the page size, not a cap.
        assert_eq!(seen, [(0, 1), (1, 2), (2, 3), (3, 4)]);
        let pages: Vec<_> = backend.calls.lock().iter().map(|call| (call.offset, call.limit)).collect();
        assert_eq!(pages, [(1, Some(2)), (3, Some(2))]);

        let doubled = dataset
            .map(DatasetListOptions::default(), |item: serde_json::Value, _| async move {
                Ok::<_, StorageError>(item["i"].as_u64().unwrap() * 2)
            })
            .await
            .unwrap();
        assert_eq!(doubled, [0, 2, 4, 6, 8]);
        let sum = dataset
            .reduce(DatasetListOptions::default(), 100, |memo, item: serde_json::Value, _| async move {
                Ok::<_, StorageError>(memo + item["i"].as_u64().unwrap())
            })
            .await
            .unwrap();
        assert_eq!(sum, 110);
    }

    #[tokio::test]
    async fn values_and_entries_take_the_limit_as_a_cap() {
        let (dataset, _) = numbers(5).await;
        let options = DatasetListOptions { offset: 1, limit: Some(3), ..Default::default() };
        let values: Vec<serde_json::Value> = dataset.values(options.clone()).await.unwrap();
        assert_eq!(values, [json!({ "i": 1 }), json!({ "i": 2 }), json!({ "i": 3 })]);
        let entries: Vec<(usize, serde_json::Value)> = dataset.entries(options).await.unwrap();
        assert_eq!(entries.iter().map(|(index, _)| *index).collect::<Vec<_>>(), [1, 2, 3]);
        let desc: Vec<serde_json::Value> =
            dataset.values(DatasetListOptions { desc: true, ..Default::default() }).await.unwrap();
        assert_eq!(desc.first(), Some(&json!({ "i": 4 })));
    }

    /// A descending page that reaches past the oldest item holds only what remains, and an offset
    /// past the end gives an empty page (crawlee#4301).
    #[tokio::test]
    async fn descending_pages_do_not_repeat_newer_items() {
        let (dataset, _) = numbers(5).await;
        let page = |offset, limit| DatasetListOptions { offset, limit: Some(limit), desc: true, ..Default::default() };
        let last: Vec<serde_json::Value> = dataset.values(page(3, 3)).await.unwrap();
        assert_eq!(last, [json!({ "i": 1 }), json!({ "i": 0 })]);
        let beyond: Vec<serde_json::Value> = dataset.values(page(7, 3)).await.unwrap();
        assert!(beyond.is_empty());
    }

    #[test]
    fn splits_sequences_into_their_items() {
        #[derive(Serialize)]
        struct Item {
            a: u32,
        }
        #[derive(Serialize)]
        struct Wrapper(Vec<Item>);
        let texts = |items: Vec<DatasetItem>| items.iter().map(|item| item.get().to_owned()).collect::<Vec<_>>();

        assert_eq!(texts(serialize_items(&json!({ "a": 1 })).unwrap()), [r#"{"a":1}"#]);
        assert_eq!(texts(serialize_items(&Item { a: 1 }).unwrap()), [r#"{"a":1}"#]);
        let values = [json!({ "a": 1 }), json!({ "b": [1, 2] })];
        assert_eq!(texts(serialize_items(&values[..]).unwrap()), [r#"{"a":1}"#, r#"{"b":[1,2]}"#]);
        assert_eq!(texts(serialize_items(&json!([{ "a": 1 }, { "b": 2 }])).unwrap()), [r#"{"a":1}"#, r#"{"b":2}"#]);
        assert_eq!(texts(serialize_items(&vec![Item { a: 1 }, Item { a: 2 }]).unwrap()), [r#"{"a":1}"#, r#"{"a":2}"#]);
        assert_eq!(texts(serialize_items(&(Item { a: 1 }, json!({ "b": 2 }))).unwrap()), [r#"{"a":1}"#, r#"{"b":2}"#]);
        assert_eq!(texts(serialize_items(&Some(vec![Item { a: 1 }])).unwrap()), [r#"{"a":1}"#]);
        assert_eq!(texts(serialize_items(&Wrapper(vec![Item { a: 3 }])).unwrap()), [r#"{"a":3}"#]);
        assert!(serialize_items(&Vec::<Item>::new()).unwrap().is_empty());
    }

    #[test]
    fn rejects_non_objects() {
        assert!(serialize_items(&json!(1)).is_err());
        assert!(serialize_items(&json!([{ "a": 1 }, 2])).is_err());
        assert!(serialize_items(&"text").is_err());
    }
}
