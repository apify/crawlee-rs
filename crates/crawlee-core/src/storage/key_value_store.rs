//! [`KeyValueStore`]: records addressed by key, each with a content type.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use base64::Engine;
use bytes::Bytes;
use parking_lot::Mutex;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde::de::value::{BytesDeserializer, StringDeserializer};
use serde_json::Value;

use super::backend::{
    KeyValueStoreBackend, KeyValueStoreInfo, KeyValueStoreItemData, KeyValueStoreListKeysOptions, KeyValueStoreRecord,
    StorageBackend, StorageIdentity, StorageKind, StorageRef,
};
use crate::errors::{StorageError, StorageResult};
use crate::events::{EventKind, EventManager};
use crate::recoverable_state::BoxError;
use crate::services::{CacheLink, Services};
use crate::transaction::{active_storage_transaction, reject_operation_in_transaction, with_direct_storage_access};

pub const CONTENT_TYPE_JSON: &str = "application/json; charset=utf-8";
pub const CONTENT_TYPE_TEXT: &str = "text/plain; charset=utf-8";
pub const CONTENT_TYPE_BINARY: &str = "application/octet-stream";

/// Handle to a key-value store. Cloning is cheap and clones share the storage.
#[derive(Clone)]
pub struct KeyValueStore {
    identity: Arc<StorageIdentity>,
    backend: Arc<dyn KeyValueStoreBackend>,
    cache_link: CacheLink,
    counters: Arc<KeyValueStoreCounters>,
    /// The event manager auto-saved values are saved on; the global one if unset.
    events: Option<EventManager>,
    auto_saved: Arc<AutoSavedValues>,
}

/// A record value parsed by its content type, as `KeyValueStore.getValue` returns it in JS.
#[derive(Clone, Debug, PartialEq)]
pub enum RecordValue {
    /// `application/json`, parsed.
    Json(Value),
    /// `text/*` and `application/*xml`, decoded with the charset of the content type.
    Text(String),
    /// Anything else, including records without a content type or with an unknown charset.
    Bytes(Bytes),
}

/// The values of [`KeyValueStore::get_auto_saved_value`], by key.
#[derive(Default)]
struct AutoSavedValues {
    values: Mutex<HashMap<String, AutoSaved>>,
    listening: Mutex<bool>,
}

/// The record an auto-saved value last saved, loaded or was set to, shared with its saves.
type LastSaved = Arc<Mutex<Option<Value>>>;

/// A value saved under a key of a key-value store on every `PersistState` event: what
/// [`KeyValueStore::get_auto_saved_value`] and `use_state` return. The value is shared by every
/// caller of the same key.
pub struct AutoSavedValue<T> {
    value: Mutex<T>,
}

impl<T> AutoSavedValue<T> {
    /// Locks the value for reading or changing it. Keep the guard short-lived; it blocks
    /// saving the value too.
    pub fn lock(&self) -> parking_lot::MutexGuard<'_, T> {
        self.value.lock()
    }
}

impl<T> std::fmt::Debug for AutoSavedValue<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AutoSavedValue").finish_non_exhaustive()
    }
}

/// An [`AutoSavedValue`], whatever its type.
trait AutoSave: Send + Sync {
    fn to_record(&self) -> Value;
    fn restore(&self, record: Value) -> Result<(), BoxError>;
}

impl<T: Serialize + DeserializeOwned + Send> AutoSave for AutoSavedValue<T> {
    fn to_record(&self) -> Value {
        serde_json::to_value(&*self.value.lock()).unwrap_or(Value::Null)
    }

    fn restore(&self, record: Value) -> Result<(), BoxError> {
        *self.value.lock() = serde_json::from_value(record)?;
        Ok(())
    }
}

#[derive(Clone)]
struct AutoSaved {
    value: Arc<dyn Any + Send + Sync>,
    state: Arc<dyn AutoSave>,
    /// The record as last saved, loaded or set, or the default without a record: a save writes
    /// only a record that differs.
    saved: LastSaved,
}

/// The operations a key-value store handle (and its clones) issued to the backend, counted per
/// backend call (`KeyValueStoreStats` in JS).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KeyValueStoreStats {
    /// Records read.
    pub read_count: u64,
    /// Records written.
    pub write_count: u64,
    /// Records deleted.
    pub delete_count: u64,
    /// Pages of keys listed.
    pub list_count: u64,
}

#[derive(Default)]
struct KeyValueStoreCounters {
    read: AtomicU64,
    write: AtomicU64,
    delete: AtomicU64,
    list: AtomicU64,
}

impl std::fmt::Debug for KeyValueStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyValueStore").finish_non_exhaustive()
    }
}

/// Checks the key of a write against the rules shared with the Apify platform: 1 to 256
/// characters out of `a-zA-Z0-9!-_.'()`. The message is that of JS.
pub fn validate_key(key: &str) -> StorageResult<()> {
    let valid = !key.is_empty()
        && key.len() <= 256
        && key.bytes().all(|b| b.is_ascii_alphanumeric() || b"!-_.'()".contains(&b));
    if valid {
        return Ok(());
    }
    let invalid = format!(
        "The \"key\" argument must be at most 256 characters long and only contain the following characters: \
         a-zA-Z0-9!-_.'(), got `{}`",
        received(key)
    );
    Err(StorageError::InvalidArgument(match key.is_empty() {
        true => format!("{EMPTY_KEY}\n{invalid}"),
        false => invalid,
    }))
}

const EMPTY_KEY: &str = "Too small: expected string to have >=1 characters, got `''`";

/// Checks the key of a read, which only has to be a non-empty string in JS.
fn validate_read_key(key: &str) -> StorageResult<()> {
    if key.is_empty() { Err(StorageError::InvalidArgument(EMPTY_KEY.to_owned())) } else { Ok(()) }
}

/// How `@apify/validations` writes a rejected string: `''` when empty, cut after 200 characters.
fn received(value: &str) -> String {
    const MAX: usize = 200;
    if value.is_empty() {
        return "''".to_owned();
    }
    let units: Vec<u16> = value.encode_utf16().collect();
    if units.len() <= MAX {
        return value.to_owned();
    }
    let kept = String::from_utf16_lossy(&units[..MAX]);
    format!("{kept}… ({} more characters)", units.len() - MAX)
}

/// A record value serialized for storage.
pub fn serialize_json<T: Serialize + ?Sized>(value: &T) -> StorageResult<Bytes> {
    // Pretty-printed with two spaces, like `JSON.stringify(value, null, 2)`.
    Ok(Bytes::from(crawlee_utils::js::to_json(value, true)?))
}

/// How [`KeyValueStore::set_value`] stores a value (`serializeValue` in JS): a string as
/// `text/plain`, anything else as pretty-printed JSON. `None` for a value that serializes to
/// `null` (`None`, `()`), which deletes the record, as `setValue(key, null)` does in JS.
pub fn serialize_value<T: Serialize + ?Sized>(value: &T) -> StorageResult<Option<(Bytes, &'static str)>> {
    let bytes = serialize_json(value)?;
    Ok(match bytes.first() {
        _ if bytes.as_ref() == b"null" => None,
        Some(b'"') => Some((Bytes::from(serde_json::from_slice::<String>(&bytes)?), CONTENT_TYPE_TEXT)),
        _ => Some((bytes, CONTENT_TYPE_JSON)),
    })
}

/// How a record's bytes read, by content type (`parseValue` in JS).
enum Decoded {
    Json(String),
    Text(String),
    Bytes,
}

fn is_token(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+.^_`|~-".contains(&b))
}

fn decode(value: &[u8], content_type: Option<&str>) -> Decoded {
    let Some(content_type) = content_type else {
        return Decoded::Bytes;
    };
    let mut parts = content_type.split(';');
    let essence = parts.next().unwrap_or_default().trim().to_ascii_lowercase();
    let valid = essence.split_once('/').is_some_and(|(kind, subtype)| is_token(kind) && is_token(subtype));
    let stringifiable = essence == "application/json"
        || essence.starts_with("text/")
        || (essence.starts_with("application/") && essence.ends_with("xml"));
    if !valid || !stringifiable {
        return Decoded::Bytes;
    }
    let charset = parts.find_map(|param| {
        let (name, value) = param.split_once('=')?;
        name.trim().eq_ignore_ascii_case("charset").then(|| value.trim().trim_matches('"').to_ascii_lowercase())
    });
    // The encodings of Node's `Buffer`; any other charset leaves the bytes as they are.
    let Some(text) = buffer_to_string(value, charset.as_deref().unwrap_or("utf8")) else {
        return Decoded::Bytes;
    };
    if essence == "application/json" { Decoded::Json(text) } else { Decoded::Text(text) }
}

/// `buffer.toString(encoding)` of Node, for the encodings of its `Buffer` (any case); `None` for
/// another encoding.
pub fn buffer_to_string(value: &[u8], encoding: &str) -> Option<String> {
    Some(match encoding.to_ascii_lowercase().as_str() {
        "utf8" | "utf-8" => String::from_utf8_lossy(value).into_owned(),
        "latin1" | "binary" => value.iter().map(|&b| char::from(b)).collect(),
        "ascii" => value.iter().map(|&b| char::from(b & 0x7f)).collect(),
        "utf16le" | "utf-16le" | "ucs2" | "ucs-2" => {
            let units: Vec<u16> = value.as_chunks::<2>().0.iter().map(|pair| u16::from_le_bytes(*pair)).collect();
            String::from_utf16_lossy(&units)
        }
        "base64" => base64::engine::general_purpose::STANDARD.encode(value),
        "base64url" => base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value),
        "hex" => value.iter().map(|b| format!("{b:02x}")).collect(),
        _ => return None,
    })
}

/// Parses a JSON record as JS does, with JSON5 (comments, trailing commas, single quotes, ...).
/// Strict JSON is tried first: it is faster, and it reads valid JSON the same way. Text that is
/// neither fails with the JSON error. Object keys are in JavaScript's order, as `JSON.parse`
/// leaves them.
fn parse_json<T: DeserializeOwned>(text: &str) -> Result<T, serde_json::Error> {
    crawlee_utils::js::from_json(text).or_else(|err| {
        let mut value: serde_json::Value = json5::from_str(text).map_err(|_| err)?;
        crawlee_utils::js::order_keys(&mut value);
        serde_json::from_value(value)
    })
}

/// Deserializes a record by its content type, as [`KeyValueStore::get_value`] does.
pub(crate) fn read_typed<T: DeserializeOwned>(key: &str, value: &[u8], content_type: Option<&str>) -> StorageResult<T> {
    Ok(match decode(value, content_type) {
        Decoded::Json(text) => parse_json(&text)?,
        Decoded::Text(text) => T::deserialize(StringDeserializer::<serde_json::Error>::new(text))?,
        Decoded::Bytes => match std::str::from_utf8(value).map_err(serde::de::Error::custom).and_then(crawlee_utils::js::from_json) {
            Ok(parsed) if content_type.is_none() => parsed,
            _ => T::deserialize(BytesDeserializer::<serde_json::Error>::new(value)).map_err(|_| {
                StorageError::InvalidArgument(format!(
                    "Record '{key}' has content type '{}', which is neither JSON nor text; read it with get_record_value() or get_record()",
                    content_type.unwrap_or_default()
                ))
            })?,
        },
    })
}

/// Whether a content type holds text that [`KeyValueStore::get_text`] can return.
fn is_textual(content_type: &str) -> bool {
    let essence = content_type.split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
    essence == "application/json"
        || essence.starts_with("text/")
        || (essence.starts_with("application/") && essence.ends_with("xml"))
}

impl KeyValueStore {
    /// Opens a new handle on `storage`, outside the instance cache of [`Services`];
    /// [`Services::open_key_value_store`]
    /// returns the same instance on every call.
    pub async fn open(storage: &dyn StorageBackend, id: impl Into<StorageRef>) -> StorageResult<Self> {
        let id = &id.into().resolve(storage, StorageKind::KeyValueStore).await?;
        let backend = storage.create_key_value_store_backend(id).await?;
        let info = backend.get_metadata().await?;
        Ok(KeyValueStore::from_backend(info.id, info.name, backend))
    }

    /// A handle on `backend`, the store with this `id` and `name` (`new KeyValueStore({ id,
    /// name, client })`).
    pub fn from_backend(id: impl Into<String>, name: Option<String>, backend: Arc<dyn KeyValueStoreBackend>) -> Self {
        KeyValueStore {
            identity: StorageIdentity::new(id, name),
            backend,
            cache_link: CacheLink::default(),
            counters: Arc::default(),
            events: None,
            auto_saved: Arc::default(),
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

    /// Saves the auto-saved values on the `PersistState` events of `events` instead of the global
    /// event manager's.
    pub fn with_events(mut self, events: EventManager) -> Self {
        self.events = Some(events);
        self
    }

    pub fn backend(&self) -> &Arc<dyn KeyValueStoreBackend> {
        &self.backend
    }

    pub fn same_storage(&self, other: &KeyValueStore) -> bool {
        Arc::ptr_eq(&self.backend, &other.backend)
    }

    /// Reads a record into `T`, by its content type: JSON records are parsed, text records
    /// (`text/*`, `application/*xml`) deserialize from their text, so `String` and
    /// [`serde_json::Value`] read them, and other records from their bytes. A record without a
    /// content type is read as JSON if it parses. Returns `None` if the key does not exist.
    /// [`get_record_value`](Self::get_record_value) returns the value as JS `getValue` does.
    pub async fn get_value<T: DeserializeOwned>(&self, key: &str) -> StorageResult<Option<T>> {
        let Some(record) = self.read_record(key).await? else {
            return Ok(None);
        };
        read_typed(key, &record.value, record.content_type.as_deref()).map(Some)
    }

    /// Reads a record, parsed by its content type like `getValue` in JS: JSON only for
    /// `application/json`, text for `text/*` and `application/*xml`, bytes otherwise. Returns
    /// `None` if the key does not exist.
    pub async fn get_record_value(&self, key: &str) -> StorageResult<Option<RecordValue>> {
        let Some(record) = self.read_record(key).await? else {
            return Ok(None);
        };
        Ok(Some(match decode(&record.value, record.content_type.as_deref()) {
            Decoded::Json(text) => RecordValue::Json(parse_json(&text)?),
            Decoded::Text(text) => RecordValue::Text(text),
            Decoded::Bytes => RecordValue::Bytes(record.value),
        }))
    }

    /// A value saved under `key` on every `PersistState` event, like `getAutoSavedValue()` in JS.
    /// The first call loads the record (or starts from `default`); later calls with the same key
    /// return the same value, and [`set_value`](Self::set_value) on the key updates it.
    pub async fn get_auto_saved_value<T>(
        &self,
        key: &str,
        default: impl Fn() -> T + Send + Sync + 'static,
    ) -> StorageResult<Arc<AutoSavedValue<T>>>
    where
        T: Serialize + DeserializeOwned + Send + Sync + 'static,
    {
        if let Some(saved) = self.auto_saved_value(key) {
            return Self::downcast(key, saved);
        }
        // Auto-saved values are not transactional: a value a transaction wrote, kept here, would
        // outlive its rollback.
        let loaded: Option<T> = with_direct_storage_access(self.get_value(key)).await?;
        let state = Arc::new(AutoSavedValue { value: Mutex::new(loaded.unwrap_or_else(default)) });
        // Loaded, or the default a missing record restores to: either is saved already.
        let record = Arc::new(Mutex::new(Some(state.to_record())));
        let saved = {
            let mut values = self.auto_saved.values.lock();
            // Another call may have loaded it meanwhile; its value is the one saved.
            values
                .entry(key.to_owned())
                .or_insert_with(|| AutoSaved { value: state.clone(), state, saved: record })
                .clone()
        };
        self.ensure_auto_saving();
        Self::downcast(key, saved)
    }

    fn auto_saved_value(&self, key: &str) -> Option<AutoSaved> {
        self.auto_saved.values.lock().get(key).cloned()
    }

    fn downcast<T: Send + Sync + 'static>(key: &str, saved: AutoSaved) -> StorageResult<Arc<AutoSavedValue<T>>> {
        saved.value.downcast::<AutoSavedValue<T>>().map_err(|_| {
            StorageError::InvalidArgument(format!("the value saved under '{key}' is used with another type"))
        })
    }

    /// Starts saving the auto-saved values on `PersistState` events, once per store.
    fn ensure_auto_saving(&self) {
        let mut listening = self.auto_saved.listening.lock();
        if *listening {
            return;
        }
        *listening = true;
        let events = self.events.clone().unwrap_or_else(|| Services::global().events.clone());
        let store = self.clone();
        events.on(EventKind::PersistState, move |_| {
            let store = store.clone();
            async move { store.save_auto_saved_values().await }
        });
    }

    async fn save_auto_saved_values(&self) {
        let records: Vec<(String, Value, LastSaved)> = self
            .auto_saved
            .values
            .lock()
            .iter()
            .map(|(key, saved)| (key.clone(), saved.state.to_record(), saved.saved.clone()))
            .filter(|(_, record, saved)| saved.lock().as_ref() != Some(record))
            .collect();
        for (key, record, saved) in records {
            // Through `setValue` in JS, which rejects an invalid key on every save.
            let written = match validate_key(&key).and_then(|()| serialize_json(&record)) {
                Ok(value) => {
                    self.write_record(KeyValueStoreRecord {
                        key: key.clone(),
                        value,
                        content_type: Some(CONTENT_TYPE_JSON.to_owned()),
                    })
                    .await
                }
                Err(err) => Err(err),
            };
            match written {
                Ok(()) => *saved.lock() = Some(record),
                Err(err) => tracing::warn!("Failed to persist the state value to {key}: {err}"),
            }
        }
    }

    /// Points the auto-saved value of `key`, if any, at a JSON value being written. Until the
    /// write succeeds ([`mark_auto_saved`](Self::mark_auto_saved)), and for any other write
    /// (`value` gives `None`), the next save writes the value again, as JS writes it on every
    /// `persistState`. A deletion empties it (`{}`).
    pub(crate) fn update_auto_saved(
        &self,
        key: &str,
        value: impl FnOnce() -> Option<Value>,
    ) -> Option<(LastSaved, Value)> {
        let saved = self.auto_saved_value(key)?;
        *saved.saved.lock() = None;
        match saved.state.restore(value()?) {
            Ok(()) => Some((saved.saved.clone(), saved.state.to_record())),
            Err(err) => {
                tracing::warn!("The value written to {key} does not fit its auto-saved value: {err}");
                None
            }
        }
    }

    /// Records that the write [`update_auto_saved`](Self::update_auto_saved) prepared succeeded.
    pub(crate) fn mark_auto_saved(written: Option<(LastSaved, Value)>) {
        if let Some((saved, record)) = written {
            *saved.lock() = Some(record);
        }
    }

    /// Reads a textual record (`text/*`, JSON or XML) as a string.
    pub async fn get_text(&self, key: &str) -> StorageResult<Option<String>> {
        let Some(record) = self.read_record(key).await? else {
            return Ok(None);
        };
        if let Some(content_type) = &record.content_type
            && !is_textual(content_type)
        {
            return Err(StorageError::InvalidArgument(format!(
                "Record '{key}' has content type '{content_type}', which is not text"
            )));
        }
        String::from_utf8(record.value.to_vec())
            .map(Some)
            .map_err(|_| StorageError::InvalidArgument(format!("Record '{key}' is not valid UTF-8")))
    }

    /// Reads the raw record.
    pub async fn get_record(&self, key: &str) -> StorageResult<Option<KeyValueStoreRecord>> {
        self.read_record(key).await
    }

    /// Reads a record, seeing the writes of the current task's storage transaction first.
    async fn read_record(&self, key: &str) -> StorageResult<Option<KeyValueStoreRecord>> {
        validate_read_key(key)?;
        if let Some(buffered) =
            active_storage_transaction().and_then(|transaction| transaction.buffered_write(self, key))
        {
            return Ok(buffered.map(|(value, content_type)| KeyValueStoreRecord {
                key: key.to_owned(),
                value,
                content_type: Some(content_type),
            }));
        }
        self.counters.read.fetch_add(1, Ordering::Relaxed);
        self.backend.get_value(key).await
    }

    /// Writes a record that was already validated and serialized.
    pub(crate) async fn write_record(&self, record: KeyValueStoreRecord) -> StorageResult<()> {
        self.counters.write.fetch_add(1, Ordering::Relaxed);
        self.backend.set_value(record).await
    }

    /// Deletes a record whose key was already validated.
    pub(crate) async fn delete_record(&self, key: &str) -> StorageResult<()> {
        // As `setValue(null)` in JS, which empties the cached object: the next save writes `{}`.
        self.update_auto_saved(key, || Some(Value::Object(serde_json::Map::new())));
        self.counters.delete.fetch_add(1, Ordering::Relaxed);
        self.backend.delete_value(key).await
    }

    pub fn stats(&self) -> KeyValueStoreStats {
        KeyValueStoreStats {
            read_count: self.counters.read.load(Ordering::Relaxed),
            write_count: self.counters.write.load(Ordering::Relaxed),
            delete_count: self.counters.delete.load(Ordering::Relaxed),
            list_count: self.counters.list.load(Ordering::Relaxed),
        }
    }

    /// Stores `value` as JS does: a string as `text/plain; charset=utf-8`, anything else as
    /// pretty-printed JSON. A value that serializes to `null` (`None`, `()`) deletes the record.
    ///
    /// Bytes (`Vec<u8>`, `&[u8]`) serialize as a JSON array, since serde can't tell them from
    /// other sequences; store them with [`set_bytes`](Self::set_bytes).
    ///
    /// Within a storage transaction, the write is journaled and made when it commits, and reads in
    /// the transaction see it.
    pub async fn set_value<T: Serialize + ?Sized>(&self, key: &str, value: &T) -> StorageResult<()> {
        let transaction = active_storage_transaction();
        validate_key(key)?;
        let serialized = serialize_value(value)?;
        if let Some(transaction) = transaction {
            let value = serialized.map(|(bytes, content_type)| (bytes, content_type.to_owned()));
            return transaction.record_key_value_write(self, key, value);
        }
        let Some((bytes, content_type)) = serialized else {
            return self.delete_record(key).await;
        };
        let written = self.update_auto_saved(key, || serde_json::to_value(value).ok());
        self.write_record(KeyValueStoreRecord {
            key: key.to_owned(),
            value: bytes,
            content_type: Some(content_type.to_owned()),
        })
        .await?;
        Self::mark_auto_saved(written);
        Ok(())
    }

    pub async fn set_text(&self, key: &str, text: impl Into<String>) -> StorageResult<()> {
        self.set_bytes(key, Bytes::from(text.into()), Some(CONTENT_TYPE_TEXT)).await
    }

    /// Stores raw bytes; the content type defaults to `application/octet-stream`. Within a storage
    /// transaction, as [`set_value`](Self::set_value).
    pub async fn set_bytes(&self, key: &str, value: Bytes, content_type: Option<&str>) -> StorageResult<()> {
        let transaction = active_storage_transaction();
        validate_key(key)?;
        let content_type = content_type.unwrap_or(CONTENT_TYPE_BINARY).to_owned();
        if content_type.is_empty() {
            return Err(StorageError::InvalidArgument("The content type of a record must not be empty".into()));
        }
        if let Some(transaction) = transaction {
            return transaction.record_key_value_write(self, key, Some((value, content_type)));
        }
        // Raw bytes don't change an auto-saved value, which is written again at the next save.
        self.update_auto_saved(key, || None);
        self.write_record(KeyValueStoreRecord { key: key.to_owned(), value, content_type: Some(content_type) }).await
    }

    /// Deletes a record. Within a storage transaction, as [`set_value`](Self::set_value).
    pub async fn delete_value(&self, key: &str) -> StorageResult<()> {
        let transaction = active_storage_transaction();
        validate_key(key)?;
        if let Some(transaction) = transaction {
            return transaction.record_key_value_write(self, key, None);
        }
        self.delete_record(key).await
    }

    /// Whether the record exists, seeing the writes of the current task's storage transaction.
    pub async fn record_exists(&self, key: &str) -> StorageResult<bool> {
        validate_read_key(key)?;
        if let Some(buffered) =
            active_storage_transaction().and_then(|transaction| transaction.buffered_write(self, key))
        {
            return Ok(buffered.is_some());
        }
        self.backend.record_exists(key).await
    }

    pub async fn get_public_url(&self, key: &str) -> StorageResult<Option<String>> {
        self.backend.get_public_url(key).await
    }

    /// Every key starting with `prefix` (all keys for `None`), in key order (`keys()` in JS).
    pub async fn keys(&self, prefix: Option<&str>) -> StorageResult<Vec<String>> {
        Ok(self.list_all_keys(prefix).await?.into_iter().map(|item| item.key).collect())
    }

    /// Every key starting with `prefix`, with the size of its record, following the backend's
    /// pagination cursor. Within a storage transaction, the keys it wrote come first, in key
    /// order, and the keys it wrote or deleted are left out of the stored ones.
    async fn list_all_keys(&self, prefix: Option<&str>) -> StorageResult<Vec<KeyValueStoreItemData>> {
        let mut out = Vec::new();
        let buffered = active_storage_transaction().map(|transaction| transaction.buffered_writes(self));
        let shadowed: std::collections::HashSet<String> =
            buffered.iter().flat_map(|writes| writes.keys().cloned()).collect();
        if let Some(writes) = buffered {
            let mut written: Vec<KeyValueStoreItemData> = writes
                .into_iter()
                .filter(|(key, _)| prefix.is_none_or(|prefix| key.starts_with(prefix)))
                .filter_map(|(key, value)| {
                    let (value, content_type) = value?;
                    Some(KeyValueStoreItemData { key, size: value.len(), content_type })
                })
                .collect();
            written.sort_by(|a, b| a.key.cmp(&b.key));
            out.extend(written);
        }
        let mut cursor = None;
        loop {
            self.counters.list.fetch_add(1, Ordering::Relaxed);
            let page = self
                .backend
                .list_keys(KeyValueStoreListKeysOptions {
                    prefix: prefix.map(str::to_owned),
                    exclusive_start_key: cursor.take(),
                    limit: Some(1000),
                })
                .await?;
            out.extend(page.items.into_iter().filter(|item| !shadowed.contains(&item.key)));
            if !page.is_truncated {
                return Ok(out);
            }
            cursor = page.next_exclusive_start_key;
            if cursor.is_none() {
                return Ok(out);
            }
        }
    }

    /// The values of the keys starting with `prefix` (all keys for `None`), in key order, each
    /// read as [`get_value`](Self::get_value) reads it (`values()` in JS).
    pub async fn values<T: DeserializeOwned>(&self, prefix: Option<&str>) -> StorageResult<Vec<T>> {
        Ok(self.entries(prefix).await?.into_iter().map(|(_, value)| value).collect())
    }

    /// The keys starting with `prefix` and their values, as [`values`](Self::values) reads them
    /// (`entries()` in JS).
    pub async fn entries<T: DeserializeOwned>(&self, prefix: Option<&str>) -> StorageResult<Vec<(String, T)>> {
        let mut entries = Vec::new();
        for key in self.keys(prefix).await? {
            // A record deleted since the keys were listed is left out.
            if let Some(value) = self.get_value(&key).await? {
                entries.push((key, value));
            }
        }
        Ok(entries)
    }

    /// Calls `f` with each key starting with `prefix`, its index and the size of its record
    /// (`forEachKey()` in JS).
    pub async fn for_each_key<F, Fut, E>(&self, prefix: Option<&str>, mut f: F) -> Result<(), E>
    where
        F: FnMut(String, usize, usize) -> Fut,
        Fut: std::future::Future<Output = Result<(), E>>,
        E: From<StorageError>,
    {
        for (index, item) in self.list_all_keys(prefix).await?.into_iter().enumerate() {
            f(item.key, index, item.size).await?;
        }
        Ok(())
    }

    pub async fn get_info(&self) -> StorageResult<KeyValueStoreInfo> {
        self.backend.get_metadata().await
    }

    /// Removes every record, and forgets the auto-saved values. Fails within a storage
    /// transaction.
    pub async fn purge(&self) -> StorageResult<()> {
        reject_operation_in_transaction("KeyValueStore::purge()", None)?;
        self.backend.purge().await?;
        self.auto_saved.values.lock().clear();
        Ok(())
    }

    /// Forgets the auto-saved values of this store without saving them (`clearCache`). Fails
    /// within a storage transaction.
    pub fn clear_cache(&self) -> StorageResult<()> {
        reject_operation_in_transaction("KeyValueStore::clear_cache()", None)?;
        self.auto_saved.values.lock().clear();
        Ok(())
    }

    /// Removes the store. Fails within a storage transaction.
    pub async fn drop_storage(self) -> StorageResult<()> {
        reject_operation_in_transaction("KeyValueStore::drop_storage()", None)?;
        self.backend.drop_storage().await?;
        self.cache_link.evict(Arc::as_ptr(&self.backend) as *const ());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_rejected_with_the_messages_of_js() {
        let message = |key: &str| match validate_key(key).unwrap_err() {
            StorageError::InvalidArgument(message) => message,
            other => panic!("{other}"),
        };
        let rules = "The \"key\" argument must be at most 256 characters long and only contain the following \
                     characters: a-zA-Z0-9!-_.'()";
        assert_eq!(message("bad key"), format!("{rules}, got `bad key`"));
        assert_eq!(message(&"x".repeat(300)), format!("{rules}, got `{}… (100 more characters)`", "x".repeat(200)));
        assert_eq!(
            message(""),
            format!("Too small: expected string to have >=1 characters, got `''`\n{rules}, got `''`")
        );
        assert!(validate_read_key("").is_err() && validate_read_key("any key").is_ok());
    }
    use crate::storage::backend::StorageIdentifier;

    #[tokio::test]
    async fn values_entries_and_for_each_key_as_in_js() {
        let storage = MemoryStorageBackend::new();
        let store = KeyValueStore::open(&storage, &StorageIdentifier::Default).await.unwrap();
        store.set_value("a", &json!({ "n": 1 })).await.unwrap();
        store.set_text("b", "two").await.unwrap();

        assert_eq!(store.values::<Value>(None).await.unwrap(), [json!({ "n": 1 }), json!("two")]);
        assert_eq!(store.entries::<Value>(Some("b")).await.unwrap(), [("b".to_owned(), json!("two"))], "with a prefix");
        let mut seen = Vec::new();
        store
            .for_each_key(None, |key, index, size| {
                seen.push((key, index, size > 0));
                async { Ok::<_, StorageError>(()) }
            })
            .await
            .unwrap();
        assert_eq!(seen, [("a".to_owned(), 0, true), ("b".to_owned(), 1, true)]);
    }
    use crate::storage::memory::MemoryStorageBackend;
    use serde_json::json;

    #[tokio::test]
    async fn json_text_and_bytes() {
        let storage = MemoryStorageBackend::new();
        let store = KeyValueStore::open(&storage, &StorageIdentifier::Default).await.unwrap();

        store.set_value("STATE", &json!({ "count": 2 })).await.unwrap();
        assert_eq!(store.get_value::<serde_json::Value>("STATE").await.unwrap(), Some(json!({ "count": 2 })));
        let record = store.get_record("STATE").await.unwrap().unwrap();
        assert_eq!(&record.value[..], b"{\n  \"count\": 2\n}");
        assert_eq!(record.content_type.as_deref(), Some(CONTENT_TYPE_JSON));

        store.set_text("note", "hello").await.unwrap();
        assert_eq!(store.get_text("note").await.unwrap().as_deref(), Some("hello"));

        store.set_bytes("blob", Bytes::from_static(&[0, 1, 2]), None).await.unwrap();
        assert!(store.get_text("blob").await.is_err());

        let keys: Vec<String> = store.keys(None).await.unwrap();
        assert_eq!(keys, ["STATE", "blob", "note"]);

        assert!(store.set_value("bad key", &1).await.is_err());
        store.delete_value("note").await.unwrap();
        assert!(!store.record_exists("note").await.unwrap());
    }

    /// `set_value` infers the content type as `setValue` does in JS: a string is text, and `null`
    /// deletes the record.
    #[tokio::test]
    async fn set_value_strings_and_null() {
        let storage = MemoryStorageBackend::new();
        let store = KeyValueStore::open(&storage, &StorageIdentifier::Default).await.unwrap();

        store.set_value("text", "a \"quoted\" line").await.unwrap();
        let record = store.get_record("text").await.unwrap().unwrap();
        assert_eq!(&record.value[..], b"a \"quoted\" line");
        assert_eq!(record.content_type.as_deref(), Some(CONTENT_TYPE_TEXT));
        assert_eq!(store.get_value::<String>("text").await.unwrap().as_deref(), Some("a \"quoted\" line"));

        store.set_value("text", &None::<u32>).await.unwrap();
        assert!(!store.record_exists("text").await.unwrap());
        // Deleting a missing record is not an error.
        store.set_value("missing", &()).await.unwrap();

        store.set_value("list", &["a"]).await.unwrap();
        let record = store.get_record("list").await.unwrap().unwrap();
        assert_eq!(record.content_type.as_deref(), Some(CONTENT_TYPE_JSON));
    }

    #[tokio::test]
    async fn counts_backend_calls() {
        let storage = MemoryStorageBackend::new();
        let store = KeyValueStore::open(&storage, &StorageIdentifier::Default).await.unwrap();
        store.set_value("a", &1).await.unwrap();
        store.set_text("b", "x").await.unwrap();
        store.get_value::<i32>("a").await.unwrap();
        store.get_record("b").await.unwrap();
        store.delete_value("a").await.unwrap();
        store.keys(None).await.unwrap();
        store.record_exists("b").await.unwrap();
        assert_eq!(store.stats(), KeyValueStoreStats { read_count: 2, write_count: 2, delete_count: 1, list_count: 1 });
    }
    #[tokio::test]
    async fn values_are_parsed_by_content_type() {
        let storage = MemoryStorageBackend::new();
        let store = KeyValueStore::open(&storage, &StorageIdentifier::Default).await.unwrap();
        store.set_value("json", &json!({ "a": 1 })).await.unwrap();
        store.set_text("text", "hello").await.unwrap();
        store.set_bytes("xml", Bytes::from_static(b"<a/>"), Some("application/rss+xml")).await.unwrap();
        store.set_bytes("png", Bytes::from_static(&[1, 2]), Some("image/png")).await.unwrap();
        store.set_bytes("latin1", Bytes::from_static(&[0xe9]), Some("text/plain; charset=latin1")).await.unwrap();
        store.set_bytes("koi8", Bytes::from_static(b"x"), Some("text/plain; charset=koi8-r")).await.unwrap();
        store.set_bytes("json-text", Bytes::from_static(b"{}"), Some("application/jsonl")).await.unwrap();

        let value = |key: &'static str| {
            let store = store.clone();
            async move { store.get_record_value(key).await.unwrap().unwrap() }
        };
        assert_eq!(value("json").await, RecordValue::Json(json!({ "a": 1 })));
        assert_eq!(value("text").await, RecordValue::Text("hello".into()));
        assert_eq!(value("xml").await, RecordValue::Text("<a/>".into()));
        assert_eq!(value("png").await, RecordValue::Bytes(Bytes::from_static(&[1, 2])));
        assert_eq!(value("latin1").await, RecordValue::Text("\u{e9}".into()));
        assert_eq!(value("koi8").await, RecordValue::Bytes(Bytes::from_static(b"x")));
        assert_eq!(value("json-text").await, RecordValue::Bytes(Bytes::from_static(b"{}")));
        assert!(store.get_record_value("missing").await.unwrap().is_none());

        // The typed getter follows the content type too.
        assert_eq!(store.get_value::<String>("text").await.unwrap().as_deref(), Some("hello"));
        assert_eq!(store.get_value::<serde_json::Value>("text").await.unwrap(), Some(json!("hello")));
        assert!(store.get_value::<serde_json::Value>("png").await.is_err());
    }

    #[tokio::test]
    async fn json_records_are_parsed_as_json5_as_in_js() {
        let storage = MemoryStorageBackend::new();
        let store = KeyValueStore::open(&storage, &StorageIdentifier::Default).await.unwrap();
        let json5 = Bytes::from_static(b"{\n  // a comment\n  a: 1, b: 'two',\n}");
        store.set_bytes("json5", json5, Some("application/json")).await.unwrap();

        assert_eq!(
            store.get_record_value("json5").await.unwrap(),
            Some(RecordValue::Json(json!({ "a": 1, "b": "two" })))
        );
        assert_eq!(store.get_value::<serde_json::Value>("json5").await.unwrap(), Some(json!({ "a": 1, "b": "two" })));

        // Valid JSON is read strictly, U+2028 and U+2029 included; hand-written JSON5 may start
        // with a byte order mark (#4537).
        let text = "line\u{2028}paragraph\u{2029}end";
        store
            .set_bytes("strict", serde_json::to_vec(&json!({ "text": text })).unwrap().into(), Some("application/json"))
            .await
            .unwrap();
        assert_eq!(store.get_value::<serde_json::Value>("strict").await.unwrap(), Some(json!({ "text": text })));
        let bom = Bytes::from("\u{FEFF}{\n  // comment\n  foo: \"bar\",\n}");
        store.set_bytes("bom", bom, Some("application/json")).await.unwrap();
        assert_eq!(store.get_value::<serde_json::Value>("bom").await.unwrap(), Some(json!({ "foo": "bar" })));

        // What is neither JSON nor JSON5 still fails, with the JSON error.
        store.set_bytes("broken", Bytes::from_static(b"{ a: "), Some("application/json")).await.unwrap();
        assert!(matches!(store.get_value::<serde_json::Value>("broken").await, Err(StorageError::Serialization(_))));
    }

    /// The writes of the auto-saved values of `services`'s default store, by key.
    async fn persist_and_read(services: &crate::Services, store: &KeyValueStore) -> Vec<String> {
        let before = store.stats();
        services.events.emit(crate::Event::PersistState { is_migrating: false });
        services.events.wait_for_all_listeners_to_complete().await;
        let written = store.stats().write_count - before.write_count;
        (0..written).map(|_| "write".to_owned()).collect()
    }

    #[tokio::test]
    async fn auto_saved_values_are_written_only_when_they_change() {
        let services = crate::Services::in_memory();
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        store.set_value("LOADED", &json!({ "n": 1 })).await.unwrap();

        // A default never changed and a loaded value never changed: nothing to write.
        let fresh = store.get_auto_saved_value("FRESH", || json!({ "n": 0 })).await.unwrap();
        let loaded = store.get_auto_saved_value("LOADED", || json!({})).await.unwrap();
        assert!(persist_and_read(&services, &store).await.is_empty());
        assert!(store.get_value::<serde_json::Value>("FRESH").await.unwrap().is_none());

        // A change is written once.
        fresh.lock()["n"] = json!(2);
        assert_eq!(persist_and_read(&services, &store).await.len(), 1);
        assert!(persist_and_read(&services, &store).await.is_empty());
        assert_eq!(store.get_value::<serde_json::Value>("FRESH").await.unwrap(), Some(json!({ "n": 2 })));

        // A value set on the key is the one saved: not written again unchanged.
        store.set_value("LOADED", &json!({ "n": 3 })).await.unwrap();
        assert_eq!(*loaded.lock(), json!({ "n": 3 }));
        assert!(persist_and_read(&services, &store).await.is_empty());
    }

    /// As JS writes auto-saved values on every `persistState`, a record deleted or overwritten
    /// with other data is written again at the next save. A deletion empties the value first, as
    /// `setValue(key, null)` empties the cached object in JS.
    #[tokio::test]
    async fn an_auto_saved_record_deleted_or_overwritten_is_saved_again() {
        let services = crate::Services::in_memory();
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        let other = store.get_auto_saved_value("OTHER", || json!({ "count": 1 })).await.unwrap();
        let value = store.get_auto_saved_value("STATE", || json!({ "OTHER": true })).await.unwrap();
        let persist = || async {
            services.events.emit(crate::Event::PersistState { is_migrating: false });
            services.events.wait_for_all_listeners_to_complete().await;
        };
        let store = &store;
        let stored = |key: &'static str| async move { store.get_value::<serde_json::Value>(key).await.unwrap() };

        store.delete_value("STATE").await.unwrap();
        assert_eq!(*value.lock(), json!({}), "emptied");
        assert_eq!(stored("STATE").await, None);
        other.lock()["count"] = json!(2);
        persist().await;
        assert_eq!(stored("STATE").await, Some(json!({})), "written again");
        assert_eq!(stored("OTHER").await, Some(json!({ "count": 2 })), "other values are left alone");

        value.lock()["n"] = json!(1);
        persist().await;
        store.set_text("STATE", "other").await.unwrap();
        persist().await;
        assert_eq!(stored("STATE").await, Some(json!({ "n": 1 })));
        assert_eq!(*value.lock(), json!({ "n": 1 }), "the value is unchanged");
    }

    /// As JS saves auto-saved values through `setValue`, one with an invalid key is never
    /// written.
    #[tokio::test]
    async fn an_auto_saved_value_with_an_invalid_key_is_not_written() {
        let services = crate::Services::in_memory();
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        let value = store.get_auto_saved_value("my state", || json!({ "n": 0 })).await.unwrap();
        value.lock()["n"] = json!(1);
        assert!(persist_and_read(&services, &store).await.is_empty());
        assert!(store.backend.get_value("my state").await.unwrap().is_none());
    }

    /// A typed value that can't be empty keeps its value when its record is deleted.
    #[tokio::test]
    async fn an_auto_saved_value_that_cannot_be_emptied_is_kept() {
        #[derive(Serialize, serde::Deserialize, Clone, PartialEq, Debug)]
        struct Count {
            n: u32,
        }
        let services = crate::Services::in_memory();
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        let value = store.get_auto_saved_value("STATE", || Count { n: 1 }).await.unwrap();
        store.delete_value("STATE").await.unwrap();
        assert_eq!(*value.lock(), Count { n: 1 });
        services.events.emit(crate::Event::PersistState { is_migrating: false });
        services.events.wait_for_all_listeners_to_complete().await;
        assert_eq!(store.get_value::<serde_json::Value>("STATE").await.unwrap(), Some(json!({ "n": 1 })));
    }

    #[tokio::test]
    async fn auto_saved_values_are_saved_on_persist_state() {
        let services = crate::Services::in_memory();
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        store.set_value("SAVED", &json!({ "n": 1 })).await.unwrap();

        let value = store.get_auto_saved_value("STATE", || json!({ "n": 0 })).await.unwrap();
        assert_eq!(*value.lock(), json!({ "n": 0 }));
        let same = store.get_auto_saved_value("STATE", || json!({ "n": 9 })).await.unwrap();
        assert!(Arc::ptr_eq(&value, &same));
        let saved = store.get_auto_saved_value("SAVED", || json!({})).await.unwrap();
        assert_eq!(*saved.lock(), json!({ "n": 1 }));

        value.lock()["n"] = json!(5);
        services.events.emit(crate::Event::PersistState { is_migrating: false });
        services.events.wait_for_all_listeners_to_complete().await;
        assert_eq!(store.get_value::<serde_json::Value>("STATE").await.unwrap(), Some(json!({ "n": 5 })));

        // Setting the key updates the auto-saved value.
        store.set_value("STATE", &json!({ "n": 7 })).await.unwrap();
        assert_eq!(*value.lock(), json!({ "n": 7 }));

        // The services' auto-saved values are the default store's.
        let through_services = services.auto_saved_value("STATE", || json!({})).await.unwrap();
        assert!(Arc::ptr_eq(&value, &through_services));

        store.purge().await.unwrap();
        assert!(store.get_value::<serde_json::Value>("STATE").await.unwrap().is_none());
        let fresh = store.get_auto_saved_value("STATE", || json!({ "n": 0 })).await.unwrap();
        assert!(!Arc::ptr_eq(&value, &fresh));
    }
}
