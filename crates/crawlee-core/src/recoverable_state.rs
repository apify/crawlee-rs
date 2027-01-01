//! [`RecoverableState`]: state that survives a restart or a migration, saved to a key-value store
//! on every [`Event::PersistState`](crate::events::Event::PersistState). It is the counterpart
//! of `RecoverableState` in Crawlee for JS, with the same options
//! ([`RecoverableStateOptions`]).
//!
//! Unlike in JS, a record equal to the one last saved (or restored) is not written again.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use parking_lot::{MappedMutexGuard, Mutex, MutexGuard};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::OnceCell;

use crate::errors::{StateValidationError, StorageError, StorageResult};
use crate::events::{EventKind, ListenerId};
use crate::services::Services;
use crate::storage::backend::StorageIdentifier;
use crate::storage::key_value_store::KeyValueStore;
use crate::storage::ordered_names::{OrderedOwner, claim_ordered_name};
use crate::transaction::with_direct_storage_access;

/// Why a state could not be converted.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The time limit of one load or save of the state, by default (`persistenceTimeoutMillis`).
const PERSISTENCE_TIMEOUT: Duration = Duration::from_secs(60);

/// A conversion's result, possibly computed asynchronously (`Awaitable` in JS).
pub type Conversion<V> = BoxFuture<'static, Result<V, BoxError>>;

/// Converts the state to the JSON record that is saved (`serialize`). It reads the state while it
/// is locked, so the future it returns must not borrow it: work that awaits goes in the future.
pub type StateSerializer<T> = Arc<dyn Fn(&T) -> Conversion<Value> + Send + Sync>;
/// Converts a saved JSON record back to the state, and validates it (`deserialize`). An error
/// fails [`RecoverableState::initialize`] with a [`StateValidationError`].
pub type StateDeserializer<T> = Arc<dyn Fn(Value) -> Conversion<T> + Send + Sync>;

/// Converts the state to the bytes of a record that is not JSON (see [`StateSerializer`]).
pub type StateBytesSerializer<T> = Arc<dyn Fn(&T) -> Conversion<Bytes> + Send + Sync>;
/// Converts the bytes of a saved record that is not JSON back to the state.
pub type StateBytesDeserializer<T> = Arc<dyn Fn(Bytes) -> Conversion<T> + Send + Sync>;

fn ready<V: Send + 'static>(result: Result<V, BoxError>) -> Conversion<V> {
    Box::pin(std::future::ready(result))
}

/// The conversions of a state saved as a record that is not JSON (`contentType` with `serialize`
/// and `deserialize`, which it requires): for state too large to be serialized as one JSON value,
/// or kept in another format.
pub struct StateBytesCodec<T> {
    pub content_type: String,
    pub serialize: StateBytesSerializer<T>,
    pub deserialize: StateBytesDeserializer<T>,
}

impl<T> Clone for StateBytesCodec<T> {
    fn clone(&self) -> Self {
        StateBytesCodec {
            content_type: self.content_type.clone(),
            serialize: self.serialize.clone(),
            deserialize: self.deserialize.clone(),
        }
    }
}

/// Options of a [`RecoverableState`] (`RecoverableStateOptions` in JS).
pub struct RecoverableStateOptions<T> {
    /// The key the state is saved under (`persistStateKey`).
    pub persist_state_key: String,
    /// Whether the state is saved and restored at all (`persistenceEnabled`, default `false`).
    pub persistence_enabled: bool,
    /// The store to save into (`keyValueStore`); the default store of the services when `None`.
    pub key_value_store: Option<KeyValueStore>,
    /// The time limit of one load or save (`persistenceTimeoutMillis`, 60 s).
    pub persistence_timeout: Duration,
    /// The state without a saved record, and the one [`reset`](RecoverableState::reset) restores
    /// (`defaultState`).
    pub default_state: Arc<dyn Fn() -> T + Send + Sync>,
    /// The record of the state (`serialize`); its serde JSON when `None`.
    pub serialize: Option<StateSerializer<T>>,
    /// The state of a record (`deserialize`); serde from the JSON when `None`.
    pub deserialize: Option<StateDeserializer<T>>,
    /// Saves the state as a record of this content type, with its own conversions, instead of
    /// JSON (`contentType`).
    pub content_type: Option<StateBytesCodec<T>>,
    /// The owner of a [`persist_state_key`](Self::persist_state_key) that comes from a creation
    /// order (`orderedKeyOwner`). The key is claimed for it before the record is first loaded, so
    /// that it is never read or written by another owner after a restart.
    pub ordered_key_owner: Option<OrderedOwner>,
}

impl<T> Clone for RecoverableStateOptions<T> {
    fn clone(&self) -> Self {
        RecoverableStateOptions {
            persist_state_key: self.persist_state_key.clone(),
            persistence_enabled: self.persistence_enabled,
            key_value_store: self.key_value_store.clone(),
            persistence_timeout: self.persistence_timeout,
            default_state: self.default_state.clone(),
            serialize: self.serialize.clone(),
            deserialize: self.deserialize.clone(),
            content_type: self.content_type.clone(),
            ordered_key_owner: self.ordered_key_owner.clone(),
        }
    }
}

impl<T> RecoverableStateOptions<T> {
    /// Options with the defaults of JS: persistence off, the default store, JSON records.
    pub fn new(persist_state_key: impl Into<String>, default_state: impl Fn() -> T + Send + Sync + 'static) -> Self {
        RecoverableStateOptions {
            persist_state_key: persist_state_key.into(),
            persistence_enabled: false,
            key_value_store: None,
            persistence_timeout: PERSISTENCE_TIMEOUT,
            default_state: Arc::new(default_state),
            serialize: None,
            deserialize: None,
            content_type: None,
            ordered_key_owner: None,
        }
    }

    /// See [`persistence_enabled`](Self::persistence_enabled).
    pub fn persistence_enabled(mut self, enabled: bool) -> Self {
        self.persistence_enabled = enabled;
        self
    }

    /// See [`key_value_store`](Self::key_value_store).
    pub fn key_value_store(mut self, store: KeyValueStore) -> Self {
        self.key_value_store = Some(store);
        self
    }

    /// See [`persistence_timeout`](Self::persistence_timeout).
    pub fn persistence_timeout(mut self, timeout: Duration) -> Self {
        self.persistence_timeout = timeout;
        self
    }

    /// See [`ordered_key_owner`](Self::ordered_key_owner).
    pub fn ordered_key_owner(mut self, owner: Option<OrderedOwner>) -> Self {
        self.ordered_key_owner = owner;
        self
    }

    /// See [`serialize`](Self::serialize).
    pub fn serialize(self, serialize: impl Fn(&T) -> Result<Value, BoxError> + Send + Sync + 'static) -> Self {
        self.serialize_async(move |state| ready(serialize(state)))
    }

    /// An asynchronous [`serialize`](Self::serialize): it reads the state, and returns a future
    /// that doesn't borrow it.
    pub fn serialize_async(mut self, serialize: impl Fn(&T) -> Conversion<Value> + Send + Sync + 'static) -> Self {
        self.serialize = Some(Arc::new(serialize));
        self
    }

    /// See [`deserialize`](Self::deserialize).
    pub fn deserialize(self, deserialize: impl Fn(Value) -> Result<T, BoxError> + Send + Sync + 'static) -> Self
    where
        T: Send + 'static,
    {
        self.deserialize_async(move |record| ready(deserialize(record)))
    }

    /// An asynchronous [`deserialize`](Self::deserialize).
    pub fn deserialize_async(mut self, deserialize: impl Fn(Value) -> Conversion<T> + Send + Sync + 'static) -> Self {
        self.deserialize = Some(Arc::new(deserialize));
        self
    }

    /// See [`content_type`](Self::content_type).
    pub fn content_type(
        self,
        content_type: impl Into<String>,
        serialize: impl Fn(&T) -> Result<Bytes, BoxError> + Send + Sync + 'static,
        deserialize: impl Fn(Bytes) -> Result<T, BoxError> + Send + Sync + 'static,
    ) -> Self
    where
        T: Send + 'static,
    {
        self.content_type_async(
            content_type,
            move |state| ready(serialize(state)),
            move |bytes| ready(deserialize(bytes)),
        )
    }

    /// [`content_type`](Self::content_type) with asynchronous conversions.
    pub fn content_type_async(
        mut self,
        content_type: impl Into<String>,
        serialize: impl Fn(&T) -> Conversion<Bytes> + Send + Sync + 'static,
        deserialize: impl Fn(Bytes) -> Conversion<T> + Send + Sync + 'static,
    ) -> Self {
        self.content_type = Some(StateBytesCodec {
            content_type: content_type.into(),
            serialize: Arc::new(serialize),
            deserialize: Arc::new(deserialize),
        });
        self
    }
}

/// A record as it was last saved or restored.
#[derive(Clone, Debug, PartialEq)]
enum Record {
    Json(Value),
    Bytes(Bytes),
}

/// How the state becomes a record and back.
enum Codec<T> {
    Json { serialize: StateSerializer<T>, deserialize: StateDeserializer<T> },
    Bytes(StateBytesCodec<T>),
}

struct Inner<T> {
    key: String,
    persistence_enabled: bool,
    /// `None` until [`initialize`](RecoverableState::initialize) or
    /// [`reset`](RecoverableState::reset) establishes it; before that it is not saved, as in JS.
    value: Mutex<Option<T>>,
    default_state: Arc<dyn Fn() -> T + Send + Sync>,
    codec: Codec<T>,
    services: Services,
    store: OnceCell<KeyValueStore>,
    listener: Mutex<Option<ListenerId>>,
    initialized: AtomicBool,
    loaded: AtomicBool,
    /// The record last saved or restored, which a save leaves alone when the state still gives it.
    /// Its lock also keeps saves from overtaking each other.
    saved: tokio::sync::Mutex<Option<Record>>,
    /// The time limit of one load or save (`persistenceTimeoutMillis`).
    timeout: Duration,
    /// Whom the key is claimed for, when it comes from a creation order.
    ordered_key_owner: Option<OrderedOwner>,
}

/// State saved under a key in a key-value store, on the `PersistState` events of its services.
pub struct RecoverableState<T> {
    inner: Arc<Inner<T>>,
}

impl<T> Clone for RecoverableState<T> {
    fn clone(&self) -> Self {
        RecoverableState { inner: self.inner.clone() }
    }
}

impl<T> std::fmt::Debug for RecoverableState<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecoverableState").field("key", &self.inner.key).finish_non_exhaustive()
    }
}

impl<T: Send + 'static> RecoverableState<T> {
    /// A state saved through `services`: their event manager, and their default key-value store
    /// unless the options name another. The conversions not given are serde's, to and from JSON.
    pub fn new(services: &Services, options: RecoverableStateOptions<T>) -> Self
    where
        T: Serialize + DeserializeOwned,
    {
        let serialize = options.serialize.clone().unwrap_or_else(|| {
            Arc::new(|state: &T| ready(serde_json::to_value(state).map_err(BoxError::from))) as StateSerializer<T>
        });
        let deserialize = options.deserialize.clone().unwrap_or_else(|| {
            Arc::new(|record: Value| ready(serde_json::from_value(record).map_err(BoxError::from)))
                as StateDeserializer<T>
        });
        Self::with_codec(services, options, serialize, deserialize)
    }

    /// [`new`](Self::new) for a state without serde: `serialize` and `deserialize` are required,
    /// unless a [`content_type`](RecoverableStateOptions::content_type) codec replaces them.
    ///
    /// # Panics
    ///
    /// If neither the JSON conversions nor a content-type codec are given.
    pub fn with_conversions(services: &Services, options: RecoverableStateOptions<T>) -> Self {
        let missing = || -> ! {
            panic!(
                "The state persisted under key '{}' needs both 'serialize' and 'deserialize', or a 'contentType' \
                 with its own.",
                options.persist_state_key
            )
        };
        let (serialize, deserialize) = match (&options.serialize, &options.deserialize, &options.content_type) {
            (Some(serialize), Some(deserialize), _) => (serialize.clone(), deserialize.clone()),
            (_, _, Some(_)) => (
                Arc::new(|_: &T| ready(Ok(Value::Null))) as StateSerializer<T>,
                Arc::new(|_: Value| ready(Err::<T, BoxError>("unused".into()))) as StateDeserializer<T>,
            ),
            _ => missing(),
        };
        Self::with_codec(services, options, serialize, deserialize)
    }

    fn with_codec(
        services: &Services,
        options: RecoverableStateOptions<T>,
        serialize: StateSerializer<T>,
        deserialize: StateDeserializer<T>,
    ) -> Self {
        let codec = match options.content_type {
            Some(bytes) => Codec::Bytes(bytes),
            None => Codec::Json { serialize, deserialize },
        };
        let store = OnceCell::new();
        if let Some(given) = options.key_value_store {
            let _ = store.set(given);
        }
        RecoverableState {
            inner: Arc::new(Inner {
                key: options.persist_state_key,
                persistence_enabled: options.persistence_enabled,
                value: Mutex::new(None),
                default_state: options.default_state,
                codec,
                services: services.clone(),
                store,
                listener: Mutex::new(None),
                initialized: AtomicBool::new(false),
                loaded: AtomicBool::new(false),
                saved: tokio::sync::Mutex::new(None),
                timeout: options.persistence_timeout,
                ordered_key_owner: options.ordered_key_owner,
            }),
        }
    }

    pub fn persist_state_key(&self) -> &str {
        &self.inner.key
    }

    /// The state, locked (`currentValue`). Keep the guard short-lived: it blocks saving the state.
    ///
    /// # Panics
    ///
    /// Before [`initialize`](Self::initialize) or [`reset`](Self::reset) established the state, as
    /// JS throws.
    pub fn current_value(&self) -> MappedMutexGuard<'_, T> {
        MutexGuard::map(self.inner.value.lock(), |value| {
            value.as_mut().expect("Recoverable state has not yet been loaded - call initialize() or reset() first")
        })
    }

    /// The record of the state now; `None` before it is established. The conversion reads the
    /// state while it is locked, and finishes after the lock is released.
    async fn current_record(&self) -> Result<Option<Record>, BoxError> {
        enum Pending {
            Json(Conversion<Value>),
            Bytes(Conversion<Bytes>),
        }
        let pending = {
            let value = self.inner.value.lock();
            let Some(value) = value.as_ref() else { return Ok(None) };
            match &self.inner.codec {
                Codec::Json { serialize, .. } => Pending::Json(serialize(value)),
                Codec::Bytes(codec) => Pending::Bytes((codec.serialize)(value)),
            }
        };
        Ok(Some(match pending {
            Pending::Json(record) => Record::Json(record.await?),
            Pending::Bytes(record) => Record::Bytes(record.await?),
        }))
    }

    /// The store, opened on first use: the default one of the services, unless one was given.
    async fn store(&self) -> StorageResult<&KeyValueStore> {
        let inner = &self.inner;
        inner.store.get_or_try_init(|| inner.services.open_key_value_store(&StorageIdentifier::Default)).await
    }

    /// Establishes the state, loads the saved record (once), then saves the state on every
    /// `PersistState` event. A state established by [`reset`](Self::reset) beforehand is kept
    /// when there is no record.
    pub async fn initialize(&self) -> StorageResult<()> {
        if self.inner.initialized.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        // Before anything is registered or opened, so that a failed claim leaves nothing behind that
        // could write the key.
        if let Some(owner) = &self.inner.ordered_key_owner
            && self.inner.persistence_enabled
            && !self.inner.loaded.load(Ordering::Acquire)
        {
            let key = |_: &_| self.inner.key.clone();
            if let Err(err) = claim_ordered_name(&self.inner.services, &owner.describe(), key).await {
                self.inner.initialized.store(false, Ordering::Release);
                return Err(err);
            }
        }
        {
            let mut value = self.inner.value.lock();
            if value.is_none() {
                *value = Some((self.inner.default_state)());
            }
        }
        if !self.inner.persistence_enabled {
            return Ok(());
        }
        // As in JS, a store that can't be opened leaves the state uninitialized.
        let store = match self.store().await {
            Ok(store) => store,
            Err(err) => {
                self.inner.initialized.store(false, Ordering::Release);
                return Err(err);
            }
        };

        // Load first, then listen: an event arriving in between would otherwise save the
        // initial state over the record before it is read.
        let loaded: StorageResult<Option<StateValidationError>> = async {
            let mut invalid = None;
            if !self.inner.loaded.swap(true, Ordering::AcqRel) {
                let record = match &self.inner.codec {
                    // The record is whatever `serialize` wrote; it is handed back as it is.
                    Codec::Bytes(_) => self
                        .with_timeout(store.get_record(&self.inner.key))
                        .await
                        .map_err(|_| self.timeout_error("Loading"))??
                        .map(|record| Record::Bytes(record.value)),
                    Codec::Json { .. } => self
                        .with_timeout(store.get_value::<Value>(&self.inner.key))
                        .await
                        .map_err(|_| self.timeout_error("Loading"))??
                        .filter(|record| !record.is_null())
                        .map(Record::Json),
                };
                match record {
                    Some(record) => {
                        let restored = match (&self.inner.codec, &record) {
                            (Codec::Json { deserialize, .. }, Record::Json(value)) => deserialize(value.clone()).await,
                            (Codec::Bytes(codec), Record::Bytes(bytes)) => (codec.deserialize)(bytes.clone()).await,
                            _ => unreachable!("the record is read as the codec writes it"),
                        };
                        match restored {
                            Ok(state) => {
                                *self.inner.value.lock() = Some(state);
                                *self.inner.saved.lock().await = Some(record);
                            }
                            Err(source) => {
                                invalid =
                                    Some(StateValidationError { persist_state_key: self.inner.key.clone(), source })
                            }
                        }
                    }
                    // Without a record the state starts as it is, which a run would restore to as well:
                    // it is written once it changes.
                    None => {
                        let current = self.current_record().await.map_err(|err| self.serialize_error(err))?;
                        *self.inner.saved.lock().await = current;
                    }
                }
            }
            Ok(invalid)
        }
        .await;

        // Listening whether the load succeeded or not, as JS registers its listener first.
        let this = self.clone();
        let id = self.inner.services.events.on(EventKind::PersistState, move |_| {
            let this = this.clone();
            async move { this.persist_quietly().await }
        });
        *self.inner.listener.lock() = Some(id);
        // As in JS, a record that cannot be restored (or read) fails the initialization, leaving
        // the state initialized (and saved on events) with its default value.
        match loaded? {
            Some(err) => Err(err.into()),
            None => Ok(()),
        }
    }

    /// Whether [`initialize`](Self::initialize) has set the state up, and
    /// [`teardown`](Self::teardown) was not called since. Not after the store could not be opened,
    /// or a key that comes from a creation order not claimed: the next `initialize` tries again.
    pub fn is_initialized(&self) -> bool {
        self.inner.initialized.load(Ordering::Acquire)
    }

    /// Stops saving on events and saves one last time, warning when that fails. The state is
    /// kept, and [`initialize`](Self::initialize) starts saving it again.
    pub async fn teardown(&self) {
        self.inner.initialized.store(false, Ordering::Release);
        if let Some(id) = self.inner.listener.lock().take() {
            self.inner.services.events.off(id);
        }
        self.persist_quietly().await;
    }

    /// Stops saving the state on `PersistState` events, which [`initialize`](Self::initialize)
    /// started; [`persist_state`](Self::persist_state) and [`teardown`](Self::teardown) still
    /// save it. (The `SitemapRequestLoader` of JS persists so with `persistenceOptions.enable`
    /// off.)
    pub fn stop_persisting_on_events(&self) {
        if let Some(id) = self.inner.listener.lock().take() {
            self.inner.services.events.off(id);
        }
    }

    /// Resets the state to the default one (not the saved record).
    pub fn reset(&self) {
        *self.inner.value.lock() = Some((self.inner.default_state)());
    }

    /// Deletes the saved record. Fails while the state is being saved on events, which would
    /// write it straight back.
    pub async fn reset_store(&self) -> StorageResult<()> {
        if self.inner.listener.lock().is_some() {
            return Err(StorageError::InvalidArgument(format!(
                "Cannot clear the state persisted under key '{}' while it is still being persisted periodically - the \
                 next PERSIST_STATE event would write it straight back. Use reset() to reset the state itself, or \
                 teardown() before clearing the record.",
                self.inner.key
            )));
        }
        if !self.inner.persistence_enabled {
            return Ok(());
        }
        let store = self.store().await?;
        self.with_timeout(store.delete_value(&self.inner.key)).await.map_err(|_| self.timeout_error("Clearing"))??;
        *self.inner.saved.lock().await = None;
        Ok(())
    }

    /// Saves the state now (`persistState`), unless the record would be the one last saved or
    /// restored (or, without a record, the initial state). Before [`initialize`](Self::initialize)
    /// or [`reset`](Self::reset), there is no state to save yet, as in JS. Before `initialize`,
    /// a state that was not given a store has none to save to either.
    pub async fn persist_state(&self) -> StorageResult<()> {
        if !self.inner.persistence_enabled || self.inner.value.lock().is_none() || !self.inner.store.initialized() {
            return Ok(());
        }
        // An unclaimed ordered key may still belong to another owner.
        if self.inner.ordered_key_owner.is_some() && !self.inner.loaded.load(Ordering::Acquire) {
            return Ok(());
        }
        let store = self.store().await?;
        let mut saved = self.inner.saved.lock().await;
        let Some(record) = self.current_record().await.map_err(|err| self.serialize_error(err))? else {
            return Ok(());
        };
        if saved.as_ref() == Some(&record) {
            return Ok(());
        }
        tracing::debug!(key = %self.inner.key, "Persisting state.");
        let write = async {
            match (&record, &self.inner.codec) {
                (Record::Bytes(bytes), Codec::Bytes(codec)) => {
                    store.set_bytes(&self.inner.key, bytes.clone(), Some(&codec.content_type)).await
                }
                (Record::Json(value), _) => store.set_value(&self.inner.key, value).await,
                (Record::Bytes(_), _) => unreachable!("bytes come from a bytes codec"),
            }
        };
        self.with_timeout(write).await.map_err(|_| self.timeout_error("Persisting"))??;
        *saved = Some(record);
        Ok(())
    }

    /// One load or save of the record, within the time limit and outside any storage transaction,
    /// so that a state saved from a request handler is written now and not rolled back with it.
    async fn with_timeout<F: std::future::Future>(
        &self,
        operation: F,
    ) -> Result<F::Output, tokio::time::error::Elapsed> {
        tokio::time::timeout(self.inner.timeout, with_direct_storage_access(operation)).await
    }

    async fn persist_quietly(&self) {
        if let Err(err) = self.persist_state().await {
            tracing::warn!("Failed to persist the state under key '{}': {err}", self.inner.key);
        }
    }

    fn serialize_error(&self, err: BoxError) -> StorageError {
        StorageError::Backend(format!("Serializing the state under key '{}' failed: {err}", self.inner.key).into())
    }

    fn timeout_error(&self, action: &str) -> StorageError {
        StorageError::Backend(
            format!(
                "{action} the state under key '{}' timed out after {} seconds",
                self.inner.key,
                self.inner.timeout.as_secs_f64()
            )
            .into(),
        )
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;

    #[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
    struct Counter {
        count: u32,
    }

    #[tokio::test]
    async fn saves_on_events_and_restores() {
        let services = Services::in_memory();
        let state = RecoverableState::new(
            &services,
            RecoverableStateOptions::new("COUNTER", Counter::default).persistence_enabled(true),
        );
        state.initialize().await.unwrap();
        state.current_value().count = 5;

        services.events.emit(crate::events::Event::PersistState { is_migrating: false });
        services.events.wait_for_all_listeners_to_complete().await;
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        assert_eq!(store.get_value::<Counter>("COUNTER").await.unwrap(), Some(Counter { count: 5 }));

        // A second instance, as after a restart, picks the record up.
        let restored = RecoverableState::new(
            &services,
            RecoverableStateOptions::new("COUNTER", Counter::default).persistence_enabled(true),
        );
        restored.initialize().await.unwrap();
        assert_eq!(restored.current_value().count, 5);

        assert!(state.reset_store().await.is_err(), "still listening");
        state.current_value().count = 6;
        state.teardown().await;
        assert_eq!(store.get_value::<Counter>("COUNTER").await.unwrap(), Some(Counter { count: 6 }));
        state.reset_store().await.unwrap();
        assert!(!store.record_exists("COUNTER").await.unwrap());
    }

    /// A key that comes from a creation order is claimed before the record is loaded, and not
    /// written until then (crawlee #4541).
    #[tokio::test]
    async fn an_ordered_key_of_another_owner_is_neither_read_nor_written() {
        let services = Services::in_memory();
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        store.set_value("ORDERED_0", &Counter { count: 42 }).await.unwrap();
        let state = |owner: &'static str| {
            RecoverableState::new(
                &services,
                RecoverableStateOptions::new("ORDERED_0", Counter::default)
                    .persistence_enabled(true)
                    .ordered_key_owner(Some(OrderedOwner::new(move || owner.to_owned()))),
            )
        };
        let first = state("Statistics of crawler A");
        first.initialize().await.unwrap();
        assert_eq!(first.current_value().count, 42);

        let other = state("Statistics created on its own");
        let err = other.initialize().await.unwrap_err().to_string();
        assert!(err.contains("'ORDERED_0' belongs to the Statistics of crawler A"), "{err}");
        assert!(!other.is_initialized());
        other.reset();
        other.current_value().count = 1;
        other.persist_state().await.unwrap();
        other.teardown().await;
        assert_eq!(store.get_value::<Counter>("ORDERED_0").await.unwrap(), Some(Counter { count: 42 }));
    }

    /// The state is loaded and saved outside any storage transaction (crawlee #4431): one saved
    /// from a request handler that is then rolled back is still written.
    #[tokio::test]
    async fn saves_outside_a_storage_transaction() {
        use crate::transaction::{StorageTransactionOptions, with_storage_transaction};

        let services = Services::in_memory();
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        store.set_value("COUNTER", &Counter { count: 3 }).await.unwrap();
        let state = RecoverableState::new(
            &services,
            RecoverableStateOptions::new("COUNTER", Counter::default).persistence_enabled(true),
        );
        let in_transaction = state.clone();
        let failed = with_storage_transaction::<(), _, _>(
            |_| async move {
                in_transaction.initialize().await?;
                assert_eq!(in_transaction.current_value().count, 3, "loaded from the store");
                in_transaction.current_value().count = 4;
                in_transaction.teardown().await;
                anyhow::bail!("the handler fails")
            },
            StorageTransactionOptions::default(),
        )
        .await;
        assert!(failed.is_err());
        assert_eq!(store.get_value::<Counter>("COUNTER").await.unwrap(), Some(Counter { count: 4 }));
    }

    /// Before `initialize` or `reset` there is no state to save, as in JS: a previous run's record
    /// stays.
    #[tokio::test]
    async fn nothing_is_saved_before_the_state_is_established() {
        let services = Services::in_memory();
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        store.set_value("COUNTER", &Counter { count: 5 }).await.unwrap();
        let state = RecoverableState::new(
            &services,
            RecoverableStateOptions::new("COUNTER", Counter::default).persistence_enabled(true),
        );
        state.persist_state().await.unwrap();
        state.teardown().await;
        assert_eq!(store.get_value::<Counter>("COUNTER").await.unwrap(), Some(Counter { count: 5 }));

        // The store is opened by `initialize`, unless one was given.
        state.reset();
        state.persist_state().await.unwrap();
        assert_eq!(store.get_value::<Counter>("COUNTER").await.unwrap(), Some(Counter { count: 5 }));

        let options = RecoverableStateOptions::new("COUNTER", Counter::default)
            .persistence_enabled(true)
            .key_value_store(store.clone());
        let state = RecoverableState::new(&services, options);
        state.reset();
        state.persist_state().await.unwrap();
        assert_eq!(store.get_value::<Counter>("COUNTER").await.unwrap(), Some(Counter { count: 0 }));
    }

    /// A key-value store in which a `PersistState` event arrives while a record is being read,
    /// as the first periodic event of an `EventManager` can.
    struct EventDuringRead {
        inner: Arc<dyn crate::storage::backend::KeyValueStoreBackend>,
        events: crate::EventManager,
    }

    #[async_trait::async_trait]
    impl crate::storage::backend::KeyValueStoreBackend for EventDuringRead {
        async fn get_metadata(&self) -> StorageResult<crate::storage::backend::KeyValueStoreInfo> {
            self.inner.get_metadata().await
        }
        async fn drop_storage(&self) -> StorageResult<()> {
            self.inner.drop_storage().await
        }
        async fn purge(&self) -> StorageResult<()> {
            self.inner.purge().await
        }
        async fn get_value(&self, key: &str) -> StorageResult<Option<crate::storage::backend::KeyValueStoreRecord>> {
            self.events.emit(crate::events::Event::PersistState { is_migrating: false });
            self.events.wait_for_all_listeners_to_complete().await;
            self.inner.get_value(key).await
        }
        async fn set_value(&self, record: crate::storage::backend::KeyValueStoreRecord) -> StorageResult<()> {
            self.inner.set_value(record).await
        }
        async fn delete_value(&self, key: &str) -> StorageResult<()> {
            self.inner.delete_value(key).await
        }
        async fn list_keys(
            &self,
            options: crate::storage::backend::KeyValueStoreListKeysOptions,
        ) -> StorageResult<crate::storage::backend::KeyValueStoreListKeysResult> {
            self.inner.list_keys(options).await
        }
        async fn record_exists(&self, key: &str) -> StorageResult<bool> {
            self.inner.record_exists(key).await
        }
    }

    #[tokio::test]
    async fn an_event_during_loading_does_not_overwrite_the_saved_record() {
        let services = Services::in_memory();
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        store.set_value("COUNTER", &Counter { count: 5 }).await.unwrap();

        let racing = Arc::new(EventDuringRead { inner: store.backend().clone(), events: services.events.clone() });
        let state = RecoverableState::new(
            &services,
            RecoverableStateOptions::new("COUNTER", Counter::default).persistence_enabled(true),
        );
        state.inner.store.set(KeyValueStore::from_backend("test", None, racing)).unwrap();
        state.initialize().await.unwrap();

        assert_eq!(state.current_value().count, 5);
        assert_eq!(store.get_value::<Counter>("COUNTER").await.unwrap(), Some(Counter { count: 5 }));
    }

    #[tokio::test]
    async fn an_invalid_saved_record_fails_initialization_on_the_default_state() {
        let services = Services::in_memory();
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        store.set_value("COUNTER", &serde_json::json!({ "count": "five" })).await.unwrap();

        let state = RecoverableState::new(
            &services,
            RecoverableStateOptions::new("COUNTER", Counter::default).persistence_enabled(true),
        );
        let err = state.initialize().await.unwrap_err();
        assert!(
            matches!(&err, StorageError::StateValidation(invalid) if invalid.persist_state_key == "COUNTER"),
            "{err}"
        );
        assert!(err.to_string().starts_with("State persisted under key 'COUNTER' failed schema validation"), "{err}");

        // Left running on the default state, saving it like any other.
        assert_eq!(state.current_value().count, 0);
        assert_eq!(services.events.listener_count(EventKind::PersistState), 1);
        state.initialize().await.unwrap();
    }

    /// Lines of text, saved as `text/csv` rather than JSON.
    fn lines(services: &Services) -> RecoverableState<Vec<String>> {
        RecoverableState::new(
            services,
            RecoverableStateOptions::new("LINES", Vec::new).persistence_enabled(true).content_type(
                "text/csv",
                |lines: &Vec<String>| Ok(Bytes::from(lines.join("\n"))),
                |record: Bytes| Ok(std::str::from_utf8(&record)?.lines().map(str::to_owned).collect()),
            ),
        )
    }

    #[tokio::test]
    async fn a_state_with_a_content_type_is_saved_and_restored_as_its_bytes() {
        let services = Services::in_memory();
        let state = lines(&services);
        state.initialize().await.unwrap();
        state.current_value().extend(["a,1".to_owned(), "b,2".to_owned()]);
        state.persist_state().await.unwrap();

        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        let record = store.get_record("LINES").await.unwrap().unwrap();
        assert_eq!(record.value, Bytes::from_static(b"a,1\nb,2"));
        assert_eq!(record.content_type.as_deref(), Some("text/csv"));

        let restored = lines(&services);
        restored.initialize().await.unwrap();
        assert_eq!(*restored.current_value(), ["a,1", "b,2"]);
    }

    /// Custom conversions, as JS's `serialize` and `deserialize`: here, a record of the count as
    /// a string, which is validated on the way back; a value saved into a store given in the
    /// options.
    #[tokio::test]
    async fn custom_conversions_and_an_opened_store() {
        let services = Services::in_memory();
        let store = services.open_key_value_store(&StorageIdentifier::Name("named".into())).await.unwrap();
        let options = || {
            RecoverableStateOptions::new("COUNTER", Counter::default)
                .persistence_enabled(true)
                .key_value_store(store.clone())
                .serialize(|counter: &Counter| Ok(Value::String(counter.count.to_string())))
                .deserialize(|record: Value| {
                    let count = record.as_str().ok_or("not a string")?.parse()?;
                    Ok(Counter { count })
                })
        };
        let state = RecoverableState::new(&services, options());
        state.initialize().await.unwrap();
        state.current_value().count = 7;
        state.teardown().await;
        assert_eq!(store.get_value::<Value>("COUNTER").await.unwrap(), Some(Value::String("7".into())));

        let restored = RecoverableState::new(&services, options());
        restored.initialize().await.unwrap();
        assert_eq!(restored.current_value().count, 7);

        store.set_value("COUNTER", &"seven").await.unwrap();
        let invalid = RecoverableState::new(&services, options());
        let err = invalid.initialize().await.unwrap_err();
        assert!(matches!(err, StorageError::StateValidation(_)), "{err}");
        assert_eq!(invalid.current_value().count, 0);
        invalid.teardown().await;
    }

    /// Asynchronous conversions, as JS's `serialize` and `deserialize` may return promises.
    #[tokio::test]
    async fn asynchronous_conversions() {
        let services = Services::in_memory();
        let options = || {
            RecoverableStateOptions::new("COUNTER", Counter::default)
                .persistence_enabled(true)
                .serialize_async(|counter: &Counter| {
                    let count = counter.count;
                    Box::pin(async move {
                        tokio::task::yield_now().await;
                        Ok(Value::String(count.to_string()))
                    })
                })
                .deserialize_async(|record: Value| {
                    Box::pin(async move {
                        tokio::task::yield_now().await;
                        let count = record.as_str().ok_or("not a string")?.parse()?;
                        Ok(Counter { count })
                    })
                })
        };
        let state = RecoverableState::new(&services, options());
        state.initialize().await.unwrap();
        state.current_value().count = 3;
        state.teardown().await;
        let restored = RecoverableState::new(&services, options());
        restored.initialize().await.unwrap();
        assert_eq!(restored.current_value().count, 3);
    }

    /// A state established by `reset()` before `initialize()` is kept when there is no record,
    /// as in JS.
    #[tokio::test]
    async fn a_reset_state_survives_a_missing_record() {
        let services = Services::in_memory();
        let state = RecoverableState::new(&services, RecoverableStateOptions::new("C", Counter::default));
        state.reset();
        state.current_value().count = 3;
        state.initialize().await.unwrap();
        assert_eq!(state.current_value().count, 3);
    }

    /// As JS listens before it loads, a record that can't be read still leaves the state saved
    /// on events.
    #[tokio::test]
    async fn a_failed_load_keeps_saving_on_events() {
        let services = Services::in_memory();
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        store.set_bytes("COUNTER", bytes::Bytes::from_static(b"{not json"), Some("application/json")).await.unwrap();
        let state = RecoverableState::new(
            &services,
            RecoverableStateOptions::new("COUNTER", Counter::default).persistence_enabled(true),
        );
        let before = services.events.listener_count(EventKind::PersistState);
        assert!(state.initialize().await.is_err());
        assert_eq!(services.events.listener_count(EventKind::PersistState), before + 1);
        state.current_value().count = 2;
        services.events.emit(crate::Event::PersistState { is_migrating: false });
        services.events.wait_for_all_listeners_to_complete().await;
        assert_eq!(store.get_value::<Value>("COUNTER").await.unwrap().unwrap()["count"], 2);
    }

    /// A key-value store whose writes never finish.
    struct Stuck(Arc<dyn crate::storage::backend::KeyValueStoreBackend>);

    #[async_trait::async_trait]
    impl crate::storage::backend::KeyValueStoreBackend for Stuck {
        async fn get_metadata(&self) -> StorageResult<crate::storage::backend::KeyValueStoreInfo> {
            self.0.get_metadata().await
        }
        async fn drop_storage(&self) -> StorageResult<()> {
            self.0.drop_storage().await
        }
        async fn purge(&self) -> StorageResult<()> {
            self.0.purge().await
        }
        async fn get_value(&self, key: &str) -> StorageResult<Option<crate::storage::backend::KeyValueStoreRecord>> {
            self.0.get_value(key).await
        }
        async fn set_value(&self, _record: crate::storage::backend::KeyValueStoreRecord) -> StorageResult<()> {
            std::future::pending().await
        }
        async fn delete_value(&self, key: &str) -> StorageResult<()> {
            self.0.delete_value(key).await
        }
        async fn list_keys(
            &self,
            options: crate::storage::backend::KeyValueStoreListKeysOptions,
        ) -> StorageResult<crate::storage::backend::KeyValueStoreListKeysResult> {
            self.0.list_keys(options).await
        }
        async fn record_exists(&self, key: &str) -> StorageResult<bool> {
            self.0.record_exists(key).await
        }
    }

    #[tokio::test]
    async fn saving_has_a_configurable_time_limit() {
        let services = Services::in_memory();
        let state = RecoverableState::new(
            &services,
            RecoverableStateOptions::new("COUNTER", Counter::default)
                .persistence_enabled(true)
                .persistence_timeout(Duration::from_millis(50)),
        );
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        state
            .inner
            .store
            .set(KeyValueStore::from_backend("test", None, Arc::new(Stuck(store.backend().clone()))))
            .unwrap();
        state.initialize().await.unwrap();
        state.current_value().count = 1;
        let err = state.persist_state().await.unwrap_err();
        assert!(err.to_string().contains("timed out after 0.05 seconds"), "{err}");
    }

    /// A key-value store that counts the records written.
    struct CountingWrites {
        inner: Arc<dyn crate::storage::backend::KeyValueStoreBackend>,
        writes: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl crate::storage::backend::KeyValueStoreBackend for CountingWrites {
        async fn get_metadata(&self) -> StorageResult<crate::storage::backend::KeyValueStoreInfo> {
            self.inner.get_metadata().await
        }
        async fn drop_storage(&self) -> StorageResult<()> {
            self.inner.drop_storage().await
        }
        async fn purge(&self) -> StorageResult<()> {
            self.inner.purge().await
        }
        async fn get_value(&self, key: &str) -> StorageResult<Option<crate::storage::backend::KeyValueStoreRecord>> {
            self.inner.get_value(key).await
        }
        async fn set_value(&self, record: crate::storage::backend::KeyValueStoreRecord) -> StorageResult<()> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            self.inner.set_value(record).await
        }
        async fn delete_value(&self, key: &str) -> StorageResult<()> {
            self.inner.delete_value(key).await
        }
        async fn list_keys(
            &self,
            options: crate::storage::backend::KeyValueStoreListKeysOptions,
        ) -> StorageResult<crate::storage::backend::KeyValueStoreListKeysResult> {
            self.inner.list_keys(options).await
        }
        async fn record_exists(&self, key: &str) -> StorageResult<bool> {
            self.inner.record_exists(key).await
        }
    }

    /// A state saving into a [`CountingWrites`] store over the default one.
    async fn counted_state(services: &Services) -> (RecoverableState<Counter>, Arc<CountingWrites>) {
        let state = RecoverableState::new(
            services,
            RecoverableStateOptions::new("COUNTER", Counter::default).persistence_enabled(true),
        );
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        let counting = Arc::new(CountingWrites { inner: store.backend().clone(), writes: Default::default() });
        state.inner.store.set(KeyValueStore::from_backend("test", None, counting.clone())).unwrap();
        (state, counting)
    }

    #[tokio::test]
    async fn an_unchanged_state_is_not_saved_again() {
        let services = Services::in_memory();
        let (state, counting) = counted_state(&services).await;
        state.initialize().await.unwrap();
        let writes = || counting.writes.load(Ordering::SeqCst);

        state.persist_state().await.unwrap();
        assert_eq!(writes(), 0, "the initial state, which a missing record restores to");
        state.current_value().count = 5;
        state.persist_state().await.unwrap();
        assert_eq!(writes(), 1, "the first change writes the record");
        for _ in 0..3 {
            services.events.emit(crate::events::Event::PersistState { is_migrating: false });
            services.events.wait_for_all_listeners_to_complete().await;
        }
        state.persist_state().await.unwrap();
        assert_eq!(writes(), 1, "nothing changed since");

        state.current_value().count = 1;
        services.events.emit(crate::events::Event::PersistState { is_migrating: false });
        services.events.wait_for_all_listeners_to_complete().await;
        assert_eq!(writes(), 2);
        state.teardown().await;
        assert_eq!(writes(), 2, "the last save has nothing new either");

        // A restored record counts as saved.
        let (restored, counting) = counted_state(&services).await;
        restored.initialize().await.unwrap();
        assert_eq!(restored.current_value().count, 1);
        restored.persist_state().await.unwrap();
        assert_eq!(counting.writes.load(Ordering::SeqCst), 0);
        restored.current_value().count = 2;
        restored.teardown().await;
        assert_eq!(counting.writes.load(Ordering::SeqCst), 1);

        // Once its record is deleted, the state is saved again.
        restored.reset_store().await.unwrap();
        restored.persist_state().await.unwrap();
        assert_eq!(counting.writes.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn disabled_persistence_stays_in_memory() {
        let services = Services::in_memory();
        let state = RecoverableState::new(
            &services,
            RecoverableStateOptions::new("X", Counter::default).persistence_enabled(false),
        );
        state.initialize().await.unwrap();
        state.current_value().count = 1;
        state.teardown().await;
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        assert!(!store.record_exists("X").await.unwrap());
        assert_eq!(services.events.listener_count(EventKind::PersistState), 0);
    }
}
