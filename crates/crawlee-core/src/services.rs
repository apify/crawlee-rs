//! [`Services`]: the configuration, the storage backend and the event manager shared by the
//! storages and crawlers of a process.
//!
//! Crawlee for JS resolves these through an ambient, `AsyncLocalStorage`-scoped service locator.
//! Here they are explicit: crawlers take a `Services` value (cheap to clone) or fall back to the
//! process-wide default.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::Mutex;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::configuration::Configuration;
use crate::errors::{StorageError, StorageResult};
use crate::events::EventManager;
use crate::storage::backend::{StorageBackend, StorageIdentifier, StorageKind, StorageRef};
use crate::storage::dataset::Dataset;
use crate::storage::key_value_store::AutoSavedValue;
use crate::storage::key_value_store::KeyValueStore;
use crate::storage::memory::MemoryStorageBackend;
use crate::storage::request_queue::RequestQueue;

#[derive(Clone)]
pub struct Services {
    pub configuration: Arc<Configuration>,
    pub storage: Arc<dyn StorageBackend>,
    pub events: EventManager,
    /// Set once the run-scoped storages were purged, so that they are purged once per backend
    /// even when several crawlers, or several `Services` over the backend, use it.
    purged: Arc<tokio::sync::OnceCell<()>>,
}

impl std::fmt::Debug for Services {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Services").finish_non_exhaustive()
    }
}

static GLOBAL: OnceLock<Services> = OnceLock::new();

/// The process-wide services, each set or created on first use (the global `serviceLocator` of
/// JS). Once read or set, a part cannot be replaced by another instance.
#[derive(Default)]
struct GlobalParts {
    configuration: Option<Arc<Configuration>>,
    storage: Option<Arc<dyn StorageBackend>>,
    events: Option<EventManager>,
}

static PARTS: Mutex<GlobalParts> = Mutex::new(GlobalParts { configuration: None, storage: None, events: None });

impl GlobalParts {
    fn configuration(&mut self) -> Arc<Configuration> {
        self.configuration
            .get_or_insert_with(|| {
                tracing::debug!("No configuration set, implicitly creating and using default Configuration.");
                Arc::new(Configuration::from_env())
            })
            .clone()
    }

    fn storage(&mut self) -> Arc<dyn StorageBackend> {
        if let Some(storage) = &self.storage {
            return storage.clone();
        }
        tracing::debug!(
            "No storage backend set, implicitly creating and using the default storage backend \
             (FileSystemStorageBackend when persistStorage is enabled, MemoryStorageBackend otherwise)."
        );
        if self.configuration.is_none() {
            tracing::warn!(
                "Implicit creation of storage backend will implicitly set configuration as side effect. It is \
                 advised to explicitly first set the configuration instead."
            );
        }
        let storage = default_storage(&self.configuration());
        self.storage = Some(storage.clone());
        storage
    }

    /// The event manager, created from `configuration` (else the global one) on first use.
    fn events(&mut self, configuration: Option<&Configuration>) -> EventManager {
        if let Some(events) = &self.events {
            return events.clone();
        }
        tracing::debug!("No event manager set, implicitly creating and using default LocalEventManager.");
        let events = match configuration {
            Some(configuration) => EventManager::local(configuration),
            None => {
                if self.configuration.is_none() {
                    tracing::warn!(
                        "Implicit creation of event manager will implicitly set configuration as side effect. It \
                         is advised to explicitly first set the configuration instead."
                    );
                }
                EventManager::local(&self.configuration())
            }
        };
        self.events = Some(events.clone());
        events
    }
}

/// The storage `configuration` asks for: files under
/// [`storage_dir`](Configuration::storage_dir) when
/// [`persist_storage`](Configuration::persist_storage) is set (and the `fs-storage` feature is
/// enabled), process memory otherwise.
fn default_storage(configuration: &Configuration) -> Arc<dyn StorageBackend> {
    #[cfg(feature = "fs-storage")]
    if configuration.persist_storage {
        return Arc::new(crate::storage::file_system::FileSystemStorageBackend::new(configuration.storage_dir.clone()));
    }
    let _ = configuration;
    Arc::new(MemoryStorageBackend::new())
}

/// The storages opened so far, by backend, shared by every `Services` of the process as JS's one
/// `StorageInstanceManager`.
fn shared_storages() -> &'static StorageCache {
    static STORAGES: OnceLock<StorageCache> = OnceLock::new();
    STORAGES.get_or_init(StorageCache::default)
}

type PurgeMark = Arc<tokio::sync::OnceCell<()>>;

fn same_backend(a: &Arc<dyn StorageBackend>, b: &Arc<dyn StorageBackend>) -> bool {
    std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b))
}

/// The purge mark of `storage`, shared by every `Services` over it: JS keeps it on the backend
/// (`__purged`), so that a backend is purged once however it is reached.
fn purge_mark(storage: &Arc<dyn StorageBackend>) -> PurgeMark {
    static MARKS: std::sync::Mutex<Vec<(std::sync::Weak<dyn StorageBackend>, PurgeMark)>> =
        std::sync::Mutex::new(Vec::new());
    let address = Arc::as_ptr(storage).cast::<()>();
    let mut marks = MARKS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    marks.retain(|(backend, _)| backend.strong_count() > 0);
    if let Some((_, mark)) = marks.iter().find(|(backend, _)| backend.as_ptr().cast::<()>() == address) {
        return mark.clone();
    }
    let mark = PurgeMark::default();
    marks.push((Arc::downgrade(storage), mark.clone()));
    mark
}

/// A global service was set after it had been read, or set to another instance.
#[derive(Debug, thiserror::Error)]
#[error("Service {service} is already in use.")]
pub struct ServiceConflictError {
    /// `Configuration`, `StorageBackend` or `EventManager`.
    pub service: &'static str,
}

impl Services {
    /// Services with the given storage and the [`Configuration`] of the environment and
    /// `crawlee.json` ([`Configuration::from_env`]), as `new Configuration()` reads them in JS.
    pub fn new(storage: Arc<dyn StorageBackend>) -> Self {
        Services::with_configuration(Configuration::from_env(), storage)
    }

    /// Services with the given configuration and storage, and the process-wide event manager
    /// ([`global_event_manager`](Self::global_event_manager)), as a `ServiceLocator` built with a
    /// configuration and a storage backend resolves it in JS. If none was set or read yet, the
    /// local one of `configuration` becomes the process-wide one.
    pub fn with_configuration(configuration: Configuration, storage: Arc<dyn StorageBackend>) -> Self {
        let events = PARTS.lock().events(Some(&configuration));
        Services::from_parts(configuration, storage, events)
    }

    /// Services with the given parts, the event manager included. Crawlee for JS has one event
    /// manager per process; another one here keeps its listeners and events apart from those of
    /// the process-wide one, as tests that run side by side need.
    pub fn from_parts(configuration: Configuration, storage: Arc<dyn StorageBackend>, events: EventManager) -> Self {
        Services { configuration: Arc::new(configuration), purged: purge_mark(&storage), storage, events }
    }

    /// These services with some parts replaced; the others stay those of `self`. A crawler's own
    /// `configuration` and `storageBackend` options scope the service locator this way in JS,
    /// each falling back to the ambient one. The event manager stays the one of `self`, which
    /// all crawlers share, as JS's single event manager. Storages opened through both are still
    /// shared per backend, as JS's one `StorageInstanceManager` shares them.
    pub fn with_parts(&self, configuration: Option<Configuration>, storage: Option<Arc<dyn StorageBackend>>) -> Self {
        let mut services = self.clone();
        if let Some(configuration) = configuration {
            services.configuration = Arc::new(configuration);
        }
        if let Some(storage) = storage {
            services.purged = purge_mark(&storage);
            services.storage = storage;
        }
        services
    }

    /// Services with the storage `configuration` asks for: files under
    /// [`storage_dir`](Configuration::storage_dir) when
    /// [`persist_storage`](Configuration::persist_storage) is set (and the `fs-storage` feature
    /// is enabled), process memory otherwise.
    pub fn from_configuration(configuration: Configuration) -> Self {
        let storage = default_storage(&configuration);
        Services::with_configuration(configuration, storage)
    }

    /// Services for tests: a fresh in-memory storage, [`Configuration::builtin_defaults`] (the
    /// environment and `crawlee.json` are not read, so tests do not depend on them) and an event
    /// manager of their own (see [`from_parts`](Self::from_parts)), so that tests running side by
    /// side do not hear each other's events.
    pub fn in_memory() -> Self {
        let configuration = Configuration::builtin_defaults();
        let events = EventManager::local(&configuration);
        Services::from_parts(configuration, Arc::new(MemoryStorageBackend::new()), events)
    }

    /// The process-wide services (the global `serviceLocator` of JS). Each part not set before
    /// is created now: the configuration from [`Configuration::from_env`], the storage it asks for
    /// (with the defaults, files under `./storage`) and the local event manager. Reading them
    /// locks every part.
    pub fn global() -> &'static Services {
        GLOBAL.get_or_init(|| {
            let mut parts = PARTS.lock();
            let configuration = parts.configuration();
            let storage = parts.storage();
            let events = parts.events(None);
            Services { configuration, purged: purge_mark(&storage), storage, events }
        })
    }

    /// The global configuration (`serviceLocator.getConfiguration()`), created from
    /// [`Configuration::from_env`] if none was set. Locks it.
    pub fn global_configuration() -> Arc<Configuration> {
        PARTS.lock().configuration()
    }

    /// The global storage backend (`serviceLocator.getStorageBackend()`), created from the global
    /// configuration if none was set. Locks both.
    pub fn global_storage() -> Arc<dyn StorageBackend> {
        PARTS.lock().storage()
    }

    /// The process-wide event manager (`serviceLocator.getEventManager()`), the local one of the
    /// global configuration if none was set. Locks both.
    pub fn global_event_manager() -> EventManager {
        PARTS.lock().events(None)
    }

    /// Sets the global configuration (`serviceLocator.setConfiguration()`). Fails once another
    /// instance was read or set.
    pub fn set_global_configuration(configuration: impl Into<Arc<Configuration>>) -> Result<(), ServiceConflictError> {
        let configuration = configuration.into();
        let mut parts = PARTS.lock();
        match &parts.configuration {
            Some(current) if Arc::ptr_eq(current, &configuration) => Ok(()),
            Some(_) => Err(ServiceConflictError { service: "Configuration" }),
            None => {
                parts.configuration = Some(configuration);
                Ok(())
            }
        }
    }

    /// Sets the global storage backend (`serviceLocator.setStorageBackend()`). Fails once
    /// another instance was read or set.
    pub fn set_global_storage(storage: Arc<dyn StorageBackend>) -> Result<(), ServiceConflictError> {
        let mut parts = PARTS.lock();
        match &parts.storage {
            Some(current) if same_backend(current, &storage) => Ok(()),
            Some(_) => Err(ServiceConflictError { service: "StorageBackend" }),
            None => {
                parts.storage = Some(storage);
                Ok(())
            }
        }
    }

    /// Sets the process-wide event manager (`serviceLocator.setEventManager()`). Fails once
    /// another one was read or set.
    pub fn set_global_event_manager(events: EventManager) -> Result<(), ServiceConflictError> {
        let mut parts = PARTS.lock();
        match &parts.events {
            Some(current) if current.same_as(&events) => Ok(()),
            Some(_) => Err(ServiceConflictError { service: "EventManager" }),
            None => {
                parts.events = Some(events);
                Ok(())
            }
        }
    }

    /// Whether any global service exists yet (read or set). An SDK that installs its own
    /// services checks this to detect storages used before it was initialized.
    pub fn is_global_set() -> bool {
        let parts = PARTS.lock();
        parts.configuration.is_some() || parts.storage.is_some() || parts.events.is_some()
    }

    /// Sets the configuration, the storage and the event manager of `services` as the global
    /// ones, all or none: fails if another instance of any of them was read or set.
    pub fn set_global(services: Services) -> Result<(), ServiceConflictError> {
        let mut parts = PARTS.lock();
        if parts.configuration.as_ref().is_some_and(|current| !Arc::ptr_eq(current, &services.configuration)) {
            return Err(ServiceConflictError { service: "Configuration" });
        }
        if parts.storage.as_ref().is_some_and(|current| !same_backend(current, &services.storage)) {
            return Err(ServiceConflictError { service: "StorageBackend" });
        }
        if parts.events.as_ref().is_some_and(|current| !current.same_as(&services.events)) {
            return Err(ServiceConflictError { service: "EventManager" });
        }
        parts.configuration = Some(services.configuration.clone());
        parts.storage = Some(services.storage.clone());
        parts.events = Some(services.events.clone());
        // Unless the global services were built already, from these same parts.
        let _ = GLOBAL.set(services);
        Ok(())
    }

    /// The services of a crawler given its own `configuration` or `storage` (a scoped
    /// `ServiceLocator` in JS): what is not given is the global part if it was read or set,
    /// else created for the crawler alone (the storage from the crawler's configuration). The
    /// event manager is the process-wide one. With neither given, the global services.
    pub fn scoped(configuration: Option<Configuration>, storage: Option<Arc<dyn StorageBackend>>) -> Services {
        if configuration.is_none() && storage.is_none() {
            return Services::global().clone();
        }
        let mut parts = PARTS.lock();
        let configuration = match configuration {
            Some(configuration) => Arc::new(configuration),
            None => parts.configuration.clone().unwrap_or_else(|| Arc::new(Configuration::from_env())),
        };
        let storage = storage.or_else(|| parts.storage.clone()).unwrap_or_else(|| default_storage(&configuration));
        let events = parts.events(Some(&configuration));
        Services { configuration, purged: purge_mark(&storage), storage, events }
    }

    /// Empties the run-scoped storages (the default and aliased ones) if
    /// [`purge_on_start`](Configuration::purge_on_start) is set. Only the first call purges;
    /// crawlers call it before they open their storages.
    pub async fn purge_on_start(&self) -> StorageResult<()> {
        if !self.configuration.purge_on_start {
            return Ok(());
        }
        self.purged.get_or_try_init(|| self.storage.purge()).await?;
        Ok(())
    }

    /// A value saved in the default key-value store under `key` on every `PersistState` event,
    /// like `useState()` in JS: [`KeyValueStore::get_auto_saved_value`] of the default store.
    pub async fn auto_saved_value<T>(
        &self,
        key: &str,
        default: impl Fn() -> T + Send + Sync + 'static,
    ) -> StorageResult<Arc<AutoSavedValue<T>>>
    where
        T: Serialize + DeserializeOwned + Send + Sync + 'static,
    {
        self.open_key_value_store(&StorageIdentifier::Default).await?.get_auto_saved_value(key, default).await
    }

    /// A state saved under `name` (`CRAWLEE_GLOBAL_STATE` by default) in `store` on every
    /// `PersistState` event, as the standalone `useState(name, default, { keyValueStoreName })` of
    /// JS (whose store is the default one unless named).
    pub async fn use_state<T>(
        &self,
        name: Option<&str>,
        store: &StorageIdentifier,
        default: impl Fn() -> T + Send + Sync + 'static,
    ) -> StorageResult<Arc<AutoSavedValue<T>>>
    where
        T: Serialize + DeserializeOwned + Send + Sync + 'static,
    {
        let key = name.filter(|name| !name.is_empty()).unwrap_or("CRAWLEE_GLOBAL_STATE");
        self.open_key_value_store(store).await?.get_auto_saved_value(key, default).await
    }

    /// Empties the run-scoped storages (the default and aliased ones) now, whatever
    /// [`purge_on_start`](Configuration::purge_on_start) says, as `purgeDefaultStorages()` of JS
    /// does by default. A later [`purge_on_start`](Self::purge_on_start) does not purge again.
    pub async fn purge_default_storages(&self) -> StorageResult<()> {
        self.storage.purge().await?;
        let _ = self.purged.set(());
        Ok(())
    }

    /// Opens a dataset, returning the instance already open for the same id, name or alias
    /// (`StorageInstanceManager.openStorage` in JS). The run-scoped storages are purged first if
    /// [`purge_on_start`](Configuration::purge_on_start) is set and they were not yet.
    pub async fn open_dataset(&self, id: impl Into<StorageRef>) -> StorageResult<Dataset> {
        let storage = self.open_storage(StorageKind::Dataset, id.into()).await?;
        match storage {
            CachedStorage::Dataset(dataset) => Ok(dataset),
            _ => unreachable!("cached by kind"),
        }
    }

    /// Opens a key-value store, sharing one instance per storage like [`open_dataset`](Self::open_dataset).
    pub async fn open_key_value_store(&self, id: impl Into<StorageRef>) -> StorageResult<KeyValueStore> {
        match self.open_storage(StorageKind::KeyValueStore, id.into()).await? {
            CachedStorage::KeyValueStore(store) => Ok(store),
            _ => unreachable!("cached by kind"),
        }
    }

    /// Opens a request queue, sharing one instance (and so its caches) per storage like
    /// [`open_dataset`](Self::open_dataset).
    pub async fn open_request_queue(&self, id: impl Into<StorageRef>) -> StorageResult<RequestQueue> {
        match self.open_storage(StorageKind::RequestQueue, id.into()).await? {
            CachedStorage::RequestQueue(queue) => Ok(queue),
            _ => unreachable!("cached by kind"),
        }
    }

    async fn open_storage(&self, kind: StorageKind, identifier: StorageRef) -> StorageResult<CachedStorage> {
        self.purge_on_start().await?;
        let identifier = &identifier.resolve(self.storage.as_ref(), kind).await?;
        // The same logical storage opened through another backend is another instance.
        let backend_key = Arc::as_ptr(&self.storage) as *const () as usize;
        let lookup = match identifier {
            StorageIdentifier::Default => CacheKey::Alias(DEFAULT_STORAGE_ALIAS.to_owned()),
            StorageIdentifier::Alias(alias) => CacheKey::Alias(alias.clone()),
            StorageIdentifier::Name(name) => CacheKey::Name(name.clone()),
            StorageIdentifier::Id(id) => CacheKey::Id(id.clone()),
        };
        let storages = shared_storages();
        let cache = &storages.instances;
        if let Some(cached) = cache.lock().get(kind, backend_key, &lookup) {
            return Ok(cached);
        }

        let _opening = storages.opening.lock().await;
        // Another caller may have opened it while this one waited.
        if let Some(cached) = cache.lock().get(kind, backend_key, &lookup) {
            return Ok(cached);
        }
        cache.lock().check_name_alias_conflict(kind, backend_key, &lookup)?;

        let link = CacheLink(Some(Arc::downgrade(cache)));
        let (storage, metadata) = match kind {
            StorageKind::Dataset => {
                let backend = self.storage.create_dataset_backend(identifier).await?;
                let info = backend.get_metadata().await?;
                (
                    CachedStorage::Dataset(
                        Dataset::from_backend(info.id.clone(), info.name.clone(), backend).with_cache_link(link),
                    ),
                    (info.id, info.name),
                )
            }
            StorageKind::KeyValueStore => {
                let backend = self.storage.create_key_value_store_backend(identifier).await?;
                let info = backend.get_metadata().await?;
                let store = KeyValueStore::from_backend(info.id.clone(), info.name.clone(), backend)
                    .with_cache_link(link)
                    .with_events(self.events.clone());
                (CachedStorage::KeyValueStore(store), (info.id, info.name))
            }
            StorageKind::RequestQueue => {
                let backend = self.storage.create_request_queue_backend(identifier).await?;
                let info = backend.get_metadata().await?;
                let queue = RequestQueue::from_backend(info.id.clone(), info.name.clone(), backend)
                    .with_cache_link(link)
                    .with_events(&self.events);
                (CachedStorage::RequestQueue(queue), (info.id, info.name))
            }
        };

        let (id, name) = metadata;
        let mut instances = cache.lock();
        instances.insert(&self.storage, kind, CacheKey::Id(id), storage.clone());
        if let Some(name) = name {
            instances.insert(&self.storage, kind, CacheKey::Name(name), storage.clone());
        }
        if let CacheKey::Alias(alias) = lookup {
            instances.insert(&self.storage, kind, CacheKey::Alias(alias), storage.clone());
        }
        Ok(storage)
    }
}

/// The alias the default storage is cached under.
pub const DEFAULT_STORAGE_ALIAS: &str = "__default__";

/// How a storage was asked for.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum CacheKey {
    Id(String),
    Name(String),
    Alias(String),
}

#[derive(Clone)]
enum CachedStorage {
    Dataset(Dataset),
    KeyValueStore(KeyValueStore),
    RequestQueue(RequestQueue),
}

impl CachedStorage {
    fn backend_ptr(&self) -> *const () {
        match self {
            CachedStorage::Dataset(dataset) => Arc::as_ptr(dataset.backend()) as *const (),
            CachedStorage::KeyValueStore(store) => Arc::as_ptr(store.backend()) as *const (),
            CachedStorage::RequestQueue(queue) => Arc::as_ptr(queue.backend()) as *const (),
        }
    }
}

/// The storage instances opened through every [`Services`] of the process, by kind, backend and
/// id, name or alias, like the three-tier cache of `StorageInstanceManager` in JS.
#[derive(Default)]
pub(crate) struct StorageInstances {
    /// With the backend, whose address is only a key while it is alive.
    entries: HashMap<InstanceKey, (Weak<dyn StorageBackend>, CachedStorage)>,
}

/// The kind of a storage, the address of its backend, and its id, name or alias.
type InstanceKey = (StorageKind, usize, CacheKey);

impl StorageInstances {
    fn get(&self, kind: StorageKind, backend: usize, key: &CacheKey) -> Option<CachedStorage> {
        let (owner, storage) = self.entries.get(&(kind, backend, key.clone()))?;
        (owner.strong_count() > 0).then(|| storage.clone())
    }

    fn insert(&mut self, owner: &Arc<dyn StorageBackend>, kind: StorageKind, key: CacheKey, storage: CachedStorage) {
        self.entries.retain(|_, (owner, _)| owner.strong_count() > 0);
        let backend = Arc::as_ptr(owner) as *const () as usize;
        self.entries.insert((kind, backend, key), (Arc::downgrade(owner), storage));
    }

    /// The same string cannot name a storage and alias another one.
    fn check_name_alias_conflict(&self, kind: StorageKind, backend: usize, key: &CacheKey) -> StorageResult<()> {
        match key {
            CacheKey::Alias(alias) if self.get(kind, backend, &CacheKey::Name(alias.clone())).is_some() => {
                Err(StorageError::InvalidArgument(format!(
                    "Cannot open storage with alias \"{alias}\" because a named storage with the same identifier already exists."
                )))
            }
            CacheKey::Name(name) if self.get(kind, backend, &CacheKey::Alias(name.clone())).is_some() => {
                Err(StorageError::InvalidArgument(format!(
                    "Cannot open storage with name \"{name}\" because an alias storage with the same identifier already exists. \
                     If you meant to open the alias storage, use StorageIdentifier::Alias(\"{name}\") instead."
                )))
            }
            _ => Ok(()),
        }
    }
}

#[derive(Default)]
struct StorageCache {
    instances: Arc<Mutex<StorageInstances>>,
    /// Held while a storage is created, so that concurrent opens create it once.
    opening: tokio::sync::Mutex<()>,
}

/// Lets a storage opened through [`Services`] leave the cache when it is dropped.
#[derive(Clone, Default)]
pub(crate) struct CacheLink(Option<Weak<Mutex<StorageInstances>>>);

impl CacheLink {
    /// Forgets every cache entry of the storage with this backend.
    pub(crate) fn evict(&self, backend: *const ()) {
        if let Some(instances) = self.0.as_ref().and_then(Weak::upgrade) {
            instances.lock().entries.retain(|_, (_, storage)| storage.backend_ptr() != backend);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;

    use super::*;
    use crate::storage::backend::{DatasetBackend, KeyValueStoreBackend, RequestQueueBackend};
    use crate::storage::request_loader::RequestLoader;

    /// Counts how often each kind of storage is opened on the backend.
    #[derive(Default)]
    struct CountingBackend {
        inner: MemoryStorageBackend,
        opened: AtomicUsize,
        purges: AtomicUsize,
    }

    #[async_trait]
    impl StorageBackend for CountingBackend {
        async fn create_dataset_backend(&self, id: &StorageIdentifier) -> StorageResult<Arc<dyn DatasetBackend>> {
            self.opened.fetch_add(1, Ordering::SeqCst);
            self.inner.create_dataset_backend(id).await
        }
        async fn create_key_value_store_backend(
            &self,
            id: &StorageIdentifier,
        ) -> StorageResult<Arc<dyn KeyValueStoreBackend>> {
            self.opened.fetch_add(1, Ordering::SeqCst);
            self.inner.create_key_value_store_backend(id).await
        }
        async fn create_request_queue_backend(
            &self,
            id: &StorageIdentifier,
        ) -> StorageResult<Arc<dyn RequestQueueBackend>> {
            self.opened.fetch_add(1, Ordering::SeqCst);
            self.inner.create_request_queue_backend(id).await
        }
        async fn purge(&self) -> StorageResult<()> {
            self.purges.fetch_add(1, Ordering::SeqCst);
            self.inner.purge().await
        }
    }

    fn counting() -> (Services, Arc<CountingBackend>) {
        let backend = Arc::new(CountingBackend::default());
        (Services::new(backend.clone()), backend)
    }

    #[test]
    fn services_share_the_process_wide_event_manager() {
        let memory = || -> Arc<dyn StorageBackend> { Arc::new(MemoryStorageBackend::new()) };
        let first = Services::with_configuration(Configuration::builtin_defaults(), memory());
        let second = Services::from_configuration(Configuration::builtin_defaults());
        let scoped = Services::scoped(Some(Configuration::builtin_defaults()), None);
        let global = Services::global_event_manager();
        for services in [first, second, scoped] {
            assert!(services.events.same_as(&global));
        }
        // Only an explicit one, or that of the test services, is apart.
        assert!(!Services::in_memory().events.same_as(&global));
    }

    #[tokio::test]
    async fn the_storages_of_a_dropped_backend_are_not_served_again() {
        // Another backend may get the address of a dropped one, which keys the cache.
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryStorageBackend::new());
        let services = Services::with_configuration(Configuration::default(), backend.clone());
        let dataset = services.open_dataset(&StorageIdentifier::Default).await.unwrap();
        let address = Arc::as_ptr(&backend) as *const () as usize;
        let key = CacheKey::Alias(DEFAULT_STORAGE_ALIAS.to_owned());
        assert!(shared_storages().instances.lock().get(StorageKind::Dataset, address, &key).is_some());
        drop((services, backend));
        assert!(shared_storages().instances.lock().get(StorageKind::Dataset, address, &key).is_none());
        drop(dataset);
    }

    #[tokio::test]
    async fn a_backend_is_purged_once_however_many_services_use_it() {
        // JS keeps the purged mark on the backend, so every way to it purges it once.
        let backend = Arc::new(CountingBackend::default());
        let first = Services::with_configuration(Configuration::default(), backend.clone());
        let second = Services::with_configuration(Configuration::default(), backend.clone());
        first.purge_on_start().await.unwrap();
        second.purge_on_start().await.unwrap();
        assert_eq!(backend.purges.load(Ordering::SeqCst), 1);

        let other = Arc::new(CountingBackend::default());
        Services::with_configuration(Configuration::default(), other.clone()).purge_on_start().await.unwrap();
        assert_eq!(other.purges.load(Ordering::SeqCst), 1, "another backend is purged too");
    }

    #[tokio::test]
    async fn use_state_and_purge_default_storages_as_in_js() {
        let config = Configuration { purge_on_start: false, ..Configuration::default() };
        let services = Services::with_configuration(config, Arc::new(MemoryStorageBackend::new()));

        // `useState(name, default, { keyValueStoreName })`, and its default key.
        let store = StorageIdentifier::name("states");
        let state = services.use_state(None, &store, || 1_u32).await.unwrap();
        *state.lock() = 7;
        services.events.emit(crate::Event::PersistState { is_migrating: false });
        services.events.wait_for_all_listeners_to_complete().await;
        let saved: Option<u32> =
            services.open_key_value_store(&store).await.unwrap().get_value("CRAWLEE_GLOBAL_STATE").await.unwrap();
        assert_eq!(saved, Some(7));

        // `purgeDefaultStorages()` purges, whatever `purgeOnStart` says.
        let dataset = services.open_dataset(&StorageIdentifier::Default).await.unwrap();
        dataset.push_data(&serde_json::json!({ "a": 1 })).await.unwrap();
        services.purge_on_start().await.unwrap();
        assert_eq!(dataset.get_info().await.unwrap().item_count, 1, "purge_on_start is off");
        services.purge_default_storages().await.unwrap();
        assert_eq!(dataset.get_info().await.unwrap().item_count, 0);
    }

    #[tokio::test]
    async fn every_open_of_a_storage_shares_one_instance() {
        let (services, backend) = counting();

        let default = services.open_dataset(&StorageIdentifier::Default).await.unwrap();
        let alias = services.open_dataset(&StorageIdentifier::alias("__default__")).await.unwrap();
        assert!(default.same_storage(&alias));
        assert_eq!(backend.opened.load(Ordering::SeqCst), 1);

        let named = services.open_dataset(&StorageIdentifier::name("products")).await.unwrap();
        let id = named.get_info().await.unwrap().id;
        services.open_dataset(&StorageIdentifier::name("products")).await.unwrap();
        services.open_dataset(&StorageIdentifier::id(&id)).await.unwrap();
        assert_eq!(backend.opened.load(Ordering::SeqCst), 2);

        // Other kinds are cached separately.
        services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        assert_eq!(backend.opened.load(Ordering::SeqCst), 3);

        // Clones of the services share the cache, and so do the queues' caches.
        let queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
        queue.add_request("https://example.com", false).await.unwrap();
        let again = services.clone().open_request_queue(&StorageIdentifier::Default).await.unwrap();
        assert_eq!(backend.opened.load(Ordering::SeqCst), 4);
        assert!(again.add_request("https://example.com", false).await.unwrap().was_already_present);
        assert!(again.check_readiness().await.is_ok());
    }

    #[tokio::test]
    async fn a_dropped_storage_is_opened_anew() {
        let (services, backend) = counting();
        let named = services.open_dataset(&StorageIdentifier::name("products")).await.unwrap();
        named.drop_storage().await.unwrap();
        services.open_dataset(&StorageIdentifier::name("products")).await.unwrap();
        assert_eq!(backend.opened.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_name_cannot_also_be_an_alias() {
        let (services, _) = counting();
        services.open_dataset(&StorageIdentifier::name("shared")).await.unwrap();
        let err = services.open_dataset(&StorageIdentifier::alias("shared")).await.unwrap_err();
        assert!(err.to_string().contains("a named storage with the same identifier already exists"), "{err}");

        services.open_key_value_store(&StorageIdentifier::alias("run")).await.unwrap();
        let err = services.open_key_value_store(&StorageIdentifier::name("run")).await.unwrap_err();
        assert!(err.to_string().contains("an alias storage with the same identifier already exists"), "{err}");
    }

    /// A bare string opens the storage with that id if there is one, and the one with that name
    /// otherwise (`resolveStorageIdentifier`); storages know their id and name.
    #[tokio::test]
    async fn a_string_opens_a_storage_by_id_then_by_name() {
        let services = Services::in_memory();
        let named = services.open_dataset("products").await.unwrap();
        assert_eq!(named.name(), Some("products"));
        assert!(!named.id().is_empty() && named.id() != "products");

        let by_id = services.open_dataset(named.id()).await.unwrap();
        assert!(by_id.same_storage(&named));
        assert_eq!(by_id.id(), named.id());
        let by_name = services.open_dataset(&StorageIdentifier::name("products")).await.unwrap();
        assert!(by_name.same_storage(&named));

        let default = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        assert_eq!(default.name(), None);
        let queue = services.open_request_queue("jobs").await.unwrap();
        assert_eq!(queue.name(), Some("jobs"));
    }
}
