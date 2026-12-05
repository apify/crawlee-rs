//! The global services, set part by part. In a test binary of its own, as they are per process.

use std::sync::Arc;

use crawlee_core::storage::memory::MemoryStorageBackend;
use crawlee_core::{Configuration, EventManager, Services, StorageBackend};

#[test]
fn each_global_service_is_locked_once_read_or_set() {
    assert!(!Services::is_global_set());

    let configuration = Arc::new(Configuration::default());
    Services::set_global_configuration(configuration.clone()).unwrap();
    // The same instance again is fine, another is not.
    Services::set_global_configuration(configuration.clone()).unwrap();
    let error = Services::set_global_configuration(Configuration::default()).unwrap_err();
    assert_eq!(error.to_string(), "Service Configuration is already in use.");
    assert!(Services::is_global_set());

    // The storage is still free after the configuration was set.
    let storage: Arc<dyn StorageBackend> = Arc::new(MemoryStorageBackend::new());
    Services::set_global_storage(storage.clone()).unwrap();
    assert!(Arc::ptr_eq(&Services::global_storage(), &storage));
    assert!(Services::set_global_storage(Arc::new(MemoryStorageBackend::new())).is_err());

    // A crawler's own configuration keeps the global storage that is set.
    let scoped = Services::scoped(Some(Configuration::default()), None);
    assert!(Arc::ptr_eq(&scoped.storage, &storage));
    assert!(!Arc::ptr_eq(&scoped.configuration, &configuration));

    // Reading the event manager locks it too.
    let events = Services::global_event_manager();
    assert!(Services::set_global_event_manager(events.clone()).is_ok());
    assert!(Services::set_global_event_manager(EventManager::new(std::time::Duration::from_secs(60))).is_err());

    let global = Services::global();
    assert!(Arc::ptr_eq(&global.configuration, &configuration));
    assert!(Arc::ptr_eq(&global.storage, &storage));
    assert!(Services::set_global(Services::in_memory()).is_err());
}
