//! The static `Dataset` and `KeyValueStore` methods of JS, on the global services. In a test binary
//! of their own, as the global services are set once per process.

use crawlee_core::global_storages::dataset::{self, DatasetExportToOptions};
use crawlee_core::global_storages::key_value_store;
use crawlee_core::storage::backend::DatasetListOptions;
use crawlee_core::{Services, StorageIdentifier};
use serde_json::{Value, json};

#[tokio::test]
async fn statics_use_the_global_default_storages() {
    Services::set_global(Services::in_memory()).unwrap();

    dataset::push_data(&json!([{ "n": 1 }, { "n": 2 }])).await.unwrap();
    let page = dataset::get_data::<Value>(DatasetListOptions::default()).await.unwrap();
    assert_eq!(page.items, [json!({ "n": 1 }), json!({ "n": 2 })]);
    let same = Services::global().open_dataset(&StorageIdentifier::Default).await.unwrap();
    assert_eq!(same.get_info().await.unwrap().item_count, 2);

    dataset::export_to_csv("OUT", DatasetExportToOptions::default()).await.unwrap();
    let record = key_value_store::get_record("OUT").await.unwrap().unwrap();
    assert_eq!(&record.value[..], b"n\n1\n2\n");

    let named = StorageIdentifier::Name("exports".to_owned());
    dataset::export_to_json("OUT", DatasetExportToOptions { to_key_value_store: named.clone(), ..Default::default() })
        .await
        .unwrap();
    let store = key_value_store::open(&named).await.unwrap();
    assert_eq!(store.get_value::<Value>("OUT").await.unwrap(), Some(json!([{ "n": 1 }, { "n": 2 }])));

    key_value_store::set_value("GREETING", "hi").await.unwrap();
    assert!(key_value_store::record_exists("GREETING").await.unwrap());
    assert_eq!(key_value_store::get_value::<String>("GREETING").await.unwrap().as_deref(), Some("hi"));
    key_value_store::set_value("GREETING", &None::<String>).await.unwrap();
    assert!(!key_value_store::record_exists("GREETING").await.unwrap());

    let state = key_value_store::get_auto_saved_value("STATE", || json!({ "count": 0 })).await.unwrap();
    assert_eq!(*state.lock(), json!({ "count": 0 }));
}
