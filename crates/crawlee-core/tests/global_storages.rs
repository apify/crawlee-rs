//! The static `Dataset` and `KeyValueStore` methods of JS, on the global services. In a test binary
//! of their own, as the global services are set once per process.

use crawlee_core::global_storages::dataset::{self, DatasetExportToOptions};
use crawlee_core::global_storages::key_value_store;
use crawlee_core::storage::backend::DatasetListOptions;
use crawlee_core::storage::dataset::DatasetExportOptions;
use crawlee_core::{Services, StorageIdentifier};
use serde_json::{Value, json};

#[tokio::test]
async fn statics_use_the_global_default_storages() {
    // Set by whichever test comes first.
    let _ = Services::set_global(Services::in_memory());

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

/// `exportTo` saves into the store `to_key_value_store` names, opened from the global services
/// (`toKVS`), as JSON or CSV.
#[tokio::test]
async fn datasets_export_to_a_key_value_store_as_json_and_csv() {
    let _ = Services::set_global(Services::in_memory());
    let dataset = dataset::open(&StorageIdentifier::Name("export-source".to_owned())).await.unwrap();
    let target = StorageIdentifier::Name("export-target".to_owned());
    let to_target = |export: DatasetExportOptions| DatasetExportToOptions {
        to_key_value_store: target.clone(),
        export,
        ..Default::default()
    };
    let store = key_value_store::open(&target).await.unwrap();

    dataset.export_to_csv("EMPTY", to_target(DatasetExportOptions::default())).await.unwrap();
    let empty = store.get_record("EMPTY").await.unwrap().unwrap();
    assert_eq!((&empty.value[..], empty.content_type.as_deref()), (&b""[..], Some("text/csv")));

    dataset
        .push_data(&json!([
            { "a": "x,y", "b": true, "c": 1.5 },
            { "a": "say \"hi\"", "b": false, "d": { "e": [1] } },
            { "a": null, "c": "line\nbreak" },
        ]))
        .await
        .unwrap();
    let items = dataset.export_to_csv("CSV", to_target(DatasetExportOptions::default())).await.unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(
        store.get_text("CSV").await.unwrap().unwrap(),
        "a,b,c\n\"x,y\",1,1.5\n\"say \"\"hi\"\"\",,\n,,\"line\nbreak\"\n"
    );
    let all_keys = DatasetExportOptions { collect_all_keys: true, ..Default::default() };
    dataset.export_to_csv("ALL", to_target(all_keys)).await.unwrap();
    assert!(store.get_text("ALL").await.unwrap().unwrap().starts_with("a,b,c,d\n"));
    assert!(store.get_text("ALL").await.unwrap().unwrap().contains(",\"{\"\"e\"\":[1]}\"\n"));

    dataset.export_to_json("JSON", to_target(DatasetExportOptions::default())).await.unwrap();
    let record = store.get_record("JSON").await.unwrap().unwrap();
    assert_eq!(record.content_type.as_deref(), Some(crawlee_core::storage::key_value_store::CONTENT_TYPE_JSON));
    assert_eq!(store.get_value::<Vec<Value>>("JSON").await.unwrap().unwrap().len(), 3);

    let err = dataset.export_to("X", to_target(DatasetExportOptions::default()), "text/html").await.unwrap_err();
    assert_eq!(err.to_string(), "Unsupported content type: text/html");
}
