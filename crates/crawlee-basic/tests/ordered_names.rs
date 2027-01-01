//! What crawlers and components without an id are named by creation order, and who owns it
//! (`crawler-component-ids.test.ts` of Crawlee for JS, crawlee#4541).
//!
//! JS restarts by importing fresh modules. Here, the names of the run before the restart are written
//! to the record of the owners, as names that nothing in this process claims.

use std::sync::Arc;

use serde_json::{Map, Value, json};

use crawlee_basic::{
    BasicContext, BasicCrawler, BasicCrawlerBuilder, Identity, SessionPool, Statistics, ThrottledDomains,
    ThrottlingOptions, ThrottlingRequestManager,
};
use crawlee_core::{Request, RequestManager, Services, StorageIdentifier};

const OWNERS_KEY: &str = "CRAWLEE_PERSISTENCE_OWNERS";

/// The names depend on how many crawlers and components the process created before, so the tests
/// run one after another.
static IN_ORDER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn owners(services: &Services) -> Map<String, Value> {
    let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    store.get_value(OWNERS_KEY).await.unwrap().unwrap_or_default()
}

async fn record_owner(services: &Services, name: &str, owner: &str) {
    let mut owners = owners(services).await;
    owners.insert(name.to_owned(), json!(owner));
    let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    store.set_value(OWNERS_KEY, &owners).await.unwrap();
}

fn crawler(services: &Services) -> BasicCrawlerBuilder<Identity> {
    BasicCrawler::builder().services(services.clone())
}

fn with_route(services: &Services, label: &str) -> BasicCrawler {
    let crawler = crawler(services).build().unwrap();
    crawler.router().add_handler(label, |_ctx: BasicContext| async move { Ok(()) });
    crawler
}

fn error<T>(result: anyhow::Result<T>) -> String {
    result.err().expect("refused").to_string()
}

#[tokio::test]
async fn records_who_owns_each_name_of_a_crawler_without_an_id() {
    let _in_order = IN_ORDER.lock().await;
    let services = Services::in_memory();
    let crawler = with_route(&services, "LIST");
    // A route added before the first use counts, in sorted order.
    crawler.router().add_handler("DETAIL", |_ctx: BasicContext| async move { Ok(()) });
    crawler.router().add_default_handler(|_ctx: BasicContext| async move { Ok(()) });
    crawler.use_state(|| json!({})).await.unwrap();
    crawler.run(["https://a.dev/1"]).await.unwrap();

    let owners = owners(&services).await;
    let description = "BasicCrawler without an id with routes [DETAIL, LIST]";
    let (statistics, _) = owners.iter().find(|(name, _)| name.starts_with("CRAWLEE_CRAWLER_STATISTICS_")).unwrap();
    let pool = crawler.session_pool().downcast_ref::<SessionPool>().unwrap().persist_state_key();
    assert_eq!(owners[&format!("CRAWLEE_STATE_{}", crawler.id())], format!("useState() state of {description}"));
    assert_eq!(owners[statistics], format!("Statistics of {description}"));
    assert_eq!(owners[&pool], format!("SessionPool of {description}"));
    assert!(owners.values().any(|owner| *owner == format!("request queue of {description}")));
    assert_eq!(owners.len(), 4);
}

#[tokio::test]
async fn a_crawler_with_an_id_reopens_the_queue_recorded_for_it() {
    let _in_order = IN_ORDER.lock().await;
    let services = Services::in_memory();
    record_owner(&services, "__default__", "request queue of crawler 'second'").await;
    let default_queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
    default_queue.add_requests(vec![Request::new("https://a.dev/second")], false).await.unwrap();

    let first = crawler(&services).id("first").build().unwrap();
    assert_eq!(first.request_manager().await.unwrap().pending_count().await.unwrap(), 0, "not the queue of `second`");
    let second = crawler(&services).id("second").build().unwrap();
    assert_eq!(second.request_manager().await.unwrap().pending_count().await.unwrap(), 1);

    // The only thing of a crawler with an id that is named by creation order is its queue.
    second.use_state(|| json!({})).await.unwrap();
    let owners = owners(&services).await;
    assert_eq!(owners["__default_first__"], "request queue of crawler 'first'");
    assert_eq!(owners.len(), 2);
}

#[tokio::test]
async fn a_queue_or_state_of_a_crawler_with_other_routes_is_refused() {
    let _in_order = IN_ORDER.lock().await;
    let services = Services::in_memory();
    let detail = with_route(&services, "DETAIL");
    let listing = "BasicCrawler without an id with routes [LIST]";
    let queue = if detail.id() == "0" { "__default__".to_owned() } else { format!("__default_{}__", detail.id()) };
    record_owner(&services, &queue, &format!("request queue of {listing}")).await;
    let err = error(detail.request_manager().await);
    assert!(err.contains(&format!("'{queue}' belongs to the request queue of {listing}, not to this")), "{err}");

    let services = Services::in_memory();
    let detail = with_route(&services, "DETAIL");
    let key = format!("CRAWLEE_STATE_{}", detail.id());
    record_owner(&services, &key, &format!("useState() state of {listing}")).await;
    let err = error(detail.use_state(|| json!({})).await);
    assert!(err.contains(&format!("'{key}' belongs to the useState() state of {listing}")), "{err}");
}

#[tokio::test]
async fn a_moved_state_is_refused_unless_an_identical_crawler_may_own_it() {
    let _in_order = IN_ORDER.lock().await;
    let services = Services::in_memory();
    let owner = "useState() state of BasicCrawler without an id with routes [MOVED]";
    record_owner(&services, "CRAWLEE_STATE_before-the-restart", owner).await;

    let only = with_route(&services, "MOVED");
    let err = error(only.use_state(|| json!({})).await);
    let expected = format!("new 'CRAWLEE_STATE_{}' instead of its own 'CRAWLEE_STATE_before-the-restart'", only.id());
    assert!(err.contains(&expected), "{err}");

    let _twin = with_route(&services, "MOVED");
    only.use_state(|| json!({})).await.unwrap();
}

#[tokio::test]
async fn statistics_of_another_owner_are_neither_read_nor_written() {
    let _in_order = IN_ORDER.lock().await;
    let services = Services::in_memory();
    let standalone = Arc::new(Statistics::new());
    let key = standalone.persist_state_key();
    record_owner(&services, &key, "Statistics of BasicCrawler without an id with routes []").await;
    let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    store.set_value(&key, &json!({ "requestsFailed": 42 })).await.unwrap();

    let err = error(standalone.start_capturing(&services).await);
    assert!(err.contains(&format!("'{key}' belongs to the Statistics of BasicCrawler without an id")), "{err}");
    // The teardown a failed start runs must not write over the record of the other owner.
    standalone.stop_capturing().await;
    assert_eq!(store.get_value::<Value>(&key).await.unwrap(), Some(json!({ "requestsFailed": 42 })));
}

#[tokio::test]
async fn a_session_pool_of_another_owner_is_refused_every_time() {
    let _in_order = IN_ORDER.lock().await;
    let services = Services::in_memory();
    let pool = SessionPool::new(Default::default());
    record_owner(&services, &pool.persist_state_key(), "SessionPool of crawler").await;
    for _ in 0..2 {
        let err = pool.initialize(&services).await.unwrap_err().to_string();
        assert!(err.contains("not to this SessionPool created on its own"), "{err}");
    }
}

#[tokio::test]
async fn the_domain_queues_of_another_throttling_manager_are_refused() {
    let _in_order = IN_ORDER.lock().await;
    let services = Services::in_memory();
    let paced = crawler(&services).same_domain_delay(std::time::Duration::from_secs(1)).build().unwrap();
    paced.add_requests(["https://example.com"]).await.unwrap();
    let (name, owner) =
        owners(&services).await.into_iter().find(|(name, _)| name.starts_with("CRAWLEE_THROTTLED_DOMAINS_")).unwrap();
    assert_eq!(owner, "ThrottlingRequestManager of BasicCrawler without an id with routes []");

    let options = ThrottlingOptions { domains: ThrottledDomains::List(vec!["a.dev".into()]), ..Default::default() };
    let standalone = ThrottlingRequestManager::with_default_queue(options, &services).unwrap();
    let taken = format!("CRAWLEE_THROTTLED_DOMAINS_{}", standalone.id());
    assert_ne!(taken, name);
    record_owner(&services, &taken, owner.as_str().unwrap()).await;
    let err = standalone.add_request(Request::new("https://a.dev/1"), false).await.unwrap_err().to_string();
    assert!(err.contains(&format!("'{taken}' belongs to the ThrottlingRequestManager of BasicCrawler")), "{err}");
}

/// The place of a pacer in the creation order is where its crawler was created, not where it was
/// used first.
#[tokio::test]
async fn a_pacer_is_numbered_when_its_crawler_is_built() {
    let _in_order = IN_ORDER.lock().await;
    let services = Services::in_memory();
    let delay = std::time::Duration::from_secs(1);
    let first = crawler(&services).same_domain_delay(delay).build().unwrap();
    first.router().add_handler("FIRST", |_ctx: BasicContext| async move { Ok(()) });
    let second = crawler(&services).same_domain_delay(delay).build().unwrap();
    second.add_requests(["https://example.com/2"]).await.unwrap();
    first.add_requests(["https://example.com/1"]).await.unwrap();

    let owners = owners(&services).await;
    let number = |routes: &str| -> u64 {
        let owner = format!("ThrottlingRequestManager of BasicCrawler without an id with routes [{routes}]");
        let (name, _) = owners.iter().find(|(_, value)| **value == owner).unwrap();
        name.rsplit('_').next().unwrap().parse().unwrap()
    };
    assert!(number("FIRST") < number(""));
}
