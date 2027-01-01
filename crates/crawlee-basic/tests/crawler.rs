//! Behavior of the task loop and the retry logic, mirroring the semantics of Crawlee for JS.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use serde_json::{Value, json};

use crawlee_basic::{BasicContext, BasicCrawler, CrawlerSession, Router, Session, SessionPool, TransformedRequest};
use crawlee_core::errors::{CriticalError, NonRetryableError, RetryRequestError, SessionError};
use crawlee_core::storage::backend::RequestQueueOperationInfo;
use crawlee_core::storage::batched_adds::{
    AddRequestsBatchedOptions, AddRequestsBatchedResult, InProgressBatches, drain_request_batches,
};
use crawlee_core::{
    Configuration, Request, RequestLoader, RequestManager, RequestQueue, Services, StorageError, StorageIdentifier,
    StorageResult,
};
use crawlee_http_client::{CookieJar, MemoryCookieJar};

fn services() -> Services {
    Services::in_memory()
}

async fn items(crawler: &BasicCrawler) -> Vec<Value> {
    crawler.get_data(Default::default()).await.unwrap().items
}

#[tokio::test]
async fn handles_every_request_once() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(move |ctx: BasicContext| {
            let log = log.clone();
            async move {
                log.lock().push(ctx.request().url.clone());
                ctx.push_data(&json!({ "url": ctx.request().url })).await?;
                Ok(())
            }
        })
        .build()
        .unwrap();

    let stats =
        crawler.run(["https://a.dev/1", "https://a.dev/2", "https://a.dev/2/", "https://a.dev/3"]).await.unwrap();

    assert_eq!(stats.requests_succeeded, 3, "the trailing-slash duplicate is deduplicated");
    assert_eq!(stats.requests_failed, 0);
    let mut seen = seen.lock().clone();
    seen.sort();
    assert_eq!(seen, ["https://a.dev/1", "https://a.dev/2", "https://a.dev/3"]);
    assert_eq!(items(&crawler).await.len(), 3);
}

#[tokio::test]
async fn run_starts_crawling_after_the_first_batch_and_adds_the_rest_in_the_background() {
    // As in Crawlee for JS, `run` adds the first 1000 requests, starts crawling, and adds the rest
    // in batches of 1000 with a pause of 1 s after each.
    let handled = Arc::new(AtomicUsize::new(0));
    let first_handled_after = Arc::new(Mutex::new(None));
    let started = std::time::Instant::now();
    let (counter, first) = (handled.clone(), first_handled_after.clone());
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(move |_ctx: BasicContext| {
            let (counter, first) = (counter.clone(), first.clone());
            async move {
                first.lock().get_or_insert(started.elapsed());
                counter.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        })
        .build()
        .unwrap();

    let urls: Vec<String> = (0..2500).map(|i| format!("https://a.dev/{i}")).collect();
    let stats = crawler.run(urls).await.unwrap();

    assert_eq!(stats.requests_succeeded, 2500, "the background batches are crawled too");
    assert_eq!(handled.load(Ordering::Relaxed), 2500);
    // The last batch lands after about 1 s; the first request is handled well before.
    assert!(first_handled_after.lock().unwrap() < Duration::from_millis(900));
}

#[tokio::test]
async fn add_requests_returns_after_the_first_batch() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();

    let urls: Vec<String> = (0..1500).map(|i| format!("https://a.dev/{i}")).collect();
    let result = crawler.add_requests(urls).await.unwrap();
    assert_eq!(result.added_requests.len(), 1000);
    let rest = result.wait_for_all_requests_to_be_added.expect("a background batch");
    assert_eq!(rest.await.unwrap().unwrap().len(), 500);
}

#[tokio::test]
async fn add_requests_filters_each_batch_as_it_is_read() {
    let (skipped, on_skipped) = skip_log();
    let crawler = BasicCrawler::builder()
        .services(services())
        .on_skipped_request(on_skipped)
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();

    let options = crawlee_basic::CrawlerAddRequestsOptions {
        batch_size: 1,
        wait_between_batches: Duration::from_millis(10),
        ..crawlee_basic::CrawlerAddRequestsOptions::new().exclude(["https://a.dev/skip*"])
    };
    let urls =
        ["https://a.dev/1", "https://a.dev/skip-1", "https://a.dev/2", "https://a.dev/3", "https://a.dev/skip-2"];
    let result = crawler.add_requests_with_options(urls, options).await.unwrap();
    assert_eq!(result.added_requests.len(), 1);
    let first: Vec<String> = skipped.lock().iter().map(|(url, _)| url.clone()).collect();
    assert_eq!(first, ["https://a.dev/skip-1"], "read up to the second batch");

    let rest = result.wait_for_all_requests_to_be_added.expect("background batches");
    assert_eq!(rest.await.unwrap().unwrap().len(), 2);
    let all: Vec<String> = skipped.lock().iter().map(|(url, _)| url.clone()).collect();
    assert_eq!(all, ["https://a.dev/skip-1", "https://a.dev/skip-2"]);
}

/// `createRequestOptions` in JS: a URL that does not parse is dropped without failing the call,
/// and a relative one is resolved against the base URL.
#[tokio::test]
async fn adding_requests_drops_bad_urls_and_resolves_relative_ones() {
    let seen: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
    let log = seen.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(move |ctx: BasicContext| {
            let log = log.clone();
            async move {
                log.lock().push((ctx.request().url.clone(), ctx.request().unique_key.clone()));
                Ok(())
            }
        })
        .build()
        .unwrap();

    crawler.run(["https://a.dev/", "not a url"]).await.unwrap();
    assert_eq!(*seen.lock(), [("https://a.dev/".to_owned(), "https://a.dev".to_owned())]);

    seen.lock().clear();
    let options =
        crawlee_basic::CrawlerAddRequestsOptions::new().base_url(url::Url::parse("https://a.dev/list/").unwrap());
    let result = crawler.add_requests_with_options(["/page/2", "http://[bad"], options).await.unwrap();
    assert_eq!(result.added_requests.len(), 1);
    crawler.run(Vec::<String>::new()).await.unwrap();
    assert_eq!(*seen.lock(), [("https://a.dev/page/2".to_owned(), "https://a.dev/page/2".to_owned())]);
}

/// A request keeps the strategy it already had, as JS's `Request` constructor does (`??=`).
#[tokio::test]
async fn adding_a_request_keeps_its_strategy() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(move |ctx: BasicContext| {
            let log = log.clone();
            async move {
                log.lock().push(ctx.request().crawlee.enqueue_strategy);
                Ok(())
            }
        })
        .build()
        .unwrap();
    let mut request = Request::new("https://a.dev/");
    request.crawlee.enqueue_strategy = Some(crawlee_core::EnqueueStrategy::SameHostname);
    crawler.add_requests([request]).await.unwrap();
    crawler.run(Vec::<Request>::new()).await.unwrap();
    assert_eq!(*seen.lock(), [Some(crawlee_core::EnqueueStrategy::SameHostname)]);
}

/// The labels and unique keys `requests` are stored with when they are added with `options`.
async fn stored(requests: Vec<Request>, options: crawlee_basic::CrawlerAddRequestsOptions) -> Vec<(String, String)> {
    let crawler = noop_crawler().services(services()).build().unwrap();
    crawler.add_requests_with_options(requests, options).await.unwrap();
    let manager = crawler.request_manager().await.unwrap();
    let mut stored = Vec::new();
    while let Some(request) = manager.fetch_next_request().await.unwrap() {
        stored.push((request.label().unwrap_or_default().to_owned(), request.unique_key));
    }
    stored
}

/// The `label` option of a source wins over the label of the call; a label in its `user_data`
/// does not, as in JS.
#[tokio::test]
async fn the_label_a_request_is_built_with_wins_over_the_label_of_the_call() {
    let mut set_later = Request::new("https://a.dev/2");
    set_later.set_label("OWN");
    let requests = vec![
        Request::builder("https://a.dev/1").label("OWN").build().unwrap(),
        set_later,
        Request::builder("https://a.dev/3").user_data(&json!({ "label": "OWN" })).unwrap().build().unwrap(),
        Request::new("https://a.dev/4"),
    ];
    let mut options = crawlee_basic::CrawlerAddRequestsOptions::new().label("CALL");
    options.user_data = json!({ "label": "DATA" }).as_object().cloned();
    let labels: Vec<String> = stored(requests, options).await.into_iter().map(|(label, _)| label).collect();
    assert_eq!(labels, ["OWN", "CALL", "CALL", "CALL"]);
}

/// The unique key of a transformed request is computed anew, with the options of the source.
#[tokio::test]
async fn a_transform_keeps_the_unique_key_options() {
    let extended = || Request::builder("https://a.dev/post").method("POST").use_extended_unique_key(true);
    let requests = vec![
        Request::builder("https://a.dev/1#x").keep_url_fragment(true).build().unwrap(),
        Request::builder("https://a.dev/2").keep_url_fragment(true).build().unwrap(),
        extended().payload("a").build().unwrap(),
        Request::builder("https://a.dev/3").unique_key("mine").build().unwrap(),
    ];
    let options = crawlee_basic::CrawlerAddRequestsOptions::new().transform(|mut request| {
        request.url.push_str("#y");
        request.payload = request.payload.map(|payload| payload + "b");
        TransformedRequest::Options(request)
    });
    let keys: Vec<String> = stored(requests, options).await.into_iter().map(|(_, key)| key).collect();
    let post = extended().payload("ab").build().unwrap().unique_key;
    assert_eq!(keys, ["https://a.dev/1#x#y", "https://a.dev/2#y", &post, "mine"]);
}

/// A request queue whose batches after the first fail to be added.
struct LaterBatchesFail(RequestQueue);

#[async_trait::async_trait]
impl RequestLoader for LaterBatchesFail {
    async fn fetch_next_request(&self) -> StorageResult<Option<Request>> {
        self.0.fetch_next_request().await
    }

    async fn mark_request_as_handled(&self, request: &mut Request) -> StorageResult<Option<RequestQueueOperationInfo>> {
        self.0.mark_request_as_handled(request).await
    }

    async fn check_readiness(&self) -> StorageResult<crawlee_core::RequestSourceStatus> {
        self.0.check_readiness().await
    }

    async fn handled_count(&self) -> StorageResult<u64> {
        self.0.handled_count().await
    }

    async fn pending_count(&self) -> StorageResult<u64> {
        self.0.pending_count().await
    }
}

#[async_trait::async_trait]
impl RequestManager for LaterBatchesFail {
    async fn add_request(
        &self,
        request: Request,
        forefront: bool,
    ) -> crawlee_core::StorageResult<crawlee_core::storage::backend::RequestQueueOperationInfo> {
        self.0.add_request(request, forefront).await
    }

    async fn add_requests_batched(
        &self,
        requests: crawlee_core::storage::batched_adds::RequestStream,
        options: AddRequestsBatchedOptions,
    ) -> StorageResult<AddRequestsBatchedResult> {
        let queue = self.0.clone();
        let process = move |batch: Vec<Request>, first: bool| {
            let queue = queue.clone();
            async move {
                if !first {
                    return Err(StorageError::Backend("the storage is gone".into()));
                }
                Ok(queue.add_requests(batch, false).await?.processed_requests)
            }
        };
        drain_request_batches(requests, &options, &InProgressBatches::default(), process).await
    }

    async fn reclaim_request(
        &self,
        request: &Request,
        forefront: bool,
    ) -> StorageResult<Option<RequestQueueOperationInfo>> {
        self.0.reclaim_request(request, forefront).await
    }

    fn record_pacing_signal(&self, signal: &crawlee_core::PacingSignal) -> crawlee_core::errors::StorageResult<bool> {
        self.0.record_pacing_signal(signal)
    }
}

/// Collects the messages of the errors (and apart, the warnings) logged while it is the default
/// subscriber.
#[derive(Clone, Default)]
struct ErrorLog(Arc<Mutex<Vec<String>>>, Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for ErrorLog {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let messages = match *event.metadata().level() {
            tracing::Level::ERROR => &self.0,
            tracing::Level::WARN => &self.1,
            _ => return,
        };
        let mut message = Message(String::new());
        event.record(&mut message);
        messages.lock().push(message.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test]
async fn the_nothing_processed_warning_is_logged_once_per_crawler() {
    let log = ErrorLog::default();
    let _subscriber = tracing::subscriber::set_default(log.clone());
    let services = services();
    let crawler = noop_crawler().services(services.clone()).build().unwrap();
    crawler.run(["https://a.dev/"]).await.unwrap();
    let warned =
        || log.1.lock().iter().filter(|message| message.starts_with("This crawl processed no requests")).count();
    for _ in 0..2 {
        crawler.run(["https://a.dev/"]).await.unwrap();
    }
    assert_eq!(warned(), 1, "once for this crawler");
    let other = noop_crawler().services(services).build().unwrap();
    for _ in 0..3 {
        other.run(["https://a.dev/"]).await.unwrap();
    }
    assert_eq!(warned(), 2, "and once for another");
}

/// The requests of a background batch that could not be added are not lost silently.
#[tokio::test(start_paused = true)]
async fn a_failed_background_batch_of_run_is_logged_as_an_error() {
    let log = ErrorLog::default();
    let _subscriber = tracing::subscriber::set_default(log.clone());
    let services = services();
    let queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
    let crawler = BasicCrawler::builder()
        .services(services)
        .request_manager(Arc::new(LaterBatchesFail(queue)))
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();

    let options = crawlee_basic::CrawlerAddRequestsOptions { batch_size: 1, ..Default::default() };
    let stats = crawler.run_with_options(["https://a.dev/1", "https://a.dev/2"], options).await.unwrap();
    assert_eq!(stats.requests_succeeded, 1);
    // Returns once every task is idle, the background batch and whatever awaits it included.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let errors = log.0.lock().clone();
    let logged = errors.iter().filter(|message| message.contains("the storage is gone")).count();
    assert_eq!(logged, 1, "{errors:#?}");
}

#[tokio::test]
async fn skip_request_marks_the_request_handled_without_retries_or_failures() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = attempts.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(3)
        .request_handler(move |ctx: BasicContext| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                if ctx.request().url.ends_with("/skip") {
                    return Err(ctx.skip_request(Some("not interesting")));
                }
                ctx.push_data(&json!({ "url": ctx.request().url })).await?;
                Ok(())
            }
        })
        .build()
        .unwrap();

    let stats = crawler.run(["https://a.dev/skip", "https://a.dev/keep"]).await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 2, "the skipped request is not retried");
    assert_eq!(
        (stats.requests_succeeded, stats.requests_failed),
        (1, 0),
        "a skipped request neither succeeds nor fails"
    );
    assert_eq!(items(&crawler).await.len(), 1);
}

#[tokio::test]
async fn retries_then_fails_and_rolls_back_writes() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let failed = Arc::new(Mutex::new(None::<Request>));
    let counter = attempts.clone();
    let failed_slot = failed.clone();

    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(2)
        .request_handler(move |ctx: BasicContext| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                ctx.push_data(&json!({ "never": "committed" })).await?;
                anyhow::bail!("boom {}", ctx.request().retry_count)
            }
        })
        .failed_request_handler(move |ctx: BasicContext, error: Arc<anyhow::Error>| {
            let failed_slot = failed_slot.clone();
            async move {
                ctx.push_data(&json!({ "failed": ctx.request().url, "error": error.to_string() })).await?;
                *failed_slot.lock() = Some(ctx.request().clone());
                Ok(())
            }
        })
        .build()
        .unwrap();

    let stats = crawler.run(["https://a.dev/x"]).await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 3, "1 attempt + 2 retries");
    assert_eq!(stats.requests_failed, 1);
    // One finished request that needed retries, however many (`requestsRetries` of JS).
    assert_eq!(crawler.statistics().state().requests_retries, 1);
    assert_eq!(stats.retry_histogram, vec![0, 0, 1]);

    let failed = failed.lock().clone().unwrap();
    assert_eq!(failed.retry_count, 2);
    assert_eq!(failed.error_messages, ["boom 0", "boom 1", "boom 2"]);
    assert!(failed.handled_at.is_some());

    // Only the failed-request handler's write survives.
    assert_eq!(items(&crawler).await, vec![json!({ "failed": "https://a.dev/x", "error": "boom 2" })]);
}

#[tokio::test]
async fn error_handler_changes_are_kept_for_the_retry() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(|ctx: BasicContext| async move {
            if ctx.request().user_data.get("fixed").is_none() {
                anyhow::bail!("needs fixing");
            }
            ctx.push_data(&json!({ "ok": true })).await?;
            Ok(())
        })
        .error_handler(|mut ctx: BasicContext, _error: Arc<anyhow::Error>| async move {
            ctx.request_mut().user_data.insert("fixed".into(), json!(true));
            Ok(())
        })
        .build()
        .unwrap();

    let stats = crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!((stats.requests_succeeded, crawler.statistics().state().requests_retries), (1, 1));
}

#[tokio::test]
async fn error_handlers_see_the_data_of_their_attempt() {
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let (in_error_handler, in_failed_request_handler) = (seen.clone(), seen.clone());

    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(1)
        .request_handler(|ctx: BasicContext| async move {
            // A retry starts without the data of the attempt before it.
            assert_eq!(ctx.unpersisted_state::<u32>(), None);
            ctx.set_unpersisted_state(ctx.request().retry_count + 10);
            anyhow::bail!("boom")
        })
        .error_handler(move |ctx: BasicContext, _error: Arc<anyhow::Error>| {
            let seen = in_error_handler.clone();
            async move {
                seen.lock().push(format!("error {:?}", ctx.unpersisted_state::<u32>()));
                Ok(())
            }
        })
        .failed_request_handler(move |ctx: BasicContext, _error: Arc<anyhow::Error>| {
            let seen = in_failed_request_handler.clone();
            async move {
                seen.lock().push(format!("failed {:?}", ctx.unpersisted_state::<u32>()));
                Ok(())
            }
        })
        .build()
        .unwrap();

    let stats = crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(stats.requests_failed, 1);
    assert_eq!(*seen.lock(), ["error Some(10)", "failed Some(11)"]);
}

#[tokio::test]
async fn deferred_cleanups_run_after_the_error_handlers_in_reverse_order() {
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let (in_handler, in_error_handler) = (seen.clone(), seen.clone());

    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(1)
        .request_handler(move |ctx: BasicContext| {
            let seen = in_handler.clone();
            async move {
                let attempt = ctx.request().retry_count;
                for n in [1, 2] {
                    let seen = seen.clone();
                    ctx.register_deferred_cleanup(async move {
                        seen.lock().push(format!("cleanup {attempt}.{n}"));
                        // A failing cleanup does not stop the others.
                        anyhow::bail!("cleanup failed")
                    });
                }
                seen.lock().push(format!("handler {attempt} {}", ctx.id().len()));
                if attempt == 0 {
                    anyhow::bail!("boom")
                }
                Ok(())
            }
        })
        .error_handler(move |ctx: BasicContext, _error: Arc<anyhow::Error>| {
            let seen = in_error_handler.clone();
            async move {
                let seen_in_cleanup = seen.clone();
                ctx.register_deferred_cleanup(async move {
                    seen_in_cleanup.lock().push("cleanup of the error handler".into());
                    Ok(())
                });
                seen.lock().push("error handler".into());
                Ok(())
            }
        })
        .build()
        .unwrap();

    let stats = crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(stats.requests_succeeded, 1);
    assert_eq!(
        *seen.lock(),
        [
            "handler 0 10",
            "error handler",
            "cleanup of the error handler",
            "cleanup 0.2",
            "cleanup 0.1",
            "handler 1 10",
            "cleanup 1.2",
            "cleanup 1.1",
        ]
    );
}

#[tokio::test]
async fn pipeline_cleanups_get_the_failure_after_the_error_handlers() {
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let (in_handler, in_error_handler) = (seen.clone(), seen.clone());

    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(1)
        .request_handler(move |ctx: BasicContext| {
            let seen = in_handler.clone();
            async move {
                let attempt = ctx.request().retry_count;
                let in_cleanup = seen.clone();
                ctx.on_cleanup(move |failure: crawlee_basic::CleanupFailure| async move {
                    let failure = failure.map(|error| format!("{error:#}"));
                    in_cleanup.lock().push(format!("cleanup {attempt}: {failure:?}"));
                    Ok(())
                });
                if attempt == 0 {
                    anyhow::bail!("boom")
                }
                Ok(())
            }
        })
        .error_handler(move |_ctx: BasicContext, _error: Arc<anyhow::Error>| {
            let seen = in_error_handler.clone();
            async move {
                seen.lock().push("error handler".into());
                Ok(())
            }
        })
        .build()
        .unwrap();

    crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(*seen.lock(), ["error handler", "cleanup 0: Some(\"boom\")", "cleanup 1: None"]);
}

#[tokio::test]
async fn a_session_error_of_the_error_handler_takes_the_error_flow_again() {
    let calls = Arc::new(AtomicUsize::new(0));
    let in_error_handler = calls.clone();
    let failed: Arc<Mutex<Vec<String>>> = Arc::default();
    let in_failed_handler = failed.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(1)
        .request_handler(|_ctx: BasicContext| async { anyhow::bail!("boom") })
        .error_handler(move |_ctx: BasicContext, _error: Arc<anyhow::Error>| {
            let calls = in_error_handler.clone();
            async move {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(SessionError::new("rotate").into());
                }
                Ok(())
            }
        })
        .failed_request_handler(move |ctx: BasicContext, error: Arc<anyhow::Error>| {
            let failed = in_failed_handler.clone();
            async move {
                failed.lock().push(format!("{} {}", ctx.request().retry_count, error));
                Ok(())
            }
        })
        .build()
        .unwrap();

    // JS: the `SessionError` reaches the catch of `runTaskFunction`, which retries the request
    // (the error handler sees it again) instead of stopping the crawl.
    crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(*failed.lock(), ["1 boom"]);
}

#[tokio::test]
async fn a_fatal_error_leaves_the_other_running_requests_to_finish() {
    let (done, finished) = tokio::sync::oneshot::channel::<()>();
    let done = Arc::new(Mutex::new(Some(done)));
    let crawler = BasicCrawler::builder()
        .services(services())
        .min_concurrency(2)
        .request_handler(move |ctx: BasicContext| {
            let done = done.clone();
            async move {
                if ctx.request().url.ends_with("/fatal") {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    return Err(CriticalError::new("stop everything").into());
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
                if let Some(done) = done.lock().take() {
                    let _ = done.send(());
                }
                Ok(())
            }
        })
        .build()
        .unwrap();

    // JS: `AutoscaledPool` rejects its promise and leaves the running tasks be.
    crawler.run(["https://a.dev/slow", "https://a.dev/fatal"]).await.unwrap_err();
    tokio::time::timeout(Duration::from_secs(5), finished)
        .await
        .expect("the slow request still finishes")
        .expect("the slow request is not cancelled");
}

#[tokio::test]
async fn a_failing_pipeline_cleanup_stops_the_crawl() {
    let ran: Arc<Mutex<Vec<u32>>> = Arc::default();
    let log = ran.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(move |ctx: BasicContext| {
            let log = log.clone();
            async move {
                let first = log.clone();
                ctx.on_cleanup(move |_| async move {
                    first.lock().push(1);
                    Ok(())
                });
                ctx.on_cleanup(|_| async { anyhow::bail!("cannot close") });
                Ok(())
            }
        })
        .build()
        .unwrap();

    let error = crawler.run(["https://a.dev/"]).await.unwrap_err();
    assert!(error.chain().any(|cause| cause.is::<crawlee_basic::ContextPipelineCleanupError>()), "{error:#}");
    assert!(format!("{error:#}").contains("cannot close"), "{error:#}");
    assert!(ran.lock().is_empty(), "the cleanups registered before the failing one are skipped");
}

#[tokio::test]
async fn context_id_is_per_attempt_and_shared_with_its_error_handler() {
    let ids: Arc<Mutex<Vec<String>>> = Arc::default();
    let (in_handler, in_error_handler, in_failed_request_handler) = (ids.clone(), ids.clone(), ids.clone());

    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(1)
        .request_handler(move |ctx: BasicContext| {
            let ids = in_handler.clone();
            async move {
                ids.lock().push(ctx.id().to_owned());
                anyhow::bail!("boom")
            }
        })
        .error_handler(move |ctx: BasicContext, _error: Arc<anyhow::Error>| {
            let ids = in_error_handler.clone();
            async move {
                ids.lock().push(ctx.id().to_owned());
                Ok(())
            }
        })
        .failed_request_handler(move |ctx: BasicContext, _error: Arc<anyhow::Error>| {
            let ids = in_failed_request_handler.clone();
            async move {
                ids.lock().push(ctx.id().to_owned());
                Ok(())
            }
        })
        .build()
        .unwrap();

    crawler.run(["https://a.dev/"]).await.unwrap();
    let ids = ids.lock();
    // Two attempts, each seen by its handler and by its error handler or failed request handler.
    assert_eq!(ids.len(), 4);
    assert_eq!(ids[0], ids[1]);
    assert_eq!(ids[2], ids[3]);
    assert_ne!(ids[0], ids[2]);
}

#[tokio::test]
async fn context_opens_other_key_value_stores_and_writes_to_them_transactionally() {
    let services = services();
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .max_request_retries(1)
        .request_handler(|ctx: BasicContext| async move {
            let store = ctx.get_key_value_store(&StorageIdentifier::name("other")).await?;
            let attempt = ctx.request().retry_count;
            store.set_value(&format!("attempt-{attempt}"), &attempt).await?;
            // The attempt sees its own write before the commit.
            assert_eq!(store.get_value::<u32>(&format!("attempt-{attempt}")).await?, Some(attempt));
            if attempt == 0 {
                anyhow::bail!("boom")
            }
            Ok(())
        })
        .build()
        .unwrap();

    crawler.run(["https://a.dev/"]).await.unwrap();
    let store = services.open_key_value_store(&StorageIdentifier::name("other")).await.unwrap();
    // The write of the failed attempt was rolled back.
    assert_eq!(store.get_value::<u32>("attempt-0").await.unwrap(), None);
    assert_eq!(store.get_value::<u32>("attempt-1").await.unwrap(), Some(1));
}

/// The router checks a request against its typed route before the middlewares, as JS's
/// `#validateRequest`: they see the parsed `user_data`, and do not run for an invalid one.
#[tokio::test]
async fn router_middlewares_run_after_the_user_data_is_validated() {
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Detail {
        sku: u32,
        #[serde(default = "usd")]
        currency: String,
    }
    fn usd() -> String {
        "USD".to_owned()
    }
    let seen: Arc<Mutex<Vec<Value>>> = Arc::default();
    let router = Router::<BasicContext>::new();
    let log = seen.clone();
    router.use_middleware(move |ctx: BasicContext| {
        log.lock().push(Value::Object(ctx.request().user_data.clone()));
        async move { Ok(ctx) }
    });
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(0)
        .request_handler(router.clone())
        .build()
        .unwrap();
    // Added before the typed route exists, so not checked when added.
    let detail = |url: &str, user_data: Value| {
        Request::builder(url).label("DETAIL").user_data(&user_data).unwrap().build().unwrap()
    };
    crawler
        .add_requests([detail("https://a.dev/ok", json!({ "sku": 1 })), detail("https://a.dev/bad", json!({}))])
        .await
        .unwrap();
    router.add_typed_handler("DETAIL", |_ctx: BasicContext, _detail: Detail| async move { Ok(()) });

    let stats = crawler.run(Vec::<String>::new()).await.unwrap();
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (1, 1));
    assert_eq!(*seen.lock(), [json!({ "sku": 1, "currency": "USD", "label": "DETAIL" })]);
}

#[tokio::test]
async fn router_middlewares_run_in_order_before_the_route() {
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let router = || {
        let router = Router::<BasicContext>::new();
        for name in ["first", "second"] {
            let seen = seen.clone();
            router.use_middleware(move |mut ctx: BasicContext| {
                let seen = seen.clone();
                async move {
                    seen.lock().push(format!("{name} {}", ctx.request().url));
                    // The route was chosen before: changing the label does not reroute.
                    ctx.request_mut().set_label("OTHER");
                    if ctx.request().url.ends_with("/stop") {
                        anyhow::bail!("stopped by {name}");
                    }
                    Ok(ctx)
                }
            });
        }
        let in_route = seen.clone();
        router.add_handler("DETAIL", move |ctx: BasicContext| {
            let seen = in_route.clone();
            async move {
                seen.lock().push(format!("DETAIL {} {:?}", ctx.request().url, ctx.request().label()));
                Ok(())
            }
        });
        router
    };
    let crawler = || {
        BasicCrawler::builder().services(services()).max_request_retries(0).request_handler(router()).build().unwrap()
    };

    let stats = crawler()
        .run([
            Request::builder("https://a.dev/ok").label("DETAIL").build().unwrap(),
            Request::builder("https://a.dev/stop").label("DETAIL").build().unwrap(),
        ])
        .await
        .unwrap();
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (1, 1));
    let mut lines = seen.lock().clone();
    lines.sort();
    assert_eq!(
        lines,
        [
            "DETAIL https://a.dev/ok Some(\"OTHER\")",
            "first https://a.dev/ok",
            "first https://a.dev/stop",
            "second https://a.dev/ok",
        ]
    );

    // Without a route, the run fails (`MissingRouteError` is critical), after the middlewares ran.
    seen.lock().clear();
    assert!(crawler().run(["https://a.dev/missing"]).await.is_err());
    assert_eq!(*seen.lock(), ["first https://a.dev/missing", "second https://a.dev/missing"]);
}

#[tokio::test]
async fn statistics_are_saved_where_and_if_their_options_say() {
    use crawlee_basic::Statistics;

    let services = services();
    let statistics = Arc::new(
        Statistics::with_id("custom")
            .with_key_value_store(services.open_key_value_store(&StorageIdentifier::name("stats")).await.unwrap())
            .with_log_message("Mine"),
    );
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .statistics(statistics.clone())
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();
    crawler.run(["https://a.dev/"]).await.unwrap();
    let key = statistics.persist_state_key();
    let store = services.open_key_value_store(&StorageIdentifier::name("stats")).await.unwrap();
    let saved: Value = store.get_value(&key).await.unwrap().unwrap();
    assert_eq!(saved["requestsSucceeded"], 1);
    let default_store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    assert!(default_store.get_value::<Value>(&key).await.unwrap().is_none());

    // Without persistence, nothing is saved.
    let services = self::services();
    let statistics = Arc::new(Statistics::with_id("off").with_persistence_enabled(false));
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .statistics(statistics.clone())
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();
    crawler.run(["https://a.dev/"]).await.unwrap();
    let default_store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    assert!(default_store.get_value::<Value>(&statistics.persist_state_key()).await.unwrap().is_none());
}

#[tokio::test]
async fn a_failing_after_commit_callback_fails_the_request_without_a_retry() {
    let calls: Arc<Mutex<Vec<String>>> = Arc::default();
    let in_handler = calls.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(3)
        .request_handler(move |ctx: BasicContext| {
            let calls = in_handler.clone();
            async move {
                ctx.push_data(&json!({ "url": ctx.request().url })).await?;
                let url = ctx.request().url.clone();
                ctx.after_storage_commit(move |error| async move {
                    calls.lock().push(format!("{url} committed: {}", error.is_none()));
                    if url.ends_with("/notify-fails") {
                        anyhow::bail!("could not notify");
                    }
                    Ok(())
                })?;
                Ok(())
            }
        })
        .build()
        .unwrap();

    let stats = crawler.run(["https://a.dev/ok", "https://a.dev/notify-fails"]).await.unwrap();
    assert_eq!(
        (stats.requests_succeeded, stats.requests_failed, crawler.statistics().state().requests_retries),
        (1, 1, 0)
    );
    let mut calls = calls.lock().clone();
    calls.sort();
    assert_eq!(calls, ["https://a.dev/notify-fails committed: true", "https://a.dev/ok committed: true"]);
    // The writes are durable: both items are stored, once.
    assert_eq!(items(&crawler).await.len(), 2);
}

#[tokio::test]
/// A session that cannot be created (here, its proxy) fails the attempt, which is retried, as in
/// JS (fetching the session is not retried).
async fn an_async_proxy_function_that_fails_is_tried_again() {
    use crawlee_basic::ProxyConfiguration;

    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let proxies = ProxyConfiguration::with_async_new_url_function(move || {
        let n = counter.fetch_add(1, Ordering::SeqCst);
        async move {
            if n == 0 {
                anyhow::bail!("the proxy service is down");
            }
            Ok(Some("http://proxy.test:8000".to_owned()))
        }
    });
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let in_handler = seen.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(1)
        .proxy_configuration(Arc::new(proxies))
        .request_handler(move |ctx: BasicContext| {
            let seen = in_handler.clone();
            async move {
                seen.lock().push(ctx.proxy_info().unwrap().hostname.clone());
                Ok(())
            }
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!((stats.requests_succeeded, crawler.statistics().state().requests_retries), (1, 1));
    assert_eq!(*seen.lock(), ["proxy.test"]);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

/// Records what handlers send, answering every request with an empty 200.
#[derive(Default)]
struct SendRecorder(Mutex<Vec<(crawlee_http_client::HttpRequest, crawlee_http_client::SendOptions)>>);

#[async_trait::async_trait]
impl crawlee_http_client::HttpClient for SendRecorder {
    async fn send_request(
        &self,
        request: crawlee_http_client::HttpRequest,
        options: &crawlee_http_client::SendOptions,
    ) -> Result<crawlee_http_client::HttpResponse, crawlee_http_client::HttpClientError> {
        let url = request.url.clone();
        self.0.lock().push((request, options.clone()));
        Ok(crawlee_http_client::HttpResponse {
            status: http::StatusCode::OK,
            headers: http::HeaderMap::new(),
            url,
            body: Default::default(),
        })
    }
}

#[tokio::test]
async fn send_request_with_defaults_to_the_current_request_and_session() {
    use crawlee_basic::SendRequestOptions;

    let client = Arc::new(SendRecorder::default());
    let crawler = BasicCrawler::builder()
        .services(services())
        .http_client(client.clone())
        .request_handler(|ctx: BasicContext| async move {
            ctx.send_request_with(SendRequestOptions::new()).await?;
            let proxy = url::Url::parse("http://per-call.proxy:8000").unwrap();
            ctx.send_request_with(SendRequestOptions::new().proxy_url(proxy).timeout(Duration::from_secs(3))).await?;
            Ok(())
        })
        .build()
        .unwrap();
    let request = Request::builder("https://a.dev/api").method("POST").payload("{}").build().unwrap();
    crawler.run([request]).await.unwrap();

    let sent = client.0.lock();
    assert_eq!(sent.len(), 2);
    let (first, first_options) = &sent[0];
    assert_eq!((first.method.as_str(), first.url.as_str()), ("POST", "https://a.dev/api"));
    assert_eq!(first.body.as_deref(), Some(&b"{}"[..]));
    assert!(first_options.cookie_jar.is_some(), "the session's cookies");
    assert_eq!(first_options.timeout, None, "the client's default, as JS passes no timeoutMillis");
    let (_, second_options) = &sent[1];
    assert_eq!(second_options.proxy_url.as_ref().unwrap().as_str(), "http://per-call.proxy:8000/");
    assert_eq!(second_options.timeout, Some(Duration::from_secs(3)));
}

#[tokio::test]
async fn typed_routes_check_user_data_when_requests_are_added() {
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Detail {
        #[allow(dead_code)]
        sku: u32,
    }

    let handled = Arc::new(AtomicUsize::new(0));
    let counter = handled.clone();
    let router = Router::<BasicContext>::new();
    router.add_typed_handler("DETAIL", move |ctx: BasicContext, _detail: Detail| {
        let counter = counter.clone();
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            // A bad request from a handler fails it, without a retry.
            if ctx.request().url.ends_with("/1") {
                let bad = Request::builder("https://a.dev/bad").label("DETAIL").build()?;
                ctx.add_requests([bad]).await?;
            }
            Ok(())
        }
    });
    router.add_default_handler(|_ctx: BasicContext| async move { Ok(()) });
    let crawler = BasicCrawler::builder().services(services()).request_handler(router).build().unwrap();

    let good = || Request::builder("https://a.dev/1").label("DETAIL").user_data(&json!({ "sku": 1 })).unwrap().build();
    let err = crawler
        .add_requests([good().unwrap(), Request::builder("https://a.dev/2").label("DETAIL").build().unwrap()])
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .starts_with("Request userData for label 'DETAIL' failed schema validation:\nmissing field `sku`"),
        "{err}"
    );
    // Labels without a typed route are not checked.
    crawler.add_requests([Request::builder("https://a.dev/other").label("OTHER").build().unwrap()]).await.unwrap();

    let stats = crawler.run([good().unwrap()]).await.unwrap();
    assert_eq!(
        (stats.requests_succeeded, stats.requests_failed, crawler.statistics().state().requests_retries),
        (1, 1, 0)
    );
    assert_eq!(handled.load(Ordering::SeqCst), 1);
}

/// A typed default route checks unlabelled requests and labels without a route of their own, on
/// add and when handled (the `[defaultRoute]` schema of JS); a label with an untyped route is not
/// checked.
#[tokio::test]
async fn a_typed_default_route_checks_requests_without_a_route() {
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Listing {
        page: u32,
    }

    let pages = Arc::new(Mutex::new(Vec::new()));
    let seen = pages.clone();
    let router = Router::<BasicContext>::new();
    router.add_handler("PLAIN", |_ctx: BasicContext| async move { Ok(()) });
    router.add_typed_default_handler(move |_ctx: BasicContext, listing: Listing| {
        let seen = seen.clone();
        async move {
            seen.lock().push(listing.page);
            Ok(())
        }
    });
    let crawler = BasicCrawler::builder().services(services()).request_handler(router).build().unwrap();

    let err = crawler.add_requests(["https://a.dev/no-data"]).await.unwrap_err();
    assert!(err.to_string().starts_with("Request userData for label 'undefined' failed schema validation:"), "{err}");
    let unknown = Request::builder("https://a.dev/unknown").label("UNKNOWN").build().unwrap();
    let err = crawler.add_requests([unknown]).await.unwrap_err();
    assert!(err.to_string().starts_with("Request userData for label 'UNKNOWN' failed"), "{err}");
    crawler.add_requests([Request::builder("https://a.dev/plain").label("PLAIN").build().unwrap()]).await.unwrap();

    let listing = Request::builder("https://a.dev/1").user_data(&json!({ "page": 1 })).unwrap().build().unwrap();
    let stats = crawler.run([listing]).await.unwrap();
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (2, 0));
    assert_eq!(*pages.lock(), [1]);
}

#[tokio::test]
async fn without_transactional_storage_a_failed_attempt_keeps_its_writes() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(1)
        .transactional_storage(false)
        .request_handler(|ctx: BasicContext| async move {
            ctx.push_data(&json!({ "attempt": ctx.request().retry_count })).await?;
            assert!(crawlee_core::current_storage_transaction().is_none());
            let dataset = ctx.get_dataset(&StorageIdentifier::Default).await?;
            let written = dataset.get_info().await?.item_count;
            assert_eq!(written, u64::from(ctx.request().retry_count) + 1, "applied on the spot");
            assert!(ctx.after_storage_commit(|_| async { Ok(()) }).is_err(), "no commit to wait for");
            anyhow::bail!("boom")
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(stats.requests_failed, 1);
    // Both attempts wrote their item, as JS applies writes as they are made.
    assert_eq!(items(&crawler).await, [json!({ "attempt": 0 }), json!({ "attempt": 1 })]);
}

/// The error handlers run once the attempt's transaction is rolled back, so they write to the
/// storages right away, as in JS.
#[tokio::test]
async fn error_handlers_write_to_the_storages_directly() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(1)
        .request_handler(|ctx: BasicContext| async move {
            ctx.push_data(&json!({ "handler": ctx.request().retry_count })).await?;
            anyhow::bail!("boom")
        })
        .error_handler(|ctx: BasicContext, _error: Arc<anyhow::Error>| async move {
            let state = crawlee_core::current_storage_transaction().map(|transaction| transaction.state());
            assert_eq!(state, Some(crawlee_core::TransactionState::RolledBack));
            ctx.push_data(&json!({ "error_handler": ctx.request().retry_count })).await?;
            let dataset = ctx.get_dataset(&StorageIdentifier::Default).await?;
            assert_eq!(dataset.get_info().await?.item_count, 1, "written right away");
            let error = ctx.after_storage_commit(|_| async { Ok(()) }).unwrap_err();
            assert_eq!(
                error.to_string(),
                "Cannot register a commit callback on a transaction in the 'rolledBack' state"
            );
            Ok(())
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(stats.requests_failed, 1);
    assert_eq!(items(&crawler).await, [json!({ "error_handler": 0 })]);
}

#[tokio::test]
async fn deferred_requests_are_added_only_when_the_handler_succeeds() {
    use crawlee_basic::{StorageWriteMode, StorageWritePolicy};

    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let in_handler = seen.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(1)
        .transactional_storage(StorageWritePolicy { request_queue: StorageWriteMode::Deferred })
        .request_handler(move |ctx: BasicContext| {
            let seen = in_handler.clone();
            async move {
                let url = ctx.request().url.clone();
                seen.lock().push(url.clone());
                if url.ends_with("/start") {
                    let attempt = ctx.request().retry_count;
                    let result = ctx
                        .add_requests([
                            format!("https://a.dev/child-{attempt}"),
                            format!("https://a.dev/child-{attempt}"),
                        ])
                        .await?;
                    let present: Vec<bool> =
                        result.added_requests.iter().map(|added| added.was_already_present).collect();
                    assert_eq!(present, [false, true], "the second is the same request");
                    // Not in the queue before the commit, but counted within the transaction.
                    assert_eq!(ctx.request_manager().total_count().await?, 2);
                    if attempt == 0 {
                        anyhow::bail!("boom");
                    }
                }
                Ok(())
            }
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.dev/start"]).await.unwrap();
    assert_eq!((stats.requests_succeeded, crawler.statistics().state().requests_retries), (2, 1));
    let mut seen = seen.lock().clone();
    seen.sort();
    // The child of the failed attempt was never added.
    assert_eq!(seen, ["https://a.dev/child-1", "https://a.dev/start", "https://a.dev/start"]);
}

/// A crawl run by a handler is not part of the transaction of the handler, which would hold back
/// its requests until the handler succeeds, and the handler waits for the crawl.
#[tokio::test(flavor = "multi_thread")]
async fn a_handler_can_run_another_crawler() {
    use crawlee_basic::{StorageWriteMode, StorageWritePolicy};

    let services = services();
    let inner = BasicCrawler::builder()
        .services(services.clone())
        .request_handler(|ctx: BasicContext| async move {
            ctx.push_data(&json!({ "url": ctx.request().url })).await?;
            Ok(())
        })
        .build()
        .unwrap();
    let outer = BasicCrawler::builder()
        .services(services)
        .max_request_retries(0)
        .transactional_storage(StorageWritePolicy { request_queue: StorageWriteMode::Deferred })
        .request_handler(move |_ctx: BasicContext| {
            let inner = inner.clone();
            async move {
                let crawled = tokio::time::timeout(Duration::from_secs(10), inner.run(["https://a.dev/inner"]));
                assert_eq!(crawled.await.expect("the crawl ends")?.requests_succeeded, 1);
                anyhow::bail!("the crawl is not rolled back")
            }
        })
        .build()
        .unwrap();
    let stats = outer.run(["https://a.dev/outer"]).await.unwrap();
    assert_eq!(stats.requests_failed, 1);
    assert_eq!(items(&outer).await, [json!({ "url": "https://a.dev/inner" })]);
}

#[tokio::test]
async fn marker_errors_steer_retries() {
    let attempts: Arc<Mutex<HashMap<String, usize>>> = Arc::default();
    let log = attempts.clone();

    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(1)
        .request_handler(move |ctx: BasicContext| {
            let log = log.clone();
            async move {
                let path = url::Url::parse(&ctx.request().url)?.path().to_owned();
                let attempt = {
                    let mut log = log.lock();
                    let entry = log.entry(path.clone()).or_default();
                    *entry += 1;
                    *entry
                };
                match path.as_str() {
                    "/non-retryable" => Err(NonRetryableError::new("gone").into()),
                    // Retried beyond max_request_retries until it succeeds.
                    "/retry" if attempt < 4 => Err(RetryRequestError::new("again").into()),
                    "/session" => Err(SessionError::new("blocked").into()),
                    _ => Ok(()),
                }
            }
        })
        .build()
        .unwrap();

    let stats =
        crawler.run(["https://a.dev/non-retryable", "https://a.dev/retry", "https://a.dev/session"]).await.unwrap();

    let attempts = attempts.lock();
    assert_eq!(attempts["/non-retryable"], 1);
    assert_eq!(attempts["/retry"], 4);
    assert_eq!(attempts["/session"], 2);
    assert_eq!(stats.requests_succeeded, 1);
    assert_eq!(stats.requests_failed, 2);
}

#[tokio::test]
async fn session_errors_retire_the_session() {
    let sessions = Arc::new(Mutex::new(Vec::new()));
    let log = sessions.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_concurrency(1)
        .request_handler(move |ctx: BasicContext| {
            let log = log.clone();
            async move {
                let session = ctx.session().unwrap();
                log.lock().push(session.id().to_owned());
                if ctx.request().retry_count == 0 {
                    return Err(SessionError::new("blocked").into());
                }
                assert!(!session.downcast_ref::<Session>().unwrap().is_retired());
                Ok(())
            }
        })
        .build()
        .unwrap();

    crawler.run(["https://a.dev/"]).await.unwrap();
    let sessions = sessions.lock();
    assert_eq!(sessions.len(), 2);
    assert_ne!(sessions[0], sessions[1], "the retry runs with a fresh session");
}

#[tokio::test]
async fn critical_errors_and_missing_routes_stop_the_crawl() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(|_ctx: BasicContext| async move { Err(CriticalError::new("stop everything").into()) })
        .build()
        .unwrap();
    let err = crawler.run(["https://a.dev/"]).await.unwrap_err();
    assert_eq!(err.to_string(), "stop everything");

    let router = Router::<BasicContext>::new();
    router.add_handler("KNOWN", |_ctx: BasicContext| async move { Ok(()) });
    let crawler = BasicCrawler::builder().services(services()).request_handler(router).build().unwrap();
    let request = Request::builder("https://a.dev/").label("UNKNOWN").build().unwrap();
    let err = crawler.run([request]).await.unwrap_err();
    assert!(err.to_string().contains("Route not found for label 'UNKNOWN'"), "{err}");
}

/// Without a request handler, the crawler's own router handles the requests, and takes routes
/// after the crawler is built (`crawler.router.addHandler()` in JS), typed ones included.
#[tokio::test]
async fn the_default_router_takes_routes_after_the_crawler_is_built() {
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Detail {
        id: u32,
    }

    let crawler = BasicCrawler::builder().services(services()).build().unwrap();
    crawler.router().add_default_handler(|ctx: BasicContext| async move {
        let detail = Request::builder("https://a.dev/item").label("DETAIL").user_data(&json!({ "id": 7 }))?.build()?;
        ctx.add_requests([detail]).await?;
        Ok(())
    });
    crawler.router().add_typed_handler("DETAIL", |ctx: BasicContext, data: Detail| async move {
        ctx.push_data(&json!({ "id": data.id })).await?;
        Ok(())
    });
    let stats = crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(stats.requests_succeeded, 2);
    assert_eq!(items(&crawler).await, [json!({ "id": 7 })]);

    // The typed route added after the build checks the requests being added.
    let bad = Request::builder("https://a.dev/bad").label("DETAIL").build().unwrap();
    assert!(crawler.add_requests([bad]).await.is_err());
}

#[tokio::test]
async fn router_dispatches_by_label_and_enqueues_deeper() {
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Detail {
        id: u32,
    }

    let router = Router::<BasicContext>::new();
    router.add_default_handler(|ctx: BasicContext| async move {
        let requests = (1..=3).map(|id| {
            Request::builder(format!("https://a.dev/item/{id}"))
                .label("DETAIL")
                .user_data(&json!({ "id": id }))
                .unwrap()
                .build()
                .unwrap()
        });
        ctx.add_requests(requests).await?;
        Ok(())
    });
    router.add_typed_handler("DETAIL", |ctx: BasicContext, data: Detail| async move {
        ctx.push_data(&json!({ "id": data.id, "depth": ctx.request().crawl_depth() })).await?;
        Ok(())
    });

    let crawler = BasicCrawler::builder().services(services()).request_handler(router).build().unwrap();
    let stats = crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(stats.requests_succeeded, 4);

    let mut items = items(&crawler).await;
    items.sort_by_key(|item| item["id"].as_u64());
    assert_eq!(
        items,
        vec![json!({ "id": 1, "depth": 1 }), json!({ "id": 2, "depth": 1 }), json!({ "id": 3, "depth": 1 })]
    );
}

#[tokio::test]
async fn max_requests_per_crawl_is_respected() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_concurrency(4)
        .max_requests_per_crawl(5)
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();
    let urls: Vec<String> = (0..20).map(|i| format!("https://a.dev/{i}")).collect();
    let stats = crawler.run(urls).await.unwrap();
    assert_eq!(stats.requests_succeeded, 5);
}

/// As in JS, only handled requests count against the limit, so the requests already running when it
/// is reached still finish ("might be slightly higher than this value").
#[tokio::test]
async fn requests_in_flight_can_take_the_crawl_past_max_requests_per_crawl() {
    let services = services();
    let queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
    queue.add_requests((0..6).map(|i| Request::new(format!("https://a.dev/{i}"))).collect(), false).await.unwrap();
    let started = Arc::new(AtomicUsize::new(0));
    let crawler = BasicCrawler::builder()
        .services(services)
        // Only the first crawler of the process uses the default queue.
        .request_manager(Arc::new(queue))
        .min_concurrency(3)
        .max_concurrency(3)
        .max_requests_per_crawl(2)
        .request_handler({
            let started = started.clone();
            move |_ctx: BasicContext| {
                let started = started.clone();
                async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    // All three slots are taken before any request finishes.
                    while started.load(Ordering::SeqCst) < 3 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Ok(())
                }
            }
        })
        .build()
        .unwrap();
    let stats = crawler.run(Vec::<String>::new()).await.unwrap();
    // The three in flight finish; slots freed before the second was counted may start more.
    assert!(stats.requests_succeeded >= 3, "{stats:#?}");
}

#[tokio::test]
async fn skipped_requests_do_not_count_towards_max_requests_per_crawl() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_concurrency(1)
        .max_requests_per_crawl(2)
        .request_handler(|ctx: BasicContext| async move {
            if ctx.request().url.ends_with("/skip") {
                return Err(ctx.skip_request(None));
            }
            ctx.add_requests(["https://a.dev/2", "https://a.dev/3"]).await?;
            Ok(())
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.dev/skip", "https://a.dev/1"]).await.unwrap();
    assert_eq!(stats.requests_succeeded, 2);
}

#[tokio::test]
async fn handler_timeouts_and_panics_are_request_errors() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(0)
        .request_handler_timeout(Duration::from_millis(50))
        .request_handler(|ctx: BasicContext| async move {
            if ctx.request().url.ends_with("slow") {
                tokio::time::sleep(Duration::from_secs(10)).await;
            } else {
                panic!("handler bug");
            }
            Ok(())
        })
        .failed_request_handler(|ctx: BasicContext, _e: Arc<anyhow::Error>| async move {
            ctx.push_data(&json!({ "url": ctx.request().url, "error": ctx.request().error_messages[0] })).await?;
            Ok(())
        })
        .build()
        .unwrap();

    let stats = crawler.run(["https://a.dev/slow", "https://a.dev/panic"]).await.unwrap();
    assert_eq!(stats.requests_failed, 2);

    let mut items = items(&crawler).await;
    items.sort_by(|a, b| a["url"].as_str().cmp(&b["url"].as_str()));
    assert_eq!(items[0]["error"], "request handler panicked: handler bug");
    let timed_out = items[1]["error"].as_str().unwrap();
    assert!(timed_out.starts_with("requestHandler timed out after 0.05 seconds ("), "{timed_out}");
    assert!(timed_out.ends_with(")."), "with the request id: {timed_out}");
}

#[tokio::test]
async fn requests_added_while_running_are_picked_up() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(|ctx: BasicContext| async move {
            let depth = ctx.request().crawl_depth();
            ctx.push_data(&json!({ "depth": depth })).await?;
            // Each page links to the next level, three levels deep.
            if depth < 3 {
                ctx.add_requests([format!("https://a.dev/level/{}", depth + 1)]).await?;
            }
            Ok(())
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.dev/level/0"]).await.unwrap();
    assert_eq!(stats.requests_succeeded, 4);
    let mut depths: Vec<u64> = items(&crawler).await.iter().map(|i| i["depth"].as_u64().unwrap()).collect();
    depths.sort();
    assert_eq!(depths, [0, 1, 2, 3]);
}

#[tokio::test]
async fn export_data_writes_json_and_rejects_other_formats() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_concurrency(1)
        .request_handler(|ctx: BasicContext| async move {
            ctx.push_data(&json!({ "url": ctx.request().url })).await?;
            Ok(())
        })
        .build()
        .unwrap();
    crawler.run(["https://a.dev/1", "https://a.dev/2"]).await.unwrap();

    let dir = std::env::temp_dir().join(format!("crawlee-export-{}", std::process::id()));
    let json_path = dir.join("nested").join("results.json");
    assert_eq!(crawler.export_data(&json_path, None, Default::default()).await.unwrap().len(), 2);
    let exported: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(&json_path).unwrap()).unwrap();
    assert_eq!(exported, vec![json!({ "url": "https://a.dev/1" }), json!({ "url": "https://a.dev/2" })]);

    for other in ["results.jsonl", "results.xml"] {
        let err = crawler.export_data(dir.join(other), None, Default::default()).await.unwrap_err().to_string();
        assert!(err.ends_with("Supported formats: json, csv"), "{err}");
    }
    // A format given explicitly needs no extension.
    let lines = dir.join("results.jsonl");
    crawler.export_data(&lines, Some(crawlee_basic::ExportFormat::Csv), Default::default()).await.unwrap();
    assert_eq!(std::fs::read_to_string(&lines).unwrap(), "url\nhttps://a.dev/1\nhttps://a.dev/2\n");
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn file_system_storage_is_purged_once_per_process() {
    let dir = tempfile::tempdir().unwrap();
    let configuration = || Configuration { storage_dir: dir.path().to_owned(), ..Configuration::default() };
    let crawl = |services: Services, url: &'static str| async move {
        let crawler = BasicCrawler::builder()
            .services(services)
            .request_handler(|ctx: BasicContext| async move {
                ctx.push_data(&json!({ "url": ctx.request().url })).await?;
                Ok(())
            })
            .build()
            .unwrap();
        crawler.run([url]).await.unwrap();
    };
    let files = || {
        let mut names: Vec<String> = std::fs::read_dir(dir.path().join("datasets/default"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    };

    let services = Services::from_configuration(configuration());
    crawl(services.clone(), "https://a.dev/1").await;
    assert_eq!(files(), ["000000001.json", "__metadata__.json"]);

    // A second crawler of the same process adds to the storages of the first one.
    crawl(services, "https://a.dev/2").await;
    assert_eq!(files(), ["000000001.json", "000000002.json", "__metadata__.json"]);

    // A new process starts over: the previous run's storages are purged.
    crawl(Services::from_configuration(configuration()), "https://a.dev/1").await;
    assert_eq!(files(), ["000000001.json", "__metadata__.json"]);
    let item: Value =
        serde_json::from_str(&std::fs::read_to_string(dir.path().join("datasets/default/000000001.json")).unwrap())
            .unwrap();
    assert_eq!(item, json!({ "url": "https://a.dev/1" }));
}

#[tokio::test]
async fn a_crawl_resumes_with_its_statistics_and_state() {
    // Built first, so that neither crawl below is the first crawler of the process, which alone
    // uses the default request queue.
    noop_crawler().build().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let crawl = |purge_on_start: bool, urls: Vec<&'static str>| {
        let configuration =
            Configuration { storage_dir: dir.path().to_owned(), purge_on_start, ..Configuration::default() };
        async move {
            let crawler = BasicCrawler::builder()
                .services(Services::from_configuration(configuration))
                .id("resume")
                .request_handler(|ctx: BasicContext| async move {
                    let state = ctx.use_state(|| json!({ "pages": 0 })).await?;
                    let mut state = state.lock();
                    state["pages"] = json!(state["pages"].as_u64().unwrap() + 1);
                    Ok(())
                })
                .build()
                .unwrap();
            crawler.run(urls).await.unwrap()
        }
    };
    let read = |key: &str| -> Value {
        serde_json::from_str(&std::fs::read_to_string(dir.path().join("key_value_stores/default").join(key)).unwrap())
            .unwrap()
    };

    let first = crawl(true, vec!["https://a.dev/1", "https://a.dev/2"]).await;
    assert_eq!(first.requests_succeeded, 2);
    assert_eq!(read("CRAWLEE_STATE_resume"), json!({ "pages": 2 }));
    let saved = read("CRAWLEE_CRAWLER_STATISTICS_resume");
    assert_eq!((saved["requestsSucceeded"].clone(), saved["statsId"].clone()), (json!(2), json!("resume")));
    assert!(saved["crawlerFinishedAt"].is_string());
    let pools: Vec<String> = std::fs::read_dir(dir.path().join("key_value_stores/default"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with("CRAWLEE_SESSION_POOL_STATE_") && !name.ends_with("__metadata__.json"))
        .collect();
    assert_eq!(pools.len(), 1, "{pools:?}");

    // Without purging, the next run continues: handled requests are not crawled again, and the
    // statistics and the state go on from the saved ones.
    let second = crawl(false, vec!["https://a.dev/1", "https://a.dev/3"]).await;
    assert_eq!(second.requests_succeeded, 3);
    assert_eq!(read("CRAWLEE_STATE_resume"), json!({ "pages": 3 }));
    assert_eq!(read("CRAWLEE_CRAWLER_STATISTICS_resume")["requestsSucceeded"], 3);
}

/// JS adds the start requests of `run` before it restores the statistics of the crawl it
/// resumes, so their limit counts from zero; the limit on handled requests still holds.
#[tokio::test]
async fn a_resumed_crawl_adds_its_start_requests_before_restoring_statistics() {
    noop_crawler().build().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let crawl = |purge_on_start: bool, urls: Vec<&'static str>| {
        let configuration =
            Configuration { storage_dir: dir.path().to_owned(), purge_on_start, ..Configuration::default() };
        let (skipped, on_skipped) = skip_log();
        async move {
            let crawler = BasicCrawler::builder()
                .services(Services::from_configuration(configuration))
                .id("resume-limit")
                .max_requests_per_crawl(3)
                // One request at a time, so that the limit stops the second one before it starts.
                .max_concurrency(1)
                .on_skipped_request(on_skipped)
                .request_handler(|_ctx: BasicContext| async move { Ok(()) })
                .build()
                .unwrap();
            let stats = crawler.run(urls).await.unwrap();
            let skipped = skipped.lock().iter().map(|(url, _)| url.clone()).collect::<Vec<_>>();
            (stats.requests_succeeded, skipped)
        }
    };

    assert_eq!(crawl(true, vec!["https://a.dev/1", "https://a.dev/2"]).await, (2, vec![]));
    let (succeeded, skipped) = crawl(false, vec!["https://a.dev/3", "https://a.dev/4"]).await;
    assert!(skipped.is_empty(), "both are added: {skipped:?}");
    assert_eq!(succeeded, 3, "and one more is handled");
}

#[tokio::test]
async fn aborting_pauses_the_crawl_and_status_messages_are_emitted() {
    use crawlee_core::{Event, EventKind};

    let services = services();
    let messages = Arc::new(Mutex::new(Vec::new()));
    let log = messages.clone();
    services.events.on(EventKind::StatusMessage, move |event| {
        if let Event::StatusMessage(message) = event {
            log.lock().push((message.message, message.is_terminal));
        }
        async {}
    });

    let started = Arc::new(AtomicUsize::new(0));
    let counter = started.clone();
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .max_concurrency(1)
        .request_handler(move |_ctx: BasicContext| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok(())
            }
        })
        .build()
        .unwrap();

    let run = tokio::spawn({
        let crawler = crawler.clone();
        async move { crawler.run(["https://a.dev/1", "https://a.dev/2", "https://a.dev/3"]).await.unwrap() }
    });
    while started.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // `Migrating` pauses the crawl too, but also the request queue, for good: the run moves.
    services.events.emit(Event::Aborting);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(started.load(Ordering::SeqCst), 1, "no request starts while paused");
    assert!(!run.is_finished());

    crawler.resume().await.unwrap();
    let stats = run.await.unwrap();
    assert_eq!(stats.requests_succeeded, 3);

    let messages = messages.lock().clone();
    assert_eq!(messages.first().unwrap(), &("Starting the crawler.".to_owned(), false));
    assert_eq!(messages.last().unwrap(), &("Finished! Total 3 requests: 3 succeeded, 0 failed.".to_owned(), true));
}

/// A load signal the test switches between idle and overloaded.
#[derive(Default)]
struct TestSignal {
    overloaded: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl crawlee_basic::LoadSignal for TestSignal {
    fn name(&self) -> &str {
        "test"
    }
    fn overloaded_ratio(&self) -> f64 {
        0.5
    }
    async fn start(
        &self,
        _: &crawlee_basic::LoadSignalStartContext<'_>,
    ) -> Result<(), crawlee_core::recoverable_state::BoxError> {
        Ok(())
    }
    async fn stop(&self) {}
    fn sample(&self, _: Option<Duration>) -> Vec<crawlee_basic::autoscaling::LoadSnapshot> {
        vec![crawlee_basic::autoscaling::LoadSnapshot {
            created_at: chrono::Utc::now(),
            is_overloaded: self.overloaded.load(Ordering::SeqCst),
        }]
    }
}

async fn peak_concurrency(overloaded: bool) -> (usize, usize) {
    use crawlee_basic::{ConcurrencyOptions, LoadSignalsOptions};

    let signal = Arc::new(TestSignal::default());
    signal.overloaded.store(overloaded, Ordering::SeqCst);
    let custom: Arc<dyn crawlee_basic::LoadSignal> = signal;
    let (running, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (running_in, peak_in) = (running.clone(), peak.clone());
    // Custom load signals come with a concurrency system of one's own, as in JS.
    let services = services();
    let system = Arc::new(
        crawlee_basic::ConcurrencySystem::new(ConcurrencyOptions {
            min_concurrency: 1,
            max_concurrency: 8,
            scale_up_step_ratio: 0.5,
            autoscale_interval: Duration::from_millis(20),
            load_signals: LoadSignalsOptions {
                memory: None,
                event_loop: None,
                cpu: None,
                storage_backend: None,
                custom: vec![custom],
            },
            ..ConcurrencyOptions::default()
        })
        .unwrap(),
    );
    system.start(&services).await.unwrap();
    let crawler = BasicCrawler::builder()
        .services(services)
        .concurrency_system(system.clone())
        .request_handler(move |_ctx: BasicContext| {
            let (running, peak) = (running_in.clone(), peak_in.clone());
            async move {
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(30)).await;
                running.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .build()
        .unwrap();
    let urls: Vec<String> = (0..80).map(|i| format!("https://a.dev/{i}")).collect();
    assert_eq!(crawler.run(urls).await.unwrap().requests_succeeded, 80);
    let desired = system.desired_concurrency();
    system.stop().await;
    (peak.load(Ordering::SeqCst), desired)
}

#[tokio::test]
async fn concurrency_scales_with_the_load() {
    let (peak, desired) = peak_concurrency(false).await;
    assert_eq!(desired, 8, "scaled up to the max while idle");
    assert!(peak > 1 && peak <= 8, "peak {peak}");

    let (peak, desired) = peak_concurrency(true).await;
    assert_eq!((peak, desired), (1, 1), "overloaded: stays at min_concurrency");
}

type Skipped = Arc<Mutex<Vec<(String, crawlee_basic::SkipReason)>>>;

fn skip_log() -> (Skipped, impl Fn(crawlee_basic::SkippedRequest) -> std::future::Ready<()> + Send + Sync + 'static) {
    let skipped: Skipped = Arc::default();
    let log = skipped.clone();
    (skipped, move |skipped: crawlee_basic::SkippedRequest| {
        log.lock().push((skipped.request.url, skipped.reason));
        std::future::ready(())
    })
}

#[tokio::test]
async fn max_requests_per_crawl_caps_what_is_enqueued() {
    let (skipped, on_skipped) = skip_log();
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_requests_per_crawl(3)
        .on_skipped_request(on_skipped)
        .request_handler(|ctx: BasicContext| async move {
            if ctx.request().crawl_depth() == 0 {
                ctx.add_requests((0..10).map(|i| format!("https://a.dev/{i}"))).await?;
            }
            Ok(())
        })
        .build()
        .unwrap();

    let stats = crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(stats.requests_succeeded, 3);
    // 3 less the start request, which was pending: 2 were added, and the rest skipped.
    let manager = crawler.request_manager().await.unwrap();
    assert_eq!(manager.pending_count().await.unwrap(), 0);
    assert_eq!(manager.handled_count().await.unwrap(), 3);
    let skipped = skipped.lock().clone();
    assert_eq!(skipped.len(), 8);
    assert!(skipped.iter().all(|(_, reason)| *reason == crawlee_basic::SkipReason::Limit));
}

#[tokio::test]
async fn the_enqueue_limit_counts_only_new_requests() {
    let added = Arc::new(Mutex::new(Vec::new()));
    let log = added.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(move |ctx: BasicContext| {
            let log = log.clone();
            async move {
                if ctx.request().crawl_depth() > 0 {
                    return Ok(());
                }
                ctx.add_requests(["https://a.dev/a", "https://a.dev/b"]).await?;
                let urls =
                    ["a", "b", "c", "d", "e"].map(|path| url::Url::parse(&format!("https://a.dev/{path}")).unwrap());
                let result = ctx.enqueue_urls(urls, &crawlee_basic::EnqueueLinksOptions::new().limit(2)).await?;
                let newly_added = result.added_requests.iter().filter(|added| !added.was_already_present).count();
                log.lock().push((newly_added, result.requests_over_limit.len()));
                Ok(())
            }
        })
        .build()
        .unwrap();

    let stats = crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(*added.lock(), [(2, 1)], "c and d are added, e is over the limit");
    assert_eq!(stats.requests_succeeded, 5);
}

/// Serves a robots.txt that disallows `/private`, and an empty page for everything else.
struct RobotsClient;

#[async_trait::async_trait]
impl crawlee_http_client::HttpClient for RobotsClient {
    async fn send_request(
        &self,
        request: crawlee_http_client::HttpRequest,
        _: &crawlee_http_client::SendOptions,
    ) -> Result<crawlee_http_client::HttpResponse, crawlee_http_client::HttpClientError> {
        let body = if request.url.path() == "/robots.txt" { "User-agent: *\nDisallow: /private\n" } else { "" };
        Ok(crawlee_http_client::HttpResponse {
            status: http::StatusCode::OK,
            headers: http::HeaderMap::new(),
            url: request.url,
            body: body.into(),
        })
    }
}

#[tokio::test]
async fn context_add_requests_skips_what_is_too_deep_disallowed_or_filtered_out() {
    let (skipped, on_skipped) = skip_log();
    let handled = Arc::new(Mutex::new(Vec::new()));
    let log = handled.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_crawl_depth(1)
        .respect_robots_txt_file(true)
        .http_client(Arc::new(RobotsClient))
        .on_skipped_request(on_skipped)
        .request_handler(move |ctx: BasicContext| {
            let log = log.clone();
            async move {
                log.lock().push(ctx.request().url.clone());
                let next = format!("https://a.dev/level/{}", ctx.request().crawl_depth() + 1);
                ctx.add_requests([next, "https://a.dev/private/1".to_owned()]).await?;
                if ctx.request().crawl_depth() == 0 {
                    let options = crawlee_basic::CrawlerAddRequestsOptions::new()
                        .exclude(["https://a.dev/excluded*"])
                        .label("LABELED");
                    let result = ctx
                        .add_requests_with_options(["https://a.dev/excluded", "https://a.dev/kept"], options)
                        .await?;
                    assert_eq!(result.added_requests.len(), 1);
                }
                Ok(())
            }
        })
        .build()
        .unwrap();

    crawler.run(["https://a.dev/"]).await.unwrap();
    let mut handled = handled.lock().clone();
    handled.sort();
    assert_eq!(handled, ["https://a.dev/", "https://a.dev/kept", "https://a.dev/level/1"]);
    let skipped = skipped.lock().clone();
    use crawlee_basic::SkipReason::{Depth, Filters, RobotsTxt};
    assert!(skipped.contains(&("https://a.dev/excluded".to_owned(), Filters)), "{skipped:?}");
    assert!(skipped.contains(&("https://a.dev/private/1".to_owned(), RobotsTxt)), "{skipped:?}");
    assert!(skipped.contains(&("https://a.dev/level/2".to_owned(), Depth)), "{skipped:?}");
}

/// Like [`RobotsClient`], and records the origins whose robots.txt was fetched.
struct CountingRobotsClient(Arc<Mutex<Vec<String>>>);

#[async_trait::async_trait]
impl crawlee_http_client::HttpClient for CountingRobotsClient {
    async fn send_request(
        &self,
        request: crawlee_http_client::HttpRequest,
        options: &crawlee_http_client::SendOptions,
    ) -> Result<crawlee_http_client::HttpResponse, crawlee_http_client::HttpClientError> {
        if request.url.path() == "/robots.txt" {
            self.0.lock().push(request.url.origin().ascii_serialization());
        }
        RobotsClient.send_request(request, options).await
    }
}

#[tokio::test]
async fn robots_txt_is_checked_after_the_filters() {
    // As in JS: the filters run first, so a request they drop never fetches the robots.txt of its
    // origin, and is reported as filtered even when robots.txt would disallow it too.
    let (skipped, on_skipped) = skip_log();
    let fetched = Arc::new(Mutex::new(Vec::new()));
    let crawler = BasicCrawler::builder()
        .services(services())
        .respect_robots_txt_file(true)
        .http_client(Arc::new(CountingRobotsClient(fetched.clone())))
        .on_skipped_request(on_skipped)
        .request_handler(|ctx: BasicContext| async move {
            if ctx.request().crawl_depth() == 0 {
                let options = crawlee_basic::CrawlerAddRequestsOptions::new()
                    .exclude(["https://other.dev/**", "https://a.dev/private/excluded"]);
                ctx.add_requests_with_options(
                    ["https://other.dev/page", "https://a.dev/private/excluded", "https://a.dev/private/kept"],
                    options,
                )
                .await?;
            }
            Ok(())
        })
        .build()
        .unwrap();

    crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(*fetched.lock(), ["https://a.dev"], "no robots.txt fetched for a filtered-out origin");
    let skipped = skipped.lock().clone();
    use crawlee_basic::SkipReason::{Filters, RobotsTxt};
    assert!(skipped.contains(&("https://other.dev/page".to_owned(), Filters)), "{skipped:?}");
    assert!(skipped.contains(&("https://a.dev/private/excluded".to_owned(), Filters)), "{skipped:?}");
    assert!(skipped.contains(&("https://a.dev/private/kept".to_owned(), RobotsTxt)), "{skipped:?}");
}

#[tokio::test]
async fn a_transform_returns_options_unchanged_or_skip() {
    // In JS the transform edits request options and the request (and its unique key) is built
    // after it, so the unique key follows the URL the transform set.
    let keys = Arc::new(Mutex::new(Vec::new()));
    let out = keys.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(move |ctx: BasicContext| {
            let out = out.clone();
            async move {
                if ctx.request().crawl_depth() > 0 {
                    return Ok(());
                }
                let options = crawlee_basic::CrawlerAddRequestsOptions::new().transform(|mut request| {
                    if request.url.ends_with("/old") {
                        request.url = "https://a.dev/new".to_owned();
                    } else if request.url.ends_with("/skipped") {
                        return TransformedRequest::Skip;
                    } else if request.url.ends_with("/as-is#part") {
                        return TransformedRequest::Unchanged;
                    } else {
                        request.keep_url_fragment = true;
                    }
                    TransformedRequest::Options(request)
                });
                let urls = [
                    "https://a.dev/old",
                    "https://a.dev/page#part",
                    "https://a.dev/skipped",
                    "https://a.dev/as-is#part",
                ];
                let result = ctx.add_requests_with_options(urls, options).await?;
                out.lock().extend(result.added_requests.into_iter().map(|added| added.unique_key));
                Ok(())
            }
        })
        .build()
        .unwrap();

    crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(*keys.lock(), ["https://a.dev/new", "https://a.dev/page#part", "https://a.dev/as-is"]);
}

#[tokio::test]
async fn enqueued_links_take_a_session_id_and_skip_navigation() {
    // `sessionId` and `skipNavigation` of `EnqueueLinksOptions` in JS.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let out = seen.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(move |ctx: BasicContext| {
            let out = out.clone();
            async move {
                if ctx.request().crawl_depth() == 0 {
                    let session_id = ctx.session().expect("a session").id().to_owned();
                    out.lock().push((Some(session_id.clone()), false));
                    let options = crawlee_basic::EnqueueLinksOptions::new()
                        .strategy(crawlee_core::EnqueueStrategy::All)
                        .session_id(session_id)
                        .skip_navigation(true);
                    ctx.enqueue_urls([url::Url::parse("https://a.dev/next").unwrap()], &options).await?;
                } else {
                    let request = ctx.request();
                    out.lock().push((request.session_id().map(str::to_owned), request.skip_navigation()));
                }
                Ok(())
            }
        })
        .build()
        .unwrap();

    crawler.run(["https://a.dev/"]).await.unwrap();
    let seen = seen.lock();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[1], (seen[0].0.clone(), true), "the session of the enqueuing request, and no navigation");
}

#[tokio::test]
async fn run_takes_add_options_as_in_js() {
    // `crawler.run(requests, options)`: the options of `addRequests`.
    let labels = Arc::new(Mutex::new(Vec::new()));
    let out = labels.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(move |ctx: BasicContext| {
            let out = out.clone();
            async move {
                out.lock().push(ctx.request().label().map(str::to_owned));
                Ok(())
            }
        })
        .build()
        .unwrap();
    let options = crawlee_basic::CrawlerAddRequestsOptions::new().label("START");
    crawler.run_with_options(["https://a.dev/"], options).await.unwrap();
    assert_eq!(*labels.lock(), [Some("START".to_owned())]);
}

#[tokio::test]
async fn the_crawler_reads_and_writes_datasets_as_in_js() {
    // `crawler.pushData()`, `getData()`, `getDataset()` and `exportData()` to CSV and JSON.
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(|_: BasicContext| async { Ok(()) })
        .build()
        .unwrap();
    crawler.push_data(&json!({ "a": 1, "b": "x,y" })).await.unwrap();
    crawler.push_data(&json!({ "a": 2, "c": true })).await.unwrap();
    let page = crawler.get_data::<Value>(Default::default()).await.unwrap();
    assert_eq!(page.items, [json!({ "a": 1, "b": "x,y" }), json!({ "a": 2, "c": true })]);

    let other = StorageIdentifier::name("other");
    crawler.push_data_to(&json!({ "z": 0 }), &other).await.unwrap();
    assert_eq!(
        crawler.get_dataset(&other).await.unwrap().values::<Value>(Default::default()).await.unwrap(),
        [json!({ "z": 0 })]
    );

    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("out/items.CSV");
    assert_eq!(crawler.export_data(&csv, None, Default::default()).await.unwrap().len(), 2);
    assert_eq!(std::fs::read_to_string(&csv).unwrap(), "a,b\n1,\"x,y\"\n2,\n");
    let all_keys = crawlee_core::DatasetExportOptions { collect_all_keys: true, ..Default::default() };
    crawler.export_data(&csv, None, all_keys).await.unwrap();
    assert_eq!(std::fs::read_to_string(&csv).unwrap(), "a,b,c\n1,\"x,y\",\n2,,1\n");

    let json_path = dir.path().join("items.json");
    crawler.export_data(&json_path, None, Default::default()).await.unwrap();
    let text = std::fs::read_to_string(&json_path).unwrap();
    assert!(text.starts_with("[\n    {\n        \"a\": 1,"), "4-space indent, as JS: {text}");
    assert!(text.ends_with("]\n"));
}

#[tokio::test]
async fn teardown_ends_the_run_now_and_saves_its_state_as_in_js() {
    // `teardown()` does not wait for the requests in flight, as `stop()` does; once it resolves,
    // the run is over and its state saved.
    let started = Arc::new(tokio::sync::Notify::new());
    let notify = started.clone();
    let services = services();
    let crawler = BasicCrawler::builder()
        .id("teardown")
        .services(services.clone())
        .request_handler(move |_ctx: BasicContext| {
            let notify = notify.clone();
            async move {
                notify.notify_one();
                tokio::time::sleep(Duration::from_secs(600)).await;
                Ok(())
            }
        })
        .build()
        .unwrap();

    let run = tokio::spawn({
        let crawler = crawler.clone();
        async move { crawler.run(["https://a.dev/"]).await }
    });
    started.notified().await;
    tokio::time::timeout(Duration::from_secs(5), crawler.teardown())
        .await
        .expect("teardown does not wait for the request");
    let saved: Option<Value> = services
        .open_key_value_store(StorageIdentifier::Default)
        .await
        .unwrap()
        .get_value("CRAWLEE_CRAWLER_STATISTICS_teardown")
        .await
        .unwrap();
    assert!(saved.is_some(), "the final statistics are saved before teardown returns");
    tokio::time::timeout(Duration::from_secs(5), run).await.expect("the run ends").unwrap().unwrap();
    assert!(!crawler.running());

    // Without a run, the state is saved again, as in JS.
    crawler.teardown().await;
}

#[tokio::test]
async fn teardown_without_a_run_saves_the_state() {
    use crawlee_core::EventKind;
    let services = services();
    let saves = Arc::new(AtomicUsize::new(0));
    let counter = saves.clone();
    services.events.on(EventKind::PersistState, move |_| {
        counter.fetch_add(1, Ordering::SeqCst);
        std::future::ready(())
    });
    let crawler = noop_crawler().services(services).build().unwrap();
    crawler.teardown().await;
    assert_eq!(saves.load(Ordering::SeqCst), 1);
}

/// A request queue that answers fetches after a delay, like a remote one.
struct SlowFetches(crawlee_core::RequestQueue);

#[async_trait::async_trait]
impl crawlee_core::RequestLoader for SlowFetches {
    async fn fetch_next_request(&self) -> crawlee_core::StorageResult<Option<Request>> {
        tokio::time::sleep(Duration::from_millis(50)).await;
        self.0.fetch_next_request().await
    }

    async fn mark_request_as_handled(
        &self,
        request: &mut Request,
    ) -> crawlee_core::StorageResult<Option<crawlee_core::storage::backend::RequestQueueOperationInfo>> {
        self.0.mark_request_as_handled(request).await
    }

    async fn check_readiness(&self) -> crawlee_core::StorageResult<crawlee_core::RequestSourceStatus> {
        self.0.check_readiness().await
    }

    async fn handled_count(&self) -> crawlee_core::StorageResult<u64> {
        self.0.handled_count().await
    }

    async fn pending_count(&self) -> crawlee_core::StorageResult<u64> {
        self.0.pending_count().await
    }
}

#[async_trait::async_trait]
impl crawlee_core::RequestManager for SlowFetches {
    async fn add_request(
        &self,
        request: Request,
        forefront: bool,
    ) -> crawlee_core::StorageResult<crawlee_core::storage::backend::RequestQueueOperationInfo> {
        self.0.add_request(request, forefront).await
    }

    async fn add_requests_batched(
        &self,
        requests: crawlee_core::storage::batched_adds::RequestStream,
        options: crawlee_core::storage::batched_adds::AddRequestsBatchedOptions,
    ) -> crawlee_core::StorageResult<crawlee_core::storage::batched_adds::AddRequestsBatchedResult> {
        self.0.add_requests_batched(requests, options).await
    }

    async fn reclaim_request(
        &self,
        request: &Request,
        forefront: bool,
    ) -> crawlee_core::StorageResult<Option<crawlee_core::storage::backend::RequestQueueOperationInfo>> {
        self.0.reclaim_request(request, forefront).await
    }

    fn record_pacing_signal(&self, signal: &crawlee_core::PacingSignal) -> crawlee_core::errors::StorageResult<bool> {
        self.0.record_pacing_signal(signal)
    }
}

#[tokio::test]
async fn requests_are_fetched_in_parallel_by_the_tasks() {
    let services = services();
    let queue = services.open_request_queue(&crawlee_core::StorageIdentifier::Default).await.unwrap();
    let crawler = BasicCrawler::builder()
        .services(services)
        .request_manager(Arc::new(SlowFetches(queue)))
        .min_concurrency(10)
        .max_concurrency(10)
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();

    let started = std::time::Instant::now();
    let urls: Vec<String> = (0..30).map(|i| format!("https://a.dev/{i}")).collect();
    let stats = crawler.run(urls).await.unwrap();
    assert_eq!(stats.requests_succeeded, 30);
    // One fetch after another would take 30 × 50 ms.
    assert!(started.elapsed() < Duration::from_millis(1000), "{:?}", started.elapsed());
}

#[tokio::test]
async fn a_paced_crawl_wakes_up_when_its_domain_is_ready() {
    let starts = Arc::new(Mutex::new(Vec::new()));
    let log = starts.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .same_domain_delay(Duration::from_millis(700))
        .request_handler(move |_ctx: BasicContext| {
            let log = log.clone();
            async move {
                log.lock().push(std::time::Instant::now());
                Ok(())
            }
        })
        .build()
        .unwrap();

    crawler.run(["https://a.dev/1", "https://a.dev/2"]).await.unwrap();
    let starts = starts.lock().clone();
    let gap = starts[1] - starts[0];
    // Polling every 500 ms would start the second one about 1 s after the first.
    assert!(gap >= Duration::from_millis(690) && gap < Duration::from_millis(900), "{gap:?}");
}

/// As in JS, `same_domain_delay` is offered to a supplied manager when the crawler is built: one
/// that paces every domain takes it, and one that paces only listed domains fails the build rather
/// than leaving the other domains unpaced or pacing the listed ones twice.
#[tokio::test]
async fn same_domain_delay_is_offered_to_a_supplied_throttling_manager() {
    use crawlee_basic::{ThrottleBy, ThrottledDomains, ThrottlingOptions, ThrottlingRequestManager};
    let services = services();
    let queue = Arc::new(services.open_request_queue(&StorageIdentifier::alias("listed")).await.unwrap());
    let build = |options: ThrottlingOptions| {
        BasicCrawler::builder()
            .services(services.clone())
            .request_manager(Arc::new(ThrottlingRequestManager::new(options, &services, queue.clone()).unwrap()))
            .same_domain_delay(Duration::from_secs(1))
            .request_handler(|_ctx: BasicContext| async move { Ok(()) })
            .build()
            .err()
            .map(|error| error.to_string())
    };
    let by_site = ThrottleBy::RegistrableDomain;
    let listed = build(ThrottlingOptions {
        domains: ThrottledDomains::List(vec!["a.dev".into()]),
        throttle_by: by_site,
        ..Default::default()
    })
    .unwrap();
    assert!(
        listed.starts_with(
            "Cannot honour a crawl-delay floor covering every domain: this manager only paces the domains it was \
             given (a.dev)"
        ),
        "{listed}"
    );
    let by_hostname = build(ThrottlingOptions::default()).unwrap();
    assert!(by_hostname.starts_with("Cannot honour a pacing signal scoped to \"registrableDomain\""), "{by_hostname}");
    assert_eq!(build(ThrottlingOptions { throttle_by: by_site, ..Default::default() }), None);
}

#[tokio::test]
async fn a_failing_error_handler_ends_the_run_with_its_error() {
    for failed_request_handler in [false, true] {
        let builder = BasicCrawler::builder()
            .services(services())
            .max_request_retries(1)
            .request_handler(|_ctx: BasicContext| async move { anyhow::bail!("handler failed") });
        let handler =
            |_ctx: BasicContext, _error: Arc<anyhow::Error>| async move { anyhow::bail!("error handler failed") };
        let builder = if failed_request_handler {
            builder.failed_request_handler(handler)
        } else {
            builder.error_handler(handler)
        };
        let crawler = builder.build().unwrap();
        let err = crawler.run(["https://a.dev/"]).await.unwrap_err();
        assert_eq!(err.to_string(), "error handler failed");
    }
}

#[tokio::test]
async fn a_request_that_stopped_the_crawl_is_given_back_to_the_queue() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(|_ctx: BasicContext| async move { Err(CriticalError::new("stop everything").into()) })
        .build()
        .unwrap();
    crawler.run(["https://a.dev/"]).await.unwrap_err();
    let manager = crawler.request_manager().await.unwrap();
    let request = manager.fetch_next_request().await.unwrap().expect("reclaimed, not left in progress");
    assert_eq!(request.url, "https://a.dev/");
}

/// A request queue that answers a reclaim a second after the request is back in the queue, as a
/// remote one can.
struct SlowReclaims(RequestQueue);

#[async_trait::async_trait]
impl RequestLoader for SlowReclaims {
    async fn fetch_next_request(&self) -> StorageResult<Option<Request>> {
        self.0.fetch_next_request().await
    }

    async fn mark_request_as_handled(&self, request: &mut Request) -> StorageResult<Option<RequestQueueOperationInfo>> {
        self.0.mark_request_as_handled(request).await
    }

    async fn check_readiness(&self) -> StorageResult<crawlee_core::RequestSourceStatus> {
        self.0.check_readiness().await
    }

    async fn handled_count(&self) -> StorageResult<u64> {
        self.0.handled_count().await
    }

    async fn pending_count(&self) -> StorageResult<u64> {
        self.0.pending_count().await
    }
}

#[async_trait::async_trait]
impl RequestManager for SlowReclaims {
    async fn add_request(&self, request: Request, forefront: bool) -> StorageResult<RequestQueueOperationInfo> {
        self.0.add_request(request, forefront).await
    }

    async fn add_requests_batched(
        &self,
        requests: crawlee_core::storage::batched_adds::RequestStream,
        options: AddRequestsBatchedOptions,
    ) -> StorageResult<AddRequestsBatchedResult> {
        self.0.add_requests_batched(requests, options).await
    }

    async fn reclaim_request(
        &self,
        request: &Request,
        forefront: bool,
    ) -> StorageResult<Option<RequestQueueOperationInfo>> {
        let reclaimed = self.0.reclaim_request(request, forefront).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        reclaimed
    }

    fn record_pacing_signal(&self, signal: &crawlee_core::PacingSignal) -> StorageResult<bool> {
        self.0.record_pacing_signal(signal)
    }
}

/// Giving the request back does not start it again before the crawl stops.
#[tokio::test(start_paused = true)]
async fn a_request_that_stopped_the_crawl_is_not_handled_again() {
    for error_handler_fails in [false, true] {
        let services = services();
        let queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let counter = attempts.clone();
        let crawler = BasicCrawler::builder()
            .services(services)
            .request_manager(Arc::new(SlowReclaims(queue)))
            .request_handler(move |_ctx: BasicContext| {
                counter.fetch_add(1, Ordering::SeqCst);
                async move {
                    if error_handler_fails {
                        anyhow::bail!("boom");
                    }
                    Err(CriticalError::new("stop everything").into())
                }
            })
            .error_handler(|_ctx: BasicContext, _error: Arc<anyhow::Error>| async move { anyhow::bail!("fails too") })
            .build()
            .unwrap();
        crawler.run(["https://a.dev/"]).await.unwrap_err();
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 1, "error handler fails: {error_handler_fails}");
    }
}

#[tokio::test]
async fn a_request_pinned_to_a_missing_session_fails() {
    let sessions = Arc::new(Mutex::new(Vec::new()));
    let log = sessions.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(1)
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .failed_request_handler(move |ctx: BasicContext, _error: Arc<anyhow::Error>| {
            let log = log.clone();
            async move {
                log.lock().push((ctx.session().is_some(), ctx.request().error_messages.clone()));
                Ok(())
            }
        })
        .build()
        .unwrap();
    let request = Request::builder("https://a.dev/").session_id("missing").build().unwrap();
    let stats = crawler.run([request]).await.unwrap();
    assert_eq!(stats.requests_failed, 1);
    let sessions = sessions.lock();
    let (has_session, messages) = &sessions[0];
    assert!(!has_session);
    assert_eq!(messages.len(), 2);
    assert_eq!(
        messages[0],
        "The current SessionPool instance couldn't find a valid session for the following id: missing."
    );
}

/// A request queue whose first marks of a request as handled fail.
struct FlakyMarks(crawlee_core::RequestQueue, AtomicUsize);

#[async_trait::async_trait]
impl crawlee_core::RequestLoader for FlakyMarks {
    async fn fetch_next_request(&self) -> crawlee_core::StorageResult<Option<Request>> {
        self.0.fetch_next_request().await
    }

    async fn mark_request_as_handled(
        &self,
        request: &mut Request,
    ) -> crawlee_core::StorageResult<Option<crawlee_core::storage::backend::RequestQueueOperationInfo>> {
        if self.1.fetch_add(1, Ordering::SeqCst) < 2 {
            return Err(crawlee_core::StorageError::InvalidArgument("flaky".into()));
        }
        self.0.mark_request_as_handled(request).await
    }

    async fn check_readiness(&self) -> crawlee_core::StorageResult<crawlee_core::RequestSourceStatus> {
        self.0.check_readiness().await
    }

    async fn handled_count(&self) -> crawlee_core::StorageResult<u64> {
        self.0.handled_count().await
    }

    async fn pending_count(&self) -> crawlee_core::StorageResult<u64> {
        self.0.pending_count().await
    }
}

#[async_trait::async_trait]
impl crawlee_core::RequestManager for FlakyMarks {
    async fn add_request(
        &self,
        request: Request,
        forefront: bool,
    ) -> crawlee_core::StorageResult<crawlee_core::storage::backend::RequestQueueOperationInfo> {
        self.0.add_request(request, forefront).await
    }

    async fn add_requests_batched(
        &self,
        requests: crawlee_core::storage::batched_adds::RequestStream,
        options: crawlee_core::storage::batched_adds::AddRequestsBatchedOptions,
    ) -> crawlee_core::StorageResult<crawlee_core::storage::batched_adds::AddRequestsBatchedResult> {
        self.0.add_requests_batched(requests, options).await
    }

    async fn reclaim_request(
        &self,
        request: &Request,
        forefront: bool,
    ) -> crawlee_core::StorageResult<Option<crawlee_core::storage::backend::RequestQueueOperationInfo>> {
        self.0.reclaim_request(request, forefront).await
    }

    fn record_pacing_signal(&self, signal: &crawlee_core::PacingSignal) -> crawlee_core::errors::StorageResult<bool> {
        self.0.record_pacing_signal(signal)
    }
}

#[tokio::test]
/// Request manager calls are not retried: a failed mark fails the attempt, which is retried.
async fn a_request_whose_marking_fails_is_retried() {
    let services = services();
    let queue = services.open_request_queue(&crawlee_core::StorageIdentifier::Default).await.unwrap();
    let crawler = BasicCrawler::builder()
        .services(services)
        .request_manager(Arc::new(FlakyMarks(queue, AtomicUsize::new(0))))
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.dev/"]).await.unwrap();
    // Two failed marks, two retries of the one request (counted once in `requests_retries`).
    assert_eq!(
        (stats.requests_succeeded, stats.requests_failed, crawler.statistics().state().requests_retries),
        (1, 0, 1)
    );
    assert_eq!(stats.retry_histogram, [0, 0, 1]);
}

#[tokio::test]
async fn each_attempt_starts_without_a_loaded_url() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(move |mut ctx: BasicContext| {
            let log = log.clone();
            async move {
                log.lock().push(ctx.request().loaded_url.clone());
                ctx.request_mut().loaded_url = Some("https://a.dev/loaded".into());
                if ctx.request().retry_count == 0 {
                    anyhow::bail!("again");
                }
                Ok(())
            }
        })
        .build()
        .unwrap();
    crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(*seen.lock(), [None, None]);
}

#[tokio::test]
async fn skipped_requests_are_reported_with_their_reason_and_message() {
    let skipped = Arc::new(Mutex::new(Vec::new()));
    let log = skipped.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .on_skipped_request(move |skipped: crawlee_basic::SkippedRequest| {
            log.lock().push((skipped.request.url, skipped.reason, skipped.message));
            std::future::ready(())
        })
        .request_handler(|ctx: BasicContext| async move {
            if ctx.request().url.ends_with("/manual") {
                return Err(ctx.skip_request(Some("not interesting")));
            }
            anyhow::bail!("fails, then skipped by the error handler")
        })
        .error_handler(|ctx: BasicContext, _error: Arc<anyhow::Error>| async move { Err(ctx.skip_request(None)) })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.dev/manual", "https://a.dev/from-error-handler"]).await.unwrap();
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (0, 0));
    let mut skipped = skipped.lock().clone();
    skipped.sort_by(|a, b| a.0.cmp(&b.0));
    use crawlee_basic::SkipReason::Manual;
    assert_eq!(
        skipped,
        [
            ("https://a.dev/from-error-handler".to_owned(), Manual, None),
            ("https://a.dev/manual".to_owned(), Manual, Some("not interesting".to_owned())),
        ]
    );
}

/// What `on_skipped_request` stores is kept when the handler whose requests were skipped fails.
#[tokio::test]
async fn on_skipped_request_writes_outside_of_the_transaction_of_the_handler() {
    let services = services();
    let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    let records = store.clone();
    let crawler = BasicCrawler::builder()
        .services(services)
        .max_crawl_depth(0)
        .max_request_retries(0)
        .on_skipped_request(move |skipped: crawlee_basic::SkippedRequest| {
            let records = records.clone();
            async move { Ok::<_, anyhow::Error>(records.set_value("skipped", &skipped.request.url).await?) }
        })
        .request_handler(|ctx: BasicContext| async move {
            ctx.add_requests(["https://a.dev/deeper"]).await?;
            anyhow::bail!("boom")
        })
        .build()
        .unwrap();
    crawler.run(["https://a.dev/"]).await.unwrap();
    assert_eq!(store.get_value::<String>("skipped").await.unwrap().as_deref(), Some("https://a.dev/deeper"));
}

/// Within a handler, every dataset write is part of the attempt's transaction, reads see the
/// attempt's own pushes, and the transaction's view lists them with the requests the handler
/// added.
#[tokio::test]
async fn handler_reads_and_the_transaction_view_see_the_attempt() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(|ctx: BasicContext| async move {
            if ctx.request().url.ends_with("/second") {
                return Ok(());
            }
            let dataset = ctx.get_dataset(&crawlee_core::StorageIdentifier::Default).await?;
            dataset.push_data(&json!({ "n": 1 })).await?;
            ctx.push_data(&json!({ "n": 2 })).await?;
            let items: Vec<Value> = dataset.get_data(Default::default()).await?.items;
            assert_eq!(items, [json!({ "n": 1 }), json!({ "n": 2 })]);
            let stored = crawlee_core::with_direct_storage_access(dataset.get_data::<Value>(Default::default()));
            assert_eq!(stored.await?.total, 0, "nothing is written before the commit");
            let request = Request::builder("https://a.dev/second").label("SECOND").build()?;
            ctx.add_requests([request]).await?;
            let view = crawlee_core::current_storage_transaction().expect("the attempt's transaction").view();
            assert_eq!(view.state, crawlee_core::TransactionState::Open);
            assert_eq!(view.dataset_items.len(), 2);
            assert_eq!(view.dataset_items[0].dataset_id, dataset.id());
            assert_eq!(
                view.enqueued_urls,
                [crawlee_core::EnqueuedUrl { url: "https://a.dev/second".into(), label: Some("SECOND".into()) }]
            );
            Ok(())
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.dev/first"]).await.unwrap();
    assert_eq!(stats.requests_succeeded, 2);
    assert_eq!(items(&crawler).await, [json!({ "n": 1 }), json!({ "n": 2 })]);
}

#[tokio::test]
async fn a_failing_on_skipped_request_fails_the_skip_and_the_add() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let log = calls.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(1)
        .on_skipped_request(move |skipped: crawlee_basic::SkippedRequest| {
            log.lock().push(skipped.request.url);
            std::future::ready(Err::<(), _>(anyhow::anyhow!("the callback failed")))
        })
        .request_handler(|ctx: BasicContext| async move {
            if ctx.request().url.ends_with("/skip") {
                return Err(ctx.skip_request(None));
            }
            let options = crawlee_basic::CrawlerAddRequestsOptions::new().exclude(["https://a.dev/excluded"]);
            let added = ctx.add_requests_with_options(["https://a.dev/excluded"], options).await;
            assert_eq!(added.unwrap_err().to_string(), "the callback failed");
            Ok(())
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.dev/skip", "https://a.dev/add"]).await.unwrap();
    // The skip fails, so the request is retried and then fails, as in JS.
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (1, 1));
    let mut calls = calls.lock().clone();
    calls.sort();
    assert_eq!(calls, ["https://a.dev/excluded", "https://a.dev/skip", "https://a.dev/skip"]);
}

#[tokio::test]
async fn a_route_can_have_a_handler_timeout_of_its_own() {
    let router = Router::<BasicContext>::new();
    router.add_handler_with_timeout(
        "SLOW",
        |_ctx: BasicContext| async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(())
        },
        Duration::from_millis(50),
    );
    router.add_default_handler(|_ctx: BasicContext| async move { Ok(()) });
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_request_retries(0)
        .request_handler(router)
        .failed_request_handler(|ctx: BasicContext, _e: Arc<anyhow::Error>| async move {
            ctx.push_data(&json!({ "error": ctx.request().error_messages[0] })).await?;
            Ok(())
        })
        .build()
        .unwrap();
    let slow = Request::builder("https://a.dev/slow").label("SLOW").build().unwrap();
    let stats = crawler.run([slow, Request::new("https://a.dev/fast")]).await.unwrap();
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (1, 1));
    let id = crawlee_core::request::unique_key_to_request_id("https://a.dev/slow");
    let message = format!("requestHandler timed out after 0.05 seconds ({id}).");
    assert_eq!(items(&crawler).await, [json!({ "error": message })]);
}

/// A request queue that records the processing time it is told to expect.
struct ExpectedTime(crawlee_core::RequestQueue, Mutex<Vec<Duration>>);

#[async_trait::async_trait]
impl crawlee_core::RequestLoader for ExpectedTime {
    async fn fetch_next_request(&self) -> crawlee_core::StorageResult<Option<Request>> {
        self.0.fetch_next_request().await
    }

    async fn mark_request_as_handled(
        &self,
        request: &mut Request,
    ) -> crawlee_core::StorageResult<Option<crawlee_core::storage::backend::RequestQueueOperationInfo>> {
        self.0.mark_request_as_handled(request).await
    }

    async fn check_readiness(&self) -> crawlee_core::StorageResult<crawlee_core::RequestSourceStatus> {
        self.0.check_readiness().await
    }

    async fn handled_count(&self) -> crawlee_core::StorageResult<u64> {
        self.0.handled_count().await
    }

    async fn pending_count(&self) -> crawlee_core::StorageResult<u64> {
        self.0.pending_count().await
    }
}

#[async_trait::async_trait]
impl crawlee_core::RequestManager for ExpectedTime {
    async fn add_request(
        &self,
        request: Request,
        forefront: bool,
    ) -> crawlee_core::StorageResult<crawlee_core::storage::backend::RequestQueueOperationInfo> {
        self.0.add_request(request, forefront).await
    }

    async fn add_requests_batched(
        &self,
        requests: crawlee_core::storage::batched_adds::RequestStream,
        options: crawlee_core::storage::batched_adds::AddRequestsBatchedOptions,
    ) -> crawlee_core::StorageResult<crawlee_core::storage::batched_adds::AddRequestsBatchedResult> {
        self.0.add_requests_batched(requests, options).await
    }

    async fn reclaim_request(
        &self,
        request: &Request,
        forefront: bool,
    ) -> crawlee_core::StorageResult<Option<crawlee_core::storage::backend::RequestQueueOperationInfo>> {
        self.0.reclaim_request(request, forefront).await
    }

    async fn set_expected_request_processing_time(&self, duration: Duration) -> crawlee_core::StorageResult<()> {
        self.1.lock().push(duration);
        Ok(())
    }

    fn record_pacing_signal(&self, signal: &crawlee_core::PacingSignal) -> crawlee_core::errors::StorageResult<bool> {
        self.0.record_pacing_signal(signal)
    }
}

#[tokio::test]
async fn requests_are_locked_for_the_longest_handler_timeout_and_a_margin() {
    for (handler_timeout, route_timeout, expected) in [(10, None, 60), (100, None, 105), (10, Some(120), 125)] {
        let services = services();
        let queue = services.open_request_queue(&crawlee_core::StorageIdentifier::Default).await.unwrap();
        let manager = Arc::new(ExpectedTime(queue, Mutex::new(Vec::new())));
        let router = Router::<BasicContext>::new();
        let handler = |_ctx: BasicContext| async move { Ok(()) };
        match route_timeout {
            Some(secs) => router.add_handler_with_timeout("LABEL", handler, Duration::from_secs(secs)),
            None => router.add_default_handler(handler),
        };
        let crawler = BasicCrawler::builder()
            .services(services)
            .request_manager(manager.clone())
            .request_handler_timeout(Duration::from_secs(handler_timeout))
            .request_handler(router)
            .build()
            .unwrap();
        crawler.add_requests(Vec::<Request>::new()).await.unwrap();
        assert_eq!(*manager.1.lock(), [Duration::from_secs(expected)]);
    }
}

fn noop_crawler() -> crawlee_basic::BasicCrawlerBuilder<crawlee_basic::Identity> {
    BasicCrawler::builder().services(services()).request_handler(|_ctx: BasicContext| async move { Ok(()) })
}

#[tokio::test]
async fn a_running_crawler_cannot_be_run_again() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(|_ctx: BasicContext| async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            Ok(())
        })
        .build()
        .unwrap();
    let first = tokio::spawn({
        let crawler = crawler.clone();
        async move { crawler.run(["https://a.dev/1"]).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let err = crawler.run(["https://a.dev/2"]).await.unwrap_err();
    assert!(err.to_string().contains("already running"), "{err}");
    first.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_repeated_run_starts_with_fresh_statistics_sessions_and_concurrency() {
    let crawler = noop_crawler().build().unwrap();
    assert!(crawler.concurrency_system().is_none(), "none before the first run");
    let first = crawler.run(["https://a.dev/1", "https://a.dev/2"]).await.unwrap();
    assert_eq!(first.requests_succeeded, 2);
    let first_system = crawler.concurrency_system().unwrap();

    let second = crawler.run(["https://a.dev/3"]).await.unwrap();
    assert_eq!(second.requests_succeeded, 1, "the statistics of the first run are reset");
    assert!(!Arc::ptr_eq(&first_system, &crawler.concurrency_system().unwrap()));
}

#[tokio::test]
async fn statistics_sessions_and_concurrency_can_be_injected() {
    use crawlee_basic::{ConcurrencySystem, Statistics};

    let statistics = Arc::new(Statistics::with_id("injected"));
    let pool = Arc::new(SessionPool::new(Default::default()));
    let system = Arc::new(ConcurrencySystem::new(Default::default()).unwrap());
    let crawler = noop_crawler()
        .statistics(statistics.clone())
        .session_pool(pool.clone())
        .concurrency_system(system.clone())
        .build()
        .unwrap();

    // The caller starts and stops an injected concurrency system; the task loop rejects it.
    let error = crawler.run(["https://a.dev/1"]).await.unwrap_err();
    assert!(error.to_string().contains("borrows has not been started"), "{error}");
    assert!(error.is::<crawlee_core::CriticalError>(), "{error:?}");
    let services = services();
    system.start(&services).await.unwrap();
    crawler.run(["https://a.dev/1"]).await.unwrap();
    crawler.run(["https://a.dev/2"]).await.unwrap();
    assert!(system.is_running());
    system.stop().await;
    assert_eq!(statistics.requests_succeeded(), 2, "an injected instance is not reset");
    assert!(Arc::ptr_eq(
        &crawler.concurrency_system().unwrap(),
        &(system.clone() as Arc<dyn crawlee_basic::ConcurrencyGovernor>)
    ));
    assert!(pool.usable_count().await.unwrap() > 0);

    let conflict = noop_crawler().max_concurrency(3).concurrency_system(system).build();
    assert!(conflict.is_err());
}

#[tokio::test]
async fn stop_lets_running_requests_finish_and_starts_no_more() {
    let slot: Arc<Mutex<Option<BasicCrawler>>> = Arc::default();
    let handled = Arc::new(AtomicUsize::new(0));
    let (crawler_slot, counter) = (slot.clone(), handled.clone());
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_concurrency(1)
        .request_handler(move |_ctx: BasicContext| {
            let (crawler_slot, counter) = (crawler_slot.clone(), counter.clone());
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                crawler_slot.lock().as_ref().unwrap().stop(None);
                Ok(())
            }
        })
        .build()
        .unwrap();
    *slot.lock() = Some(crawler.clone());
    let stats = crawler.run((1..=5).map(|i| format!("https://a.dev/{i}"))).await.unwrap();
    assert_eq!(stats.requests_succeeded, 1);
    assert_eq!(handled.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn teardown_from_a_handler_ends_the_run_without_waiting_for_the_running_requests() {
    // As in JS (`AutoscaledPool.abort()`), the running requests are not cancelled: they go on
    // after the run has ended, until they settle.
    let slot: Arc<Mutex<Option<BasicCrawler>>> = Arc::default();
    let crawler_slot = slot.clone();
    let settled = Arc::new(AtomicUsize::new(0));
    let settled_in_handler = settled.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .initial_concurrency(3)
        .request_handler(move |ctx: BasicContext| {
            let crawler_slot = crawler_slot.clone();
            let settled = settled_in_handler.clone();
            async move {
                if ctx.request().url.ends_with("/abort") {
                    // the others have started
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    let crawler = crawler_slot.lock().clone().unwrap();
                    crawler.teardown().await;
                } else {
                    tokio::time::sleep(Duration::from_millis(1500)).await;
                }
                settled.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .build()
        .unwrap();
    *slot.lock() = Some(crawler.clone());
    let stats = tokio::time::timeout(
        Duration::from_secs(1),
        crawler.run(["https://a.dev/slow-1", "https://a.dev/slow-2", "https://a.dev/abort"]),
    )
    .await
    .expect("the run ends without waiting for the slow requests")
    .unwrap();
    // the request that aborted may still finish, the slow ones are still running
    assert!(stats.requests_succeeded <= 1, "{stats:?}");
    assert_eq!(stats.requests_failed, 0);
    assert!(!crawler.running());
    assert!(settled.load(Ordering::SeqCst) <= 1);
    tokio::time::timeout(Duration::from_secs(5), async {
        while settled.load(Ordering::SeqCst) < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the running requests settle after the run has ended");
}

#[tokio::test]
async fn teardown_outside_a_run_does_nothing() {
    let crawler = noop_crawler().build().unwrap();
    crawler.teardown().await;
    assert_eq!(crawler.run(["https://a.dev/"]).await.unwrap().requests_succeeded, 1);
}

#[tokio::test]
async fn keep_alive_waits_for_more_requests_until_stopped() {
    let crawler = noop_crawler().keep_alive(true).build().unwrap();
    let run = tokio::spawn({
        let crawler = crawler.clone();
        async move { crawler.run(Vec::<String>::new()).await.unwrap() }
    });
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(!run.is_finished(), "an empty queue does not end the run");
    crawler.add_requests(["https://a.dev/late"]).await.unwrap();
    while crawler.statistics().state().requests_succeeded == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    crawler.stop(Some("done"));
    assert_eq!(run.await.unwrap().requests_succeeded, 1);
}

#[tokio::test]
async fn the_task_loop_predicates_can_be_replaced() {
    let crawler = noop_crawler()
        .task_loop_options(crawlee_basic::TaskLoopOptions {
            is_task_ready: Some(Arc::new(|| Box::pin(async { Ok(false) }))),
            is_finished: Some(Arc::new(|| Box::pin(async { Ok(true) }))),
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.dev/1"]).await.unwrap();
    assert_eq!(stats.requests_succeeded, 0);
}

#[tokio::test]
async fn crawlers_have_request_queues_of_their_own() {
    let services = services();
    let build = |id: &str| {
        BasicCrawler::builder()
            .services(services.clone())
            .id(id)
            .request_handler(|_ctx: BasicContext| async move { Ok(()) })
            .build()
            .unwrap()
    };
    let (first, second) = (build("first"), build("second"));
    first.add_requests(["https://a.dev/first"]).await.unwrap();
    let stats = second.run(["https://a.dev/second"]).await.unwrap();
    assert_eq!(stats.requests_succeeded, 1, "the first crawler's request is not in its queue");
}

#[tokio::test]
async fn the_status_message_counts_the_total_and_can_go_to_a_callback() {
    let messages = Arc::new(Mutex::new(Vec::new()));
    let log = messages.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_concurrency(1)
        .options(crawlee_basic::CrawlerOptions {
            status_message_logging_interval: Duration::from_millis(50),
            ..Default::default()
        })
        .status_message_callback(move |status: crawlee_basic::StatusMessageInfo| {
            log.lock().push(status.message.clone());
            // As in JS, the callback can set the message on the crawler it gets.
            status.crawler.set_status_message(status.message, Default::default());
            std::future::ready(())
        })
        .request_handler(|_ctx: BasicContext| async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            Ok(())
        })
        .build()
        .unwrap();
    crawler.run(["https://a.dev/1", "https://a.dev/2"]).await.unwrap();
    let messages = messages.lock().clone();
    assert!(messages.iter().any(|message| message.starts_with("Crawled 1/2 pages")), "{messages:?}");
}

#[tokio::test]
async fn the_status_message_about_failures_names_the_whole_interval() {
    let messages = Arc::new(Mutex::new(Vec::new()));
    let log = messages.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_concurrency(1)
        .options(crawlee_basic::CrawlerOptions {
            status_message_logging_interval: Duration::from_millis(50),
            max_request_retries: 0,
            ..Default::default()
        })
        .status_message_callback(move |status: crawlee_basic::StatusMessageInfo| {
            log.lock().push(status.message);
            std::future::ready(())
        })
        .request_handler(|ctx: BasicContext| async move {
            if ctx.request().url.ends_with("/fails") {
                anyhow::bail!("boom");
            }
            tokio::time::sleep(Duration::from_millis(120)).await;
            Ok(())
        })
        .build()
        .unwrap();
    crawler.run(["https://a.dev/fails", "https://a.dev/slow"]).await.unwrap();
    let messages = messages.lock().clone();
    let expected = "Experiencing problems, 1 failed requests in the past 0.05 seconds.";
    assert!(messages.iter().any(|message| message == expected), "{messages:?}");
}

#[tokio::test]
async fn the_internal_timeout_comes_from_the_configuration() {
    let configuration =
        Configuration { internal_timeout: Some(Duration::from_millis(200)), ..Configuration::default() };
    let services = Services::with_configuration(configuration, Arc::new(crawlee_core::MemoryStorageBackend::new()));
    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = attempts.clone();
    let crawler = BasicCrawler::builder()
        .services(services)
        .request_handler(move |_ctx: BasicContext| {
            let counter = counter.clone();
            async move {
                match counter.fetch_add(1, Ordering::SeqCst) {
                    0 => anyhow::bail!("boom"),
                    _ => Ok(()),
                }
            }
        })
        // Outlasts the internal timeout of 200 ms, but not the default one (at least 5 min).
        .error_handler(|_ctx: BasicContext, _error: Arc<anyhow::Error>| async move {
            tokio::time::sleep(Duration::from_secs(600)).await;
            Ok(())
        })
        .build()
        .unwrap();

    let stats = tokio::time::timeout(Duration::from_secs(10), crawler.run(["https://a.dev/"])).await.unwrap().unwrap();
    assert_eq!(stats.requests_succeeded, 1);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
// `request_list` is deprecated, as `requestList` is in v4, but still works.
#[allow(deprecated)]
async fn crawls_a_request_list_through_the_queue() {
    use crawlee_core::RequestList;
    use crawlee_core::storage::request_loader::RequestLoader;

    let services = services();
    let list = RequestList::open(&services, None, ["https://a.dev/1", "https://a.dev/2"]).await.unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .max_concurrency(1)
        .request_list(Arc::new(list.clone()))
        .request_handler(move |ctx: BasicContext| {
            let log = log.clone();
            async move {
                let url = ctx.request().url.clone();
                if url == "https://a.dev/1" {
                    ctx.add_requests(["https://a.dev/3"]).await?;
                }
                log.lock().push(url);
                Ok(())
            }
        })
        .build()
        .unwrap();

    let stats = crawler.run(Vec::<String>::new()).await.unwrap();
    assert_eq!(stats.requests_succeeded, 3);
    // The list's requests go to the front of the queue, before the added one.
    assert_eq!(*seen.lock(), ["https://a.dev/1", "https://a.dev/2", "https://a.dev/3"]);
    assert_eq!(list.check_readiness().await.unwrap(), crawlee_core::RequestSourceStatus::Finished);
    let manager = crawler.request_manager().await.unwrap();
    assert_eq!(manager.handled_count().await.unwrap(), 3);

    // A request manager is combined with a list by the caller (`RequestList::to_tandem`).
    let built = BasicCrawler::builder()
        .services(services.clone())
        .request_list(Arc::new(list.clone()))
        .request_manager(manager)
        .request_handler(|_ctx: BasicContext| async { Ok(()) })
        .build();
    assert!(matches!(built, Err(crawlee_basic::BuildError::RequestListWithRequestManager)));
}

#[tokio::test]
// `request_queue` is deprecated, as `requestQueue` is in v4, but still works.
#[allow(deprecated)]
async fn a_request_list_is_read_before_a_given_request_queue() {
    use crawlee_core::RequestList;

    let services = services();
    let queue = Arc::new(services.open_request_queue(&StorageIdentifier::alias("given")).await.unwrap());
    queue.add_requests(vec![Request::new("https://a.dev/queued")], false).await.unwrap();
    let list = RequestList::open(&services, None, ["https://a.dev/listed"]).await.unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .max_concurrency(1)
        .request_list(Arc::new(list.clone()))
        .request_queue(queue.clone())
        .request_handler(move |ctx: BasicContext| {
            let log = log.clone();
            async move {
                log.lock().push(ctx.request().url.clone());
                Ok(())
            }
        })
        .build()
        .unwrap();

    crawler.run(Vec::<String>::new()).await.unwrap();
    assert_eq!(*seen.lock(), ["https://a.dev/listed", "https://a.dev/queued"]);
    assert_eq!(queue.handled_count().await.unwrap(), 2);

    // `requestManager` cannot be combined with `requestQueue` either.
    let built = BasicCrawler::builder()
        .services(services.clone())
        .request_queue(queue.clone())
        .request_manager(queue)
        .request_handler(|_ctx: BasicContext| async { Ok(()) })
        .build();
    assert!(matches!(built, Err(crawlee_basic::BuildError::RequestListWithRequestManager)));
}

/// What the Apify SDK does on a graceful abort: `Aborting`, then the exit's last `PersistState`
/// right away, then it waits for the listeners (the crawler's pause) before the process ends.
#[tokio::test]
async fn an_abort_saves_all_state_once_the_running_requests_finished() {
    use crawlee_core::{Event, RequestList, RequestListOptions, RequestListState, StorageIdentifier};

    let services = services();
    let options = RequestListOptions {
        sources: ["https://a.dev/1", "https://a.dev/2"].into_iter().map(Into::into).collect(),
        persist_state_key: Some("INPUTS".into()),
        ..RequestListOptions::default()
    };
    let list = RequestList::open_with_options(&services, options).await.unwrap();
    let started = Arc::new(AtomicUsize::new(0));
    let counter = started.clone();
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .id("abort")
        .max_concurrency(1)
        .request_manager(Arc::new(list.with_queue(None).await.unwrap()))
        .request_handler(move |ctx: BasicContext| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(200)).await;
                let state = ctx.use_state(|| json!({ "pages": 0 })).await?;
                let mut state = state.lock();
                state["pages"] = json!(state["pages"].as_u64().unwrap() + 1);
                Ok(())
            }
        })
        .build()
        .unwrap();
    let run = tokio::spawn({
        let crawler = crawler.clone();
        async move { crawler.run(Vec::<String>::new()).await }
    });
    while started.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    services.events.emit(Event::Aborting);
    services.events.emit(Event::PersistState { is_migrating: false });
    services.events.wait_for_all_listeners_to_complete().await;

    // The request running at the abort finished during the pause, and every state was saved after
    // it: the list has it handled, not in progress, so a resurrected run does not crawl it again,
    // and the state it changed is saved too.
    let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    let saved: RequestListState = store.get_value("INPUTS").await.unwrap().unwrap();
    assert_eq!((saved.next_index, saved.in_progress), (1, Vec::<String>::new()));
    assert_eq!(store.get_value::<Value>("CRAWLEE_STATE_abort").await.unwrap(), Some(json!({ "pages": 1 })));
    run.abort();
}

#[tokio::test]
async fn crawls_a_request_list_beside_the_queue() {
    use crawlee_core::{RequestList, RequestLoader, StorageIdentifier};

    let services = services();
    let list =
        RequestList::open(&services, None, ["https://a.dev/1", "https://a.dev/2", "https://a.dev/3"]).await.unwrap();
    let queue = Arc::new(services.open_request_queue(&StorageIdentifier::alias("beside")).await.unwrap());
    let manager = Arc::new(list.with_queue(Some(queue.clone())).await.unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .max_concurrency(1)
        .request_manager(manager.clone())
        .request_handler(move |mut ctx: BasicContext| {
            let log = log.clone();
            async move {
                let (url, retry_count) = (ctx.request().url.clone(), ctx.request().retry_count);
                log.lock().push((url.clone(), retry_count));
                match (url.as_str(), retry_count) {
                    // Adds a new request and one the list has.
                    ("https://a.dev/1", 0) => {
                        ctx.add_requests(["https://a.dev/new", "https://a.dev/2"]).await?;
                        anyhow::bail!("fails once, unchanged")
                    }
                    ("https://a.dev/2", 0) => {
                        ctx.request_mut().user_data.insert("tried".into(), json!(true));
                        anyhow::bail!("fails once, changed")
                    }
                    _ => Ok(()),
                }
            }
        })
        .build()
        .unwrap();

    let stats = crawler.run(Vec::<String>::new()).await.unwrap();
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (4, 0));
    let seen: Vec<(String, u32)> = seen.lock().clone();
    let seen: Vec<(&str, u32)> = seen.iter().map(|(url, retries)| (url.as_str(), *retries)).collect();
    assert_eq!(
        seen,
        [
            // The queue first: what the run added, then the unchanged retry from the list.
            ("https://a.dev/1", 0),
            ("https://a.dev/new", 0),
            ("https://a.dev/1", 1),
            // The changed retry, at the front of the queue, before the rest of the list.
            ("https://a.dev/2", 0),
            ("https://a.dev/2", 1),
            ("https://a.dev/3", 0),
        ]
    );
    // The queue got only the new request and the changed retry.
    assert_eq!(queue.total_count().await.unwrap(), 2);
    assert_eq!(manager.handled_count().await.unwrap(), 4);
    assert_eq!(
        manager.check_readiness().await.unwrap(),
        crawlee_core::storage::request_loader::RequestSourceStatus::Finished
    );
}

/// A crawler whose every request to `a.dev` is answered with a 429, through a throttling manager
/// that gives up on a domain after `max_domain_stall`.
async fn always_rate_limited(services: &Services, keep_alive: bool, hits: Arc<AtomicUsize>) -> BasicCrawler {
    use crawlee_basic::{ThrottledDomains, ThrottlingOptions, ThrottlingRequestManager};
    use crawlee_core::errors::RequestThrottledError;
    use crawlee_core::{PacingSignal, RequestManager};

    let options = ThrottlingOptions {
        domains: ThrottledDomains::List(vec!["a.dev".into()]),
        base_delay: Duration::from_millis(50),
        max_delay: Duration::from_millis(100),
        max_domain_stall: Duration::from_millis(500),
        ..ThrottlingOptions::default()
    };
    let queue = services.open_request_queue(&crawlee_core::StorageIdentifier::alias("stall")).await.unwrap();
    let queue = Arc::new(queue);
    let manager = Arc::new(ThrottlingRequestManager::new(options, services, queue).unwrap());
    let throttler = manager.clone();
    BasicCrawler::builder()
        .services(services.clone())
        .request_manager(manager)
        .keep_alive(keep_alive)
        .max_request_retries(0)
        .request_handler(move |ctx: BasicContext| {
            let (throttler, hits) = (throttler.clone(), hits.clone());
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                let url = ctx.request().url.clone();
                assert!(
                    throttler
                        .record_pacing_signal(&PacingSignal::RateLimited { url, wait: None, scope: None })
                        .unwrap()
                );
                Err(RequestThrottledError::new("429").into())
            }
        })
        .build()
        .unwrap()
}

#[tokio::test]
async fn a_domain_that_never_stops_rate_limiting_ends_the_crawl() {
    let services = services();
    let hits = Arc::new(AtomicUsize::new(0));
    let crawler = always_rate_limited(&services, false, hits.clone()).await;

    let result = tokio::time::timeout(Duration::from_secs(20), crawler.run(["https://a.dev/always-429"])).await;
    let err = result.expect("the crawl ends").unwrap_err();
    assert!(err.is::<crawlee_basic::PersistentRateLimitError>(), "{err:#}");
    assert!(err.to_string().starts_with("Giving up: \"a.dev\""), "{err}");
    assert!(hits.load(Ordering::SeqCst) > 1);
    // Left in its queue, so that a later run can pick it up.
    let manager = crawler.request_manager().await.unwrap();
    assert_eq!(manager.pending_count().await.unwrap(), 1);
}

#[tokio::test]
async fn keep_alive_outlives_a_domain_that_never_stops_rate_limiting() {
    let services = services();
    let crawler = always_rate_limited(&services, true, Arc::default()).await;
    let running = tokio::spawn({
        let crawler = crawler.clone();
        async move { crawler.run(["https://a.dev/always-429"]).await }
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!running.is_finished(), "still running");
    crawler.stop(None);
    running.await.unwrap().unwrap();
}

/// In-memory storage whose key-value stores take `delay` to save the statistics, and count it.
struct SlowStatisticsWrites {
    inner: crawlee_core::MemoryStorageBackend,
    delay: Duration,
    writes: Arc<AtomicUsize>,
}

struct SlowStatisticsStore {
    inner: Arc<dyn crawlee_core::storage::backend::KeyValueStoreBackend>,
    delay: Duration,
    writes: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl crawlee_core::storage::backend::KeyValueStoreBackend for SlowStatisticsStore {
    async fn get_metadata(&self) -> crawlee_core::StorageResult<crawlee_core::storage::backend::KeyValueStoreInfo> {
        self.inner.get_metadata().await
    }
    async fn drop_storage(&self) -> crawlee_core::StorageResult<()> {
        self.inner.drop_storage().await
    }
    async fn purge(&self) -> crawlee_core::StorageResult<()> {
        self.inner.purge().await
    }
    async fn get_value(
        &self,
        key: &str,
    ) -> crawlee_core::StorageResult<Option<crawlee_core::storage::backend::KeyValueStoreRecord>> {
        self.inner.get_value(key).await
    }
    async fn set_value(
        &self,
        record: crawlee_core::storage::backend::KeyValueStoreRecord,
    ) -> crawlee_core::StorageResult<()> {
        if record.key.contains("CRAWLER_STATISTICS") {
            self.writes.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(self.delay).await;
        }
        self.inner.set_value(record).await
    }
    async fn delete_value(&self, key: &str) -> crawlee_core::StorageResult<()> {
        self.inner.delete_value(key).await
    }
    async fn list_keys(
        &self,
        options: crawlee_core::storage::backend::KeyValueStoreListKeysOptions,
    ) -> crawlee_core::StorageResult<crawlee_core::storage::backend::KeyValueStoreListKeysResult> {
        self.inner.list_keys(options).await
    }
    async fn record_exists(&self, key: &str) -> crawlee_core::StorageResult<bool> {
        self.inner.record_exists(key).await
    }
}

#[async_trait::async_trait]
impl crawlee_core::StorageBackend for SlowStatisticsWrites {
    async fn create_dataset_backend(
        &self,
        id: &crawlee_core::StorageIdentifier,
    ) -> crawlee_core::StorageResult<Arc<dyn crawlee_core::storage::backend::DatasetBackend>> {
        self.inner.create_dataset_backend(id).await
    }
    async fn create_key_value_store_backend(
        &self,
        id: &crawlee_core::StorageIdentifier,
    ) -> crawlee_core::StorageResult<Arc<dyn crawlee_core::storage::backend::KeyValueStoreBackend>> {
        let inner = self.inner.create_key_value_store_backend(id).await?;
        Ok(Arc::new(SlowStatisticsStore { inner, delay: self.delay, writes: self.writes.clone() }))
    }
    async fn create_request_queue_backend(
        &self,
        id: &crawlee_core::StorageIdentifier,
    ) -> crawlee_core::StorageResult<Arc<dyn crawlee_core::storage::backend::RequestQueueBackend>> {
        self.inner.create_request_queue_backend(id).await
    }
}

/// The final saves at the end of a run go out together: the statistics, the sessions and
/// everything else that saves on `PersistState`, and the final status message with them. Crawlee
/// for JS makes them one after the other.
#[tokio::test]
async fn the_final_saves_go_out_together() {
    use crawlee_core::{Event, EventKind};

    let delay = Duration::from_millis(300);
    let writes = Arc::new(AtomicUsize::new(0));
    let backend =
        SlowStatisticsWrites { inner: crawlee_core::MemoryStorageBackend::new(), delay, writes: writes.clone() };
    // An event manager of its own: the other tests' events would wake the slow listener.
    let configuration = Configuration::builtin_defaults();
    let events = crawlee_core::EventManager::local(&configuration);
    let services = Services::from_parts(configuration, Arc::new(backend), events);
    services.events.on(EventKind::PersistState, move |_| tokio::time::sleep(delay));
    let finished_at = Arc::new(Mutex::new(None));
    let set = finished_at.clone();
    services.events.on(EventKind::StatusMessage, move |event| {
        if let Event::StatusMessage(message) = event
            && message.is_terminal
        {
            *set.lock() = Some(std::time::Instant::now());
        }
        async {}
    });
    let crawler = BasicCrawler::builder()
        .services(services)
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();
    let started = std::time::Instant::now();
    crawler.run(["https://a.dev/1"]).await.unwrap();
    let elapsed = started.elapsed();
    let finished_at = finished_at.lock().expect("a final status message");
    assert!(
        finished_at.elapsed() >= delay - Duration::from_millis(50),
        "the final status message waited for the saves: {:?} before the end",
        finished_at.elapsed()
    );
    assert!(elapsed >= delay, "{elapsed:?}");
    assert!(elapsed < delay * 2 - Duration::from_millis(50), "the saves went out one after the other: {elapsed:?}");
    assert_eq!(writes.load(Ordering::SeqCst), 1, "the statistics are saved once");
}

/// Records each `PersistState { is_migrating: true }` with the value of `probe` at that moment.
fn record_migration_saves<T: Send + 'static>(
    services: &Services,
    probe: impl Fn() -> T + Send + Sync + 'static,
) -> Arc<Mutex<Vec<T>>> {
    use crawlee_core::{Event, EventKind};
    let saves = Arc::new(Mutex::new(Vec::new()));
    let log = saves.clone();
    services.events.on(EventKind::PersistState, move |event| {
        if let Event::PersistState { is_migrating: true } = event {
            log.lock().push(probe());
        }
        async {}
    });
    saves
}

async fn wait_for<T>(saves: &Mutex<Vec<T>>) {
    for _ in 0..400 {
        if !saves.lock().is_empty() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("no migration save");
}

/// On `Migrating`, the crawler pauses and saves its state once the running request finished
/// (`pauseOnMigration`), and no request starts after that.
#[tokio::test]
async fn a_migration_saves_after_the_running_request_and_starts_nothing_more() {
    let services = services();
    let (started, finished) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let saves = record_migration_saves(&services, {
        let finished = finished.clone();
        move || finished.load(Ordering::SeqCst)
    });
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .max_concurrency(1)
        .request_handler({
            let (started, finished) = (started.clone(), finished.clone());
            move |_ctx: BasicContext| {
                let (started, finished) = (started.clone(), finished.clone());
                async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    finished.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            }
        })
        .build()
        .unwrap();
    let run = tokio::spawn({
        let crawler = crawler.clone();
        async move { crawler.run(["https://a.dev/1", "https://a.dev/2", "https://a.dev/3"]).await.unwrap() }
    });
    while started.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    services.events.emit(crawlee_core::Event::Migrating);
    wait_for(&saves).await;
    assert_eq!(saves.lock().clone(), [1], "saved once, after the running request finished");

    // Unlike an abort, the queue stays paused: the run continues on another host.
    crawler.resume().await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(started.load(Ordering::SeqCst), 1, "no request starts after a migration");
    crawler.stop(None);
    assert_eq!(run.await.unwrap().requests_succeeded, 1);
}

/// A request that runs on does not hold the migration save back for more than 20 seconds
/// (`SAFE_MIGRATION_WAIT_MILLIS`).
#[tokio::test(start_paused = true)]
async fn a_migration_saves_after_20_seconds_while_a_request_still_runs() {
    let services = services();
    let (started, finished) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let begun = tokio::time::Instant::now();
    let saves = record_migration_saves(&services, {
        let finished = finished.clone();
        move || (begun.elapsed(), finished.load(Ordering::SeqCst))
    });
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .request_handler({
            let (started, finished) = (started.clone(), finished.clone());
            move |_ctx: BasicContext| {
                let (started, finished) = (started.clone(), finished.clone());
                async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_secs(40)).await;
                    finished.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            }
        })
        .build()
        .unwrap();
    let run = tokio::spawn({
        let crawler = crawler.clone();
        async move { crawler.run(["https://a.dev/1"]).await.unwrap() }
    });
    while started.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    services.events.emit(crawlee_core::Event::Migrating);
    while saves.lock().is_empty() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (at, finished_then) = saves.lock()[0];
    assert_eq!(finished_then, 0, "saved while the request still ran");
    assert!(at >= Duration::from_secs(20) && at < Duration::from_secs(21), "{at:?}");
    // A paused crawler does not finish, even when stopped (as in Crawlee for JS).
    crawler.resume().await.unwrap();
    crawler.stop(None);
    assert_eq!(run.await.unwrap().requests_succeeded, 1, "the running request was not cut off");
}

/// The run that goes on after a migration crawls only the requests the first one did not handle.
#[tokio::test]
async fn after_a_migration_the_next_run_does_not_crawl_the_handled_requests_again() {
    // Built first, so that neither crawl below is the first crawler of the process, which alone
    // uses the default request queue.
    noop_crawler().build().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let handled = Arc::new(Mutex::new(Vec::new()));
    let crawler_on = |purge_on_start: bool| {
        let configuration =
            Configuration { storage_dir: dir.path().to_owned(), purge_on_start, ..Configuration::default() };
        let services = Services::from_configuration(configuration);
        let log = handled.clone();
        let crawler = BasicCrawler::builder()
            .services(services.clone())
            .id("migrate")
            .max_concurrency(1)
            .request_handler(move |ctx: BasicContext| {
                let log = log.clone();
                async move {
                    log.lock().push(ctx.request().url.clone());
                    Ok(())
                }
            })
            .build()
            .unwrap();
        (services, crawler)
    };

    let (services, crawler) = crawler_on(true);
    let saves = record_migration_saves(&services, || ());
    crawler.add_requests(["https://a.dev/1", "https://a.dev/2", "https://a.dev/3"]).await.unwrap();
    let run = tokio::spawn({
        let crawler = crawler.clone();
        async move { crawler.run(Vec::<Request>::new()).await.unwrap() }
    });
    while handled.lock().is_empty() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    services.events.emit(crawlee_core::Event::Migrating);
    wait_for(&saves).await;
    crawler.resume().await.unwrap();
    crawler.stop(None);
    let first = run.await.unwrap();
    let before = handled.lock().len();
    assert_eq!(first.requests_succeeded as usize, before);
    assert!(before < 3, "the migration came before the end of the crawl");

    // On the new host the run goes on with its storages, without purging them. The first crawler
    // holds the id until it is dropped.
    drop(crawler);
    let (_, crawler) = crawler_on(false);
    crawler.run(Vec::<Request>::new()).await.unwrap();
    let mut urls = handled.lock().clone();
    urls.sort();
    assert_eq!(urls, ["https://a.dev/1", "https://a.dev/2", "https://a.dev/3"], "each request once");
}

/// What each outcome of a request does to its session (`markGood`, `markBad`, `retire`): a
/// success counts a use and lowers the error score, a failure counts a use and raises it, a
/// skipped request leaves the session alone, and a session error retires it without also counting
/// as a failure.
#[tokio::test]
async fn each_outcome_of_a_request_scores_its_session() {
    use crawlee_basic::{SessionOptions, SessionPoolOptions};
    // The session's id, use count and error score at the start of each request.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let last = Arc::new(Mutex::new(None));
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_concurrency(1)
        .max_request_retries(0)
        .session_pool(Arc::new(crawlee_basic::SessionPool::new(SessionPoolOptions {
            max_pool_size: 1,
            session_options: SessionOptions { max_error_score: 3.0, ..SessionOptions::default() },
            ..SessionPoolOptions::default()
        })))
        .request_handler({
            let (seen, last) = (seen.clone(), last.clone());
            move |ctx: BasicContext| {
                let session = ctx.session().unwrap().clone().downcast::<Session>().unwrap();
                seen.lock().push((session.id().to_owned(), session.usage_count(), session.error_score()));
                *last.lock() = Some(session);
                async move {
                    match ctx.request().url.rsplit('/').next().unwrap() {
                        "fail" => anyhow::bail!("failed"),
                        "skip" => Err(ctx.skip_request(None)),
                        "session" => Err(SessionError::new("blocked").into()),
                        _ => Ok(()),
                    }
                }
            }
        })
        .build()
        .unwrap();
    let urls = [
        "https://a.dev/fail",
        "https://a.dev/1/ok",
        "https://a.dev/2/ok",
        "https://a.dev/skip",
        "https://a.dev/session",
    ];
    crawler.run(urls).await.unwrap();

    let seen = seen.lock();
    assert!(seen.iter().all(|(id, ..)| *id == seen[0].0), "one session for all: {seen:?}");
    let scores: Vec<_> = seen.iter().map(|(_, usage, score)| (*usage, *score)).collect();
    assert_eq!(scores, [(0, 0.0), (1, 1.0), (2, 0.5), (3, 0.0), (3, 0.0)]);
    let session = last.lock().clone().unwrap();
    assert!(session.is_retired());
    assert_eq!((session.usage_count(), session.error_score()), (4, 3.0));
}

/// Runs a crawler whose pool of one session finds a saved pool under its key, emitting
/// `PersistState` from the handler. Returns the sessions used, and the saved record before and after.
async fn crawl_over_a_saved_session_pool(persistence_enabled: bool) -> (Vec<String>, Value, Option<Value>) {
    use crawlee_basic::{SessionOptions, SessionPoolOptions};
    use crawlee_core::Event;

    let services = services();
    let used = Arc::new(Mutex::new(Vec::new()));
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .max_concurrency(1)
        .session_pool(Arc::new(crawlee_basic::SessionPool::new(SessionPoolOptions {
            max_pool_size: 1,
            persistence_enabled,
            ..Default::default()
        })))
        .request_handler({
            let (used, events) = (used.clone(), services.events.clone());
            move |ctx: BasicContext| {
                used.lock().push(ctx.session().unwrap().id().to_owned());
                events.emit(Event::PersistState { is_migrating: false });
                async { Ok(()) }
            }
        })
        .build()
        .unwrap();

    // The pool of a previous run, holding one usable session.
    let previous =
        SessionPool::with_id("previous", SessionPoolOptions { persistence_enabled: false, ..Default::default() });
    previous.add_session(Session::new("saved_session".into(), None, SessionOptions::default())).await.unwrap();
    let saved = previous.get_state().await.unwrap();
    let key = crawler.session_pool().downcast_ref::<SessionPool>().unwrap().persist_state_key();
    let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    store.set_value(&key, &saved).await.unwrap();
    // As stored: numbers as JS writes them (`3`, not `3.0`).
    let saved = store.get_value::<Value>(&key).await.unwrap().unwrap();

    crawler.run(["https://a.dev/1", "https://a.dev/2"]).await.unwrap();
    services.events.wait_for_all_listeners_to_complete().await;
    let used = used.lock().clone();
    (used, saved, store.get_value::<Value>(&key).await.unwrap())
}

/// By default, as in JS, the pool picks up the saved sessions and saves itself over them.
#[tokio::test]
async fn the_session_pool_is_restored_and_saved_by_default() {
    let (used, saved, after) = crawl_over_a_saved_session_pool(true).await;
    assert_eq!(used, ["saved_session", "saved_session"]);
    let after = after.unwrap();
    assert_ne!(after, saved, "saved again");
    assert_eq!(after["sessions"][0]["usageCount"], 2);
}

/// With `persistence_enabled: false` (`persistenceOptions: { enable: false }` in JS), the pool
/// neither reads its saved state nor writes it, on `PersistState` events or at the end.
#[tokio::test]
async fn a_session_pool_without_persistence_is_neither_restored_nor_saved() {
    let (used, saved, after) = crawl_over_a_saved_session_pool(false).await;
    assert_eq!(used.len(), 2);
    assert!(used.iter().all(|id| id != "saved_session"), "not restored: {used:?}");
    assert_eq!(after, Some(saved), "not written");
}

/// `persistStateKey` and `persistStateKeyValueStoreId`: the pool is restored from and saved to
/// the given key of the given store.
#[tokio::test]
async fn the_session_pool_is_saved_under_its_key_in_its_store() {
    use crawlee_basic::{SessionOptions, SessionPoolOptions};

    let services = services();
    let store = services.open_key_value_store(&StorageIdentifier::name("sessions")).await.unwrap();
    let store_id = store.get_info().await.unwrap().id;
    let previous =
        SessionPool::with_id("previous", SessionPoolOptions { persistence_enabled: false, ..Default::default() });
    previous.add_session(Session::new("saved_session".into(), None, SessionOptions::default())).await.unwrap();
    store.set_value("MY_POOL", &previous.get_state().await.unwrap()).await.unwrap();

    let used = Arc::new(Mutex::new(Vec::new()));
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .session_pool(Arc::new(crawlee_basic::SessionPool::new(SessionPoolOptions {
            max_pool_size: 1,
            persist_state_key: Some("MY_POOL".into()),
            persist_state_key_value_store_id: Some(store_id),
            ..Default::default()
        })))
        .request_handler({
            let used = used.clone();
            move |ctx: BasicContext| {
                used.lock().push(ctx.session().unwrap().id().to_owned());
                async { Ok(()) }
            }
        })
        .build()
        .unwrap();
    assert_eq!(crawler.session_pool().downcast_ref::<SessionPool>().unwrap().persist_state_key(), "MY_POOL");

    crawler.run(["https://a.dev/1"]).await.unwrap();
    assert_eq!(*used.lock(), ["saved_session"]);
    let after: Value = store.get_value("MY_POOL").await.unwrap().unwrap();
    assert_eq!(after["sessions"][0]["usageCount"], 1);
    let default_store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    let key =
        format!("CRAWLEE_SESSION_POOL_STATE_{}", crawler.session_pool().downcast_ref::<SessionPool>().unwrap().id());
    assert_eq!(default_store.get_value::<Value>(&key).await.unwrap(), None);
    assert_eq!(default_store.get_value::<Value>("MY_POOL").await.unwrap(), None);
}

/// A queue that starts in memory and moves to its target while a crawl runs, with requests in
/// progress and requests being added.
#[tokio::test]
async fn a_queue_moving_from_memory_mid_crawl_handles_every_request_once() {
    use crawlee_core::storage::backend::StorageBackend;
    use crawlee_core::{MemoryStorageBackend, SpillingOptions, SpillingRequestQueueBackend};

    let target = MemoryStorageBackend::new().create_request_queue_backend(&StorageIdentifier::Default).await.unwrap();
    let options = SpillingOptions { spill_after: Some(Duration::from_millis(150)), max_requests: None };
    let spilling = {
        let target = target.clone();
        Arc::new(SpillingRequestQueueBackend::new(move || std::future::ready(Ok(target.clone())), options))
    };
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_manager(Arc::new(RequestQueue::from_backend("test", None, spilling.clone())))
        .min_concurrency(10)
        .max_concurrency(10)
        .request_handler(move |ctx: BasicContext| {
            let log = log.clone();
            async move {
                let n: usize = ctx.request().url.trim_start_matches("https://a.dev/").parse()?;
                tokio::time::sleep(Duration::from_millis(20)).await;
                // Each page links to two new ones and to the first one.
                let links = [2 * n + 1, 2 * n + 2].into_iter().filter(|&link| link < 150).chain([0]);
                ctx.add_requests(links.map(|link| format!("https://a.dev/{link}"))).await?;
                log.lock().push(n);
                Ok(())
            }
        })
        .build()
        .unwrap();

    let stats = crawler.run(["https://a.dev/0"]).await.unwrap();
    assert!(spilling.is_spilled());
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (150, 0));
    let mut seen = seen.lock().clone();
    seen.sort_unstable();
    assert_eq!(seen, (0..150).collect::<Vec<_>>(), "every request once");
    let info = target.get_metadata().await.unwrap();
    assert_eq!((info.total_request_count, info.handled_request_count, info.pending_request_count), (150, 150, 0));
}

/// A request list beside a queue that moves from memory while the list is read.
#[tokio::test]
async fn a_request_list_beside_a_queue_moving_from_memory() {
    use crawlee_core::storage::backend::StorageBackend;
    use crawlee_core::{MemoryStorageBackend, RequestList, SpillingOptions, SpillingRequestQueueBackend};

    let services = services();
    let list =
        RequestList::open(&services, None, ["https://a.dev/1", "https://a.dev/2", "https://a.dev/3"]).await.unwrap();
    let target = MemoryStorageBackend::new().create_request_queue_backend(&StorageIdentifier::Default).await.unwrap();
    let spilling = {
        let target = target.clone();
        Arc::new(SpillingRequestQueueBackend::new(
            move || std::future::ready(Ok(target.clone())),
            SpillingOptions { spill_after: None, max_requests: None },
        ))
    };
    let queue: Arc<dyn RequestManager> = Arc::new(RequestQueue::from_backend("test", None, spilling.clone()));
    let manager = Arc::new(list.with_queue(Some(queue)).await.unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (log, moving) = (seen.clone(), spilling.clone());
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .max_concurrency(1)
        .request_manager(manager)
        .request_handler(move |mut ctx: BasicContext| {
            let (log, moving) = (log.clone(), moving.clone());
            async move {
                let (url, retry_count) = (ctx.request().url.clone(), ctx.request().retry_count);
                log.lock().push(url.clone());
                match (url.as_str(), retry_count) {
                    ("https://a.dev/1", 0) => {
                        ctx.add_requests(["https://a.dev/new", "https://a.dev/2"]).await?;
                        moving.spill().await?;
                        Ok(())
                    }
                    // Changed, so retried through the queue.
                    ("https://a.dev/2", 0) => {
                        ctx.request_mut().user_data.insert("tried".into(), json!(true));
                        anyhow::bail!("fails once, changed")
                    }
                    _ => Ok(()),
                }
            }
        })
        .build()
        .unwrap();

    let stats = crawler.run(Vec::<String>::new()).await.unwrap();
    assert!(spilling.is_spilled());
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (4, 0));
    let mut seen = seen.lock().clone();
    seen.sort();
    assert_eq!(seen, ["https://a.dev/1", "https://a.dev/2", "https://a.dev/2", "https://a.dev/3", "https://a.dev/new"]);
    assert!(target.get_request("https://a.dev/2").await.unwrap().unwrap().handled_at.is_some());
}

/// Makes a new session for every request and keeps none: how a crawler goes without a session
/// pool, as with a custom `ISessionPool` in Crawlee for JS.
#[derive(Default)]
struct NoPool(AtomicUsize);

#[async_trait::async_trait]
impl crawlee_basic::SessionSource for NoPool {
    async fn get_session(&self, session_id: Option<&str>) -> anyhow::Result<Option<Arc<dyn CrawlerSession>>> {
        if session_id.is_some() {
            return Ok(None);
        }
        let n = self.0.fetch_add(1, Ordering::Relaxed);
        Ok(Some(Arc::new(Disposable {
            id: format!("session_{n}"),
            cookie_jar: Arc::new(MemoryCookieJar::new()),
            marks: Mutex::default(),
        })))
    }
}

/// A session of a type of its own (an `ISession` that is not a `Session`), used once.
#[derive(Debug)]
struct Disposable {
    id: String,
    cookie_jar: Arc<dyn CookieJar>,
    marks: Mutex<Vec<&'static str>>,
}

impl CrawlerSession for Disposable {
    fn id(&self) -> &str {
        &self.id
    }
    fn cookie_jar(&self) -> &Arc<dyn CookieJar> {
        &self.cookie_jar
    }
    fn proxy_info(&self) -> Option<&crawlee_basic::ProxyInfo> {
        None
    }
    fn fingerprint(&self) -> Option<Arc<crawlee_http_client::SessionFingerprint>> {
        None
    }
    fn is_usable(&self) -> bool {
        self.marks.lock().is_empty()
    }
    fn is_blocked(&self) -> bool {
        false
    }
    fn mark_good(&self) {
        self.marks.lock().push("good");
    }
    fn mark_bad(&self) {
        self.marks.lock().push("bad");
    }
    fn retire(&self) {
        self.marks.lock().push("retired");
    }
}

#[tokio::test]
async fn a_session_source_without_a_pool_gives_every_attempt_a_new_session() {
    let dir = tempfile::tempdir().unwrap();
    let configuration = Configuration { storage_dir: dir.path().to_owned(), ..Configuration::default() };
    let sessions = Arc::new(Mutex::new(Vec::new()));
    let log = sessions.clone();
    let crawler = BasicCrawler::builder()
        .services(Services::from_configuration(configuration))
        .session_pool(Arc::new(NoPool::default()))
        .request_handler(move |ctx: BasicContext| {
            let log = log.clone();
            async move {
                let session = ctx.session().unwrap().clone().downcast::<Disposable>().unwrap();
                log.lock().push(session);
                // The first attempt fails, so that the retry gets a session of its own too.
                if ctx.request().retry_count == 0 {
                    anyhow::bail!("blocked");
                }
                Ok(())
            }
        })
        .build()
        .unwrap();
    assert!(crawler.session_pool().downcast_ref::<SessionPool>().is_none());

    let stats = crawler.run(["https://a.dev/1", "https://a.dev/2"]).await.unwrap();

    assert_eq!(stats.requests_succeeded, 2);
    let sessions = sessions.lock().clone();
    let mut ids: Vec<_> = sessions.iter().map(|session| session.id.clone()).collect();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 4, "a new session for each of the four attempts");
    // The crawler scores sessions of any type.
    let mut marks: Vec<_> = sessions.iter().map(|session| session.marks.lock().clone()).collect();
    marks.sort();
    assert_eq!(marks, [vec!["bad"], vec!["bad"], vec!["good"], vec!["good"]]);
    let pools = std::fs::read_dir(dir.path().join("key_value_stores/default"))
        .map(|entries| {
            entries
                .filter(|entry| entry.as_ref().unwrap().file_name().to_string_lossy().contains("SESSION_POOL"))
                .count()
        })
        .unwrap_or(0);
    assert_eq!(pools, 0, "no session pool state is saved");
}

/// A request pinned to a session the source does not have fails with `MissingSessionError`.
#[tokio::test]
async fn a_session_the_source_does_not_have_fails_the_request() {
    let crawler = BasicCrawler::builder()
        .services(services())
        .session_pool(Arc::new(NoPool::default()))
        .max_request_retries(1)
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();
    let request = crawlee_core::Request::builder("https://a.dev/pinned").session_id("gone").build().unwrap();
    let stats = crawler.run([request]).await.unwrap();
    assert_eq!(stats.requests_failed, 1);
}

/// A session pool shared by two crawlers is set up once: the second crawler does not restore the
/// record the first one saved over the sessions in use, and neither crawler tears down a pool it
/// did not build, as in JS.
#[tokio::test]
async fn a_shared_session_pool_is_restored_once_and_kept_by_its_owner() {
    use crawlee_basic::{SessionOptions, SessionPoolOptions};

    let services = services();
    let pool = Arc::new(SessionPool::new(SessionPoolOptions::default()));
    let crawler = |services: Services| {
        BasicCrawler::builder()
            .services(services)
            .session_pool(pool.clone())
            .request_handler(|_ctx: BasicContext| async move { Ok(()) })
            .build()
            .unwrap()
    };

    crawler(services.clone()).run(["https://a.dev/1"]).await.unwrap();
    // Added between the runs; a restore of the first crawler's record would drop it.
    pool.add_session(Session::new("added".into(), None, SessionOptions::default())).await.unwrap();
    crawler(services.clone()).run(["https://a.dev/2"]).await.unwrap();
    assert!(pool.get_session_by_id("added").await.is_some(), "the live sessions are kept");

    // Still saved on events: a supplied pool is its owner's to tear down.
    let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    pool.add_session(Session::new("later".into(), None, SessionOptions::default())).await.unwrap();
    services.events.emit(crawlee_core::Event::PersistState { is_migrating: false });
    services.events.wait_for_all_listeners_to_complete().await;
    let saved: Value = store.get_value(&pool.persist_state_key()).await.unwrap().unwrap();
    assert!(saved["sessions"].as_array().unwrap().iter().any(|session| session["id"] == "later"));
    pool.teardown().await;
}

/// A pool used without a crawler saves itself once initialized.
#[tokio::test]
async fn a_session_pool_saves_itself_without_a_crawler() {
    use crawlee_basic::{SessionOptions, SessionPoolOptions};

    let services = services();
    let pool = Arc::new(SessionPool::with_id("standalone", SessionPoolOptions::default()));
    pool.initialize(&services).await.unwrap();
    pool.add_session(Session::new("mine".into(), None, SessionOptions::default())).await.unwrap();
    pool.persist_state().await;
    let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    let saved: Value = store.get_value("CRAWLEE_SESSION_POOL_STATE_standalone").await.unwrap().unwrap();
    assert_eq!(saved["sessions"][0]["id"], "mine");
    pool.teardown().await;
}

/// One statistics instance cannot capture for two runs at once, as in JS.
#[tokio::test]
async fn statistics_capture_one_run_at_a_time() {
    let services = services();
    let statistics = Arc::new(crawlee_basic::Statistics::with_id("shared"));
    statistics.start_capturing(&services).await.unwrap();
    let err = statistics.start_capturing(&services).await.unwrap_err();
    assert!(err.to_string().contains("already capturing"), "{err}");
    statistics.stop_capturing().await;
    statistics.start_capturing(&services).await.unwrap();
    statistics.stop_capturing().await;
}

/// A repeated run keeps the queue, so handled URLs are not crawled again; purging the request
/// manager (`purge?.()` in JS) crawls them again.
#[tokio::test]
async fn purging_the_request_manager_crawls_the_same_urls_again() {
    let handled = Arc::new(AtomicUsize::new(0));
    let counter = handled.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(move |_ctx: BasicContext| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .build()
        .unwrap();
    crawler.run(["https://a.dev/1"]).await.unwrap();
    crawler.run(["https://a.dev/1"]).await.unwrap();
    assert_eq!(handled.load(Ordering::SeqCst), 1, "already handled");
    crawler.request_manager().await.unwrap().purge().await.unwrap();
    crawler.run(["https://a.dev/1"]).await.unwrap();
    assert_eq!(handled.load(Ordering::SeqCst), 2);
}

/// Every request manager is a request loader (`IRequestManager extends IRequestLoader`): a queue
/// can be read through a tandem like a list.
#[tokio::test]
async fn a_request_queue_is_a_request_loader() {
    use crawlee_core::{RequestLoader, RequestManagerTandem, RequestSourceStatus};

    let services = services();
    let source = Arc::new(services.open_request_queue(&StorageIdentifier::Name("source".into())).await.unwrap());
    source.add_requests(vec![Request::new("https://a.dev/1")], false).await.unwrap();
    let target = Arc::new(services.open_request_queue(&StorageIdentifier::Name("target".into())).await.unwrap());
    let tandem = RequestManagerTandem::new(source.clone() as Arc<dyn RequestLoader>, target);
    let mut request = tandem.fetch_next_request().await.unwrap().unwrap();
    assert_eq!(request.url, "https://a.dev/1");
    tandem.mark_request_as_handled(&mut request).await.unwrap();
    assert_eq!(tandem.check_readiness().await.unwrap(), RequestSourceStatus::Finished);
    assert_eq!(source.check_readiness().await.unwrap(), RequestSourceStatus::Finished);
}

/// One task at a time, recording the bookings: a governor of one's own (`IConcurrencySystem`).
#[derive(Default)]
struct OneAtATime {
    running: Mutex<Vec<String>>,
    log: Mutex<Vec<String>>,
}

impl crawlee_basic::ConcurrencyGovernor for OneAtATime {
    fn desired_concurrency(&self) -> usize {
        1
    }
    fn current_concurrency(&self) -> usize {
        self.running.lock().len()
    }
    fn is_running(&self) -> bool {
        true
    }
    fn has_capacity_for_task(&self, _consumer: &str) -> bool {
        self.running.lock().is_empty()
    }
    fn try_register_task_start(&self, consumer: &str, task_id: &str) -> bool {
        let mut running = self.running.lock();
        if !running.is_empty() {
            return false;
        }
        running.push(task_id.to_owned());
        self.log.lock().push(format!("start {consumer}/{task_id}"));
        true
    }
    fn register_task_end(&self, consumer: &str, task_id: &str) {
        self.running.lock().retain(|id| id != task_id);
        self.log.lock().push(format!("end {consumer}/{task_id}"));
    }
}

#[tokio::test]
async fn a_concurrency_governor_of_ones_own_is_booked_against() {
    let governor = Arc::new(OneAtATime::default());
    let peak = Arc::new(AtomicUsize::new(0));
    let (running, peak_in) = (Arc::new(AtomicUsize::new(0)), peak.clone());
    let crawler = BasicCrawler::builder()
        .services(services())
        .id("governed")
        .concurrency_system(governor.clone())
        .request_handler(move |_ctx: BasicContext| {
            let (running, peak) = (running.clone(), peak_in.clone());
            async move {
                peak.fetch_max(running.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(10)).await;
                running.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.dev/1", "https://a.dev/2", "https://a.dev/3"]).await.unwrap();
    assert_eq!(stats.requests_succeeded, 3);
    assert_eq!(peak.load(Ordering::SeqCst), 1);
    let log = governor.log.lock().clone();
    assert_eq!(log.len(), 6);
    for pair in log.chunks(2) {
        let id = pair[0].strip_prefix("start governed/").expect("booked for the crawler's id");
        assert_eq!(pair[1], format!("end governed/{id}"), "each start is ended");
    }
}

/// Records what the crawler tells its statistics: a recorder of one's own (`IStatistics`).
#[derive(Default)]
struct RecordingStatistics {
    events: Mutex<Vec<String>>,
    errors: crawlee_basic::ErrorTracker,
    retry_errors: crawlee_basic::ErrorTracker,
}

#[async_trait::async_trait]
impl crawlee_basic::StatisticsRecorder for RecordingStatistics {
    fn record_request_start(&self, id: &str) {
        self.events.lock().push(format!("start {id}"));
    }
    fn record_request_success(&self, id: &str, retry_count: u32) {
        self.events.lock().push(format!("success {id} {retry_count}"));
    }
    fn record_request_failure(&self, id: &str, retry_count: u32) {
        self.events.lock().push(format!("failure {id} {retry_count}"));
    }
    fn discard_request_record(&self, id: &str) {
        self.events.lock().push(format!("discard {id}"));
    }
    fn register_status_code(&self, _status: u16) {}
    fn error_tracker(&self) -> &crawlee_basic::ErrorTracker {
        &self.errors
    }
    fn error_tracker_retry(&self) -> &crawlee_basic::ErrorTracker {
        &self.retry_errors
    }
    fn state(&self) -> crawlee_basic::StatisticState {
        crawlee_basic::StatisticState::default()
    }
    fn calculate(&self) -> crawlee_basic::CalculatedStatistics {
        crawlee_basic::CalculatedStatistics::default()
    }
    async fn start_capturing(self: Arc<Self>, _services: &Services) -> anyhow::Result<()> {
        self.events.lock().push("capture".into());
        Ok(())
    }
    async fn stop_capturing(&self) {
        self.events.lock().push("stop".into());
    }
}

#[tokio::test]
async fn a_statistics_recorder_of_ones_own_is_told_about_every_request() {
    let statistics = Arc::new(RecordingStatistics::default());
    let crawler = BasicCrawler::builder()
        .services(services())
        .statistics(statistics.clone())
        .max_concurrency(1)
        .max_request_retries(1)
        .request_handler(|ctx: BasicContext| async move {
            match ctx.request().url.as_str() {
                "https://a.dev/skip" => Err(ctx.skip_request(None)),
                "https://a.dev/fail" => anyhow::bail!("boom"),
                _ => Ok(()),
            }
        })
        .build()
        .unwrap();
    let ok = Request::builder("https://a.dev/ok").unique_key("ok").build().unwrap();
    let skip = Request::builder("https://a.dev/skip").unique_key("skip").build().unwrap();
    let fail = Request::builder("https://a.dev/fail").unique_key("fail").build().unwrap();
    crawler.run([ok, skip, fail]).await.unwrap();

    let events = statistics.events.lock().clone();
    assert_eq!(events.first().map(String::as_str), Some("capture"));
    assert_eq!(events.last().map(String::as_str), Some("stop"));
    let id = |unique_key: &str| crawlee_core::request::unique_key_to_request_id(unique_key);
    for expected in
        [format!("success {} 0", id("ok")), format!("discard {}", id("skip")), format!("failure {} 1", id("fail"))]
    {
        assert!(events.contains(&expected), "{expected} in {events:?}");
    }
    let messages = |tracker: &crawlee_basic::ErrorTracker| -> Vec<(u64, String)> {
        tracker.most_popular_errors(10).into_iter().map(|(count, path)| (count, path.last().unwrap().clone())).collect()
    };
    assert_eq!(messages(&statistics.retry_errors), [(1, "boom".to_owned())]);
    assert_eq!(messages(&statistics.errors), [(1, "boom".to_owned())]);
    assert_eq!(events.iter().filter(|event| event.starts_with("start ")).count(), 4, "{events:?}");
}

/// A crawler's own storage backend and configuration replace only those parts of the ambient
/// services, as v4's `storageBackend` and `configuration` options do.
#[tokio::test]
async fn a_crawler_can_have_its_own_storage_backend_and_configuration() {
    let ambient = services();
    let storage: Arc<dyn crawlee_core::storage::backend::StorageBackend> =
        Arc::new(crawlee_core::storage::memory::MemoryStorageBackend::new());
    let own = Services::with_configuration(Configuration { purge_on_start: false, ..Default::default() }, storage);
    own.open_dataset(&StorageIdentifier::Default).await.unwrap().push_data(&json!({ "earlier": true })).await.unwrap();

    let crawler = BasicCrawler::builder()
        .services(ambient.clone())
        .storage_backend(own.storage.clone())
        // Not purged on start: the earlier item stays.
        .configuration(Configuration { purge_on_start: false, ..Default::default() })
        .request_handler(|ctx: BasicContext| async move {
            ctx.push_data(&json!({ "url": ctx.request().url })).await?;
            Ok(())
        })
        .build()
        .unwrap();
    crawler.run(["https://a.dev/1"]).await.unwrap();

    assert_eq!(items(&crawler).await.len(), 2);
    assert_eq!(
        own.open_dataset(&StorageIdentifier::Default)
            .await
            .unwrap()
            .values::<Value>(Default::default())
            .await
            .unwrap()
            .len(),
        2
    );
    let ambient_items = ambient
        .open_dataset(&StorageIdentifier::Default)
        .await
        .unwrap()
        .values::<Value>(Default::default())
        .await
        .unwrap();
    assert!(ambient_items.is_empty(), "the ambient storage is not used");
}

#[tokio::test]
async fn pause_with_a_timeout_fails_as_in_js() {
    let started = Arc::new(AtomicUsize::new(0));
    let counter = started.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(move |_ctx: BasicContext| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(300)).await;
                Ok(())
            }
        })
        .build()
        .unwrap();
    let run = tokio::spawn({
        let crawler = crawler.clone();
        async move { crawler.run(["https://a.dev/1"]).await.unwrap() }
    });
    while started.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let error = crawler.pause(Some(Duration::from_millis(50))).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "The pool's running tasks did not finish in 0.05 secs after pool.pause() invocation."
    );
    crawler.resume().await.unwrap();
    assert_eq!(run.await.unwrap().requests_succeeded, 1);
}

/// `pause(None)` waits for the running requests however long they take; the crawler tells
/// whether a run finished and which proxy source it was given.
#[tokio::test]
async fn pause_without_a_timeout_waits_for_the_running_requests() {
    let started = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicUsize::new(0));
    let (counter, done) = (started.clone(), finished.clone());
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_concurrency(1)
        .request_handler(move |_ctx: BasicContext| {
            let (counter, done) = (counter.clone(), done.clone());
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(100)).await;
                done.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .build()
        .unwrap();
    assert!(crawler.proxy_configuration().is_none());
    assert!(!crawler.has_finished_before());

    let run = tokio::spawn({
        let crawler = crawler.clone();
        async move { crawler.run(["https://a.dev/1", "https://a.dev/2"]).await.unwrap() }
    });
    while started.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // A zero timeout is none, as in JS.
    crawler.pause(Some(Duration::ZERO)).await.unwrap();
    assert_eq!(finished.load(Ordering::SeqCst), 1, "the running request finished");
    assert_eq!(started.load(Ordering::SeqCst), 1, "and no other started");
    // Already paused: returns at once.
    tokio::time::timeout(Duration::from_millis(50), crawler.pause(None)).await.unwrap().unwrap();

    crawler.resume().await.unwrap();
    assert_eq!(run.await.unwrap().requests_succeeded, 2);
    assert!(crawler.has_finished_before());
}

/// Two live crawlers cannot share an id, explicit or generated; dropping one frees its id.
#[test]
fn crawler_ids_are_unique_while_the_crawlers_live() {
    use crawlee_basic::BuildError;

    let first = noop_crawler().id("unique-id-test").build().unwrap();
    let error = noop_crawler().id("unique-id-test").build().err().unwrap();
    assert!(matches!(error, BuildError::DuplicateId { holder_explicit: true, .. }));
    assert!(
        error.to_string().starts_with(
            "Crawler ID \"unique-id-test\" is already in use by another crawler instance. A crawler keeps its \
             persisted state under its ID (e.g. the \"CRAWLEE_STATE_unique-id-test\" record of `use_state()`)"
        ),
        "{error}"
    );
    drop(first);
    let _again = noop_crawler().id("unique-id-test").build().unwrap();

    // A generated id is taken too, and generated ids skip the explicit ones.
    let anonymous = noop_crawler().build().unwrap();
    let error = noop_crawler().id(anonymous.id()).build().err().unwrap();
    assert!(matches!(error, BuildError::DuplicateId { holder_explicit: false, .. }));
    let next: u64 = anonymous.id().parse().unwrap();
    let explicit: Vec<_> =
        (next + 1..next + 100).map(|id| noop_crawler().id(id.to_string()).build().unwrap()).collect();
    let generated = noop_crawler().build().unwrap();
    assert!(explicit.iter().all(|crawler| crawler.id() != generated.id()), "{}", generated.id());

    // A failed build frees the id it claimed.
    let proxies = crawlee_basic::ProxyConfiguration::new(["http://proxy.test:8000"]).unwrap();
    let built = noop_crawler()
        .id("failed-build-id")
        .session_pool(Arc::new(crawlee_basic::SessionPool::new(Default::default())))
        .proxy_configuration(Arc::new(proxies))
        .build();
    assert!(matches!(built, Err(BuildError::SessionPoolWithProxyConfiguration)));
    let _freed = noop_crawler().id("failed-build-id").build().unwrap();
}

/// The id ends up in key-value store keys, so it must be a valid key.
#[test]
fn an_invalid_crawler_id_is_rejected() {
    let error = noop_crawler().id("my crawler").build().err().unwrap();
    assert!(matches!(error, crawlee_basic::BuildError::InvalidId(_)));
    assert!(error.to_string().contains("a-zA-Z0-9!-_.'()"), "{error}");
    noop_crawler().id("Crawler-(1)_v2.0!'").build().unwrap();
}

/// Crawlers without an id keep their states apart, under `CRAWLEE_STATE_{id}`.
#[tokio::test]
async fn crawlers_without_an_id_have_their_own_state() {
    let services = services();
    let first = BasicCrawler::builder()
        .services(services.clone())
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();
    let second = BasicCrawler::builder()
        .services(services.clone())
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();
    let a = first.use_state(|| json!({})).await.unwrap();
    let b = second.use_state(|| json!({})).await.unwrap();
    assert!(!Arc::ptr_eq(&a, &b));
    let key = format!("CRAWLEE_STATE_{}", first.id());
    assert!(Arc::ptr_eq(&a, &services.auto_saved_value(&key, || json!({})).await.unwrap()));
}

/// A run that ended while paused does not leave the crawler paused for the next one.
#[tokio::test]
async fn the_run_after_a_paused_one_is_not_paused() {
    let started = Arc::new(AtomicUsize::new(0));
    let counter = started.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .max_concurrency(1)
        .request_handler(move |_ctx: BasicContext| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .build()
        .unwrap();
    let run = tokio::spawn({
        let crawler = crawler.clone();
        async move { crawler.run(["https://a.dev/1", "https://a.dev/2"]).await.unwrap() }
    });
    while started.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    crawler.pause(None).await.unwrap();
    crawler.stop(None);
    run.await.unwrap();

    let next = tokio::time::timeout(Duration::from_secs(5), crawler.run(["https://a.dev/3"])).await;
    assert!(next.expect("the next run does not hang").unwrap().requests_succeeded >= 1);
}

/// A crawler neither starts nor closes the event manager: the periodic events go on after its
/// run, for the other crawlers of the services.
#[tokio::test]
async fn a_finished_run_leaves_the_event_manager_running() {
    let configuration = Configuration { persist_state_interval: Duration::from_millis(20), ..Configuration::default() };
    // An event manager of its own, with the short interval.
    let events = crawlee_core::EventManager::local(&configuration);
    let services = Services::from_parts(
        configuration,
        Arc::new(crawlee_core::storage::memory::MemoryStorageBackend::new()),
        events,
    );
    let persisted = Arc::new(AtomicUsize::new(0));
    let counter = persisted.clone();
    services.events.on(crawlee_core::EventKind::PersistState, move |_| {
        counter.fetch_add(1, Ordering::SeqCst);
        async {}
    });
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();
    crawler.run(["https://a.dev/1"]).await.unwrap();
    assert!(!services.events.is_initialized(), "the crawler did not take over its lifecycle");
    let after_run = persisted.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(persisted.load(Ordering::SeqCst) > after_run, "still emitted periodically");
}

/// An empty `include` fails the call, as JS's options validation does; no `include` filters
/// nothing.
#[tokio::test]
async fn an_empty_include_is_rejected() {
    let crawler = noop_crawler().build().unwrap();
    let options = crawlee_basic::CrawlerAddRequestsOptions { include: Some(Vec::new()), ..Default::default() };
    let err = crawler.add_requests_with_options(["https://a.dev/"], options).await.unwrap_err();
    assert_eq!(err.to_string(), "Too small: expected array to have >=1 items at `include` in `EnqueueUrlsOptions`");
    let added = crawler.add_requests(["https://a.dev/"]).await.unwrap();
    assert_eq!(added.added_requests.len(), 1);
}

/// A source with only a label gets the call's `user_data`, with its label set in it, as a JS
/// source without `userData`; one with `user_data` of its own keeps it.
#[tokio::test]
async fn a_labelled_source_gets_the_user_data_of_the_call() {
    let seen: Arc<Mutex<Vec<Value>>> = Arc::default();
    let log = seen.clone();
    let crawler = BasicCrawler::builder()
        .services(services())
        .request_handler(move |ctx: BasicContext| {
            let log = log.clone();
            async move {
                log.lock().push(Value::Object(ctx.request().user_data.clone()));
                Ok(())
            }
        })
        .build()
        .unwrap();
    let labelled = Request::builder("https://a.dev/1").label("DETAIL").build().unwrap();
    let own = Request::builder("https://a.dev/2").user_data(&json!({ "own": true })).unwrap().build().unwrap();
    let user_data = json!({ "page": 2, "label": "LIST" }).as_object().unwrap().clone();
    let options = crawlee_basic::CrawlerAddRequestsOptions { user_data: Some(user_data), ..Default::default() };
    crawler.add_requests_with_options([labelled, own], options).await.unwrap();
    crawler.run(Vec::<String>::new()).await.unwrap();
    let mut seen = seen.lock().clone();
    seen.sort_by_key(|user_data| user_data.get("own").is_some());
    assert_eq!(seen, [json!({ "page": 2, "label": "DETAIL" }), json!({ "own": true })]);
}

/// The parsed `user_data` of a typed route replaces what was added, its label kept, so the queue
/// holds the coerced values (`validateUserData`): defaults filled in, unknown fields dropped.
#[tokio::test]
async fn typed_routes_store_the_parsed_user_data() {
    #[derive(serde::Deserialize, serde::Serialize)]
    struct Detail {
        sku: u32,
        #[serde(default = "usd")]
        currency: String,
    }
    fn usd() -> String {
        "USD".to_owned()
    }

    let seen = Arc::new(Mutex::new(Vec::new()));
    let router = Router::<BasicContext>::new();
    let handled = seen.clone();
    router.add_typed_handler("DETAIL", move |ctx: BasicContext, detail: Detail| {
        let handled = handled.clone();
        async move {
            handled.lock().push((detail.currency, Value::Object(ctx.request().user_data.clone())));
            Ok(())
        }
    });
    let crawler = BasicCrawler::builder().services(services()).request_handler(router).build().unwrap();
    let request = Request::builder("https://a.dev/1")
        .label("DETAIL")
        .user_data(&json!({ "sku": 7, "stray": true }))
        .unwrap()
        .build()
        .unwrap();
    crawler.add_requests([request]).await.unwrap();
    let queued = crawler.request_manager().await.unwrap().fetch_next_request().await.unwrap().unwrap();
    let parsed = json!({ "sku": 7, "currency": "USD", "label": "DETAIL" });
    assert_eq!(Value::Object(queued.user_data.clone()), parsed);
    crawler.request_manager().await.unwrap().reclaim_request(&queued, false).await.unwrap();

    crawler.run(Vec::<String>::new()).await.unwrap();
    assert_eq!(*seen.lock(), [("USD".to_owned(), parsed)]);
}

/// An abort the event manager replays when the run starts listening pauses the run before it starts
/// any request (crawlee#4609, apify-sdk-js#967).
#[tokio::test]
#[allow(deprecated)]
async fn a_replayed_abort_or_migration_starts_no_request() {
    use crawlee_core::{Event, EventKind};

    for event in [Event::Migrating, Event::Aborting] {
        let services = services();
        services.events.replay_to_late_listeners([EventKind::Migrating, EventKind::Aborting]);
        services.events.emit(event);
        let list = crawlee_core::RequestList::open(&services, None, ["https://a.dev/1", "https://a.dev/2"]);
        let processed = Arc::new(AtomicUsize::new(0));
        let counter = processed.clone();
        let crawler = BasicCrawler::builder()
            .services(services.clone())
            .request_list(Arc::new(list.await.unwrap()))
            .request_handler(move |_ctx: BasicContext| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            })
            .build()
            .unwrap();
        let run = tokio::spawn({
            let crawler = crawler.clone();
            async move { crawler.run(Vec::<Request>::new()).await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!run.is_finished());
        assert_eq!(processed.load(Ordering::SeqCst), 0);
        crawler.teardown().await;
        run.await.unwrap().unwrap();
        assert_eq!(processed.load(Ordering::SeqCst), 0);
    }
}

/// A run paused or ended while it checks for a ready request starts none once the check returns
/// (crawlee#4639).
#[tokio::test]
async fn no_request_starts_after_a_pause_or_teardown_during_the_readiness_check() {
    use crawlee_basic::crawler::TaskLoopOptions;

    for pause in [true, false] {
        let (checking, finish_check) = (Arc::new(tokio::sync::Notify::new()), Arc::new(tokio::sync::Semaphore::new(0)));
        let processed = Arc::new(AtomicUsize::new(0));
        let counter = processed.clone();
        let is_task_ready = {
            let (checking, finish_check) = (checking.clone(), finish_check.clone());
            move || {
                let (checking, finish_check) = (checking.clone(), finish_check.clone());
                Box::pin(async move {
                    checking.notify_one();
                    let _permit = finish_check.acquire().await?;
                    Ok(true)
                }) as crawlee_basic::handler::BoxFuture<anyhow::Result<bool>>
            }
        };
        let crawler = BasicCrawler::builder()
            .services(services())
            .task_loop_options(TaskLoopOptions { is_task_ready: Some(Arc::new(is_task_ready)), ..Default::default() })
            .request_handler(move |_ctx: BasicContext| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            })
            .build()
            .unwrap();
        let run = tokio::spawn({
            let crawler = crawler.clone();
            async move { crawler.run(["https://a.dev/1"]).await }
        });
        checking.notified().await;
        if pause {
            crawler.pause(None).await.unwrap();
        } else {
            crawler.teardown().await;
        }
        finish_check.add_permits(1);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(processed.load(Ordering::SeqCst), 0);
        if pause {
            // Pausing does not wedge the run.
            crawler.resume().await.unwrap();
            while processed.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            crawler.teardown().await;
        }
        run.await.unwrap().unwrap();
    }
}
