//! The request timeout and how crawlers built on `BasicCrawler` take part in it.

use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

use crawlee_basic::{BasicContext, BasicCrawler, BasicCrawlerBuilder, Middleware};
use crawlee_core::storage::backend::RequestQueueOperationInfo;
use crawlee_core::{Request, RequestLoader, RequestManager, RequestQueue, Services, StorageIdentifier, StorageResult};

/// A pipeline step that navigates: it takes `delay`, within a navigation timeout of `timeout`.
struct Navigating {
    delay: Duration,
    timeout: Duration,
}

#[async_trait::async_trait]
impl Middleware<BasicContext> for Navigating {
    type Out = BasicContext;

    async fn run(&self, ctx: BasicContext) -> anyhow::Result<BasicContext> {
        tokio::time::sleep(self.delay).await;
        Ok(ctx)
    }

    fn navigation_timeout(&self) -> Duration {
        self.timeout
    }
}

/// As `withRequestTimeout` in JS, the request timeout is the longer of the internal timeout and
/// the navigation timeout plus the handler timeout.
#[tokio::test(start_paused = true)]
async fn the_request_timeout_covers_the_navigation_timeout() {
    // Handler timeout 60 s, so an internal timeout of 300 s; the navigation takes 350 s of 400 s.
    let navigating = Navigating { delay: Duration::from_secs(350), timeout: Duration::from_secs(400) };
    let crawler = BasicCrawlerBuilder::with_pipeline(navigating)
        .services(Services::in_memory())
        .max_request_retries(0)
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.test/"]).await.unwrap();
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (1, 0), "{stats:#?}");
}

/// A request queue that records the lock extensions it is asked for.
struct LockExtensions(RequestQueue, Mutex<Vec<(String, Duration)>>);

#[async_trait::async_trait]
impl RequestLoader for LockExtensions {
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
impl RequestManager for LockExtensions {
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
    ) -> StorageResult<Option<RequestQueueOperationInfo>> {
        self.0.reclaim_request(request, forefront).await
    }

    async fn extend_request_processing_time(&self, request: &Request, by: Duration) -> StorageResult<bool> {
        self.1.lock().push((request.url.clone(), by));
        Ok(true)
    }

    fn record_pacing_signal(&self, signal: &crawlee_core::PacingSignal) -> crawlee_core::errors::StorageResult<bool> {
        self.0.record_pacing_signal(signal)
    }
}

/// `extend_timeout` pushes back the handler's timeout and the request timeout together, and asks
/// the request manager to extend the request's lock (`context.extendTimeout`).
#[tokio::test(start_paused = true)]
async fn extend_timeout_pushes_back_the_handler_and_the_request_timeouts() {
    let services = Services::in_memory();
    let queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
    let manager = Arc::new(LockExtensions(queue, Mutex::new(Vec::new())));
    // Handler timeout 60 s, so a request timeout of 300 s: the handler needs 350 s.
    let crawler = BasicCrawler::builder()
        .services(services)
        .request_manager(manager.clone())
        .max_request_retries(0)
        .request_handler(|ctx: BasicContext| async move {
            tokio::time::sleep(Duration::from_secs(50)).await;
            ctx.extend_timeout(Duration::from_secs(400));
            tokio::time::sleep(Duration::from_secs(300)).await;
            Ok(())
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.test/"]).await.unwrap();
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (1, 0), "{stats:#?}");
    tokio::task::yield_now().await;
    assert_eq!(*manager.1.lock(), [("https://a.test/".to_owned(), Duration::from_secs(400))]);
}

/// Without an extension, the handler times out as before.
#[tokio::test(start_paused = true)]
async fn without_an_extension_the_handler_times_out() {
    let failed = Arc::new(Mutex::new(Vec::new()));
    let log = failed.clone();
    let crawler = BasicCrawler::builder()
        .services(Services::in_memory())
        .max_request_retries(0)
        .request_handler_timeout(Duration::from_secs(10))
        .request_handler(|ctx: BasicContext| async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            // Too little.
            ctx.extend_timeout(Duration::from_secs(2));
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(())
        })
        .failed_request_handler(move |_ctx: BasicContext, err: Arc<anyhow::Error>| {
            let log = log.clone();
            async move {
                log.lock().push(err.to_string());
                Ok(())
            }
        })
        .build()
        .unwrap();
    crawler.run(["https://a.test/"]).await.unwrap();
    let id = crawlee_core::request::unique_key_to_request_id(&crawlee_core::Request::new("https://a.test/").unique_key);
    assert_eq!(*failed.lock(), [format!("requestHandler timed out after 10 seconds ({id}).")]);
}

/// A request queue passes the extension on to a backend that locks requests.
#[tokio::test]
async fn a_request_queue_extends_the_lock_of_a_fetched_request() {
    let dir = tempfile::tempdir().unwrap();
    let configuration = crawlee_core::Configuration { storage_dir: dir.path().to_owned(), ..Default::default() };
    let services = Services::from_configuration(configuration);
    let queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
    queue.add_requests(vec![Request::new("https://a.test/")], false).await.unwrap();
    let request = queue.fetch_next_request().await.unwrap().unwrap();
    assert!(queue.extend_request_processing_time(&request, Duration::from_secs(60)).await.unwrap());
    let unsaved = Request::new("https://b.test/");
    assert!(!queue.extend_request_processing_time(&unsaved, Duration::from_secs(60)).await.unwrap(), "no id");
}

/// The request timeout goes to the retry logic straight away, as the catch of `runTaskFunction`
/// in JS: the error handler sees the request in the state it was in, not `ERROR_HANDLER`.
#[tokio::test(start_paused = true)]
async fn a_request_timeout_skips_the_state_of_the_error_handling() {
    // The request timeout is 400 s + 60 s; the navigation takes 500 s.
    let navigating = Navigating { delay: Duration::from_secs(500), timeout: Duration::from_secs(400) };
    let states = Arc::new(Mutex::new(Vec::new()));
    let seen = states.clone();
    let crawler = BasicCrawlerBuilder::with_pipeline(navigating)
        .services(Services::in_memory())
        .max_request_retries(1)
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .error_handler(move |ctx: BasicContext, error: Arc<anyhow::Error>| {
            seen.lock().push((ctx.request().state(), error.to_string()));
            async { Ok(()) }
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.test/"]).await.unwrap();
    assert_eq!(stats.requests_failed, 1, "{stats:#?}");
    let states = states.lock();
    assert_eq!(states.len(), 1);
    assert_ne!(states[0].0, crawlee_core::RequestState::ErrorHandler);
    assert!(states[0].1.starts_with("Request timed out after 460 seconds"), "{}", states[0].1);
}

/// Serves a robots.txt after 500 s.
struct SlowRobotsClient;

#[async_trait::async_trait]
impl crawlee_http_client::HttpClient for SlowRobotsClient {
    async fn send_request(
        &self,
        request: crawlee_http_client::HttpRequest,
        _: &crawlee_http_client::SendOptions,
    ) -> Result<crawlee_http_client::HttpResponse, crawlee_http_client::HttpClientError> {
        tokio::time::sleep(Duration::from_secs(500)).await;
        Ok(crawlee_http_client::HttpResponse {
            status: http::StatusCode::OK,
            headers: http::HeaderMap::new(),
            url: request.url,
            body: "".into(),
        })
    }
}

/// The robots.txt check is the first step of the context pipeline in JS, so the request timeout
/// covers it.
#[tokio::test(start_paused = true)]
async fn the_request_timeout_covers_the_robots_txt_check() {
    let errors = Arc::new(Mutex::new(Vec::new()));
    let seen = errors.clone();
    // A request timeout of 10 s, shorter than the 30 s the robots.txt fetch is given.
    let configuration =
        crawlee_core::Configuration { internal_timeout: Some(Duration::from_secs(10)), ..Default::default() };
    let services = Services::with_configuration(configuration, Arc::new(crawlee_core::MemoryStorageBackend::new()));
    // Added to the queue directly: the crawler's `add_requests` checks robots.txt already.
    let queue = Arc::new(services.open_request_queue(&StorageIdentifier::alias("robots")).await.unwrap());
    queue.add_requests(vec![Request::new("https://a.test/")], false).await.unwrap();
    let crawler = BasicCrawler::builder()
        .services(services.clone())
        .request_manager(queue)
        .request_handler_timeout(Duration::from_secs(5))
        .respect_robots_txt_file(true)
        .http_client(Arc::new(SlowRobotsClient))
        .max_request_retries(1)
        .request_handler(|_ctx: BasicContext| async move { Ok(()) })
        .error_handler(move |_ctx: BasicContext, error: Arc<anyhow::Error>| {
            seen.lock().push(error.to_string());
            async { Ok(()) }
        })
        .build()
        .unwrap();
    let stats = crawler.run(Vec::<String>::new()).await.unwrap();
    assert_eq!(stats.requests_failed, 1, "{stats:#?}");
    let errors = errors.lock();
    assert!(errors[0].starts_with("Request timed out after 10 seconds"), "{errors:?}");
}

/// As in JS (`if (requestHandlerTimeoutSecs)`), a handler timeout of zero is the default, 60 s.
#[tokio::test(start_paused = true)]
async fn a_zero_handler_timeout_is_the_default() {
    let crawler = BasicCrawler::builder()
        .services(Services::in_memory())
        .max_request_retries(0)
        .request_handler_timeout(Duration::ZERO)
        .request_handler(|_ctx: BasicContext| async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(())
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.test/"]).await.unwrap();
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (1, 0), "{stats:#?}");
}

/// A handler timeout longer than JS's timers take (2^31 - 1 ms) is limited to that, as in JS,
/// instead of overflowing.
#[tokio::test(start_paused = true)]
async fn a_huge_handler_timeout_is_limited() {
    let crawler = BasicCrawler::builder()
        .services(Services::in_memory())
        .max_request_retries(0)
        .request_handler_timeout(Duration::MAX)
        .request_handler(|_ctx: BasicContext| async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            Ok(())
        })
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.test/"]).await.unwrap();
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (1, 0), "{stats:#?}");
}

/// `extend_timeout` in an error handler extends the internal timeout the error handling runs in.
#[tokio::test(start_paused = true)]
async fn error_handlers_can_extend_their_timeout() {
    let configuration = crawlee_core::Configuration {
        internal_timeout: Some(Duration::from_secs(10)),
        ..crawlee_core::Configuration::default()
    };
    let completed = Arc::new(Mutex::new(Vec::new()));
    let handler = |name: &'static str| {
        let completed = completed.clone();
        move |ctx: BasicContext, _error: Arc<anyhow::Error>| {
            let completed = completed.clone();
            async move {
                ctx.extend_timeout(Duration::from_secs(30));
                tokio::time::sleep(Duration::from_secs(20)).await;
                completed.lock().push(name);
                Ok(())
            }
        }
    };
    let crawler = BasicCrawler::builder()
        .services(Services::with_configuration(configuration, Arc::new(crawlee_core::MemoryStorageBackend::new())))
        .max_request_retries(1)
        .request_handler(|_ctx: BasicContext| async move { anyhow::bail!("boom") })
        .error_handler(handler("error handler"))
        .failed_request_handler(handler("failed request handler"))
        .build()
        .unwrap();
    let stats = crawler.run(["https://a.test/"]).await.unwrap();
    assert_eq!(stats.requests_failed, 1, "{stats:#?}");
    assert_eq!(*completed.lock(), ["error handler", "failed request handler"]);
}
