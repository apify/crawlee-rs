//! Read-only request sources ([`RequestLoader`]), the [`RequestManagerTandem`] that feeds one into
//! a request queue, and the [`PacingSignal`]s a crawler sends its request manager.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;

use super::backend::RequestQueueOperationInfo;
use super::batched_adds::{AddRequestsBatchedOptions, AddRequestsBatchedResult, RequestStream};
use super::request_queue::RequestManager;
use crate::errors::StorageResult;
use crate::request::Request;

/// Which requests a pacing signal covers (`PacingScope`): a hostname, a registrable domain, or
/// a grouping of a manager's own, by name.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum PacingScope {
    Hostname,
    RegistrableDomain,
    Other(String),
}

/// Something a crawler learned about how fast it may hit a site, offered to its request manager
/// with [`RequestManager::record_pacing_signal`]. A manager that paces requests (such as a
/// `ThrottlingRequestManager`) takes it; a plain queue ignores it.
#[derive(Clone, Debug, PartialEq)]
pub enum PacingSignal {
    /// The site answered HTTP 429, possibly with a `Retry-After`. The scope is how far the refusal
    /// reaches, if the reporter can tell; without one, the manager applies it however it groups
    /// requests.
    RateLimited { url: String, wait: Option<Duration>, scope: Option<PacingScope> },
    /// The site asks for at least `interval` between requests (robots.txt `Crawl-delay`).
    MinInterval { url: String, interval: Duration, scope: Option<PacingScope> },
    /// At least `interval` between requests to every site (`same_domain_delay`).
    MinIntervalEverywhere { interval: Duration, scope: Option<PacingScope> },
}

/// Whether a request source has a request now, will have one later, never will, or is done: the
/// answer of [`RequestLoader::check_readiness`] (`RequestSourceStatus` of `checkReadiness`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestSourceStatus {
    /// The next fetch is expected to hand a request over.
    Ready,
    /// Nothing to fetch now, but the source is not done: requests are in progress, are being
    /// added in the background, or are held back until `ready_at` (when known).
    Waiting { ready_at: Option<Instant> },
    /// The source holds requests it cannot make progress on. Only a manager that paces its own
    /// requests gets there, such as a `ThrottlingRequestManager` whose domain keeps answering 429.
    Stalled { reason: String },
    /// Everything was handled.
    Finished,
}

impl RequestSourceStatus {
    /// The status of two sources read as one (`joinRequestSourceStatuses`): `Ready` first, then
    /// `Waiting`, `Stalled` and `Finished`. Of two waiting sources, the earlier known wake-up
    /// wins.
    pub fn join(self, other: RequestSourceStatus) -> RequestSourceStatus {
        use RequestSourceStatus::*;
        match (self, other) {
            (Ready, _) | (_, Ready) => Ready,
            // A source with work, now or later, masks a stalled one: the stall only matters once
            // nothing else can make progress.
            (Waiting { ready_at: a }, Waiting { ready_at: b }) => Waiting {
                ready_at: match (a, b) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                },
            },
            (waiting @ Waiting { .. }, _) | (_, waiting @ Waiting { .. }) => waiting,
            (stalled @ Stalled { .. }, _) | (_, stalled @ Stalled { .. }) => stalled,
            (Finished, Finished) => Finished,
        }
    }
}

/// A read-only source of requests, like a list or a sitemap (`IRequestLoader`). Crawlers use one
/// through a [`RequestManagerTandem`], which moves its requests into a queue so they can be
/// retried. Every [`RequestManager`] is one as well.
#[async_trait]
pub trait RequestLoader: Send + Sync {
    /// The next request to process, now in progress until it is marked as handled; `None` when
    /// there is none right now.
    async fn fetch_next_request(&self) -> StorageResult<Option<Request>>;
    /// Ends the processing of a fetched request (`markRequestAsHandled`).
    async fn mark_request_as_handled(&self, request: &mut Request) -> StorageResult<Option<RequestQueueOperationInfo>>;
    /// Whether a request can be fetched now, later, never, or all work is done
    /// (`checkReadiness`). A source that holds requests back says when they are ready in
    /// [`Waiting`](RequestSourceStatus::Waiting), and one that can stall says so here.
    async fn check_readiness(&self) -> StorageResult<RequestSourceStatus>;
    /// No request can be fetched right now: [`check_readiness`](Self::check_readiness) is not
    /// `Ready` (extra).
    async fn is_empty(&self) -> StorageResult<bool> {
        Ok(self.check_readiness().await? != RequestSourceStatus::Ready)
    }
    /// All work is done, nothing pending and nothing in progress:
    /// [`check_readiness`](Self::check_readiness) is `Finished` (extra).
    async fn is_finished(&self) -> StorageResult<bool> {
        Ok(self.check_readiness().await? == RequestSourceStatus::Finished)
    }
    /// Requests handled (`getHandledCount`).
    async fn handled_count(&self) -> StorageResult<u64>;
    /// Requests not handled yet, in progress included (`getPendingCount`).
    async fn pending_count(&self) -> StorageResult<u64>;
    /// Requests handled or not (`getTotalCount`).
    async fn total_count(&self) -> StorageResult<u64> {
        Ok(self.handled_count().await? + self.pending_count().await?)
    }
}

/// A [`RequestLoader`] in front of a [`RequestManager`]: each fetch first moves one request from
/// the loader to the front of the manager, then fetches from the manager. Retries, new links and
/// persistence are therefore the manager's business, as in JS.
pub struct RequestManagerTandem {
    loader: Arc<dyn RequestLoader>,
    /// The manager, once opened.
    manager: tokio::sync::OnceCell<Arc<dyn RequestManager>>,
    /// Opens the manager on first use.
    factory: RequestManagerFactory,
    /// The expected processing time set before the manager was opened, set on it when it opens.
    expected_processing_time: parking_lot::Mutex<Option<Duration>>,
}

/// Opens a request manager on first use, for a [`RequestManagerTandem`] built with
/// [`with_manager_factory`](RequestManagerTandem::with_manager_factory).
pub type RequestManagerFactory =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = StorageResult<Arc<dyn RequestManager>>> + Send>> + Send + Sync>;

impl RequestManagerTandem {
    pub fn new(loader: Arc<dyn RequestLoader>, manager: Arc<dyn RequestManager>) -> Self {
        let opened = manager.clone();
        let tandem = Self::with_manager_factory(
            loader,
            Arc::new(move || {
                let manager = opened.clone();
                Box::pin(async move { Ok(manager) })
            }),
        );
        // Nothing to open: resolved from the start, so pacing signals reach it right away.
        let _ = tandem.manager.set(manager);
        tandem
    }

    /// The loader in front of the manager `factory` opens on first use (the request manager as a
    /// factory in Crawlee for JS), so that a tandem nobody fetches from opens no storage.
    pub fn with_manager_factory(loader: Arc<dyn RequestLoader>, factory: RequestManagerFactory) -> Self {
        RequestManagerTandem {
            loader,
            manager: tokio::sync::OnceCell::new(),
            factory,
            expected_processing_time: parking_lot::Mutex::new(None),
        }
    }

    /// The manager, opened on first use, with the expected processing time set since.
    async fn manager(&self) -> StorageResult<Arc<dyn RequestManager>> {
        let manager = self
            .manager
            .get_or_try_init(|| async {
                let manager = (self.factory)().await?;
                let expected = *self.expected_processing_time.lock();
                if let Some(duration) = expected {
                    manager.set_expected_request_processing_time(duration).await?;
                }
                Ok::<_, crate::errors::StorageError>(manager)
            })
            .await?;
        Ok(manager.clone())
    }

    /// Moves one request from the loader to the front of the manager. A request the manager
    /// refuses is dropped, and `false` returned: nothing is fetched from the manager then.
    async fn transfer_next_request(&self) -> StorageResult<bool> {
        let Some(mut request) = self.loader.fetch_next_request().await? else {
            return Ok(true);
        };
        let added = self.manager().await?.add_request(request.clone(), true).await;
        // Handled either way, so that it does not stay in progress in the loader.
        self.loader.mark_request_as_handled(&mut request).await?;
        if let Err(err) = added {
            tracing::error!(
                url = %request.url,
                unique_key = %request.unique_key,
                "Adding request from the RequestLoader to the RequestManager failed, the request has been dropped. {err}"
            );
            return Ok(false);
        }
        Ok(true)
    }
}

#[async_trait]
impl RequestLoader for RequestManagerTandem {
    async fn fetch_next_request(&self) -> StorageResult<Option<Request>> {
        // Only the loader's state decides: a manager waiting out a backoff must not hold back
        // the loader's requests.
        if self.loader.check_readiness().await? == RequestSourceStatus::Ready && !self.transfer_next_request().await? {
            return Ok(None);
        }
        self.manager().await?.fetch_next_request().await
    }

    async fn mark_request_as_handled(&self, request: &mut Request) -> StorageResult<Option<RequestQueueOperationInfo>> {
        self.manager().await?.mark_request_as_handled(request).await
    }

    /// The loader and the manager read as one source.
    async fn check_readiness(&self) -> StorageResult<RequestSourceStatus> {
        let loader = self.loader.check_readiness().await?;
        Ok(loader.join(self.manager().await?.check_readiness().await?))
    }

    async fn handled_count(&self) -> StorageResult<u64> {
        self.manager().await?.handled_count().await
    }

    async fn total_count(&self) -> StorageResult<u64> {
        Ok(self.manager().await?.total_count().await? + self.loader.pending_count().await?)
    }

    async fn pending_count(&self) -> StorageResult<u64> {
        Ok(self.manager().await?.pending_count().await? + self.loader.pending_count().await?)
    }
}

#[async_trait]
impl RequestManager for RequestManagerTandem {
    /// Purges the manager; the loader is read-only (`purge` of the tandem in JS).
    async fn purge(&self) -> StorageResult<()> {
        self.manager().await?.purge().await
    }

    async fn add_request(&self, request: Request, forefront: bool) -> StorageResult<RequestQueueOperationInfo> {
        self.manager().await?.add_request(request, forefront).await
    }

    async fn add_requests_batched(
        &self,
        requests: RequestStream,
        options: AddRequestsBatchedOptions,
    ) -> StorageResult<AddRequestsBatchedResult> {
        self.manager().await?.add_requests_batched(requests, options).await
    }

    async fn reclaim_request(
        &self,
        request: &Request,
        forefront: bool,
    ) -> StorageResult<Option<RequestQueueOperationInfo>> {
        self.manager().await?.reclaim_request(request, forefront).await
    }

    async fn set_expected_request_processing_time(&self, duration: Duration) -> StorageResult<()> {
        *self.expected_processing_time.lock() = Some(duration);
        // Not worth opening the manager for: it is set when it opens.
        match self.manager.get() {
            Some(manager) => manager.set_expected_request_processing_time(duration).await,
            None => Ok(()),
        }
    }

    async fn extend_request_processing_time(&self, request: &Request, by: Duration) -> StorageResult<bool> {
        self.manager().await?.extend_request_processing_time(request, by).await
    }

    /// Not taken until the manager is open, as in JS.
    fn record_pacing_signal(&self, signal: &PacingSignal) -> StorageResult<bool> {
        match self.manager.get() {
            Some(manager) => manager.record_pacing_signal(signal),
            None => Ok(false),
        }
    }
}

#[cfg(test)]
mod tests {
    use parking_lot::Mutex;

    use super::*;
    use crate::storage::memory::MemoryStorageBackend;
    use crate::{RequestQueue, StorageIdentifier};

    struct ListLoader {
        pending: Mutex<Vec<Request>>,
        handled: Mutex<u64>,
    }

    #[async_trait]
    impl RequestLoader for ListLoader {
        async fn fetch_next_request(&self) -> StorageResult<Option<Request>> {
            Ok(self.pending.lock().pop())
        }
        async fn mark_request_as_handled(&self, _: &mut Request) -> StorageResult<Option<RequestQueueOperationInfo>> {
            *self.handled.lock() += 1;
            Ok(None)
        }
        async fn check_readiness(&self) -> StorageResult<RequestSourceStatus> {
            Ok(if self.pending.lock().is_empty() { RequestSourceStatus::Finished } else { RequestSourceStatus::Ready })
        }
        async fn handled_count(&self) -> StorageResult<u64> {
            Ok(*self.handled.lock())
        }
        async fn pending_count(&self) -> StorageResult<u64> {
            Ok(self.pending.lock().len() as u64)
        }
    }

    #[tokio::test]
    async fn moves_loader_requests_into_the_queue() {
        let backend = MemoryStorageBackend::new();
        let queue = Arc::new(RequestQueue::open(&backend, &StorageIdentifier::Default).await.unwrap());
        queue.add_requests(vec!["https://a.test/queued".into()], false).await.unwrap();
        let loader = Arc::new(ListLoader {
            pending: Mutex::new(vec!["https://a.test/2".into(), "https://a.test/1".into()]),
            handled: Mutex::new(0),
        });
        let tandem = RequestManagerTandem::new(loader.clone(), queue.clone());

        let mut urls = Vec::new();
        while let Some(mut request) = tandem.fetch_next_request().await.unwrap() {
            urls.push(request.url.clone());
            tandem.mark_request_as_handled(&mut request).await.unwrap();
        }
        // Loader requests go to the front of the queue.
        assert_eq!(urls, ["https://a.test/1", "https://a.test/2", "https://a.test/queued"]);
        assert!(tandem.is_finished().await.unwrap());
        assert_eq!(loader.handled_count().await.unwrap(), 2);
        assert_eq!(tandem.handled_count().await.unwrap(), 3);
    }

    /// A manager that refuses every add, and counts the fetches.
    #[derive(Default)]
    struct RefusingManager {
        fetches: Mutex<u32>,
    }

    #[async_trait]
    impl RequestLoader for RefusingManager {
        async fn fetch_next_request(&self) -> StorageResult<Option<Request>> {
            *self.fetches.lock() += 1;
            Ok(None)
        }

        async fn mark_request_as_handled(&self, _: &mut Request) -> StorageResult<Option<RequestQueueOperationInfo>> {
            Ok(None)
        }

        async fn check_readiness(&self) -> StorageResult<RequestSourceStatus> {
            Ok(RequestSourceStatus::Finished)
        }

        async fn handled_count(&self) -> StorageResult<u64> {
            Ok(0)
        }

        async fn pending_count(&self) -> StorageResult<u64> {
            Ok(0)
        }
    }

    #[async_trait]
    impl RequestManager for RefusingManager {
        fn record_pacing_signal(&self, _: &PacingSignal) -> StorageResult<bool> {
            Ok(false)
        }

        async fn add_request(&self, _: Request, _: bool) -> StorageResult<RequestQueueOperationInfo> {
            Err(crate::StorageError::Backend("Add failed".into()))
        }

        async fn add_requests_batched(
            &self,
            _: RequestStream,
            _: crate::storage::batched_adds::AddRequestsBatchedOptions,
        ) -> StorageResult<crate::storage::batched_adds::AddRequestsBatchedResult> {
            Err(crate::StorageError::Backend("Add failed".into()))
        }

        async fn reclaim_request(&self, _: &Request, _: bool) -> StorageResult<Option<RequestQueueOperationInfo>> {
            Ok(None)
        }
    }

    /// A manager passed as a factory is opened on first use, with the expected processing time
    /// set before it opened, and a pacing signal is not taken before.
    #[tokio::test]
    async fn a_manager_factory_opens_on_first_use() {
        let services = crate::Services::in_memory();
        let opened = Arc::new(Mutex::new(0));
        let factory: RequestManagerFactory = {
            let (services, opened) = (services.clone(), opened.clone());
            Arc::new(move || {
                let (services, opened) = (services.clone(), opened.clone());
                Box::pin(async move {
                    *opened.lock() += 1;
                    let queue = services.open_request_queue(&crate::StorageIdentifier::Default).await?;
                    Ok(Arc::new(queue) as Arc<dyn RequestManager>)
                })
            })
        };
        let loader =
            Arc::new(ListLoader { pending: Mutex::new(vec!["https://a.test/1".into()]), handled: Mutex::new(0) });
        let tandem = RequestManagerTandem::with_manager_factory(loader, factory);

        tandem.set_expected_request_processing_time(Duration::from_secs(5)).await.unwrap();
        let signal = PacingSignal::MinIntervalEverywhere { interval: Duration::from_secs(1), scope: None };
        assert!(!tandem.record_pacing_signal(&signal).unwrap());
        assert_eq!(*opened.lock(), 0);

        let mut request = tandem.fetch_next_request().await.unwrap().unwrap();
        assert_eq!(request.url, "https://a.test/1");
        tandem.mark_request_as_handled(&mut request).await.unwrap();
        assert!(tandem.is_finished().await.unwrap());
        assert_eq!(*opened.lock(), 1, "opened once");
    }

    #[tokio::test]
    async fn a_request_the_manager_refuses_is_dropped() {
        let loader = Arc::new(ListLoader {
            pending: Mutex::new(vec!["https://a.test/2".into(), "https://a.test/1".into()]),
            handled: Mutex::new(0),
        });
        let manager = Arc::new(RefusingManager::default());
        let tandem = RequestManagerTandem::new(loader.clone(), manager.clone());

        // Marked as handled on the loader, and the manager is not fetched from this round.
        assert!(tandem.fetch_next_request().await.unwrap().is_none());
        assert_eq!(loader.handled_count().await.unwrap(), 1);
        assert_eq!(*manager.fetches.lock(), 0);
    }

    #[test]
    fn statuses_join_by_precedence() {
        use RequestSourceStatus::*;
        let soon = Instant::now();
        let later = soon + Duration::from_secs(1);
        let stalled = || Stalled { reason: "x".into() };
        assert_eq!(stalled().join(Ready), Ready);
        assert_eq!(Waiting { ready_at: None }.join(stalled()), Waiting { ready_at: None });
        assert_eq!(stalled().join(Finished), stalled());
        assert_eq!(Finished.join(Waiting { ready_at: Some(later) }), Waiting { ready_at: Some(later) });
        assert_eq!(
            Waiting { ready_at: Some(later) }.join(Waiting { ready_at: Some(soon) }),
            Waiting { ready_at: Some(soon) }
        );
        assert_eq!(Waiting { ready_at: None }.join(Waiting { ready_at: Some(soon) }), Waiting { ready_at: Some(soon) });
        assert_eq!(Finished.join(Finished), Finished);
    }
}
