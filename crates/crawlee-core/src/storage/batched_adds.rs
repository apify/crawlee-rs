//! Adding requests in batches (`addRequestsBatched` / `drainRequestBatches` of Crawlee for JS): the
//! first batch is added before returning, the rest in the background, so that a crawl starts on
//! the first requests while the others are still being added.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::stream::{BoxStream, Stream, StreamExt};
use parking_lot::Mutex;
use tokio::task::JoinHandle;

use super::backend::ProcessedRequest;
use crate::errors::{StorageError, StorageResult};
use crate::request::Request;
use crate::transaction::{StorageWriteMode, active_storage_transaction};

/// The requests given to
/// [`RequestManager::add_requests_batched`](super::request_queue::RequestManager::add_requests_batched)
/// (`RequestsLike`): read as the batches are added, so that a large or slow source (one that
/// checks robots.txt, say) is never read whole before the first batch. An error ends it, and
/// fails the batch that would have held the request.
pub struct RequestStream(BoxStream<'static, StorageResult<Request>>);

impl RequestStream {
    pub fn new(stream: impl Stream<Item = StorageResult<Request>> + Send + 'static) -> Self {
        RequestStream(stream.boxed())
    }

    /// Up to `size` requests: fewer at the end, none when it is over.
    async fn next_chunk(&mut self, size: usize) -> StorageResult<Vec<Request>> {
        let mut chunk = Vec::new();
        while chunk.len() < size {
            match self.0.next().await {
                Some(request) => chunk.push(request?),
                None => break,
            }
        }
        Ok(chunk)
    }

    /// Every request left.
    pub async fn collect_all(mut self) -> StorageResult<Vec<Request>> {
        self.next_chunk(usize::MAX).await
    }
}

impl Stream for RequestStream {
    type Item = StorageResult<Request>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_next_unpin(cx)
    }
}

impl std::fmt::Debug for RequestStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RequestStream")
    }
}

impl From<Vec<Request>> for RequestStream {
    fn from(requests: Vec<Request>) -> Self {
        RequestStream::new(futures::stream::iter(requests.into_iter().map(Ok)))
    }
}

/// Options of [`RequestManager::add_requests_batched`](super::request_queue::RequestManager::add_requests_batched).
#[derive(Clone, Debug)]
pub struct AddRequestsBatchedOptions {
    pub forefront: bool,
    /// Wait for every batch to be added, not just the first.
    pub wait_for_all_requests_to_be_added: bool,
    /// Requests per batch. 1000 by default.
    pub batch_size: usize,
    /// Pause after each background batch. 1 s by default.
    pub wait_between_batches: Duration,
    /// Add at most this many requests that are new to the manager (not already present); no
    /// batch is larger than what is left of it, and the requests after it are not read. With
    /// [`wait_for_all_requests_to_be_added`](Self::wait_for_all_requests_to_be_added), they are
    /// returned in [`requests_over_limit`](AddRequestsBatchedResult::requests_over_limit).
    pub max_new_requests: Option<usize>,
}

impl Default for AddRequestsBatchedOptions {
    fn default() -> Self {
        AddRequestsBatchedOptions {
            forefront: false,
            wait_for_all_requests_to_be_added: false,
            batch_size: 1000,
            wait_between_batches: Duration::from_millis(1000),
            max_new_requests: None,
        }
    }
}

/// What [`RequestManager::add_requests_batched`](super::request_queue::RequestManager::add_requests_batched)
/// added before returning, and the batches still being added.
#[derive(Debug, Default)]
pub struct AddRequestsBatchedResult {
    /// The requests added so far: the first batch, or all of them when
    /// [`wait_for_all_requests_to_be_added`](AddRequestsBatchedOptions::wait_for_all_requests_to_be_added)
    /// is set.
    pub added_requests: Vec<ProcessedRequest>,
    /// The batches added in the background, with the requests they add. `None` when there are none.
    /// Dropping it leaves them running.
    pub wait_for_all_requests_to_be_added: Option<JoinHandle<StorageResult<Vec<ProcessedRequest>>>>,
    /// The requests not added because the
    /// [`max_new_requests`](AddRequestsBatchedOptions::max_new_requests) budget was used up; only
    /// when every batch was awaited, as reading them could take long otherwise.
    pub requests_over_limit: Vec<Request>,
}

/// Counts background batches that have not finished, so that a request manager does not report
/// itself finished while requests are still being added (`#inProgressRequestBatchCount`).
#[derive(Clone, Debug, Default)]
pub struct InProgressBatches(Arc<Mutex<BatchCount>>);

#[derive(Debug, Default)]
struct BatchCount {
    /// Bumped by [`reset`](InProgressBatches::reset): batches started before no longer count.
    generation: u64,
    count: usize,
}

impl InProgressBatches {
    pub fn any(&self) -> bool {
        self.0.lock().count > 0
    }

    /// Forgets the batches being added, as a purge does in JS (`#inProgressRequestBatchCount = 0`).
    /// They keep running, but no longer count, not even when they end.
    pub fn reset(&self) {
        let mut batches = self.0.lock();
        batches.generation += 1;
        batches.count = 0;
    }

    fn start(&self) -> InProgressGuard {
        let mut batches = self.0.lock();
        batches.count += 1;
        InProgressGuard { batches: self.0.clone(), generation: batches.generation }
    }
}

/// Decrements the count when the background batches end, even if they panic.
struct InProgressGuard {
    batches: Arc<Mutex<BatchCount>>,
    generation: u64,
}

impl Drop for InProgressGuard {
    fn drop(&mut self) {
        let mut batches = self.batches.lock();
        if batches.generation == self.generation {
            batches.count -= 1;
        }
    }
}

/// Batches added in the background that failed (JS's `AggregateError`); the batches after a
/// failed one were still added.
#[derive(Debug)]
pub struct BackgroundBatchesError {
    pub errors: Vec<StorageError>,
}

impl std::fmt::Display for BackgroundBatchesError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} batch(es) of requests could not be added to the queue", self.errors.len())?;
        if let Some(first) = self.errors.first() {
            write!(f, "; first: {first}")?;
        }
        Ok(())
    }
}

impl std::error::Error for BackgroundBatchesError {}

/// The chunks of a [`RequestStream`], none larger than the budget left.
struct Chunks {
    requests: RequestStream,
    batch_size: usize,
    /// What is left of `max_new_requests`.
    budget: Option<usize>,
}

impl Chunks {
    async fn next(&mut self) -> StorageResult<Vec<Request>> {
        let size = self.budget.map_or(self.batch_size, |budget| budget.min(self.batch_size));
        if size == 0 {
            return Ok(Vec::new());
        }
        self.requests.next_chunk(size).await
    }

    /// Spends the budget on the requests a chunk added that were new.
    fn spend(&mut self, processed: &[ProcessedRequest]) {
        if let Some(budget) = &mut self.budget {
            *budget = budget.saturating_sub(processed.iter().filter(|request| !request.was_already_present).count());
        }
    }
}

/// Adds `requests` in batches of [`batch_size`](AddRequestsBatchedOptions::batch_size) with
/// `process_chunk` (`drainRequestBatches`): the first before returning, the rest in a background
/// task paced by [`wait_between_batches`](AddRequestsBatchedOptions::wait_between_batches) and
/// counted in `in_progress`. The batch after the first is read before returning, to know whether
/// there is one. `process_chunk` gets whether the chunk is the first.
///
/// With [`max_new_requests`](AddRequestsBatchedOptions::max_new_requests), only that many
/// requests new to the manager are added; the rest is read and reported as over the limit only
/// when every batch is awaited.
///
/// In a storage transaction under the `deferred` request queue policy, every batch is added
/// before returning, without a wait between them: the batches only journal their requests, and a
/// batch added after the transaction would have nothing to journal them in.
pub async fn drain_request_batches<F, Fut>(
    requests: RequestStream,
    options: &AddRequestsBatchedOptions,
    in_progress: &InProgressBatches,
    process_chunk: F,
) -> StorageResult<AddRequestsBatchedResult>
where
    F: Fn(Vec<Request>, bool) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = StorageResult<Vec<ProcessedRequest>>> + Send + 'static,
{
    // Leftovers are only reported when the caller waits anyway, as in JS.
    let reports_over_limit = options.max_new_requests.is_some() && options.wait_for_all_requests_to_be_added;
    let mut chunks = Chunks { requests, batch_size: options.batch_size.max(1), budget: options.max_new_requests };
    let over_limit = |chunks: Chunks| async move {
        if reports_over_limit { chunks.requests.collect_all().await } else { Ok(Vec::new()) }
    };

    let first = chunks.next().await?;
    if first.is_empty() {
        let requests_over_limit = over_limit(chunks).await?;
        return Ok(AddRequestsBatchedResult { requests_over_limit, ..Default::default() });
    }
    let mut added_requests = process_chunk(first, true).await?;
    chunks.spend(&added_requests);
    let next = chunks.next().await?;
    if next.is_empty() {
        let requests_over_limit = over_limit(chunks).await?;
        return Ok(AddRequestsBatchedResult { added_requests, requests_over_limit, ..Default::default() });
    }

    if active_storage_transaction()
        .is_some_and(|transaction| transaction.policy().request_queue == StorageWriteMode::Deferred)
    {
        let mut chunk = next;
        while !chunk.is_empty() {
            let processed = process_chunk(chunk, false).await?;
            chunks.spend(&processed);
            added_requests.extend(processed);
            chunk = chunks.next().await?;
        }
        let requests_over_limit = over_limit(chunks).await?;
        return Ok(AddRequestsBatchedResult { added_requests, requests_over_limit, ..Default::default() });
    }

    let guard = in_progress.start();
    let wait_between_batches = options.wait_between_batches;
    let awaits_remainder = options.wait_for_all_requests_to_be_added;
    let remainder = async move {
        let _guard = guard;
        let mut added = Vec::new();
        let mut failures = Vec::new();
        let mut chunk = next;
        while !chunk.is_empty() {
            match process_chunk(chunk, false).await {
                Ok(processed) => {
                    chunks.spend(&processed);
                    added.extend(processed);
                }
                Err(error) if awaits_remainder => return Err(error),
                Err(error) => {
                    // Nobody waits for this batch, and losing it must not cost the ones after it.
                    tracing::error!("A batch of requests could not be added to the queue in the background: {error}");
                    failures.push(error);
                }
            }
            tokio::time::sleep(wait_between_batches).await;
            chunk = match chunks.next().await {
                Ok(chunk) => chunk,
                Err(error) if awaits_remainder => return Err(error),
                // The input failed, not a batch: the remainder fails with that error, as the
                // iteration of the chunks throws out of JS's loop.
                Err(error) => {
                    tracing::error!("Adding requests to the queue in the background failed: {error}");
                    return Err(error);
                }
            };
        }
        // Whoever does await the remainder still learns that it was not added in full.
        if !failures.is_empty() {
            return Err(StorageError::Backend(Box::new(BackgroundBatchesError { errors: failures })));
        }
        Ok((added, chunks))
    };

    // An awaited remainder runs in the caller's task, and so in its storage transaction, which
    // records its requests too. One that is not awaited may outlive the transaction, so it runs
    // without one, as in JS (`withDirectStorageAccess`): a task does not inherit task-locals.
    if awaits_remainder {
        let (rest_added, chunks) = remainder.await?;
        added_requests.extend(rest_added);
        let requests_over_limit = over_limit(chunks).await?;
        return Ok(AddRequestsBatchedResult { added_requests, requests_over_limit, ..Default::default() });
    }
    let remainder = tokio::spawn(async move { remainder.await.map(|(added, _)| added) });
    Ok(AddRequestsBatchedResult {
        added_requests,
        wait_for_all_requests_to_be_added: Some(remainder),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::backend::StorageIdentifier;
    use crate::storage::memory::MemoryStorageBackend;
    use crate::storage::request_loader::RequestLoader;
    use crate::storage::request_queue::{RequestManager, RequestQueue};

    fn requests(paths: &[&str]) -> Vec<Request> {
        paths.iter().map(|path| Request::from(format!("https://example.com/{path}"))).collect()
    }

    fn urls(requests: &[Request]) -> Vec<&str> {
        requests.iter().map(|request| request.url.as_str()).collect()
    }

    async fn queue() -> RequestQueue {
        RequestQueue::open(&MemoryStorageBackend::new(), &StorageIdentifier::Default).await.unwrap()
    }

    #[tokio::test]
    async fn the_budget_counts_only_new_requests() {
        let queue = queue().await;
        queue.add_requests(requests(&["a", "b"]), false).await.unwrap();
        let options = AddRequestsBatchedOptions {
            batch_size: 2,
            wait_between_batches: Duration::ZERO,
            max_new_requests: Some(2),
            wait_for_all_requests_to_be_added: true,
            ..Default::default()
        };

        let result = queue.add_requests_batched(requests(&["a", "b", "c", "d", "e"]).into(), options).await.unwrap();
        assert_eq!(result.added_requests.iter().filter(|added| !added.was_already_present).count(), 2);
        assert!(result.wait_for_all_requests_to_be_added.is_none(), "every batch is awaited");
        assert_eq!(urls(&result.requests_over_limit), ["https://example.com/e"]);
        assert_eq!(queue.get_info().await.unwrap().total_request_count, 4);
    }

    /// JS runs an awaited remainder in the transaction it was called in, and one that is not
    /// awaited outside of it (`withDirectStorageAccess`).
    #[tokio::test]
    async fn only_awaited_batches_are_recorded_in_the_transaction() {
        use crate::transaction::StorageTransaction;

        for (wait, recorded) in [(true, 3), (false, 1)] {
            let queue = queue().await;
            let options = AddRequestsBatchedOptions {
                batch_size: 1,
                wait_between_batches: Duration::ZERO,
                wait_for_all_requests_to_be_added: wait,
                ..Default::default()
            };
            let tx = Arc::new(StorageTransaction::new());
            let result = tx.run(queue.add_requests_batched(requests(&["a", "b", "c"]).into(), options)).await.unwrap();
            if let Some(remainder) = result.wait_for_all_requests_to_be_added {
                remainder.await.unwrap().unwrap();
            }
            assert_eq!(tx.view().enqueued_urls.len(), recorded, "waiting: {wait}");
            assert_eq!(queue.get_info().await.unwrap().total_request_count, 3);
        }
    }

    #[tokio::test]
    async fn a_batch_is_never_larger_than_the_budget_left() {
        let queue = queue().await;
        let options = AddRequestsBatchedOptions {
            max_new_requests: Some(3),
            wait_for_all_requests_to_be_added: true,
            ..Default::default()
        };

        let result = queue.add_requests_batched(requests(&["a", "b", "c", "d", "e"]).into(), options).await.unwrap();
        assert_eq!(result.added_requests.len(), 3);
        assert_eq!(urls(&result.requests_over_limit), ["https://example.com/d", "https://example.com/e"]);
        assert_eq!(queue.get_info().await.unwrap().total_request_count, 3);

        let options = AddRequestsBatchedOptions {
            max_new_requests: Some(0),
            wait_for_all_requests_to_be_added: true,
            ..Default::default()
        };
        let result = queue.add_requests_batched(requests(&["f"]).into(), options).await.unwrap();
        assert!(result.added_requests.is_empty());
        assert_eq!(result.requests_over_limit.len(), 1);
    }

    /// As `drainRequestBatches` in JS: the first batch and the one after it are read before the
    /// call returns, the rest as the background batches go; over a budget without waiting for every
    /// batch, the requests left are not read at all.
    #[tokio::test]
    async fn requests_are_read_as_the_batches_go() {
        let read = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = |paths: &[&str]| {
            let read = read.clone();
            RequestStream::new(futures::stream::iter(requests(paths)).map(move |request| {
                read.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(request)
            }))
        };
        let queue = queue().await;
        let options = AddRequestsBatchedOptions {
            batch_size: 2,
            wait_between_batches: Duration::from_millis(50),
            ..Default::default()
        };
        let result =
            queue.add_requests_batched(counted(&["a", "b", "c", "d", "e", "f"]), options.clone()).await.unwrap();
        assert_eq!(result.added_requests.len(), 2);
        assert_eq!(read.load(std::sync::atomic::Ordering::SeqCst), 4, "the first batch, and the next one peeked");
        assert_eq!(result.wait_for_all_requests_to_be_added.unwrap().await.unwrap().unwrap().len(), 4);
        assert_eq!(read.load(std::sync::atomic::Ordering::SeqCst), 6);

        read.store(0, std::sync::atomic::Ordering::SeqCst);
        let budget = AddRequestsBatchedOptions { max_new_requests: Some(3), ..options };
        let result = queue.add_requests_batched(counted(&["g", "h", "i", "j", "k", "l"]), budget).await.unwrap();
        let rest = result.wait_for_all_requests_to_be_added.unwrap().await.unwrap().unwrap();
        assert_eq!(result.added_requests.len() + rest.len(), 3);
        assert!(result.requests_over_limit.is_empty(), "only reported when every batch is awaited");
        assert_eq!(read.load(std::sync::atomic::Ordering::SeqCst), 3, "nothing over the budget is read");
    }

    #[tokio::test]
    async fn a_failed_background_batch_does_not_stop_the_rest() {
        let added = Arc::new(Mutex::new(Vec::new()));
        let process = {
            let added = added.clone();
            move |chunk: Vec<Request>, _first: bool| {
                let added = added.clone();
                async move {
                    if chunk.iter().any(|request| request.url.ends_with("/b")) {
                        return Err(StorageError::InvalidArgument("rejected".into()));
                    }
                    added.lock().extend(chunk.iter().map(|request| request.url.clone()));
                    Ok(chunk
                        .iter()
                        .map(|request| ProcessedRequest {
                            unique_key: request.unique_key.clone(),
                            request_id: String::new(),
                            was_already_present: false,
                            was_already_handled: false,
                        })
                        .collect())
                }
            }
        };
        let options =
            AddRequestsBatchedOptions { batch_size: 1, wait_between_batches: Duration::ZERO, ..Default::default() };
        let result =
            drain_request_batches(requests(&["a", "b", "c"]).into(), &options, &InProgressBatches::default(), process)
                .await
                .unwrap();
        let err = result.wait_for_all_requests_to_be_added.unwrap().await.unwrap().unwrap_err();
        assert_eq!(
            err.to_string(),
            "storage backend error: 1 batch(es) of requests could not be added to the queue; first: rejected"
        );
        assert_eq!(*added.lock(), ["https://example.com/a", "https://example.com/c"]);
    }

    #[tokio::test]
    async fn pending_requests_are_counted() {
        let queue = queue().await;
        queue.add_requests(requests(&["a", "b", "c"]), false).await.unwrap();
        let mut request = queue.fetch_next_request().await.unwrap().unwrap();
        // A request in progress is still pending.
        assert_eq!(queue.pending_count().await.unwrap(), 3);
        queue.mark_request_as_handled(&mut request).await.unwrap();
        assert_eq!(queue.pending_count().await.unwrap(), 2);
    }
}
