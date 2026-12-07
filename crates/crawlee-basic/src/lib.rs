//! `BasicCrawler` for crawlee-rs: the task loop, retries, sessions, router and statistics every
//! crawler builds on.

pub mod autoscaling;
pub mod context;
pub mod crawler;
pub mod enqueue;
pub mod error_tracker;
pub mod errors;
pub mod handler;
pub mod proxy;
pub mod robots;
pub mod router;
pub mod send_request;
pub mod session;
pub mod sitemap;
pub mod sitemap_loader;
pub mod statistics;
pub mod telemetry;
pub mod throttling;
pub mod timeout;

pub use crate::autoscaling::{
    ConcurrencyGovernor, ConcurrencyOptions, ConcurrencySystem, LoadSignal, LoadSignalStartContext, LoadSignalsOptions,
};
pub use crate::context::{BasicContext, CleanupFailure, CrawlingContext, ErrorSnapshotSource};
pub use crate::crawler::{
    BasicCrawler, BasicCrawlerBuilder, BuildError, CrawlerOptions, ExportFormat, RespectRobotsTxtFile,
    SetStatusMessageOptions, StatusCodeOptions, StatusMessageCallback, StatusMessageInfo, StorageWriteMode,
    StorageWritePolicy, TaskLoopOptions, TaskLoopPredicate, TransactionalStorage,
};
pub use crate::enqueue::{
    CrawlerAddRequestsOptions, EnqueueLinksOptions, RequestTransform, SkipReason, SkippedRequest,
    SkippedRequestCallback, SkippedRequestOutput, TransformedRequest, skipped_request_callback,
};
pub use crate::error_tracker::{ErrorTracker, ErrorTrackerOptions};
pub use crate::errors::{
    ContextPipelineCleanupError, ErrorKind, MissingRouteError, MissingSessionError, NavigationSkippedError,
    PersistentRateLimitError, RequestSkipped, SkipRequestError,
};
pub use crate::handler::{ErrorHandler, FnMiddleware, Identity, Middleware, RequestHandler, Then};
pub use crate::proxy::{ProxyConfiguration, ProxyInfo, ProxySource};
pub use crate::robots::{FindRobotsTxtOptions, RobotsTxtFile};
pub use crate::router::Router;
pub use crate::send_request::{SearchParams, SendRequestOptions};
pub use crate::session::{
    BLOCKED_STATUS_CODES, CrawlerSession, NewSessionOptions, Session, SessionOptions, SessionPool, SessionPoolError,
    SessionPoolOptions, SessionSource,
};
pub use crate::sitemap::{Sitemap, SitemapOptions};
pub use crate::sitemap_loader::{SitemapRequestLoader, SitemapRequestLoaderOptions};
pub use crate::statistics::{
    CalculatedStatistics, FinalStatistics, StateExtensionOptions, StatisticState, Statistics, StatisticsRecorder,
};
pub use crate::throttling::{ThrottleBy, ThrottledDomains, ThrottlingOptions, ThrottlingRequestManager};
pub use crawlee_core::HttpUrlListFetcher;
pub use crawlee_core::storage::batched_adds::AddRequestsBatchedResult;
