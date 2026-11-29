//! The spans of a crawl, named and attributed as `@crawlee/otel` names its OpenTelemetry spans.
//!
//! They are `tracing` spans: with `tracing-opentelemetry` they become OpenTelemetry spans, with the
//! same names, the request attributes (`crawlee.request.id`, `url.full`, `http.request.method`,
//! `crawlee.request.retry_count`), `code.function.name`, `otel.kind` (`client` for the HTTP
//! request) and, on failure, `otel.status_code = "ERROR"` with the error as
//! `otel.status_message`. The crawler's log events are `tracing` events too, which the same
//! subscriber can export as OpenTelemetry logs.
//!
//! | Span | Covers |
//! |---|---|
//! | `crawlee.crawler.run` | A run of the crawler (`crawlee.crawler.type`: `HttpCrawler`, …) |
//! | `crawlee.crawler.handleRequest` | A request after its navigation: the handler, the commit and marking it handled |
//! | `crawlee.crawler.runRequestHandler` | The request handler |
//! | `crawlee.crawler.requestFunctionErrorHandler` | The error handler |
//! | `crawlee.crawler.handleFailedRequestHandler` | The failed request handler |
//! | `crawlee.http.makeHttpRequest` | The HTTP request of an HTTP crawler |

use std::fmt::Display;

use tracing::Span;
use tracing::field::Empty;

use crawlee_core::Request;

/// The spans about one request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestSpan {
    HandleRequest,
    RunRequestHandler,
    RequestFunctionErrorHandler,
    HandleFailedRequestHandler,
    MakeHttpRequest,
}

macro_rules! request_span {
    ($name:literal, $function:literal, $kind:literal, $request:expr) => {{
        let request = $request;
        tracing::info_span!(
            $name,
            otel.name = $name,
            otel.kind = $kind,
            otel.status_code = Empty,
            otel.status_message = Empty,
            code.function.name = $function,
            crawlee.request.id = request.id.as_deref().unwrap_or_default(),
            url.full = %request.url,
            http.request.method = %request.method,
            crawlee.request.retry_count = request.retry_count,
        )
    }};
}

/// The span `kind` of `request`.
pub fn request_span(kind: RequestSpan, request: &Request) -> Span {
    match kind {
        RequestSpan::HandleRequest => {
            request_span!("crawlee.crawler.handleRequest", "BasicCrawler.handleRequest", "internal", request)
        }
        RequestSpan::RunRequestHandler => {
            request_span!("crawlee.crawler.runRequestHandler", "BasicCrawler.runRequestHandler", "internal", request)
        }
        RequestSpan::RequestFunctionErrorHandler => request_span!(
            "crawlee.crawler.requestFunctionErrorHandler",
            "BasicCrawler.requestFunctionErrorHandler",
            "internal",
            request
        ),
        RequestSpan::HandleFailedRequestHandler => request_span!(
            "crawlee.crawler.handleFailedRequestHandler",
            "BasicCrawler.handleFailedRequestHandler",
            "internal",
            request
        ),
        RequestSpan::MakeHttpRequest => {
            request_span!("crawlee.http.makeHttpRequest", "HttpCrawler.makeHttpRequest", "client", request)
        }
    }
}

/// The span of a run of a crawler of `crawler_type` (`crawlee.crawler.run`).
pub fn run_span(crawler_type: &str) -> Span {
    tracing::info_span!(
        "crawlee.crawler.run",
        otel.name = "crawlee.crawler.run",
        otel.kind = "internal",
        otel.status_code = Empty,
        otel.status_message = Empty,
        code.function.name = "BasicCrawler.run",
        "crawlee.crawler.type" = crawler_type,
    )
}

/// Marks `span` failed with `error`, as `@crawlee/otel` sets the status of a span whose method
/// threw. Successful spans keep the unset status.
pub fn record_error(span: &Span, error: &dyn Display) {
    span.record("otel.status_code", "ERROR");
    span.record("otel.status_message", tracing::field::display(error));
}

/// Records the outcome of what `span` covers.
pub(crate) fn record_result<T>(span: &Span, result: &anyhow::Result<T>) {
    if let Err(error) = result {
        record_error(span, &format_args!("{error:#}"));
    }
}
