//! The spans of a crawl, as `@crawlee/otel` names them: captured with a `tracing` layer.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Router as AxumRouter;
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse};
use axum::routing::get;
use parking_lot::Mutex;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing_subscriber::layer::{Context, SubscriberExt as _};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{Layer, Registry};

use crawlee_core::Services;
use crawlee_http::{HttpContext, HttpCrawler};

#[derive(Clone, Debug, Default)]
struct CapturedSpan {
    name: String,
    parent: Option<String>,
    fields: BTreeMap<String, String>,
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<CapturedSpan>>>);

struct Fields<'a>(&'a mut BTreeMap<String, String>);

impl Visit for Fields<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}").trim_matches('"').to_owned());
    }
}

/// The index of a span in the capture.
struct Index(usize);

impl<S: tracing::Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Capture {
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let span = ctx.span(id).unwrap();
        let mut fields = BTreeMap::new();
        attrs.record(&mut Fields(&mut fields));
        let parent = span.parent().map(|parent| parent.name().to_owned());
        let mut spans = self.0.lock();
        spans.push(CapturedSpan { name: attrs.metadata().name().to_owned(), parent, fields });
        span.extensions_mut().insert(Index(spans.len() - 1));
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        let span = ctx.span(id).unwrap();
        let extensions = span.extensions();
        let Some(Index(index)) = extensions.get::<Index>() else { return };
        values.record(&mut Fields(&mut self.0.lock()[*index].fields));
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_crawl_has_the_spans_of_crawlee_otel() {
    let app = AxumRouter::new()
        .route("/ok", get(|| async { Html("<title>ok</title>") }))
        .route("/broken", get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "down").into_response() }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let capture = Capture::default();
    let _guard = tracing::subscriber::set_default(Registry::default().with(capture.clone()));

    let crawler = HttpCrawler::builder()
        .services(Services::in_memory())
        .max_request_retries(1)
        .request_handler(|_ctx: HttpContext| async move { Ok(()) })
        .error_handler(|_ctx, _error| async move { Ok(()) })
        .failed_request_handler(|_ctx, _error| async move { Ok(()) })
        .build()
        .unwrap();
    crawler.run([format!("http://{addr}/ok"), format!("http://{addr}/broken")]).await.unwrap();

    let spans = capture.0.lock().clone();
    let named = |name: &str| spans.iter().filter(|span| span.name == name).collect::<Vec<_>>();

    let run = named("crawlee.crawler.run");
    assert_eq!(run.len(), 1);
    assert_eq!(run[0].fields["crawlee.crawler.type"], "HttpCrawler");
    assert_eq!(run[0].fields["code.function.name"], "BasicCrawler.run");

    // The successful request: its HTTP request, then the handler within `handleRequest`.
    let handle = named("crawlee.crawler.handleRequest");
    assert_eq!(handle.len(), 1, "only a request whose navigation succeeded is handled");
    assert_eq!(handle[0].parent.as_deref(), Some("crawlee.crawler.run"));
    assert_eq!(handle[0].fields["url.full"], format!("http://{addr}/ok"));
    assert_eq!(handle[0].fields["http.request.method"], "GET");
    assert_eq!(handle[0].fields["crawlee.request.retry_count"], "0");
    assert!(!handle[0].fields.contains_key("otel.status_code"), "a success leaves the status unset");
    let handler = named("crawlee.crawler.runRequestHandler");
    assert_eq!(handler.len(), 1);
    assert_eq!(handler[0].parent.as_deref(), Some("crawlee.crawler.handleRequest"));

    let http = named("crawlee.http.makeHttpRequest");
    assert_eq!(http.len(), 3, "one for /ok, two attempts of /broken");
    assert!(http.iter().all(|span| span.fields["otel.kind"] == "client"));
    assert!(http.iter().all(|span| span.parent.as_deref() == Some("crawlee.crawler.run")));

    // The failing request: the error handler before its retry, then the failed request handler.
    let error_handler = named("crawlee.crawler.requestFunctionErrorHandler");
    assert_eq!(error_handler.len(), 1);
    assert_eq!(error_handler[0].fields["url.full"], format!("http://{addr}/broken"));
    assert_eq!(error_handler[0].fields["crawlee.request.retry_count"], "0");
    let failed = named("crawlee.crawler.handleFailedRequestHandler");
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].fields["crawlee.request.retry_count"], "1");
}

#[tokio::test(flavor = "current_thread")]
async fn a_failing_handler_marks_its_spans_failed() {
    let app = AxumRouter::new().route("/ok", get(|| async { Html("<title>ok</title>") }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let capture = Capture::default();
    let _guard = tracing::subscriber::set_default(Registry::default().with(capture.clone()));
    let crawler = HttpCrawler::builder()
        .services(Services::in_memory())
        .max_request_retries(0)
        .request_handler(|_ctx: HttpContext| async move { anyhow::bail!("no price on the page") })
        .build()
        .unwrap();
    crawler.run([format!("http://{addr}/ok")]).await.unwrap();

    let spans = capture.0.lock().clone();
    for name in ["crawlee.crawler.handleRequest", "crawlee.crawler.runRequestHandler"] {
        let span = spans.iter().find(|span| span.name == name).unwrap();
        assert_eq!(span.fields["otel.status_code"], "ERROR", "{name}");
        assert_eq!(span.fields["otel.status_message"], "no price on the page", "{name}");
    }
    let run = spans.iter().find(|span| span.name == "crawlee.crawler.run").unwrap();
    assert!(!run.fields.contains_key("otel.status_code"), "the run itself succeeded");
}
