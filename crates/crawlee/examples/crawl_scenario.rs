//! Runs one scenario of `conformance/scenarios` with the [`HtmlCrawler`], and prints what happened as
//! one JSON line. `compare.mjs` calls it; `crawl.mjs` is the counterpart with Crawlee for JS, and
//! the two have to take the same steps and options.
//!
//! It panics on what a scenario should not have.

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use crawlee::basic::session::{SessionOptions, SessionPool};
use crawlee::basic::*;
use crawlee::core::{RequestOptions, StorageIdentifier};
use crawlee::http::charset::Charset;
use crawlee::http::{HtmlPipeline, HttpCrawlerOptions};
use crawlee::utils::UrlPattern;
use crawlee::*;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

struct App {
    scenario: Value,
    trace: Mutex<Vec<Value>>,
    visits: Mutex<HashMap<String, usize>>,
    crawler: OnceLock<BasicCrawler<HtmlPipeline>>,
}

impl App {
    fn trace(&self, event: Value) {
        self.trace.lock().unwrap().push(event);
    }
}

/// A value of the scenario, as the type an option takes.
fn to<T: DeserializeOwned>(value: &Value) -> T {
    serde_json::from_value(value.clone()).unwrap_or_else(|err| panic!("{value}: {err}"))
}

fn seconds(value: &Value) -> Duration {
    Duration::from_secs_f64(to(value))
}

fn entries(value: &Value) -> impl Iterator<Item = (&str, &Value)> {
    value.as_object().into_iter().flatten().map(|(key, value)| (key.as_str(), value))
}

/// The plan of a page: its own, or the one for all others.
fn plan_of(plans: &Value, url: &str) -> Value {
    let url = Url::parse(url).unwrap();
    let path = url.query().map_or_else(|| url.path().to_owned(), |query| format!("{}?{query}", url.path()));
    plans.get(path).or(plans.get("*")).cloned().unwrap_or_else(|| json!([]))
}

fn patterns(value: &Value) -> Vec<UrlPattern> {
    let pattern = |value: &Value| match value["re"].as_str() {
        Some(regex) => UrlPattern::regex(regex).unwrap(),
        None => UrlPattern::glob(to::<String>(value)),
    };
    value.as_array().unwrap().iter().map(pattern).collect()
}

fn transform(name: &str) -> Arc<dyn Fn(RequestOptions) -> TransformedRequest + Send + Sync> {
    match name {
        "skipB" => Arc::new(|request| match request.url.contains('b') {
            true => TransformedRequest::Skip,
            false => request.into(),
        }),
        "unchanged" => Arc::new(|_| TransformedRequest::Unchanged),
        "key" => Arc::new(|request| {
            let key = format!("k:{}", request.url);
            request.unique_key(key).label("T").into()
        }),
        "post" => Arc::new(|request| request.method("POST").payload("x=1").into()),
        _ => panic!("transform {name}"),
    }
}

fn reason(reason: SkipReason) -> &'static str {
    match reason {
        SkipReason::RobotsTxt => "robotsTxt",
        SkipReason::Limit => "limit",
        SkipReason::Filters => "filters",
        SkipReason::Transform => "transform",
        SkipReason::Redirect => "redirect",
        SkipReason::Depth => "depth",
        SkipReason::Manual => "manual",
    }
}

fn request(value: &Value) -> anyhow::Result<Request> {
    if let Some(url) = value.as_str() {
        return Ok(Request::builder(url).build()?);
    }
    let mut request = Request::builder(to::<String>(&value["url"]));
    for (name, value) in entries(value) {
        request = match name {
            "url" => request,
            "method" => request.method(to::<String>(value)),
            "payload" => request.payload(to::<String>(value)),
            "label" => request.label(to::<String>(value)),
            "uniqueKey" => request.unique_key(to::<String>(value)),
            "headers" => request.headers(to::<HashMap<String, String>>(value)),
            "userData" => request.user_data(value)?,
            "useExtendedUniqueKey" => request.use_extended_unique_key(to(value)),
            "keepUrlFragment" => request.keep_url_fragment(to(value)),
            "noRetry" => request.no_retry(to(value)),
            "maxRetries" => request.max_retries(to(value)),
            "skipNavigation" => request.skip_navigation(to(value)),
            _ => panic!("request option {name}"),
        };
    }
    Ok(request.build()?)
}

/// Sets the options that `enqueue_links`, `add_requests` and `run` share. `$wrap` makes the value of
/// those that are optional in only one of the structs.
macro_rules! set_add_options {
    ($app:expr, $options:expr, $values:expr, $strategy:expr, { $($name:literal => $set:expr),* $(,)? }) => {
        for (name, value) in entries($values) {
            match name {
                "strategy" => $options.strategy = $strategy(to(value)),
                "include" => $options.include = Some(patterns(value)),
                "exclude" => $options.exclude = patterns(value),
                "label" => $options.label = Some(to(value)),
                "userData" => $options.user_data = Some(to(value)),
                "limit" => $options.limit = Some(to(value)),
                "forefront" => $options.forefront = to(value),
                "transform" => $options.transform = Some(transform(value.as_str().unwrap())),
                "skipLog" => {
                    let app = $app.clone();
                    $options.on_skipped_request = Some(Arc::new(move |skipped: SkippedRequest| {
                        app.trace(json!({
                            "t": "skip-call", "url": skipped.request.url, "reason": reason(skipped.reason),
                        }));
                        Box::pin(async { Ok(()) })
                    }));
                }
                $($name => $set(value),)*
                _ => panic!("option {name}"),
            }
        }
    };
}

fn enqueue_options(app: &Arc<App>, values: &Value) -> EnqueueLinksOptions {
    let mut options = EnqueueLinksOptions::new();
    let (mut selector, mut base_url) = (None, None);
    set_add_options!(app, options, values, std::convert::identity::<EnqueueStrategy>, {
        "selector" => |value| selector = Some(to(value)),
        "baseUrl" => |value| base_url = Some(Url::parse(&to::<String>(value)).unwrap()),
    });
    options.selector = selector;
    options.base_url = base_url;
    options
}

fn add_options(app: &Arc<App>, values: &Value) -> CrawlerAddRequestsOptions {
    let mut options = CrawlerAddRequestsOptions::new();
    set_add_options!(app, options, values, Some::<EnqueueStrategy>, {});
    options
}

fn added_requests(result: &AddRequestsBatchedResult) -> Value {
    let added = result.added_requests.iter();
    added.map(|added| json!([added.unique_key, added.was_already_present, added.was_already_handled])).collect()
}

fn error(kind: &str, message: &str) -> anyhow::Error {
    match kind {
        "Error" => anyhow::anyhow!("{message}"),
        "NonRetryable" => NonRetryableError::new(message).into(),
        "Retry" => RetryRequestError::new(message).into(),
        "Session" => SessionError::new(message).into(),
        "Critical" => CriticalError::new(message).into(),
        _ => panic!("error {kind}"),
    }
}

/// The request handler's context, or that of an error handler, which has no page.
enum Context {
    Page(Box<HtmlContext>),
    Error(Box<BasicContext>),
}

impl Deref for Context {
    type Target = BasicContext;

    fn deref(&self) -> &BasicContext {
        match self {
            Context::Page(ctx) => ctx,
            Context::Error(ctx) => ctx,
        }
    }
}

impl Context {
    fn page(&self) -> &HtmlContext {
        match self {
            Context::Page(ctx) => ctx,
            Context::Error(_) => panic!("an error handler has no page"),
        }
    }

    fn request_mut(&mut self) -> &mut Request {
        match self {
            Context::Page(ctx) => ctx.request_mut(),
            Context::Error(ctx) => ctx.request_mut(),
        }
    }
}

async fn title(ctx: &HtmlContext) -> anyhow::Result<String> {
    ctx.with_html(|document| document.select("title").unwrap().text()).await
}

async fn run_steps(app: &Arc<App>, plan: &Value, mut ctx: Context) -> anyhow::Result<()> {
    for step in plan.as_array().unwrap() {
        let (name, argument) = entries(step).next().unwrap();
        match name {
            "push" => ctx.push_data(argument).await?,
            "pushTo" => ctx.push_data_to(&argument[1], StorageIdentifier::name(to::<String>(&argument[0]))).await?,
            "page" => {
                let page = ctx.page();
                let request = page.request();
                let item = json!({
                    "url": request.url,
                    "loadedUrl": request.loaded_url,
                    "title": title(page).await?,
                    "status": page.status().as_u16(),
                    "n": request.retry_count,
                });
                page.push_data(&item).await?;
            }
            "set" => {
                let store = ctx.get_key_value_store(StorageIdentifier::Default).await?;
                store.set_value(&to::<String>(&argument[0]), &argument[1]).await?;
            }
            "get" => {
                let store = ctx.get_key_value_store(StorageIdentifier::Default).await?;
                let value: Option<Value> = store.get_value(&to::<String>(argument)).await?;
                app.trace(json!({ "t": "get", "v": value }));
            }
            "enqueue" => {
                let result = ctx.page().enqueue_links(enqueue_options(app, argument)).await?;
                app.trace(json!({ "t": "enqueued", "r": added_requests(&result) }));
            }
            "add" => {
                let requests = argument[0].as_array().unwrap().iter().map(request).collect::<Result<Vec<_>, _>>()?;
                let result = ctx.add_requests_with_options(requests, add_options(app, &argument[1])).await?;
                app.trace(json!({ "t": "added", "r": added_requests(&result) }));
            }
            "throw" => {
                let (kind, message): (String, String) = to(argument);
                return Err(error(&kind, &message));
            }
            "sleep" => tokio::time::sleep(Duration::from_millis(to(argument))).await,
            "inc" => {
                let state = ctx.use_state(|| json!({ "n": 0 })).await?;
                let count = {
                    let mut state = state.lock();
                    let count = state["n"].as_i64().unwrap() + argument.as_i64().unwrap();
                    state["n"] = count.into();
                    count
                };
                app.trace(json!({ "t": "state", "n": count }));
            }
            "send" => {
                let mut options = SendRequestOptions::new();
                for (name, value) in entries(argument) {
                    options = match name {
                        "url" => options.url(Url::parse(&to::<String>(value))?),
                        "method" => options.method(to::<String>(value).parse()?),
                        "body" => options.body(to::<String>(value)),
                        "headers" => entries(value).try_fold(options, |options, (name, value)| {
                            anyhow::Ok(options.header(name.parse()?, to::<String>(value).parse()?))
                        })?,
                        _ => panic!("request option {name}"),
                    };
                }
                let response = ctx.send_request_with(options).await?;
                let status = response.status.as_u16();
                let body = response.body.bytes().await?;
                app.trace(json!({ "t": "sent", "status": status, "body": String::from_utf8_lossy(&body) }));
            }
            "skip" => return Err(ctx.skip_request(argument.as_str())),
            "stop" => app.crawler.get().unwrap().stop(None),
            "text" => {
                let selector: String = to(argument);
                let texts = ctx
                    .page()
                    .with_html(move |document| document.select(&selector).unwrap().map(|element| element.text()));
                app.trace(json!({ "t": "text", "v": texts.await? }));
            }
            "json" => app.trace(json!({ "t": "json", "v": ctx.page().json::<Value>()? })),
            "body" => {
                let page = ctx.page();
                app.trace(json!({ "t": "body", "v": page.text(), "type": page.content_type().mime }));
            }
            "noRetry" => ctx.request_mut().no_retry = to(argument),
            "userData" => {
                for (key, value) in entries(argument) {
                    ctx.request_mut().user_data.insert(key.to_owned(), value.clone());
                }
            }
            _ => panic!("step {name}"),
        }
    }
    Ok(())
}

async fn handle_request(app: Arc<App>, route: String, ctx: HtmlContext) -> anyhow::Result<()> {
    let request = ctx.request();
    let visit = {
        let mut visits = app.visits.lock().unwrap();
        let visit = visits.entry(request.unique_key.clone()).or_default();
        *visit += 1;
        *visit
    };
    let (status, title) = match request.skip_navigation() {
        true => (None, None),
        false => (Some(ctx.status().as_u16()), Some(title(&ctx).await?)),
    };
    app.trace(json!({
        "t": "handler",
        "route": route,
        "url": request.url,
        "loadedUrl": request.loaded_url,
        "key": request.unique_key,
        "retry": request.retry_count,
        "label": request.label(),
        "depth": request.crawl_depth(),
        "method": request.method,
        "userData": request.user_data,
        "status": status,
        "title": title,
    }));
    let mut plan = plan_of(&app.scenario["plans"], &request.url);
    // An array of plans has one for each visit, of which the last repeats.
    if plan[0].is_array() {
        let last = plan.as_array().unwrap().len();
        plan = plan[visit.min(last) - 1].take();
    }
    run_steps(&app, &plan, Context::Page(Box::new(ctx))).await
}

async fn handle_error(
    app: Arc<App>,
    event: &'static str,
    plans: &'static str,
    ctx: BasicContext,
    error: Arc<anyhow::Error>,
) -> anyhow::Result<()> {
    let request = ctx.request();
    app.trace(json!({
        "t": event,
        "url": request.url,
        "retry": request.retry_count,
        "error": format!("{error:#}"),
        "errors": request.error_messages.len(),
        "noRetry": request.no_retry,
    }));
    let plan = plan_of(&app.scenario[plans], &request.url);
    run_steps(&app, &plan, Context::Error(Box::new(ctx))).await
}

fn session_pool(values: &Value) -> SessionPool {
    let mut options = SessionPoolOptions::default();
    for (name, value) in entries(values) {
        match name {
            "maxPoolSize" => options.max_pool_size = to(value),
            "sessionOptions" => {
                let mut session = SessionOptions::default();
                for (name, value) in entries(value) {
                    match name {
                        "maxUsageCount" => session.max_usage_count = to(value),
                        "maxErrorScore" => session.max_error_score = to(value),
                        _ => panic!("session option {name}"),
                    }
                }
                options.session_options = session;
            }
            _ => panic!("session pool option {name}"),
        }
    }
    SessionPool::new(options)
}

fn build_crawler(app: &Arc<App>) -> anyhow::Result<BasicCrawler<HtmlPipeline>> {
    let options = &app.scenario["options"];
    let charset = |value: &Value| Charset::for_label(&to::<String>(value));
    let mut http = HttpCrawlerOptions::default();
    for (name, value) in entries(options) {
        match name {
            "additionalMimeTypes" => http.additional_mime_types = to(value),
            "suggestResponseEncoding" => http.suggest_response_encoding = charset(value),
            "forceResponseEncoding" => http.force_response_encoding = charset(value),
            "saveResponseCookies" => http.save_response_cookies = to(value),
            "navigationTimeoutSecs" => http.navigation_timeout = seconds(value),
            _ => {}
        }
    }
    let mut builder = HtmlCrawler::builder_with_options(http).max_concurrency(1);
    for (name, value) in entries(options) {
        builder = match name {
            "maxConcurrency" => builder.max_concurrency(to(value)),
            "maxRequestRetries" => builder.max_request_retries(to(value)),
            "maxRequestsPerCrawl" => builder.max_requests_per_crawl(to(value)),
            "maxCrawlDepth" => builder.max_crawl_depth(to(value)),
            "requestHandlerTimeoutSecs" => builder.request_handler_timeout(seconds(value)),
            "respectRobotsTxtFile" => match value["userAgent"].as_str() {
                Some(agent) => builder.respect_robots_txt_file(RespectRobotsTxtFile::UserAgent(agent.to_owned())),
                None => builder.respect_robots_txt_file(to::<bool>(value)),
            },
            "sameDomainDelaySecs" => builder.same_domain_delay(seconds(value)),
            "blockedStatusCodes" => builder.blocked_status_codes(to::<Vec<u16>>(value)),
            "retryOnBlocked" => builder.retry_on_blocked(to(value)),
            "ignoreHttpErrorStatusCodes" => builder.ignore_http_error_status_codes(to::<Vec<u16>>(value)),
            "additionalHttpErrorStatusCodes" => builder.additional_http_error_status_codes(to::<Vec<u16>>(value)),
            "transactionalStorage" => builder.transactional_storage(to::<bool>(value)),
            "sessionPool" => builder.session_pool(Arc::new(session_pool(value))),
            // Of `run()`, or set above.
            "run"
            | "additionalMimeTypes"
            | "suggestResponseEncoding"
            | "forceResponseEncoding"
            | "saveResponseCookies"
            | "navigationTimeoutSecs" => builder,
            _ => panic!("crawler option {name}"),
        };
    }

    let handler = |route: &str| {
        let (app, route) = (app.clone(), route.to_owned());
        move |ctx: HtmlContext| handle_request(app.clone(), route.clone(), ctx)
    };
    let error_handler = |event, plans| {
        let app = app.clone();
        move |ctx: BasicContext, error: Arc<anyhow::Error>| handle_error(app.clone(), event, plans, ctx, error)
    };
    // One handler, or a router with one for each label; `null` stands for the default one.
    builder = match app.scenario["routes"].as_array() {
        None => builder.request_handler(handler("handler")),
        Some(labels) => {
            let router = Router::new();
            for label in labels {
                match label.as_str() {
                    Some(label) => router.add_handler(label, handler(label)),
                    None => router.add_default_handler(handler("default")),
                };
            }
            builder.request_handler(router)
        }
    };
    if app.scenario.get("onError").is_some() {
        builder = builder.error_handler(error_handler("error", "onError"));
    }
    let skips = app.clone();
    Ok(builder
        .failed_request_handler(error_handler("failed", "onFailed"))
        .on_skipped_request(move |skipped: SkippedRequest| {
            skips.trace(json!({
                "t": "skip",
                "url": skipped.request.url,
                "reason": reason(skipped.reason),
                "message": skipped.message,
            }));
            async { anyhow::Ok(()) }
        })
        .build()?)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().with_max_level(tracing_subscriber::filter::LevelFilter::OFF).init();
    let mut args = std::env::args().skip(1);
    let (Some(file), Some(port)) = (args.next(), args.next()) else {
        anyhow::bail!("usage: crawl_scenario <scenario.json> <port of the fixture server>");
    };
    let text = std::fs::read_to_string(file)?
        .replace("{{B}}", &format!("http://127.0.0.1:{port}"))
        .replace("{{L}}", &format!("http://localhost:{port}"));
    let app = Arc::new(App {
        scenario: serde_json::from_str(&text)?,
        trace: Mutex::default(),
        visits: Mutex::default(),
        crawler: OnceLock::new(),
    });
    let crawler = build_crawler(&app)?;
    let _ = app.crawler.set(crawler.clone());

    let mut runs = Vec::new();
    for requests in app.scenario["runs"].as_array().unwrap() {
        let requests = requests.as_array().unwrap().iter().map(request).collect::<Result<Vec<_>, _>>()?;
        let options = add_options(&app, &app.scenario["options"]["run"]);
        runs.push(match crawler.run_with_options(requests, options).await {
            Ok(stats) => json!({
                "succeeded": stats.requests_succeeded,
                "failed": stats.requests_failed,
                "total": stats.requests_total,
                "retryHistogram": stats.retry_histogram,
            }),
            Err(err) => json!({ "error": format!("{err:#}") }),
        });
    }
    let state = serde_json::to_value(crawler.statistics().state())?;
    let result = json!({
        "trace": *app.trace.lock().unwrap(),
        "runs": runs,
        "state": {
            "requestsRetries": state["requestsRetries"],
            "requestsWithStatusCode": state["requestsWithStatusCode"],
        },
    });
    println!("\n@@{result}");
    Ok(())
}
