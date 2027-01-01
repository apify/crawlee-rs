//! End-to-end crawls against a local fixture site.
//!
//! The site is reachable as both `127.0.0.1` and `localhost`, which gives two hostnames on one
//! server for testing enqueue strategies and redirects that leave the scope.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::Router as AxumRouter;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::get;
use serde::Deserialize;
use serde_json::{Value, json};

use crawlee_basic::SessionPoolOptions;
use crawlee_core::Services;
use crawlee_http::{EnqueueLinksOptions, HtmlContext, HtmlCrawler, HttpContext, HttpCrawler, HttpCrawlerOptions};

#[derive(Clone, Default)]
struct Hits(Arc<parking_lot::Mutex<BTreeMap<String, usize>>>);

impl Hits {
    fn hit(&self, path: &str) {
        *self.0.lock().entry(path.to_owned()).or_default() += 1;
    }
    fn get(&self, path: &str) -> usize {
        self.0.lock().get(path).copied().unwrap_or(0)
    }
}

async fn serve() -> (SocketAddr, Hits) {
    let hits = Hits::default();

    async fn page(State(hits): State<Hits>, Path(name): Path<String>, headers: HeaderMap) -> Response {
        hits.hit(&format!("/page/{name}"));
        let port = headers
            .get(header::HOST)
            .and_then(|h| h.to_str().ok())
            .and_then(|h| h.rsplit(':').next())
            .unwrap_or("80")
            .to_owned();
        let body = match name.as_str() {
            "start" => format!(
                r#"<html><head><title>Start</title></head><body>
                <a href="/page/a">A</a>
                <a href="b?x=1&amp;y=2">B (relative, with an entity)</a>
                <a href="/page/a#fragment">A again</a>
                <a href="http://localhost:{port}/page/other-host">other host</a>
                <a href="mailto:someone@example.com">mail</a>
                <a href="/page/error">error</a>
                </body></html>"#
            ),
            "a" => r#"<html><head><title>A</title></head><body><a href="/page/c">C</a><a href="/page/start">back</a></body></html>"#.to_owned(),
            other => format!("<html><head><title>{other}</title></head><body></body></html>"),
        };
        Html(body).into_response()
    }

    let app = AxumRouter::new()
        .route(
            "/page/error",
            get(|State(hits): State<Hits>| async move {
                hits.hit("/page/error");
                (StatusCode::INTERNAL_SERVER_ERROR, "database is down").into_response()
            }),
        )
        .route("/page/{name}", get(page))
        .route(
            "/blocked",
            get(|State(hits): State<Hits>| async move {
                hits.hit("/blocked");
                (StatusCode::FORBIDDEN, Html("<p>go away</p>")).into_response()
            }),
        )
        .route("/missing", get(|| async { (StatusCode::NOT_FOUND, Html("<title>Not found</title>")) }))
        .route(
            "/image.png",
            get(|State(hits): State<Hits>| async move {
                hits.hit("/image.png");
                ([(header::CONTENT_TYPE, "image/png")], vec![0u8, 1, 2]).into_response()
            }),
        )
        .route(
            "/czech",
            get(|| async {
                let (bytes, _, _) = encoding_rs::WINDOWS_1250
                    .encode("<html><head><meta charset=\"windows-1250\"><title>Žluťoučký kůň</title></head></html>");
                ([(header::CONTENT_TYPE, "text/html")], bytes.into_owned())
            }),
        )
        .route(
            "/czech-header",
            get(|| async {
                let (bytes, _, _) =
                    encoding_rs::WINDOWS_1250.encode("<html><head><title>Žluťoučký kůň</title></head></html>");
                ([(header::CONTENT_TYPE, "text/html; charset=windows-1250")], bytes.into_owned())
            }),
        )
        .route(
            "/czech.json",
            get(|| async {
                let (bytes, _, _) = encoding_rs::WINDOWS_1250.encode("\"Žluťoučký kůň\"");
                ([(header::CONTENT_TYPE, "application/json; charset=windows-1250")], bytes.into_owned())
            }),
        )
        .route(
            "/latin1.json",
            get(|| async {
                ([(header::CONTENT_TYPE, "application/json; charset=latin1")], vec![b'"', b'c', 0xE9, b'"'])
            }),
        )
        .route(
            "/api/items",
            get(|| async {
                axum::Json(json!({ "items": [{ "id": 1, "name": "one" }, { "id": 2, "name": "two" }], "total": 2 }))
            }),
        )
        .route(
            "/api/error",
            get(|| async { (StatusCode::SERVICE_UNAVAILABLE, axum::Json(json!({ "message": "try later" }))) }),
        )
        .route("/login", get(|| async { ([(header::SET_COOKIE, "token=secret; Path=/")], Redirect::to("/private")) }))
        .route(
            "/private",
            get(|headers: HeaderMap| async move {
                let has_token = headers
                    .get(header::COOKIE)
                    .and_then(|c| c.to_str().ok())
                    .is_some_and(|c| c.contains("token=secret"));
                if has_token {
                    Html("<title>Private</title>").into_response()
                } else {
                    StatusCode::UNAUTHORIZED.into_response()
                }
            }),
        )
        .route(
            "/leave",
            get(|headers: HeaderMap| async move {
                let port = headers
                    .get(header::HOST)
                    .and_then(|h| h.to_str().ok())
                    .and_then(|h| h.rsplit(':').next())
                    .unwrap_or("80")
                    .to_owned();
                Redirect::temporary(&format!("http://localhost:{port}/page/elsewhere"))
            }),
        )
        .route(
            "/leave-to-captcha",
            get(|headers: HeaderMap| async move {
                let port = headers
                    .get(header::HOST)
                    .and_then(|h| h.to_str().ok())
                    .and_then(|h| h.rsplit(':').next())
                    .unwrap_or("80")
                    .to_owned();
                Redirect::temporary(&format!("http://localhost:{port}/captcha"))
            }),
        )
        .route(
            "/captcha",
            get(|State(hits): State<Hits>| async move {
                hits.hit("/captcha");
                Html(r#"<html><body><iframe src="/_Incapsula_Resource?x=1"></iframe></body></html>"#)
            }),
        )
        .route(
            "/echo",
            axum::routing::any(|method: axum::http::Method, headers: HeaderMap| async move {
                let cookies: Vec<_> = headers
                    .get_all(header::COOKIE)
                    .iter()
                    .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
                    .collect();
                let length = headers.get(header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()).map(str::to_owned);
                axum::Json(json!({ "method": method.as_str(), "contentLength": length, "cookies": cookies }))
            }),
        )
        .with_state(hits.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (addr, hits)
}

#[tokio::test]
async fn html_crawl_follows_same_hostname_links() {
    let (addr, hits) = serve().await;
    let crawler = HtmlCrawler::builder()
        .services(Services::in_memory())
        .max_request_retries(1)
        .request_handler(|ctx: HtmlContext| async move {
            let title = ctx.with_html(|doc| doc.title()).await?;
            ctx.push_data(&json!({ "path": ctx.url().path(), "query": ctx.url().query(), "title": title, "depth": ctx.request().crawl_depth() })).await?;
            ctx.enqueue_links(EnqueueLinksOptions::new()).await?;
            Ok(())
        })
        .build()
        .unwrap();

    let stats = crawler.run([format!("http://{addr}/page/start")]).await.unwrap();

    // start, a, b, c succeed; error fails after 1 retry; other-host and mailto are not enqueued.
    assert_eq!(stats.requests_succeeded, 4, "{stats:#?}");
    assert_eq!(stats.requests_failed, 1);
    assert_eq!(hits.get("/page/error"), 2);
    assert_eq!(hits.get("/page/other-host"), 0);
    assert_eq!(hits.get("/page/a"), 1, "the #fragment duplicate is deduplicated");
    assert_eq!(crawler.statistics().state().requests_with_status_code.get(&500), Some(&2));

    let mut items = crawler.get_data::<Value>(Default::default()).await.unwrap().items;
    items.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
    let summary: Vec<(String, u64)> =
        items.iter().map(|i| (i["title"].as_str().unwrap().to_owned(), i["depth"].as_u64().unwrap())).collect();
    assert_eq!(summary, [("A".to_owned(), 1), ("b".to_owned(), 1), ("c".to_owned(), 2), ("Start".to_owned(), 0)]);
    let b = items.iter().find(|i| i["path"] == "/page/b").unwrap();
    assert_eq!(b["query"], "x=1&y=2", "attribute entities are decoded");
}

#[tokio::test]
async fn links_resolve_against_the_given_base_url() {
    // As in JS: relative links resolve against `baseUrl ?? loadedUrl ?? url`.
    let (addr, _) = serve().await;
    let base = url::Url::parse(&format!("http://{addr}/page/sub/")).unwrap();
    let expected = base.join("b?x=1&y=2").unwrap();
    let found = Arc::new(parking_lot::Mutex::new(None));
    let out = found.clone();
    let crawler = HtmlCrawler::builder()
        .services(Services::in_memory())
        .request_handler(move |ctx: HtmlContext| {
            let (base, out) = (base.clone(), out.clone());
            async move {
                let extracted = ctx.extract_links(None, Some(&base)).await?;
                // Dropped by the transform, so nothing is crawled; the dropped links are reported.
                let skipped = Arc::new(parking_lot::Mutex::new(Vec::new()));
                let log = skipped.clone();
                ctx.enqueue_links(EnqueueLinksOptions::new().base_url(base).transform(|_| None).on_skipped_request(
                    move |skipped: crawlee_basic::SkippedRequest| {
                        log.lock().push(url::Url::parse(&skipped.request.url).unwrap());
                        std::future::ready(())
                    },
                ))
                .await?;
                let enqueued = skipped.lock().clone();
                *out.lock() = Some((extracted, enqueued));
                Ok(())
            }
        })
        .build()
        .unwrap();

    crawler.run([format!("http://{addr}/page/start")]).await.unwrap();
    let (extracted, enqueued) = found.lock().take().unwrap();
    assert!(extracted.contains(&expected), "{extracted:?}");
    assert!(enqueued.contains(&expected), "{enqueued:?}");
}

#[tokio::test]
async fn request_state_follows_the_request_as_in_js() {
    use crawlee_core::RequestState;
    let (addr, _) = serve().await;
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let (pre, post, handler, errors, failed) = (seen.clone(), seen.clone(), seen.clone(), seen.clone(), seen.clone());
    let options = crawlee_http::HttpCrawlerOptions::default()
        .pre_navigation_hook(move |ctx| {
            let pre = pre.clone();
            async move {
                pre.lock().push(("pre", ctx.request().state()));
                Ok(ctx)
            }
        })
        .post_navigation_hook(move |ctx| {
            let post = post.clone();
            async move {
                post.lock().push(("post", ctx.request().state()));
                Ok(ctx)
            }
        });
    let crawler = HtmlCrawler::builder_with_options(options)
        .services(Services::in_memory())
        .max_request_retries(1)
        .request_handler(move |ctx: HtmlContext| {
            let handler = handler.clone();
            async move {
                handler.lock().push(("handler", ctx.request().state()));
                anyhow::bail!("always fails")
            }
        })
        .failed_request_handler(move |ctx: crawlee_basic::BasicContext, _| {
            let failed = failed.clone();
            async move {
                failed.lock().push(("failed handler", ctx.request().state()));
                Ok(())
            }
        })
        .error_handler(move |ctx: crawlee_basic::BasicContext, _| {
            let errors = errors.clone();
            async move {
                errors.lock().push(("error handler", ctx.request().state()));
                Ok(())
            }
        })
        .build()
        .unwrap();

    crawler.run([format!("http://{addr}/page/start")]).await.unwrap();
    assert_eq!(
        *seen.lock(),
        [
            ("pre", RequestState::BeforeNav),
            ("post", RequestState::AfterNav),
            ("handler", RequestState::RequestHandler),
            ("error handler", RequestState::ErrorHandler),
            ("pre", RequestState::BeforeNav),
            ("post", RequestState::AfterNav),
            ("handler", RequestState::RequestHandler),
            ("failed handler", RequestState::ErrorHandler),
        ]
    );
}

#[tokio::test]
async fn request_bodies_and_cookie_headers_as_in_js() {
    // JS sends a body only with PATCH, POST and PUT (an empty one without a payload), and merges
    // a `cookie` and a `Cookie` header into one.
    let (addr, _) = serve().await;
    let seen = Arc::new(parking_lot::Mutex::new(BTreeMap::new()));
    let out = seen.clone();
    let crawler = HttpCrawler::builder()
        .services(Services::in_memory())
        .request_handler(move |ctx: HttpContext| {
            let out = out.clone();
            async move {
                let echoed: Value = ctx.json()?.expect("a JSON response");
                out.lock().insert(ctx.request().label().unwrap_or_default().to_owned(), echoed);
                Ok(())
            }
        })
        .build()
        .unwrap();

    let echo = format!("http://{addr}/echo");
    let request = |label: &str, method: &str, payload: Option<&str>| {
        let mut builder = crawlee_core::Request::builder(format!("{echo}?{label}")).method(method).label(label);
        if let Some(payload) = payload {
            builder = builder.payload(payload);
        }
        builder.build().unwrap()
    };
    let cookies = crawlee_core::Request::builder(format!("{echo}?cookies"))
        .label("cookies")
        .headers([("Cookie".to_owned(), "a=1; b=2".to_owned()), ("cookie".to_owned(), "b=3; c=é".to_owned())])
        .build()
        .unwrap();
    crawler.run([request("delete", "DELETE", Some("x")), request("post", "POST", None), cookies]).await.unwrap();

    let seen = seen.lock();
    assert_eq!(seen["delete"]["contentLength"], Value::Null, "no body with DELETE");
    // POST gets an empty body, as in JS; reqwest (and impit, the JS default client, built on it)
    // sends an empty body without a `Content-Length`.
    assert_eq!(seen["post"]["method"], "POST");
    assert_eq!(seen["cookies"]["cookies"], json!(["b=2; c=é; a=1"]));
}

#[tokio::test]
async fn enqueue_options_filter_and_label() {
    let (addr, hits) = serve().await;
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let log = seen.clone();

    let router = crawlee_basic::Router::<HtmlContext>::new();
    router.add_default_handler(|ctx: HtmlContext| async move {
        let skipped = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let log = skipped.clone();
        ctx.enqueue_links(
            EnqueueLinksOptions::new()
                .strategy(crawlee_core::EnqueueStrategy::All)
                .exclude(["**/page/error"])
                .label("DETAIL")
                .on_skipped_request(move |skipped: crawlee_basic::SkippedRequest| {
                    log.lock().push(skipped.request.url);
                    std::future::ready(())
                }),
        )
        .await?;
        // Links with another scheme than http(s) are dropped before the filters, unreported.
        assert!(!skipped.lock().iter().any(|url| url.starts_with("mailto:")), "{:?}", skipped.lock());
        assert!(skipped.lock().iter().any(|url| url.ends_with("/page/error")), "{:?}", skipped.lock());
        Ok(())
    });
    router.add_handler("DETAIL", move |ctx: HtmlContext| {
        let log = log.clone();
        async move {
            log.lock().push(ctx.url().to_string());
            Ok(())
        }
    });

    let crawler = HtmlCrawler::builder().services(Services::in_memory()).request_handler(router).build().unwrap();
    crawler.run([format!("http://{addr}/page/start")]).await.unwrap();

    let mut seen = seen.lock().clone();
    seen.sort();
    let port = addr.port();
    assert_eq!(
        seen,
        [
            format!("http://127.0.0.1:{port}/page/a"),
            format!("http://127.0.0.1:{port}/page/b?x=1&y=2"),
            format!("http://localhost:{port}/page/other-host"),
        ]
    );
    assert_eq!(hits.get("/page/error"), 0);
}

#[tokio::test]
async fn blocked_unsupported_and_error_statuses() {
    let (addr, hits) = serve().await;
    let crawler = HttpCrawler::builder()
        .services(Services::in_memory())
        .max_request_retries(2)
        .request_handler(|ctx: HttpContext| async move {
            ctx.push_data(&json!({ "path": ctx.url().path(), "status": ctx.status().as_u16() })).await?;
            Ok(())
        })
        .failed_request_handler(|ctx: crawlee_basic::BasicContext, _e: Arc<anyhow::Error>| async move {
            ctx.push_data(&json!({ "failed": ctx.request().url, "errors": ctx.request().error_messages })).await?;
            Ok(())
        })
        .build()
        .unwrap();

    let stats = crawler
        .run([
            format!("http://{addr}/blocked"),
            format!("http://{addr}/image.png"),
            format!("http://{addr}/missing"),
            format!("http://{addr}/api/error"),
        ])
        .await
        .unwrap();

    assert_eq!(hits.get("/blocked"), 3, "403 is retried with new sessions");
    assert_eq!(hits.get("/image.png"), 1, "unsupported content type is not retried");
    assert_eq!(stats.requests_succeeded, 1, "a 404 still reaches the handler");
    assert_eq!(stats.requests_failed, 3);

    let items = crawler.get_data::<Value>(Default::default()).await.unwrap().items;
    let errors_of = |suffix: &str| -> Vec<String> {
        let item = items.iter().find(|i| i["failed"].as_str().is_some_and(|u| u.ends_with(suffix))).unwrap();
        serde_json::from_value(item["errors"].clone()).unwrap()
    };
    assert_eq!(
        errors_of("/blocked")[0],
        "Detected a session error, retiring session... \nRequest blocked - received 403 status code."
    );
    assert!(errors_of("/image.png")[0].contains("served Content-Type image/png"));
    assert_eq!(errors_of("/api/error")[0], "503 - try later");
    assert!(items.iter().any(|i| i["path"] == "/missing" && i["status"] == 404));
}

#[tokio::test]
async fn typed_json_legacy_charsets_and_cookies() {
    #[derive(Deserialize)]
    struct Listing {
        items: Vec<Item>,
    }
    #[derive(Deserialize)]
    struct Item {
        id: u32,
        name: String,
    }

    let (addr, _hits) = serve().await;
    let crawler = HtmlCrawler::builder()
        .services(Services::in_memory())
        // One session, so the cookie set by /login is sent to /private.
        .session_pool(Arc::new(crawlee_basic::SessionPool::new(SessionPoolOptions {
            max_pool_size: 1,
            ..Default::default()
        })))
        .max_concurrency(1)
        .max_request_retries(0)
        .request_handler(|ctx: HtmlContext| async move {
            if ctx.content_type().is_json() {
                let listing: Listing = ctx.json()?.expect("a JSON response");
                for item in listing.items {
                    ctx.push_data(&json!({ "id": item.id, "name": item.name })).await?;
                }
            } else {
                let title = ctx.with_html(|doc| doc.title()).await?;
                ctx.push_data(&json!({ "title": title })).await?;
            }
            Ok(())
        })
        .build()
        .unwrap();

    let stats = crawler
        .run([format!("http://{addr}/api/items"), format!("http://{addr}/czech"), format!("http://{addr}/login")])
        .await
        .unwrap();
    assert_eq!(stats.requests_failed, 0, "{stats:#?}");

    let items = crawler.get_data::<Value>(Default::default()).await.unwrap().items;
    assert!(items.contains(&json!({ "id": 2, "name": "two" })));
    assert!(items.contains(&json!({ "title": "Žluťoučký kůň" })), "decoded from windows-1250");
    assert!(items.contains(&json!({ "title": "Private" })));
}

/// As `encodeResponse` in JS: a body in an encoding Node's `Buffer` does not read is transcoded to
/// UTF-8, and its encoding is `utf8` then; one it reads (`latin1`) is kept as it came.
#[tokio::test]
async fn bodies_of_other_types_are_transcoded_to_utf8_unless_node_reads_their_encoding() {
    let (addr, _hits) = serve().await;
    let crawler = HtmlCrawler::builder()
        .services(Services::in_memory())
        .max_request_retries(0)
        .request_handler(|ctx: HtmlContext| async move {
            ctx.push_data(&json!({
                "body": ctx.body().to_vec(),
                "charset": ctx.content_type().charset,
                "text": ctx.text(),
            }))
            .await?;
            Ok(())
        })
        .build()
        .unwrap();
    let stats = crawler.run([format!("http://{addr}/czech.json"), format!("http://{addr}/latin1.json")]).await.unwrap();
    assert_eq!(stats.requests_failed, 0, "{stats:#?}");
    let items = crawler.get_data::<Value>(Default::default()).await.unwrap().items;
    assert!(items.contains(&json!({
        "body": "\"Žluťoučký kůň\"".as_bytes(),
        "charset": "utf8",
        "text": "\"Žluťoučký kůň\"",
    })));
    assert!(
        items.contains(&json!({ "body": [b'"', b'c', 0xE9, b'"'], "charset": "latin1", "text": "\"cé\"" })),
        "{items:?}"
    );
}

/// As `parseResponse` in JS, the charset of a decoded page is `utf-8` when its `<meta>` tag gave
/// it, and `utf8` when its header named one Node's `Buffer` does not read.
#[tokio::test]
async fn the_charset_of_a_decoded_page_is_the_one_of_js() {
    let (addr, _hits) = serve().await;
    let crawler = HtmlCrawler::builder()
        .services(Services::in_memory())
        .max_request_retries(0)
        .request_handler(|ctx: HtmlContext| async move {
            let title = ctx.with_html(|doc| doc.title()).await?;
            ctx.push_data(&json!({ "title": title, "charset": ctx.content_type().charset, "path": ctx.url().path() }))
                .await?;
            Ok(())
        })
        .build()
        .unwrap();
    let stats = crawler.run([format!("http://{addr}/czech"), format!("http://{addr}/czech-header")]).await.unwrap();
    assert_eq!(stats.requests_failed, 0, "{stats:#?}");
    let items = crawler.get_data::<Value>(Default::default()).await.unwrap().items;
    assert!(items.contains(&json!({ "title": "Žluťoučký kůň", "charset": "utf-8", "path": "/czech" })), "{items:?}");
    assert!(
        items.contains(&json!({ "title": "Žluťoučký kůň", "charset": "utf8", "path": "/czech-header" })),
        "{items:?}"
    );
}

/// A forced or suggested encoding is reported by its label, unless the body was transcoded.
#[tokio::test]
async fn the_reported_charset_is_the_forced_or_suggested_one() {
    let (addr, _hits) = serve().await;
    let charset = |label: &str| Some(crawlee_http::charset::Charset::for_label(label).unwrap());
    let forced = |label| HttpCrawlerOptions { force_response_encoding: charset(label), ..Default::default() };
    let suggested = |label| HttpCrawlerOptions { suggest_response_encoding: charset(label), ..Default::default() };
    for (options, path, expected) in [
        (forced("utf-8"), "/czech-header", "utf-8"),
        (forced("latin1"), "/latin1.json", "latin1"),
        (forced("windows-1250"), "/latin1.json", "utf8"),
        (suggested("utf-8"), "/api/items", "utf-8"),
        (suggested("utf-16le"), "/latin1.json", "latin1"),
        (suggested("windows-1250"), "/api/items", "utf8"),
        (HttpCrawlerOptions::default(), "/api/items", "utf8"),
    ] {
        let crawler = HttpCrawler::builder_with_options(options)
            .services(Services::in_memory())
            .max_request_retries(0)
            .request_handler(|ctx: HttpContext| async move {
                ctx.push_data(&json!({ "charset": ctx.content_type().charset })).await?;
                Ok(())
            })
            .build()
            .unwrap();
        crawler.run([format!("http://{addr}{path}")]).await.unwrap();
        let items = crawler.get_data::<Value>(Default::default()).await.unwrap().items;
        assert_eq!(items, [json!({ "charset": expected })], "{path}");
    }
}

#[tokio::test]
async fn a_blocked_page_is_retried_even_when_a_redirect_left_the_enqueue_strategy() {
    // As in JS, the enqueue strategy is checked last, after the blocked-page check: a block is
    // retried with another session, which may not be redirected out of scope.
    let (addr, hits) = serve().await;
    let crawler = HtmlCrawler::builder()
        .services(Services::in_memory())
        .retry_on_blocked(true)
        .max_request_retries(1)
        .request_handler(|_ctx: HtmlContext| async move { Ok(()) })
        .build()
        .unwrap();

    let request = crawlee_core::Request::builder(format!("http://{addr}/leave-to-captcha"))
        .enqueue_strategy(crawlee_core::EnqueueStrategy::SameHostname)
        .build()
        .unwrap();
    let stats = crawler.run([request]).await.unwrap();

    assert_eq!(stats.requests_failed, 1);
    assert_eq!(hits.get("/captcha"), 2, "retried once");
}

#[tokio::test]
async fn redirect_outside_the_enqueue_strategy_is_skipped() {
    let (addr, hits) = serve().await;
    let handled = Arc::new(AtomicUsize::new(0));
    let counter = handled.clone();
    let crawler = HtmlCrawler::builder()
        .services(Services::in_memory())
        .request_handler(move |_ctx: HtmlContext| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .build()
        .unwrap();

    let request = crawlee_core::Request::builder(format!("http://{addr}/leave"))
        .enqueue_strategy(crawlee_core::EnqueueStrategy::SameHostname)
        .build()
        .unwrap();
    let stats = crawler.run([request]).await.unwrap();

    assert_eq!(handled.load(Ordering::SeqCst), 0);
    assert_eq!((stats.requests_succeeded, stats.requests_failed), (0, 0), "skipped");
    assert_eq!(hits.get("/page/elsewhere"), 1, "the redirect itself was followed");
}

/// `saveErrorSnapshots`: the page of the first occurrence of each error is saved as HTML in the
/// default key-value store, once for the retries and once for the final failure; a response with
/// an error status, whose body is not read as a page, has none.
#[tokio::test]
async fn error_snapshots_save_the_failed_page() {
    use crawlee_basic::Statistics;
    use crawlee_core::{Configuration, StorageIdentifier};

    let (addr, _hits) = serve().await;
    let dir = tempfile::tempdir().unwrap();
    let services =
        Services::from_configuration(Configuration { storage_dir: dir.path().to_owned(), ..Configuration::default() });
    let statistics = Arc::new(Statistics::with_id("snapshots").with_save_error_snapshots(true));
    let crawler = HttpCrawler::builder()
        .services(services.clone())
        .statistics(statistics.clone())
        .max_request_retries(1)
        .request_handler(|ctx: HttpContext| async move {
            if ctx.request().url.ends_with("/page/a") {
                anyhow::bail!("Price not found on the page");
            }
            Ok(())
        })
        .build()
        .unwrap();
    crawler.run([format!("http://{addr}/page/a"), format!("http://{addr}/page/error")]).await.unwrap();

    // The first error of each group has a snapshot, in both trackers (`firstErrorHtmlUrl`).
    let snapshots = |tree: serde_json::Map<String, Value>| {
        let mut urls = Vec::new();
        let mut groups = vec![Value::Object(tree)];
        while let Some(group) = groups.pop() {
            match group.get("firstErrorHtmlUrl") {
                Some(url) => urls.push(url.as_str().unwrap().to_owned()),
                None => groups.extend(group.as_object().unwrap().values().filter(|v| v.is_object()).cloned()),
            }
        }
        urls
    };
    let state = statistics.state();
    let error_snapshots = snapshots(state.errors);
    assert_eq!(error_snapshots.len(), 1, "{error_snapshots:?}");
    assert_eq!(snapshots(state.retry_errors).len(), 1);
    let url = &error_snapshots[0];
    assert!(url.starts_with("file://"), "{url}");
    let key = url.rsplit('/').next().unwrap().trim_end_matches(".html");
    assert!(key.starts_with("ERROR_SNAPSHOT_") && key.ends_with("_Price-not-found-on-the-page"), "{key}");

    let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    let record = store.get_record(key).await.unwrap().unwrap();
    assert_eq!(record.content_type.as_deref(), Some("text/html"));
    assert!(String::from_utf8_lossy(&record.value).contains("<title>A</title>"));
}

/// The body of an `HtmlContext` is text for every type, so a page of any type is saved.
#[tokio::test]
async fn the_html_crawler_saves_snapshots_of_other_types() {
    use crawlee_basic::Statistics;
    use crawlee_core::StorageIdentifier;

    let (addr, _hits) = serve().await;
    let services = Services::in_memory();
    let crawler = HtmlCrawler::builder()
        .services(services.clone())
        .statistics(Arc::new(Statistics::with_id("json-snapshots").with_save_error_snapshots(true)))
        .max_request_retries(0)
        .request_handler(|_ctx: HtmlContext| async move { anyhow::bail!("No items") })
        .build()
        .unwrap();
    crawler.run([format!("http://{addr}/api/items")]).await.unwrap();

    let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    let keys = store.keys(Some("ERROR_SNAPSHOT_")).await.unwrap();
    assert_eq!(keys.len(), 1);
    let record = store.get_record(&keys[0]).await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&record.value).contains("\"total\":2"));
}

/// `FileDownload`: the handler reads the body as it streams; no status fails the request; a
/// redirect keeps the requested URL and sets the loaded URL to the one the file came from.
#[tokio::test]
async fn file_download_streams_files() {
    use crawlee_http::{FileDownload, FileDownloadContext};

    let file: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
    let served = file.clone();
    let app = AxumRouter::new()
        .route(
            "/file.bin",
            get(move || {
                let served = served.clone();
                async move { ([(header::CONTENT_TYPE, "application/octet-stream")], served).into_response() }
            }),
        )
        .route("/moved", get(|| async { Redirect::temporary("/file.bin") }))
        .route("/missing", get(|| async { (StatusCode::NOT_FOUND, "no such file").into_response() }))
        .route("/unread", get(|| async { "never read".into_response() }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let crawler = FileDownload::builder()
        .services(Services::in_memory())
        .request_handler(|mut ctx: FileDownloadContext| async move {
            if ctx.url().path() == "/unread" {
                return Ok(());
            }
            let mut size = 0;
            let mut chunks = 0;
            let mut digest = 0u64;
            while let Some(chunk) = ctx.chunk().await? {
                size += chunk.len();
                chunks += 1;
                digest = chunk.iter().fold(digest, |acc, byte| acc.wrapping_mul(31).wrapping_add(u64::from(*byte)));
            }
            ctx.push_data(&json!({
                "url": ctx.request().url,
                "loaded_url": ctx.request().loaded_url,
                "status": ctx.status().as_u16(),
                "type": ctx.content_type().mime,
                "size": size,
                "streamed": chunks > 0,
                "digest": digest,
            }))
            .await?;
            Ok(())
        })
        .build()
        .unwrap();
    let base = format!("http://{addr}");
    let stats = crawler
        .run([format!("{base}/file.bin"), format!("{base}/moved"), format!("{base}/missing"), format!("{base}/unread")])
        .await
        .unwrap();
    assert_eq!(stats.requests_succeeded, 4);

    let expected = file.iter().fold(0u64, |acc, byte| acc.wrapping_mul(31).wrapping_add(u64::from(*byte)));
    let mut items: Vec<Value> = crawler.get_data::<Value>(Default::default()).await.unwrap().items;
    items.sort_by_key(|item| item["status"].as_u64());
    assert_eq!(items.len(), 3);
    let mut urls: Vec<&str> = items[..2].iter().map(|item| item["url"].as_str().unwrap()).collect();
    urls.sort();
    assert_eq!(urls, [format!("{base}/file.bin"), format!("{base}/moved")], "a redirect keeps the requested URL");
    for item in &items[..2] {
        assert_eq!(item["loaded_url"], format!("{base}/file.bin"));
        assert_eq!((item["size"].as_u64(), item["digest"].as_u64()), (Some(100_000), Some(expected)));
        assert_eq!(item["type"], "application/octet-stream");
    }
    assert_eq!((items[2]["status"].as_u64(), items[2]["size"].as_u64()), (Some(404), Some(12)));
}

/// `DOMCrawler` with the built-in parser: queries, link extraction and `enqueue_links` through
/// the parser.
#[tokio::test]
async fn dom_crawler_with_the_scraper_parser() {
    use crawlee_http::dom::{DomContext, DomCrawler, ScraperParser};

    let (addr, _hits) = serve().await;
    let crawler = DomCrawler::builder(ScraperParser)
        .services(Services::in_memory())
        .max_requests_per_crawl(3)
        .request_handler(|ctx: DomContext<ScraperParser>| async move {
            let title = ctx.query_selector_one("title", None, |title| title.text()).await?;
            let links = ctx.query_selector_all("a[href]", None, |links| links.len()).await.unwrap_or(0);
            let missing = ctx.query_selector_all("article", None, |found| found.len()).await.unwrap_err();
            ctx.push_data(&json!({ "title": title, "links": links, "missing": missing.to_string() })).await?;
            ctx.enqueue_links(EnqueueLinksOptions::new()).await?;
            Ok(())
        })
        .build()
        .unwrap();
    crawler.run([format!("http://{addr}/page/start")]).await.unwrap();
    let mut items: Vec<Value> = crawler.get_data::<Value>(Default::default()).await.unwrap().items;
    items.sort_by_key(|item| item["title"].as_str().unwrap_or_default().to_owned());
    let titles: Vec<&str> = items.iter().map(|item| item["title"].as_str().unwrap()).collect();
    assert_eq!(titles.len(), 3, "links were enqueued through the parser: {titles:?}");
    let start = items.iter().find(|item| item["title"] == "Start").unwrap();
    assert_eq!(start["links"], 6);
    assert_eq!(start["missing"], "Selector 'article' not found.");
}

/// A parser of one's own: lines of text, with "selectors" as substrings. A mutable parser waits
/// for its selectors up to their timeout.
#[tokio::test]
async fn dom_crawler_with_a_parser_of_its_own() {
    use std::time::{Duration, Instant};

    use crawlee_http::HttpContext;
    use crawlee_http::dom::{DomContext, DomCrawler, DomParser};

    struct Lines {
        mutable: bool,
    }

    #[async_trait::async_trait]
    impl DomParser for Lines {
        type Parsed = Vec<String>;
        type Element<'a> = &'a str;

        async fn parse(&self, context: &HttpContext) -> anyhow::Result<Vec<String>> {
            Ok(context.text().split('>').map(|part| part.trim().to_owned()).filter(|part| !part.is_empty()).collect())
        }

        fn extract_links(
            &self,
            parsed: &Vec<String>,
            selector: &str,
            base_url: &url::Url,
        ) -> anyhow::Result<Vec<url::Url>> {
            Ok(parsed
                .iter()
                .filter(|line| line.contains(selector))
                .filter_map(|line| line.split('"').nth(1))
                .filter_map(|href| base_url.join(href).ok())
                .collect())
        }

        fn query_selector_all<'a>(&self, parsed: &'a Vec<String>, selector: &str) -> anyhow::Result<Vec<&'a str>> {
            Ok(parsed.iter().map(String::as_str).filter(|line| line.contains(selector)).collect())
        }

        fn mutable(&self) -> bool {
            self.mutable
        }
    }

    let (addr, _hits) = serve().await;
    let crawler = DomCrawler::builder(Lines { mutable: true })
        .services(Services::in_memory())
        .request_handler(|ctx: DomContext<Lines>| async move {
            let anchors = ctx.query_selector_all("<a href", None, |found| found.len()).await?;
            let links = ctx.extract_links(Some("<a href"), None).await?;
            let started = Instant::now();
            let missing = ctx.query_selector_one("<article", Some(Duration::from_millis(200)), |_| ()).await;
            assert!(missing.is_err());
            assert!(started.elapsed() >= Duration::from_millis(200), "a mutable parser waits for its selectors");
            ctx.push_data(&json!({ "anchors": anchors, "links": links.len() })).await?;
            Ok(())
        })
        .build()
        .unwrap();
    let stats = crawler.run([format!("http://{addr}/page/start")]).await.unwrap();
    assert_eq!(stats.requests_succeeded, 1);
    let items: Vec<Value> = crawler.get_data::<Value>(Default::default()).await.unwrap().items;
    assert_eq!(items, [json!({ "anchors": 6, "links": 6 })]);
}

/// `ctx.json()` parses only `application/json`, as the `json` getter of JS is `null` otherwise.
#[tokio::test]
async fn json_is_none_for_other_types() {
    let (addr, _hits) = serve().await;
    let crawler = HttpCrawler::builder()
        .services(Services::in_memory())
        .request_handler(|ctx: HttpContext| async move {
            let parsed = ctx.json::<Value>()?;
            ctx.push_data(&json!({ "type": ctx.content_type().mime, "parsed": parsed.is_some() })).await?;
            Ok(())
        })
        .build()
        .unwrap();
    crawler.run([format!("http://{addr}/page/start"), format!("http://{addr}/api/items")]).await.unwrap();
    let mut items: Vec<Value> = crawler.get_data::<Value>(Default::default()).await.unwrap().items;
    items.sort_by_key(|item| item["type"].as_str().unwrap_or_default().to_owned());
    assert_eq!(
        items,
        [json!({ "type": "application/json", "parsed": true }), json!({ "type": "text/html", "parsed": false })]
    );
}

/// The HTTP crawlers start at 10 (`HTTP_OPTIMIZED_CONCURRENCY_SYSTEM_OPTIONS`), also when the
/// options are set at once; `FileDownload` starts at the minimum, as a `BasicCrawler`. A shortcut
/// with a supplied concurrency system is an error, as in JS.
#[tokio::test]
async fn the_default_concurrency_comes_from_the_crawler() {
    let (addr, _hits) = serve().await;
    let url = format!("http://{addr}/api/items");

    let http = HttpCrawler::builder()
        .services(Services::in_memory())
        .options(crawlee_basic::CrawlerOptions { max_request_retries: 5, ..Default::default() })
        .request_handler(|_ctx: HttpContext| async move { Ok(()) })
        .build()
        .unwrap();
    http.run([url.clone()]).await.unwrap();
    assert_eq!(http.concurrency_system().unwrap().desired_concurrency(), 10);

    let html = HtmlCrawler::builder()
        .services(Services::in_memory())
        .initial_concurrency(4)
        .request_handler(|_ctx: HtmlContext| async move { Ok(()) })
        .build()
        .unwrap();
    html.run([url.clone()]).await.unwrap();
    assert_eq!(html.concurrency_system().unwrap().desired_concurrency(), 4);

    let download = crawlee_http::FileDownload::builder()
        .services(Services::in_memory())
        .request_handler(|_ctx: crawlee_http::FileDownloadContext| async move { Ok(()) })
        .build()
        .unwrap();
    download.run([url]).await.unwrap();
    // A `BasicCrawler`'s defaults: from the minimum up, not from the HTTP crawlers' 10.
    assert!(download.concurrency_system().unwrap().desired_concurrency() < 10);

    let system = Arc::new(crawlee_basic::ConcurrencySystem::new(Default::default()).unwrap());
    let err = HttpCrawler::builder()
        .concurrency_system(system)
        .max_concurrency(5)
        .request_handler(|_ctx: HttpContext| async move { Ok(()) })
        .build()
        .err()
        .expect("a shortcut with a supplied system");
    assert!(err.to_string().contains("cannot be combined with `concurrency_system`"), "{err}");
}
