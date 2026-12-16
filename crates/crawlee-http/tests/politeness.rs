//! robots.txt, rate limiting (429 with `Retry-After`) and crawling from sitemaps, end to end
//! against a local server.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router as AxumRouter;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use parking_lot::Mutex;

use crawlee_basic::sitemap::{
    DiscoverSitemapsOptions, ParsedSitemapItem, Sitemap, SitemapOptions, SitemapSource, discover_valid_sitemaps,
    parse_sitemap,
};
use crawlee_basic::{SitemapRequestLoader, SitemapRequestLoaderOptions};
use crawlee_core::{RequestLoader, RequestManagerTandem, RequestSourceStatus, Services, StorageIdentifier};
use crawlee_http::{EnqueueLinksOptions, HtmlContext, HtmlCrawler};
use futures::StreamExt;

#[derive(Clone, Default)]
struct Site {
    hits: Arc<Mutex<BTreeMap<String, usize>>>,
    robots: Option<&'static str>,
    addr: Arc<Mutex<Option<SocketAddr>>>,
}

impl Site {
    fn hit(&self, path: &str) -> usize {
        let mut hits = self.hits.lock();
        let count = hits.entry(path.to_owned()).or_default();
        *count += 1;
        *count
    }

    fn hits(&self, path: &str) -> usize {
        self.hits.lock().get(path).copied().unwrap_or(0)
    }

    fn base(&self) -> String {
        format!("http://{}", self.addr.lock().unwrap())
    }
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

async fn serve(robots: Option<&'static str>) -> Site {
    let site = Site { robots, ..Site::default() };

    async fn robots_txt(State(site): State<Site>) -> Response {
        site.hit("/robots.txt");
        match site.robots {
            Some(body) => body.into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }

    async fn page(State(site): State<Site>, Path(name): Path<String>, uri: axum::http::Uri) -> Response {
        let count = site.hit(uri.path());
        match name.as_str() {
            "start" => Html(
                r#"<a href="/page/public">public</a><a href="/private/secret">secret</a><a href="/page/limited">limited</a>"#,
            )
            .into_response(),
            // Rate-limited on the first visit.
            "limited" if count == 1 => (StatusCode::TOO_MANY_REQUESTS, [(header::RETRY_AFTER, "1")], "slow down").into_response(),
            other => Html(format!("<title>{other}</title>")).into_response(),
        }
    }

    async fn sitemap(State(site): State<Site>, Path(name): Path<String>) -> Response {
        site.hit(&format!("/sitemaps/{name}"));
        let base = site.base();
        match name.as_str() {
            "index.xml" => format!(
                "<sitemapindex><sitemap><loc>{base}/sitemaps/pages.xml.gz</loc></sitemap>\
                 <sitemap><loc>{base}/sitemaps/list.txt</loc></sitemap></sitemapindex>"
            )
            .into_response(),
            "pages.xml.gz" => {
                let xml = format!(
                    "<?xml version=\"1.0\"?><urlset><url><loc>{base}/page/s1</loc></url>\
                     <url><loc>{base}/page/s2</loc></url><url><loc>https://elsewhere.test/x</loc></url></urlset>"
                );
                ([(header::CONTENT_TYPE, "application/octet-stream")], gzip(xml.as_bytes())).into_response()
            }
            "list.txt" => format!("{base}/page/s3\n{base}/page/excluded\n").into_response(),
            // A cycle: a.xml lists itself and b.xml, which lists a.xml again.
            "a.xml" => format!(
                "<sitemapindex><sitemap><loc>{base}/sitemaps/a.xml</loc></sitemap>\
                 <sitemap><loc>{base}/sitemaps/b.xml</loc></sitemap></sitemapindex>"
            )
            .into_response(),
            "b.xml" => format!("<sitemapindex><sitemap><loc>{base}/sitemaps/a.xml</loc></sitemap></sitemapindex>")
                .into_response(),
            // Nested sitemaps that each wait up to 1 s for the other to be requested.
            "pair.xml" => format!(
                "<sitemapindex><sitemap><loc>{base}/sitemaps/wait-a.xml</loc></sitemap>\
                 <sitemap><loc>{base}/sitemaps/wait-b.xml</loc></sitemap></sitemapindex>"
            )
            .into_response(),
            "wait-a.xml" | "wait-b.xml" => {
                let (me, other) =
                    if name == "wait-a.xml" { ("a", "/sitemaps/wait-b.xml") } else { ("b", "/sitemaps/wait-a.xml") };
                let mut together = false;
                for _ in 0..100 {
                    if site.hits(other) > 0 {
                        together = true;
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let how = if together { "together" } else { "alone" };
                format!("<urlset><url><loc>{base}/page/{how}-{me}</loc></url></urlset>").into_response()
            }
            // A gzipped sitemap of 200 pages, cut off halfway through the compressed data.
            "truncated.xml.gz" => {
                let pages: String = (0..200).map(|i| format!("<url><loc>{base}/page/t{i}</loc></url>")).collect();
                let compressed = gzip(format!("<?xml version=\"1.0\"?><urlset>{pages}</urlset>").as_bytes());
                let half = compressed[..compressed.len() / 2].to_vec();
                ([(header::CONTENT_TYPE, "application/octet-stream")], half).into_response()
            }
            // Malformed after its first page: the second `loc` is never closed.
            "broken.xml" => format!(
                "<urlset><url><loc>{base}/page/b1</loc></url><url><loc>{base}/page/b2</url>\
                 <url><loc>{base}/page/b3</loc></url></urlset>"
            )
            .into_response(),
            // An index whose first sitemap streams two pages, then holds the connection for 2 s.
            "linger-index.xml" => format!(
                "<sitemapindex><sitemap><loc>{base}/sitemaps/linger.xml</loc></sitemap>\
                 <sitemap><loc>{base}/sitemaps/after.xml</loc></sitemap></sitemapindex>"
            )
            .into_response(),
            "linger.xml" => {
                let head = format!(
                    "<?xml version=\"1.0\"?><urlset><url><loc>{base}/page/l1</loc></url>\
                     <url><loc>{base}/page/l2</loc></url>"
                );
                let parts = futures::stream::iter([head, "</urlset>".to_owned()]).then(|part| async move {
                    if part.starts_with("</") {
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                    Ok::<_, std::convert::Infallible>(part)
                });
                ([(header::CONTENT_TYPE, "application/xml")], axum::body::Body::from_stream(parts)).into_response()
            }
            "after.xml" => format!("<urlset><url><loc>{base}/page/after</loc></url></urlset>").into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        }
    }

    let app = AxumRouter::new()
        .route("/robots.txt", get(robots_txt))
        .route("/page/{name}", get(page))
        .route("/private/{name}", get(page))
        .route("/sitemaps/{name}", get(sitemap))
        .route(
            "/sitemap.xml",
            get(|State(site): State<Site>| async move {
                site.hit("/sitemap.xml");
                "<urlset></urlset>"
            }),
        )
        .with_state(site.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    *site.addr.lock() = Some(listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    site
}

fn titles_crawler(services: Services) -> crawlee_basic::BasicCrawlerBuilder<crawlee_http::HtmlPipeline> {
    HtmlCrawler::builder().services(services).max_request_retries(0).request_handler(|ctx: HtmlContext| async move {
        ctx.enqueue_links(EnqueueLinksOptions::new()).await?;
        ctx.push_data(&serde_json::json!({ "url": ctx.request().url })).await?;
        Ok(())
    })
}

#[tokio::test]
async fn robots_txt_is_respected() {
    let site = serve(Some("User-agent: *\nDisallow: /private/\n")).await;
    let crawler = titles_crawler(Services::in_memory()).respect_robots_txt_file(true).build().unwrap();
    let base = site.base();
    crawler.run([format!("{base}/page/start"), format!("{base}/private/direct")]).await.unwrap();

    assert_eq!(site.hits("/private/secret"), 0, "a disallowed link is not enqueued");
    // Skipped when added, as `crawler.addRequests()` does, so it is never fetched from the queue.
    assert_eq!(site.hits("/private/direct"), 0, "a disallowed start URL is skipped");
    assert_eq!(site.hits("/page/public"), 1);
    assert_eq!(site.hits("/robots.txt"), 1, "fetched once per origin");
}

#[tokio::test]
async fn missing_robots_txt_allows_everything_and_is_cached() {
    let site = serve(None).await;
    let crawler = titles_crawler(Services::in_memory()).respect_robots_txt_file(true).build().unwrap();
    crawler.run([format!("{}/page/start", site.base())]).await.unwrap();
    assert_eq!(site.hits("/private/secret"), 1);
    assert_eq!(site.hits("/robots.txt"), 1, "a 404 is cached as allow-all");
}

#[tokio::test]
async fn rate_limited_requests_wait_for_retry_after() {
    let site = serve(None).await;
    let crawler = titles_crawler(Services::in_memory()).same_domain_delay(Duration::from_millis(1)).build().unwrap();
    let started = Instant::now();
    let stats = crawler.run([format!("{}/page/limited", site.base())]).await.unwrap();

    assert_eq!(site.hits("/page/limited"), 2);
    assert_eq!(
        (stats.requests_succeeded, stats.requests_failed, crawler.statistics().state().requests_retries),
        (1, 0, 0)
    );
    assert!(started.elapsed() >= Duration::from_secs(1), "Retry-After: 1 was honoured");
}

#[tokio::test]
async fn crawls_the_pages_of_sitemaps() {
    let site = serve(None).await;
    let base = site.base();
    let services = Services::in_memory();
    let mut options = SitemapRequestLoaderOptions::new([format!("{base}/sitemaps/index.xml")]);
    options.exclude = vec![crawlee_utils::UrlPattern::glob("**/excluded")];
    let loader = SitemapRequestLoader::open(options, &services, crawlee_http_client::default_client()).await.unwrap();
    let queue = Arc::new(services.open_request_queue(&StorageIdentifier::Default).await.unwrap());

    let crawler = HtmlCrawler::builder()
        .services(services)
        .request_manager(Arc::new(RequestManagerTandem::new(loader.clone(), queue)))
        .request_handler(|ctx: HtmlContext| async move {
            ctx.push_data(&serde_json::json!({ "url": ctx.request().url })).await?;
            Ok(())
        })
        .build()
        .unwrap();
    let stats = crawler.run(Vec::<String>::new()).await.unwrap();

    let mut urls: Vec<String> = crawler
        .get_dataset(crawlee_core::StorageIdentifier::Default)
        .await
        .unwrap()
        .values::<serde_json::Value>(Default::default())
        .await
        .unwrap()
        .into_iter()
        .map(|item| item["url"].as_str().unwrap().trim_start_matches(&base).to_owned())
        .collect();
    urls.sort();
    assert_eq!(urls, ["/page/s1", "/page/s2", "/page/s3"], "other hosts and excluded pages are dropped");
    assert_eq!(stats.requests_succeeded, 3);
    assert!(loader.is_sitemap_fully_loaded());
    assert_eq!(site.hits("/sitemaps/pages.xml.gz"), 1);
}

/// As in JS, `persistence_enabled: false` only stops saving the state on events: it is still
/// restored on open and saved on teardown.
#[tokio::test]
async fn a_loader_without_persistence_on_events_restores_and_saves_its_state() {
    let site = serve(None).await;
    let services = Services::in_memory();
    let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    let sitemap = format!("{}/sitemaps/a.xml", site.base());
    let mut options = SitemapRequestLoaderOptions::new([sitemap.clone()]);
    options.persistence_enabled = false;
    let key = options.persist_state_key.clone();
    let saved = serde_json::json!({
        "urlQueue": ["https://restored.test/1"],
        "sitemapParsingProgress": { "pendingSitemapUrls": [], "processedSitemapUrls": [sitemap] },
    });
    store.set_value(&key, &saved).await.unwrap();

    let loader = SitemapRequestLoader::open(options, &services, crawlee_http_client::default_client()).await.unwrap();
    let mut request = loader.fetch_next_request().await.unwrap().expect("restored");
    assert_eq!(request.url, "https://restored.test/1");
    loader.mark_request_as_handled(&mut request).await.unwrap();

    services.events.emit(crawlee_core::Event::PersistState { is_migrating: false });
    services.events.wait_for_all_listeners_to_complete().await;
    let stored = || async { store.get_value::<serde_json::Value>(&key).await.unwrap().unwrap() };
    assert_eq!(stored().await["urlQueue"], saved["urlQueue"], "not saved on events");
    loader.teardown().await;
    assert_eq!(stored().await["urlQueue"], serde_json::json!([]), "saved on teardown");
}

#[tokio::test]
async fn nested_sitemaps_are_loaded_once_even_in_a_cycle() {
    let site = serve(None).await;
    let services = Services::in_memory();
    let options = SitemapRequestLoaderOptions::new([format!("{}/sitemaps/a.xml", site.base())]);
    let loader = SitemapRequestLoader::open(options, &services, crawlee_http_client::default_client()).await.unwrap();
    let queue = Arc::new(services.open_request_queue(&StorageIdentifier::Default).await.unwrap());

    let crawler = HtmlCrawler::builder()
        .services(services)
        .request_manager(Arc::new(RequestManagerTandem::new(loader.clone(), queue)))
        .request_handler(|_: HtmlContext| async move { Ok(()) })
        .build()
        .unwrap();
    // Only a guard against hanging: the run ends as soon as both sitemaps are loaded.
    tokio::time::timeout(Duration::from_secs(30), crawler.run(Vec::<String>::new()))
        .await
        .expect("the loader finishes")
        .unwrap();

    assert!(loader.is_sitemap_fully_loaded());
    assert_eq!(site.hits("/sitemaps/a.xml"), 1);
    assert_eq!(site.hits("/sitemaps/b.xml"), 1);
}

/// crawlee#4249: a malformed sitemap keeps the pages read before the error, is not fetched again,
/// and the other sitemaps are still loaded.
#[tokio::test]
async fn a_malformed_sitemap_keeps_the_pages_before_the_error() {
    let site = serve(None).await;
    let base = site.base();
    let client = crawlee_http_client::default_client();
    let sitemap = Sitemap::load(
        &[format!("{base}/sitemaps/broken.xml"), format!("{base}/sitemaps/list.txt")],
        client.as_ref(),
        &SitemapOptions::default(),
    )
    .await;
    let urls: Vec<&str> = sitemap.urls.iter().map(|url| url.trim_start_matches(&base)).collect();
    assert_eq!(urls, ["/page/b1", "/page/s3", "/page/excluded"]);
    assert_eq!(site.hits("/sitemaps/broken.xml"), 1, "a malformed sitemap is not retried");
}

/// As in JS, which streams the body through gunzip into the parser: a sitemap whose gzip data
/// breaks off keeps the pages before the break, and is not fetched again.
#[tokio::test]
async fn a_truncated_gzip_sitemap_keeps_the_pages_before_the_break() {
    let site = serve(None).await;
    let base = site.base();
    let client = crawlee_http_client::default_client();
    let sitemap =
        Sitemap::load(&[format!("{base}/sitemaps/truncated.xml.gz")], client.as_ref(), &SitemapOptions::default())
            .await;
    let urls: Vec<&str> = sitemap.urls.iter().map(|url| url.trim_start_matches(&base)).collect();
    assert!(urls.len() > 10 && urls.len() < 200, "{} pages", urls.len());
    assert_eq!(urls[0], "/page/t0");
    assert_eq!(site.hits("/sitemaps/truncated.xml.gz"), 1, "not fetched again");
}

/// JS's 'timeout option works': a sitemap is read as it streams, so the pages that came before
/// the loader's timeout are crawled, and the sitemaps after it are not loaded.
#[tokio::test]
async fn a_loader_timeout_keeps_the_pages_streamed_before_it() {
    let site = serve(None).await;
    let services = Services::in_memory();
    let mut options = SitemapRequestLoaderOptions::new([format!("{}/sitemaps/linger-index.xml", site.base())]);
    options.timeout = Some(Duration::from_millis(500));
    let loader = SitemapRequestLoader::open(options, &services, crawlee_http_client::default_client()).await.unwrap();
    let mut pages = Vec::new();
    while loader.check_readiness().await.unwrap() != RequestSourceStatus::Finished {
        match loader.fetch_next_request().await.unwrap() {
            Some(mut request) => {
                pages.push(request.url.trim_start_matches(&site.base()).to_owned());
                loader.mark_request_as_handled(&mut request).await.unwrap();
            }
            None => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
    assert_eq!(pages, ["/page/l1", "/page/l2"]);
    assert!(!loader.is_sitemap_fully_loaded());
    assert_eq!(site.hits("/sitemaps/after.xml"), 0);
}

/// The pages a `SitemapRequestLoader` with `concurrency` loads from the sitemap `name`.
async fn loaded_pages(site: &Site, name: &str, concurrency: usize) -> Vec<String> {
    let services = Services::in_memory();
    let mut options = SitemapRequestLoaderOptions::new([format!("{}/sitemaps/{name}", site.base())]);
    options.concurrency = concurrency;
    let loader = SitemapRequestLoader::open(options, &services, crawlee_http_client::default_client()).await.unwrap();
    let mut pages = Vec::new();
    while loader.check_readiness().await.unwrap() != RequestSourceStatus::Finished {
        match loader.fetch_next_request().await.unwrap() {
            Some(mut request) => {
                pages.push(request.url.trim_start_matches(&site.base()).to_owned());
                loader.mark_request_as_handled(&mut request).await.unwrap();
            }
            None => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
    assert!(loader.is_sitemap_fully_loaded());
    pages.sort();
    pages
}

/// crawlee#3571: with a `concurrency` of 2, both nested sitemaps are loaded at once. One at a
/// time is the default.
#[tokio::test]
async fn sitemaps_load_in_parallel_up_to_the_concurrency() {
    let site = serve(None).await;
    assert_eq!(loaded_pages(&site, "pair.xml", 2).await, ["/page/together-a", "/page/together-b"]);

    let site = serve(None).await;
    assert_eq!(loaded_pages(&site, "pair.xml", 1).await, ["/page/alone-a", "/page/together-b"]);
}

/// crawlee#4412: a sitemap that is both a source and a nested entry of another source is fetched
/// once, and its pages are returned once.
#[tokio::test]
async fn a_sitemap_that_is_a_source_and_a_nested_entry_is_fetched_once() {
    let site = serve(None).await;
    let base = site.base();
    let client = crawlee_http_client::default_client();
    let sitemap = Sitemap::load(
        &[format!("{base}/sitemaps/index.xml"), format!("{base}/sitemaps/list.txt")],
        client.as_ref(),
        &SitemapOptions::default(),
    )
    .await;
    let mut urls: Vec<&str> = sitemap.urls.iter().map(|url| url.trim_start_matches(&base)).collect();
    urls.sort_unstable();
    assert_eq!(urls, ["/page/excluded", "/page/s1", "/page/s2", "/page/s3"]);
    assert_eq!(site.hits("/sitemaps/list.txt"), 1);
}

/// As in JS, every source is read, even one given twice; only nested sitemaps are skipped once
/// visited.
#[tokio::test]
async fn a_source_given_twice_is_read_twice() {
    let site = serve(None).await;
    let base = site.base();
    let client = crawlee_http_client::default_client();
    let list = format!("{base}/sitemaps/list.txt");
    let items: Vec<ParsedSitemapItem> = parse_sitemap(
        [SitemapSource::Url(list.clone()), SitemapSource::Url(list)],
        client.as_ref(),
        &SitemapOptions::default(),
    )
    .collect()
    .await;
    assert_eq!(site.hits("/sitemaps/list.txt"), 2);
    assert_eq!(items.len() % 2, 0, "the same pages twice");
}

/// `nestedSitemapFilter` and `emitNestedSitemaps`: a filtered nested sitemap is not fetched, and
/// the followed ones come before their pages.
#[tokio::test]
async fn nested_sitemaps_can_be_filtered_and_emitted() {
    let site = serve(None).await;
    let base = site.base();
    let client = crawlee_http_client::default_client();
    let options = SitemapOptions {
        emit_nested_sitemaps: true,
        nested_sitemap_filter: Some(Arc::new(|url: &str| !url.ends_with("list.txt"))),
        ..SitemapOptions::default()
    };
    let items: Vec<ParsedSitemapItem> =
        parse_sitemap([SitemapSource::Url(format!("{base}/sitemaps/index.xml"))], client.as_ref(), &options)
            .collect()
            .await;
    let described: Vec<String> = items
        .iter()
        .map(|item| match item {
            ParsedSitemapItem::NestedSitemap(url) => format!("nested {}", url.trim_start_matches(&base)),
            ParsedSitemapItem::Url(entry) => format!(
                "{} from {}",
                entry.url.loc.trim_start_matches(&base),
                entry.origin_sitemap_url.trim_start_matches(&base)
            ),
        })
        .collect();
    assert_eq!(
        described,
        [
            "nested /sitemaps/pages.xml.gz",
            "/page/s1 from /sitemaps/pages.xml.gz",
            "/page/s2 from /sitemaps/pages.xml.gz"
        ]
    );
    assert_eq!(site.hits("/sitemaps/list.txt"), 0, "filtered out before it is fetched");

    // Without emitting them, only pages come out.
    let sitemap = Sitemap::load(&[format!("{base}/sitemaps/index.xml")], client.as_ref(), &options).await;
    assert_eq!(sitemap.urls.len(), 2);
}

/// `Sitemap.fromXmlString`: the pages of the XML whatever their site, and those of the sitemaps
/// it lists, fetched.
#[tokio::test]
async fn sitemaps_from_xml_strings() {
    let site = serve(None).await;
    let base = site.base();
    let client = crawlee_http_client::default_client();
    let options = SitemapOptions::default();

    let pages =
        "<urlset><url><loc>https://elsewhere.test/a</loc></url><url><loc>https://other.test/b</loc></url></urlset>";
    let sitemap = Sitemap::from_xml_string(pages, client.as_ref(), &options).await;
    assert_eq!(sitemap.urls, ["https://elsewhere.test/a", "https://other.test/b"]);

    let index = format!("<sitemapindex><sitemap><loc>{base}/sitemaps/list.txt</loc></sitemap></sitemapindex>");
    let sitemap = Sitemap::from_xml_string(&index, client.as_ref(), &options).await;
    let urls: Vec<&str> = sitemap.urls.iter().map(|url| url.trim_start_matches(&base)).collect();
    assert_eq!(urls, ["/page/s3", "/page/excluded"]);

    // The origin of a raw sitemap's pages is its content's hash.
    let items: Vec<ParsedSitemapItem> =
        parse_sitemap([SitemapSource::Raw(pages.to_owned())], client.as_ref(), &options).collect().await;
    let ParsedSitemapItem::Url(entry) = &items[0] else { panic!("a page") };
    assert!(entry.origin_sitemap_url.starts_with("raw://"), "{}", entry.origin_sitemap_url);
    assert_eq!(entry.origin_sitemap_url.len(), "raw://".len() + 44);
}

/// `discoverValidSitemaps`: the sitemaps robots.txt lists (on any site), then the well-known
/// paths that exist; a URL naming a sitemap file is taken instead of probing.
#[tokio::test]
async fn sitemaps_are_discovered() {
    let site = serve(Some("Sitemap: https://cdn.example.test/sitemap.xml\nSitemap: ftp://x.test/s.xml\n")).await;
    let base = site.base();
    let client = crawlee_http_client::default_client();
    let options = DiscoverSitemapsOptions::default();

    let urls = [format!("{base}/page/start?q=1#top"), format!("{base}/page/other")];
    let found: Vec<String> = discover_valid_sitemaps(&urls, client.as_ref(), &options).unwrap().collect().await;
    assert_eq!(found, ["https://cdn.example.test/sitemap.xml".to_owned(), format!("{base}/sitemap.xml")]);
    assert_eq!(site.hits("/robots.txt"), 1);
    assert_eq!(site.hits("/sitemap.xml"), 1, "probed once, with HEAD");

    let urls = [format!("{base}/page/start"), format!("{base}/my-sitemap.xml")];
    let found: Vec<String> = discover_valid_sitemaps(&urls, client.as_ref(), &options).unwrap().collect().await;
    assert_eq!(found, ["https://cdn.example.test/sitemap.xml".to_owned(), format!("{base}/my-sitemap.xml")]);
    assert_eq!(site.hits("/sitemap.xml"), 1, "not probed again");

    assert!(discover_valid_sitemaps(&["not a url".to_owned()], client.as_ref(), &options).is_err());

    // The whole discovery has a timeout.
    let instant = DiscoverSitemapsOptions { timeout: Duration::ZERO, ..DiscoverSitemapsOptions::default() };
    let found: Vec<String> =
        discover_valid_sitemaps(&[format!("{base}/page/start")], client.as_ref(), &instant).unwrap().collect().await;
    assert!(found.is_empty());
}

/// A well-known path robots.txt already lists is not probed with HEAD, as in JS; the others are.
#[tokio::test]
async fn well_known_sitemaps_listed_in_robots_txt_are_not_probed() {
    async fn discover(listed: &[&str], existing: &'static [&'static str]) -> (Vec<String>, Vec<String>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let robots: String = listed.iter().map(|path| format!("Sitemap: {base}{path}\n")).collect();
        let probed = Arc::new(Mutex::new(Vec::new()));
        let seen = probed.clone();
        let app = AxumRouter::new().route("/robots.txt", get(move || async move { robots })).fallback(
            move |method: axum::http::Method, uri: axum::http::Uri| {
                let seen = seen.clone();
                async move {
                    seen.lock().push(format!("{method} {}", uri.path()));
                    if existing.contains(&uri.path()) { StatusCode::OK } else { StatusCode::NOT_FOUND }
                }
            },
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = crawlee_http_client::default_client();
        let options = DiscoverSitemapsOptions::default();
        let found: Vec<String> =
            discover_valid_sitemaps(std::slice::from_ref(&base), client.as_ref(), &options).unwrap().collect().await;
        let found = found.iter().map(|url| url.trim_start_matches(&base).to_owned()).collect();
        let probed = probed.lock().clone();
        (found, probed)
    }

    let (found, probed) = discover(&["/sitemap.xml"], &["/sitemap_index.xml"]).await;
    assert_eq!(found, ["/sitemap.xml", "/sitemap_index.xml"]);
    let mut probed = probed;
    probed.sort();
    assert_eq!(probed, ["HEAD /sitemap.txt", "HEAD /sitemap_index.xml"]);

    let all = ["/sitemap.xml", "/sitemap.txt", "/sitemap_index.xml"];
    let (found, probed) = discover(&all, &[]).await;
    assert_eq!(found, all);
    assert!(probed.is_empty(), "{probed:?}");
}

/// When the timeout (or the signal) ends the discovery, the sitemaps robots.txt listed stay, and
/// the pending probes count as failed, as in JS.
#[tokio::test]
async fn an_aborted_discovery_keeps_what_robots_txt_listed() {
    let app = AxumRouter::new()
        .route("/robots.txt", get(|| async { "Sitemap: https://cdn.example.test/listed.xml\n" }))
        .route(
            "/sitemap.xml",
            get(|| async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                "<urlset></urlset>"
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = crawlee_http_client::default_client();

    let options = DiscoverSitemapsOptions { timeout: Duration::from_millis(500), ..DiscoverSitemapsOptions::default() };
    let urls = [format!("{base}/page")];
    let started = std::time::Instant::now();
    let found: Vec<String> = discover_valid_sitemaps(&urls, client.as_ref(), &options).unwrap().collect().await;
    assert_eq!(found, ["https://cdn.example.test/listed.xml"]);
    assert!(started.elapsed() < Duration::from_secs(5));

    let signal = tokio_util::sync::CancellationToken::new();
    let options = DiscoverSitemapsOptions { signal: Some(signal.clone()), ..DiscoverSitemapsOptions::default() };
    let stream = discover_valid_sitemaps(&urls, client.as_ref(), &options).unwrap();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        signal.cancel();
    });
    let found: Vec<String> = stream.collect().await;
    assert_eq!(found, ["https://cdn.example.test/listed.xml"]);
}
