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

use crawlee_basic::sitemap::{Sitemap, SitemapOptions};
use crawlee_basic::{SitemapRequestLoader, SitemapRequestLoaderOptions};
use crawlee_core::{LoaderStatus, RequestLoader, RequestManagerTandem, Services, StorageIdentifier};
use crawlee_http::{EnqueueLinksOptions, HtmlContext, HtmlCrawler};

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
            _ => StatusCode::NOT_FOUND.into_response(),
        }
    }

    let app = AxumRouter::new()
        .route("/robots.txt", get(robots_txt))
        .route("/page/{name}", get(page))
        .route("/private/{name}", get(page))
        .route("/sitemaps/{name}", get(sitemap))
        .with_state(site.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    *site.addr.lock() = Some(listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    site
}

fn titles_crawler(services: Services) -> crawlee_basic::BasicCrawlerBuilder<crawlee_http::HtmlPipeline> {
    HtmlCrawler::builder().services(services).max_request_retries(0).request_handler(|ctx: HtmlContext| async move {
        ctx.enqueue_links(EnqueueLinksOptions::new()).await?;
        ctx.push_data(&serde_json::json!({ "url": ctx.request().url }))?;
        Ok(())
    })
}

#[tokio::test]
async fn robots_txt_is_respected() {
    let site = serve(Some("User-agent: *\nDisallow: /private/\n")).await;
    let crawler = titles_crawler(Services::in_memory()).respect_robots_txt(true).build().unwrap();
    let base = site.base();
    let stats = crawler.run([format!("{base}/page/start"), format!("{base}/private/direct")]).await.unwrap();

    assert_eq!(site.hits("/private/secret"), 0, "a disallowed link is not enqueued");
    assert_eq!(site.hits("/private/direct"), 0, "a disallowed start URL is skipped");
    // Skipped when added, as `crawler.addRequests()` does, so it is never fetched from the queue.
    assert_eq!(stats.requests_skipped, 0);
    assert_eq!(site.hits("/page/public"), 1);
    assert_eq!(site.hits("/robots.txt"), 1, "fetched once per origin");
}

#[tokio::test]
async fn missing_robots_txt_allows_everything_and_is_cached() {
    let site = serve(None).await;
    let crawler = titles_crawler(Services::in_memory()).respect_robots_txt(true).build().unwrap();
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
    assert_eq!((stats.requests_succeeded, stats.requests_failed, stats.requests_retries), (1, 0, 0));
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
            ctx.push_data(&serde_json::json!({ "url": ctx.request().url }))?;
            Ok(())
        })
        .build()
        .unwrap();
    let stats = crawler.run(Vec::<String>::new()).await.unwrap();

    let mut urls: Vec<String> = crawler
        .dataset()
        .await
        .unwrap()
        .get_all::<serde_json::Value>()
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

/// The pages a `SitemapRequestLoader` with `concurrency` loads from the sitemap `name`.
async fn loaded_pages(site: &Site, name: &str, concurrency: usize) -> Vec<String> {
    let services = Services::in_memory();
    let mut options = SitemapRequestLoaderOptions::new([format!("{}/sitemaps/{name}", site.base())]);
    options.concurrency = concurrency;
    let loader = SitemapRequestLoader::open(options, &services, crawlee_http_client::default_client()).await.unwrap();
    let mut pages = Vec::new();
    while loader.status().await.unwrap() != LoaderStatus::Finished {
        match loader.fetch_next_request().await.unwrap() {
            Some(request) => {
                pages.push(request.url.trim_start_matches(&site.base()).to_owned());
                loader.mark_request_as_handled(&request).await.unwrap();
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
