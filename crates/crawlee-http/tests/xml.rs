//! XML responses are parsed in XML mode, as `CheerioCrawler` does with `xmlMode` for any content
//! type that contains `xml`.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router as AxumRouter;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use parking_lot::Mutex;

use crawlee_core::Services;
use crawlee_http::{HtmlContext, HtmlCrawler};

const FEED: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>Feed</title>
  <item><title><![CDATA[First & <best>]]></title><link>https://example.com/1</link></item>
  <item><title>Second</title><link>https://example.com/2</link><Category>News</Category></item>
</channel></rss>"#;

async fn serve() -> SocketAddr {
    let app = AxumRouter::new()
        .route("/feed.xml", get(|| async { ([(header::CONTENT_TYPE, "application/xml")], FEED).into_response() }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

#[derive(Debug, Default, PartialEq)]
struct Feed {
    links: Vec<String>,
    titles: Vec<String>,
    upper_case: usize,
    lower_case: usize,
}

#[tokio::test]
async fn xml_responses_are_parsed_as_xml() {
    let addr = serve().await;
    let feed = Arc::new(Mutex::new(Feed::default()));
    let out = feed.clone();
    let crawler = HtmlCrawler::builder()
        .services(Services::in_memory())
        .request_handler(move |ctx: HtmlContext| {
            let out = out.clone();
            async move {
                let parsed = ctx
                    .with_html(|doc| Feed {
                        // In HTML, `<link>` is a void element, so these would be empty.
                        links: doc.select("item > link").unwrap().map(|el| el.text()),
                        // CDATA is text in XML; in HTML it is a bogus comment.
                        titles: doc.select("item > title").unwrap().map(|el| el.text()),
                        // Tag names keep their case, as in cheerio's XML mode.
                        upper_case: doc.select("Category").unwrap().len(),
                        lower_case: doc.select("category").unwrap().len(),
                    })
                    .await?;
                *out.lock() = parsed;
                Ok(())
            }
        })
        .build()
        .unwrap();

    crawler.run([format!("http://{addr}/feed.xml")]).await.unwrap();
    assert_eq!(
        *feed.lock(),
        Feed {
            links: vec!["https://example.com/1".to_owned(), "https://example.com/2".to_owned()],
            titles: vec!["First & <best>".to_owned(), "Second".to_owned()],
            upper_case: 1,
            lower_case: 0,
        }
    );
}
