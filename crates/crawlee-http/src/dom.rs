//! [`DomCrawler`]: an HTTP crawler with a DOM parser of your choice, as `DOMCrawler` of Crawlee
//! for JS takes a `DOMParser`. [`HtmlCrawler`](crate::HtmlCrawler) is the crawler for `scraper`'s
//! DOM, which it parses lazily; a [`DomCrawler`] parses every page with its [`DomParser`] before
//! the handler runs.

use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use url::Url;

use crawlee_basic::enqueue::EnqueueError;
use crawlee_basic::{
    AddRequestsBatchedResult, BasicContext, BasicCrawlerBuilder, CrawlingContext, EnqueueLinksOptions, Middleware,
    NavigationSkippedError, Then,
};
use crawlee_utils::links::DEFAULT_LINK_SELECTOR;

use crate::html::{Document, Element};
use crate::http::{HttpContext, HttpCrawlerOptions, HttpPipeline};

/// Parses pages and queries them (`DOMParser`).
#[async_trait]
pub trait DomParser: Send + Sync + 'static {
    /// The parsed page.
    type Parsed: Send + 'static;
    /// An element of a parsed page, which may borrow from it.
    type Element<'a>;

    /// Parses the page of `context` (`parse`): its [`text`](HttpContext::text), or its
    /// [`body`](HttpContext::body) as received, as [`url`](HttpContext::url) and
    /// [`content_type`](HttpContext::content_type) say. Parsing is CPU work: one that takes long
    /// runs on the blocking thread pool (`tokio::task::spawn_blocking`), as [`ScraperParser`]
    /// does, rather than hold up the other requests.
    async fn parse(&self, context: &HttpContext) -> anyhow::Result<Self::Parsed>;

    /// The links matching `selector`, resolved against `base_url` (`extractLinks`).
    fn extract_links(&self, parsed: &Self::Parsed, selector: &str, base_url: &Url) -> anyhow::Result<Vec<Url>>;

    /// The elements matching `selector` (`querySelectorAll`).
    fn query_selector_all<'a>(
        &self,
        parsed: &'a Self::Parsed,
        selector: &str,
    ) -> anyhow::Result<Vec<Self::Element<'a>>>;

    /// The first element matching `selector` (`querySelectorOne`).
    fn query_selector_one<'a>(
        &self,
        parsed: &'a Self::Parsed,
        selector: &str,
    ) -> anyhow::Result<Option<Self::Element<'a>>> {
        Ok(self.query_selector_all(parsed, selector)?.into_iter().next())
    }

    /// Whether the parsed page can change after it was parsed (`mutable`), for example by running
    /// its scripts: then queries are retried until they match or their timeout elapses.
    fn mutable(&self) -> bool {
        false
    }
}

/// The [`DomParser`] of `scraper`'s DOM, the [`Document`] of [`HtmlCrawler`](crate::HtmlCrawler)
/// (the counterpart of `cheerioParser`).
#[derive(Clone, Copy, Debug, Default)]
pub struct ScraperParser;

#[async_trait]
impl DomParser for ScraperParser {
    type Parsed = Document;
    type Element<'a> = Element<'a>;

    async fn parse(&self, context: &HttpContext) -> anyhow::Result<Document> {
        let (body, xml) = (context.body_handle().clone(), context.content_type().parses_as_xml());
        Ok(tokio::task::spawn_blocking(move || Document::parse_as(body.text(), xml)).await?)
    }

    fn extract_links(&self, parsed: &Document, selector: &str, base_url: &Url) -> anyhow::Result<Vec<Url>> {
        let base = parsed
            // The first `<base>`, as cheerio's `$('base').attr('href')`.
            .select_first("base")?
            .and_then(|el| el.attr("href"))
            .and_then(|href| base_url.join(href).ok())
            .unwrap_or_else(|| base_url.clone());
        Ok(parsed
            .select(selector)?
            .iter()
            .filter_map(|el| el.attr("href"))
            .filter(|href| !href.is_empty())
            .filter_map(|href| base.join(href).ok())
            .collect())
    }

    fn query_selector_all<'a>(&self, parsed: &'a Document, selector: &str) -> anyhow::Result<Vec<Element<'a>>> {
        Ok(parsed.select(selector)?.iter().collect())
    }

    fn query_selector_one<'a>(&self, parsed: &'a Document, selector: &str) -> anyhow::Result<Option<Element<'a>>> {
        Ok(parsed.select_first(selector)?)
    }
}

/// How long the selector queries of a mutable parser wait for a match by default (5 s).
const DEFAULT_QUERY_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// The context of a [`DomCrawler`] handler (`DOMCrawlingContext`): the HTTP context and the
/// parsed page. Queries run on the blocking thread pool and hand their matches to a closure, as
/// those of [`HtmlContext`](crate::HtmlContext) do, since a parsed page need not be `Sync`.
pub struct DomContext<P: DomParser> {
    http: HttpContext,
    parser: Arc<P>,
    /// `None` when the request has `skip_navigation`.
    parsed: Option<Arc<Mutex<P::Parsed>>>,
}

impl<P: DomParser> DomContext<P> {
    pub fn parser(&self) -> &P {
        &self.parser
    }

    /// Runs `f` with the parser and the parsed page on the blocking thread pool. Fails with
    /// [`NavigationSkippedError`] when the request has `skip_navigation`, as accessing the parsed
    /// page throws in JS.
    pub async fn with_parsed<R, F>(&self, f: F) -> anyhow::Result<R>
    where
        R: Send + 'static,
        F: FnOnce(&P, &P::Parsed) -> R + Send + 'static,
    {
        self.run_blocking("parsed", f).await
    }

    async fn run_blocking<R, F>(&self, member: &'static str, f: F) -> anyhow::Result<R>
    where
        R: Send + 'static,
        F: FnOnce(&P, &P::Parsed) -> R + Send + 'static,
    {
        let parsed = self.parsed.clone().ok_or_else(|| NavigationSkippedError::new(member))?;
        let parser = self.parser.clone();
        Ok(tokio::task::spawn_blocking(move || f(&parser, &parsed.lock())).await?)
    }

    /// Waits until `selector` matches: once for a static parser, for up to `timeout` (5 s) for a
    /// mutable one. Fails with "Selector '…' not found." otherwise.
    async fn wait_for_match(&self, selector: &str, timeout: Option<Duration>) -> anyhow::Result<()> {
        let mut remaining =
            if self.parser.mutable() { timeout.unwrap_or(DEFAULT_QUERY_TIMEOUT) } else { Duration::ZERO };
        loop {
            let css = selector.to_owned();
            let found = self
                .run_blocking("query_selector_all", move |parser, parsed| {
                    parser.query_selector_one(parsed, &css).map(|found| found.is_some())
                })
                .await??;
            if found {
                return Ok(());
            }
            if remaining.is_zero() {
                anyhow::bail!("Selector '{selector}' not found.");
            }
            tokio::time::sleep(POLL_INTERVAL).await;
            remaining = remaining.saturating_sub(POLL_INTERVAL);
        }
    }

    /// The elements matching `selector`, handed to `f` (`querySelectorAll`). Fails with
    /// "Selector '…' not found." when nothing matches, after waiting up to `timeout` (5 s) with a
    /// mutable parser.
    pub async fn query_selector_all<R, F>(&self, selector: &str, timeout: Option<Duration>, f: F) -> anyhow::Result<R>
    where
        R: Send + 'static,
        F: for<'a> FnOnce(Vec<P::Element<'a>>) -> R + Send + 'static,
    {
        self.wait_for_match(selector, timeout).await?;
        let css = selector.to_owned();
        self.run_blocking("query_selector_all", move |parser, parsed| {
            let found = parser.query_selector_all(parsed, &css)?;
            anyhow::ensure!(!found.is_empty(), "Selector '{css}' not found.");
            Ok(f(found))
        })
        .await?
    }

    /// The first element matching `selector`, handed to `f` (`querySelectorOne`), found as
    /// [`query_selector_all`](Self::query_selector_all) finds them.
    pub async fn query_selector_one<R, F>(&self, selector: &str, timeout: Option<Duration>, f: F) -> anyhow::Result<R>
    where
        R: Send + 'static,
        F: for<'a> FnOnce(P::Element<'a>) -> R + Send + 'static,
    {
        self.wait_for_match(selector, timeout).await?;
        let css = selector.to_owned();
        self.run_blocking("query_selector_one", move |parser, parsed| {
            let found = parser.query_selector_one(parsed, &css)?;
            let found = found.ok_or_else(|| anyhow::anyhow!("Selector '{css}' not found."))?;
            Ok(f(found))
        })
        .await?
    }

    /// Waits until `selector` matches (`waitForSelector`).
    pub async fn wait_for_selector(&self, selector: &str, timeout: Option<Duration>) -> anyhow::Result<()> {
        self.wait_for_match(selector, timeout).await
    }

    /// The links matching `selector` (`a` by default), resolved against `base_url`, else the
    /// loaded URL (`extractLinks`).
    pub async fn extract_links(&self, selector: Option<&str>, base_url: Option<&Url>) -> anyhow::Result<Vec<Url>> {
        let selector = selector.unwrap_or(DEFAULT_LINK_SELECTOR).to_owned();
        let base = base_url.unwrap_or_else(|| self.http.url()).clone();
        self.run_blocking("extract_links", move |parser, parsed| parser.extract_links(parsed, &selector, &base)).await?
    }

    /// Finds links with the parser and enqueues those that pass `options` (by default: same
    /// hostname), as `enqueueLinks` does.
    pub async fn enqueue_links(&self, options: EnqueueLinksOptions) -> Result<AddRequestsBatchedResult, EnqueueError> {
        let links = self.extract_links(options.selector.as_deref(), options.base_url.as_ref()).await?;
        self.enqueue_urls(links, &options).await
    }

    /// The page in `scraper`'s DOM, waiting for `selector` first if given (`parseWithCheerio`).
    pub async fn parse_with_document<R, F>(
        &self,
        selector: Option<&str>,
        timeout: Option<Duration>,
        f: F,
    ) -> anyhow::Result<R>
    where
        R: Send + 'static,
        F: FnOnce(&Document) -> R + Send + 'static,
    {
        if let Some(selector) = selector {
            self.wait_for_selector(selector, timeout).await?;
        }
        self.http.with_document("parse_with_document", f).await
    }
}

impl<P: DomParser> Deref for DomContext<P> {
    type Target = HttpContext;
    fn deref(&self) -> &HttpContext {
        &self.http
    }
}

impl<P: DomParser> DerefMut for DomContext<P> {
    fn deref_mut(&mut self) -> &mut HttpContext {
        &mut self.http
    }
}

impl<P: DomParser> CrawlingContext for DomContext<P> {
    fn basic(&self) -> &BasicContext {
        self.http.basic()
    }
    fn basic_mut(&mut self) -> &mut BasicContext {
        self.http.basic_mut()
    }
}

/// The parsing step of a [`DomCrawler`].
pub struct DomLayer<P> {
    parser: Arc<P>,
}

#[async_trait]
impl<P: DomParser> Middleware<HttpContext> for DomLayer<P> {
    type Out = DomContext<P>;

    async fn run(&self, http: HttpContext) -> anyhow::Result<DomContext<P>> {
        if http.is_navigation_skipped() {
            return Ok(DomContext { http, parser: self.parser.clone(), parsed: None });
        }
        let parsed = self.parser.parse(&http).await?;
        Ok(DomContext { http, parser: self.parser.clone(), parsed: Some(Arc::new(Mutex::new(parsed))) })
    }
}

pub type DomPipeline<P> = Then<HttpPipeline, DomLayer<P>>;

/// An HTTP crawler with a DOM parser of your choice (`DOMCrawler`); see the
/// [module documentation](self).
///
/// ```no_run
/// use crawlee_http::dom::{DomContext, DomCrawler, ScraperParser};
///
/// # async fn run() -> anyhow::Result<()> {
/// let crawler = DomCrawler::builder(ScraperParser)
///     .request_handler(|ctx: DomContext<ScraperParser>| async move {
///         let title = ctx.query_selector_one("title", None, |title| title.text()).await?;
///         ctx.push_data(&serde_json::json!({ "title": title })).await?;
///         Ok(())
///     })
///     .build()?;
/// # Ok(()) }
/// ```
pub struct DomCrawler;

impl DomCrawler {
    pub fn builder<P: DomParser>(parser: P) -> BasicCrawlerBuilder<DomPipeline<P>> {
        Self::builder_with_options(parser, HttpCrawlerOptions::default())
    }

    pub fn builder_with_options<P: DomParser>(
        parser: P,
        options: HttpCrawlerOptions,
    ) -> BasicCrawlerBuilder<DomPipeline<P>> {
        BasicCrawlerBuilder::with_pipeline(Then(HttpPipeline::new(options), DomLayer { parser: Arc::new(parser) }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only the first `<base>` counts, as cheerio's `$('base').attr('href')` reads it.
    #[test]
    fn links_resolve_against_the_first_base_element() {
        let page = Url::parse("https://a.dev/dir/page").unwrap();
        let links = |html: &str| -> Vec<String> {
            let parsed = Document::parse_as(html, false);
            ScraperParser.extract_links(&parsed, "a", &page).unwrap().into_iter().map(String::from).collect()
        };
        assert_eq!(links(r#"<base href="/other/"><a href="x">x</a>"#), ["https://a.dev/other/x"]);
        // `new URL` strips spaces and control characters only.
        assert_eq!(links("<base href=' /b/\u{a0}'><a href=x>x</a>"), ["https://a.dev/b/x"]);
        assert_eq!(links("<base href='\u{a0}/b/'><a href=x>x</a>"), ["https://a.dev/dir/%C2%A0/b/x"]);
        assert_eq!(links(r#"<base target="_top"><base href="/other/"><a href="x">x</a>"#), ["https://a.dev/dir/x"]);
    }
}
