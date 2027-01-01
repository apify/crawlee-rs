//! [`HtmlCrawler`]: an HTTP crawler whose handler can query the page's DOM.
//!
//! Parsing is lazy and happens at most once per page, on tokio's blocking pool, so HTML parsing
//! and the handler's own extraction run in parallel on every core without stalling the I/O
//! threads. Link extraction for `enqueue_links` does not need the DOM at all: it streams the body
//! through `lol_html`.

use std::collections::HashMap;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use ego_tree::iter::Edge;
use html5ever::serialize::{HtmlSerializer, Serialize, SerializeOpts, TraversalScope};
use html5ever::tendril::TendrilSink;
use html5ever::tree_builder::TreeBuilderOpts;
use html5ever::{ParseOpts, QualName, local_name, ns};
use parking_lot::Mutex;
use url::Url;

use crawlee_basic::enqueue::EnqueueError;
use crawlee_basic::{
    AddRequestsBatchedResult, BasicContext, BasicCrawlerBuilder, CrawlingContext, EnqueueLinksOptions, Middleware,
    NavigationSkippedError, Then,
};
use crawlee_utils::links::{DEFAULT_LINK_SELECTOR, extract_links, is_streaming_selector};

use crate::body::Body;
use crate::http::{HttpContext, HttpCrawlerOptions, HttpPipeline};
use crate::selector::{self, Selector};

// ---------------------------------------------------------------------------------------------
// Document facade
// ---------------------------------------------------------------------------------------------

/// An invalid CSS selector.
#[derive(Debug, Clone, thiserror::Error)]
#[error("invalid CSS selector '{selector}': {message}")]
pub struct SelectorError {
    pub selector: String,
    pub message: String,
}

const SELECTOR_CACHE_CAPACITY: usize = 1024;

/// Compiled selectors, shared by every page: handlers use the same few selectors on every page,
/// so each one is compiled once per process instead of once per call.
fn compiled_selector(css: &str) -> Result<Arc<Selector>, SelectorError> {
    static CACHE: OnceLock<Mutex<HashMap<String, Arc<Selector>>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));

    if let Some(selector) = cache.lock().get(css) {
        return Ok(selector.clone());
    }
    let selector =
        Arc::new(Selector::parse(css).map_err(|message| SelectorError { selector: css.to_owned(), message })?);
    let mut cache = cache.lock();
    if cache.len() >= SELECTOR_CACHE_CAPACITY {
        cache.clear();
    }
    cache.insert(css.to_owned(), selector.clone());
    Ok(selector)
}

/// A parsed HTML document.
///
/// A thin, cheerio-inspired facade over `scraper` (html5ever). It parses like a browser does,
/// which can differ from `htmlparser2` (used by Crawlee for JS's `CheerioCrawler`): on malformed
/// markup, and in a `<table>` without a `<tbody>`, which gets one, so the selector `table > tr`
/// is `table > tbody > tr` here. [`Document::inner`] gives access to the full `scraper` API.
pub struct Document {
    html: scraper::Html,
    pub(crate) origin: Origin,
}

/// How a [`Document`] was parsed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Origin {
    /// A whole HTML document; `body_tag`: whether the source has a `<body>` tag (html5ever adds
    /// the element either way, htmlparser2 only for the tag).
    Html {
        body_tag: bool,
    },
    Fragment,
    Xml,
}

/// Whether `html` has a `<body` start tag, in any case.
fn has_body_tag(html: &str) -> bool {
    let bytes = html.as_bytes();
    bytes.windows(6).any(|window| {
        window[0] == b'<'
            && window[1..5].eq_ignore_ascii_case(b"body")
            && matches!(window[5], b'>' | b'/' | b' ' | b'\t' | b'\n' | b'\r' | b'\x0c')
    }) || bytes.len() >= 5 && bytes[bytes.len() - 5..].eq_ignore_ascii_case(b"<body")
}

/// Replaces the raw text that `scraper` reads in every `noscript` by the elements it stands for,
/// as cheerio has them. The page itself is not parsed with scripting disabled, because then an
/// `<img>` in a `noscript` of the `<head>` would end the `<head>`, which it does not in cheerio.
fn parse_noscripts(html: &mut scraper::Html) {
    let noscripts: Vec<_> = html
        .tree
        .nodes()
        .filter(|node| matches!(node.value(), scraper::Node::Element(element) if element.name() == "noscript"))
        .filter_map(|noscript| {
            let text = noscript.first_child()?;
            let source = text.value().as_text()?.contains(['<', '&']);
            source.then(|| (noscript.id(), text.id()))
        })
        .collect();
    for (noscript, text) in noscripts {
        let source = html.tree.get(text).and_then(|node| node.value().as_text()).map_or("", |text| &**text);
        // Without scripting, a `noscript` in the text is read as an element right away.
        let content = html5ever::driver::parse_fragment(
            scraper::HtmlTreeSink::new(scraper::Html::new_fragment()),
            ParseOpts {
                tree_builder: TreeBuilderOpts { scripting_enabled: false, ..Default::default() },
                ..Default::default()
            },
            QualName::new(None, ns!(html), local_name!("body")),
            Vec::new(),
            false,
        )
        .one(source);

        html.tree.get_mut(text).expect("the text is in the tree").detach();
        let mut parents = vec![noscript];
        // Without the root element of the fragment, which the `noscript` stands for.
        for edge in content.root_element().traverse().skip(1) {
            match edge {
                Edge::Open(node) => {
                    let parent = *parents.last().expect("an open element");
                    let mut parent = html.tree.get_mut(parent).expect("the parent is in the tree");
                    parents.push(parent.append(node.value().clone()).id());
                }
                Edge::Close(_) => {
                    parents.pop();
                }
            }
        }
    }
}

impl Document {
    pub fn parse(html: &str) -> Self {
        let mut parsed = scraper::Html::parse_document(html);
        parse_noscripts(&mut parsed);
        Document { html: parsed, origin: Origin::Html { body_tag: has_body_tag(html) } }
    }

    pub fn parse_fragment(html: &str) -> Self {
        let mut parsed = scraper::Html::parse_fragment(html);
        parse_noscripts(&mut parsed);
        Document { html: parsed, origin: Origin::Fragment }
    }

    /// Parses `xml` as XML, as cheerio's `xmlMode` does: tag names keep their case, CDATA is
    /// text, no element is void, so `<link>` in a feed keeps its content, and names are not
    /// resolved against namespaces: `<dc:creator>` is named `dc:creator`, which the selector
    /// `dc\:creator` matches, and its attributes keep their prefixes too (`xml:lang`).
    pub fn parse_xml(xml: &str) -> Self {
        Document { html: crate::xml::parse(xml), origin: Origin::Xml }
    }

    /// Parses `text` as [XML](Self::parse_xml) when `xml` is set, as HTML otherwise.
    pub fn parse_as(text: &str, xml: bool) -> Self {
        if xml { Document::parse_xml(text) } else { Document::parse(text) }
    }

    /// Every element matching `css`, in document order.
    pub fn select(&self, css: &str) -> Result<Selection<'_>, SelectorError> {
        if selector::is_extended(css) {
            return extended(css, selector::select_document(self.html.tree.root(), css));
        }
        let selector = compiled_selector(css)?;
        Ok(Selection { elements: selector.select(self.html.tree.root()) })
    }

    /// The first element matching `css`.
    pub fn select_first(&self, css: &str) -> Result<Option<Element<'_>>, SelectorError> {
        if selector::is_extended(css) {
            return Ok(self.select(css)?.first());
        }
        let selector = compiled_selector(css)?;
        Ok(selector.first(self.html.tree.root()).map(Element))
    }

    /// Text of `<title>`, trimmed.
    pub fn title(&self) -> Option<String> {
        self.select_first("title").ok().flatten().map(|title| crawlee_utils::js::trim(&title.text()).to_owned())
    }

    pub fn root(&self) -> Element<'_> {
        Element(self.html.root_element())
    }

    /// The `scraper` document. Its own `select` returns the elements in a `<noscript>` after all the
    /// others, unlike [`select`](Self::select).
    pub fn inner(&self) -> &scraper::Html {
        &self.html
    }
}

/// Elements matched by a selector.
#[derive(Clone, Debug)]
pub struct Selection<'a> {
    elements: Vec<scraper::ElementRef<'a>>,
}

impl<'a> Selection<'a> {
    pub fn len(&self) -> usize {
        self.elements.len()
    }

    pub fn is_empty(&self) -> bool {
        self.elements.is_empty()
    }

    pub fn first(&self) -> Option<Element<'a>> {
        self.elements.first().copied().map(Element)
    }

    pub fn iter(&self) -> impl Iterator<Item = Element<'a>> + '_ {
        self.elements.iter().copied().map(Element)
    }

    /// Concatenated text of all elements, like cheerio's `.text()`.
    pub fn text(&self) -> String {
        self.elements.iter().flat_map(|el| el.text()).collect()
    }

    /// The attribute of the first element, like cheerio's `.attr()`.
    pub fn attr(&self, name: &str) -> Option<&'a str> {
        self.elements.first().and_then(|el| el.value().attr(name))
    }

    /// Descendants of the selected elements matching `css`, each once, in document order, like
    /// cheerio's `.find()`.
    pub fn find(&self, css: &str) -> Result<Selection<'a>, SelectorError> {
        if selector::is_extended(css) {
            return extended(css, selector::select_descendants(self.elements.clone(), css));
        }
        let selector = compiled_selector(css)?;
        let mut elements = Vec::new();
        for element in &self.elements {
            elements.extend(selector.select(**element));
        }
        Ok(Selection::from_elements(elements))
    }

    /// `f` of every element, like cheerio's `.map().get()`.
    pub fn map<T>(&self, f: impl FnMut(Element<'a>) -> T) -> Vec<T> {
        self.iter().map(f).collect()
    }

    /// `elements`, each once, in document order (`uniqueSort`).
    fn from_elements(elements: Vec<scraper::ElementRef<'a>>) -> Self {
        Selection { elements: document_order(elements) }
    }

    /// The elements of this selection that match `css`, in their order (`.filter(selector)`).
    pub fn filter(&self, css: &str) -> Result<Selection<'a>, SelectorError> {
        if selector::is_extended(css) {
            return extended(css, selector::filter_elements(self.elements.clone(), css));
        }
        let selector = compiled_selector(css)?;
        Ok(Selection { elements: self.elements.iter().copied().filter(|el| selector.matches(*el, None)).collect() })
    }

    /// The elements of this selection that do not match `css` (`.not(selector)`).
    pub fn not(&self, css: &str) -> Result<Selection<'a>, SelectorError> {
        if selector::is_extended(css) {
            let excluded: std::collections::HashSet<_> = self.filter(css)?.elements.iter().map(|el| el.id()).collect();
            return Ok(Selection {
                elements: self.elements.iter().copied().filter(|el| !excluded.contains(&el.id())).collect(),
            });
        }
        let selector = compiled_selector(css)?;
        Ok(Selection { elements: self.elements.iter().copied().filter(|el| !selector.matches(*el, None)).collect() })
    }

    /// Whether any element of this selection matches `css` (`.is(selector)`).
    pub fn is(&self, css: &str) -> Result<bool, SelectorError> {
        if selector::is_extended(css) {
            return Ok(!self.filter(css)?.is_empty());
        }
        let selector = compiled_selector(css)?;
        Ok(self.elements.iter().any(|el| selector.matches(*el, None)))
    }

    /// The elements of this selection with a descendant matching `css` (`.has(selector)`).
    pub fn has(&self, css: &str) -> Result<Selection<'a>, SelectorError> {
        self.filter(&format!(":has({css})"))
    }

    /// The first element, as a selection (`.first()`).
    pub fn first_selection(&self) -> Selection<'a> {
        self.eq(0)
    }

    /// The last element, as a selection (`.last()`).
    pub fn last_selection(&self) -> Selection<'a> {
        self.eq(-1)
    }

    /// The element at `index`, counted from the end when negative, as a selection (`.eq(i)`).
    pub fn eq(&self, index: isize) -> Selection<'a> {
        let index = if index < 0 { self.elements.len() as isize + index } else { index };
        let element = usize::try_from(index).ok().and_then(|index| self.elements.get(index));
        Selection { elements: element.copied().into_iter().collect() }
    }

    /// The parent of each element, each once, optionally filtered by `css` (`.parent(selector)`).
    pub fn parent(&self, css: Option<&str>) -> Result<Selection<'a>, SelectorError> {
        self.traverse(css, |el| parent_element(el).into_iter().collect(), PostProcess::RemoveDuplicates)
    }

    /// The ancestors of each element, closest first, optionally filtered by `css`
    /// (`.parents(selector)`). Those of several elements are in reverse document order.
    pub fn parents(&self, css: Option<&str>) -> Result<Selection<'a>, SelectorError> {
        self.traverse(
            css,
            |el| std::iter::successors(parent_element(el), |parent| parent_element(*parent)).collect(),
            PostProcess::ReverseDocumentOrder,
        )
    }

    /// For each element, the first of itself and its ancestors that matches `css`, each once
    /// (`.closest(selector)`).
    pub fn closest(&self, css: &str) -> Result<Selection<'a>, SelectorError> {
        let selector = if selector::is_extended(css) { None } else { Some(compiled_selector(css)?) };
        let mut elements: Vec<scraper::ElementRef<'a>> = Vec::new();
        for element in &self.elements {
            let mut found = None;
            for el in std::iter::successors(Some(*element), |el| parent_element(*el)) {
                let matches = match &selector {
                    Some(selector) => selector.matches(el, None),
                    None => Element(el).is(css)?,
                };
                if matches {
                    found = Some(el);
                    break;
                }
            }
            if let Some(found) = found
                && !elements.iter().any(|seen| seen.id() == found.id())
            {
                elements.push(found);
            }
        }
        Ok(Selection { elements })
    }

    /// The element children of each element, optionally filtered by `css` (`.children(selector)`).
    pub fn children(&self, css: Option<&str>) -> Result<Selection<'a>, SelectorError> {
        self.traverse(
            css,
            |el| el.children().filter_map(scraper::ElementRef::wrap).collect(),
            PostProcess::RemoveDuplicates,
        )
    }

    /// The other element siblings of each element, optionally filtered by `css`
    /// (`.siblings(selector)`).
    pub fn siblings(&self, css: Option<&str>) -> Result<Selection<'a>, SelectorError> {
        self.traverse(
            css,
            |el| {
                let parent = el.parent();
                parent
                    .into_iter()
                    .flat_map(|parent| parent.children())
                    .filter_map(scraper::ElementRef::wrap)
                    .filter(|sibling| sibling.id() != el.id())
                    .collect()
            },
            PostProcess::DocumentOrder,
        )
    }

    /// The next element sibling of each element, optionally filtered by `css` (`.next(selector)`).
    pub fn next(&self, css: Option<&str>) -> Result<Selection<'a>, SelectorError> {
        self.traverse(
            css,
            |el| el.next_siblings().find_map(scraper::ElementRef::wrap).into_iter().collect(),
            PostProcess::None,
        )
    }

    /// The previous element sibling of each element, optionally filtered by `css` (`.prev(selector)`).
    pub fn prev(&self, css: Option<&str>) -> Result<Selection<'a>, SelectorError> {
        self.traverse(
            css,
            |el| el.prev_siblings().find_map(scraper::ElementRef::wrap).into_iter().collect(),
            PostProcess::None,
        )
    }

    /// The following element siblings of each element, optionally filtered by `css`
    /// (`.nextAll(selector)`).
    pub fn next_all(&self, css: Option<&str>) -> Result<Selection<'a>, SelectorError> {
        self.traverse(
            css,
            |el| el.next_siblings().filter_map(scraper::ElementRef::wrap).collect(),
            PostProcess::RemoveDuplicates,
        )
    }

    /// The preceding element siblings of each element, closest first, optionally filtered by
    /// `css` (`.prevAll(selector)`).
    pub fn prev_all(&self, css: Option<&str>) -> Result<Selection<'a>, SelectorError> {
        self.traverse(
            css,
            |el| el.prev_siblings().filter_map(scraper::ElementRef::wrap).collect(),
            PostProcess::RemoveDuplicates,
        )
    }

    /// The traversal methods of cheerio (`_matcher`): the elements `step` gives for each element,
    /// filtered by `css`, post-processed only when both the selection and the result have more
    /// than one element.
    fn traverse(
        &self,
        css: Option<&str>,
        step: impl Fn(scraper::ElementRef<'a>) -> Vec<scraper::ElementRef<'a>>,
        post: PostProcess,
    ) -> Result<Selection<'a>, SelectorError> {
        let mut matched: Vec<scraper::ElementRef<'a>> = self.elements.iter().flat_map(|el| step(*el)).collect();
        if let Some(css) = css {
            matched = Selection { elements: matched }.filter(css)?.elements;
        }
        if self.elements.len() > 1 && matched.len() > 1 {
            matched = match post {
                PostProcess::None => matched,
                PostProcess::RemoveDuplicates => {
                    let mut seen = std::collections::HashSet::new();
                    matched.into_iter().filter(|el| seen.insert(el.id())).collect()
                }
                PostProcess::DocumentOrder => document_order(matched),
                PostProcess::ReverseDocumentOrder => {
                    let mut ordered = document_order(matched);
                    ordered.reverse();
                    ordered
                }
            };
        }
        Ok(Selection { elements: matched })
    }
}

/// What cheerio does with the result of a traversal of several elements.
#[derive(Clone, Copy)]
enum PostProcess {
    None,
    RemoveDuplicates,
    DocumentOrder,
    ReverseDocumentOrder,
}

/// The parent element, unless it is the document (`parent` in cheerio).
fn parent_element(element: scraper::ElementRef<'_>) -> Option<scraper::ElementRef<'_>> {
    element.parent().and_then(scraper::ElementRef::wrap)
}

use crate::selector::document_order;

/// The result of a selection with an [extended](selector::is_extended) selector.
fn extended<'a>(
    css: &str,
    found: Result<Vec<scraper::ElementRef<'a>>, String>,
) -> Result<Selection<'a>, SelectorError> {
    found.map(|elements| Selection { elements }).map_err(|message| SelectorError { selector: css.to_owned(), message })
}

impl<'a> From<Element<'a>> for Selection<'a> {
    fn from(element: Element<'a>) -> Self {
        Selection { elements: vec![element.0] }
    }
}

impl<'a> IntoIterator for Selection<'a> {
    type Item = Element<'a>;
    type IntoIter =
        std::iter::Map<std::vec::IntoIter<scraper::ElementRef<'a>>, fn(scraper::ElementRef<'a>) -> Element<'a>>;

    fn into_iter(self) -> Self::IntoIter {
        self.elements.into_iter().map(Element as fn(_) -> _)
    }
}

/// One element.
#[derive(Clone, Copy, Debug)]
pub struct Element<'a>(scraper::ElementRef<'a>);

impl<'a> Element<'a> {
    pub fn name(&self) -> &'a str {
        self.0.value().name()
    }

    pub fn attr(&self, name: &str) -> Option<&'a str> {
        self.0.value().attr(name)
    }

    pub fn text(&self) -> String {
        self.0.text().collect()
    }

    /// The element and its contents as HTML.
    pub fn html(&self) -> String {
        self.serialize(TraversalScope::IncludeNode)
    }

    /// The element's contents as HTML. The text of an element that holds raw text (`script`,
    /// `style`, `noscript`…) is written as it is, as cheerio's `.html()` does.
    pub fn inner_html(&self) -> String {
        self.serialize(TraversalScope::ChildrenOnly(None))
    }

    /// Not `scraper`'s own `html()` and `inner_html()`: they escape the text of a `noscript`,
    /// which the parser reads as raw text, and the latter that of every other raw text element.
    fn serialize(&self, scope: TraversalScope) -> String {
        let name = &self.0.value().name;
        // The serializer knows the parent of the text it writes only when it is told: the element
        // itself is not written. In XML no element holds raw text.
        let parent = (scope != TraversalScope::IncludeNode && name.ns == ns!(html)).then(|| name.clone());
        let options = SerializeOpts {
            scripting_enabled: true,
            traversal_scope: TraversalScope::ChildrenOnly(parent),
            create_missing_parent: false,
        };
        let mut serializer = HtmlSerializer::new(Vec::new(), options);
        self.0.serialize(&mut serializer, scope).expect("writing to memory does not fail");
        String::from_utf8(serializer.writer).expect("the text of the document is UTF-8")
    }

    pub fn select(&self, css: &str) -> Result<Selection<'a>, SelectorError> {
        if selector::is_extended(css) {
            return extended(css, selector::select_descendants(vec![self.0], css));
        }
        let selector = compiled_selector(css)?;
        Ok(Selection { elements: selector.select(*self.0) })
    }

    /// Whether the element matches `css`.
    pub fn is(&self, css: &str) -> Result<bool, SelectorError> {
        if selector::is_extended(css) {
            return Ok(!Selection::from(*self).filter(css)?.is_empty());
        }
        Ok(compiled_selector(css)?.matches(self.0, None))
    }

    /// The parent element; `None` for the root element.
    pub fn parent(&self) -> Option<Element<'a>> {
        parent_element(self.0).map(Element)
    }

    /// The element children.
    pub fn children(&self) -> Selection<'a> {
        Selection { elements: self.0.children().filter_map(scraper::ElementRef::wrap).collect() }
    }

    /// The element itself or its closest ancestor that matches `css`.
    pub fn closest(&self, css: &str) -> Result<Option<Element<'a>>, SelectorError> {
        Ok(Selection::from(*self).closest(css)?.first())
    }

    /// The next element sibling.
    pub fn next_element(&self) -> Option<Element<'a>> {
        self.0.next_siblings().find_map(scraper::ElementRef::wrap).map(Element)
    }

    /// The previous element sibling.
    pub fn prev_element(&self) -> Option<Element<'a>> {
        self.0.prev_siblings().find_map(scraper::ElementRef::wrap).map(Element)
    }

    pub fn inner(&self) -> scraper::ElementRef<'a> {
        self.0
    }
}

// ---------------------------------------------------------------------------------------------
// Context and pipeline
// ---------------------------------------------------------------------------------------------

/// The context of [`HtmlCrawler`]: the HTTP context plus a lazily parsed [`Document`].
///
/// The document is parsed on first use, on the blocking pool. `scraper` is built with atomic
/// tendrils, so the document is `Send` and can move between the pool and this context.
pub struct HtmlContext {
    http: HttpContext,
}

impl std::fmt::Debug for HtmlContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HtmlContext").field("http", &self.http).finish_non_exhaustive()
    }
}

impl Deref for HtmlContext {
    type Target = HttpContext;
    fn deref(&self) -> &HttpContext {
        &self.http
    }
}

impl DerefMut for HtmlContext {
    fn deref_mut(&mut self) -> &mut HttpContext {
        &mut self.http
    }
}

impl CrawlingContext for HtmlContext {
    fn basic(&self) -> &BasicContext {
        self.http.basic()
    }
    fn basic_mut(&mut self) -> &mut BasicContext {
        self.http.basic_mut()
    }
}

pub(crate) fn with_document<R>(
    body: &Body,
    xml: bool,
    slot: &Mutex<Option<Document>>,
    f: impl FnOnce(&Document) -> R,
) -> R {
    let mut slot = slot.lock();
    let document = slot.get_or_insert_with(|| Document::parse_as(body.text(), xml));
    f(document)
}

impl HtmlContext {
    /// Runs `f` with the parsed document on the blocking thread pool and returns its result.
    ///
    /// ```no_run
    /// # async fn handler(ctx: crawlee_http::HtmlContext) -> anyhow::Result<()> {
    /// let (title, prices) = ctx
    ///     .with_html(|doc| {
    ///         let prices = doc.select(".price")?.map(|el| el.text());
    ///         Ok::<_, anyhow::Error>((doc.title(), prices))
    ///     })
    ///     .await??;
    /// # Ok(()) }
    /// ```
    pub async fn with_html<R, F>(&self, f: F) -> anyhow::Result<R>
    where
        F: FnOnce(&Document) -> R + Send + 'static,
        R: Send + 'static,
    {
        self.http.with_document("with_html", f).await
    }

    /// Absolute URLs of the `href`s of elements matching `selector` (default `a`), resolved
    /// against `base_url`, else the loaded URL (`extractLinks({ selector, baseUrl })`). A
    /// `<base href>` applies, resolved against that URL.
    pub async fn extract_links(&self, selector: Option<&str>, base_url: Option<&Url>) -> anyhow::Result<Vec<Url>> {
        self.links("extract_links", selector, base_url).await
    }

    /// The links found by `selector`, resolved against `base_url`, else the loaded URL, as JS
    /// resolves them against `baseUrl ?? loadedUrl ?? url`.
    async fn links(
        &self,
        member: &'static str,
        selector: Option<&str>,
        base_url: Option<&Url>,
    ) -> anyhow::Result<Vec<Url>> {
        if self.http.is_navigation_skipped() {
            return Err(NavigationSkippedError::new(member).into());
        }
        let selector = selector.unwrap_or(DEFAULT_LINK_SELECTOR).to_owned();
        let base = base_url.unwrap_or_else(|| self.http.url()).clone();

        // The streaming extractor tokenizes HTML; XML goes through its DOM, as in JS.
        if is_streaming_selector(&selector) && !self.http.content_type().parses_as_xml() {
            // Streaming extraction: no DOM, linear time.
            // A selector it cannot match, or a document it cannot read, goes to the DOM, which
            // reads any document.
            return match extract_links(self.http.text().as_bytes(), &selector, &base) {
                Ok(links) => Ok(links),
                Err(_) => self.extract_links_from_dom(selector, base).await,
            };
        }
        self.extract_links_from_dom(selector, base).await
    }

    async fn extract_links_from_dom(&self, selector: String, base: Url) -> anyhow::Result<Vec<Url>> {
        self.with_html(move |doc| -> anyhow::Result<Vec<Url>> {
            let base = doc
                // The first `<base>`, as cheerio's `$('base').attr('href')`.
                .select_first("base")?
                .and_then(|el| el.attr("href"))
                .and_then(|href| base.join(href).ok())
                .unwrap_or(base);
            Ok(doc
                .select(&selector)?
                .iter()
                .filter_map(|el| el.attr("href"))
                .filter(|href| !href.is_empty())
                .filter_map(|href| base.join(href).ok())
                .collect())
        })
        .await?
    }

    /// Finds links on the page and enqueues those that pass `options` (by default: same hostname).
    pub async fn enqueue_links(&self, options: EnqueueLinksOptions) -> Result<AddRequestsBatchedResult, EnqueueError> {
        let links = self.links("enqueue_links", options.selector.as_deref(), options.base_url.as_ref()).await?;
        self.enqueue_urls(links, &options).await
    }
}

/// The HTML step: wraps the HTTP context. Nothing is parsed until the handler asks for it.
#[derive(Clone, Copy, Debug, Default)]
pub struct HtmlLayer;

#[async_trait]
impl Middleware<HttpContext> for HtmlLayer {
    type Out = HtmlContext;
    async fn run(&self, http: HttpContext) -> anyhow::Result<HtmlContext> {
        // `context.body` is a string for every type in `CheerioCrawler`, and error snapshots save it.
        http.save_body_in_error_snapshots();
        Ok(HtmlContext { http })
    }
}

pub type HtmlPipeline = Then<HttpPipeline, HtmlLayer>;

/// Entry point of the HTML crawler, the counterpart of `CheerioCrawler` in Crawlee for JS.
///
/// ```no_run
/// use crawlee_http::{EnqueueLinksOptions, HtmlContext, HtmlCrawler};
///
/// # async fn run() -> anyhow::Result<()> {
/// let crawler = HtmlCrawler::builder()
///     .max_requests_per_crawl(50)
///     .request_handler(|ctx: HtmlContext| async move {
///         let title = ctx.with_html(|doc| doc.title()).await?;
///         ctx.push_data(&serde_json::json!({ "url": ctx.url().as_str(), "title": title })).await?;
///         ctx.enqueue_links(EnqueueLinksOptions::new()).await?;
///         Ok(())
///     })
///     .build()?;
/// crawler.run(["https://crawlee.dev"]).await?;
/// # Ok(()) }
/// ```
pub struct HtmlCrawler;

impl HtmlCrawler {
    pub fn builder() -> BasicCrawlerBuilder<HtmlPipeline> {
        Self::builder_with_options(HttpCrawlerOptions::default())
    }

    pub fn builder_with_options(options: HttpCrawlerOptions) -> BasicCrawlerBuilder<HtmlPipeline> {
        BasicCrawlerBuilder::with_pipeline(Then(HttpPipeline::new(options), HtmlLayer))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xml_names_keep_their_prefix_as_in_cheerio() {
        let doc = Document::parse_xml(
            r#"<rss xmlns:dc="http://purl.org/dc/elements/1.1/"><item><dc:creator>Ann</dc:creator></item></rss>"#,
        );
        let creators = doc.select(r"dc\:creator").unwrap();
        assert_eq!(creators.map(|el| el.text()), ["Ann"]);
        assert_eq!(creators.first().unwrap().name(), "dc:creator");
        assert_eq!(creators.first().unwrap().html(), "<dc:creator>Ann</dc:creator>");
        assert_eq!(doc.select("creator").unwrap().len(), 0);
        assert_eq!(doc.select("rss").unwrap().attr("xmlns:dc"), Some("http://purl.org/dc/elements/1.1/"));
        let lang = Document::parse_xml(r#"<a xml:lang="en"><B/></a>"#);
        assert_eq!(lang.select(r"[xml\:lang]").unwrap().len(), 1);
        assert_eq!(lang.select("[lang]").unwrap().len(), 0);
        assert_eq!(lang.select("b").unwrap().len(), 0, "XML names keep their case");
    }

    /// The text of raw text elements is written as it is, as by cheerio, whether the element, its
    /// contents or a parent is serialized.
    #[test]
    fn raw_text_is_serialized_unescaped() {
        let doc = Document::parse(
            r#"<body><script>{"u":"a?b=1&c=<2>"}</script><style>a>b{}</style><xmp>a & <b></xmp><iframe>a & <b></iframe><noembed>a & <i>b</i></noembed><noframes>a & <i>b</i></noframes><noscript><img src="/1?a=1&amp;b=2"></noscript><p>a &amp; b &lt;<br></p><textarea>a &amp; &lt;b></textarea></body>"#,
        );
        let cases = [
            ("script", r#"{"u":"a?b=1&c=<2>"}"#),
            ("style", "a>b{}"),
            ("xmp", "a & <b>"),
            ("iframe", "a & <b>"),
            ("noembed", "a & <i>b</i>"),
            ("noframes", "a & <i>b</i>"),
            ("noscript", r#"<img src="/1?a=1&amp;b=2">"#),
            ("p", "a &amp; b &lt;<br>"),
            ("textarea", "a &amp; &lt;b&gt;"),
        ];
        let body = doc.select("body").unwrap().first().unwrap().inner_html();
        for (name, inner) in cases {
            let element = doc.select(name).unwrap().first().unwrap();
            let outer = format!("<{name}>{inner}</{name}>");
            assert_eq!(element.inner_html(), inner);
            assert_eq!(element.html(), outer);
            assert!(body.contains(&outer), "{name} in {body}");
        }
    }

    #[test]
    fn xml_has_no_raw_text_elements() {
        let doc = Document::parse_xml("<r><script>a &amp; b</script></r>");
        let script = doc.select("script").unwrap().first().unwrap();
        assert_eq!(script.inner_html(), "a &amp; b");
        assert_eq!(script.html(), "<script>a &amp; b</script>");
    }

    #[test]
    fn document_facade() {
        let doc = Document::parse(
            r#"<html><head><title> Shop </title></head><body>
                <ul><li class="p"><a href="/1">One</a><span class="price">10</span></li>
                    <li class="p"><a href="/2">Two</a><span class="price">20</span></li></ul>
            </body></html>"#,
        );
        assert_eq!(doc.title().as_deref(), Some("Shop"));
        let products = doc.select("li.p").unwrap();
        assert_eq!(products.len(), 2);
        assert_eq!(products.find(".price").unwrap().map(|el| el.text()), ["10", "20"]);
        assert_eq!(products.first().unwrap().select("a").unwrap().attr("href"), Some("/1"));
        assert_eq!(products.text(), "One10Two20");
        assert!(doc.select("li[").is_err());
    }

    /// The results of cheerio for `$(selector)[method](argument)`, as ids.
    #[test]
    fn selectors_beyond_css_match_as_in_cheerio() {
        let doc = Document::parse(
            "<html id=html><head id=head></head><body id=body><div id=d1 class=a>\
<ul id=u1><li id=l1 title=x>1</li><li id=l2 class=b>2<ul id=u2><li id=l3>3</li><li id=l4 class=b>4</li></ul></li>\
<li id=l5 title>5</li></ul><p id=p1 data-n=1><b id=b1>x</b></p><p id=p2 data-n=-2x>y</p></div>\
<div id=d2 class=b><p id=p3 data-n='[a!=1]'><i id=i1></i></p><span id=s1></span></div></body></html>",
        );
        for (selector, method, argument, expected) in [
            ("> li", "", "", ""),
            ("+ li, b", "", "", "b1"),
            ("li[title!=x]", "", "", "l2 l3 l4 l5"),
            (r#"li[title!="x"], b"#, "", "", "l2 l3 l4 l5 b1"),
            (r#"li[title!=""]"#, "", "", "l1"),
            ("li:has(ul:has(li))", "", "", "l2"),
            ("div:not(:has(:has(li)))", "", "", "d2"),
            ("li:matches(.b)", "", "", "l2 l4"),
            ("[data-n=1]", "", "", "p1"),
            ("[data-n=-2x], [data-n!=1]:is([data-n='-2X' i])", "", "", "p2"),
            ("[data-n='[a!=1]'], p[data-n$=1]", "", "", "p1 p3"),
            ("li:not(:first)", "", "", "l2 l3 l4 l5"),
            ("li:not(:first, :last)", "", "", "l2 l3 l4"),
            ("li:not(.b:first)", "", "", "l1 l3 l4 l5"),
            ("li:not(:not(:first))", "", "", "l1"),
            ("li:not(:first) ul li:first", "", "", "l3"),
            ("li:not([title]:eq(1))", "", "", "l1 l2 l3 l4"),
            ("li:gt(-2)", "", "", "l5"),
            ("li:gt(-9)", "", "", "l1 l2 l3 l4 l5"),
            ("li:eq(-4)", "", "", "l2"),
            ("li:eq(-5)", "", "", ""),
            ("li:eq(x)", "", "", ""),
            ("li:lt(x)", "", "", ""),
            ("li:gt(x)", "", "", ""),
            ("#u1", "find", "> li", "l1 l2 l5"),
            ("ul", "find", "> li, b", "l1 l2 l3 l4 l5"),
            ("#u1", "find", "> li > ul", "u2"),
            ("ul", "find", ">li:first", "l1"),
            ("li", "find", "+ li", "l2 l4 l5"),
            ("#l1", "find", "~ li, b", "l2 l5"),
            ("ul", "find", "+ p b", "b1"),
            (".b", "find", "+ li:first", "l5"),
            ("ul", "find", ":last", "l4"),
            ("#u1", "find", ":gt(0)", "l2 l5"),
            ("ul", "find", "li:not(:first)", "l2 l3 l4 l5"),
            ("#d1", "find", ":has(> ul:has(> li))", "l2"),
            ("li", "filter", "> li, .b", "l2 l4"),
            ("li", "filter", ":not(:first)", "l2 l3 l4 l5"),
            ("li", "filter", "ul li:first", "l1"),
            ("li", "filter", "#u1 > :first", "l1"),
            ("#u2 li", "filter", "li + li:first", ""),
            ("li", "filter", "ul:first li, .b:last", "l1 l2 l3 l4 l5"),
            ("p", "filter", ".a :last", "p2"),
            ("li", "not", "ul li:first", "l2 l3 l4 l5"),
            ("#l1", "is", "ul li:first", "true"),
            ("#l2", "is", "ul li:first", "false"),
            ("ul", "children", ":first", "l1"),
            ("ul", "children", "li:not(:last)", "l1 l2 l5 l3"),
            ("li", "siblings", ":eq(1)", "l5"),
            ("#l1", "nextAll", ":last", "l5"),
            ("li", "next", ":odd", "l5"),
            ("li", "prevAll", "li:odd", "l3 l1"),
            ("#l3", "parents", ":eq(1)", "l2"),
            ("p", "parent", ":last", "d2"),
            ("#l3", "closest", "li:first", "l3"),
            ("#l3", "closest", "ul:not(:first)", ""),
            ("#l3", "closest", "div ul:first", "u1"),
            ("div", "has", "> ul:has(> li)", "d1"),
        ] {
            let all = doc.select(selector).unwrap();
            let found = match method {
                "" => all,
                "find" => all.find(argument).unwrap(),
                "filter" => all.filter(argument).unwrap(),
                "not" => all.not(argument).unwrap(),
                "has" => all.has(argument).unwrap(),
                "children" => all.children(Some(argument)).unwrap(),
                "siblings" => all.siblings(Some(argument)).unwrap(),
                "next" => all.next(Some(argument)).unwrap(),
                "prevAll" => all.prev_all(Some(argument)).unwrap(),
                "nextAll" => all.next_all(Some(argument)).unwrap(),
                "parent" => all.parent(Some(argument)).unwrap(),
                "parents" => all.parents(Some(argument)).unwrap(),
                "closest" => all.closest(argument).unwrap(),
                _ => {
                    assert_eq!(all.is(argument).unwrap().to_string(), expected, "{selector} {method} {argument}");
                    assert_eq!(all.first().unwrap().is(argument).unwrap().to_string(), expected);
                    continue;
                }
            };
            let ids: Vec<_> = found.iter().filter_map(|el| el.attr("id")).collect();
            assert_eq!(ids.join(" "), expected, "{selector} {method} {argument}");
        }
        // The text of `:contains()` is no selector.
        let doc = Document::parse("<p>a[i=1]</p>");
        assert_eq!(doc.select("p:contains(a[i=1]), p:contains('[i=1]')").unwrap().len(), 1);
        assert_eq!(doc.select("p:contains(a[i=1])").unwrap().len(), 1);
        for refused in ["> li[", "li:not(> ul)", "li:has(:first)", "li:has(:has(:foo))", "li:not(:first"] {
            assert!(doc.select(refused).is_err(), "{refused}");
        }
    }

    /// cheerio parses a page with scripting disabled: a `noscript` has child elements, in the
    /// `head` too, which it does not close.
    #[test]
    fn noscript_holds_elements() {
        let html = "<html><head><noscript><img src=/p?a=1&amp;b=2></noscript><title>T</title></head>\
<body><noscript>a &amp; <a href=/n>n</a><noscript><b>x</b></noscript><p>after</p></body></html>";
        for doc in [Document::parse(html), Document::parse_fragment(html)] {
            assert_eq!(doc.select("noscript > img").unwrap().attr("src"), Some("/p?a=1&b=2"));
            assert_eq!(doc.select("noscript a").unwrap().attr("href"), Some("/n"));
            assert_eq!(doc.select("noscript noscript b").unwrap().text(), "x");
            assert_eq!(doc.select("noscript").unwrap().eq(1).text(), "a & nx");
            assert_eq!(doc.select("a, p").unwrap().text(), "nafter");
        }
        let doc = Document::parse(html);
        assert_eq!(doc.select("head > title, head > noscript").unwrap().len(), 2);
        assert_eq!(doc.select("img").unwrap().len(), 1);
    }

    /// The elements of a `noscript`, parsed after the page, are selected at their place in it.
    #[test]
    fn noscript_elements_are_in_document_order() {
        let html = "<body><noscript><p id=n><b id=i></b></p></noscript><p id=p></p><b id=b></b></body>";
        for doc in [Document::parse(html), Document::parse_fragment(html)] {
            assert_eq!(doc.select_first("p").unwrap().unwrap().attr("id"), Some("n"));
            assert_eq!(doc.select_first("b:first").unwrap().unwrap().attr("id"), Some("i"));
            for css in ["p, b", "p:lt(2), b"] {
                let found = doc.select(css).unwrap();
                let ids: Vec<_> = found.iter().filter_map(|el| el.attr("id")).collect();
                assert_eq!(ids, ["n", "i", "p", "b"], "{css}");
            }
        }
    }

    #[test]
    fn a_title_is_trimmed_as_javascript_trims() {
        assert_eq!(Document::parse("<title>\u{feff} a\u{85} </title>").title().as_deref(), Some("a\u{85}"));
    }
}
