//! Data in pages, as the helpers of `@crawlee/utils` extract it: the page's text
//! ([`html_to_text`]), its Open Graph properties ([`parse_open_graph`]), its schema.org microdata
//! ([`extract_microdata`]) and the contacts and social profiles on it
//! ([`parse_handles_from_html`]).
//!
//! They work on a [`Document`], parsed by html5ever, where Crawlee for JS uses cheerio's
//! htmlparser2: the two trees differ on malformed markup.

use std::collections::{HashMap, HashSet};

use ego_tree::{NodeId, NodeRef};
use indexmap::IndexMap;
use scraper::Node;
use serde::Serialize;
use serde_json::{Map, Value};

use crawlee_utils::js;
use crawlee_utils::social;

use crate::html::{Document, Origin};

// ---------------------------------------------------------------------------------------------
// htmlToText
// ---------------------------------------------------------------------------------------------

/// Elements whose content is not text a browser shows. `noscript` is skipped too: its content is
/// raw text, not elements, which would spoil the result.
fn is_skipped_tag(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "script" | "style" | "canvas" | "svg" | "noscript" | "template" | "iframe" | "noembed" | "noframes"
    )
}

fn is_block_tag(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "p" | "h1"
            | "h2"
            | "h3"
            | "h4"
            | "h5"
            | "h6"
            | "ol"
            | "ul"
            | "li"
            | "pre"
            | "address"
            | "blockquote"
            | "dl"
            | "dt"
            | "dd"
            | "div"
            | "fieldset"
            | "legend"
            | "form"
            | "table"
            | "caption"
            | "tr"
            | "select"
            | "option"
            | "hr"
            | "article"
            | "aside"
            | "section"
            | "nav"
            | "header"
            | "footer"
            | "main"
            | "hgroup"
            | "figure"
            | "figcaption"
            | "details"
            | "summary"
            | "dialog"
            | "menu"
    )
}

/// The text being built, with its last character.
struct TextBuilder {
    text: String,
    last: Option<char>,
    /// Whether the document is XML, whose parser keeps the newline that starts a `<pre>`.
    xml: bool,
}

impl TextBuilder {
    fn push(&mut self, part: &str) {
        if let Some(last) = part.chars().next_back() {
            self.text.push_str(part);
            self.last = Some(last);
        }
    }

    fn process<'a>(&mut self, nodes: impl Iterator<Item = NodeRef<'a, Node>>, in_pre: bool) {
        for node in nodes {
            match node.value() {
                Node::Text(text) => {
                    let mut text: &str = text;
                    let collapsed;
                    if in_pre {
                        // htmlparser2 keeps the newline right after `<pre>` (html5ever drops it).
                        let first_in_pre = node.prev_sibling().is_none()
                            && node
                                .parent()
                                .and_then(|parent| parent.value().as_element())
                                .is_some_and(|e| e.name() == "pre");
                        if self.xml && first_in_pre {
                            text = text.strip_prefix("\r\n").or_else(|| text.strip_prefix('\n')).unwrap_or(text);
                        }
                    } else {
                        collapsed = js::collapse_whitespace(text);
                        text = &collapsed;
                        // No leading space at the start or after whitespace.
                        if text.starts_with(' ') && self.last.is_none_or(js::is_whitespace) {
                            text = &text[1..];
                        }
                    }
                    self.push(text);
                }
                Node::Element(element) => {
                    let name = element.name();
                    if is_skipped_tag(name) {
                        continue;
                    }
                    match name {
                        "br" => self.push("\n"),
                        "td" | "th" => {
                            self.process(node.children(), in_pre);
                            self.push("\t");
                        }
                        _ => {
                            // Block elements are surrounded by newlines, except at the start.
                            let block = is_block_tag(name);
                            if block && self.last.is_some_and(|last| last != '\n') {
                                self.push("\n");
                            }
                            self.process(node.children(), in_pre || name == "pre");
                            if block && self.last != Some('\n') {
                                self.push("\n");
                            }
                        }
                    }
                }
                Node::Comment(_) => {}
                // Doctypes and processing instructions have no text; documents and fragments
                // have no other nodes here.
                _ => self.process(node.children(), in_pre),
            }
        }
    }
}

/// The text of an HTML page, close to what selecting all and copying it in a browser gives
/// (`htmlToText`). Blocks, line breaks and table cells are kept apart by newlines and tabs, so
/// that distinct parts of the text do not merge (a phone number with the next word, say).
///
/// Only the `<body>` is converted, if the page has one.
pub fn html_to_text(html: &str) -> String {
    if html.is_empty() {
        return String::new();
    }
    Document::parse(html).to_text()
}

impl Document {
    /// The text of the document, as [`html_to_text`] gives it.
    pub fn to_text(&self) -> String {
        let mut builder = TextBuilder { text: String::new(), last: None, xml: self.origin == Origin::Xml };
        let tree = &self.inner().tree;
        let bodies: Vec<NodeRef<'_, Node>> = match self.origin {
            Origin::Html { body_tag: false } | Origin::Fragment => Vec::new(),
            Origin::Html { body_tag: true } | Origin::Xml => tree
                .root()
                .descendants()
                .filter(|node| node.value().as_element().is_some_and(|element| element.name() == "body"))
                .collect(),
        };
        if bodies.is_empty() {
            builder.process(tree.root().children(), false);
        } else {
            builder.process(bodies.into_iter(), false);
        }
        js::trim(&builder.text).to_owned()
    }
}

// ---------------------------------------------------------------------------------------------
// parseOpenGraph
// ---------------------------------------------------------------------------------------------

/// An Open Graph property to read (`OpenGraphProperty`): the `<meta property>` name, the key
/// it is returned under, and the properties that refine it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenGraphProperty {
    pub name: String,
    pub output_name: String,
    pub children: Vec<OpenGraphProperty>,
}

impl OpenGraphProperty {
    pub fn new(name: impl Into<String>, output_name: impl Into<String>) -> Self {
        OpenGraphProperty { name: name.into(), output_name: output_name.into(), children: Vec::new() }
    }

    pub fn with_children(mut self, children: Vec<OpenGraphProperty>) -> Self {
        self.children = children;
        self
    }
}

/// `(name, output name, children)` of the properties Crawlee for JS reads.
struct PropertySpec(&'static str, &'static str, &'static [PropertySpec]);

const fn leaf(name: &'static str, output: &'static str) -> PropertySpec {
    PropertySpec(name, output, &[])
}

const OPEN_GRAPH_PROPERTIES: &[PropertySpec] = &[
    leaf("og:title", "title"),
    leaf("og:type", "type"),
    PropertySpec(
        "og:image",
        "image",
        &[
            leaf("og:image:url", "url"),
            leaf("og:image:secure_url", "secureUrl"),
            leaf("og:image:type", "type"),
            leaf("og:image:width", "width"),
            leaf("og:image:height", "height"),
            leaf("og:image:alt", "alt"),
        ],
    ),
    leaf("og:url", "url"),
    PropertySpec(
        "og:audio",
        "audio",
        &[leaf("og:audio:url", "url"), leaf("og:audio:secure_url", "secureUrl"), leaf("og:audio:type", "type")],
    ),
    leaf("og:description", "description"),
    leaf("og:determiner", "determiner"),
    PropertySpec("og:locale", "locale", &[leaf("og:locale:alternate", "alternate")]),
    leaf("og:site_name", "siteName"),
    PropertySpec(
        "og:video",
        "video",
        &[
            leaf("og:video:url", "url"),
            leaf("og:video:secure_url", "secureUrl"),
            leaf("og:video:type", "type"),
            leaf("og:video:width", "width"),
            leaf("og:video:height", "height"),
            leaf("og:video:alt", "alt"),
        ],
    ),
    // Not every Open Graph property starts with "og", in particular the ones extending `og:type`.
    PropertySpec(
        "video",
        "videoInfo",
        &[
            PropertySpec("video:actor", "actor", &[leaf("video:actor:role", "role")]),
            leaf("video:director", "director"),
            leaf("video:writer", "writer"),
            leaf("video:duration", "duration"),
            leaf("video:release_date", "releaseDate"),
            leaf("video:tag", "tag"),
            leaf("video:series", "series"),
        ],
    ),
    PropertySpec(
        "music",
        "musicInfo",
        &[
            leaf("music:duration", "duration"),
            PropertySpec(
                "music:album",
                "album",
                &[leaf("music:album:disc", "disc"), leaf("music:album:track", "track")],
            ),
            leaf("music:musician", "musician"),
            PropertySpec("music:song", "song", &[leaf("music:song:disc", "disc"), leaf("music:song:track", "track")]),
            leaf("music:release_date", "releaseDate"),
            leaf("music:creator", "creator"),
        ],
    ),
    PropertySpec(
        "article",
        "articleInfo",
        &[
            leaf("article:published_time", "publishedTime"),
            leaf("article:modified_time", "modifiedTime"),
            leaf("article:expiration_time", "expirationTime"),
            leaf("article:author", "author"),
            leaf("article:section", "section"),
            leaf("article:tag", "tag"),
        ],
    ),
    PropertySpec(
        "book",
        "bookInfo",
        &[
            leaf("book:author", "author"),
            leaf("book:isbn", "isbn"),
            leaf("book:release_date", "releaseDate"),
            leaf("book:tag", "tag"),
        ],
    ),
    PropertySpec(
        "profile",
        "profileInfo",
        &[
            leaf("profile:first_name", "firstName"),
            leaf("profile:last_name", "lastName"),
            leaf("profile:username", "username"),
            leaf("profile:gender", "gender"),
        ],
    ),
];

fn to_property(PropertySpec(name, output_name, children): &PropertySpec) -> OpenGraphProperty {
    OpenGraphProperty {
        name: (*name).to_owned(),
        output_name: (*output_name).to_owned(),
        children: children.iter().map(to_property).collect(),
    }
}

/// The properties [`parse_open_graph`] reads.
pub fn open_graph_properties() -> Vec<OpenGraphProperty> {
    OPEN_GRAPH_PROPERTIES.iter().map(to_property).collect()
}

/// Whether JavaScript's `optionalSpread` keeps `value`: anything with at least one value, so
/// neither a missing value nor an empty string, array or object.
fn is_present(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
        Value::Bool(_) | Value::Number(_) => false,
    }
}

fn insert_present(map: &mut Map<String, Value>, key: &str, value: Value) {
    if is_present(&value) {
        map.insert(key.to_owned(), value);
    }
}

fn parse_property(document: &Document, property: &OpenGraphProperty) -> Value {
    // A property may repeat, as `video:actor` does: then all values are returned.
    let selector = format!("meta[property=\"{}\"]", property.name.replace('\\', "\\\\").replace('"', "\\\""));
    let values: Vec<Value> = match document.select(&selector) {
        Ok(selection) => selection.iter().map(|meta| meta.attr("content").map_or(Value::Null, Value::from)).collect(),
        Err(_) => Vec::new(),
    };
    let content =
        if values.len() <= 1 { values.into_iter().next().unwrap_or(Value::Null) } else { Value::Array(values) };
    if property.children.is_empty() {
        return content;
    }
    // The property's own value is `{outputName}Value`, so that `videoInfo.actor.actor` is not
    // the actor's name.
    let mut object = Map::new();
    insert_present(&mut object, &format!("{}Value", property.output_name), content);
    for child in &property.children {
        let parsed = parse_property(document, child);
        insert_present(&mut object, &child.output_name, parsed);
    }
    Value::Object(object)
}

/// The Open Graph properties of a page (`parseOpenGraph`), keyed by their output names: a
/// string, or an array when the property repeats, and an object for the properties with
/// children.
pub fn parse_open_graph(document: &Document) -> Map<String, Value> {
    parse_open_graph_with(document, &[])
}

/// [`parse_open_graph`], reading `additional_properties` too (before the built-in ones).
pub fn parse_open_graph_with(document: &Document, additional_properties: &[OpenGraphProperty]) -> Map<String, Value> {
    let mut result = Map::new();
    for property in additional_properties.iter().cloned().chain(open_graph_properties()) {
        let parsed = parse_property(document, &property);
        insert_present(&mut result, &property.output_name, parsed);
    }
    result
}

// ---------------------------------------------------------------------------------------------
// extractMicrodata
// ---------------------------------------------------------------------------------------------

/// A schema.org item of a page (`MicrodataItem`).
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct MicrodataItem {
    /// The tokens of the item's `itemtype`.
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub item_type: Option<Vec<String>>,
    /// The item's `itemid`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// The values by `itemprop` name.
    pub properties: IndexMap<String, MicrodataProperty>,
}

/// The value of a microdata property: text or a nested item.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub enum MicrodataValue {
    Text(String),
    Item(MicrodataItem),
}

/// A property's value, or its values where it repeats.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub enum MicrodataProperty {
    One(MicrodataValue),
    Many(Vec<MicrodataValue>),
}

struct Microdata<'a> {
    document: &'a Document,
    /// Built on the first `itemref`, which most pages never have.
    ids: Option<HashMap<&'a str, NodeId>>,
    tree_order: Option<HashMap<NodeId, usize>>,
}

fn element_of<'a>(node: NodeRef<'a, Node>) -> Option<&'a scraper::node::Element> {
    node.value().as_element()
}

fn has_attr(node: NodeRef<'_, Node>, name: &str) -> bool {
    element_of(node).is_some_and(|element| element.attr(name).is_some())
}

fn attr<'a>(node: NodeRef<'a, Node>, name: &str) -> Option<&'a str> {
    element_of(node).and_then(|element| element.attr(name))
}

/// `<template>` content is an inert fragment, not part of the document.
fn is_inside_template(node: NodeRef<'_, Node>) -> bool {
    node.ancestors().any(|ancestor| element_of(ancestor).is_some_and(|e| e.name().eq_ignore_ascii_case("template")))
}

/// The space-separated tokens of `itemtype`, `itemprop` or `itemref`, each once.
fn unique_tokens(value: Option<&str>) -> Vec<String> {
    let mut tokens: Vec<String> = Vec::new();
    for token in value.unwrap_or_default().split(js::is_whitespace).filter(|token| !token.is_empty()) {
        if !tokens.iter().any(|seen| seen == token) {
            tokens.push(token.to_owned());
        }
    }
    tokens
}

fn collapsed_text(node: NodeRef<'_, Node>) -> String {
    let text: String = node.descendants().filter_map(|node| node.value().as_text().map(|text| &**text)).collect();
    js::trim(&js::collapse_whitespace(&text)).to_owned()
}

impl<'a> Microdata<'a> {
    fn parse_item(&mut self, node: NodeRef<'a, Node>, ancestors: &mut HashSet<NodeId>) -> MicrodataItem {
        let mut item = MicrodataItem::default();
        let item_type = unique_tokens(attr(node, "itemtype"));
        if !item_type.is_empty() {
            item.item_type = Some(item_type);
        }
        if let Some(id) = attr(node, "itemid").filter(|id| !id.is_empty()) {
            item.id = Some(js::trim(id).to_owned());
        }
        ancestors.insert(node.id());
        for property in self.property_elements(node) {
            let value = self.property_value(property, ancestors);
            for name in unique_tokens(attr(property, "itemprop")) {
                add_property(&mut item.properties, name, value.clone());
            }
        }
        ancestors.remove(&node.id());
        item
    }

    fn property_elements(&mut self, scope: NodeRef<'a, Node>) -> Vec<NodeRef<'a, Node>> {
        let mut elements = Vec::new();
        // Each element counts once, also when an `itemref` points into the item's own subtree.
        let mut visited = HashSet::new();
        collect_properties(scope.children(), &mut elements, &mut visited);
        let own = elements.len();
        for id in unique_tokens(attr(scope, "itemref")) {
            let referenced = self.ids().get(id.as_str()).copied();
            if let Some(node) = referenced.and_then(|id| self.document.inner().tree.get(id)) {
                collect_properties(std::iter::once(node), &mut elements, &mut visited);
            }
        }
        // The properties are in tree order, also those referenced from elsewhere.
        if elements.len() > own {
            let order = self.tree_order();
            elements.sort_by_key(|node| order.get(&node.id()).copied().unwrap_or(usize::MAX));
        }
        elements
    }

    fn ids(&mut self) -> &HashMap<&'a str, NodeId> {
        let document = self.document;
        self.ids.get_or_insert_with(|| {
            let mut ids = HashMap::new();
            for node in document.inner().tree.root().descendants() {
                // The first of duplicate ids wins, as with `getElementById`.
                if let Some(id) = attr(node, "id")
                    && !ids.contains_key(id)
                    && !is_inside_template(node)
                {
                    ids.insert(id, node.id());
                }
            }
            ids
        })
    }

    fn tree_order(&mut self) -> &HashMap<NodeId, usize> {
        let document = self.document;
        self.tree_order.get_or_insert_with(|| {
            document
                .inner()
                .tree
                .root()
                .descendants()
                .filter(|node| node.value().is_element())
                .enumerate()
                .map(|(index, node)| (node.id(), index))
                .collect()
        })
    }

    fn property_value(&mut self, node: NodeRef<'a, Node>, ancestors: &mut HashSet<NodeId>) -> MicrodataValue {
        if has_attr(node, "itemscope") {
            // An `itemref` back to an enclosing item is an error of the page.
            return MicrodataValue::Item(if ancestors.contains(&node.id()) {
                MicrodataItem::default()
            } else {
                self.parse_item(node, ancestors)
            });
        }
        let value = |name| attr(node, name).unwrap_or_default().to_owned();
        let name = element_of(node).map(|element| element.name().to_ascii_lowercase()).unwrap_or_default();
        MicrodataValue::Text(match name.as_str() {
            "meta" => value("content"),
            "audio" | "embed" | "iframe" | "img" | "source" | "track" | "video" => value("src"),
            "a" | "area" | "link" => value("href"),
            "object" => value("data"),
            "data" | "meter" => value("value"),
            "time" => attr(node, "datetime").map_or_else(|| collapsed_text(node), str::to_owned),
            _ => collapsed_text(node),
        })
    }
}

fn collect_properties<'a>(
    nodes: impl Iterator<Item = NodeRef<'a, Node>>,
    elements: &mut Vec<NodeRef<'a, Node>>,
    visited: &mut HashSet<NodeId>,
) {
    for node in nodes {
        let Some(element) = element_of(node) else { continue };
        if !visited.insert(node.id()) {
            continue;
        }
        if element.attr("itemprop").is_some() {
            elements.push(node);
        }
        // A nested item owns what is below it.
        if element.attr("itemscope").is_none() && !element.name().eq_ignore_ascii_case("template") {
            collect_properties(node.children(), elements, visited);
        }
    }
}

fn add_property(properties: &mut IndexMap<String, MicrodataProperty>, name: String, value: MicrodataValue) {
    match properties.get_mut(&name) {
        None => {
            properties.insert(name, MicrodataProperty::One(value));
        }
        Some(MicrodataProperty::Many(values)) => values.push(value),
        Some(existing @ MicrodataProperty::One(_)) => {
            let MicrodataProperty::One(first) = std::mem::replace(existing, MicrodataProperty::Many(Vec::new())) else {
                unreachable!()
            };
            *existing = MicrodataProperty::Many(vec![first, value]);
        }
    }
}

/// The schema.org items of a page (`extractMicrodata`), following the
/// [microdata processing model](https://html.spec.whatwg.org/multipage/microdata.html#microdata):
/// the top-level items, with the nested ones as property values. Text values are trimmed and
/// their whitespace collapsed; URLs are returned as written.
pub fn extract_microdata(document: &Document) -> Vec<MicrodataItem> {
    let mut microdata = Microdata { document, ids: None, tree_order: None };
    let tops: Vec<NodeRef<'_, Node>> = document
        .inner()
        .tree
        .root()
        .descendants()
        .filter(|node| has_attr(*node, "itemscope") && !has_attr(*node, "itemprop") && !is_inside_template(*node))
        .collect();
    tops.into_iter().map(|node| microdata.parse_item(node, &mut HashSet::new())).collect()
}

// ---------------------------------------------------------------------------------------------
// parseHandlesFromHtml
// ---------------------------------------------------------------------------------------------

/// The contacts and social profiles on a page (`SocialHandles`), each list sorted and without
/// duplicates.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SocialHandles {
    pub emails: Vec<String>,
    /// From `tel:` links and the like.
    pub phones: Vec<String>,
    /// Found in the page's text, so possibly something else.
    pub phones_uncertain: Vec<String>,
    pub linked_ins: Vec<String>,
    pub twitters: Vec<String>,
    pub instagrams: Vec<String>,
    pub facebooks: Vec<String>,
    pub youtubes: Vec<String>,
    pub tiktoks: Vec<String>,
    pub pinterests: Vec<String>,
    pub discords: Vec<String>,
}

/// What [`parse_handles_from_html_with_data`] gives besides the handles (the `data` argument of
/// `parseHandlesFromHtml`): the parsed page and its text, to reuse.
pub struct ParsedHandles {
    pub handles: SocialHandles,
    /// The page, parsed as HTML.
    pub document: Document,
    pub text: String,
}

/// The emails, phone numbers and social profiles on an HTML page (`parseHandlesFromHtml`).
///
/// Emails come from `mailto:` links and from each text of the page separately (so that the
/// texts of neighboring elements do not merge into an address), phone numbers from `tel:` links,
/// and the uncertain ones from the page's text. Profiles are matched in the raw HTML, as their
/// base URL: `https://www.linkedin.com/in/someone/details/` gives
/// `https://www.linkedin.com/in/someone/`.
pub fn parse_handles_from_html(html: &str) -> SocialHandles {
    parse_handles_from_html_with_data(html).handles
}

/// [`parse_handles_from_html`], also returning the parsed page and its text.
pub fn parse_handles_from_html_with_data(html: &str) -> ParsedHandles {
    // Crawlee for JS parses the page in XML mode here, so an unclosed `<br>` swallows the text
    // after it and uppercase tags are missed: see "Probable JS bugs".
    let document = Document::parse(html);
    let text = document.to_text();

    let tree = &document.inner().tree;
    let texts: Vec<String> = tree
        .root()
        .descendants()
        .filter(|node| node.parent().is_some_and(|parent| parent.value().is_element()))
        .filter_map(|node| node.value().as_text().map(|text| js::trim(text).to_owned()))
        .collect();
    let link_urls: Vec<String> = document
        .select("a[href]")
        .map(|links| links.iter().filter_map(|link| link.attr("href")).map(str::to_owned).collect())
        .unwrap_or_default();

    let mut emails = social::emails_from_urls(&link_urls);
    emails.extend(texts.iter().flat_map(|text| social::emails_from_text(text)));
    let found = |regex: &fancy_regex::Regex| social::find_all(regex, html);
    let mut handles = SocialHandles {
        emails,
        phones: social::phones_from_urls(&link_urls),
        phones_uncertain: social::phones_from_text(&text),
        linked_ins: found(&social::LINKEDIN_REGEX_GLOBAL),
        twitters: found(&social::TWITTER_REGEX_GLOBAL),
        instagrams: found(&social::INSTAGRAM_REGEX_GLOBAL),
        facebooks: found(&social::FACEBOOK_REGEX_GLOBAL),
        youtubes: found(&social::YOUTUBE_REGEX_GLOBAL),
        tiktoks: found(&social::TIKTOK_REGEX_GLOBAL),
        pinterests: found(&social::PINTEREST_REGEX_GLOBAL),
        discords: found(&social::DISCORD_REGEX_GLOBAL),
    };
    for list in [
        &mut handles.emails,
        &mut handles.phones,
        &mut handles.phones_uncertain,
        &mut handles.linked_ins,
        &mut handles.twitters,
        &mut handles.instagrams,
        &mut handles.facebooks,
        &mut handles.youtubes,
        &mut handles.tiktoks,
        &mut handles.pinterests,
        &mut handles.discords,
    ] {
        list.sort_by(|a, b| js::compare_utf16(a, b));
        list.dedup();
    }
    ParsedHandles { handles, document, text }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn additional_open_graph_properties_come_first_and_may_override() {
        let document = Document::parse(
            r#"<meta property="twitter:card" content="summary"><meta property="og:title" content="T">"#,
        );
        let additional =
            [OpenGraphProperty::new("twitter:card", "twitterCard"), OpenGraphProperty::new("og:description", "title")];
        let parsed = parse_open_graph_with(&document, &additional);
        assert_eq!(parsed.keys().collect::<Vec<_>>(), ["twitterCard", "title"]);
        assert_eq!(parsed["twitterCard"], "summary");
        assert_eq!(parsed["title"], "T");
    }

    #[test]
    fn xml_documents_keep_their_tag_case_and_strip_the_newline_after_pre() {
        let document = Document::parse_xml("<root><body><pre>\n  x</pre><BR/>y</body></root>");
        assert_eq!(document.to_text(), "x\ny");
    }
}
