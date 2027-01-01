//! Sitemap parsing (`urlset` and `sitemapindex` XML, plain-text lists, gzip), ported from the
//! `SitemapXmlParser` and `SitemapTxtParser` of Crawlee for JS. Fetching lives in `crawlee-basic`.

use std::cell::RefCell;
use std::io::{BufRead, BufReader, Read};
use std::rc::Rc;

use chrono::{DateTime, Utc};
use quick_xml::escape::resolve_predefined_entity;
use quick_xml::events::Event;
use url::Url;

use crate::entities::decode_attribute_value;
use crate::js::number;

/// How often a page changes, as a sitemap declares it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeFreq {
    Always,
    Hourly,
    Daily,
    Weekly,
    Monthly,
    Yearly,
    Never,
}

impl ChangeFreq {
    fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "always" => ChangeFreq::Always,
            "hourly" => ChangeFreq::Hourly,
            "daily" => ChangeFreq::Daily,
            "weekly" => ChangeFreq::Weekly,
            "monthly" => ChangeFreq::Monthly,
            "yearly" => ChangeFreq::Yearly,
            "never" => ChangeFreq::Never,
            _ => return None,
        })
    }

    pub fn as_str(self) -> &'static str {
        match self {
            ChangeFreq::Always => "always",
            ChangeFreq::Hourly => "hourly",
            ChangeFreq::Daily => "daily",
            ChangeFreq::Weekly => "weekly",
            ChangeFreq::Monthly => "monthly",
            ChangeFreq::Yearly => "yearly",
            ChangeFreq::Never => "never",
        }
    }
}

/// A `<url>` entry of a sitemap (or a line of a text sitemap).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SitemapUrl {
    pub loc: String,
    pub lastmod: Option<DateTime<Utc>>,
    pub changefreq: Option<ChangeFreq>,
    /// `None` when the value is not a number.
    pub priority: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SitemapItem {
    /// A page.
    Url(SitemapUrl),
    /// A nested sitemap, from a `sitemapindex`.
    Sitemap(String),
}

#[derive(Debug, thiserror::Error)]
pub enum SitemapError {
    /// The XML is malformed. The entries read before the error are kept, as Crawlee for JS
    /// yields them before it stops reading the sitemap.
    #[error("malformed sitemap XML: {message}")]
    Xml { message: String, items_read: Vec<SitemapItem> },
    /// The gzip data is corrupt or cut off. The entries in what was decompressed before the
    /// error are kept, as Crawlee for JS streams the body through gunzip into the parser.
    #[error("failed to decompress the sitemap: {message}")]
    Gzip { message: String, items_read: Vec<SitemapItem> },
    #[error("unsupported sitemap content type (contentType = {content_type}, url = {url})")]
    UnsupportedContentType { content_type: String, url: String },
    /// Reading the body failed (the connection broke, or the timeout passed). The entries read
    /// before are kept.
    #[error("failed to read the sitemap: {message}")]
    Read { message: String, items_read: Vec<SitemapItem> },
}

impl SitemapError {
    /// Fills in the entries read before the error, for the collecting functions.
    fn with_items_read(self, items: Vec<SitemapItem>) -> Self {
        match self {
            SitemapError::Xml { message, .. } => SitemapError::Xml { message, items_read: items },
            SitemapError::Gzip { message, .. } => SitemapError::Gzip { message, items_read: items },
            SitemapError::Read { message, .. } => SitemapError::Read { message, items_read: items },
            other => other,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Root {
    UrlSet,
    SitemapIndex,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Field {
    Loc,
    Lastmod,
    Priority,
    Changefreq,
}

fn field_of(name: &[u8]) -> Option<Field> {
    Some(match name {
        b"loc" => Field::Loc,
        b"lastmod" => Field::Lastmod,
        b"priority" => Field::Priority,
        b"changefreq" => Field::Changefreq,
        _ => return None,
    })
}

/// Namespaces of the sitemap protocol, Google's legacy ones included.
const SITEMAP_NAMESPACES: [&str; 4] = [
    "http://www.sitemaps.org/schemas/sitemap/0.9",
    "https://www.sitemaps.org/schemas/sitemap/0.9",
    "http://www.google.com/schemas/sitemap/0.9",
    "http://www.google.com/schemas/sitemap/0.84",
];

/// The text of a character reference that XML itself does not define: a named one of HTML, which
/// sax (the parser of Crawlee for JS) knows too, or one written in upper case (`&#X41;`, `&NBSP;`).
fn resolve_html_reference(name: &str) -> Option<String> {
    let lower = name.to_ascii_lowercase();
    if let Some(hex) = lower.strip_prefix("#x") {
        return u32::from_str_radix(hex, 16).ok().and_then(char::from_u32).map(String::from);
    }
    [name, &lower].into_iter().find_map(|name| {
        let reference = format!("&{name};");
        let decoded = decode_attribute_value(&reference);
        (!decoded.ends_with(';')).then(|| decoded.into_owned())
    })
}

struct XmlState {
    /// Prefixes bound to a sitemap namespace, such as `ns0` in `<ns0:urlset xmlns:ns0="...">`.
    sitemap_prefixes: Vec<String>,
    root: Option<Root>,
    field: Option<Field>,
    /// The text of the current field, which can come in several pieces (CDATA sections, comments
    /// and other elements split it).
    text: String,
    url: SitemapUrl,
    items: Vec<SitemapItem>,
}

impl XmlState {
    /// Sets the current field to its text, once its element closes. An empty one sets nothing.
    fn close_field(&mut self) {
        let text = std::mem::take(&mut self.text);
        let Some(field) = self.field.take() else { return };
        let trimmed = crate::js::trim(&text);
        if trimmed.is_empty() {
            return;
        }
        match field {
            Field::Loc => match self.root {
                Some(Root::SitemapIndex) => self.items.push(SitemapItem::Sitemap(trimmed.to_owned())),
                Some(Root::UrlSet) => self.url.loc = trimmed.to_owned(),
                None => {}
            },
            Field::Lastmod => {
                if let Some(lastmod) = crate::js::parse_date(trimmed) {
                    self.url.lastmod = Some(lastmod);
                }
            }
            Field::Priority => self.url.priority = number(trimmed).filter(|n| !n.is_nan()),
            Field::Changefreq => {
                if let Some(changefreq) = ChangeFreq::parse(trimmed) {
                    self.url.changefreq = Some(changefreq);
                }
            }
        }
    }

    /// Collects text inside of a field.
    fn push_text(&mut self, text: &str) {
        if self.field.is_some() {
            self.text.push_str(text);
        }
    }

    /// Remembers the prefixes the tag binds to a sitemap namespace.
    fn bind_prefixes(&mut self, tag: &quick_xml::events::BytesStart<'_>) {
        for attribute in tag.attributes().flatten() {
            if let Some(prefix) = attribute.key.as_ref().strip_prefix("xmlns:")
                && SITEMAP_NAMESPACES.contains(&crate::js::trim(&decode_attribute_value(&attribute.value)))
                && !self.sitemap_prefixes.iter().any(|known| known == prefix)
            {
                self.sitemap_prefixes.push(prefix.to_owned());
            }
        }
    }

    /// The local name of a sitemap element, or `None` for an element of another namespace (such
    /// as `image:loc`). Elements without a prefix are sitemap elements.
    fn sitemap_name<'a>(&self, qualified: &'a str) -> Option<&'a str> {
        match qualified.split_once(':') {
            None => Some(qualified),
            Some((prefix, name)) => self.sitemap_prefixes.iter().any(|known| known == prefix).then_some(name),
        }
    }

    fn open(&mut self, tag: &quick_xml::events::BytesStart<'_>) {
        self.bind_prefixes(tag);
        let qualified = tag.name();
        let Some(name) = self.sitemap_name(qualified.as_ref()).map(str::as_bytes) else { return };
        if self.root.is_some()
            && let Some(field) = field_of(name)
        {
            self.field = Some(field);
            self.text.clear();
        }
        match name {
            b"urlset" => self.root = Some(Root::UrlSet),
            b"sitemapindex" => self.root = Some(Root::SitemapIndex),
            _ => {}
        }
    }

    fn close(&mut self, qualified: &str) {
        let Some(name) = self.sitemap_name(qualified).map(str::as_bytes) else { return };
        if field_of(name).is_some() {
            self.close_field();
        }
        if name == b"url" {
            let url = std::mem::take(&mut self.url);
            if !url.loc.is_empty() {
                self.items.push(SitemapItem::Url(url));
            }
        }
    }
}

/// Parses a `urlset` (pages) or `sitemapindex` (nested sitemaps) document. On malformed XML,
/// the error holds the entries read before it. A prefixed element is
/// read when an `xmlns:` attribute binds its prefix to a sitemap namespace (`<ns0:loc>`), and
/// ignored otherwise (`<image:loc>`), as in JS.
pub fn parse_sitemap_xml(content: &str) -> Result<Vec<SitemapItem>, SitemapError> {
    collect(|emit| read_sitemap_xml(content.as_bytes(), emit))
}

/// Runs a streaming parse, collecting what it emits; an error holds the entries read before it.
fn collect(
    parse: impl FnOnce(&mut dyn FnMut(SitemapItem) -> bool) -> Result<(), SitemapError>,
) -> Result<Vec<SitemapItem>, SitemapError> {
    let mut items = Vec::new();
    match parse(&mut |item| {
        items.push(item);
        true
    }) {
        Ok(()) => Ok(items),
        Err(err) => Err(err.with_items_read(items)),
    }
}

/// [`parse_sitemap_xml`] as the XML is read: each entry is passed to `emit` once it is complete,
/// and reading stops when `emit` returns `false`. The errors hold no entries: they were emitted.
fn read_sitemap_xml(reader: impl BufRead, emit: &mut dyn FnMut(SitemapItem) -> bool) -> Result<(), SitemapError> {
    let mut reader = quick_xml::Reader::from_reader(reader);
    let mut state = XmlState {
        sitemap_prefixes: Vec::new(),
        root: None,
        field: None,
        text: String::new(),
        url: SitemapUrl::default(),
        items: Vec::new(),
    };
    let xml_error = |message: String| SitemapError::Xml { message, items_read: Vec::new() };
    let mut buf = Vec::new();
    loop {
        buf.clear();
        let event = reader.read_event_into(&mut buf).map_err(|err| match err {
            quick_xml::Error::Io(err) => SitemapError::Read { message: err.to_string(), items_read: Vec::new() },
            err => xml_error(err.to_string()),
        })?;
        match event {
            Event::Start(tag) => state.open(&tag),
            Event::Empty(tag) => {
                state.open(&tag);
                state.close(tag.name().as_ref());
            }
            Event::End(tag) => state.close(tag.name().as_ref()),
            Event::Text(text) => state.push_text(&text.xml10_content()),
            Event::CData(data) => state.push_text(&data.xml10_content()),
            Event::GeneralRef(reference) => {
                if let Ok(Some(c)) = reference.resolve_char_ref() {
                    state.push_text(c.encode_utf8(&mut [0; 4]));
                } else {
                    let name = reference.xml10_content();
                    match resolve_predefined_entity(&name) {
                        Some(resolved) => state.push_text(resolved),
                        None => match resolve_html_reference(&name) {
                            Some(resolved) => state.push_text(&resolved),
                            None => return Err(xml_error(format!("unknown entity &{name};"))),
                        },
                    }
                }
            }
            Event::Eof => break,
            _ => {}
        }
        for item in state.items.drain(..) {
            if !emit(item) {
                return Ok(());
            }
        }
    }
    Ok(())
}

/// One URL per line; blank lines are skipped.
pub fn parse_sitemap_txt(content: &str) -> Vec<SitemapItem> {
    collect(|emit| read_sitemap_txt(content.as_bytes(), emit)).unwrap_or_default()
}

/// [`parse_sitemap_txt`] as the lines are read.
fn read_sitemap_txt(mut reader: impl BufRead, emit: &mut dyn FnMut(SitemapItem) -> bool) -> Result<(), SitemapError> {
    let mut line = Vec::new();
    loop {
        line.clear();
        let read = reader
            .read_until(b'\n', &mut line)
            .map_err(|err| SitemapError::Read { message: err.to_string(), items_read: Vec::new() })?;
        if read == 0 {
            return Ok(());
        }
        let text = String::from_utf8_lossy(&line);
        // JS's `trim`, which strips a byte-order mark too.
        let loc = crate::js::trim(&text);
        if !loc.is_empty() && !emit(SitemapItem::Url(SitemapUrl { loc: loc.to_owned(), ..SitemapUrl::default() })) {
            return Ok(());
        }
    }
}

fn mime_essence(content_type: &str) -> String {
    content_type.split(';').next().unwrap_or_default().trim().to_ascii_lowercase()
}

fn is_xml_mime(essence: &str) -> bool {
    essence == "text/xml" || essence == "application/xml" || essence.ends_with("+xml")
}

/// How many bytes [`sitemap_format`] looks at: a byte order mark and `<?xml `.
pub const SITEMAP_SNIFF_LEN: usize = 9;

/// Which parser reads a sitemap, and whether it is gzipped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SitemapFormat {
    pub gzip: bool,
    pub xml: bool,
}

/// Picks the parser of a fetched sitemap like Crawlee for JS, from the first
/// [`SITEMAP_SNIFF_LEN`] bytes of its body (or all of a shorter one):
/// - **Content type.** It is sniffed from the bytes when they are recognizable: gzip, or XML
///   starting with `<?xml`. Otherwise the header's type is used.
/// - **Gzip.** A gzipped body is decompressed, and a `.gz` suffix is dropped from the URL.
/// - **Parser.** The XML or text parser is chosen by the content type, or else by the URL's
///   `.xml` or `.txt` extension. A gzipped body with neither is read as XML.
///
/// `url` is updated when the `.gz` suffix is dropped.
pub fn sitemap_format(
    prefix: &[u8],
    header_content_type: Option<&str>,
    url: &mut Url,
) -> Result<SitemapFormat, SitemapError> {
    let gzip = prefix.starts_with(&[0x1f, 0x8b, 0x08]);
    let sniffed_xml = prefix.strip_prefix(b"\xef\xbb\xbf").unwrap_or(prefix).starts_with(b"<?xml ");
    let content_type = if gzip {
        Some("application/gzip".to_owned())
    } else if sniffed_xml {
        Some("application/xml".to_owned())
    } else {
        header_content_type.map(str::to_owned)
    };
    if gzip && let Some(stripped) = url.path().strip_suffix(".gz").map(str::to_owned) {
        url.set_path(&stripped);
    }
    let essence = content_type.as_deref().map(mime_essence).unwrap_or_default();
    let xml = if is_xml_mime(&essence) || url.path().ends_with(".xml") {
        true
    } else if essence == "text/plain" || url.path().ends_with(".txt") {
        false
    } else if essence == "application/gzip" {
        // A name like `sitemap.gz` says nothing about what was compressed. Sitemaps are XML unless named otherwise.
        true
    } else {
        return Err(SitemapError::UnsupportedContentType {
            content_type: content_type.unwrap_or_default(),
            url: url.to_string(),
        });
    };
    Ok(SitemapFormat { gzip, xml })
}

/// Reads a sitemap body of `format` as it arrives, as JS pipes it through gunzip into its
/// parser: each entry is passed to `emit` once it is complete, and reading stops when `emit`
/// returns `false`. Bytes that are not UTF-8 are replaced. On an error, the entries before it
/// were emitted already, and the error holds none.
pub fn read_sitemap(
    body: impl Read,
    format: SitemapFormat,
    emit: &mut dyn FnMut(SitemapItem) -> bool,
) -> Result<(), SitemapError> {
    if !format.gzip {
        return read_decoded(BufReader::new(LossyUtf8::new(body)), format.xml, emit);
    }
    // Errors of the gzip data end its stream, and are reported as such once the parser stops.
    let gzip_error = Rc::new(RefCell::new(None));
    let gunzipped = GzipErrorTrap { inner: flate2::read::MultiGzDecoder::new(body), error: gzip_error.clone() };
    let parsed = read_decoded(BufReader::new(LossyUtf8::new(gunzipped)), format.xml, emit);
    match gzip_error.take() {
        Some(message) => Err(SitemapError::Gzip { message, items_read: Vec::new() }),
        None => parsed,
    }
}

fn read_decoded(
    reader: impl BufRead,
    xml: bool,
    emit: &mut dyn FnMut(SitemapItem) -> bool,
) -> Result<(), SitemapError> {
    if xml { read_sitemap_xml(reader, emit) } else { read_sitemap_txt(reader, emit) }
}

/// Parses a whole fetched sitemap: [`sitemap_format`], then [`read_sitemap`]. On an error, the
/// entries before it are in the error.
pub fn decode_sitemap(
    body: &[u8],
    header_content_type: Option<&str>,
    url: &mut Url,
) -> Result<Vec<SitemapItem>, SitemapError> {
    let format = sitemap_format(&body[..body.len().min(SITEMAP_SNIFF_LEN)], header_content_type, url)?;
    collect(|emit| read_sitemap(body, format, emit))
}

/// Ends the stream at an error of the gzip data, and keeps the error.
struct GzipErrorTrap<R> {
    inner: R,
    error: Rc<RefCell<Option<String>>>,
}

impl<R: Read> Read for GzipErrorTrap<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.error.borrow().is_some() {
            return Ok(0);
        }
        match self.inner.read(buf) {
            Ok(read) => Ok(read),
            Err(err) => {
                *self.error.borrow_mut() = Some(err.to_string());
                Ok(0)
            }
        }
    }
}

/// Reads UTF-8, replacing what is not with U+FFFD (as `String::from_utf8_lossy`), across reads.
struct LossyUtf8<R> {
    inner: R,
    /// The start of a character cut off at the end of the last read.
    pending: Vec<u8>,
    out: Vec<u8>,
    out_pos: usize,
    done: bool,
}

impl<R: Read> LossyUtf8<R> {
    fn new(inner: R) -> Self {
        LossyUtf8 { inner, pending: Vec::new(), out: Vec::new(), out_pos: 0, done: false }
    }

    /// Decodes the next read of the inner reader into `out`.
    fn fill(&mut self) -> std::io::Result<()> {
        const REPLACEMENT: &[u8] = "\u{fffd}".as_bytes();
        let mut chunk = [0; 16 * 1024];
        let read = self.inner.read(&mut chunk)?;
        self.out.clear();
        self.out_pos = 0;
        let mut input = std::mem::take(&mut self.pending);
        if read == 0 {
            self.done = true;
            if !input.is_empty() {
                self.out.extend_from_slice(REPLACEMENT);
            }
            return Ok(());
        }
        input.extend_from_slice(&chunk[..read]);
        let mut rest = &input[..];
        loop {
            match std::str::from_utf8(rest) {
                Ok(text) => {
                    self.out.extend_from_slice(text.as_bytes());
                    return Ok(());
                }
                Err(err) => {
                    let valid = err.valid_up_to();
                    self.out.extend_from_slice(&rest[..valid]);
                    match err.error_len() {
                        Some(len) => {
                            self.out.extend_from_slice(REPLACEMENT);
                            rest = &rest[valid + len..];
                        }
                        None => {
                            self.pending = rest[valid..].to_vec();
                            return Ok(());
                        }
                    }
                }
            }
        }
    }
}

impl<R: Read> Read for LossyUtf8<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        while self.out_pos == self.out.len() {
            if self.done {
                return Ok(0);
            }
            self.fill()?;
        }
        let len = buf.len().min(self.out.len() - self.out_pos);
        buf[..len].copy_from_slice(&self.out[self.out_pos..self.out_pos + len]);
        self.out_pos += len;
        Ok(len)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use super::*;

    #[test]
    fn urlset_with_all_fields() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <url>
    <loc> https://example.com/a?x=1&amp;y=2 </loc>
    <lastmod>2024-05-01</lastmod>
    <changefreq>daily</changefreq>
    <priority>0.8</priority>
  </url>
  <url><loc><![CDATA[https://example.com/b]]></loc><changefreq>sometimes</changefreq></url>
  <url><lastmod>2024-01-01</lastmod></url>
</urlset>"#;
        let items = parse_sitemap_xml(xml).unwrap();
        assert_eq!(items.len(), 2, "an entry without loc is dropped");
        let SitemapItem::Url(first) = &items[0] else { panic!() };
        assert_eq!(first.loc, "https://example.com/a?x=1&y=2");
        assert_eq!(first.lastmod.unwrap().to_rfc3339(), "2024-05-01T00:00:00+00:00");
        assert_eq!(first.changefreq, Some(ChangeFreq::Daily));
        assert_eq!(first.priority, Some(0.8));
        assert_eq!(
            items[1],
            SitemapItem::Url(SitemapUrl { loc: "https://example.com/b".into(), ..Default::default() })
        );
    }

    #[test]
    fn cdata_surrounded_by_whitespace() {
        let xml = "<urlset><url><loc>\n  <![CDATA[https://example.com/a]]>\n</loc>\n\
<priority>\n<![CDATA[0.8]]>\n</priority></url></urlset>";
        let items = parse_sitemap_xml(xml).unwrap();
        assert_eq!(
            items,
            vec![SitemapItem::Url(SitemapUrl {
                loc: "https://example.com/a".into(),
                priority: Some(0.8),
                ..Default::default()
            })]
        );
        let index =
            "<sitemapindex><sitemap><loc>\n<![CDATA[https://example.com/s.xml]]>\n</loc></sitemap></sitemapindex>";
        assert_eq!(parse_sitemap_xml(index).unwrap(), vec![SitemapItem::Sitemap("https://example.com/s.xml".into())]);
    }

    /// crawlee#4434: a CDATA section or a comment inside a value does not split it.
    #[test]
    fn values_split_by_cdata_or_comments() {
        let xml = "<urlset>\
<url><loc><![CDATA[http://example.com/catalog?item=80]]>&amp;desc=turkey</loc></url>\
<url><loc>http://example.com/<!-- generated -->catalog?item=81</loc><priority>0.<![CDATA[5]]></priority></url>\
</urlset>";
        assert_eq!(
            parse_sitemap_xml(xml).unwrap(),
            vec![
                SitemapItem::Url(SitemapUrl {
                    loc: "http://example.com/catalog?item=80&desc=turkey".into(),
                    ..Default::default()
                }),
                SitemapItem::Url(SitemapUrl {
                    loc: "http://example.com/catalog?item=81".into(),
                    priority: Some(0.5),
                    ..Default::default()
                }),
            ]
        );
        let index = "<sitemapindex><sitemap><loc><![CDATA[http://example.com/]]>sitemap_child.xml</loc></sitemap>\
</sitemapindex>";
        assert_eq!(
            parse_sitemap_xml(index).unwrap(),
            vec![SitemapItem::Sitemap("http://example.com/sitemap_child.xml".into())]
        );
    }

    #[test]
    fn sitemap_index_and_text() {
        let xml = "<sitemapindex><sitemap><loc>https://example.com/s1.xml</loc></sitemap>\
                   <sitemap><loc>https://example.com/s2.xml.gz</loc></sitemap></sitemapindex>";
        assert_eq!(
            parse_sitemap_xml(xml).unwrap(),
            vec![
                SitemapItem::Sitemap("https://example.com/s1.xml".into()),
                SitemapItem::Sitemap("https://example.com/s2.xml.gz".into())
            ]
        );
        assert_eq!(parse_sitemap_txt("https://a.test/1\r\n\n  https://a.test/2  \n").len(), 2);
        // A byte-order mark is whitespace to JS's `trim`.
        assert_eq!(
            parse_sitemap_txt("\u{FEFF}https://a.test/1\n"),
            [SitemapItem::Url(SitemapUrl { loc: "https://a.test/1".into(), ..Default::default() })]
        );
        assert!(parse_sitemap_xml("<urlset><url><loc>x</url></urlset>").is_err());
        let Err(SitemapError::Xml { items_read, .. }) =
            parse_sitemap_xml("<urlset><url><loc>a</loc></url><url><loc>b</url></urlset>")
        else {
            panic!()
        };
        assert_eq!(items_read, vec![SitemapItem::Url(SitemapUrl { loc: "a".into(), ..Default::default() })]);
    }

    /// crawlee#4393: elements prefixed with a sitemap namespace, as Python's ElementTree writes them.
    #[test]
    fn elements_with_a_sitemap_namespace_prefix() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ns0:urlset xmlns:ns0="http://www.sitemaps.org/schemas/sitemap/0.9">
<ns0:url><ns0:loc>https://a.test/1</ns0:loc><ns0:lastmod>2004-11-23</ns0:lastmod>
<ns0:changefreq>daily</ns0:changefreq><ns0:priority>0.4</ns0:priority></ns0:url>
<ns0:url><ns0:loc>https://a.test/2</ns0:loc></ns0:url>
</ns0:urlset>"#;
        let items = parse_sitemap_xml(xml).unwrap();
        assert_eq!(items.len(), 2);
        let SitemapItem::Url(first) = &items[0] else { panic!() };
        assert_eq!(first.loc, "https://a.test/1");
        assert_eq!(first.lastmod.unwrap().to_rfc3339(), "2004-11-23T00:00:00+00:00");
        assert_eq!(first.changefreq, Some(ChangeFreq::Daily));
        assert_eq!(first.priority, Some(0.4));

        let index = r#"<sm:sitemapindex xmlns:sm="http://www.google.com/schemas/sitemap/0.84">
<sm:sitemap><sm:loc>https://a.test/child.xml</sm:loc></sm:sitemap></sm:sitemapindex>"#;
        assert_eq!(parse_sitemap_xml(index).unwrap(), vec![SitemapItem::Sitemap("https://a.test/child.xml".into())]);

        // A `loc` of another namespace does not replace the page URL.
        let images = r#"<ns0:urlset xmlns:ns0="http://www.sitemaps.org/schemas/sitemap/0.9"
xmlns:image="http://www.google.com/schemas/sitemap-image/1.1"><ns0:url><ns0:loc>https://a.test/page</ns0:loc>
<image:image><image:loc>https://a.test/image.jpg</image:loc></image:image></ns0:url></ns0:urlset>"#;
        assert_eq!(
            parse_sitemap_xml(images).unwrap(),
            vec![SitemapItem::Url(SitemapUrl { loc: "https://a.test/page".into(), ..Default::default() })]
        );

        // A prefix bound to another namespace is not read.
        let other =
            r#"<x:urlset xmlns:x="https://example.com/ns"><x:url><x:loc>https://a.test/1</x:loc></x:url></x:urlset>"#;
        assert!(parse_sitemap_xml(other).unwrap().is_empty());
    }

    /// Hands out one byte a read, then fails if asked to.
    struct Trickle<'a> {
        bytes: &'a [u8],
        fail_at_end: bool,
    }

    impl Read for Trickle<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            match self.bytes.split_first() {
                Some((&first, rest)) if !buf.is_empty() => {
                    buf[0] = first;
                    self.bytes = rest;
                    Ok(1)
                }
                _ if self.fail_at_end => Err(std::io::Error::other("connection reset")),
                _ => Ok(0),
            }
        }
    }

    /// Entries come out as they are read, a character cut between reads stays whole, bytes that
    /// are not UTF-8 are replaced, and a read error keeps what came before.
    #[test]
    fn a_sitemap_is_read_as_it_arrives() {
        let xml =
            "<urlset><url><loc>https://a.test/\u{e9}</loc></url><url><loc>https://a.test/2</loc></url><url><loc>x";
        let format = SitemapFormat { gzip: false, xml: true };
        let mut seen = Vec::new();
        let err = read_sitemap(Trickle { bytes: xml.as_bytes(), fail_at_end: true }, format, &mut |item| {
            seen.push(item);
            true
        })
        .unwrap_err();
        assert!(matches!(err, SitemapError::Read { .. }), "{err}");
        let locs: Vec<_> = seen
            .iter()
            .map(|item| match item {
                SitemapItem::Url(url) => url.loc.clone(),
                SitemapItem::Sitemap(loc) => loc.clone(),
            })
            .collect();
        assert_eq!(locs, ["https://a.test/\u{e9}", "https://a.test/2"]);

        // Stopping after the first entry.
        let mut first = None;
        read_sitemap(Trickle { bytes: xml.as_bytes(), fail_at_end: true }, format, &mut |item| {
            first = Some(item);
            false
        })
        .unwrap();
        assert!(first.is_some());

        let latin1 = b"https://a.test/\xe9\nhttps://a.test/2\n";
        let text = decode_sitemap(latin1, Some("text/plain"), &mut Url::parse("https://a.test/s").unwrap()).unwrap();
        assert_eq!(
            text[0],
            SitemapItem::Url(SitemapUrl { loc: "https://a.test/\u{fffd}".into(), ..Default::default() })
        );
    }

    #[test]
    fn decoding_sniffs_gzip_and_picks_the_parser() {
        let xml = b"<?xml version=\"1.0\"?><urlset><url><loc>https://a.test/1</loc></url></urlset>";
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(xml).unwrap();
        let gz = gz.finish().unwrap();

        let mut url = Url::parse("https://a.test/sitemap.xml.gz").unwrap();
        assert_eq!(decode_sitemap(&gz, Some("application/octet-stream"), &mut url).unwrap().len(), 1);
        assert_eq!(url.path(), "/sitemap.xml");

        let mut url = Url::parse("https://a.test/sitemap.gz").unwrap();
        assert_eq!(decode_sitemap(&gz, None, &mut url).unwrap().len(), 1, "gzip without an inner extension is XML");
        assert_eq!(url.path(), "/sitemap");

        let mut url = Url::parse("https://a.test/sitemap").unwrap();
        assert_eq!(decode_sitemap(xml, None, &mut url).unwrap().len(), 1, "sniffed as XML");
        let mut url = Url::parse("https://a.test/urls").unwrap();
        assert_eq!(decode_sitemap(b"https://a.test/1", Some("text/plain; charset=utf-8"), &mut url).unwrap().len(), 1);
        let mut url = Url::parse("https://a.test/urls").unwrap();
        assert!(matches!(
            decode_sitemap(b"https://a.test/1", Some("text/html"), &mut url),
            Err(SitemapError::UnsupportedContentType { .. })
        ));
    }

    /// sax, the parser of Crawlee for JS, knows the named character references of HTML.
    #[test]
    fn html_character_references_are_decoded() {
        let xml = "<urlset><url><loc>https://a.test/caf&eacute;&#X21;&AMP;&NBSP;x</loc></url>\
<url><loc>https://a.test/2</loc></url></urlset>";
        assert_eq!(locs(&parse_sitemap_xml(xml).unwrap()), ["https://a.test/caf\u{e9}!&\u{a0}x", "https://a.test/2"]);
        assert!(parse_sitemap_xml("<urlset><url><loc>&nope;</loc></url></urlset>").is_err());
    }

    #[test]
    fn empty_elements_set_nothing() {
        let xml = "<urlset><url><loc>https://a.test/1</loc><loc></loc><priority> </priority></url></urlset>";
        assert_eq!(
            parse_sitemap_xml(xml).unwrap(),
            [SitemapItem::Url(SitemapUrl { loc: "https://a.test/1".into(), ..Default::default() })]
        );
        assert_eq!(parse_sitemap_xml("<sitemapindex><sitemap><loc></loc></sitemap></sitemapindex>").unwrap(), []);
    }

    #[test]
    fn text_around_a_nested_element_is_one_value() {
        let xml = "<urlset><url><loc>https://a.test/<b>x</b>y</loc><priority>0.<i/>5</priority></url></urlset>";
        assert_eq!(
            parse_sitemap_xml(xml).unwrap(),
            [SitemapItem::Url(SitemapUrl {
                loc: "https://a.test/xy".into(),
                priority: Some(0.5),
                ..Default::default()
            })]
        );
        let index = "<sitemapindex><sitemap><loc>https://a.test/<b>x</b>y</loc></sitemap></sitemapindex>";
        assert_eq!(parse_sitemap_xml(index).unwrap(), [SitemapItem::Sitemap("https://a.test/xy".into())]);
    }

    /// The results of `new Date(text)` in Node with the time zone UTC.
    #[test]
    fn lastmod_as_javascript_reads_it() {
        for (text, expected) in [
            ("2024-05-01", Some("2024-05-01T00:00:00+00:00")),
            ("2024", Some("2024-01-01T00:00:00+00:00")),
            ("2024-05-01T10:20Z", Some("2024-05-01T10:20:00+00:00")),
            ("2024-05-01T10:20:30.5+02:00", Some("2024-05-01T08:20:30.500+00:00")),
            ("2024-05-01 10:20:30", Some("2024-05-01T10:20:30+00:00")),
            ("2024-05-01T10:20:30+0200", Some("2024-05-01T08:20:30+00:00")),
            ("Wed, 01 May 2024 10:20:30 GMT", Some("2024-05-01T10:20:30+00:00")),
            ("2024/05/01", Some("2024-05-01T00:00:00+00:00")),
            ("May 1, 2024", Some("2024-05-01T00:00:00+00:00")),
            ("01/05/2024", Some("2024-01-05T00:00:00+00:00")),
            ("2024-05-01T24:00:00Z", Some("2024-05-02T00:00:00+00:00")),
            ("2024-02-30", Some("2024-03-01T00:00:00+00:00")),
            ("5", Some("2001-05-01T00:00:00+00:00")),
            ("2024-05-01T10:20+02", None),
            ("2024-05-01T10:20:60Z", None),
            ("2024-13-01", None),
            ("soon", None),
        ] {
            let xml = format!("<urlset><url><loc>x</loc><lastmod>{text}</lastmod></url></urlset>");
            let SitemapItem::Url(url) = &parse_sitemap_xml(&xml).unwrap()[0] else { panic!() };
            assert_eq!(url.lastmod.map(|date| date.to_rfc3339()).as_deref(), expected, "{text}");
        }
    }

    fn locs(items: &[SitemapItem]) -> Vec<&str> {
        items
            .iter()
            .map(|item| match item {
                SitemapItem::Url(url) => url.loc.as_str(),
                SitemapItem::Sitemap(loc) => loc.as_str(),
            })
            .collect()
    }
}
