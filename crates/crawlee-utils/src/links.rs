//! Streaming link extraction: pulls `href`s out of HTML without building a DOM.
//!
//! This is the fast path behind `enqueue_links`. It runs `lol_html` in linear time and small
//! constant memory, which matters because link extraction runs on every page of a crawl, while a
//! full DOM is only needed when the user's handler actually queries the document.

use std::borrow::Cow;
use std::cell::RefCell;

use lol_html::html_content::{Element, TextChunk};
use lol_html::{ElementContentHandlers, HtmlRewriter, Selector, Settings};
use url::Url;

use crate::entities::decode_attribute_value;

/// The selector `enqueue_links` uses by default, as in Crawlee for JS.
pub const DEFAULT_LINK_SELECTOR: &str = "a";

#[derive(Debug, thiserror::Error)]
pub enum LinkExtractionError {
    /// The selector uses syntax the streaming extractor does not support (for example `:has()`,
    /// sibling combinators or pseudo-classes other than `:nth-child`/`:first-child`/`:not`).
    /// Callers can fall back to extracting links from a parsed DOM.
    #[error("selector '{selector}' is not supported by the streaming link extractor: {reason}")]
    UnsupportedSelector { selector: String, reason: String },
    #[error("failed to extract links: {0}")]
    Rewriting(String),
}

/// Checks whether `selector` can be used with [`extract_links`].
pub fn is_streaming_selector(selector: &str) -> bool {
    // `lol_html` would match these on every element with the attribute, and CSS matches none.
    const EMPTY_AFFIXES: [&str; 6] = ["^=\"\"", "^=''", "$=\"\"", "$=''", "*=\"\"", "*=''"];
    !EMPTY_AFFIXES.iter().any(|affix| selector.contains(affix)) && selector.parse::<Selector>().is_ok()
}

/// Extracts the `href` of every element matching `selector` and resolves it to an absolute URL.
///
/// Mirrors `extractUrlsFromCheerio` in Crawlee for JS: the `href` of the first `<base>` in the
/// document (resolved against `base_url`) takes precedence over `base_url`, empty `href`s are skipped and
/// values that fail to resolve are dropped. Unlike the JS version the result contains `Url`s, and
/// relative links can always be resolved because `base_url` is required.
pub fn extract_links(html: &[u8], selector: &str, base_url: &Url) -> Result<Vec<Url>, LinkExtractionError> {
    let link_selector: Selector = selector.parse().map_err(|err: lol_html::errors::SelectorError| {
        LinkExtractionError::UnsupportedSelector { selector: selector.to_owned(), reason: err.to_string() }
    })?;
    let base_selector: Selector = "base".parse().expect("static selector is valid");
    let markup_selector: Selector = MARKUP_IN_RAW_TEXT.parse().expect("static selector is valid");

    let collected = collect_hrefs(html, &link_selector, &base_selector, Some(&markup_selector))?;

    let base_url = collected
        .base
        .flatten()
        .and_then(|base| base_url.join(&decode_attribute_value(&base)).ok())
        .unwrap_or_else(|| base_url.clone());

    Ok(collected
        .hrefs
        .iter()
        .map(|href| decode_attribute_value(href))
        .filter(|href| !href.is_empty())
        .filter_map(|href| base_url.join(&href).ok())
        .collect())
}

/// Raw (still entity-encoded) `href`s in document order, and the first `<base>` with its `href`,
/// as cheerio's `$('base').attr('href')` reads it.
struct Collected {
    hrefs: Vec<String>,
    base: Option<Option<String>>,
}

/// The elements `lol_html` tokenizes as raw text, as a browser does, whereas `htmlparser2`
/// (behind `CheerioCrawler` in Crawlee for JS) parses their content as markup, links included.
const MARKUP_IN_RAW_TEXT: &str = "noscript, iframe, noembed, noframes";

/// One streaming pass over `html`.
///
/// The contents of the [`MARKUP_IN_RAW_TEXT`] elements are buffered and scanned in a second pass,
/// and their links are spliced in at the position of the element, so that the links are those
/// `htmlparser2` finds. The parser is not strict: markup whose raw-text elements a streaming
/// parser cannot place for certain (a `<script>` after `<frameset>`, a `<style>` in `<select>`)
/// is parsed by a guess rather than refused, as `htmlparser2` does not refuse it either.
fn collect_hrefs(
    html: &[u8],
    link_selector: &Selector,
    base_selector: &Selector,
    markup_selector: Option<&Selector>,
) -> Result<Collected, LinkExtractionError> {
    let hrefs: RefCell<Vec<String>> = RefCell::new(Vec::new());
    // The first `<base>`, and how many raw-text elements had started before it.
    let base: RefCell<Option<(Option<String>, usize)>> = RefCell::new(None);
    // (index into `hrefs` where the element started, raw content)
    let raw_texts: RefCell<Vec<(usize, String)>> = RefCell::new(Vec::new());

    {
        let on_link = |el: &mut Element<'_, '_>| {
            if let Some(href) = el.get_attribute("href") {
                hrefs.borrow_mut().push(href);
            }
            Ok(())
        };
        let on_base = |el: &mut Element<'_, '_>| {
            let mut base = base.borrow_mut();
            if base.is_none() {
                *base = Some((el.get_attribute("href"), raw_texts.borrow().len()));
            }
            Ok(())
        };

        let mut settings = Settings::new()
            .with_strict(false)
            .append_element_content_handler((
                Cow::Borrowed(link_selector),
                ElementContentHandlers::default().element(on_link),
            ))
            .append_element_content_handler((
                Cow::Borrowed(base_selector),
                ElementContentHandlers::default().element(on_base),
            ));

        if let Some(markup_selector) = markup_selector {
            let on_raw_text_element = |_: &mut Element<'_, '_>| {
                raw_texts.borrow_mut().push((hrefs.borrow().len(), String::new()));
                Ok(())
            };
            let on_raw_text = |chunk: &mut TextChunk<'_>| {
                if let Some((_, content)) = raw_texts.borrow_mut().last_mut() {
                    content.push_str(chunk.as_str());
                }
                Ok(())
            };
            settings = settings.append_element_content_handler((
                Cow::Borrowed(markup_selector),
                ElementContentHandlers::default().element(on_raw_text_element).text(on_raw_text),
            ));
        }

        let mut rewriter = HtmlRewriter::new(settings, |_: &[u8]| {});
        rewriter.write(html).map_err(|err| LinkExtractionError::Rewriting(err.to_string()))?;
        rewriter.end().map_err(|err| LinkExtractionError::Rewriting(err.to_string()))?;
    }

    let mut hrefs = hrefs.into_inner();
    let outer_base = base.into_inner();
    let mut base = None;
    // Splice from the last one so earlier insertion points stay valid.
    for (index, (at, content)) in raw_texts.into_inner().into_iter().enumerate().rev() {
        if !content.contains('<') {
            continue;
        }
        let inner = collect_hrefs(content.as_bytes(), link_selector, base_selector, None)?;
        hrefs.splice(at..at, inner.hrefs);
        // A `<base>` in a raw-text element comes first when that element started before the
        // first `<base>` outside.
        if inner.base.is_some() && outer_base.as_ref().is_none_or(|(_, before)| index < *before) {
            base = inner.base;
        }
    }

    Ok(Collected { hrefs, base: base.or(outer_base.map(|(href, _)| href)) })
}

/// Finds a `<meta charset>` declaration in the first 1024 bytes of an HTML document, like
/// `extractCharsetFromHtmlBytes` in Crawlee for JS. Returns the raw label, if any.
pub fn extract_charset_from_html_bytes(bytes: &[u8]) -> Option<String> {
    use std::sync::OnceLock;

    static META_CHARSET: OnceLock<regex::bytes::Regex> = OnceLock::new();
    let regex = META_CHARSET.get_or_init(|| {
        // JavaScript reads the bytes as Latin-1, in which 0xA0 is whitespace.
        regex::bytes::Regex::new(r#"(?i-u)<meta[^>]+\bcharset[\s\xA0]*=[\s\xA0]*["']?[\s\xA0]*([^"'\s\xA0;>]+)"#)
            .expect("valid regex")
    });

    let prescan = &bytes[..bytes.len().min(1024)];
    let label = regex.captures(prescan)?.get(1)?.as_bytes();
    // Latin-1 decoding, as the JS version does, maps every byte to one char.
    Some(label.iter().map(|&b| b as char).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn links(html: &str, base: &str) -> Vec<String> {
        extract_links(html.as_bytes(), DEFAULT_LINK_SELECTOR, &Url::parse(base).unwrap())
            .unwrap()
            .into_iter()
            .map(String::from)
            .collect()
    }

    #[test]
    fn resolves_relative_links() {
        let html = r#"<html><body>
            <a href="/a">A</a>
            <a href="b?x=1&amp;y=2">B</a>
            <a href="">empty</a>
            <a>no href</a>
            <a href="https://other.dev/c">C</a>
            <a href="mailto:x@y.z">mail</a>
        </body></html>"#;
        assert_eq!(
            links(html, "https://example.com/dir/page"),
            vec!["https://example.com/a", "https://example.com/dir/b?x=1&y=2", "https://other.dev/c", "mailto:x@y.z",]
        );
    }

    #[test]
    fn honors_base_href_even_after_links() {
        let html = r#"<a href="x">X</a><base href="/root/"><base href="/ignored/">"#;
        assert_eq!(links(html, "https://example.com/dir/page"), vec!["https://example.com/root/x"]);
    }

    #[test]
    fn the_first_base_element_applies_even_without_an_href() {
        let html = r#"<base target="_top"><base href="/ignored/"><a href="x">X</a>"#;
        assert_eq!(links(html, "https://example.com/dir/page"), vec!["https://example.com/dir/x"]);
        let html = r#"<noscript><base href="/ns/"></noscript><base href="/outer/"><a href="x">X</a>"#;
        assert_eq!(links(html, "https://example.com/"), vec!["https://example.com/ns/x"]);
        let html = r#"<base href="/outer/"><noscript><base href="/ns/"></noscript><a href="x">X</a>"#;
        assert_eq!(links(html, "https://example.com/"), vec!["https://example.com/outer/x"]);
    }

    #[test]
    fn custom_selector_and_unsupported_selector() {
        let html = r#"<a class="next" href="/2">next</a><a href="/other">o</a>"#;
        let base = Url::parse("https://example.com/").unwrap();
        let found = extract_links(html.as_bytes(), "a.next", &base).unwrap();
        assert_eq!(found, vec![Url::parse("https://example.com/2").unwrap()]);

        assert!(matches!(
            extract_links(html.as_bytes(), "a:has(span)", &base),
            Err(LinkExtractionError::UnsupportedSelector { .. })
        ));
    }

    #[test]
    fn finds_the_links_htmlparser2_finds_in_raw_text_elements() {
        let html = r#"<iframe><a href="/if"></iframe><noembed><a href="/ne"></noembed><noscript><a href="/ns"></noscript><a href="/ok">"#;
        assert_eq!(
            links(html, "https://example.com/"),
            ["https://example.com/if", "https://example.com/ne", "https://example.com/ns", "https://example.com/ok"]
        );
    }

    #[test]
    fn markup_a_streaming_parser_cannot_place_does_not_fail() {
        let frameset = r#"<frameset><frame src="/f"></frameset><script>var a = 1;</script><noframes><a href="/nf"></noframes><a href="/after">"#;
        assert_eq!(links(frameset, "https://example.com/"), ["https://example.com/nf", "https://example.com/after"]);
        let select = r#"<select><style>.x{}</style><option>1</option></select><a href="/after">"#;
        assert_eq!(links(select, "https://example.com/"), ["https://example.com/after"]);
    }

    #[test]
    fn charset_prescan() {
        assert_eq!(
            extract_charset_from_html_bytes(br#"<html><head><meta charset="windows-1250">"#).as_deref(),
            Some("windows-1250")
        );
        assert_eq!(
            extract_charset_from_html_bytes(
                br#"<META http-equiv="Content-Type" content="text/html; charset=ISO-8859-2">"#
            )
            .as_deref(),
            Some("ISO-8859-2")
        );
        assert_eq!(extract_charset_from_html_bytes(b"<meta charset=\xA0utf-8\xA0x>").as_deref(), Some("utf-8"));
        assert_eq!(extract_charset_from_html_bytes(b"<html>"), None);
    }

    /// `new URL` strips spaces and control characters only: a no-break space is part of the URL.
    #[test]
    fn a_base_keeps_a_no_break_space() {
        assert_eq!(links("<base href=\"/b/\u{a0}\"><a href=x>", "https://a.test/"), ["https://a.test/b/x"]);
        assert_eq!(links("<base href=\"\u{a0}/b/\"><a href=x>", "https://a.test/"), ["https://a.test/%C2%A0/b/x"]);
    }

    /// CSS matches `[href^=""]` on no element, and `lol_html` on every one with the attribute.
    #[test]
    fn empty_affix_selectors_do_not_stream() {
        for selector in [r#"a[href^=""]"#, "[href$='']", r#"a, a[href*=""]"#] {
            assert!(!is_streaming_selector(selector), "{selector}");
        }
        assert!(is_streaming_selector(r#"a[href=""], a[href^="/"]"#));
    }
}
