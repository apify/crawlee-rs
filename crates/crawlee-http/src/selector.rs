//! CSS selectors as cheerio (css-select) understands them: the standard ones, plus
//! `:contains()`, `:icontains()` and css-select's aliases (`:checked`, `:disabled`, `:header`,
//! `:input`, …), which `scraper` does not support.
//!
//! The engine is the `selectors` crate `scraper` is built on, with a `SelectorImpl` of its own
//! for these pseudo-classes, matching `scraper`'s elements.

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;

use cssparser::{CowRcStr, ParseError, Parser as CssParser, SourceLocation, ToCss};
use ego_tree::NodeId;
use scraper::ElementRef;
use scraper::selector::{CssLocalName, CssString};
use selectors::attr::{AttrSelectorOperation, CaseSensitivity, NamespaceConstraint};
use selectors::bloom::BloomFilter;
use selectors::matching::{self, ElementSelectorFlags, MatchingContext, SelectorCaches};
use selectors::parser::{self, ParseRelative, SelectorList, SelectorParseErrorKind};
use selectors::{Element as _, OpaqueElement};
use xml5ever::Namespace;

/// The `SelectorImpl` of cheerio's selectors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cheerio;

impl parser::SelectorImpl for Cheerio {
    type ExtraMatchingData<'a> = ();
    type AttrValue = CssString;
    type Identifier = CssLocalName;
    type LocalName = CssLocalName;
    type NamespaceUrl = Namespace;
    type NamespacePrefix = CssLocalName;
    type BorrowedNamespaceUrl = Namespace;
    type BorrowedLocalName = CssLocalName;
    type NonTSPseudoClass = PseudoClass;
    type PseudoElement = PseudoElement;
}

/// No pseudo-elements, as in cheerio.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PseudoElement {}

impl parser::PseudoElement for PseudoElement {
    type Impl = Cheerio;
}

impl ToCss for PseudoElement {
    fn to_css<W: fmt::Write>(&self, _dest: &mut W) -> fmt::Result {
        match *self {}
    }
}

/// The pseudo-classes css-select has beyond the tree-structural ones.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PseudoClass {
    /// `:contains(text)`: the element's text contains `text`.
    Contains(String),
    /// `:icontains(text)`: the same, ignoring case (`text` is lowercase).
    IContains(String),
    /// An alias of css-select, matching what its expansion matches.
    Alias(&'static str, Box<SelectorList<Cheerio>>),
    /// `:hover`, `:active` and `:visited`, which never match in a parsed document.
    Never(&'static str),
    /// A `:has()` inside of another one, which the `selectors` crate does not parse.
    Has(Vec<Relative>),
}

/// One selector of a `:has()`, relative to the element it is tested on, which `:scope` stands for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Relative {
    css: String,
    selector: SelectorList<Cheerio>,
    /// Whether it starts with `+` or `~`, and so is about the siblings after the element.
    siblings: bool,
}

impl parser::NonTSPseudoClass for PseudoClass {
    type Impl = Cheerio;

    fn is_active_or_hover(&self) -> bool {
        matches!(self, PseudoClass::Never("hover" | "active"))
    }

    fn is_user_action_state(&self) -> bool {
        self.is_active_or_hover()
    }
}

impl ToCss for PseudoClass {
    fn to_css<W: fmt::Write>(&self, dest: &mut W) -> fmt::Result {
        match self {
            PseudoClass::Contains(text) => {
                dest.write_str(":contains(")?;
                cssparser::serialize_string(text, dest)?;
                dest.write_char(')')
            }
            PseudoClass::IContains(text) => {
                dest.write_str(":icontains(")?;
                cssparser::serialize_string(text, dest)?;
                dest.write_char(')')
            }
            PseudoClass::Alias(name, _) | PseudoClass::Never(name) => write!(dest, ":{name}"),
            PseudoClass::Has(relative) => {
                let parts: Vec<&str> = relative.iter().map(|part| part.css.as_str()).collect();
                write!(dest, ":has({})", parts.join(","))
            }
        }
    }
}

/// css-select's aliases (`pseudo-selectors/aliases.ts`), as the selectors they stand for.
/// `:text` is `input:is(:not([type!='']), [type=text])` there: an `input` without a `type`, or
/// with an empty one or `text` (`!=` is not standard CSS).
const ALIASES: &[(&str, &str)] = &[
    ("any-link", ":is(a, area, link)[href]"),
    ("link", ":is(a, area, link)[href]"),
    (
        "disabled",
        ":is(:is(button, input, select, textarea, optgroup, option)[disabled], optgroup[disabled] > option, \
         fieldset[disabled]:not(fieldset[disabled] legend:first-of-type *))",
    ),
    ("enabled", ":not(:disabled)"),
    ("checked", ":is(:is(input[type=radio], input[type=checkbox])[checked], option:selected)"),
    ("required", ":is(input, select, textarea)[required]"),
    ("optional", ":is(input, select, textarea):not([required])"),
    ("selected", "option:is([selected], select:not([multiple]):not(:has(> option[selected])) > :first-of-type)"),
    ("checkbox", "[type=checkbox]"),
    ("file", "[type=file]"),
    ("password", "[type=password]"),
    ("radio", "[type=radio]"),
    ("reset", "[type=reset]"),
    ("image", "[type=image]"),
    ("submit", "[type=submit]"),
    ("parent", ":not(:empty)"),
    ("header", ":is(h1, h2, h3, h4, h5, h6)"),
    ("button", ":is(button, input[type=button])"),
    ("input", ":is(input, textarea, select, button)"),
    ("text", "input:is(:not([type]), [type=''], [type=text])"),
];

struct Parser {
    /// Whether `:has()` is parsed here, as [`PseudoClass::Has`], and not by the `selectors` crate,
    /// which matches it faster but refuses one inside of another.
    nested_has: bool,
}

impl<'i> parser::Parser<'i> for Parser {
    type Impl = Cheerio;
    type Error = SelectorParseErrorKind<'i>;

    fn parse_is_and_where(&self) -> bool {
        true
    }

    fn parse_has(&self) -> bool {
        !self.nested_has
    }

    fn is_is_alias(&self, name: &str) -> bool {
        name.eq_ignore_ascii_case("matches")
    }

    fn parse_non_ts_pseudo_class(
        &self,
        location: SourceLocation,
        name: CowRcStr<'i>,
    ) -> Result<PseudoClass, ParseError<'i, Self::Error>> {
        let lower = name.to_ascii_lowercase();
        if let Some(never) = ["hover", "active", "visited"].into_iter().find(|never| *never == lower) {
            return Ok(PseudoClass::Never(never));
        }
        if let Some((alias, expansion)) = ALIASES.iter().find(|(alias, _)| *alias == lower) {
            let list = parse(expansion).expect("css-select aliases are valid selectors");
            // `:link` is `:any-link:not(:visited)`, and nothing is visited.
            return Ok(PseudoClass::Alias(alias, Box::new(list)));
        }
        Err(location.new_custom_error(SelectorParseErrorKind::UnsupportedPseudoClassOrElement(name)))
    }

    fn parse_non_ts_functional_pseudo_class<'t>(
        &self,
        name: CowRcStr<'i>,
        parser: &mut CssParser<'i, 't>,
        _after_part: bool,
    ) -> Result<PseudoClass, ParseError<'i, Self::Error>> {
        let lower = name.to_ascii_lowercase();
        if lower == "has" && self.nested_has {
            let start = parser.position();
            while parser.next_including_whitespace().is_ok() {}
            let parts = split_top_level(parser.slice_from(start), ',');
            return match parts.into_iter().map(|part| parse_relative(part.trim())).collect() {
                Ok(relative) => Ok(PseudoClass::Has(relative)),
                Err(_) => Err(parser.new_custom_error(SelectorParseErrorKind::InvalidState)),
            };
        }
        if lower != "contains" && lower != "icontains" {
            return Err(parser.new_custom_error(SelectorParseErrorKind::UnsupportedPseudoClassOrElement(name)));
        }
        // A quoted string, or the rest of the argument as written (`:contains(foo bar)`).
        let text = match parser.try_parse(|parser| parser.expect_string().map(|text| text.to_string())) {
            Ok(text) => text,
            Err(_) => {
                let start = parser.position();
                while parser.next_including_whitespace().is_ok() {}
                parser.slice_from(start).trim().to_owned()
            }
        };
        Ok(if lower == "contains" { PseudoClass::Contains(text) } else { PseudoClass::IContains(text.to_lowercase()) })
    }
}

/// A selector list, parsed as cheerio parses it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selector {
    list: SelectorList<Cheerio>,
}

fn parse(css: &str) -> Result<SelectorList<Cheerio>, String> {
    let css = standard_attributes(css);
    parse_with(&Parser { nested_has: false }, &css).or_else(|err| match css.matches("has(").count() {
        0 | 1 => Err(err),
        _ => parse_with(&Parser { nested_has: true }, &css).map_err(|_| err),
    })
}

fn parse_with(parser: &Parser, css: &str) -> Result<SelectorList<Cheerio>, String> {
    let mut input = cssparser::ParserInput::new(css);
    let mut input = CssParser::new(&mut input);
    SelectorList::parse(parser, &mut input, ParseRelative::No).map_err(|err| format!("{:?}", err.kind))
}

/// One selector of a `:has()` with others inside.
fn parse_relative(css: &str) -> Result<Relative, String> {
    let selector = parse_with(&Parser { nested_has: true }, &format!(":scope {css}"))?;
    Ok(Relative { css: css.to_owned(), selector, siblings: css.starts_with(['+', '~']) })
}

/// The attribute selectors css-select takes beyond CSS, in standard CSS: an unquoted value that is
/// no identifier (`[colspan=2]`), and `[name!=value]`, which is `:not([name=value])`. With an empty
/// value, only an element with the attribute matches the latter.
fn standard_attributes(css: &str) -> Cow<'_, str> {
    if !css.contains('=') {
        return Cow::Borrowed(css);
    }
    let mut out = String::with_capacity(css.len() + 8);
    let mut rest = css;
    while let Some(open) = find_unquoted(rest, '[') {
        let Some(close) = find_unquoted(&rest[open + 1..], ']') else { break };
        let attribute = &rest[open + 1..][..close];
        let before = &css[..css.len() - rest.len() + open];
        // The text of `:contains()` is no selector, also without quotes.
        let is_text = before.rfind("contains(").is_some_and(|start| !before[start..].contains(')'));
        out.push_str(&rest[..open]);
        rest = &rest[open + close + 2..];
        let Some((name, value)) = attribute.split_once('=').filter(|_| !is_text) else {
            out.push_str(&format!("[{attribute}]"));
            continue;
        };
        let value = value.trim_start();
        let end = value.find(char::is_whitespace).unwrap_or(value.len());
        let value = match value[..end].contains(['"', '\'', '\\']) || value.is_empty() {
            true => Cow::Borrowed(value),
            false => Cow::Owned(format!("\"{}\"{}", &value[..end], &value[end..])),
        };
        match name.strip_suffix('!') {
            Some(name) if matches!(value.trim_end(), "\"\"" | "''") => {
                out.push_str(&format!("[{name}]:not([{name}={value}])"));
            }
            Some(name) => out.push_str(&format!(":not([{name}={value}])")),
            None => out.push_str(&format!("[{name}={value}]")),
        }
    }
    out.push_str(rest);
    Cow::Owned(out)
}

/// Where `wanted` first is in `css`, outside of strings and escapes.
fn find_unquoted(css: &str, wanted: char) -> Option<usize> {
    let mut quote = None;
    let mut chars = css.char_indices();
    while let Some((i, c)) = chars.next() {
        match (quote, c) {
            (_, '\\') => {
                chars.next();
            }
            (Some(q), _) if c == q => quote = None,
            (Some(_), _) => {}
            (None, _) if c == wanted => return Some(i),
            (None, '"' | '\'') => quote = Some(c),
            _ => {}
        }
    }
    None
}

impl Selector {
    /// Parses `css`; the error describes what is wrong.
    pub fn parse(css: &str) -> Result<Self, String> {
        parse(css).map(|list| Selector { list })
    }

    /// Whether `element` matches. `scope` is the element `:scope` stands for (the root element
    /// without one).
    pub fn matches(&self, element: ElementRef<'_>, scope: Option<ElementRef<'_>>) -> bool {
        matches_list(&self.list, El(element), scope.map(El), &mut SelectorCaches::default())
    }

    /// The first element under `scope` (not `scope` itself) that matches, in document order.
    pub fn first<'a>(&self, scope: ego_tree::NodeRef<'a, scraper::Node>) -> Option<ElementRef<'a>> {
        let scope_element = ElementRef::wrap(scope);
        let mut caches = SelectorCaches::default();
        scope
            .descendants()
            .skip(1)
            .filter_map(ElementRef::wrap)
            .find(|element| matches_list(&self.list, El(*element), scope_element.map(El), &mut caches))
    }

    /// The elements under `root` (not `root` itself) that match, in document order, with
    /// `scope` as `:scope`.
    fn select_scoped<'a>(
        &self,
        root: ego_tree::NodeRef<'a, scraper::Node>,
        scope: ElementRef<'a>,
    ) -> Vec<ElementRef<'a>> {
        let mut caches = SelectorCaches::default();
        root.descendants()
            .skip(1)
            .filter_map(ElementRef::wrap)
            .filter(|element| matches_list(&self.list, El(*element), Some(El(scope)), &mut caches))
            .collect()
    }

    /// The elements under `scope` (not `scope` itself) that match, in document order.
    pub fn select<'a>(&self, scope: ego_tree::NodeRef<'a, scraper::Node>) -> Vec<ElementRef<'a>> {
        let scope_element = ElementRef::wrap(scope);
        let mut caches = SelectorCaches::default();
        scope
            .descendants()
            .skip(1)
            .filter_map(ElementRef::wrap)
            .filter(|element| matches_list(&self.list, El(*element), scope_element.map(El), &mut caches))
            .collect()
    }
}

fn matches_list(
    list: &SelectorList<Cheerio>,
    element: El<'_>,
    scope: Option<El<'_>>,
    caches: &mut SelectorCaches,
) -> bool {
    let mut context = MatchingContext::new(
        matching::MatchingMode::Normal,
        None,
        caches,
        matching::QuirksMode::NoQuirks,
        matching::NeedsSelectorFlags::No,
        matching::MatchingForInvalidation::No,
    );
    context.scope_element = scope.map(|scope| scope.opaque());
    matching::matches_selector_list(list, &element, &mut context)
}

/// A `scraper` element, matched with cheerio's pseudo-classes.
#[derive(Clone, Copy, Debug)]
struct El<'a>(ElementRef<'a>);

impl<'a> El<'a> {
    fn text(&self) -> String {
        self.0.text().collect()
    }
}

impl selectors::Element for El<'_> {
    type Impl = Cheerio;

    fn opaque(&self) -> OpaqueElement {
        self.0.opaque()
    }

    fn parent_element(&self) -> Option<Self> {
        self.0.parent_element().map(El)
    }

    fn parent_node_is_shadow_root(&self) -> bool {
        false
    }

    fn containing_shadow_host(&self) -> Option<Self> {
        None
    }

    fn is_pseudo_element(&self) -> bool {
        false
    }

    fn prev_sibling_element(&self) -> Option<Self> {
        self.0.prev_sibling_element().map(El)
    }

    fn next_sibling_element(&self) -> Option<Self> {
        self.0.next_sibling_element().map(El)
    }

    fn first_element_child(&self) -> Option<Self> {
        self.0.first_element_child().map(El)
    }

    fn is_html_element_in_html_document(&self) -> bool {
        self.0.is_html_element_in_html_document()
    }

    fn has_local_name(&self, name: &CssLocalName) -> bool {
        self.0.has_local_name(name)
    }

    fn has_namespace(&self, namespace: &Namespace) -> bool {
        self.0.has_namespace(namespace)
    }

    fn is_same_type(&self, other: &Self) -> bool {
        self.0.is_same_type(&other.0)
    }

    fn attr_matches(
        &self,
        ns: &NamespaceConstraint<&Namespace>,
        local_name: &CssLocalName,
        operation: &AttrSelectorOperation<&CssString>,
    ) -> bool {
        self.0.attr_matches(ns, local_name, operation)
    }

    fn match_non_ts_pseudo_class(&self, pc: &PseudoClass, context: &mut MatchingContext<'_, Cheerio>) -> bool {
        match pc {
            PseudoClass::Contains(text) => self.text().contains(text.as_str()),
            PseudoClass::IContains(text) => self.text().to_lowercase().contains(text.as_str()),
            PseudoClass::Alias(_, list) => context.nest(|context| matching::matches_selector_list(list, self, context)),
            PseudoClass::Never(_) => false,
            PseudoClass::Has(relative) => relative.iter().any(|part| {
                let matches = |node: ego_tree::NodeRef<'_, scraper::Node>,
                               context: &mut MatchingContext<'_, Cheerio>| {
                    ElementRef::wrap(node)
                        .is_some_and(|element| matching::matches_selector_list(&part.selector, &El(element), context))
                };
                context.nest_for_scope(Some(self.opaque()), |context| {
                    if part.siblings {
                        self.0.next_siblings().any(|node| node.descendants().any(|node| matches(node, context)))
                    } else {
                        self.0.descendants().skip(1).any(|node| matches(node, context))
                    }
                })
            }),
        }
    }

    fn match_pseudo_element(&self, pe: &PseudoElement, _context: &mut MatchingContext<'_, Cheerio>) -> bool {
        match *pe {}
    }

    fn apply_selector_flags(&self, _flags: ElementSelectorFlags) {}

    fn is_link(&self) -> bool {
        self.0.is_link()
    }

    fn is_html_slot_element(&self) -> bool {
        self.0.is_html_slot_element()
    }

    fn has_id(&self, id: &CssLocalName, case_sensitivity: CaseSensitivity) -> bool {
        self.0.has_id(id, case_sensitivity)
    }

    fn has_class(&self, name: &CssLocalName, case_sensitivity: CaseSensitivity) -> bool {
        self.0.has_class(name, case_sensitivity)
    }

    fn has_custom_state(&self, _name: &CssLocalName) -> bool {
        false
    }

    fn imported_part(&self, _name: &CssLocalName) -> Option<CssLocalName> {
        None
    }

    fn is_part(&self, _name: &CssLocalName) -> bool {
        false
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn is_root(&self) -> bool {
        self.0.is_root()
    }

    fn add_element_unique_hashes(&self, _filter: &mut BloomFilter) -> bool {
        false
    }
}

// ---------------------------------------------------------------------------------------------
// Positional pseudo-classes (cheerio-select)
// ---------------------------------------------------------------------------------------------

/// The positional pseudo-classes of cheerio-select (`:first`, `:eq(1)`, …), which select by
/// position among the elements matched so far, in document order, rather than in the document.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Position<'a> {
    First,
    Last,
    /// `:eq(n)` and `:nth(n)`; a negative `n` counts from the end.
    Eq(i64),
    Gt(i64),
    Lt(i64),
    Even,
    Odd,
    /// `:eq()`, `:nth()`, `:gt()` or `:lt()` without a number.
    Nowhere,
    /// `:not()` with a selector that has one of the others.
    Not(&'a str),
}

impl Position<'_> {
    /// The elements of `elems` (in document order) at this position (`filterByPosition`, with
    /// the limit of `getLimit`).
    fn apply<'a>(self, elems: &[ElementRef<'a>]) -> Result<Vec<ElementRef<'a>>, String> {
        // The index of `n`, which counts from the end when it is negative.
        let from_end = |n: i64| if n < 0 { elems.len() as i64 + n } else { n };
        Ok(match self {
            Position::First => elems.iter().take(1).copied().collect(),
            Position::Last => elems.last().copied().into_iter().collect(),
            // cheerio-select does not reach the first element from the end.
            Position::Eq(n) if n.unsigned_abs() >= elems.len() as u64 => Vec::new(),
            Position::Eq(n) => vec![elems[from_end(n) as usize]],
            Position::Gt(n) => elems.iter().skip(from_end(n + 1).max(0) as usize).copied().collect(),
            Position::Lt(n) if n >= 0 => elems.iter().take(n as usize).copied().collect(),
            Position::Lt(_) => elems.to_vec(),
            Position::Even => elems.iter().step_by(2).copied().collect(),
            Position::Odd => elems.iter().skip(1).step_by(2).copied().collect(),
            Position::Nowhere => Vec::new(),
            Position::Not(css) => {
                let excluded = filtered(elems, css)?;
                elems.iter().copied().filter(|el| !excluded.contains(&el.id())).collect()
            }
        })
    }
}

/// Splits `css` at its top-level occurrences of `separator` (outside brackets, parentheses and
/// strings).
fn split_top_level(css: &str, separator: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let (mut depth, mut quote, mut start) = (0i32, None::<char>, 0);
    let mut chars = css.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        match (quote, c) {
            (Some(_), '\\') => {
                chars.next();
            }
            (Some(q), _) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '"' | '\'') => quote = Some(c),
            (None, '\\') => {
                chars.next();
            }
            (None, _) if c == separator && depth == 0 => {
                parts.push(&css[start..i]);
                start = i + c.len_utf8();
            }
            (None, '(' | '[') => depth += 1,
            (None, ')' | ']') => depth -= 1,
            _ => {}
        }
    }
    parts.push(&css[start..]);
    parts
}

/// The first top-level positional pseudo-class of `css`: the selector before it, the position and
/// the selector after it.
fn split_positional(css: &str) -> Option<(&str, Position<'_>, &str)> {
    let bytes = css.as_bytes();
    let (mut depth, mut quote) = (0i32, None::<u8>);
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        match (quote, c) {
            (Some(_), b'\\') | (None, b'\\') => {
                i += 2;
                continue;
            }
            (Some(q), _) if c == q => quote = None,
            (Some(_), _) => {}
            (None, b'"' | b'\'') => quote = Some(c),
            (None, b'(' | b'[') => depth += 1,
            (None, b')' | b']') => depth -= 1,
            (None, b':') if depth == 0 && bytes.get(i + 1) != Some(&b':') && (i == 0 || bytes[i - 1] != b':') => {
                let name_end = css[i + 1..]
                    .find(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_'))
                    .map_or(css.len(), |end| i + 1 + end);
                let name = css[i + 1..name_end].to_ascii_lowercase();
                let argument = || -> Option<(Option<i64>, usize)> {
                    let rest = &css[name_end..];
                    let inner = rest.strip_prefix('(')?;
                    let close = inner.find(')')?;
                    // `parseInt` of JS: the leading integer.
                    let text = inner[..close].trim();
                    let digits: String = text
                        .char_indices()
                        .take_while(|(j, c)| c.is_ascii_digit() || (*j == 0 && matches!(c, '-' | '+')))
                        .map(|(_, c)| c)
                        .collect();
                    Some((digits.parse().ok(), name_end + 1 + close + 1))
                };
                let numbered = |position: fn(i64) -> Position<'static>| {
                    argument().map(|(n, end)| (n.map_or(Position::Nowhere, position), end))
                };
                let found = match name.as_str() {
                    "first" => Some((Position::First, name_end)),
                    "last" => Some((Position::Last, name_end)),
                    "even" => Some((Position::Even, name_end)),
                    "odd" => Some((Position::Odd, name_end)),
                    "eq" | "nth" => numbered(Position::Eq),
                    "gt" => numbered(Position::Gt),
                    "lt" => numbered(Position::Lt),
                    "not" => css[name_end..].strip_prefix('(').and_then(|arguments| {
                        let inner = split_top_level(arguments, ')')[0];
                        let positional =
                            split_top_level(inner, ',').into_iter().any(|part| split_positional(part).is_some());
                        (positional && inner.len() < arguments.len())
                            .then(|| (Position::Not(inner), name_end + inner.len() + 2))
                    }),
                    _ => None,
                };
                if let Some((position, end)) = found {
                    return Some((&css[..i], position, &css[end..]));
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// Whether a part of `css` has a top-level positional pseudo-class or starts with a combinator:
/// only the functions below take such a selector, and not [`Selector::parse`].
pub(crate) fn is_extended(css: &str) -> bool {
    css.contains([':', '>', '+', '~'])
        && split_top_level(css, ',')
            .into_iter()
            .any(|part| starts_with_combinator(part) || split_positional(part).is_some())
}

fn starts_with_combinator(css: &str) -> bool {
    css.trim_start().starts_with(['>', '+', '~'])
}

/// How a selector applies to the elements found so far.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Relation {
    /// Their descendants (or, for the document, everything).
    Descendant,
    /// Themselves: the selector's first compound filters them.
    Same,
    Child,
    Adjacent,
    Sibling,
}

/// Splits off a leading combinator: the relation it gives and the selector after it.
fn leading_relation(css: &str, default: Relation) -> (Relation, &str) {
    let trimmed = css.trim_start();
    match trimmed.chars().next() {
        Some('>') => (Relation::Child, &trimmed[1..]),
        Some('+') => (Relation::Adjacent, &trimmed[1..]),
        Some('~') => (Relation::Sibling, &trimmed[1..]),
        _ if trimmed.len() < css.len() => (Relation::Descendant, trimmed),
        _ => (default, trimmed),
    }
}

/// The first compound of `css` and the rest after it (starting with its combinator).
fn split_first_compound(css: &str) -> (&str, &str) {
    let (mut depth, mut quote) = (0i32, None::<char>);
    let mut chars = css.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        match (quote, c) {
            (_, '\\') => {
                chars.next();
            }
            (Some(q), _) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '"' | '\'') => quote = Some(c),
            (None, '(' | '[') => depth += 1,
            (None, ')' | ']') => depth -= 1,
            (None, ' ' | '\t' | '\n' | '\r' | '\x0c' | '>' | '+' | '~') if depth == 0 => {
                return (&css[..i], &css[i..]);
            }
            _ => {}
        }
    }
    (css, "")
}

/// Where a selector starts from.
enum Context<'a> {
    Document(ego_tree::NodeRef<'a, scraper::Node>),
    Elements(Vec<ElementRef<'a>>),
}

/// `elements` without duplicates, in document order (`uniqueSort`).
pub(crate) fn document_order(elements: Vec<ElementRef<'_>>) -> Vec<ElementRef<'_>> {
    let Some(first) = elements.first() else { return elements };
    if elements.len() == 1 {
        return elements;
    }
    let wanted: HashSet<_> = elements.iter().map(|el| el.id()).collect();
    first.tree().root().descendants().filter(|node| wanted.contains(&node.id())).filter_map(ElementRef::wrap).collect()
}

/// The elements a selector without positional pseudo-classes finds in `relation` to `context`.
fn select_plain<'a>(context: &Context<'a>, relation: Relation, css: &str) -> Result<Vec<ElementRef<'a>>, String> {
    let css = css.trim();
    if css.is_empty() {
        return Ok(match context {
            Context::Document(_) => Vec::new(),
            Context::Elements(elements) => elements.clone(),
        });
    }
    let elements = match context {
        Context::Document(root) => return Ok(Selector::parse(css)?.select(*root)),
        Context::Elements(elements) => elements,
    };
    let mut found = Vec::new();
    match relation {
        Relation::Same => {
            let (compound, rest) = split_first_compound(css);
            let selector = Selector::parse(compound)?;
            let kept: Vec<ElementRef<'a>> = elements.iter().copied().filter(|el| selector.matches(*el, None)).collect();
            if rest.trim().is_empty() {
                return Ok(kept);
            }
            let (relation, rest) = leading_relation(rest, Relation::Descendant);
            return select_plain(&Context::Elements(kept), relation, rest);
        }
        Relation::Descendant => {
            let selector = Selector::parse(css)?;
            for element in elements {
                found.extend(selector.select(**element));
            }
        }
        Relation::Child => {
            let selector = Selector::parse(&format!(":scope > {css}"))?;
            for element in elements {
                found.extend(selector.select_scoped(**element, *element));
            }
        }
        Relation::Adjacent | Relation::Sibling => {
            let combinator = if relation == Relation::Adjacent { '+' } else { '~' };
            let selector = Selector::parse(&format!(":scope {combinator} {css}"))?;
            for element in elements {
                if let Some(parent) = element.parent() {
                    found.extend(selector.select_scoped(parent, *element));
                }
            }
        }
    }
    Ok(document_order(found))
}

/// `findFilterElements` of cheerio-select for one selector of a group.
fn select_positional<'a>(context: Context<'a>, relation: Relation, css: &str) -> Result<Vec<ElementRef<'a>>, String> {
    let Some((before, position, after)) = split_positional(css) else {
        return select_plain(&context, relation, css);
    };
    let before = before.trim_start();
    let elems = if before.trim().is_empty() {
        match &context {
            // `:first` alone selects among the document's children, as in cheerio-select.
            Context::Document(root) => root.children().filter_map(ElementRef::wrap).collect(),
            Context::Elements(elements) if relation == Relation::Same => elements.clone(),
            Context::Elements(_) => select_plain(&context, relation, "*")?,
        }
    } else {
        // A positional pseudo-class right after a combinator stands for `*` with it.
        let ends_open = before.ends_with(char::is_whitespace) || before.trim_end().ends_with(['>', '+', '~']);
        let before = if ends_open { format!("{before}*") } else { before.to_owned() };
        select_plain(&context, relation, &before)?
    };
    let result = position.apply(&elems)?;
    if result.is_empty() || after.trim().is_empty() {
        return Ok(result);
    }
    let (relation, after) = leading_relation(after, Relation::Same);
    select_positional(Context::Elements(result), relation, after)
}

/// What `select` finds for each part of the group `css`, each element once, in document order.
fn select_group<'a>(
    css: &str,
    select: impl Fn(&str) -> Result<Vec<ElementRef<'a>>, String>,
) -> Result<Vec<ElementRef<'a>>, String> {
    let parts = split_top_level(css, ',');
    if parts.len() == 1 {
        return select(css);
    }
    let mut found = Vec::new();
    for part in parts {
        found.extend(select(part)?);
    }
    Ok(document_order(found))
}

/// A selector that starts with a combinator where no element precedes it finds nothing.
fn select_nothing<'a>(css: &str) -> Result<Vec<ElementRef<'a>>, String> {
    let (_, css) = leading_relation(css, Relation::Same);
    select_positional(Context::Elements(Vec::new()), Relation::Same, css)
}

/// The elements of the document `root` matching `css`, positional pseudo-classes included.
pub(crate) fn select_document<'a>(
    root: ego_tree::NodeRef<'a, scraper::Node>,
    css: &str,
) -> Result<Vec<ElementRef<'a>>, String> {
    select_group(css, |part| match starts_with_combinator(part) {
        true => select_nothing(part),
        false => select_positional(Context::Document(root), Relation::Descendant, part),
    })
}

/// The descendants of `elements` matching `css`, positional pseudo-classes included (`.find()`).
/// A leading `>`, `+` or `~` stands for their children or the siblings after them.
pub(crate) fn select_descendants<'a>(elements: Vec<ElementRef<'a>>, css: &str) -> Result<Vec<ElementRef<'a>>, String> {
    select_group(css, |part| {
        let (relation, part) = leading_relation(part, Relation::Descendant);
        if relation == Relation::Descendant && split_positional(part).is_some_and(|(before, ..)| before.is_empty()) {
            // `:first` alone selects among the children, as in cheerio-select.
            let children = elements.iter().flat_map(|el| el.children()).filter_map(ElementRef::wrap).collect();
            return select_positional(Context::Elements(children), Relation::Same, part);
        }
        select_positional(Context::Elements(elements.clone()), relation, part)
    })
}

/// The elements of `elements` matching `css`, positional pseudo-classes included, in their
/// order (`.filter()`).
pub(crate) fn filter_elements<'a>(elements: Vec<ElementRef<'a>>, css: &str) -> Result<Vec<ElementRef<'a>>, String> {
    if let [part] = split_top_level(css, ',')[..] {
        return filter_part(&elements, part);
    }
    let kept = filtered(&elements, css)?;
    Ok(elements.into_iter().filter(|el| kept.contains(&el.id())).collect())
}

/// The ids of the elements of `elements` matching `css` (`filterParsed` of cheerio-select).
fn filtered(elements: &[ElementRef<'_>], css: &str) -> Result<HashSet<NodeId>, String> {
    let mut kept = HashSet::new();
    for part in split_top_level(css, ',') {
        kept.extend(filter_part(elements, part)?.iter().map(|el| el.id()));
    }
    Ok(kept)
}

/// The elements of `elements` matching one selector of a group.
fn filter_part<'a>(elements: &[ElementRef<'a>], css: &str) -> Result<Vec<ElementRef<'a>>, String> {
    let css = css.trim();
    if starts_with_combinator(css) {
        return select_nothing(css);
    }
    if split_positional(css).is_none() {
        let selector = Selector::parse(css)?;
        return Ok(elements.iter().copied().filter(|el| selector.matches(*el, None)).collect());
    }
    match elements.first() {
        // A selector of several compounds is matched in the whole document.
        Some(first) if !split_first_compound(css).1.is_empty() => {
            let ids: HashSet<_> = elements.iter().map(|el| el.id()).collect();
            let mut found = select_document(first.tree().root(), css)?;
            found.retain(|el| ids.contains(&el.id()));
            Ok(found)
        }
        _ => select_positional(Context::Elements(elements.to_vec()), Relation::Same, css),
    }
}
