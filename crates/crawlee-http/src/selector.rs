//! CSS selectors as cheerio (css-select) understands them: the standard ones, plus
//! `:contains()`, `:icontains()` and css-select's aliases (`:checked`, `:disabled`, `:header`,
//! `:input`, …), which `scraper` does not support.
//!
//! The engine is the `selectors` crate `scraper` is built on, with a [`SelectorImpl`] of its own
//! for these pseudo-classes, matching `scraper`'s elements.

use std::fmt;

use cssparser::{CowRcStr, ParseError, Parser as CssParser, SourceLocation, ToCss};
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

struct Parser;

impl<'i> parser::Parser<'i> for Parser {
    type Impl = Cheerio;
    type Error = SelectorParseErrorKind<'i>;

    fn parse_is_and_where(&self) -> bool {
        true
    }

    fn parse_has(&self) -> bool {
        true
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
    let mut input = cssparser::ParserInput::new(css);
    let mut parser = CssParser::new(&mut input);
    SelectorList::parse(&Parser, &mut parser, ParseRelative::No).map_err(|err| format!("{:?}", err.kind))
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
