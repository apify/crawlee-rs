//! `include` / `exclude` URL patterns for `enqueue_links`.

use std::sync::Arc;

use fancy_regex::Regex;

use crate::js;
use crate::minimatch::Minimatch;

/// A URL pattern: a glob or a regular expression.
///
/// Globs are matched as Crawlee for JS matches them, with minimatch and `nocase` (see
/// [`crate::minimatch`]): `*` stays within one path segment, `**` spans segments, `{a,b}` and
/// `{1..3}` expand, extglobs and classes work, a leading `!` negates, and wildcards do not match a
/// leading `.` of a segment.
///
/// [`UrlPattern::regex`] takes the syntax of a JS `RegExp`, look-around and backreferences included,
/// and matches what it matches in JS. A compiled `fancy_regex::Regex` or `regex::Regex` is taken
/// as it is.
#[derive(Clone, Debug)]
pub enum UrlPattern {
    Glob(String),
    Regex(Regex),
    /// A pattern of the `regex` crate, matched by it.
    RegexCrate(regex::Regex),
}

impl UrlPattern {
    pub fn glob(pattern: impl Into<String>) -> Self {
        UrlPattern::Glob(pattern.into())
    }

    /// `new RegExp(pattern)` of JS, with its flags in front of it: `(?i)` for `i`.
    pub fn regex(pattern: &str) -> Result<Self, fancy_regex::Error> {
        Ok(UrlPattern::Regex(js::parse_regex(pattern)?))
    }
}

impl From<&str> for UrlPattern {
    fn from(value: &str) -> Self {
        UrlPattern::glob(value)
    }
}

impl From<String> for UrlPattern {
    fn from(value: String) -> Self {
        UrlPattern::glob(value)
    }
}

impl From<Regex> for UrlPattern {
    fn from(value: Regex) -> Self {
        UrlPattern::Regex(value)
    }
}

impl From<regex::Regex> for UrlPattern {
    fn from(value: regex::Regex) -> Self {
        UrlPattern::RegexCrate(value)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PatternError {
    #[error("Cannot parse Glob pattern '{0}': it must be a non-empty string")]
    EmptyGlob(String),
}

/// A compiled [`UrlPattern`].
#[derive(Clone, Debug)]
pub enum UrlMatcher {
    Glob(Arc<Minimatch>),
    Regex(Regex),
    RegexCrate(regex::Regex),
}

impl UrlMatcher {
    pub fn compile(pattern: &UrlPattern) -> Result<Self, PatternError> {
        match pattern {
            UrlPattern::Glob(glob) => {
                let trimmed = js::trim(glob);
                if trimmed.is_empty() {
                    return Err(PatternError::EmptyGlob(glob.clone()));
                }
                Ok(UrlMatcher::Glob(Arc::new(Minimatch::new(trimmed, true))))
            }
            UrlPattern::Regex(regex) => Ok(UrlMatcher::Regex(regex.clone())),
            UrlPattern::RegexCrate(regex) => Ok(UrlMatcher::RegexCrate(regex.clone())),
        }
    }

    pub fn is_match(&self, url: &str) -> bool {
        match self {
            UrlMatcher::Glob(glob) => glob.is_match(url),
            // An error means the backtracking limit was hit, where JS would run on: no match.
            UrlMatcher::Regex(regex) => regex.is_match(url).unwrap_or(false),
            UrlMatcher::RegexCrate(regex) => regex.is_match(url),
        }
    }
}

/// Compiled `include` and `exclude` lists. A URL passes when it matches no `exclude` pattern and,
/// if any `include` patterns are given, at least one of them.
#[derive(Clone, Debug, Default)]
pub struct UrlFilter {
    include: Vec<UrlMatcher>,
    exclude: Vec<UrlMatcher>,
}

impl UrlFilter {
    /// Empty globs are left out, as in JS.
    pub fn new(include: &[UrlPattern], exclude: &[UrlPattern]) -> Result<Self, PatternError> {
        let compile = |patterns: &[UrlPattern]| {
            patterns
                .iter()
                .filter(|pattern| !matches!(pattern, UrlPattern::Glob(glob) if js::trim(glob).is_empty()))
                .map(UrlMatcher::compile)
                .collect::<Result<Vec<_>, _>>()
        };
        Ok(UrlFilter { include: compile(include)?, exclude: compile(exclude)? })
    }

    pub fn is_allowed(&self, url: &str) -> bool {
        if self.exclude.iter().any(|m| m.is_match(url)) {
            return false;
        }
        self.include.is_empty() || self.include.iter().any(|m| m.is_match(url))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn globs_behave_like_minimatch() {
        let filter = UrlFilter::new(&["http{s,}://example.com/**".into()], &["**/*.pdf".into()]).unwrap();
        assert!(filter.is_allowed("https://example.com/a/b"));
        assert!(filter.is_allowed("http://EXAMPLE.com/a"));
        assert!(!filter.is_allowed("https://example.com/a/file.pdf"));
        assert!(!filter.is_allowed("https://other.com/a"));

        let single = UrlFilter::new(&["https://example.com/*".into()], &[]).unwrap();
        assert!(single.is_allowed("https://example.com/a"));
        assert!(!single.is_allowed("https://example.com/a/b"));
    }

    #[test]
    fn regex_patterns_take_js_syntax() {
        // Look-ahead and backreferences, as in a JS `RegExp`.
        let filter = UrlFilter::new(
            &[UrlPattern::regex(r"/product/(?!draft-)\w+$").unwrap(), UrlPattern::regex(r"/(\w+)/\1/").unwrap()],
            &[],
        )
        .unwrap();
        assert!(filter.is_allowed("https://shop.dev/product/shoe"));
        assert!(!filter.is_allowed("https://shop.dev/product/draft-shoe"));
        assert!(filter.is_allowed("https://shop.dev/twice/twice/x"));
        assert!(!filter.is_allowed("https://shop.dev/once/twice/x"));
        // A pattern of the regex crate still converts.
        let plain: UrlPattern = regex::Regex::new(r"\.pdf$").unwrap().into();
        assert!(UrlFilter::new(&[plain], &[]).unwrap().is_allowed("https://a.dev/f.pdf"));
    }

    #[test]
    fn regex_patterns() {
        let filter = UrlFilter::new(&[UrlPattern::regex(r"/product/\d+$").unwrap()], &[]).unwrap();
        assert!(filter.is_allowed("https://shop.dev/product/42"));
        assert!(!filter.is_allowed("https://shop.dev/product/abc"));
    }

    #[test]
    fn empty_globs_are_left_out_as_in_js() {
        let filter = UrlFilter::new(&["  ".into()], &[]).unwrap();
        assert!(filter.is_allowed("https://any.dev/"), "no include filter is left");
        assert!(UrlMatcher::compile(&"  ".into()).is_err());
    }

    /// The results of `new RegExp(pattern).test(url)` in Node.
    #[test]
    fn regexes_are_javascript_regexes() {
        for (pattern, url, expected) in [
            (r"^https://e\.com/\d+$", "https://e.com/\u{661}", false),
            (r"\w+$", "https://e.com/\u{e9}", false),
            (r"\be", "https://\u{e9}e.com/", true),
            (r"/a[^]*b", "https://e.com/a/x\nb", true),
            (r"a[]", "https://e.com/a", false),
            (r"[[]x", "https://e.com/[x", true),
            (r"[a&&b]", "https://e.com/&", true),
            (r"[\d-x]", "https://x.test/-", true),
            (r"^[\W\d]$", "-", true),
            (r"^[^\W\d]$", "-", false),
            (r"\cA", "https://e.com/\u{1}", true),
            (r"/p/{id}", "https://e.com/p/{id}", true),
            (r"a{,3}", "aaa", false),
            (r"/a{2}$", "https://e.com/aa", true),
            (r"\ud83d\ude00", "https://e.com/\u{1f600}", true),
            (r"(?<y>\d{4})/\k<y>", "https://e.com/2024/2024", true),
            (r"(?i)/(a)\1\1$", "https://e.com/aAa", true),
            (r"^(?:(a)|b)\1$", "b", true),
            (r"^(?:(?<x>a)|b)\k<x>$", "ba", false),
            (r"(?i)/BLOG/", "https://e.com/blog/", true),
            (r"(?s)a.b", "a\nb", true),
        ] {
            let filter = UrlFilter::new(&[UrlPattern::regex(pattern).unwrap()], &[]).unwrap();
            assert_eq!(filter.is_allowed(url), expected, "{pattern} on {url}");
        }
        for (pattern, message) in
            [(r"\p{L}", r"\p"), (r"\Ahttps", r"\A"), ("[z-a]", "range"), ("(?x) a", "(?x"), ("[a", "class")]
        {
            let error = UrlPattern::regex(pattern).unwrap_err().to_string();
            assert!(error.contains(message), "{pattern}: {error}");
        }
    }

    #[test]
    fn globs_are_trimmed_as_javascript_trims() {
        let include = [UrlPattern::glob("\u{feff}https://a.test/*\u{feff}"), UrlPattern::glob("\u{feff}")];
        let filter = UrlFilter::new(&include, &[]).unwrap();
        assert!(filter.is_allowed("https://a.test/x"));
        assert!(!filter.is_allowed("https://b.test/x"));
    }
}
