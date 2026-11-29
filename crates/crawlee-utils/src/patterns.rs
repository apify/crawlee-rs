//! `include` / `exclude` URL patterns for `enqueue_links`.

use std::sync::Arc;

use fancy_regex::Regex;

use crate::minimatch::Minimatch;

/// A URL pattern: a glob or a regular expression.
///
/// Globs are matched as Crawlee for JS matches them, with minimatch and `nocase` (see
/// [`crate::minimatch`]): `*` stays within one path segment, `**` spans segments, `{a,b}` and
/// `{1..3}` expand, extglobs and classes work, a leading `!` negates, and wildcards do not match a
/// leading `.` of a segment.
///
/// Regular expressions take the syntax of a JS `RegExp`, look-around and backreferences included
/// (`fancy-regex`, which leaves patterns without them to the `regex` crate).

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

    pub fn regex(pattern: &str) -> Result<Self, fancy_regex::Error> {
        Ok(UrlPattern::Regex(Regex::new(pattern)?))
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
                let trimmed = glob.trim();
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
                .filter(|pattern| !matches!(pattern, UrlPattern::Glob(glob) if glob.trim().is_empty()))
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
}
