//! robots.txt parsing and matching, a port of the `robots-parser` package (3.1.3) that Crawlee for
//! JS uses (`RobotsTxtFile`).
//!
//! - **Groups.** A group is the `User-agent` lines before its rules; only an `Allow` or `Disallow`
//!   line ends one (RFC 9309), and a `User-agent` line makes its group even without rules.
//!   `Crawl-delay` keeps the older grouping, where any other line ends the `User-agent` lines.
//!   The group of the user agent's product token applies, otherwise the `*` group.
//! - **Product tokens.** Lowercased, and only the leading letters, `_` and `-`: `MyBot/1.0` and
//!   `mybot2` are both `mybot`. A name that does not start with one (`360Spider`, `*bot`) is kept up
//!   to its version or first space, and matches only itself.
//! - **Matching.** The longest matching pattern wins, and `Allow` wins a tie. Patterns support
//!   `*` wildcards and a trailing `$` anchor; a `*` or `$` in a URL is literal, and matches `%2A`
//!   or `%24` of a pattern (RFC 9309, 2.2.3). `/robots.txt` itself is always allowed.
//! - **Normalization.** Patterns and paths alike: escapes of unreserved characters are decoded
//!   (`%7E` is `~`), other escapes uppercased, and non-ASCII, controls, space and
//!   `` "'<>\^`{|} `` percent-encoded.
//! - **Other origins.** A URL of another origin (scheme, host or port) is not covered by the file,
//!   and counts as allowed.
//! - **Size.** Only the first 2,097,152 UTF-16 units of the file are read.

use std::collections::{HashMap, HashSet};

use url::Url;

use crate::js::{is_whitespace, number, trim};
use crate::url::{EnqueueStrategy, filter_url};

/// How much of a file is read, in UTF-16 units (`contents.substring(0, 2097152)`).
const PARSE_LIMIT: usize = 2_097_152;

#[derive(Clone, Debug, PartialEq)]
struct Rule {
    /// Normalized, so ASCII.
    pattern: String,
    allow: bool,
}

/// What applies to one user agent.
#[derive(Clone, Debug, Default, PartialEq)]
struct Group {
    /// Indexes into [`RobotsTxt::rules`]. The user agents of a group share its rules, as copies
    /// would take user agents times rules of memory.
    rules: Vec<usize>,
    crawl_delay: Option<f64>,
}

/// A parsed robots.txt file.
#[derive(Clone, Debug, PartialEq)]
pub struct RobotsTxt {
    url: String,
    origin: Option<(String, String, u16)>,
    groups: HashMap<String, Group>,
    /// The rules of each group of the file.
    rules: Vec<Vec<Rule>>,
    sitemaps: Vec<String>,
}

fn origin_of(url: &Url) -> Option<(String, String, u16)> {
    Some((url.scheme().to_owned(), url.host_str()?.to_owned(), url.port_or_known_default()?))
}

/// The product token of a user agent, lowercased: its leading letters, `_` and `-`. A name that
/// does not start with one is kept as it is up to its version or first space, so that it matches
/// only itself, and not another such name or the `*` group.
fn format_user_agent(user_agent: &str) -> String {
    let lower = trim(user_agent).to_lowercase();
    let name = match lower.find(|c: char| is_whitespace(c) || c == '/') {
        Some(0) | None => &lower[..],
        Some(end) => &lower[..end],
    };
    match name.find(|c: char| !(c.is_ascii_alphabetic() || c == '_' || c == '-')) {
        Some(0) | None => name.to_owned(),
        Some(end) => name[..end].to_owned(),
    }
}

fn is_unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~')
}

/// Characters `normaliseEncoding` percent-encodes: non-ASCII, controls, space and
/// `` "'<>\^`{|} ``.
fn needs_encoding(byte: u8) -> bool {
    !byte.is_ascii() || byte <= 0x20 || byte == 0x7f || b"\"'<>\\^`{|}".contains(&byte)
}

fn upper_hex(byte: u8) -> [u8; 2] {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    [HEX[usize::from(byte >> 4)], HEX[usize::from(byte & 0xf)]]
}

fn hex_value(byte: u8) -> Option<u8> {
    char::from(byte).to_digit(16).and_then(|digit| u8::try_from(digit).ok())
}

/// `normaliseEncoding` of robots-parser, for patterns and paths: escapes of unreserved characters
/// are decoded and the others uppercased (`safeDecodeURI`), then the characters of
/// [`needs_encoding`] are percent-encoded (as UTF-8, by `encodeURIComponent`).
fn normalise_encoding(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut out = String::with_capacity(path.len());
    let mut i = 0;
    while i < bytes.len() {
        let byte = bytes[i];
        if byte == b'%'
            && let Some(high) = bytes.get(i + 1).copied().and_then(hex_value)
            && let Some(low) = bytes.get(i + 2).copied().and_then(hex_value)
        {
            let decoded = high << 4 | low;
            if is_unreserved(decoded) {
                out.push(char::from(decoded));
            } else {
                out.push('%');
                out.push(char::from(bytes[i + 1].to_ascii_uppercase()));
                out.push(char::from(bytes[i + 2].to_ascii_uppercase()));
            }
            i += 3;
        } else if needs_encoding(byte) {
            let [high, low] = upper_hex(byte);
            out.push('%');
            out.push(char::from(high));
            out.push(char::from(low));
            i += 1;
        } else {
            out.push(char::from(byte));
            i += 1;
        }
    }
    out
}

/// The pattern of a rule, normalized. Only a `$` at its end is special; any other is encoded, as
/// that of a path is.
fn rule_pattern(value: &str) -> String {
    let pattern = normalise_encoding(value);
    match pattern.strip_suffix('$') {
        Some(rest) => rest.replace('$', "%24") + "$",
        None => pattern.replace('$', "%24"),
    }
}

/// Whether `pattern` (with `*` and a trailing `$`) matches the start of `path`: the parts between
/// the wildcards are found one after another, each at its first place after the one before.
fn matches(pattern: &str, path: &str) -> bool {
    let anchored = pattern.ends_with('$');
    let pattern = pattern.strip_suffix('$').unwrap_or(pattern);
    let parts: Vec<&str> = pattern.split('*').collect();
    if anchored && parts.len() == 1 {
        return path == parts[0];
    }
    if !path.starts_with(parts[0]) {
        return false;
    }
    if anchored && !path.ends_with(parts[parts.len() - 1]) {
        return false;
    }
    let mut index = parts[0].len();
    for part in &parts[1..] {
        match path[index..].find(part) {
            Some(found) => index += found + part.len(),
            None => return false,
        }
    }
    true
}

/// The first [`PARSE_LIMIT`] UTF-16 units of `content` (a pair it would split is left out).
fn parse_limited(content: &str) -> &str {
    if content.len() <= PARSE_LIMIT {
        return content;
    }
    let mut units = 0;
    for (index, c) in content.char_indices() {
        units += c.len_utf16();
        if units > PARSE_LIMIT {
            return &content[..index];
        }
    }
    content
}

impl RobotsTxt {
    /// Parses `content`, the robots.txt served at `robots_url`.
    pub fn parse(robots_url: &str, content: &str) -> Self {
        let parsed = Url::parse(robots_url).ok();
        let mut robots = RobotsTxt {
            url: robots_url.to_owned(),
            origin: parsed.as_ref().and_then(origin_of),
            groups: HashMap::new(),
            rules: Vec::new(),
            sitemaps: Vec::new(),
        };

        // The user agents of the rules, and those of the other directives (`crawl-delay`).
        // Sets, so that repeating a user agent in a group has no effect.
        let mut user_agents: HashSet<String> = HashSet::new();
        let mut other_user_agents: HashSet<String> = HashSet::new();
        // The index of the group's rules, once it has one.
        let mut group_rules: Option<usize> = None;
        // The last valid `crawl-delay` of the group, set once at its end.
        let mut crawl_delay: Option<f64> = None;
        let mut group_ended = true;
        let mut other_group_ended = true;
        let content = parse_limited(content);
        for line in content.split("\r\n").flat_map(|l| l.split('\r')).flat_map(|l| l.split('\n')) {
            let line = line.find('#').map_or(line, |comment| &line[..comment]);
            let Some((key, value)) = line.split_once(':') else { continue };
            let (key, value) = (trim(key), trim(value));
            if key.is_empty() {
                continue;
            }
            let key = key.to_lowercase();
            match key.as_str() {
                "user-agent" => {
                    if group_ended {
                        user_agents.clear();
                        group_rules = None;
                    }
                    if other_group_ended {
                        robots.set_crawl_delay(&mut other_user_agents, &mut crawl_delay);
                    }
                    if !value.is_empty() {
                        let user_agent = format_user_agent(value);
                        robots.groups.entry(user_agent.clone()).or_default();
                        user_agents.insert(user_agent.clone());
                        other_user_agents.insert(user_agent);
                    }
                }
                "disallow" | "allow" if !value.is_empty() && !user_agents.is_empty() => {
                    let index = *group_rules.get_or_insert_with(|| {
                        let index = robots.rules.len();
                        robots.rules.push(Vec::new());
                        for agent in &user_agents {
                            robots.groups.entry(agent.clone()).or_default().rules.push(index);
                        }
                        index
                    });
                    robots.rules[index].push(Rule { pattern: rule_pattern(value), allow: key == "allow" });
                }
                "crawl-delay" => {
                    if let Some(delay) = number(value).filter(|delay| !delay.is_nan()) {
                        crawl_delay = Some(delay);
                    }
                }
                "sitemap" if !value.is_empty() => robots.sitemaps.push(value.to_owned()),
                _ => {}
            }
            match key.as_str() {
                "user-agent" => group_ended = false,
                "allow" | "disallow" => group_ended = true,
                _ => {}
            }
            other_group_ended = key != "user-agent";
        }
        robots.set_crawl_delay(&mut other_user_agents, &mut crawl_delay);
        robots
    }

    /// Ends a `crawl-delay` group: gives its delay, if any, to its user agents.
    fn set_crawl_delay(&mut self, user_agents: &mut HashSet<String>, crawl_delay: &mut Option<f64>) {
        let delay = crawl_delay.take();
        for agent in user_agents.drain() {
            if delay.is_some() {
                self.groups.entry(agent).or_default().crawl_delay = delay;
            }
        }
    }

    /// A file that allows everything, for a site without robots.txt.
    pub fn allow_all(robots_url: &str) -> Self {
        Self::parse(robots_url, "")
    }

    /// A file that disallows everything, for a site whose robots.txt is unreachable (5xx).
    pub fn disallow_all(robots_url: &str) -> Self {
        Self::parse(robots_url, "User-agent: *\nDisallow: /")
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    fn group(&self, user_agent: &str) -> Option<&Group> {
        let user_agent = if user_agent.is_empty() { "*" } else { user_agent };
        self.groups.get(&format_user_agent(user_agent)).or_else(|| self.groups.get("*"))
    }

    /// `Some(allowed)` when the file covers `url`, `None` for a URL of another origin.
    pub fn check(&self, url: &str, user_agent: &str) -> Option<bool> {
        let parsed = Url::parse(url).ok()?;
        if origin_of(&parsed) != self.origin {
            return None;
        }
        // An empty query keeps its `?`, so that `Disallow: /*?` covers `/a?`.
        let mut path = parsed.path().to_owned();
        if let Some(query) = parsed.query() {
            path.push('?');
            path.push_str(query);
        }
        // A `*` or `$` of a URL is literal: encoded, it matches what a pattern has for it.
        let path = normalise_encoding(&path).replace('*', "%2A").replace('$', "%24");
        if path == "/robots.txt" {
            return Some(true);
        }

        let groups = self.group(user_agent).map_or(&[][..], |group| &group.rules);
        let rules = groups.iter().flat_map(|&index| &self.rules[index]);
        let mut best: Option<&Rule> = None;
        for rule in rules.filter(|rule| matches(&rule.pattern, &path)) {
            best = match best {
                None => Some(rule),
                Some(current) if rule.pattern.len() > current.pattern.len() => Some(rule),
                Some(current) if rule.pattern.len() == current.pattern.len() && rule.allow && !current.allow => {
                    Some(rule)
                }
                keep => keep,
            };
        }
        Some(best.is_none_or(|rule| rule.allow))
    }

    /// Whether `user_agent` may crawl `url`; URLs the file does not cover are allowed.
    pub fn is_allowed(&self, url: &str, user_agent: &str) -> bool {
        self.check(url, user_agent).unwrap_or(true)
    }

    /// The `Crawl-delay` for `user_agent`, in seconds.
    pub fn crawl_delay(&self, user_agent: &str) -> Option<f64> {
        self.group(user_agent)?.crawl_delay
    }

    /// The `Sitemap:` URLs on the robots.txt's hostname, in file order (`getSitemaps()`, whose
    /// default strategy is `same-hostname`); the others are logged and left out. See
    /// [`sitemaps_matching`](Self::sitemaps_matching) for another strategy, such as `All`.
    pub fn sitemaps(&self) -> Vec<String> {
        self.sitemaps_matching(EnqueueStrategy::SameHostname)
    }

    /// The `Sitemap:` URLs that match `strategy` relative to the robots.txt URL
    /// (`getSitemaps({ enqueueStrategy })`); the others are logged and left out.
    pub fn sitemaps_matching(&self, strategy: EnqueueStrategy) -> Vec<String> {
        self.sitemaps
            .iter()
            .filter(|sitemap| match filter_url(sitemap, &self.url, strategy) {
                Ok(_) => true,
                Err(reason) => {
                    tracing::warn!("Skipping sitemap {sitemap} listed in robots.txt at {}: {reason}.", self.url);
                    false
                }
            })
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROBOTS: &str = "\
User-agent: *
Disallow: /private/
Allow: /private/public
Disallow: /*.pdf$
Crawl-delay: 2

User-agent: GoodBot/1.0
User-agent: other
Disallow:

Sitemap: https://example.com/sitemap.xml
";

    #[test]
    fn groups_rules_and_crawl_delay() {
        let robots = RobotsTxt::parse("https://example.com/robots.txt", ROBOTS);
        assert!(!robots.is_allowed("https://example.com/private/x", "*"));
        assert!(robots.is_allowed("https://example.com/private/public/x", "*"), "longer allow wins");
        assert!(!robots.is_allowed("https://example.com/a/b.pdf", "*"));
        assert!(robots.is_allowed("https://example.com/a/b.pdf?x", "*"), "$ anchors the end");
        assert!(robots.is_allowed("https://example.com/private/x", "GoodBot"), "own group, empty disallow");
        assert!(!robots.is_allowed("https://example.com/private/x", "SomeBot"), "falls back to *");
        assert_eq!(robots.crawl_delay("*"), Some(2.0));
        assert_eq!(robots.crawl_delay("goodbot"), None);
        assert_eq!(robots.check("http://example.com/private/x", "*"), None, "other scheme");
        assert_eq!(robots.check("https://example.com:8443/private/x", "*"), None, "other port");
        assert_eq!(robots.sitemaps(), ["https://example.com/sitemap.xml"]);
        let mixed = RobotsTxt::parse(
            "https://example.com/robots.txt",
            "Sitemap: https://example.com/a.xml\nSitemap: https://cdn.other.com/b.xml\n",
        );
        assert_eq!(mixed.sitemaps(), ["https://example.com/a.xml"], "same hostname by default, as in JS");
        assert_eq!(mixed.sitemaps_matching(EnqueueStrategy::All).len(), 2);
    }

    #[test]
    fn allow_wins_ties_and_encoding_is_normalised() {
        let robots = RobotsTxt::parse(
            "https://example.com/robots.txt",
            "User-agent: *\nDisallow: /page\nAllow: /page\nDisallow: /caf\u{e9}\nDisallow: /a%2fb",
        );
        assert!(robots.is_allowed("https://example.com/page", "*"));
        assert!(!robots.is_allowed("https://example.com/caf%C3%A9", "*"));
        assert!(!robots.is_allowed("https://example.com/a%2Fb", "*"));
    }

    #[test]
    fn wildcard_matching() {
        assert!(matches("/*/x", "/a/b/x"));
        assert!(matches("/a*", "/a"));
        assert!(!matches("/a$", "/ab"));
        assert!(matches("*", ""));
        assert!(matches("/a**b$", "/axxb"));
        assert!(!matches("/ab*b$", "/ab"), "the parts can't overlap");
        assert!(matches("/a$x", "/a$xy"), "a `$` inside is literal");
    }

    #[test]
    fn only_rules_end_a_group() {
        let robots = RobotsTxt::parse(
            "https://example.com/robots.txt",
            "User-agent: a\nCrawl-delay: 1\nUser-agent: b\nDisallow: /\nUser-agent: c",
        );
        assert!(!robots.is_allowed("https://example.com/x", "a"), "crawl-delay doesn't end the group");
        assert_eq!(robots.crawl_delay("a"), Some(1.0));
        assert_eq!(robots.crawl_delay("b"), None, "but it keeps its own grouping");
        assert!(robots.is_allowed("https://example.com/x", "c"), "a user agent without rules has a group");
    }

    #[test]
    fn product_tokens_and_escapes() {
        let robots = RobotsTxt::parse(
            "https://example.com/robots.txt",
            "User-agent: bot2\nDisallow: /\nUser-agent: *\nDisallow: /~user\nDisallow: /a[b\nDisallow: /q%3fx",
        );
        assert!(!robots.is_allowed("https://example.com/x", "bot1"), "bot1 and bot2 are both bot");
        assert!(!robots.is_allowed("https://example.com/%7Euser", "*"));
        assert!(!robots.is_allowed("https://example.com/a[b", "*"));
        assert!(!robots.is_allowed("https://example.com/q%3Fx", "*"));
        assert!(robots.is_allowed("https://example.com/q?x", "*"));
        assert_eq!(normalise_encoding("/caf\u{e9} %7e%2f\"x"), "/caf%C3%A9%20~%2F%22x");
    }

    /// robots-parser 3.1.3.
    #[test]
    fn names_without_a_product_token_match_only_themselves() {
        let robots = RobotsTxt::parse(
            "https://example.com/robots.txt",
            "User-agent: 360Spider/2.0\nDisallow: /a\nUser-agent: *bot\nDisallow: /b\nUser-agent: *\nDisallow: /c",
        );
        let blocked = |user_agent: &str| -> Vec<&str> {
            let paths = ["/a", "/b", "/c"].into_iter();
            paths.filter(|path| !robots.is_allowed(&format!("https://example.com{path}"), user_agent)).collect()
        };
        assert_eq!(blocked("360spider"), ["/a"]);
        assert_eq!(blocked("*Bot/1"), ["/b"], "not the `*` group");
        assert_eq!(blocked("123bot"), ["/c"], "not the group of another such name");
        assert_eq!(format_user_agent("/x"), "/x");
    }

    /// robots-parser 3.1.3.
    #[test]
    fn literal_specials_quotes_and_empty_queries() {
        let robots = RobotsTxt::parse(
            "https://example.com/robots.txt",
            "User-agent: *\nDisallow: /*?$\nDisallow: /it's\nDisallow: /star%2A\nDisallow: /cash%24\nDisallow: /a$b",
        );
        for path in ["/page?", "/it's", "/it%27s", "/star*", "/cash$", "/a$b", "/a%24b"] {
            assert!(!robots.is_allowed(&format!("https://example.com{path}"), "*"), "{path}");
        }
        for path in ["/page", "/page?x", "/star", "/cash"] {
            assert!(robots.is_allowed(&format!("https://example.com{path}"), "*"), "{path}");
        }
    }

    /// The user agents of a group share its rules (robots-parser 3.1.3): copies would take
    /// user agents times rules of memory.
    #[test]
    fn a_group_with_many_user_agents_and_rules_is_parsed_once() {
        let mut content = String::new();
        for n in 0..20_000 {
            content += &format!("User-agent: {n}\n");
        }
        for n in 0..20_000 {
            content += &format!("Disallow: /{n}$\nCrawl-delay: {n}\n");
        }
        let robots = RobotsTxt::parse("https://example.com/robots.txt", &content);
        assert_eq!(robots.rules.len(), 1);
        assert!(!robots.is_allowed("https://example.com/19999", "19999"));
        assert_eq!(robots.crawl_delay("0"), Some(19_999.0));
    }

    #[test]
    fn robots_txt_itself_is_allowed() {
        let robots = RobotsTxt::disallow_all("https://example.com/robots.txt");
        assert!(robots.is_allowed("https://example.com/robots.txt", "*"));
        assert!(!robots.is_allowed("https://example.com/robots.txt?x", "*"));
    }

    #[test]
    fn only_the_start_of_a_long_file_is_read() {
        let content = format!("User-agent: *\n{}\nDisallow: /", "#".repeat(PARSE_LIMIT));
        assert!(RobotsTxt::parse("https://example.com/robots.txt", &content).is_allowed("https://example.com/x", "*"));
        assert_eq!(parse_limited(&"\u{1F600}".repeat(PARSE_LIMIT)).chars().count(), PARSE_LIMIT / 2);
    }
}
