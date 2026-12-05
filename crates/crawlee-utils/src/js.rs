//! Conversions that behave like their JavaScript counterparts, where Crawlee for JS relies on them.

use std::cmp::Ordering;

/// `Number(text)` of JavaScript: `None` for `NaN`.
pub(crate) fn number(text: &str) -> Option<f64> {
    let text = text.trim();
    if text.is_empty() {
        return Some(0.0);
    }
    if let Some(hex) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
        return u64::from_str_radix(hex, 16).ok().map(|n| n as f64);
    }
    match text {
        "Infinity" | "+Infinity" => return Some(f64::INFINITY),
        "-Infinity" => return Some(f64::NEG_INFINITY),
        _ => {}
    }
    // Rust accepts `inf` and `nan`, which JavaScript does not.
    let digits = text.trim_start_matches(['+', '-']);
    if digits.starts_with(|c: char| c.is_ascii_digit() || c == '.') { text.parse().ok() } else { None }
}

/// `String(n)` of JavaScript: the shortest digits that read back as `n`, in exponent form from
/// 1e21 up and below 1e-6.
pub fn number_to_string(n: f64) -> String {
    if n.is_nan() {
        return "NaN".to_owned();
    }
    if n.is_infinite() {
        return if n > 0.0 { "Infinity" } else { "-Infinity" }.to_owned();
    }
    if n == 0.0 {
        return "0".to_owned();
    }
    let magnitude = n.abs();
    if (1e-6..1e21).contains(&magnitude) {
        return format!("{n}");
    }
    let formatted = format!("{n:e}");
    match formatted.split_once('e') {
        Some((mantissa, exponent)) if !exponent.starts_with('-') => format!("{mantissa}e+{exponent}"),
        _ => formatted,
    }
}

/// Whether `c` is whitespace for JavaScript's `\s` and `String.prototype.trim`: Unicode
/// `White_Space` and the byte order mark, which Rust's `char::is_whitespace` leaves out.
pub fn is_whitespace(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n' | '\u{b}' | '\u{c}' | '\r' | ' ' | '\u{a0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}'
    )
}

/// `text.trim()` of JavaScript.
pub fn trim(text: &str) -> &str {
    text.trim_matches(is_whitespace)
}

/// `text.replace(/\s+/g, ' ')` of JavaScript.
pub fn collapse_whitespace(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut in_space = false;
    for c in text.chars() {
        if is_whitespace(c) {
            if !in_space {
                out.push(' ');
            }
            in_space = true;
        } else {
            out.push(c);
            in_space = false;
        }
    }
    out
}

/// `decodeURIComponent(text)` of JavaScript: `None` where it throws (a `%` not followed by two
/// hex digits, or escapes that are not UTF-8).
pub fn decode_uri_component(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = bytes.get(i + 1..i + 3)?;
            let hex = std::str::from_utf8(hex).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok().filter(|_| hex.bytes().all(|b| b.is_ascii_hexdigit()))?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// The order of JavaScript's default `Array.prototype.sort()` on strings: by UTF-16 code units.
pub fn compare_utf16(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// The character class of JavaScript's `\s`, for a Rust regular expression.
const WHITESPACE_CLASS: &str =
    r"\t\n\x0B\x0C\r \u{A0}\u{1680}\u{2000}-\u{200A}\u{2028}\u{2029}\u{202F}\u{205F}\u{3000}\u{FEFF}";

/// Translates the source of a JavaScript regular expression without the `u` flag into the
/// syntax of `fancy_regex`, keeping its meaning: `\w`, `\d` and `\s` keep their JavaScript sets
/// (ASCII word characters and digits, JavaScript whitespace), `.` excludes every line
/// terminator, and escaped punctuation is a literal. `case_insensitive` is the `i` flag.
pub fn translate_regex(source: &str, case_insensitive: bool) -> String {
    let mut out = String::with_capacity(source.len() * 2);
    if case_insensitive {
        out.push_str("(?i)");
    }
    let mut chars = source.chars();
    let mut in_class = false;
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                let Some(next) = chars.next() else {
                    out.push_str("\\\\");
                    break;
                };
                let set = match next {
                    'w' => Some((false, "0-9A-Za-z_")),
                    'W' => Some((true, "0-9A-Za-z_")),
                    'd' => Some((false, "0-9")),
                    'D' => Some((true, "0-9")),
                    's' => Some((false, WHITESPACE_CLASS)),
                    'S' => Some((true, WHITESPACE_CLASS)),
                    _ => None,
                };
                match set {
                    // Inside a class, only the positive sets can be spliced in.
                    Some((false, set)) if in_class => out.push_str(set),
                    Some((negated, set)) if !in_class => {
                        out.push_str(if negated { "[^" } else { "[" });
                        out.push_str(set);
                        out.push(']');
                    }
                    _ if next.is_ascii_punctuation() => {
                        // `\/`, `\'` and the like are literals in JavaScript.
                        let escaped = regex_syntax_escape(next);
                        if in_class && next == '-' {
                            out.push_str("\\-");
                        } else {
                            out.push_str(&escaped);
                        }
                    }
                    _ => {
                        out.push('\\');
                        out.push(next);
                    }
                }
            }
            '[' if !in_class => {
                in_class = true;
                out.push('[');
                // A leading `]` or `^]` is no literal in JavaScript, but it does not occur in
                // the expressions this translates.
            }
            ']' if in_class => {
                in_class = false;
                out.push(']');
            }
            '.' if !in_class => out.push_str(r"[^\n\r\u{2028}\u{2029}]"),
            '[' | '&' | '~' | '-' if in_class => {
                // Characters Rust's class syntax gives a meaning JavaScript's does not.
                if c == '-' {
                    out.push('-');
                } else {
                    out.push('\\');
                    out.push(c);
                }
            }
            _ => out.push(c),
        }
    }
    out
}

/// `c` as a literal in a Rust regular expression.
fn regex_syntax_escape(c: char) -> String {
    let mut buf = [0; 4];
    let text = c.encode_utf8(&mut buf);
    let mut escaped = String::new();
    for c in text.chars() {
        if "\\.+*?()|[]{}^$#&-~".contains(c) {
            escaped.push('\\');
        }
        escaped.push(c);
    }
    escaped
}

/// A JavaScript regular expression (without the `u` flag) compiled with `fancy_regex`, with a
/// backtracking budget large enough for whole pages.
pub fn regex(source: &str, case_insensitive: bool) -> fancy_regex::Regex {
    fancy_regex::RegexBuilder::new(&translate_regex(source, case_insensitive))
        .backtrack_limit(100_000_000)
        .build()
        .unwrap_or_else(|err| panic!("invalid JavaScript regular expression /{source}/: {err}"))
}

#[cfg(test)]
mod tests {
    #[test]
    fn numbers_are_written_as_javascript_writes_them() {
        for (n, text) in [
            (5.0, "5"),
            (-0.0, "0"),
            (1.5, "1.5"),
            (1e20, "100000000000000000000"),
            (1e21, "1e+21"),
            (1.5e-7, "1.5e-7"),
            (0.000001, "0.000001"),
            (12345678901234567890.0, "12345678901234567000"),
            (-2.5e30, "-2.5e+30"),
        ] {
            assert_eq!(number_to_string(n), text);
        }
    }

    use super::*;

    #[test]
    fn number_like_javascript() {
        assert_eq!(number(""), Some(0.0));
        assert_eq!(number(" 1.5 "), Some(1.5));
        assert_eq!(number("0x1A"), Some(26.0));
        assert_eq!(number("1e2"), Some(100.0));
        assert_eq!(number("inf"), None);
        assert_eq!(number("abc"), None);
    }

    #[test]
    fn whitespace_like_javascript() {
        assert_eq!(trim("\u{feff} a b\u{a0}\n"), "a b");
        assert_eq!(collapse_whitespace(" a \t\n b\u{2028}"), " a b ");
    }

    #[test]
    fn decode_uri_component_like_javascript() {
        assert_eq!(decode_uri_component("a%20b%C3%A9").as_deref(), Some("a bé"));
        assert_eq!(decode_uri_component("100%"), None);
        assert_eq!(decode_uri_component("%zz"), None);
        assert_eq!(decode_uri_component("%C3"), None);
        assert_eq!(decode_uri_component("%2B+"), Some("++".to_owned()));
    }

    #[test]
    fn utf16_order() {
        assert_eq!(compare_utf16("\u{1F600}", "\u{FF5E}"), Ordering::Less);
        assert_eq!(compare_utf16("a", "b"), Ordering::Less);
    }

    #[test]
    fn translated_regexes_keep_their_javascript_meaning() {
        let re = regex(r"(?<!\w)x\.com\/([a-z0-9\-_%=]{2,5})(?![a-z])", true);
        assert_eq!(
            re.find("éx.com/AB").unwrap().map(|m| m.as_str()),
            Some("x.com/AB"),
            "é is no JavaScript word character"
        );
        assert!(re.find("ax.com/ab").unwrap().is_none());
        assert!(regex("a.b", false).find("a\rb").unwrap().is_none());
        assert!(regex(r#"[\'\"\?\.\/]"#, false).is_match("/").unwrap());
        assert!(regex(r"\s", false).is_match("\u{feff}").unwrap());
        assert!(!regex(r"\d", false).is_match("\u{661}").unwrap());
    }
}
