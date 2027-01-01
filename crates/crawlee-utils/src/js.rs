//! Conversions that behave like their JavaScript counterparts, where Crawlee for JS relies on them.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::LazyLock;

pub use crate::date::parse_date;

/// `Number(text)` of JavaScript: `None` for `NaN`.
pub(crate) fn number(text: &str) -> Option<f64> {
    let text = trim(text);
    if text.is_empty() {
        return Some(0.0);
    }
    for (prefix, radix) in [("0x", 16), ("0o", 8), ("0b", 2)] {
        if let Some((start, digits)) = text.split_at_checked(2)
            && start.eq_ignore_ascii_case(prefix)
        {
            // `from_str_radix` takes a sign, which JavaScript does not accept here.
            return u64::from_str_radix(digits, radix).ok().filter(|_| !digits.starts_with('+')).map(|n| n as f64);
        }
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

/// JavaScript's `Canonicalize` for the `i` flag without `u`: the upper case of `c` when that is
/// a single character and does not take a non-ASCII character to ASCII, else `c` itself.
fn canonicalize(c: char) -> char {
    let mut upper = c.to_uppercase();
    match (upper.next(), upper.next()) {
        (Some(u), None) if c.is_ascii() || !u.is_ascii() => u,
        _ => c,
    }
}

/// For each character that matches others under the `i` flag without `u`, every character it
/// matches (itself included). Only BMP characters fold: without `u`, JavaScript sees a
/// supplementary character as two surrogates, which fold to themselves.
static CASE_CLASSES: LazyLock<HashMap<char, Vec<char>>> = LazyLock::new(|| {
    let mut by_canonical: HashMap<char, Vec<char>> = HashMap::new();
    for c in (0..=0xFFFF).filter_map(char::from_u32) {
        by_canonical.entry(canonicalize(c)).or_default().push(c);
    }
    let mut classes = HashMap::new();
    for class in by_canonical.into_values().filter(|class| class.len() > 1) {
        for &c in &class {
            classes.insert(c, class.clone());
        }
    }
    classes
});

/// The characters `c` matches under the `i` flag without `u`, other than itself.
fn case_variants(c: char) -> impl Iterator<Item = char> {
    CASE_CLASSES.get(&c).into_iter().flatten().copied().filter(move |&other| other != c)
}

/// Translates the source of a JavaScript regular expression without the `u` flag into the
/// syntax of `fancy_regex`, keeping its meaning: `\w`, `\d` and `\s` keep their JavaScript sets
/// (ASCII word characters and digits, JavaScript whitespace), `.` excludes every line
/// terminator, and escaped punctuation is a literal. `case_insensitive` is the `i` flag, which
/// folds case as JavaScript does without `u`: a literal letter also matches the letters with the
/// same upper case, but the Kelvin sign and the long `ſ` match no ASCII letter.
///
/// A source that cannot be translated is returned as it is; [`parse_regex`] says what is wrong.
pub fn translate_regex(source: &str, case_insensitive: bool) -> String {
    translate(source, case_insensitive, false).unwrap_or_else(|_| source.to_owned())
}

/// See [`translate_regex`]; `dot_all` is the `s` flag. The error says what JavaScript does not
/// accept, or what has no translation.
fn translate(source: &str, case_insensitive: bool, dot_all: bool) -> Result<String, String> {
    let mut out = String::with_capacity(source.len() * 2);
    let mut chars = source.chars();
    let mut in_class = false;
    'chars: while let Some(c) = chars.next() {
        let (literal, escaped) = match c {
            '\\' => {
                let Some(next) = chars.next() else {
                    return Err(r"\ at the end of the pattern".to_owned());
                };
                if let Some((negated, set)) = class_escape(next) {
                    match (in_class, negated) {
                        // Inside a class, a positive set is spliced in and a negated one nested.
                        (true, false) => out.push_str(set),
                        (false, _) | (true, true) => {
                            out.push_str(if negated { "[^" } else { "[" });
                            out.push_str(set);
                            out.push(']');
                        }
                    }
                    continue;
                }
                match escaped_literal(next, &mut chars, in_class) {
                    Some(literal) => (literal, true),
                    None if !in_class && matches!(next, 'b' | 'B') => {
                        // The boundaries of ASCII words.
                        out.push_str(if next == 'b' { WORD_BOUNDARY } else { NO_WORD_BOUNDARY });
                        continue;
                    }
                    None if !in_class && matches!(next, 'k' | '1'..='9') => {
                        // The rest of a backreference, which is no pattern.
                        let rest = chars.as_str();
                        let end = match next {
                            'k' => rest.find('>').map_or(0, |end| end + 1),
                            _ => rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len()),
                        };
                        let (group, rest_of_it) = (format!("{next}{}", &rest[..end]), &rest[..end]);
                        let flag = if case_insensitive { "i" } else { "" };
                        // A group that took no part in the match refers to an empty text.
                        let name = if next == 'k' { rest_of_it } else { &group };
                        out.push_str(&format!(r"(?{flag}:(?({name})\{group}|))"));
                        chars = rest[end..].chars();
                        continue;
                    }
                    None => return Err(format!(r"\{next} is no escape of a JavaScript pattern without the u flag")),
                }
            }
            '[' if !in_class => {
                // A `]` right after the `[` or `[^` ends the class: it matches nothing, or anything.
                for (empty, class) in [("]", r"[^\s\S]"), ("^]", r"[\s\S]")] {
                    if let Some(rest) = chars.as_str().strip_prefix(empty) {
                        out.push_str(class);
                        chars = rest.chars();
                        continue 'chars;
                    }
                }
                in_class = true;
                out.push('[');
                if chars.as_str().starts_with('^') {
                    chars.next();
                    out.push('^');
                }
                continue;
            }
            ']' if in_class => {
                in_class = false;
                out.push(']');
                continue;
            }
            '.' if !in_class => {
                out.push_str(if dot_all { r"[\s\S]" } else { r"[^\n\r\u{2028}\u{2029}]" });
                continue;
            }
            '(' if !in_class && chars.as_str().starts_with('?') => {
                let group = &chars.as_str()[1..];
                if !group.starts_with([':', '=', '!', '<']) {
                    return Err(format!(
                        "(?{} is no group of a JavaScript pattern",
                        group.chars().next().unwrap_or(' ')
                    ));
                }
                out.push_str("(?");
                chars = group.chars();
                if group.starts_with('<') && !group.starts_with("<=") && !group.starts_with("<!") {
                    // The name of the group is no pattern.
                    let name = group.find('>').map_or("", |end| &group[..=end]);
                    out.push_str(name);
                    chars = group[name.len()..].chars();
                }
                continue;
            }
            // Braces that are no quantifier are literals.
            '{' if !in_class => match quantifier(chars.as_str()) {
                Some(quantifier) => {
                    out.push('{');
                    out.push_str(quantifier);
                    chars = chars.as_str()[quantifier.len()..].chars();
                    continue;
                }
                None => (c, true),
            },
            '}' | ']' if !in_class => (c, true),
            _ => (c, false),
        };
        if in_class {
            // A range `lo-hi`, or a single character.
            let mut range = literal..=literal;
            let mut ahead = chars.clone();
            if ahead.next() == Some('-') {
                let hi = match ahead.next() {
                    Some('\\') => ahead.next().and_then(|next| escaped_literal(next, &mut ahead, true)),
                    Some(']') | None => None,
                    hi => hi,
                };
                if let Some(hi) = hi {
                    if hi < literal {
                        return Err(format!("the range {literal}-{hi} of a character class is out of order"));
                    }
                    chars = ahead;
                    range = literal..=hi;
                }
            }
            out.push_str(&regex_syntax_escape(*range.start()));
            if range.end() != range.start() {
                out.push('-');
                out.push_str(&regex_syntax_escape(*range.end()));
            }
            if case_insensitive {
                // The class also matches the case variants of every character in it.
                for variant in range.clone().flat_map(case_variants) {
                    if !range.contains(&variant) {
                        out.push_str(&regex_syntax_escape(variant));
                    }
                }
            }
            continue;
        }
        let variants: Vec<char> = if case_insensitive { case_variants(literal).collect() } else { Vec::new() };
        if !variants.is_empty() {
            out.push('[');
            for c in std::iter::once(literal).chain(variants) {
                out.push_str(&regex_syntax_escape(c));
            }
            out.push(']');
        } else if escaped {
            out.push_str(&regex_syntax_escape(literal));
        } else {
            out.push(literal);
        }
    }
    if in_class {
        return Err("a character class is not closed".to_owned());
    }
    Ok(out)
}

/// The rest of the quantifier that `rest` continues after its `{` (`2,3}`), if it is one.
fn quantifier(rest: &str) -> Option<&str> {
    let end = rest.find('}')?;
    let (min, max) = rest[..end].split_once(',').unwrap_or((&rest[..end], ""));
    let digits = |text: &str| text.bytes().all(|b| b.is_ascii_digit());
    (!min.is_empty() && digits(min) && digits(max)).then(|| &rest[..=end])
}

/// `\b` and `\B` of JavaScript without the `u` flag: between ASCII word characters and others.
const WORD_BOUNDARY: &str = r"(?:(?<![0-9A-Za-z_])(?=[0-9A-Za-z_])|(?<=[0-9A-Za-z_])(?![0-9A-Za-z_]))";
const NO_WORD_BOUNDARY: &str = r"(?:(?<![0-9A-Za-z_])(?![0-9A-Za-z_])|(?<=[0-9A-Za-z_])(?=[0-9A-Za-z_]))";

/// The set of a JavaScript class escape (`\w`, `\d`, `\s` and their negations) without `u`, for
/// a Rust character class, with whether it is negated.
fn class_escape(c: char) -> Option<(bool, &'static str)> {
    Some(match c {
        'w' => (false, "0-9A-Za-z_"),
        'W' => (true, "0-9A-Za-z_"),
        'd' => (false, "0-9"),
        'D' => (true, "0-9"),
        's' => (false, WHITESPACE_CLASS),
        'S' => (true, WHITESPACE_CLASS),
        _ => return None,
    })
}

/// The character a JavaScript escape `\c…` stands for, consuming the rest of it from `rest`:
/// escaped punctuation (`\/`, `\'` and the like are literals), `\xHH`, `\uHHHH`, `\cX` and the
/// control escapes. `None` for an escape that is no single character (`\b`, a backreference).
fn escaped_literal(c: char, rest: &mut std::str::Chars<'_>, in_class: bool) -> Option<char> {
    let hex = |rest: &mut std::str::Chars<'_>, digits: usize| {
        let text = rest.as_str().get(..digits).filter(|text| text.bytes().all(|b| b.is_ascii_hexdigit()))?;
        let code = u32::from_str_radix(text, 16).ok()?;
        *rest = rest.as_str()[digits..].chars();
        Some(code)
    };
    match c {
        'x' => hex(rest, 2).and_then(char::from_u32),
        'u' => match hex(rest, 4)? {
            // The two escapes of a character above U+FFFF.
            high @ 0xD800..=0xDBFF if !in_class && rest.as_str().starts_with("\\u") => {
                rest.nth(1);
                let low = hex(rest, 4).filter(|low| (0xDC00..=0xDFFF).contains(low))?;
                char::from_u32(0x10000 + ((high - 0xD800) << 10) + (low - 0xDC00))
            }
            code => char::from_u32(code),
        },
        'c' => rest.next().filter(char::is_ascii_alphabetic).map(|letter| (letter as u8 % 32) as char),
        '0' if !rest.as_str().starts_with(|c: char| c.is_ascii_digit()) => Some('\0'),
        't' => Some('\t'),
        'n' => Some('\n'),
        'v' => Some('\x0B'),
        'f' => Some('\x0C'),
        'r' => Some('\r'),
        'b' if in_class => Some('\x08'),
        _ if c.is_ascii_punctuation() => Some(c),
        _ => None,
    }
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
    translate(source, case_insensitive, false)
        .and_then(|pattern| {
            let mut builder = fancy_regex::RegexBuilder::new(&pattern);
            builder.backtrack_limit(100_000_000).build().map_err(|err| err.to_string())
        })
        .unwrap_or_else(|err| panic!("invalid JavaScript regular expression /{source}/: {err}"))
}

/// `new RegExp(pattern)` of JavaScript, compiled with `fancy_regex`. The flags `i`, `m` and `s`
/// are given in front of the pattern: `(?i)` for `i`. Fails for an invalid pattern, and for what
/// `fancy_regex` cannot match; also for an escape JavaScript reads as the letter itself without
/// the `u` flag (`\p`, `\A`), which is hardly what was meant.
pub fn parse_regex(pattern: &str) -> Result<fancy_regex::Regex, fancy_regex::Error> {
    let (flags, source) = pattern
        .strip_prefix("(?")
        .and_then(|rest| rest.split_once(')'))
        .filter(|(flags, _)| !flags.is_empty() && flags.bytes().all(|flag| b"ims".contains(&flag)))
        .unwrap_or(("", pattern));
    let translated = translate(source, flags.contains('i'), flags.contains('s'))
        .map_err(|message| fancy_regex::Error::ParseError(0, fancy_regex::ParseError::GeneralParseError(message)))?;
    fancy_regex::Regex::new(&if flags.contains('m') { format!("(?m){translated}") } else { translated })
}

/// The array index a property key is (`"0"` to `"4294967294"`, written as JavaScript writes the
/// number), which JavaScript objects order before their other keys, ascending.
fn array_index(key: &str) -> Option<u32> {
    let canonical = key == "0" || (!key.starts_with('0') && key.len() <= 10);
    if !canonical || key.is_empty() || !key.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    key.parse::<u32>().ok().filter(|&index| index != u32::MAX)
}

/// Orders the keys of every object in `value` as a JavaScript object orders its properties
/// (`JSON.parse`, object literals): array indices first, ascending, then the other keys in the
/// order they came.
pub fn order_keys(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Array(items) => items.iter_mut().for_each(order_keys),
        serde_json::Value::Object(map) => {
            map.values_mut().for_each(order_keys);
            if map.keys().any(|key| array_index(key).is_some()) {
                let mut entries: Vec<_> = std::mem::take(map).into_iter().collect();
                entries.sort_by_key(|(key, _)| array_index(key).map_or((1, 0), |index| (0, index)));
                *map = entries.into_iter().collect();
            }
        }
        _ => {}
    }
}

/// Whether JSON text may have a key that is an array index (a quoted run of digits followed by
/// `:`), so that its keys may need [ordering](order_keys). A cheap scan: it may say yes for a
/// string value that looks like one, never no for such a key.
pub fn may_have_index_keys(json: &[u8]) -> bool {
    let mut rest = json;
    while let Some(quote) = rest.iter().position(|&b| b == b'"') {
        rest = &rest[quote + 1..];
        let digits = rest.iter().take_while(|b| b.is_ascii_digit()).count();
        if digits > 0 && rest.get(digits) == Some(&b'"') {
            let after = &rest[digits + 1..];
            if after.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b':') {
                return true;
            }
        }
    }
    false
}

/// A JSON formatter that writes floats as JavaScript does (`1` for `1.0`, `1e+21`), delegating
/// the rest to `F`.
struct JsNumbers<F>(F);

impl<F: serde_json::ser::Formatter> serde_json::ser::Formatter for JsNumbers<F> {
    fn write_f64<W: ?Sized + std::io::Write>(&mut self, writer: &mut W, value: f64) -> std::io::Result<()> {
        writer.write_all(number_to_string(value).as_bytes())
    }
    fn write_f32<W: ?Sized + std::io::Write>(&mut self, writer: &mut W, value: f32) -> std::io::Result<()> {
        // The shortest digits of the `f32`, as the number JavaScript would read them as.
        let value: f64 = value.to_string().parse().unwrap_or(f64::from(value));
        writer.write_all(number_to_string(value).as_bytes())
    }
    fn begin_array<W: ?Sized + std::io::Write>(&mut self, writer: &mut W) -> std::io::Result<()> {
        self.0.begin_array(writer)
    }
    fn end_array<W: ?Sized + std::io::Write>(&mut self, writer: &mut W) -> std::io::Result<()> {
        self.0.end_array(writer)
    }
    fn begin_array_value<W: ?Sized + std::io::Write>(&mut self, writer: &mut W, first: bool) -> std::io::Result<()> {
        self.0.begin_array_value(writer, first)
    }
    fn end_array_value<W: ?Sized + std::io::Write>(&mut self, writer: &mut W) -> std::io::Result<()> {
        self.0.end_array_value(writer)
    }
    fn begin_object<W: ?Sized + std::io::Write>(&mut self, writer: &mut W) -> std::io::Result<()> {
        self.0.begin_object(writer)
    }
    fn end_object<W: ?Sized + std::io::Write>(&mut self, writer: &mut W) -> std::io::Result<()> {
        self.0.end_object(writer)
    }
    fn begin_object_key<W: ?Sized + std::io::Write>(&mut self, writer: &mut W, first: bool) -> std::io::Result<()> {
        self.0.begin_object_key(writer, first)
    }
    fn end_object_key<W: ?Sized + std::io::Write>(&mut self, writer: &mut W) -> std::io::Result<()> {
        self.0.end_object_key(writer)
    }
    fn begin_object_value<W: ?Sized + std::io::Write>(&mut self, writer: &mut W) -> std::io::Result<()> {
        self.0.begin_object_value(writer)
    }
    fn end_object_value<W: ?Sized + std::io::Write>(&mut self, writer: &mut W) -> std::io::Result<()> {
        self.0.end_object_value(writer)
    }
}

/// `value` as JSON, its object keys in [JavaScript's order](order_keys) and its floats written
/// as JavaScript writes numbers, as `JSON.stringify` writes a JavaScript object; `pretty`
/// indents by two spaces, as `JSON.stringify(value, null, 2)`.
pub fn to_json<T: serde::Serialize + ?Sized>(value: &T, pretty: bool) -> serde_json::Result<Vec<u8>> {
    fn write<T: serde::Serialize + ?Sized>(value: &T, pretty: bool) -> serde_json::Result<Vec<u8>> {
        let mut out = Vec::with_capacity(128);
        if pretty {
            let formatter = JsNumbers(serde_json::ser::PrettyFormatter::new());
            value.serialize(&mut serde_json::Serializer::with_formatter(&mut out, formatter))?;
        } else {
            let formatter = JsNumbers(serde_json::ser::CompactFormatter);
            value.serialize(&mut serde_json::Serializer::with_formatter(&mut out, formatter))?;
        }
        Ok(out)
    }
    let json = write(value, pretty)?;
    if !may_have_index_keys(&json) {
        return Ok(json);
    }
    let mut value: serde_json::Value = serde_json::from_slice(&json)?;
    order_keys(&mut value);
    write(&value, pretty)
}

/// Parses JSON as `JSON.parse` does, with its object keys in [JavaScript's order](order_keys)
/// where the target keeps an order (`serde_json::Value`, `Map`, `IndexMap`). An escape of a lone
/// UTF-16 surrogate, which a JavaScript string holds, is U+FFFD, as such a string becomes when it
/// is written as UTF-8.
pub fn from_json<T: serde::de::DeserializeOwned>(json: &str) -> serde_json::Result<T> {
    fn parse<T: serde::de::DeserializeOwned>(json: &str) -> serde_json::Result<T> {
        if !may_have_index_keys(json.as_bytes()) {
            return serde_json::from_str(json);
        }
        let mut value: serde_json::Value = serde_json::from_str(json)?;
        order_keys(&mut value);
        serde_json::from_value(value)
    }
    parse(json).or_else(|err| match replace_lone_surrogates(json) {
        Some(json) => parse(&json),
        None => Err(err),
    })
}

/// `json` with each `\uXXXX` escape of a lone UTF-16 surrogate in its strings replaced by
/// `\ufffd`; `None` when it has none.
fn replace_lone_surrogates(json: &str) -> Option<String> {
    let bytes = json.as_bytes();
    let escape_at = |i: usize| -> Option<u16> {
        let hex = bytes.get(i..i + 6)?;
        if hex[0] != b'\\' || hex[1] != b'u' {
            return None;
        }
        u16::from_str_radix(std::str::from_utf8(&hex[2..]).ok()?, 16).ok()
    };
    let mut out: Option<String> = None;
    let (mut copied, mut i, mut in_string) = (0, 0, false);
    while i < bytes.len() {
        match bytes[i] {
            b'"' => in_string = !in_string,
            b'\\' if in_string => {
                let Some(unit) = escape_at(i) else {
                    i += 2;
                    continue;
                };
                let lone = match unit {
                    0xD800..=0xDBFF if escape_at(i + 6).is_some_and(|next| (0xDC00..=0xDFFF).contains(&next)) => {
                        i += 12;
                        continue;
                    }
                    0xD800..=0xDFFF => true,
                    _ => false,
                };
                if lone {
                    let out = out.get_or_insert_with(|| String::with_capacity(json.len()));
                    out.push_str(&json[copied..i]);
                    out.push_str("\\ufffd");
                    copied = i + 6;
                }
                i += 6;
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    let mut out = out?;
    out.push_str(&json[copied..]);
    Some(out)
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
    fn json_numbers_are_written_as_javascript_does() {
        let value = serde_json::json!({ "a": 1.0, "b": 1e21, "c": 0.1, "d": 1.5e-7, "e": 1e20, "f": 7, "g": -0.0 });
        let compact = String::from_utf8(to_json(&value, false).unwrap()).unwrap();
        assert_eq!(compact, r#"{"a":1,"b":1e+21,"c":0.1,"d":1.5e-7,"e":100000000000000000000,"f":7,"g":0}"#);
        let pretty = String::from_utf8(to_json(&serde_json::json!({ "a": [1.0, 2.5] }), true).unwrap()).unwrap();
        assert_eq!(pretty, "{\n  \"a\": [\n    1,\n    2.5\n  ]\n}");
        assert_eq!(String::from_utf8(to_json(&0.1f32, false).unwrap()).unwrap(), "0.1");
        assert_eq!(String::from_utf8(to_json(&f64::NAN, false).unwrap()).unwrap(), "null");
    }

    #[test]
    fn lone_surrogate_escapes_parse_as_replacement_characters() {
        let value: serde_json::Value =
            from_json(r#"{"a":"x\ud800y","b":"\udc00","c":"\ud83d\ude00","d":"\\ud800","\ud800":1}"#).unwrap();
        assert_eq!(
            value,
            serde_json::json!({"a": "x\u{FFFD}y", "b": "\u{FFFD}", "c": "\u{1F600}", "d": "\\ud800", "\u{FFFD}": 1})
        );
        assert_eq!(from_json::<String>(r#""\ud800\ud800\udc00""#).unwrap(), "\u{FFFD}\u{10000}");
        assert!(from_json::<serde_json::Value>(r#"{"a":"\ud800"#).is_err(), "other errors stay");
    }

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

    #[test]
    fn json_keys_are_ordered_as_javascript_orders_them() {
        let parsed: serde_json::Value =
            from_json(r#"{"b":1,"10":2,"a":{"2":0,"x":0,"1":0},"2":3,"01":4,"4294967295":5,"-1":6}"#).unwrap();
        assert_eq!(
            serde_json::to_string(&parsed).unwrap(),
            r#"{"2":3,"10":2,"b":1,"a":{"1":0,"2":0,"x":0},"01":4,"4294967295":5,"-1":6}"#
        );
        let written = to_json(&serde_json::json!({ "b": [{ "y": 1, "3": 2 }], "7": null }), false).unwrap();
        assert_eq!(String::from_utf8(written).unwrap(), r#"{"7":null,"b":[{"3":2,"y":1}]}"#);
        assert!(!may_have_index_keys(br#"{"a":"1","b":["2"]}"#));
    }

    #[test]
    fn case_insensitive_regexes_fold_case_as_javascript_does_without_u() {
        let letters = regex("^[a-z]+$", true);
        assert!(letters.is_match("AbZ").unwrap());
        assert!(!letters.is_match("\u{212A}").unwrap(), "the Kelvin sign is no k");
        assert!(!letters.is_match("\u{17F}").unwrap(), "the long s is no s");
        assert!(!regex("^k$", true).is_match("\u{212A}").unwrap());
        assert!(!regex("^S$", true).is_match("\u{17F}").unwrap());
        assert!(regex("^K$", true).is_match("k").unwrap());
        assert!(regex("^é$", true).is_match("É").unwrap());
        assert!(regex("^[à-é]$", true).is_match("É").unwrap());
        assert!(regex("^σ$", true).is_match("ς").unwrap());
        assert!(!regex("^ß$", true).is_match("\u{1E9E}").unwrap());
        assert!(!regex("^[^a-z]$", true).is_match("Q").unwrap());
        assert!(regex(r"^\w$", true).is_match("K").unwrap());
        assert!(!regex(r"^\w$", true).is_match("\u{212A}").unwrap());
        assert!(regex(r"^[\x41-\x43]$", true).is_match("b").unwrap());
        assert!(regex(r"^[\x01-\x08\x0e-\x1f]$", true).is_match("\x10").unwrap());
        assert!(regex(r"^[!#~-]$", true).is_match("-").unwrap());
        assert!(regex(r"^\u0041$", true).is_match("a").unwrap());
        assert!(!regex("^\u{10400}$", true).is_match("\u{10428}").unwrap(), "no folding outside the BMP");
    }

    #[test]
    fn number_prefixes_like_javascript() {
        assert_eq!(number("0b101"), Some(5.0));
        assert_eq!(number("0O17"), Some(15.0));
        assert_eq!(number("\u{feff}2"), Some(2.0));
        for invalid in ["0x+a", "0x", "0b2", "0o8", "-0x1", "\u{85}2"] {
            assert_eq!(number(invalid), None, "{invalid}");
        }
    }
}
