//! Globs as Crawlee for JS matches `include` / `exclude` patterns: `new Minimatch(glob, { nocase:
//! true })` of minimatch 11. A port of its matching, of the brace expansion it uses
//! (`brace-expansion` 5) and of its matcher of one path portion (`@isaacs/nonrecursive-glob-match`,
//! a Thompson NFA, so no pattern backtracks exponentially). Their optimizations, which do not
//! change what matches, are left out. `conformance/golden/url_glob.json` checks it against JS.
//!
//! - **Negation and comments.** Each leading `!` negates the glob; a glob starting with `#` matches
//!   nothing.
//! - **Braces.** `{a,b}`, nested ones, and `{1..3}`, `{01..10}`, `{a..e}` and `{1..9..2}` ranges.
//! - **Portions.** The glob and the URL are split on runs of `/`. `**` alone in a portion matches
//!   any number of portions; `*` and `?` stay within one. Classes (`[a-z]`, `[!a]`,
//!   `[[:alpha:]]`) and extglobs (`@(a|b)`, `?(…)`, `*(…)`, `+(…)`, `!(…)`) are supported.
//! - **Dots.** A wildcard never matches the leading `.` of a portion, `**` never walks into one,
//!   and `.` and `..` only match literal dots.
//! - **Case.** Matching ignores case.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

// ---------------------------------------------------------------------------------------------
// Brace expansion (brace-expansion 5)
// ---------------------------------------------------------------------------------------------

const EXPANSION_MAX: usize = 100_000;
const EXPANSION_MAX_DEPTH: usize = 1_000;
const EXPANSION_MAX_REWRITES: usize = 1_000;

const ESC_SLASH: &str = "\0SLASH\0";
const ESC_OPEN: &str = "\0OPEN\0";
const ESC_CLOSE: &str = "\0CLOSE\0";
const ESC_COMMA: &str = "\0COMMA\0";
const ESC_PERIOD: &str = "\0PERIOD\0";
/// A `}` that closes nothing, because a comma set goes on after it (`{a},b}`).
const ESC_REWRITTEN_CLOSE: &str = "\0RCLOS\0";

fn escape_braces(s: &str) -> String {
    s.replace("\\\\", ESC_SLASH)
        .replace("\\{", ESC_OPEN)
        .replace("\\}", ESC_CLOSE)
        .replace("\\,", ESC_COMMA)
        .replace("\\.", ESC_PERIOD)
}

fn unescape_braces(s: &str) -> String {
    s.replace(ESC_SLASH, "\\")
        .replace(ESC_OPEN, "{")
        .replace(ESC_CLOSE, "}")
        .replace(ESC_REWRITTEN_CLOSE, "}")
        .replace(ESC_COMMA, ",")
        .replace(ESC_PERIOD, ".")
}

/// `str.indexOf(c, from)` of JS over bytes, `-1` when not found.
fn index_of(s: &[u8], c: u8, from: isize) -> isize {
    let from = from.max(0) as usize;
    s.get(from..).and_then(|rest| rest.iter().position(|&b| b == c)).map_or(-1, |p| (p + from) as isize)
}

/// `range('{', '}', str)` of balanced-match: the first balanced pair.
fn balanced_range(s: &str) -> Option<(usize, usize)> {
    let b = s.as_bytes();
    let mut ai = index_of(b, b'{', 0);
    let mut bi = index_of(b, b'}', ai + 1);
    let mut i = ai;
    if ai < 0 || bi <= 0 {
        return None;
    }
    let mut begs: Vec<isize> = Vec::new();
    let mut left = b.len() as isize;
    let mut right = None;
    let mut result = None;
    while i >= 0 && result.is_none() {
        if i == ai {
            begs.push(i);
            ai = index_of(b, b'{', i + 1);
        } else if begs.len() == 1 {
            result = begs.pop().map(|r| (r, bi));
        } else {
            if let Some(beg) = begs.pop()
                && beg < left
            {
                left = beg;
                right = Some(bi);
            }
            bi = index_of(b, b'}', i + 1);
        }
        i = if ai < bi && ai >= 0 { ai } else { bi };
    }
    if !begs.is_empty()
        && let Some(right) = right
    {
        result = Some((left, right));
    }
    result.map(|(a, b)| (a as usize, b as usize))
}

struct Balanced {
    end: usize,
    pre: String,
    body: String,
    post: String,
    unmatched: bool,
}

fn balanced(s: &str, masked: &str) -> Option<Balanced> {
    let (start, end) = balanced_range(masked)?;
    let unmatched = masked.find('{').is_some_and(|first| first < start);
    Some(Balanced {
        end,
        pre: s[..start].to_owned(),
        body: s[start + 1..end].to_owned(),
        post: s[end + 1..].to_owned(),
        unmatched,
    })
}

/// Masks the `{` that no `}` closes, so that the next search skips them.
fn mask_unmatched_opens(masked: &str) -> String {
    let mut open = Vec::new();
    for (i, c) in masked.bytes().enumerate() {
        if c == b'{' {
            open.push(i);
        } else if c == b'}' {
            open.pop();
        }
    }
    let mut out = masked.as_bytes().to_vec();
    for at in open {
        out[at] = 0;
    }
    String::from_utf8(out).expect("only ASCII bytes were replaced")
}

fn comma_set_follows(s: &str) -> bool {
    let chars: Vec<char> = s.chars().collect();
    let mut close = false;
    for i in (0..chars.len()).rev() {
        match chars[i] {
            '}' => close = true,
            '\n' | '\r' | '\u{2028}' | '\u{2029}' => close = false,
            ',' if close && chars.get(i + 1) != Some(&',') => return true,
            _ => {}
        }
    }
    false
}

fn parse_comma_parts(s: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut carry = String::new();
    let mut s = s.to_owned();
    loop {
        let Some(m) = balanced(&s, &s) else {
            let mut tail: Vec<String> = s.split(',').map(str::to_owned).collect();
            tail[0] = format!("{carry}{}", tail[0]);
            parts.extend(tail);
            return parts;
        };
        let mut p: Vec<String> = m.pre.split(',').map(str::to_owned).collect();
        p[0] = format!("{carry}{}", p[0]);
        let last = p.len() - 1;
        p[last].push_str(&format!("{{{}}}", m.body));
        if m.post.is_empty() {
            parts.extend(p);
            return parts;
        }
        carry = p.pop().unwrap_or_default();
        parts.extend(p);
        s = m.post;
    }
}

/// `numeric()`: the number, or else the code of the first char.
fn numeric(s: &str) -> i64 {
    s.trim().parse::<i64>().unwrap_or_else(|_| s.chars().next().map_or(0, |c| c as i64))
}

fn is_padded(s: &str) -> bool {
    let digits = s.strip_prefix('-').unwrap_or(s);
    let mut chars = digits.chars();
    chars.next() == Some('0') && chars.next().is_some_and(|c| c.is_ascii_digit())
}

fn expand_sequence(body: &str, alpha: bool) -> Vec<String> {
    let n: Vec<&str> = body.split("..").collect();
    let (x, y) = (numeric(n[0]), numeric(n[1]));
    let width = n[0].chars().count().max(n[1].chars().count());
    let mut incr = if n.len() == 3 { numeric(n[2]).abs().max(1) } else { 1 };
    let reverse = y < x;
    if reverse {
        incr = -incr;
    }
    let pad = is_padded(n[0]) || is_padded(n[1]);
    let mut out = Vec::new();
    let mut i = x;
    while (if reverse { i >= y } else { i <= y }) && out.len() < EXPANSION_MAX {
        let c = if alpha {
            match char::from_u32(i as u32) {
                Some('\\') | None => String::new(),
                Some(c) => c.to_string(),
            }
        } else {
            let mut c = i.to_string();
            if pad {
                let need = width.saturating_sub(c.chars().count());
                if need > 0 {
                    let z = "0".repeat(need);
                    c = if i < 0 { format!("-{z}{}", &c[1..]) } else { format!("{z}{c}") };
                }
            }
            c
        };
        out.push(c);
        i += incr;
    }
    out
}

fn combine(acc: &[String], pre: &str, values: &[String], drop_empties: bool) -> Vec<String> {
    let mut out = Vec::new();
    let non_empty: Vec<String> = values.iter().filter(|v| !v.is_empty()).cloned().collect();
    'outer: for a in acc {
        let prefix = format!("{a}{pre}");
        let vs = if drop_empties && prefix.is_empty() { &non_empty } else { values };
        for v in vs {
            if out.len() >= EXPANSION_MAX {
                break 'outer;
            }
            out.push(format!("{prefix}{v}"));
        }
    }
    out
}

fn is_numeric_sequence(body: &str) -> bool {
    let parts: Vec<&str> = body.split("..").collect();
    let int = |s: &str| {
        let d = s.strip_prefix(['-', '+']).unwrap_or(s);
        !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit())
    };
    (parts.len() == 2 || parts.len() == 3) && parts.iter().all(|p| int(p))
}

fn is_alpha_sequence(body: &str) -> bool {
    let parts: Vec<&str> = body.split("..").collect();
    let letter = |s: &str| s.len() == 1 && s.bytes().all(|b| b.is_ascii_alphabetic());
    let int = |s: &str| {
        let d = s.strip_prefix(['-', '+']).unwrap_or(s);
        !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit())
    };
    (parts.len() == 2 || parts.len() == 3)
        && letter(parts[0])
        && letter(parts[1])
        && (parts.len() == 2 || int(parts[2]))
}

/// What is in braces that are neither a set nor a sequence (`scanLiteralBody`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LiteralBody {
    Plain,
    /// It has a `..` outside of nested braces.
    TopLevelSequence,
    /// A sequence in nested braces expands.
    NestedSequence,
}

fn scan_literal_body(body: &str, max_inner_depth: usize) -> LiteralBody {
    #[derive(Default)]
    struct Frame {
        start: usize,
        dollar: bool,
        has_child: bool,
        has_dots: bool,
        has_valid: bool,
    }
    if !body.contains("..") {
        return LiteralBody::Plain;
    }
    let bytes = body.as_bytes();
    let mut frames: Vec<Frame> = Vec::new();
    let mut has_nested = false;
    for (i, &c) in bytes.iter().enumerate() {
        match c {
            b'{' => {
                if let Some(top) = frames.last_mut() {
                    top.has_child = true;
                }
                frames.push(Frame { start: i, dollar: i > 0 && bytes[i - 1] == b'$', ..Frame::default() });
            }
            b'}' => {
                let Some(frame) = frames.pop() else { continue };
                let inner = &body[frame.start + 1..i];
                let expands = !frame.dollar
                    && if frame.has_child {
                        !frame.has_dots && frame.has_valid
                    } else {
                        frame.has_dots
                            && frames.len() < max_inner_depth
                            && (is_numeric_sequence(inner) || is_alpha_sequence(inner))
                    };
                match frames.last_mut() {
                    Some(parent) => parent.has_valid |= expands,
                    None => has_nested |= expands,
                }
            }
            b'.' if bytes.get(i + 1) == Some(&b'.') => {
                let rest = &body[i + 2..];
                let closes = rest.starts_with(ESC_REWRITTEN_CLOSE);
                match frames.last_mut() {
                    Some(top) => top.has_dots |= !closes && !rest.starts_with('}'),
                    None if !closes && !rest.is_empty() => return LiteralBody::TopLevelSequence,
                    None => {}
                }
            }
            _ => {}
        }
    }
    if has_nested { LiteralBody::NestedSequence } else { LiteralBody::Plain }
}

/// Where a `}` in `post` closes the braces before it in bash, which has a `,` or `..` in front of
/// it (`runsPast`).
fn runs_past(post: &str) -> Option<usize> {
    let bytes = post.as_bytes();
    let (mut depth, mut separated) = (0usize, false);
    for (i, &c) in bytes.iter().enumerate() {
        match c {
            b'{' => depth += 1,
            b'}' if depth > 0 => depth -= 1,
            b'}' if separated => return Some(i),
            b',' if depth == 0 => separated = true,
            b'.' if depth == 0 && bytes.get(i + 1) == Some(&b'.') => {
                let rest = &post[i + 2..];
                separated |= !rest.starts_with('}') && !rest.starts_with(ESC_REWRITTEN_CLOSE);
            }
            _ => {}
        }
    }
    None
}

fn expand_inner(s: &str, depth: usize, mut is_top: bool) -> Vec<String> {
    if depth > EXPANSION_MAX_DEPTH {
        return vec![s.to_owned()];
    }
    let mut acc = vec![String::new()];
    let mut rewrites = 0;
    let mut drop_empties = false;
    let mut first_group = true;
    let mut s = s.to_owned();
    let mut masked = s.clone();
    // Once one of these fails, it does for every later tail.
    let (mut comma_set_may_follow, mut may_run_past) = (true, true);
    // Literal text in front of the next set, as in `{a}{1..3}`.
    let mut pending = String::new();
    loop {
        let Some(mut m) = balanced(&s, &masked) else {
            return combine(&acc, &(pending + &s), &[String::new()], drop_empties);
        };
        if m.unmatched {
            masked = mask_unmatched_opens(&masked);
        }
        let after_dollar = m.pre.ends_with('$');
        let own_pre = m.pre.len();
        m.pre = std::mem::take(&mut pending) + &m.pre;
        if after_dollar {
            acc =
                combine(&acc, &format!("{}{{{}}}", m.pre, m.body), &[String::new()], drop_empties && m.post.is_empty());
            first_group = false;
            if m.post.is_empty() {
                break;
            }
            masked = masked[m.end + 1..].to_owned();
            s = m.post;
            continue;
        }
        let alpha = is_alpha_sequence(&m.body);
        let is_sequence = is_numeric_sequence(&m.body) || alpha;
        let is_options = m.body.contains(',');
        if !is_sequence && !is_options {
            let literal = scan_literal_body(&m.body, EXPANSION_MAX_DEPTH - depth);
            if !m.post.is_empty() && literal != LiteralBody::TopLevelSequence {
                if comma_set_may_follow && rewrites < EXPANSION_MAX_REWRITES {
                    if comma_set_follows(&m.post) {
                        rewrites += 1;
                        masked = format!("{}{ESC_REWRITTEN_CLOSE}{}", &masked[..m.end], &masked[m.end + 1..]);
                        let own_pre = m.pre.split_off(m.pre.len() - own_pre);
                        s = format!("{own_pre}{{{}{ESC_REWRITTEN_CLOSE}{}", m.body, m.post);
                        pending = m.pre;
                        is_top = true;
                        continue;
                    }
                    comma_set_may_follow = false;
                }
                if may_run_past {
                    if let Some(past) = runs_past(&m.post) {
                        first_group = false;
                        pending = format!("{}{{{}}}{}", m.pre, m.body, &m.post[..=past]);
                        s = m.post.split_off(past + 1);
                        masked = masked[m.end + 1 + past + 1..].to_owned();
                        continue;
                    }
                    may_run_past = false;
                }
            }
            first_group = false;
            masked = masked[m.end + 1..].to_owned();
            if literal != LiteralBody::NestedSequence {
                pending = format!("{}{{{}}}", m.pre, m.body);
                s = m.post;
                continue;
            }
            // Bash keeps the braces around a sequence: `{a{1..2}}` is `{a1} {a2}`.
            let inner: Vec<String> =
                expand_inner(&m.body, depth + 1, false).into_iter().map(|v| format!("{{{v}}}")).collect();
            acc = combine(&acc, &m.pre, &inner, drop_empties && m.post.is_empty());
            if m.post.is_empty() {
                break;
            }
            s = m.post;
            continue;
        }
        if first_group {
            drop_empties = is_top && !is_sequence;
            first_group = false;
        }
        let values = if is_sequence {
            expand_sequence(&m.body, alpha)
        } else {
            let mut n = parse_comma_parts(&m.body);
            if n.len() == 1 {
                n = expand_inner(&n[0], depth + 1, false).into_iter().map(|v| format!("{{{v}}}")).collect();
                if n.len() == 1 {
                    acc = combine(
                        &acc,
                        &format!("{}{}", m.pre, n[0]),
                        &[String::new()],
                        drop_empties && m.post.is_empty(),
                    );
                    if m.post.is_empty() {
                        break;
                    }
                    masked = masked[m.end + 1..].to_owned();
                    s = m.post;
                    continue;
                }
            }
            let drops_empties =
                drop_empties && m.post.is_empty() && m.pre.is_empty() && acc.iter().all(|a| a.is_empty());
            let mut values = Vec::new();
            'outer: for part in &n {
                for v in expand_inner(part, depth + 1, false) {
                    if drops_empties && v.is_empty() {
                        continue;
                    }
                    if values.len() >= EXPANSION_MAX {
                        break 'outer;
                    }
                    values.push(v);
                }
            }
            values
        };
        acc = combine(&acc, &m.pre, &values, drop_empties && m.post.is_empty());
        if m.post.is_empty() {
            break;
        }
        masked = masked[m.end + 1..].to_owned();
        s = m.post;
    }
    acc
}

/// `expand()` of brace-expansion.
fn expand(s: &str) -> Vec<String> {
    if s.is_empty() {
        return Vec::new();
    }
    let s = match s.strip_prefix("{}") {
        Some(rest) => format!("\\{{\\}}{rest}"),
        None => s.to_owned(),
    };
    expand_inner(&escape_braces(&s), 0, true).iter().map(|v| unescape_braces(v)).collect()
}

/// `braceExpand()` of minimatch: the glob unchanged unless a `{` is closed by a `}` with no `{`
/// (or line break) between them; escaped backslashes doubled, so they stay escaped.
fn brace_expand(pattern: &str) -> Vec<String> {
    let chars: Vec<char> = pattern.chars().collect();
    let has_pair = chars.iter().enumerate().any(|(i, &c)| {
        c == '{'
            && chars[i + 1..]
                .iter()
                .take_while(|&&c| c != '{' && !matches!(c, '\n' | '\r' | '\u{2028}' | '\u{2029}'))
                .any(|&c| c == '}')
    });
    if !has_pair {
        return vec![pattern.to_owned()];
    }
    expand(&pattern.replace("\\\\", "\\\\\\\\"))
}

// ---------------------------------------------------------------------------------------------
// One path portion (@isaacs/nonrecursive-glob-match)
// ---------------------------------------------------------------------------------------------

/// A `[...]` class, as one regular expression tested on one char.
#[derive(Debug)]
enum Class {
    Never,
    Any,
    /// The digits of one place of a numeric range.
    Digits(char, char),
    Re(regex::Regex),
}

impl Class {
    fn test(&self, c: char) -> bool {
        match self {
            Class::Never => false,
            Class::Any => true,
            Class::Digits(lo, hi) => (*lo..=*hi).contains(&c),
            Class::Re(re) => re.is_match(c.encode_utf8(&mut [0; 4])),
        }
    }
}

const POSIX_CLASSES: [(&str, &str, bool); 14] = [
    ("[:alnum:]", r"\p{L}\p{Nl}\p{Nd}", false),
    ("[:alpha:]", r"\p{L}\p{Nl}", false),
    ("[:ascii:]", r"\x00-\x7f", false),
    ("[:blank:]", r"\p{Zs}\t", false),
    ("[:cntrl:]", r"\p{Cc}", false),
    ("[:digit:]", r"\p{Nd}", false),
    ("[:graph:]", r"\p{Z}\p{C}", true),
    ("[:lower:]", r"\p{Ll}", false),
    ("[:print:]", r"\p{C}", true),
    ("[:punct:]", r"\p{P}\p{S}", false),
    ("[:space:]", r"\p{Z}\t\r\n\v\f", false),
    ("[:upper:]", r"\p{Lu}", false),
    ("[:word:]", r"\p{L}\p{Nl}\p{Nd}\p{Pc}", false),
    ("[:xdigit:]", r"A-Fa-f0-9", false),
];

/// Escapes a char for a class: as JS does (`[ ] \ ^ -`), and `& ~`, which Rust's class syntax
/// reads as set operations when doubled.
fn class_escape(s: &str) -> String {
    let mut out = String::new();
    for c in s.chars() {
        if matches!(c, '[' | ']' | '\\' | '^' | '-' | '&' | '~') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// `parseClass()`: the class at `pos` (a `[`), and how many chars it takes; 0 when it is not a
/// class, and the `[` is a literal.
fn parse_class(glob: &[char], pos: usize, nocase: bool) -> (Class, usize) {
    let mut ranges: Vec<String> = Vec::new();
    let mut negs: Vec<&str> = Vec::new();
    let mut i = pos + 1;
    let mut saw_start = false;
    let mut escaping = false;
    let mut negate = false;
    let mut end_pos = pos;
    let mut range_start: Option<char> = None;
    let mut invalid = false;
    'outer: while i < glob.len() {
        let c = glob[i];
        if (c == '!' || c == '^') && i == pos + 1 {
            negate = true;
            i += 1;
            continue;
        }
        if c == ']' && saw_start && !escaping {
            end_pos = i + 1;
            break;
        }
        saw_start = true;
        if c == '\\' && !escaping {
            escaping = true;
            i += 1;
            continue;
        }
        if c == '[' && !escaping {
            for (name, unicode, negated) in POSIX_CLASSES {
                let name: Vec<char> = name.chars().collect();
                if glob[i..].starts_with(&name) {
                    // `[a-[:alpha:]]` matches nothing.
                    invalid |= range_start.is_some();
                    i += name.len();
                    if negated {
                        negs.push(unicode);
                    } else {
                        ranges.push(unicode.to_owned());
                    }
                    continue 'outer;
                }
            }
        }
        escaping = false;
        if let Some(start) = range_start.take() {
            if c > start {
                ranges.push(format!("{}-{}", class_escape(&start.to_string()), class_escape(&c.to_string())));
            } else if c == start {
                ranges.push(class_escape(&c.to_string()));
            }
            i += 1;
            continue;
        }
        if glob.get(i + 1) == Some(&'-') && glob.get(i + 2) == Some(&']') {
            ranges.push(class_escape(&format!("{c}-")));
            i += 2;
            continue;
        }
        if glob.get(i + 1) == Some(&'-') {
            range_start = Some(c);
            i += 2;
            continue;
        }
        ranges.push(class_escape(&c.to_string()));
        i += 1;
    }
    if end_pos < i {
        return (Class::Never, 0);
    }
    // Ranges in reverse order are left out. When nothing is left, the class matches nothing, or
    // anything when it is negated.
    if invalid || (ranges.is_empty() && negs.is_empty()) {
        return (if negate && !invalid { Class::Any } else { Class::Never }, end_pos - pos);
    }
    let sranges = format!("[{}{}]", if negate { "^" } else { "" }, ranges.join(""));
    let snegs = format!("[{}{}]", if negate { "" } else { "^" }, negs.join(""));
    let comb = match (ranges.is_empty(), negs.is_empty()) {
        (false, false) => format!("({sranges}|{snegs})"),
        (false, true) => sranges,
        _ => snegs,
    };
    let flags = if nocase { "(?i)" } else { "" };
    match regex::Regex::new(&format!("{flags}^{comb}")) {
        Ok(re) => (Class::Re(re), end_pos - pos),
        Err(_) => (Class::Never, end_pos - pos),
    }
}

#[derive(Debug)]
enum Tok {
    Lit(char),
    Class(Arc<Class>),
    Open(char),
    Bar,
    Close,
    Star,
    Any,
    /// A numeric range, as the alternatives that match its numbers.
    Range(Vec<Vec<Item>>),
}

#[derive(Clone, Debug)]
enum Item {
    Lit(char),
    Class(Arc<Class>),
    Star,
    Any,
    Ext(char, Vec<Vec<Item>>),
}

fn tokenize(p: &[char], nocase: bool, noext: bool, range_mark: Option<char>) -> Vec<Tok> {
    let mut toks = Vec::new();
    let mut i = 0;
    while i < p.len() {
        let c = p[i];
        if let Some(mark) = range_mark {
            // A `\` in front of a range would escape its first char only.
            let start = i + usize::from(c == '\\') + 1;
            if p.get(start - 1) == Some(&mark)
                && let Some(len) = p[start..].iter().position(|&c| c == mark)
            {
                let range: String = p[start..start + len].iter().collect();
                toks.push(Tok::Range(numeric_range(&range)));
                i = start + len + 1;
                continue;
            }
        }
        if c == '\\' {
            // A trailing `\` is a literal `\`.
            toks.push(Tok::Lit(p.get(i + 1).copied().unwrap_or('\\')));
            i += 2;
            continue;
        }
        if c == '[' {
            let (class, consumed) = parse_class(p, i, nocase);
            if consumed > 0 {
                toks.push(Tok::Class(Arc::new(class)));
                i += consumed;
                continue;
            }
        }
        if !noext && "!?+*@".contains(c) && p.get(i + 1) == Some(&'(') {
            toks.push(Tok::Open(c));
            i += 2;
            continue;
        }
        toks.push(match c {
            '|' if !noext => Tok::Bar,
            ')' if !noext => Tok::Close,
            '*' => Tok::Star,
            '?' => Tok::Any,
            c => Tok::Lit(c),
        });
        i += 1;
    }
    toks
}

/// The strings of digits from `lo` to `hi`, which have the same length, as a few sequences of
/// digit classes (`fixed` of JS): `17` to `42` are `1[7-9]`, `[2-3][0-9]` and `4[0-2]`.
fn digit_sequences(lo: &[char], hi: &[char]) -> Vec<Vec<Item>> {
    let digits = |lo: char, hi: char| match lo == hi {
        true => Item::Lit(lo),
        false => Item::Class(Arc::new(Class::Digits(lo, hi))),
    };
    let equal = lo.iter().zip(hi).take_while(|(lo, hi)| lo == hi).count();
    let head = |first: Item, rest: Vec<Vec<Item>>| {
        let head: Vec<Item> = lo[..equal].iter().map(|&c| Item::Lit(c)).chain([first]).collect();
        rest.into_iter().map(move |rest| head.iter().cloned().chain(rest).collect())
    };
    if equal == lo.len() {
        return vec![lo.iter().map(|&c| Item::Lit(c)).collect()];
    }
    let (mut first, mut last) = (lo[equal], hi[equal]);
    let (lo_rest, hi_rest) = (&lo[equal + 1..], &hi[equal + 1..]);
    let (zeros, nines) = (vec!['0'; lo_rest.len()], vec!['9'; lo_rest.len()]);
    let mut out = Vec::new();
    if lo_rest != zeros {
        out.extend(head(Item::Lit(first), digit_sequences(lo_rest, &nines)));
        first = (first as u8 + 1) as char;
    }
    let mut tail = Vec::new();
    if hi_rest != nines {
        tail.extend(head(Item::Lit(last), digit_sequences(&zeros, hi_rest)));
        last = (last as u8 - 1) as char;
    }
    if first <= last {
        out.extend(head(digits(first, last), vec![lo_rest.iter().map(|_| digits('0', '9')).collect()]));
    }
    out.extend(tail);
    out
}

/// The numbers from `lo` to `hi` (neither negative), with leading zeros up to `width`.
fn number_sequences(lo: i64, hi: i64, width: usize) -> Vec<Vec<Item>> {
    let chars = |n: i64| format!("{n:0width$}").chars().collect::<Vec<char>>();
    let mut out = Vec::new();
    let mut lo = lo;
    loop {
        // Up to the last number with as many digits as `lo`.
        let first = chars(lo);
        let end = 10_i64.checked_pow(first.len() as u32).map_or(hi, |next| hi.min(next - 1));
        out.extend(digit_sequences(&first, &chars(end)));
        if end == hi {
            return out;
        }
        lo = end + 1;
    }
}

/// `numericRange` of JS: the alternatives that match the numbers that `{lo..hi}` expands to.
fn numeric_range(range: &str) -> Vec<Vec<Item>> {
    let (lo_text, hi_text) = range.split_once("..").expect("a marked range has two ends");
    let (lo, hi) = (numeric(lo_text), numeric(hi_text));
    let (lo, hi) = (lo.min(hi), lo.max(hi));
    // A leading zero pads every number to the longer end, the `-` of a negative one included.
    let padded = is_padded(lo_text) || is_padded(hi_text);
    let width = if padded { lo_text.len().max(hi_text.len()) } else { 0 };
    let mut out = Vec::new();
    if lo < 0 {
        for mut number in number_sequences((-hi).max(1), -lo, width.saturating_sub(1)) {
            number.insert(0, Item::Lit('-'));
            out.push(number);
        }
    }
    if hi >= 0 {
        out.extend(number_sequences(lo.max(0), hi, width));
    }
    out
}

/// The close token of each open token.
fn pair(toks: &[Tok]) -> HashMap<usize, usize> {
    let mut pairs = HashMap::new();
    let mut stack = Vec::new();
    for (i, tok) in toks.iter().enumerate() {
        match tok {
            Tok::Open(_) => stack.push(i),
            Tok::Close => {
                if let Some(open) = stack.pop() {
                    pairs.insert(open, i);
                }
            }
            _ => {}
        }
    }
    pairs
}

/// The alternatives between `start` and `end`. Bars and closes outside a closed extglob are
/// literal.
fn build(toks: &[Tok], pairs: &HashMap<usize, usize>, start: usize, end: usize, top: bool) -> Vec<Vec<Item>> {
    let mut alts = vec![Vec::new()];
    let mut i = start;
    while i < end {
        let seq = alts.last_mut().expect("never empty");
        match &toks[i] {
            Tok::Open(kind) => match pairs.get(&i) {
                Some(&close) => {
                    let sub = build(toks, pairs, i + 1, close, false);
                    seq.push(Item::Ext(*kind, sub));
                    i = close;
                }
                None => {
                    seq.push(Item::Lit(*kind));
                    seq.push(Item::Lit('('));
                }
            },
            Tok::Bar if !top => alts.push(Vec::new()),
            Tok::Bar => seq.push(Item::Lit('|')),
            Tok::Close => seq.push(Item::Lit(')')),
            Tok::Lit(c) => seq.push(Item::Lit(*c)),
            Tok::Class(class) => seq.push(Item::Class(class.clone())),
            Tok::Star => seq.push(Item::Star),
            Tok::Any => seq.push(Item::Any),
            Tok::Range(alts) => seq.push(Item::Ext('@', alts.clone())),
        }
        i += 1;
    }
    alts
}

const MATCH: usize = 0;

#[derive(Debug)]
enum Node {
    Match,
    Lit(char, usize),
    Any(usize),
    Star(usize),
    Class(Arc<Class>, usize),
    Split(Vec<usize>),
    /// A negated sub-pattern (ending in [`MATCH`]), then the node after it.
    Neg(usize, usize),
}

struct Graph {
    nodes: Vec<Node>,
}

impl Graph {
    fn push(&mut self, node: Node) -> usize {
        self.nodes.push(node);
        self.nodes.len() - 1
    }

    fn seq(&mut self, items: &[Item], next: usize) -> usize {
        items.iter().rev().fold(next, |next, item| self.item(item, next))
    }

    fn alts(&mut self, alts: &[Vec<Item>], next: usize) -> Vec<usize> {
        alts.iter().map(|alt| self.seq(alt, next)).collect()
    }

    fn item(&mut self, item: &Item, next: usize) -> usize {
        match item {
            Item::Lit(c) => self.push(Node::Lit(*c, next)),
            Item::Any => self.push(Node::Any(next)),
            Item::Star => self.push(Node::Star(next)),
            Item::Class(class) => self.push(Node::Class(class.clone(), next)),
            Item::Ext('@', alts) => {
                let outs = self.alts(alts, next);
                self.push(Node::Split(outs))
            }
            Item::Ext('?', alts) => {
                let mut outs = vec![next];
                outs.extend(self.alts(alts, next));
                self.push(Node::Split(outs))
            }
            Item::Ext('!', alts) => {
                let outs = self.alts(alts, MATCH);
                let sub = self.push(Node::Split(outs));
                self.push(Node::Neg(sub, next))
            }
            // `*` and `+`: loop back after each match.
            Item::Ext(kind, alts) => {
                let after = self.push(Node::Split(Vec::new()));
                let outs = self.alts(alts, after);
                let entry = self.push(Node::Split(outs));
                self.nodes[after] = Node::Split(vec![next, entry]);
                if *kind == '*' { after } else { entry }
            }
        }
    }
}

/// The threads at one position of the string.
#[derive(Clone, Debug, Default)]
struct State {
    threads: Vec<usize>,
    matched: bool,
    runs: Vec<Run>,
    /// The sorted ids of the threads, with [`MATCH`] first when matched, once done.
    ids: Vec<usize>,
}

impl State {
    fn dead(&self) -> bool {
        self.threads.is_empty() && !self.matched && self.runs.is_empty()
    }
}

#[derive(Clone, Debug)]
struct Run {
    neg: usize,
    state: State,
}

fn same_state(a: &State, b: &State) -> bool {
    a.ids == b.ids
        && a.runs.len() == b.runs.len()
        && a.runs.iter().all(|r| b.runs.iter().any(|o| o.neg == r.neg && same_state(&o.state, &r.state)))
}

/// A state being built, with the nodes it walked through and the threads it holds.
#[derive(Default)]
struct Building {
    state: State,
    seen: HashSet<usize>,
    has: HashSet<usize>,
}

impl Building {
    fn done(mut self) -> State {
        let mut ids = self.state.threads.clone();
        ids.sort_unstable();
        if self.state.matched {
            ids.insert(0, MATCH);
        }
        self.state.ids = ids;
        self.state
    }
}

struct Sim<'a> {
    nodes: &'a [Node],
    nocase: bool,
    /// The string starts with `.`, which a wildcard does not match.
    dot_start: bool,
}

impl Sim<'_> {
    /// Wildcards do not match a leading dot. In a negated sub-pattern this does not apply,
    /// because the negation itself cannot match a leading dot.
    fn restricted(&self, i: usize, top: bool) -> bool {
        top && self.dot_start && i == 0
    }

    fn add(&self, b: &mut Building, node: usize, i: usize, top: bool) {
        match &self.nodes[node] {
            Node::Split(outs) => {
                if !b.seen.insert(node) {
                    return;
                }
                for &out in outs {
                    self.add(b, out, i, top);
                }
            }
            Node::Neg(sub, _) => {
                if !b.seen.insert(node) {
                    return;
                }
                let mut sub_state = Building::default();
                self.add(&mut sub_state, *sub, i, false);
                self.add_run(b, Run { neg: node, state: sub_state.done() }, i, top);
            }
            Node::Star(next) => {
                // A `*` cannot start a dotfile, even if it matches nothing.
                if self.restricted(i, top) {
                    return;
                }
                if b.has.insert(node) {
                    b.state.threads.push(node);
                    self.add(b, *next, i, top);
                }
            }
            Node::Match => b.state.matched = true,
            _ => {
                if b.has.insert(node) {
                    b.state.threads.push(node);
                }
            }
        }
    }

    fn add_run(&self, b: &mut Building, run: Run, i: usize, top: bool) {
        if b.state.runs.iter().any(|r| r.neg == run.neg && same_state(&r.state, &run.state)) {
            return;
        }
        let matched = run.state.matched;
        let Node::Neg(_, next) = self.nodes[run.neg] else { unreachable!("a run is of a negation") };
        b.state.runs.push(run);
        if !matched {
            self.add(b, next, i, top);
        }
    }

    fn lit_match(&self, l: char, c: char) -> bool {
        // The dotless `ı` has the upper case of `i`, but folds to neither.
        c == l
            || (self.nocase
                && l != 'ı'
                && c != 'ı'
                && (c.to_lowercase().eq(l.to_lowercase()) || c.to_uppercase().eq(l.to_uppercase())))
    }

    /// The threads after char `c` at index `i`.
    fn step(&self, state: &State, c: char, i: usize, top: bool) -> State {
        let mut b = Building::default();
        for &th in &state.threads {
            match &self.nodes[th] {
                Node::Lit(l, next) if self.lit_match(*l, c) => self.add(&mut b, *next, i + 1, top),
                Node::Any(next) if !self.restricted(i, top) => self.add(&mut b, *next, i + 1, top),
                Node::Class(class, next) if !self.restricted(i, top) && class.test(c) => {
                    self.add(&mut b, *next, i + 1, top)
                }
                Node::Star(_) if !self.restricted(i, top) => self.add(&mut b, th, i + 1, top),
                _ => {}
            }
        }
        if !self.restricted(i, top) {
            for run in &state.runs {
                // A sub-pattern with no threads cannot match again, so the run stays the same.
                if run.state.dead() {
                    self.add_run(&mut b, run.clone(), i + 1, top);
                    continue;
                }
                let sub = self.step(&run.state, c, i, false);
                self.add_run(&mut b, Run { neg: run.neg, state: sub }, i + 1, top);
            }
        }
        b.done()
    }
}

/// A matcher of one path portion (`Matcher` of `@isaacs/nonrecursive-glob-match`).
#[derive(Debug)]
struct PortionMatcher {
    nodes: Vec<Node>,
    start: usize,
    nocase: bool,
}

impl PortionMatcher {
    fn new(pattern: &str, nocase: bool, range_mark: Option<char>) -> Self {
        let chars: Vec<char> = pattern.chars().collect();
        // A pattern that is only an empty extglob is literal, except for `!()`, which matches any
        // non-empty string.
        let literal = chars.len() == 3 && "?*+@".contains(chars[0]) && chars[1] == '(' && chars[2] == ')';
        let toks = tokenize(&chars, nocase, literal, range_mark);
        let alts = build(&toks, &pair(&toks), 0, toks.len(), true);
        let mut graph = Graph { nodes: vec![Node::Match] };
        let start = graph.seq(&alts[0], MATCH);
        PortionMatcher { nodes: graph.nodes, start, nocase }
    }

    fn test(&self, s: &str) -> bool {
        // Only these portions themselves match `.` and `..` (see [`Portion::Dots`]).
        if is_dots(s) {
            return false;
        }
        let sim = Sim { nodes: &self.nodes, nocase: self.nocase, dot_start: s.starts_with('.') };
        let mut b = Building::default();
        sim.add(&mut b, self.start, 0, true);
        let mut state = b.done();
        for (i, c) in s.chars().enumerate() {
            if state.dead() {
                return false;
            }
            state = sim.step(&state, c, i, true);
        }
        state.matched
    }
}

// ---------------------------------------------------------------------------------------------
// Minimatch
// ---------------------------------------------------------------------------------------------

#[derive(Debug)]
enum Portion {
    /// `**` alone in a portion.
    Globstar,
    /// An empty portion, as before a leading or after a trailing `/`.
    Empty,
    /// `.` or `..`.
    Dots(&'static str),
    Matcher(PortionMatcher),
}

impl Portion {
    fn matches(&self, f: &str) -> bool {
        match self {
            Portion::Globstar => false,
            Portion::Empty => f.is_empty(),
            Portion::Dots(dots) => f == *dots,
            Portion::Matcher(m) => !f.is_empty() && m.test(f),
        }
    }
}

#[derive(Debug)]
enum Kind {
    /// `#...`: matches nothing.
    Comment,
    /// An empty glob: matches only the empty string.
    Empty,
    Rows(Vec<Vec<Portion>>),
}

/// A glob, matched as `new Minimatch(glob, options).match(url)` does in JS.
#[derive(Debug)]
pub struct Minimatch {
    negate: bool,
    kind: Kind,
}

fn is_dots(s: &str) -> bool {
    s == "." || s == ".."
}

/// `.` and `..` without the backslashes that may escape their dots.
fn unescape_dots(part: &str) -> &str {
    match part {
        r"\." => ".",
        r"\.\." | r"\.." | r".\." => "..",
        part => part,
    }
}

/// `{lo..hi}` of this many numbers or more is matched as a range rather than expanded.
const RANGE_MIN: u64 = 100;
/// `Number.MAX_SAFE_INTEGER` of JS.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// `#expandBraces` of minimatch: the brace expansion of `pattern`, in which its large numeric
/// ranges are kept as `<mark>lo..hi<mark>`, with that mark. They are expanded too where a range
/// cannot be matched in place: after a `[`, or in an extglob that repeats or negates it.
fn expand_braces(pattern: &str) -> (Vec<String>, Option<char>) {
    static RANGE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"\{(-?[0-9]+)\.\.(-?[0-9]+)\}").expect("valid regex"));
    let Some(mark) = ('\u{e000}'..='\u{f8ff}').find(|mark| !pattern.contains(*mark)) else {
        return (brace_expand(pattern), None);
    };
    let marked = RANGE.replace_all(pattern, |range: &regex::Captures<'_>| {
        let safe = |n: &str| n.parse::<i64>().ok().filter(|n| n.unsigned_abs() <= MAX_SAFE_INTEGER);
        let escaped = pattern[..range.get_match().start()].ends_with(['\\', '$']);
        match (safe(&range[1]), safe(&range[2])) {
            (Some(lo), Some(hi)) if !escaped && lo.abs_diff(hi) + 1 >= RANGE_MIN => {
                format!("{mark}{}..{}{mark}", &range[1], &range[2])
            }
            _ => range[0].to_owned(),
        }
    });
    if matches!(marked, Cow::Borrowed(_)) || !marked.contains(mark) {
        return (brace_expand(pattern), None);
    }
    let globs = brace_expand(&marked);
    let in_place = globs.iter().flat_map(|glob| glob.split('/')).all(|portion| {
        let class = portion.find('[').is_some_and(|class| portion.rfind(mark).is_some_and(|range| class < range));
        !class && !is_repeated_or_negated(portion, mark)
    });
    if in_place { (globs, Some(mark)) } else { (brace_expand(pattern), None) }
}

/// `inRepeatOrNegExt`: whether a marked range is in a `*(...)`, `+(...)` or `!(...)`.
fn is_repeated_or_negated(portion: &str, mark: char) -> bool {
    let mut stack = Vec::new();
    let mut chars = portion.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' {
            chars.next();
        } else if c == mark {
            if stack.iter().any(|kind| !matches!(kind, '@' | '?')) {
                return true;
            }
        } else if "!?+*@".contains(c) && chars.next_if_eq(&'(').is_some() {
            stack.push(c);
        } else if c == ')' {
            stack.pop();
        }
    }
    false
}

/// Splits on runs of `/`, as `split(/\/+/)` does in JS.
fn slash_split(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'/' {
            parts.push(&s[start..i]);
            while i < bytes.len() && bytes[i] == b'/' {
                i += 1;
            }
            start = i;
        } else {
            i += 1;
        }
    }
    parts.push(&s[start..]);
    parts
}

/// `levelOneOptimize`: adjacent `**` collapse, and `..` takes away the portion before it.
fn level_one_optimize(parts: Vec<&str>) -> Vec<&str> {
    let mut set: Vec<&str> = Vec::new();
    for part in parts {
        let prev = set.last().copied();
        if part == "**" && prev == Some("**") {
            continue;
        }
        if part == ".."
            && let Some(prev) = prev
            && !prev.is_empty()
            && !matches!(prev, ".." | "." | "**")
        {
            set.pop();
            continue;
        }
        set.push(part);
    }
    if set.is_empty() { vec![""] } else { set }
}

impl Minimatch {
    /// `new Minimatch(pattern, { nocase })`.
    pub fn new(pattern: &str, nocase: bool) -> Self {
        if pattern.starts_with('#') {
            return Minimatch { negate: false, kind: Kind::Comment };
        }
        if pattern.is_empty() {
            return Minimatch { negate: false, kind: Kind::Empty };
        }
        let bangs = pattern.chars().take_while(|&c| c == '!').count();
        let negate = bangs % 2 == 1;
        let pattern = &pattern[bangs..];

        let (mut globs, range_mark) = expand_braces(pattern);
        if globs.len() > 1 {
            let mut seen = HashSet::new();
            globs.retain(|glob| seen.insert(glob.clone()));
        }
        let rows = globs
            .iter()
            .map(|glob| {
                level_one_optimize(slash_split(glob).into_iter().map(unescape_dots).collect())
                    .into_iter()
                    .map(|part| match part {
                        "**" => Portion::Globstar,
                        "" => Portion::Empty,
                        "." => Portion::Dots("."),
                        ".." => Portion::Dots(".."),
                        part => Portion::Matcher(PortionMatcher::new(part, nocase, range_mark)),
                    })
                    .collect()
            })
            .collect();
        Minimatch { negate, kind: Kind::Rows(rows) }
    }

    /// `match(f)`.
    pub fn is_match(&self, f: &str) -> bool {
        let rows = match &self.kind {
            Kind::Comment => return false,
            Kind::Empty => return f.is_empty(),
            Kind::Rows(rows) => rows,
        };
        let file = slash_split(f);
        if rows.iter().any(|row| match_one(&file, 0, row, 0)) { !self.negate } else { self.negate }
    }
}

/// A portion `**` does not walk: `.`, `..`, or a dotfile.
fn is_dot_portion(f: &str) -> bool {
    f.starts_with('.')
}

/// `matchOne`, with the walk of `**`.
fn match_one(file: &[&str], mut fi: usize, pattern: &[Portion], mut pi: usize) -> bool {
    let (fl, pl) = (file.len(), pattern.len());
    while fi < fl && pi < pl {
        if let Portion::Globstar = pattern[pi] {
            let pr = pi + 1;
            if pr == pl {
                // A trailing `**` takes the rest, unless a portion is a dotfile.
                return !file[fi..].iter().any(|f| is_dot_portion(f));
            }
            let mut fr = fi;
            while fr < fl {
                if match_one(file, fr, pattern, pr) {
                    return true;
                }
                if is_dot_portion(file[fr]) {
                    break;
                }
                fr += 1;
            }
            return false;
        }
        if !pattern[pi].matches(file[fi]) {
            return false;
        }
        fi += 1;
        pi += 1;
    }
    if fi == fl && pi == pl {
        true
    } else if fi == fl {
        false
    } else {
        // Out of pattern: only the empty portion after a trailing `/` may be left (`a/*` matches
        // `a/b/`).
        fi == fl - 1 && file[fi].is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn brace_expansion_as_in_js() {
        assert_eq!(expand("a{b,c}d"), ["abd", "acd"]);
        assert_eq!(expand("{1..3}"), ["1", "2", "3"]);
        assert_eq!(expand("{01..03}"), ["01", "02", "03"]);
        assert_eq!(expand("{a..c}"), ["a", "b", "c"]);
        assert_eq!(expand("{1..9..4}"), ["1", "5", "9"]);
        assert_eq!(expand("{3..1}"), ["3", "2", "1"]);
        assert_eq!(expand("a{,b}"), ["a", "ab"]);
        assert_eq!(expand("{a,b{1,2}}x"), ["ax", "b1x", "b2x"]);
        assert_eq!(expand("a{b}c"), ["a{b}c"]);
        assert_eq!(expand("${a,b}"), ["${a,b}"]);
        assert_eq!(expand("a\\{b,c}"), ["a{b,c}"]);
    }

    /// The sets in and after braces that are no set themselves are expanded.
    #[test]
    fn braces_with_literal_ones_as_in_js() {
        let cases: &[(&str, &[&str])] = &[
            ("{{1..3}}", &["{1}", "{2}", "{3}"]),
            ("{id}/{1..3}", &["{id}/1", "{id}/2", "{id}/3"]),
            ("x{a{1..2}b}y{c,d}", &["x{a1b}yc", "x{a1b}yd", "x{a2b}yc", "x{a2b}yd"]),
            ("{{1..2}..3}", &["{{1..2}..3}"]),
            ("{a}b,c}{1..2}", &["a}b1", "a}b2", "c1", "c2"]),
            ("{a}..c}{1..2}", &["{a}..c}1", "{a}..c}2"]),
            ("{a}{b,c}", &["{a}b", "{a}c"]),
            ("{1..3..02}", &["1", "3"]),
            ("{+1..+3}", &["1", "2", "3"]),
            ("{a..c..+2}", &["a", "c"]),
            ("{${1..2}}", &["{${1..2}}"]),
            ("{a},b}", &["a}", "b"]),
            ("{{a..b},c}", &["a", "b", "c"]),
            ("{x{1..}{1..2}}", &["{x{1..}1}", "{x{1..}2}"]),
            ("{${a},b}{c,d}", &["${a}c", "${a}d", "bc", "bd"]),
        ];
        for (glob, expected) in cases {
            assert_eq!(expand(glob), *expected, "{glob}");
        }
    }

    #[test]
    fn portions_as_in_js() {
        let m = |p: &str, s: &str| PortionMatcher::new(p, true, None).test(s);
        assert!(m("*.js", "a.js"));
        assert!(!m("*.js", ".a.js"));
        assert!(m(".*", ".a"));
        assert!(!m(".*", "."));
        assert!(m("a*a!(y|z)", "abcax"));
        assert!(!m("a*a!(y|z)", "abcay"));
        assert!(m("a*a!(y|z)", "aa"));
        assert!(m("@(a|b)c", "BC"));
        assert!(m("+(a)", "aaa"));
        assert!(!m("+(a)", "ab"));
        assert!(m("[[:digit:]]x", "1x"));
        assert!(!m("[!a-c]", "b"));
        assert!(m("[!a-c]", "d"));
        assert!(m("!()", "x"));
        assert!(m("@()", "@()"));
    }

    /// The results of `new Minimatch(glob, { nocase: true }).match(url)` in Node.
    #[test]
    fn rare_forms_as_in_js() {
        for (glob, url, expected) in [
            ("@([z-a]|b)", "b", true),
            ("[z-a]b", "b", false),
            ("[!z-a]", "x", true),
            ("[!z-a]b", "xb", true),
            ("[\\^a]", "^", true),
            ("[\\^a]", "b", false),
            ("a/@(.)", "a/.", false),
            ("a/.?(b)", "a/.", false),
            ("a/.*", "a/..", false),
            ("a/.", "a/.", true),
            ("a/\\.", "a/.", true),
            ("x/b/\\.\\./a", "x/a", true),
            ("\u{131}", "I", false),
            ("a{1..200000}", "a150000", true),
            ("a{1..200000}", "a200001", false),
            ("a{1..200000}", "a0150", false),
            ("a{200..1}b", "a200b", true),
            ("a{-150..3}", "a-149", true),
            ("a{-150..3}", "a-151", false),
            ("a{0001..1000}", "a0042", true),
            ("a{0001..1000}", "a42", false),
            ("{a,b{1..500}}/*", "b77/x", true),
            // Expanded, as in JS: the other 199 globs match.
            ("b/!(a{1..200})", "b/a7", true),
            ("b/!(a{1..200})", "b/a201", true),
            ("\\{1..200}", "{1..200}", true),
            ("[{1..200}]", "x", false),
        ] {
            assert_eq!(Minimatch::new(glob, true).is_match(url), expected, "{glob} on {url}");
        }
    }

    /// A numeric range is matched, not expanded: this would be 10^12 globs.
    #[test]
    fn large_numeric_ranges_compile() {
        let glob = Minimatch::new("a{1..1000000}/b{1..1000000}", true);
        assert!(glob.is_match("a999999/b1000000"));
        assert!(!glob.is_match("a1000001/b1"));
    }
}
