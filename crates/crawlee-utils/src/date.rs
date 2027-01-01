//! `Date.parse` of JavaScript, a port of V8's (`src/date/dateparser*`).
//!
//! It reads the ISO 8601 form of ECMAScript, and else anything that looks like a date: RFC 2822
//! dates, dates with slashes, month names, and so on. This is how Crawlee for JS reads the
//! `lastmod` of sitemaps and the `Retry-After` header.

use std::iter::Peekable;

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};

/// `Date.parse(text)` of JavaScript; `None` for `NaN`. A time without an offset is local time in
/// JavaScript, and UTC here, so that the result does not depend on the machine.
pub fn parse_date(text: &str) -> Option<DateTime<Utc>> {
    let mut scanner = Scanner { tokens: Tokens { rest: text }.peekable() };
    let (mut day, mut time, mut zone) = (Day::default(), Time::default(), Zone::default());

    let mut next = match read_iso(&mut scanner, &mut day, &mut time, &mut zone) {
        Iso::Complete => None,
        Iso::Invalid => return None,
        Iso::Legacy(token) => token,
    };
    let mut has_number = !day.parts.is_empty();
    while let Some(token) = next {
        match token {
            Token::Number { value, .. } => {
                has_number = true;
                if scanner.skip(':') {
                    if scanner.skip(':') {
                        if !time.parts.is_empty() {
                            return None;
                        }
                        time.parts.extend([value, 0]);
                    } else {
                        if time.parts.len() == 4 {
                            return None;
                        }
                        time.parts.push(value);
                        scanner.skip('.');
                    }
                } else if scanner.peek() == Some(Token::Symbol('.')) && time.expects(value) {
                    time.parts.push(value);
                    scanner.next();
                    let Some(Token::Number { value, digits }) = scanner.next() else { return None };
                    time.finish(milliseconds(value, digits));
                } else if zone.hour.is_some() && zone.minute.is_none() && value < 60 {
                    zone.minute = Some(value);
                } else if time.expects(value) {
                    time.finish(value);
                    let ends = match scanner.peek() {
                        None | Some(Token::Space | Token::Symbol('+' | '-')) => true,
                        Some(Token::Word { keyword: Keyword::Zone(_), length }) => length == 1,
                        _ => false,
                    };
                    if !ends {
                        return None;
                    }
                } else {
                    if day.parts.len() == 3 {
                        return None;
                    }
                    day.parts.push(value);
                    scanner.skip('.');
                    scanner.skip('-');
                }
            }
            Token::Word { keyword: Keyword::HalfDay(hours), .. } if !time.parts.is_empty() => {
                time.half_day = Some(hours);
            }
            Token::Word { keyword: Keyword::Month(month), .. } => {
                day.named_month = Some(month);
                scanner.skip('-');
            }
            Token::Word { keyword: Keyword::Zone(hours), .. } if has_number => zone.set(hours),
            // Any other word is skipped in front of the first number, and nowhere else.
            Token::Word { .. } => {
                if has_number || matches!(scanner.peek(), Some(Token::Number { .. })) {
                    return None;
                }
            }
            Token::Symbol(sign @ ('+' | '-')) if zone.is_utc() || !time.parts.is_empty() => {
                zone.negative = Some(sign == '-');
                let (value, digits) = match scanner.peek() {
                    Some(Token::Number { value, digits }) => {
                        scanner.next();
                        (value, digits)
                    }
                    _ => (0, 0),
                };
                has_number = true;
                (zone.hour, zone.minute) = match digits {
                    _ if scanner.peek() == Some(Token::Symbol(':')) => (Some(value), None),
                    1 | 2 => (Some(value), Some(0)),
                    3 | 4 => (Some(value / 100), Some(value % 100)),
                    _ => return None,
                };
            }
            Token::Symbol('+' | '-' | ')') if has_number => return None,
            Token::Symbol(_) | Token::Space | Token::Unknown => {}
        }
        next = scanner.next();
    }

    let date = day.date()?;
    let offset = zone.seconds();
    date.and_hms_opt(0, 0, 0)?
        .checked_add_signed(time.since_midnight()? - TimeDelta::try_seconds(offset)?)
        .map(|date| date.and_utc())
        // The range of a JavaScript date.
        .filter(|date| date.timestamp_millis().unsigned_abs() <= 8_640_000_000_000_000)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Token {
    /// An unsigned number: its first 9 digits after leading zeros, and how many it was written with.
    Number {
        value: i64,
        digits: usize,
    },
    /// One of `:`, `-`, `+`, `.` and `)`.
    Symbol(char),
    Word {
        keyword: Keyword,
        length: usize,
    },
    Space,
    /// Parentheses with their content, and everything else.
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Keyword {
    Month(u32),
    /// `am` and `pm`, as hours to add.
    HalfDay(i64),
    /// A time zone, as hours from UTC.
    Zone(i64),
    /// The `T` of ISO 8601.
    TimeSeparator,
    Other,
}

fn keyword(word: &str) -> Keyword {
    const MONTHS: [&str; 12] = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
    let is = |keyword: &str| word.eq_ignore_ascii_case(keyword);
    match word.len() {
        1 if is("t") => Keyword::TimeSeparator,
        1 if is("z") => Keyword::Zone(0),
        1 => Keyword::Other,
        2 if is("am") => Keyword::HalfDay(0),
        2 if is("pm") => Keyword::HalfDay(12),
        2 if is("ut") => Keyword::Zone(0),
        2 => Keyword::Other,
        3 if is("utc") || is("gmt") => Keyword::Zone(0),
        3 if is("edt") => Keyword::Zone(-4),
        3 if is("cdt") || is("est") => Keyword::Zone(-5),
        3 if is("cst") || is("mdt") => Keyword::Zone(-6),
        3 if is("mst") || is("pdt") => Keyword::Zone(-7),
        3 if is("pst") => Keyword::Zone(-8),
        // A month counts by its first three letters, whatever follows them.
        _ => word
            .get(..3)
            .and_then(|start| MONTHS.iter().position(|month| start.eq_ignore_ascii_case(month)))
            .map_or(Keyword::Other, |month| Keyword::Month(month as u32 + 1)),
    }
}

struct Tokens<'a> {
    rest: &'a str,
}

impl<'a> Tokens<'a> {
    /// Takes what `wanted` holds for at the start of the rest.
    fn take(&mut self, wanted: impl Fn(char) -> bool) -> &'a str {
        let (taken, rest) = self.rest.split_at(self.rest.find(|c| !wanted(c)).unwrap_or(self.rest.len()));
        self.rest = rest;
        taken
    }
}

impl Iterator for Tokens<'_> {
    type Item = Token;

    fn next(&mut self) -> Option<Token> {
        let c = self.rest.chars().next()?;
        if c.is_ascii_digit() {
            let number = self.take(|c| c.is_ascii_digit());
            let significant = number.trim_start_matches('0').bytes().take(9);
            let value = significant.fold(0, |value, digit| value * 10 + i64::from(digit - b'0'));
            return Some(Token::Number { value, digits: number.len() });
        }
        if c >= 'A' && !crate::js::is_whitespace(c) {
            let word = self.take(|c| c >= 'A' && !crate::js::is_whitespace(c));
            return Some(Token::Word { keyword: keyword(word), length: word.len() });
        }
        self.rest = &self.rest[c.len_utf8()..];
        Some(match c {
            ':' | '-' | '+' | '.' | ')' => Token::Symbol(c),
            '(' => {
                let mut depth = 1;
                let end = self.rest.find(|c| {
                    depth += match c {
                        '(' => 1,
                        ')' => -1,
                        _ => 0,
                    };
                    depth == 0
                });
                self.rest = end.map_or("", |end| &self.rest[end + 1..]);
                Token::Unknown
            }
            _ if crate::js::is_whitespace(c) => Token::Space,
            _ => Token::Unknown,
        })
    }
}

struct Scanner<'a> {
    tokens: Peekable<Tokens<'a>>,
}

impl Scanner<'_> {
    fn next(&mut self) -> Option<Token> {
        self.tokens.next()
    }

    fn peek(&mut self) -> Option<Token> {
        self.tokens.peek().copied()
    }

    fn skip(&mut self, symbol: char) -> bool {
        self.tokens.next_if_eq(&Token::Symbol(symbol)).is_some()
    }

    /// Takes the next token if it is a number of `digits` digits within `range`.
    fn fixed(&mut self, digits: usize, range: std::ops::RangeInclusive<i64>) -> Option<i64> {
        match self.peek() {
            Some(Token::Number { value, digits: written }) if written == digits && range.contains(&value) => {
                self.next();
                Some(value)
            }
            _ => None,
        }
    }
}

/// How far the text follows the ISO 8601 form.
enum Iso {
    Complete,
    /// Not a date, whichever way it is read.
    Invalid,
    /// Another form, to be read on from this token.
    Legacy(Option<Token>),
}

/// Reads `[+-YY]YYYY[-MM[-DD]][THH:mm[:ss[.sss]][Z|+-HH:mm]]`.
fn read_iso(scanner: &mut Scanner<'_>, day: &mut Day, time: &mut Time, zone: &mut Zone) -> Iso {
    if let Some(Token::Symbol(sign @ ('+' | '-'))) = scanner.peek() {
        scanner.next();
        let Some(year) = scanner.fixed(6, i64::from(sign == '-')..=999_999) else {
            // A year of -000000 is taken, and then read as no date.
            if sign == '-' {
                let _ = scanner.fixed(6, 0..=0);
            }
            return Iso::Legacy(Some(Token::Symbol(sign)));
        };
        day.parts.push(if sign == '-' { -year } else { year });
    } else if let Some(year) = scanner.fixed(4, 0..=9999) {
        day.parts.push(year);
    } else {
        return Iso::Legacy(scanner.next());
    }
    for range in [1..=12, 1..=31] {
        if !scanner.skip('-') {
            break;
        }
        let Some(part) = scanner.fixed(2, range) else { return Iso::Legacy(scanner.next()) };
        day.parts.push(part);
    }

    if !matches!(scanner.peek(), Some(Token::Word { keyword: Keyword::TimeSeparator, .. })) {
        if scanner.peek().is_some() {
            return Iso::Legacy(scanner.next());
        }
        // A date without a time is in UTC.
        zone.set(0);
    } else {
        scanner.next();
        if read_iso_time(scanner, time, zone).is_none() || scanner.peek().is_some() {
            return Iso::Invalid;
        }
    }
    day.iso = true;
    Iso::Complete
}

fn read_iso_time(scanner: &mut Scanner<'_>, time: &mut Time, zone: &mut Zone) -> Option<()> {
    let hour = scanner.fixed(2, 0..=24)?;
    // 24:00 is the end of the day; nothing else starts with 24.
    let last = if hour == 24 { 0 } else { 59 };
    time.parts.push(hour);
    scanner.skip(':').then_some(())?;
    time.parts.push(scanner.fixed(2, 0..=last)?);
    if scanner.skip(':') {
        time.parts.push(scanner.fixed(2, 0..=last)?);
        if scanner.skip('.') {
            let Some(Token::Number { value, digits }) = scanner.next() else { return None };
            if hour == 24 && value > 0 {
                return None;
            }
            time.parts.push(milliseconds(value, digits));
        }
    }
    match scanner.peek() {
        Some(Token::Word { keyword: Keyword::Zone(_), length: 1 }) => {
            scanner.next();
            zone.set(0);
        }
        Some(Token::Symbol(sign @ ('+' | '-'))) => {
            scanner.next();
            zone.negative = Some(sign == '-');
            let (hour, minute) = if let Some(both) = scanner.fixed(4, 0..=2359) {
                (both / 100, both % 100)
            } else {
                let hour = scanner.fixed(2, 0..=23)?;
                scanner.skip(':').then_some(())?;
                (hour, scanner.fixed(2, 0..=59)?)
            };
            if minute > 59 {
                return None;
            }
            (zone.hour, zone.minute) = (Some(hour), Some(minute));
        }
        _ => {}
    }
    Some(())
}

/// The milliseconds of a fraction of a second.
fn milliseconds(value: i64, digits: usize) -> i64 {
    match digits {
        1 => value * 100,
        2 => value * 10,
        3 => value,
        _ => value / 10_i64.pow(digits.min(9) as u32 - 3),
    }
}

#[derive(Default)]
struct Day {
    /// Up to three numbers, whose meaning depends on their values and the named month. Those that
    /// are not written are 1, also the year (which makes it 2001).
    parts: Vec<i64>,
    named_month: Option<u32>,
    iso: bool,
}

impl Day {
    fn date(&self) -> Option<NaiveDate> {
        let &first = self.parts.first()?;
        let part = |i: usize| self.parts.get(i).copied().unwrap_or(1);
        let is_day = |value: i64| (1..=31).contains(&value);
        let (mut year, month, day) = match self.named_month {
            None if self.iso || !is_day(first) => (first, part(1), part(2)),
            None => (part(2), first, part(1)),
            Some(month) if is_day(first) => (part(1), i64::from(month), first),
            Some(month) => (first, i64::from(month), part(1)),
        };
        if !self.iso {
            year += match year {
                0..=49 => 2000,
                50..=99 => 1900,
                _ => 0,
            };
        }
        if !(1..=12).contains(&month) || !is_day(day) {
            return None;
        }
        // A day past the end of the month goes on into the next one.
        let first_of_month = NaiveDate::from_ymd_opt(i32::try_from(year).ok()?, month as u32, 1)?;
        first_of_month.checked_add_signed(TimeDelta::days(day - 1))
    }
}

#[derive(Default)]
struct Time {
    /// Hour, minute, second and millisecond, as far as they are read.
    parts: Vec<i64>,
    half_day: Option<i64>,
}

impl Time {
    /// Whether `value` can be the next part after the hour.
    fn expects(&self, value: i64) -> bool {
        match self.parts.len() {
            1 | 2 => value < 60,
            3 => value < 1000,
            _ => false,
        }
    }

    /// Adds the last part that is written.
    fn finish(&mut self, value: i64) {
        self.parts.push(value);
        self.parts.resize(4, 0);
    }

    fn since_midnight(&self) -> Option<TimeDelta> {
        let part = |i: usize| self.parts.get(i).copied().unwrap_or(0);
        let (mut hour, minute, second, millisecond) = (part(0), part(1), part(2), part(3));
        if let Some(hours) = self.half_day {
            if hour > 12 {
                return None;
            }
            hour = hour % 12 + hours;
        }
        let end_of_day = (hour, minute, second, millisecond) == (24, 0, 0, 0);
        let valid = hour < 24 && minute < 60 && second < 60 && millisecond < 1000;
        (valid || end_of_day)
            .then(|| TimeDelta::milliseconds(((hour * 60 + minute) * 60 + second) * 1000 + millisecond))
    }
}

#[derive(Default)]
struct Zone {
    negative: Option<bool>,
    hour: Option<i64>,
    minute: Option<i64>,
}

impl Zone {
    fn set(&mut self, hours: i64) {
        *self = Zone { negative: Some(hours < 0), hour: Some(hours.abs()), minute: Some(0) };
    }

    fn is_utc(&self) -> bool {
        self.hour == Some(0) && self.minute == Some(0)
    }

    /// The offset from UTC in seconds.
    fn seconds(&self) -> i64 {
        let seconds = self.hour.unwrap_or(0) * 3600 + self.minute.unwrap_or(0) * 60;
        match self.negative {
            Some(true) => -seconds,
            Some(false) => seconds,
            None => 0,
        }
    }
}
