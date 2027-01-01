//! Cookie jars: the [`CookieJar`] contract (`CookieJar` of `@crawlee/types`) and its default,
//! in-memory implementation, [`MemoryCookieJar`] (tough-cookie's `CookieJar` over a
//! `MemoryCookieStore`).

use std::collections::HashMap;
use std::net::IpAddr;
use std::ops::RangeInclusive;
use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};
use cookie::SameSite;
use cookie::time::{Date, Duration, Month, OffsetDateTime, PrimitiveDateTime, Time};
use cookie_store::{Cookie, CookieDomain, CookieError, CookieExpiration, CookieStore, RawCookie};
use parking_lot::Mutex;
use serde_json::{Map, Value, json};
use url::{Host, Url};

/// `(domain, path, name)` identifies a cookie in the store.
type CookieKey = (String, String, String);

#[derive(Debug, Default, Clone)]
struct Inner {
    store: CookieStore,
    /// Creation order and time of every cookie, for the RFC 6265 ordering of the `Cookie`
    /// header. `cookie_store` does not keep them, and iterates cookies in hash order.
    created: HashMap<CookieKey, (u64, DateTime<Utc>)>,
    next_sequence: u64,
}

fn key_of(cookie: &cookie_store::Cookie<'_>) -> CookieKey {
    (
        cookie.domain.as_cow().map(|d| d.into_owned()).unwrap_or_default(),
        String::from(&cookie.path),
        cookie.name().to_owned(),
    )
}

impl Inner {
    /// Stores a cookie set by `url` as tough-cookie's `setCookie` does, with its checks; `false`
    /// when one of them left it out without an error.
    fn set(&mut self, cookie: &RawCookie<'static>, url: &Url) -> anyhow::Result<bool> {
        check_public_suffix(cookie)?;
        let cookie = Cookie::try_from_raw_cookie(cookie, url).map_err(|error| match error {
            CookieError::DomainMismatch => anyhow::anyhow!(
                "Cookie not in this host's domain. Cookie:{} Request:{}",
                cookie.domain().unwrap_or("null"),
                url.host_str().unwrap_or("null")
            ),
            error => anyhow::anyhow!("{error}"),
        })?;
        if cookie.secure() == Some(true) && !is_potentially_trustworthy(url) {
            anyhow::bail!("Cookie is Secure but this is not a secure connection");
        }
        if !fulfills_prefix(&cookie) {
            return Ok(false);
        }
        self.insert(cookie, url)?;
        Ok(true)
    }

    /// Stores a cookie unchecked. One that has already expired deletes the stored one, if any.
    fn insert(&mut self, cookie: Cookie<'static>, url: &Url) -> anyhow::Result<()> {
        match self.store.insert(cookie, url) {
            Ok(_) | Err(CookieError::Expired) => {}
            Err(error) => anyhow::bail!("{error}"),
        }
        self.record_new_cookies();
        Ok(())
    }

    /// Assigns a creation sequence number to cookies stored since the last call. A replaced
    /// cookie keeps the creation time of the one it replaced, as RFC 6265 requires.
    fn record_new_cookies(&mut self) {
        for cookie in self.store.iter_any() {
            let key = key_of(cookie);
            if !self.created.contains_key(&key) {
                self.created.insert(key, (self.next_sequence, Utc::now()));
                self.next_sequence += 1;
            }
        }
    }

    /// Matching cookies ordered like tough-cookie (and RFC 6265 section 5.4): longer paths first,
    /// then earlier creation.
    fn ordered_matches(&self, url: &Url) -> Vec<&cookie_store::Cookie<'static>> {
        let mut url = url.clone();
        if is_potentially_trustworthy(&url) {
            // `cookie_store` sends `Secure` cookies to fewer local hosts than tough-cookie does.
            let _ = url.set_scheme("https");
        }
        let mut matches: Vec<(usize, u64, &cookie_store::Cookie<'static>)> = self
            .store
            .matches(&url)
            .into_iter()
            .map(|cookie| {
                let sequence = self.created.get(&key_of(cookie)).map_or(u64::MAX, |created| created.0);
                (String::from(&cookie.path).len(), sequence, cookie)
            })
            .collect();
        matches.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        matches.into_iter().map(|(_, _, cookie)| cookie).collect()
    }
}

/// The cookies of a session (`CookieJar` of `@crawlee/types`), shared between its concurrent
/// requests. [`MemoryCookieJar`] is the default; implement it to keep cookies elsewhere.
///
/// The methods are tough-cookie's, without their options: they behave as with the defaults.
#[async_trait::async_trait]
pub trait CookieJar: std::any::Any + std::fmt::Debug + Send + Sync {
    /// Stores a cookie given in `Set-Cookie` syntax, as if `url` had set it (`setCookie`). Fails
    /// for what is not a cookie, or a cookie `url` may not set; `None` for a cookie left out because
    /// it breaks the rules of its `__Host-` or `__Secure-` prefix.
    async fn set_cookie(&self, cookie: &str, url: &Url) -> anyhow::Result<Option<RawCookie<'static>>>;

    /// The cookies to send to `url`, in `Cookie` header order (`getCookies`).
    async fn get_cookies(&self, url: &Url) -> anyhow::Result<Vec<RawCookie<'static>>>;

    /// The `Cookie` header value for `url`, empty without cookies (`getCookieString`).
    async fn get_cookie_string(&self, url: &Url) -> anyhow::Result<String> {
        let cookies = self.get_cookies(url).await?;
        Ok(cookies.iter().map(|cookie| format!("{}={}", cookie.name(), cookie.value())).collect::<Vec<_>>().join("; "))
    }

    /// The cookies to send to `url` in `Set-Cookie` syntax (`getSetCookieStrings`), written by
    /// [`set_cookie_string`].
    async fn get_set_cookie_strings(&self, url: &Url) -> anyhow::Result<Vec<String>> {
        Ok(self.get_cookies(url).await?.iter().map(set_cookie_string).collect())
    }

    /// The jar as JSON (`serialize`), in the format of tough-cookie's `CookieJar.toJSON()`, which
    /// sessions are saved in.
    async fn serialize(&self) -> anyhow::Result<Value>;

    /// [`serialize`](Self::serialize), synchronously (`toJSON`); `None` for a jar that cannot.
    fn to_json(&self) -> Option<Value>;

    /// A copy of the jar, whose changes leave this one alone (`clone`).
    async fn clone_jar(&self) -> anyhow::Result<Arc<dyn CookieJar>>;
}

/// The default [`CookieJar`]: cookies in memory, as tough-cookie's `CookieJar` keeps them with a
/// `MemoryCookieStore`.
#[derive(Debug, Default)]
pub struct MemoryCookieJar {
    inner: Mutex<Inner>,
}

impl Clone for MemoryCookieJar {
    fn clone(&self) -> Self {
        MemoryCookieJar { inner: Mutex::new(self.inner.lock().clone()) }
    }
}

#[async_trait::async_trait]
impl CookieJar for MemoryCookieJar {
    async fn set_cookie(&self, cookie: &str, url: &Url) -> anyhow::Result<Option<RawCookie<'static>>> {
        let parsed = parse_cookie(cookie.to_owned()).ok_or_else(|| anyhow::anyhow!("Cookie failed to parse"))?;
        let stored = self.inner.lock().set(&parsed, url)?;
        Ok(stored.then_some(parsed))
    }

    async fn get_cookies(&self, url: &Url) -> anyhow::Result<Vec<RawCookie<'static>>> {
        Ok(self.inner.lock().ordered_matches(url).into_iter().map(stored_cookie).collect())
    }

    async fn serialize(&self) -> anyhow::Result<Value> {
        Ok(self.to_json_value())
    }

    fn to_json(&self) -> Option<Value> {
        Some(self.to_json_value())
    }

    async fn clone_jar(&self) -> anyhow::Result<Arc<dyn CookieJar>> {
        Ok(Arc::new(self.clone()))
    }
}

impl MemoryCookieJar {
    pub fn new() -> Self {
        Self::default()
    }

    /// The `Cookie` header value for `url`, or `None` when no cookie applies.
    pub fn cookie_header(&self, url: &Url) -> Option<String> {
        let inner = self.inner.lock();
        let mut header = String::new();
        for (name, value) in inner.ordered_matches(url).into_iter().map(|cookie| cookie.name_value()) {
            if !header.is_empty() {
                header.push_str("; ");
            }
            header.push_str(name);
            header.push('=');
            header.push_str(value);
        }
        (!header.is_empty()).then_some(header)
    }

    /// Stores a cookie given in `Set-Cookie` syntax, as if `url` had set it; `false` when it was
    /// not stored. The synchronous form of [`CookieJar::set_cookie`].
    pub fn store_cookie(&self, cookie: &str, url: &Url) -> bool {
        parse_cookie(cookie.to_owned()).is_some_and(|cookie| self.inner.lock().set(&cookie, url).unwrap_or(false))
    }

    /// Stores every `Set-Cookie` header of a response received from `url`.
    pub fn store_response_cookies<'a>(&self, set_cookie_headers: impl Iterator<Item = &'a str>, url: &Url) {
        let cookies = cookies_from_response(set_cookie_headers);
        if cookies.is_empty() {
            return;
        }
        let mut inner = self.inner.lock();
        for cookie in cookies {
            let _ = inner.set(&cookie, url);
        }
    }

    /// `(name, value)` pairs that would be sent to `url`, in `Cookie` header order.
    pub fn cookies_for(&self, url: &Url) -> Vec<(String, String)> {
        self.inner
            .lock()
            .ordered_matches(url)
            .into_iter()
            .map(|cookie| (cookie.name().to_owned(), cookie.value().to_owned()))
            .collect()
    }

    pub fn clear(&self) {
        let mut inner = self.inner.lock();
        inner.store.clear();
        inner.created.clear();
    }
}

/// A stored cookie with the attributes the store settled on: its path, its domain unless it is
/// host-only, and its expiry (`Max-Age` turned into `Expires`).
fn stored_cookie(cookie: &cookie_store::Cookie<'static>) -> RawCookie<'static> {
    let mut out = RawCookie::new(cookie.name().to_owned(), cookie.value().to_owned());
    out.set_path(String::from(&cookie.path));
    if let CookieDomain::Suffix(domain) = &cookie.domain {
        out.set_domain(domain.clone());
    }
    if let CookieExpiration::AtUtc(at) = &cookie.expires {
        out.set_expires(*at);
    }
    out.set_secure(cookie.secure());
    out.set_http_only(cookie.http_only());
    out.set_same_site(cookie.same_site());
    out
}

/// A cookie in `Set-Cookie` syntax, written as tough-cookie's `Cookie.toString()` writes it:
/// `Expires`, `Max-Age`, `Domain`, `Path`, `Secure`, `HttpOnly`, `SameSite`, in that order.
pub fn set_cookie_string(cookie: &RawCookie<'_>) -> String {
    let mut out = format!("{}={}", cookie.name(), cookie.value());
    if let Some(expires) = cookie.expires_datetime()
        && let Some(expires) = DateTime::from_timestamp(expires.unix_timestamp(), 0)
    {
        out.push_str(&format!("; Expires={}", expires.format("%a, %d %b %Y %H:%M:%S GMT")));
    }
    if let Some(max_age) = cookie.max_age() {
        out.push_str(&format!("; Max-Age={}", max_age.whole_seconds()));
    }
    if let Some(domain) = cookie.domain() {
        out.push_str(&format!("; Domain={domain}"));
    }
    if let Some(path) = cookie.path() {
        out.push_str(&format!("; Path={path}"));
    }
    if cookie.secure() == Some(true) {
        out.push_str("; Secure");
    }
    if cookie.http_only() == Some(true) {
        out.push_str("; HttpOnly");
    }
    // tough-cookie leaves out `SameSite=None`.
    if let Some(same_site) = cookie.same_site().filter(|same_site| !same_site.is_none()) {
        out.push_str(&format!("; SameSite={same_site}"));
    }
    out
}

/// The cookies of a response's `Set-Cookie` headers (`getCookiesFromResponse` of Crawlee for
/// JS). A header that doesn't parse as a cookie is left out.
pub fn cookies_from_response<'a>(set_cookie_headers: impl IntoIterator<Item = &'a str>) -> Vec<RawCookie<'static>> {
    set_cookie_headers.into_iter().filter_map(|header| parse_cookie(header.to_owned())).collect()
}

/// tough-cookie's `Cookie.parse`: a name is required, and control characters are refused in the
/// name and the value.
fn parse_cookie(text: String) -> Option<RawCookie<'static>> {
    let (name, value) = text.split(';').next()?.split_once('=')?;
    if [name, value].iter().any(|part| part.trim().contains(|c| c < '\u{20}')) {
        return None;
    }
    // The `cookie` crate reads only a few exact forms of dates.
    let expires = text
        .split(';')
        .skip(1)
        .filter_map(|attribute| attribute.split_once('='))
        .filter(|(key, _)| key.trim().eq_ignore_ascii_case("expires"))
        .filter_map(|(_, date)| parse_date(date))
        .last();
    let mut cookie = RawCookie::parse(text).ok().filter(|cookie| !cookie.name().is_empty())?;
    match expires {
        Some(expires) => cookie.set_expires(expires),
        None => cookie.unset_expires(),
    }
    Some(cookie)
}

/// A cookie date, by the algorithm of RFC 6265, section 5.1.1 (tough-cookie's `parseDate`): the
/// time, day, month and year are picked out of the text, in whatever order and format.
fn parse_date(date: &str) -> Option<OffsetDateTime> {
    /// The number a token starts with, if it has as many digits, and what follows it.
    fn number(token: &str, digits: RangeInclusive<usize>) -> Option<(u16, &str)> {
        let len = token.find(|c: char| !c.is_ascii_digit()).unwrap_or(token.len());
        digits.contains(&len).then(|| Some((token[..len].parse().ok()?, &token[len..])))?
    }
    fn hours_minutes_seconds(token: &str) -> Option<[u16; 3]> {
        let (hours, rest) = number(token, 1..=2)?;
        let (minutes, rest) = number(rest.strip_prefix(':')?, 1..=2)?;
        let (seconds, _) = number(rest.strip_prefix(':')?, 1..=2)?;
        Some([hours, minutes, seconds])
    }
    fn month_number(token: &str) -> Option<u8> {
        const MONTHS: [&str; 12] = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
        let name = token.get(..3)?.to_ascii_lowercase();
        MONTHS.iter().position(|month| *month == name).map(|index| index as u8 + 1)
    }

    let (mut time, mut day, mut month, mut year) = (None, None, None, None);
    let is_delimiter = |c| matches!(c, '\t' | '\x20'..='\x2F' | '\x3B'..='\x40' | '\x5B'..='\x60' | '\x7B'..='\x7E');
    // The patterns of tough-cookie match no characters beyond Latin-1.
    for token in date.split(is_delimiter).filter(|token| token.chars().all(|c| c <= '\u{FF}')) {
        // Each token is the first part that is still missing and that it reads as.
        if time.is_none()
            && let Some(found) = hours_minutes_seconds(token)
        {
            time = Some(found);
        } else if day.is_none()
            && let Some((found, _)) = number(token, 1..=2)
        {
            day = Some(found);
        } else if month.is_none()
            && let Some(found) = month_number(token)
        {
            month = Some(found);
        } else if year.is_none()
            && let Some((found, _)) = number(token, 2..=4)
        {
            year = Some(found);
        }
    }

    let year = match year? {
        year @ 0..=69 => year + 2000,
        year @ 70..=99 => year + 1900,
        year => year,
    };
    if year < 1601 {
        return None;
    }
    let [hours, minutes, seconds] = time?.map(|part| part as u8);
    let date = Date::from_calendar_date(year.into(), Month::try_from(month?).ok()?, day? as u8).ok()?;
    Some(PrimitiveDateTime::new(date, Time::from_hms(hours, minutes, seconds).ok()?).assume_utc())
}

/// Refuses a `Domain` that is a public suffix, such as `com` or `github.io`: the cookie would go
/// to everyone's sites below it. Of the special-use domains, only `localhost` and `invalid` may
/// be set themselves (`getPublicSuffix` of tough-cookie with `allowSpecialUseDomain`).
fn check_public_suffix(cookie: &RawCookie<'_>) -> anyhow::Result<()> {
    let Ok(CookieDomain::Suffix(domain)) = CookieDomain::try_from(cookie) else { return Ok(()) };
    match domain.as_str() {
        "localhost" | "invalid" => return Ok(()),
        "local" | "example" | "test" => anyhow::bail!(
            "Cookie has domain set to the public suffix \"{domain}\" which is a special use domain. To allow this, \
             configure your CookieJar with {{allowSpecialUseDomain: true, rejectPublicSuffixes: false}}."
        ),
        _ => {}
    }
    if psl::domain(domain.as_bytes()).is_none() && domain.parse::<IpAddr>().is_err() {
        anyhow::bail!("Cookie has domain set to a public suffix");
    }
    Ok(())
}

/// Whether `url` may set and get `Secure` cookies: it is encrypted, or on this machine.
fn is_potentially_trustworthy(url: &Url) -> bool {
    url.scheme() == "https"
        || match url.host() {
            Some(Host::Ipv4(ip)) => ip.is_loopback(),
            Some(Host::Ipv6(ip)) => ip.is_loopback(),
            Some(Host::Domain(host)) => {
                let host = host.trim_end_matches('.');
                host == "localhost" || host.ends_with(".localhost")
            }
            None => false,
        }
}

const SECURE_PREFIX: &str = "__secure-";
const HOST_PREFIX: &str = "__host-";

fn has_prefix(name: &str, prefix: &str) -> bool {
    name.get(..prefix.len()).is_some_and(|start| start.eq_ignore_ascii_case(prefix))
}

/// The rules of the cookie name prefixes: `__Secure-` needs `Secure`, and `__Host-` also an
/// explicit `Path=/` and no `Domain`.
fn fulfills_prefix(cookie: &Cookie<'_>) -> bool {
    let secure = cookie.secure() == Some(true);
    if has_prefix(cookie.name(), HOST_PREFIX) {
        return secure
            && matches!(cookie.domain, CookieDomain::HostOnly(_))
            && cookie.path.is_from_path_attr()
            && String::from(&cookie.path) == "/";
    }
    secure || !has_prefix(cookie.name(), SECURE_PREFIX)
}

/// Whether a pair of a `Cookie` header has a name that a jar checks the attributes of, which a
/// pair does not have.
pub(crate) fn is_prefixed_pair(pair: &str) -> bool {
    pair.contains('=') && (has_prefix(pair, HOST_PREFIX) || has_prefix(pair, SECURE_PREFIX))
}

/// Sets `pairs` in a `Cookie` header: each replaces the cookie of its name, or comes last.
pub(crate) fn set_pairs(header: &str, pairs: &[&str]) -> String {
    let name = |pair: &str| pair.split('=').next().unwrap_or_default().trim().to_owned();
    let mut cookies: Vec<&str> = split_cookie_header(header).collect();
    for pair in pairs {
        match cookies.iter_mut().find(|cookie| name(cookie) == name(pair)) {
            Some(cookie) => *cookie = pair,
            None => cookies.push(pair),
        }
    }
    cookies.join("; ")
}

/// Merges `Cookie` header values into one (`mergeCookies` of Crawlee for JS): later cookies of
/// the same name win, names are compared case-sensitively, and a warning is logged (once) for
/// two names that differ only in case, and for each fragment that isn't a cookie.
pub fn merge_cookies(url: &Url, source_cookies: &[&str]) -> String {
    let jar = MemoryCookieJar::new();
    for source in source_cookies.iter().filter(|source| !source.is_empty()) {
        for fragment in split_cookie_header(source) {
            let Some(cookie) = parse_cookie(fragment.to_owned()) else {
                tracing::warn!("Skipping malformed cookie fragment: '{fragment}'");
                continue;
            };
            let similar = jar
                .cookies_for(url)
                .into_iter()
                .map(|(name, _)| name)
                .find(|name| name != cookie.name() && name.to_lowercase() == cookie.name().to_lowercase());
            if let Some(similar) = similar {
                warn_once(format!(
                    "Found cookies with similar name during cookie merging: '{}' and '{similar}'",
                    cookie.name()
                ));
            }
            // Unchecked: the user gave it, and it has no attributes to check.
            if let Ok(cookie) = Cookie::try_from_raw_cookie(&cookie, url) {
                let _ = jar.inner.lock().insert(cookie, url);
            }
        }
    }
    jar.cookie_header(url).unwrap_or_default()
}

/// `header.split(/ *; */)` without the empty pieces.
pub(crate) fn split_cookie_header(header: &str) -> impl Iterator<Item = &str> {
    header.split(';').map(|piece| piece.trim_matches(' ')).filter(|piece| !piece.is_empty())
}

/// `log.warningOnce` of the global logger: each message once per process.
fn warn_once(message: String) {
    static WARNED: Mutex<Option<std::collections::HashSet<String>>> = Mutex::new(None);
    if WARNED.lock().get_or_insert_with(Default::default).insert(message.clone()) {
        tracing::warn!("{message}");
    }
}

fn iso(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn offset_date_time(time: DateTime<Utc>) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(time.timestamp_millis()) * 1_000_000)
        .unwrap_or(PrimitiveDateTime::MAX.assume_utc())
}

impl MemoryCookieJar {
    /// The jar in the JSON format of tough-cookie's `CookieJar.toJSON()`, which Crawlee for JS
    /// persists sessions in. Expired cookies are left out.
    fn to_json_value(&self) -> Value {
        let inner = self.inner.lock();
        let mut cookies: Vec<(u64, Value)> = inner
            .store
            .iter_unexpired()
            .map(|cookie| {
                let (sequence, created) = inner.created.get(&key_of(cookie)).copied().unwrap_or((u64::MAX, Utc::now()));
                let mut out = Map::new();
                out.insert("key".into(), cookie.name().into());
                out.insert("value".into(), cookie.value().into());
                if let CookieExpiration::AtUtc(at) = &cookie.expires
                    && let Some(at) = DateTime::from_timestamp(at.unix_timestamp(), at.nanosecond())
                {
                    out.insert("expires".into(), iso(at).into());
                }
                let (domain, host_only) = match &cookie.domain {
                    CookieDomain::HostOnly(domain) => (Some(domain.clone()), true),
                    CookieDomain::Suffix(domain) => (Some(domain.clone()), false),
                    CookieDomain::NotPresent | CookieDomain::Empty => (None, true),
                };
                if let Some(domain) = domain {
                    out.insert("domain".into(), domain.into());
                }
                out.insert("path".into(), String::from(&cookie.path).into());
                if cookie.secure() == Some(true) {
                    out.insert("secure".into(), true.into());
                }
                if cookie.http_only() == Some(true) {
                    out.insert("httpOnly".into(), true.into());
                }
                out.insert("hostOnly".into(), host_only.into());
                out.insert("creation".into(), iso(created).into());
                out.insert("lastAccessed".into(), iso(created).into());
                if let Some(same_site) = cookie.same_site() {
                    out.insert("sameSite".into(), same_site.to_string().to_ascii_lowercase().into());
                }
                (sequence, Value::Object(out))
            })
            .collect();
        cookies.sort_by_key(|(sequence, _)| *sequence);
        json!({
            "version": "tough-cookie@6.1.1",
            "storeType": "MemoryCookieStore",
            "rejectPublicSuffixes": true,
            "enableLooseMode": false,
            "allowSpecialUseDomain": true,
            "allowSecureOnLocal": true,
            "enforceSecureOriginOnStorage": true,
            "prefixSecurity": "silent",
            "cookies": cookies.into_iter().map(|(_, cookie)| cookie).collect::<Vec<_>>(),
        })
    }

    /// A jar from the output of [`to_json`](Self::to_json) or tough-cookie's
    /// `CookieJar.toJSON()`. Cookies that cannot be read or have expired are skipped; the others
    /// are not checked again.
    pub fn from_json(value: &Value) -> Self {
        let jar = MemoryCookieJar::new();
        let mut cookies: Vec<&Value> = value["cookies"].as_array().map(|c| c.iter().collect()).unwrap_or_default();
        // Oldest first, so the creation order survives.
        cookies.sort_by_key(|cookie| cookie["creation"].as_str().unwrap_or_default().to_owned());
        let now = Utc::now();
        let mut inner = jar.inner.lock();
        for cookie in cookies {
            let (Some(name), Some(domain)) = (cookie["key"].as_str(), cookie["domain"].as_str()) else {
                continue;
            };
            let path = cookie["path"].as_str().unwrap_or("/");
            let mut restored = RawCookie::new(name.to_owned(), cookie["value"].as_str().unwrap_or_default().to_owned());
            restored.set_path(path.to_owned());
            if cookie["hostOnly"] != Value::Bool(true) {
                restored.set_domain(domain.to_owned());
            }
            let created = cookie["creation"]
                .as_str()
                .and_then(|c| DateTime::parse_from_rfc3339(c).ok())
                .map_or(now, |c| c.with_timezone(&Utc));
            // tough-cookie keeps `Max-Age` as `maxAge`, counted from the creation; `expires` otherwise.
            let expires = match (&cookie["maxAge"], cookie["expires"].as_str()) {
                (Value::Number(max_age), _) => {
                    max_age.as_i64().map(|secs| Some(offset_date_time(created).saturating_add(Duration::seconds(secs))))
                }
                (_, Some(expires)) if expires != "Infinity" => DateTime::parse_from_rfc3339(expires)
                    .ok()
                    .map(|expires| Some(offset_date_time(expires.with_timezone(&Utc)))),
                _ => Some(None),
            };
            let Some(expires) = expires else { continue };
            restored.set_expires(expires);
            restored.set_secure((cookie["secure"] == Value::Bool(true)).then_some(true));
            restored.set_http_only((cookie["httpOnly"] == Value::Bool(true)).then_some(true));
            restored.set_same_site(cookie["sameSite"].as_str().and_then(|same_site| {
                match same_site.to_ascii_lowercase().as_str() {
                    "strict" => Some(SameSite::Strict),
                    "lax" => Some(SameSite::Lax),
                    "none" => Some(SameSite::None),
                    _ => None,
                }
            }));
            let Ok(url) = Url::parse(&format!("https://{}/", domain.trim_start_matches('.'))) else {
                continue;
            };
            if inner.store.insert_raw(&restored, &url).is_ok() {
                let key = (domain.trim_start_matches('.').to_ascii_lowercase(), path.to_owned(), name.to_owned());
                let sequence = inner.next_sequence;
                inner.next_sequence += 1;
                inner.created.insert(key, (sequence, created));
            }
        }
        inner.record_new_cookies();
        drop(inner);
        jar
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cookies_are_merged_as_in_js() {
        let url = Url::parse("https://x.dev/p").unwrap();
        assert_eq!(merge_cookies(&url, &["b=1; a=2", "", "B=3;  ; a=4"]), "b=1; a=4; B=3");
        assert_eq!(merge_cookies(&url, &["foo; =x; a=b=c; c=\u{1}d"]), "a=b=c");
        assert_eq!(merge_cookies(&url, &[]), "");
    }

    #[test]
    fn response_cookies_leave_out_what_is_not_a_cookie() {
        let cookies = cookies_from_response(["a=1; Path=/x", "foo", "b=\"q\""]);
        let pairs: Vec<_> = cookies.iter().map(|cookie| (cookie.name(), cookie.value())).collect();
        assert_eq!(pairs, [("a", "1"), ("b", "\"q\"")]);
    }

    #[tokio::test]
    async fn stores_and_sends_cookies() {
        let jar = MemoryCookieJar::new();
        let url = Url::parse("https://example.com/a").unwrap();
        jar.store_response_cookies(["sid=1; Path=/", "theme=dark"].into_iter(), &url);
        assert_eq!(jar.cookie_header(&url).as_deref(), Some("sid=1; theme=dark"));
        assert_eq!(jar.cookie_header(&Url::parse("https://other.com/").unwrap()), None);

        let jar: Arc<dyn CookieJar> = Arc::new(jar);
        assert_eq!(jar.get_cookie_string(&url).await.unwrap(), "sid=1; theme=dark");
        assert_eq!(jar.get_set_cookie_strings(&url).await.unwrap(), ["sid=1; Path=/", "theme=dark; Path=/"]);
        let copy = jar.clone_jar().await.unwrap();
        copy.set_cookie("sid=override", &url).await.unwrap();
        assert_eq!(copy.get_cookie_string(&url).await.unwrap(), "sid=override; theme=dark");
        // The copy's cookies are its own.
        assert_eq!(jar.get_cookie_string(&url).await.unwrap(), "sid=1; theme=dark");
        assert!(jar.set_cookie("foo", &url).await.is_err());
        assert!(jar.set_cookie("x=1; Domain=other.com", &url).await.is_err());
    }

    #[test]
    fn header_order_follows_rfc6265() {
        let jar = MemoryCookieJar::new();
        let url = Url::parse("https://example.com/shop/cart").unwrap();
        for header in ["z=1; Path=/", "a=2; Path=/", "deep=3; Path=/shop", "m=4; Path=/"] {
            jar.store_response_cookies(std::iter::once(header), &url);
        }
        // Longer paths first, then creation order (not alphabetical, not hash order).
        assert_eq!(jar.cookie_header(&url).as_deref(), Some("deep=3; z=1; a=2; m=4"));

        // Replacing a cookie keeps its original creation time.
        jar.store_response_cookies(std::iter::once("z=updated; Path=/"), &url);
        assert_eq!(jar.cookie_header(&url).as_deref(), Some("deep=3; z=updated; a=2; m=4"));
    }

    #[test]
    fn tough_cookie_json_round_trip() {
        let jar = MemoryCookieJar::new();
        let url = Url::parse("https://shop.example.com/cart").unwrap();
        for header in [
            "b=2; Path=/",
            "a=1; Path=/; Domain=example.com; Secure; HttpOnly; SameSite=Lax; Max-Age=3600",
            "old=x; Path=/; Max-Age=0",
        ] {
            jar.store_response_cookies(std::iter::once(header), &url);
        }

        let json = jar.to_json().unwrap();
        let cookies = json["cookies"].as_array().unwrap();
        assert_eq!(cookies.len(), 2, "expired cookies are not saved");
        assert_eq!(cookies[0]["key"], "b");
        assert_eq!(cookies[0]["hostOnly"], true);
        assert_eq!(cookies[0]["domain"], "shop.example.com");
        assert_eq!(cookies[1]["domain"], "example.com");
        assert_eq!(cookies[1]["hostOnly"], false);
        assert_eq!(cookies[1]["secure"], true);
        assert_eq!(cookies[1]["sameSite"], "lax");
        assert!(cookies[1]["expires"].is_string());

        let restored = MemoryCookieJar::from_json(&json);
        assert_eq!(restored.cookie_header(&url).as_deref(), Some("b=2; a=1"));
        // The domain cookie applies to the whole domain; the host-only one does not.
        let other = Url::parse("https://www.example.com/").unwrap();
        assert_eq!(restored.cookie_header(&other).as_deref(), Some("a=1"));
    }

    #[test]
    fn reads_tough_cookie_output() {
        // Written by `new CookieJar().setCookie(...)` + `toJSON()` in Node.
        let json = serde_json::json!({
            "version": "tough-cookie@6.0.1",
            "storeType": "MemoryCookieStore",
            "rejectPublicSuffixes": true,
            "cookies": [
                { "key": "sid", "value": "abc", "domain": "example.com", "path": "/", "hostOnly": true,
                  "creation": "2026-01-01T00:00:00.000Z", "lastAccessed": "2026-01-01T00:00:00.000Z" },
                { "key": "gone", "value": "1", "expires": "2020-01-01T00:00:00.000Z", "domain": "example.com",
                  "path": "/", "hostOnly": true, "creation": "2019-01-01T00:00:00.000Z" },
                { "key": "a", "value": "1", "maxAge": 3600, "domain": "example.com", "path": "/", "secure": true,
                  "httpOnly": true, "hostOnly": false, "creation": "2099-01-01T00:00:00.000Z", "sameSite": "lax" },
                { "key": "stale", "value": "1", "maxAge": 60, "domain": "example.com", "path": "/",
                  "hostOnly": true, "creation": "2020-01-01T00:00:00.000Z" }
            ]
        });
        let jar = MemoryCookieJar::from_json(&json);
        assert_eq!(jar.cookie_header(&Url::parse("https://example.com/x").unwrap()).as_deref(), Some("sid=abc; a=1"));
        let sub = Url::parse("https://www.example.com/").unwrap();
        assert_eq!(jar.cookie_header(&sub).as_deref(), Some("a=1"));
    }

    /// A new jar after `cookie` was set by `url`: the error, and what it then sends to `url`.
    async fn set_by(cookie: &str, url: &str) -> (Option<String>, String) {
        let jar = MemoryCookieJar::new();
        let url = Url::parse(url).unwrap();
        let error = jar.set_cookie(cookie, &url).await.err().map(|error| error.to_string());
        assert_eq!(
            MemoryCookieJar::new().store_cookie(cookie, &url),
            jar.set_cookie(cookie, &url).await.is_ok_and(|c| c.is_some())
        );
        (error, jar.cookie_header(&url).unwrap_or_default())
    }

    #[tokio::test]
    async fn cookies_for_a_public_suffix_are_refused() {
        let public = "Cookie has domain set to a public suffix";
        for (domain, url) in [
            ("com", "https://shop.example.com/"),
            ("co.uk", "https://shop.co.uk/"),
            ("github.io", "https://x.github.io/"),
            ("github.io", "https://github.io/"),
            ("corpz", "http://foo.corpz/"),
        ] {
            assert_eq!(set_by(&format!("a=1; Domain={domain}"), url).await, (Some(public.to_owned()), String::new()));
        }
        let (error, _) = set_by("a=1; Domain=test", "https://x.test/").await;
        assert!(
            error.unwrap().starts_with("Cookie has domain set to the public suffix \"test\" which is a special use")
        );
        for (domain, url) in [
            ("example.com", "https://shop.example.com/"),
            (".example.com", "https://shop.example.com/"),
            ("x.github.io", "https://x.github.io/"),
            ("x.test", "https://y.x.test/"),
            ("localhost", "http://localhost/"),
            ("127.0.0.1", "http://127.0.0.1/"),
            ("foo.corpz", "http://a.foo.corpz/"),
            ("", "https://shop.example.com/"),
        ] {
            assert_eq!(set_by(&format!("a=1; Domain={domain}"), url).await, (None, "a=1".to_owned()), "{domain}");
        }
    }

    #[tokio::test]
    async fn secure_cookies_need_a_trustworthy_origin() {
        for url in ["http://example.com/", "http://10.0.0.1/"] {
            let error = "Cookie is Secure but this is not a secure connection".to_owned();
            assert_eq!(set_by("a=1; Secure", url).await, (Some(error), String::new()));
        }
        for url in [
            "https://example.com/",
            "http://localhost/",
            "http://localhost./",
            "http://a.localhost/",
            "http://127.0.0.5/",
            "http://[::1]/",
        ] {
            assert_eq!(set_by("a=1; Secure", url).await, (None, "a=1".to_owned()), "{url}");
        }
    }

    /// Cookies that break the rules of their `__Secure-` or `__Host-` prefix are left out without
    /// an error.
    #[tokio::test]
    async fn prefixed_cookies_are_checked() {
        for (cookie, kept) in [
            ("__Secure-a=1", false),
            ("__secure-a=1; Secure", true),
            ("__Host-a=1; Secure; Path=/", true),
            ("__Host-a=1; Path=/", false),
            ("__Host-a=1; Secure", false),
            ("__Host-a=1; Secure; Path=/; Domain=x.dev", false),
        ] {
            let sent = if kept { cookie.split(';').next().unwrap() } else { "" };
            assert_eq!(set_by(cookie, "https://x.dev/").await, (None, sent.to_owned()), "{cookie}");
        }
        // The jar leaves one out of a response, but a `Cookie` header given by the user keeps it.
        let url = Url::parse("http://x.dev/").unwrap();
        assert_eq!(merge_cookies(&url, &["b=2; __Host-a=1", "__Host-a=2"]), "b=2; __Host-a=2");
    }

    #[test]
    fn expires_is_parsed_as_rfc6265_says() {
        let expires = |date: &str| {
            let cookie = parse_cookie(format!("a=1; Expires={date}")).unwrap();
            cookie.expires_datetime().map(|at| at.unix_timestamp())
        };
        for date in [
            "Thu, 1 Jan 2099 00:00:00 GMT",
            "Thu, 01 Jan 2099 00:00:00 UTC",
            "1 Jan 2099 0:0:0 +0000",
            "Thu Jan 01 2099 00:00:00",
            "1 january 2099 00:00:00",
            "1 Jan 2099 00:00:00; Expires=x",
        ] {
            assert_eq!(expires(date), Some(4_070_908_800), "{date}");
        }
        assert_eq!(expires("Thu, 01-Jan-69 00:00:00 GMT"), Some(3_124_224_000));
        assert_eq!(expires("Thu, 01-Jan-70 00:00:00 GMT"), Some(0));
        for date in
            ["31 Feb 2099 00:00:00", "2099-01-01T00:00:00Z", "1 Jan 1600 00:00:00", "1 Jan 2099 24:00:00", "garbage"]
        {
            assert_eq!(expires(date), None, "{date}");
        }
    }

    #[tokio::test]
    async fn deleting_a_cookie_succeeds() {
        let jar = MemoryCookieJar::new();
        let url = Url::parse("https://x.dev/").unwrap();
        for deletion in ["sid=; Max-Age=0", "sid=deleted; Expires=Thu, 1 Jan 1970 00:00:00 GMT"] {
            jar.set_cookie("sid=abc", &url).await.unwrap();
            // Twice: a cookie the jar does not have can be deleted too.
            jar.set_cookie(deletion, &url).await.unwrap();
            jar.set_cookie(deletion, &url).await.unwrap();
            assert_eq!(jar.cookie_header(&url), None, "{deletion}");
        }
    }

    /// Only the name and the value must be free of control characters.
    #[test]
    fn control_characters_outside_the_pair_are_allowed() {
        let cookie = parse_cookie("a\t=1;\tPath=/x; b=\u{1}".to_owned()).unwrap();
        assert_eq!((cookie.name(), cookie.value(), cookie.path()), ("a", "1", Some("/x")));
        assert!(parse_cookie("a=1\t2".to_owned()).is_none());
    }

    /// The saved expiry is the same after any number of restores, and a restored cookie is not
    /// checked again.
    #[test]
    fn a_restored_jar_saves_the_same_json() {
        let cookie = |key: &str, more: Value| {
            let mut cookie = json!({
                "key": key, "value": "1", "domain": "example.com", "path": "/", "hostOnly": false,
                "creation": "2026-01-01T00:00:00.000Z", "lastAccessed": "2026-01-01T00:00:00.000Z",
            });
            cookie.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
            cookie
        };
        let saved = json!({
            "version": "tough-cookie@6.1.1",
            "storeType": "MemoryCookieStore",
            "rejectPublicSuffixes": true,
            "enableLooseMode": false,
            "allowSpecialUseDomain": true,
            "allowSecureOnLocal": true,
            "enforceSecureOriginOnStorage": true,
            "prefixSecurity": "silent",
            "cookies": [
                cookie("a", json!({ "expires": "2099-01-01T00:00:00.789Z" })),
                cookie("__Host-b", json!({ "domain": "com", "creation": "2026-01-02T00:00:00.000Z",
                    "lastAccessed": "2026-01-02T00:00:00.000Z" })),
                cookie("c", json!({ "value": "x;y", "creation": "2026-01-03T00:00:00.000Z",
                    "lastAccessed": "2026-01-03T00:00:00.000Z", "sameSite": "lax", "httpOnly": true })),
            ],
        });
        assert_eq!(MemoryCookieJar::from_json(&saved).to_json().unwrap(), saved);
    }
}
