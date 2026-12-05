//! Cookie jars: the [`CookieJar`] contract (`CookieJar` of `@crawlee/types`) and its default,
//! in-memory implementation, [`MemoryCookieJar`] (tough-cookie's `CookieJar` over a
//! `MemoryCookieStore`).

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};
use cookie_store::{CookieDomain, CookieExpiration, CookieStore, RawCookie};
use parking_lot::Mutex;
use serde_json::{Map, Value, json};
use url::Url;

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
        let mut matches: Vec<(usize, u64, &cookie_store::Cookie<'static>)> = self
            .store
            .matches(url)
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
    /// for what is not a cookie, or a cookie `url` may not set.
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
        let mut inner = self.inner.lock();
        inner.store.parse(cookie, url).map_err(|error| anyhow::anyhow!("{error}"))?;
        inner.record_new_cookies();
        Ok(Some(parsed))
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
        let mut inner = self.inner.lock();
        let stored = inner.store.parse(cookie, url).is_ok();
        inner.record_new_cookies();
        stored
    }

    /// Stores every `Set-Cookie` header of a response received from `url`.
    pub fn store_response_cookies<'a>(&self, set_cookie_headers: impl Iterator<Item = &'a str>, url: &Url) {
        let cookies = cookies_from_response(set_cookie_headers);
        if cookies.is_empty() {
            return;
        }
        let mut inner = self.inner.lock();
        // One at a time, so cookies of one response get creation times in header order.
        for cookie in cookies {
            inner.store.store_response_cookies(std::iter::once(cookie), url);
            inner.record_new_cookies();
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

/// tough-cookie's `Cookie.parse`: a name is required, control characters are refused.
fn parse_cookie(text: String) -> Option<RawCookie<'static>> {
    if text.trim().chars().any(|c| c < '\u{20}') {
        return None;
    }
    RawCookie::parse(text).ok().filter(|cookie| !cookie.name().is_empty())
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
            jar.store_cookie(fragment, url);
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
                    && let Some(at) = DateTime::from_timestamp(at.unix_timestamp(), 0)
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
            "version": "tough-cookie@6.0.1",
            "storeType": "MemoryCookieStore",
            "rejectPublicSuffixes": true,
            "enableLooseMode": false,
            "allowSpecialUseDomain": true,
            "prefixSecurity": "silent",
            "cookies": cookies.into_iter().map(|(_, cookie)| cookie).collect::<Vec<_>>(),
        })
    }

    /// A jar from the output of [`to_json`](Self::to_json) or tough-cookie's
    /// `CookieJar.toJSON()`. Cookies that cannot be read or have expired are skipped.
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
            let value = cookie["value"].as_str().unwrap_or_default();
            let path = cookie["path"].as_str().unwrap_or("/");
            let mut header = format!("{name}={value}; Path={path}");
            if cookie["hostOnly"] != Value::Bool(true) {
                header.push_str(&format!("; Domain={domain}"));
            }
            let created = cookie["creation"]
                .as_str()
                .and_then(|c| DateTime::parse_from_rfc3339(c).ok())
                .map_or(now, |c| c.with_timezone(&Utc));
            // tough-cookie keeps `Max-Age` as `maxAge`, counted from the creation; `expires` otherwise.
            let expires = match (&cookie["maxAge"], cookie["expires"].as_str()) {
                (Value::Number(max_age), _) => {
                    max_age.as_i64().map(|secs| Some(created + chrono::Duration::seconds(secs)))
                }
                (_, Some(expires)) if expires != "Infinity" => {
                    DateTime::parse_from_rfc3339(expires).ok().map(|e| Some(e.with_timezone(&Utc)))
                }
                _ => Some(None),
            };
            let Some(expires) = expires else { continue };
            if let Some(expires) = expires {
                let seconds = (expires - now).num_seconds();
                if seconds <= 0 {
                    continue;
                }
                header.push_str(&format!("; Max-Age={seconds}"));
            }
            if cookie["secure"] == Value::Bool(true) {
                header.push_str("; Secure");
            }
            if cookie["httpOnly"] == Value::Bool(true) {
                header.push_str("; HttpOnly");
            }
            if let Some(same_site) = cookie["sameSite"].as_str() {
                header.push_str(&format!("; SameSite={same_site}"));
            }
            let Ok(url) = Url::parse(&format!("https://{}{path}", domain.trim_start_matches('.'))) else {
                continue;
            };
            if inner.store.parse(&header, &url).is_ok() {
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
}
