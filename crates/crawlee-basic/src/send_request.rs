//! [`SendRequestOptions`]: what `context.sendRequest(overrideRequest, overrideOptions)` of Crawlee
//! for JS takes, for [`BasicContext::send_request_with`](crate::BasicContext::send_request_with).

use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use bytes::Bytes;
use http::Method;
use http::header::{AUTHORIZATION, CONTENT_TYPE, COOKIE, HeaderMap, HeaderName, HeaderValue};
use serde::Serialize;
use url::Url;

use crawlee_core::Request;
use crawlee_http_client::{CookieJar, HttpRequest};

/// The query string of a request (`searchParams`). It replaces the URL's query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SearchParams {
    /// The query as written, with or without a leading `?` (a string in JS).
    Raw(String),
    /// Pairs, URL-encoded as a form is (an object or `URLSearchParams` in JS; give `""` for the
    /// `null` values of JS).
    Pairs(Vec<(String, String)>),
}

impl From<&str> for SearchParams {
    fn from(query: &str) -> Self {
        SearchParams::Raw(query.to_owned())
    }
}

impl<K: Into<String>, V: Into<String>> FromIterator<(K, V)> for SearchParams {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(pairs: I) -> Self {
        SearchParams::Pairs(pairs.into_iter().map(|(key, value)| (key.into(), value.into())).collect())
    }
}

/// Overrides of the request a handler sends with
/// [`send_request_with`](crate::BasicContext::send_request_with). Everything left unset is taken
/// from the request being handled (its URL, method, headers and payload) and from its session
/// (its proxy and cookies), as in Crawlee for JS.
#[derive(Clone, Debug, Default)]
pub struct SendRequestOptions {
    pub url: Option<Url>,
    pub method: Option<Method>,
    /// Set over the request's headers, one name at a time.
    pub headers: HeaderMap,
    /// At most one of `body`, `form` and `json` may be set.
    pub body: Option<Bytes>,
    /// URL-encoded, with `content-type: application/x-www-form-urlencoded` unless set.
    pub form: Option<Vec<(String, String)>>,
    /// Serialized, with `content-type: application/json` unless set.
    pub json: Option<serde_json::Value>,
    pub search_params: Option<SearchParams>,
    /// Basic authentication; either may be missing.
    pub username: Option<String>,
    pub password: Option<String>,
    /// Instead of the session's proxy.
    pub proxy_url: Option<Url>,
    /// Instead of the session's cookie jar.
    pub cookie_jar: Option<Arc<dyn CookieJar>>,
    /// For the whole exchange (`timeoutMillis`). Without one, the client's default applies: 30 s
    /// for the built-in transports, as for impit in JS; none for a custom one.
    pub timeout: Option<Duration>,
    /// Also when the session's proxy does not ask for it.
    pub ignore_tls_errors: bool,
    /// `Some(false)` returns a redirect response instead of following it (`followRedirect`).
    pub follow_redirect: Option<bool>,
}

impl SendRequestOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn url(mut self, url: Url) -> Self {
        self.url = Some(url);
        self
    }

    pub fn method(mut self, method: Method) -> Self {
        self.method = Some(method);
        self
    }

    pub fn header(mut self, name: HeaderName, value: HeaderValue) -> Self {
        self.headers.insert(name, value);
        self
    }

    pub fn body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = Some(body.into());
        self
    }

    pub fn form<K: Into<String>, V: Into<String>>(mut self, form: impl IntoIterator<Item = (K, V)>) -> Self {
        self.form = Some(form.into_iter().map(|(key, value)| (key.into(), value.into())).collect());
        self
    }

    pub fn json<T: Serialize + ?Sized>(mut self, json: &T) -> Result<Self, serde_json::Error> {
        self.json = Some(serde_json::to_value(json)?);
        Ok(self)
    }

    pub fn search_params(mut self, params: impl Into<SearchParams>) -> Self {
        self.search_params = Some(params.into());
        self
    }

    pub fn basic_auth(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.username = Some(username.into());
        self.password = Some(password.into());
        self
    }

    pub fn proxy_url(mut self, proxy_url: Url) -> Self {
        self.proxy_url = Some(proxy_url);
        self
    }

    pub fn cookie_jar(mut self, cookie_jar: Arc<dyn CookieJar>) -> Self {
        self.cookie_jar = Some(cookie_jar);
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn ignore_tls_errors(mut self, ignore: bool) -> Self {
        self.ignore_tls_errors = ignore;
        self
    }

    pub fn follow_redirect(mut self, follow: bool) -> Self {
        self.follow_redirect = Some(follow);
        self
    }

    /// The HTTP request for `origin` with these overrides (`processHttpRequestOptions`).
    pub fn build_request(&self, origin: &Request) -> anyhow::Result<HttpRequest> {
        let mut url = match &self.url {
            Some(url) => url.clone(),
            None => Url::parse(&origin.url)?,
        };
        let method = match &self.method {
            Some(method) => method.clone(),
            None => Method::from_bytes(origin.method.as_bytes())?,
        };
        let mut headers = HeaderMap::new();
        for (name, value) in &origin.headers {
            let name = HeaderName::from_bytes(name.as_bytes())?;
            // Names that differ in case are one header, joined as fetch's `Headers` joins them.
            let value = match headers.get(&name) {
                Some(previous) => {
                    let separator: &[u8] = if name == COOKIE { b"; " } else { b", " };
                    HeaderValue::from_bytes(&[previous.as_bytes(), separator, value.as_bytes()].concat())?
                }
                None => HeaderValue::from_bytes(value.as_bytes())?,
            };
            headers.insert(name, value);
        }
        for name in self.headers.keys() {
            headers.remove(name);
            for value in self.headers.get_all(name) {
                headers.append(name.clone(), value.clone());
            }
        }

        match &self.search_params {
            None => {}
            Some(SearchParams::Raw(query)) => {
                let query = query.strip_prefix('?').unwrap_or(query);
                url.set_query((!query.is_empty()).then_some(query));
            }
            Some(SearchParams::Pairs(pairs)) => {
                let query = url::form_urlencoded::Serializer::new(String::new()).extend_pairs(pairs).finish();
                url.set_query((!query.is_empty()).then_some(&query));
            }
        }

        let bodies = [self.body.is_some(), self.form.is_some(), self.json.is_some()];
        if bodies.into_iter().filter(|set| *set).count() > 1 {
            anyhow::bail!("At most one of `body`, `form` and `json` may be specified in sendRequest arguments");
        }
        let bodyless = method == Method::GET || method == Method::HEAD;
        if bodyless && bodies.contains(&true) {
            anyhow::bail!("Request with GET/HEAD method cannot have body.");
        }
        let body = if let Some(form) = &self.form {
            if !headers.contains_key(CONTENT_TYPE) {
                headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/x-www-form-urlencoded"));
            }
            Some(Bytes::from(url::form_urlencoded::Serializer::new(String::new()).extend_pairs(form).finish()))
        } else if let Some(json) = &self.json {
            if !headers.contains_key(CONTENT_TYPE) {
                headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            }
            Some(Bytes::from(crawlee_utils::js::to_json(json, false)?))
        } else if let Some(body) = &self.body {
            Some(body.clone())
        } else if bodyless {
            // A GET or HEAD request has no body, so the crawled request's payload is not reused.
            None
        } else {
            let payload = origin.payload.clone().map(Bytes::from);
            // The payload is a string, for which fetch adds this content type when none is set.
            if payload.is_some() && !headers.contains_key(CONTENT_TYPE) {
                headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/plain;charset=UTF-8"));
            }
            payload
        };

        if self.username.is_some() || self.password.is_some() {
            let credentials = format!(
                "{}:{}",
                self.username.as_deref().unwrap_or_default(),
                self.password.as_deref().unwrap_or_default()
            );
            let encoded = base64::engine::general_purpose::STANDARD.encode(credentials);
            headers.insert(AUTHORIZATION, HeaderValue::from_str(&format!("Basic {encoded}"))?);
        }

        Ok(HttpRequest { method, url, headers, body })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn origin() -> Request {
        let mut request = Request::builder("https://a.dev/search?q=old")
            .method("POST")
            .payload("original body")
            .header("x-origin", "1")
            .header("content-type", "text/plain")
            .build()
            .unwrap();
        request.headers.insert("Accept".into(), "text/html".into());
        request
    }

    #[test]
    fn without_overrides_it_is_the_current_request() {
        let built = SendRequestOptions::new().build_request(&origin()).unwrap();
        assert_eq!(built.method, Method::POST);
        assert_eq!(built.url.as_str(), "https://a.dev/search?q=old");
        assert_eq!(built.headers["x-origin"], "1");
        assert_eq!(built.headers["accept"], "text/html");
        assert_eq!(built.body.as_deref(), Some(&b"original body"[..]));
    }

    /// As `new Request(url, { body: payload })` in JS, a reused string payload is sent as
    /// `text/plain;charset=UTF-8` unless the request sets a content type; a body or `json` given
    /// to `send_request` doesn't get it.
    #[test]
    fn a_reused_payload_is_plain_text_unless_typed() {
        let untyped = Request::builder("https://a.dev/").method("POST").payload("plain text").build().unwrap();
        let built = SendRequestOptions::new().build_request(&untyped).unwrap();
        assert_eq!(built.headers[CONTENT_TYPE], "text/plain;charset=UTF-8");
        let json = SendRequestOptions::new().json(&serde_json::json!({ "foo": "bar" })).unwrap();
        assert_eq!(json.build_request(&untyped).unwrap().headers[CONTENT_TYPE], "application/json");
        let get = SendRequestOptions::new().method(Method::GET).build_request(&untyped).unwrap();
        assert!(!get.headers.contains_key(CONTENT_TYPE));

        let typed = Request::builder("https://a.dev/")
            .method("POST")
            .payload("{}")
            .header("content-type", "application/vnd.api+json")
            .build()
            .unwrap();
        let built = SendRequestOptions::new().build_request(&typed).unwrap();
        assert_eq!(built.headers[CONTENT_TYPE], "application/vnd.api+json");
    }

    #[test]
    fn a_get_or_head_leaves_out_the_payload() {
        for method in [Method::GET, Method::HEAD] {
            let built = SendRequestOptions::new().method(method).build_request(&origin()).unwrap();
            assert_eq!(built.body, None);
        }
    }

    /// As `new Request()` of fetch.
    #[test]
    fn a_get_or_head_refuses_a_body() {
        for method in [Method::GET, Method::HEAD] {
            let options = || SendRequestOptions::new().method(method.clone());
            for options in [options().body(""), options().form([("a", "b")]), options().json(&1).unwrap()] {
                let err = options.build_request(&origin()).unwrap_err();
                assert_eq!(err.to_string(), "Request with GET/HEAD method cannot have body.");
            }
        }
    }

    /// Header names that differ only in case are one header, whose values fetch's `Headers` joins.
    #[test]
    fn repeated_headers_are_joined() {
        let mut request = origin();
        for (name, value) in [("x-a", "1"), ("X-A", "é"), ("cookie", "a=1; b=2"), ("Cookie", "c=3")] {
            request.headers.insert(name.into(), value.into());
        }
        let built = SendRequestOptions::new().build_request(&request).unwrap();
        assert_eq!(built.headers.get_all("x-a").iter().count(), 1);
        assert_eq!(built.headers["x-a"].as_bytes(), "1, é".as_bytes());
        assert_eq!(built.headers["cookie"], "a=1; b=2; c=3");
    }

    #[test]
    fn overrides_replace_and_add() {
        let options = SendRequestOptions::new()
            .method(Method::PUT)
            .header(HeaderName::from_static("accept"), HeaderValue::from_static("application/json"))
            .search_params([("q", "new value"), ("page", "2")].into_iter().collect::<SearchParams>())
            .json(&serde_json::json!({ "a": 1 }))
            .unwrap()
            .basic_auth("user", "pässword");
        let built = options.build_request(&origin()).unwrap();
        assert_eq!(built.method, Method::PUT);
        assert_eq!(built.url.as_str(), "https://a.dev/search?q=new+value&page=2", "the query is replaced");
        assert_eq!(built.headers["accept"], "application/json");
        assert_eq!(built.headers["content-type"], "text/plain", "an explicit content type is kept");
        assert_eq!(built.body.as_deref(), Some(&br#"{"a":1}"#[..]));
        let expected = base64::engine::general_purpose::STANDARD.encode("user:pässword");
        assert_eq!(built.headers["authorization"], format!("Basic {expected}").as_str());
    }

    #[test]
    fn forms_and_raw_queries() {
        let mut request = origin();
        request.headers.shift_remove("content-type");
        let built = SendRequestOptions::new()
            .form([("a", "1 2"), ("b", "&")])
            .search_params("?x=1")
            .build_request(&request)
            .unwrap();
        assert_eq!(built.body.as_deref(), Some(&b"a=1+2&b=%26"[..]));
        assert_eq!(built.headers["content-type"], "application/x-www-form-urlencoded");
        assert_eq!(built.url.query(), Some("x=1"));
        let cleared = SendRequestOptions::new().search_params("").build_request(&request).unwrap();
        assert_eq!(cleared.url.query(), None);
    }

    #[test]
    fn at_most_one_body() {
        let err = SendRequestOptions::new().body("x").form([("a", "b")]).build_request(&origin()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "At most one of `body`, `form` and `json` may be specified in sendRequest arguments"
        );
    }
}
