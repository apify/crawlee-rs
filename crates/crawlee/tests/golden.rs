//! Replays the golden files generated from Crawlee for JS (`conformance/oracle`).
//!
//! Every case must match, except the ones listed in [`ALLOWED_DIFFERENCES`] (documented in
//! `conformance/allowed-differences.md`). A listed case that starts matching fails the test too,
//! so the list never goes stale.

use std::collections::BTreeSet;

use serde::Deserialize;
use serde_json::Value;
use url::Url;

use crawlee::Document;
use crawlee::core::request::unique_key_to_request_id;
use crawlee::http::extract::{extract_microdata, html_to_text, parse_handles_from_html_with_data, parse_open_graph};
use crawlee::utils::http::parse_retry_after;
use crawlee::utils::links::{extract_charset_from_html_bytes, extract_links};
use crawlee::utils::patterns::{UrlFilter, UrlPattern};
use crawlee::utils::robots::RobotsTxt;
use crawlee::utils::sitemap::{SitemapItem, parse_sitemap_xml};
use crawlee::utils::social;
use crawlee::utils::url::{matches_enqueue_strategy, normalize_url, registrable_domain};
use crawlee::{EnqueueStrategy, Request};

/// `(case id, reason)`; see `conformance/allowed-differences.md`.
const ALLOWED_DIFFERENCES: &[(&str, &str)] = &[
    ("social/text-1/emails", "probable JS bug: the quoted local part of EMAIL_REGEX is cut short"),
    ("social/handles-1", "probable JS bug: parseHandlesFromHtml parses HTML in XML mode"),
    ("social/handles-1/text", "probable JS bug: parseHandlesFromHtml parses HTML in XML mode"),
    ("social/handles-2", "probable JS bug: parseHandlesFromHtml parses HTML in XML mode"),
    ("social/handles-2/text", "probable JS bug: parseHandlesFromHtml parses HTML in XML mode"),
    ("social/handles-4", "probable JS bug: parseHandlesFromHtml parses HTML in XML mode"),
    ("dom_traversal/pos-then-adjacent", "probable JS bug: cheerio-select widens `+` after a positional pseudo-class"),
];

fn golden<T: for<'de> Deserialize<'de>>(name: &str) -> Vec<T> {
    let path = format!("{}/../../conformance/golden/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|err| panic!("cannot read {path}: {err}"));
    serde_json::from_str(&text).unwrap_or_else(|err| panic!("cannot parse {path}: {err}"))
}

/// Collects mismatches and checks them against the allow-list at the end.
struct Report {
    suite: &'static str,
    mismatches: Vec<(String, String)>,
}

impl Report {
    fn new(suite: &'static str) -> Self {
        Report { suite, mismatches: Vec::new() }
    }

    fn check<T: PartialEq + std::fmt::Debug>(
        &mut self,
        id: impl std::fmt::Display,
        actual: T,
        expected: T,
        input: &str,
    ) {
        if actual != expected {
            self.mismatches.push((
                format!("{}/{id}", self.suite),
                format!("input: {input}\n    rust: {actual:?}\n      js: {expected:?}"),
            ));
        }
    }

    fn finish(self) {
        let allowed: BTreeSet<&str> = ALLOWED_DIFFERENCES
            .iter()
            .map(|(id, _)| *id)
            .filter(|id| id.starts_with(&format!("{}/", self.suite)))
            .collect();
        let found: BTreeSet<&str> = self.mismatches.iter().map(|(id, _)| id.as_str()).collect();

        let unexpected: Vec<String> = self
            .mismatches
            .iter()
            .filter(|(id, _)| !allowed.contains(id.as_str()))
            .map(|(id, detail)| format!("{id}\n    {detail}"))
            .collect();
        let stale: Vec<&&str> = allowed.iter().filter(|id| !found.contains(**id)).collect();

        assert!(
            unexpected.is_empty(),
            "{} case(s) differ from Crawlee for JS:\n{}",
            unexpected.len(),
            unexpected.join("\n")
        );
        assert!(stale.is_empty(), "allowed differences that no longer differ (remove them): {stale:?}");
    }
}

#[test]
fn normalize_url_matches_js() {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Case {
        input: String,
        keep_fragment: bool,
        expected: Option<String>,
    }
    let mut report = Report::new("normalize_url");
    for (i, case) in golden::<Case>("normalize_url").into_iter().enumerate() {
        report.check(i, normalize_url(&case.input, case.keep_fragment), case.expected, &case.input);
    }
    report.finish();
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct RequestOptions {
    url: String,
    method: Option<String>,
    payload: Option<String>,
    unique_key: Option<String>,
    use_extended_unique_key: bool,
    keep_url_fragment: bool,
    label: Option<String>,
    user_data: Option<serde_json::Map<String, Value>>,
    headers: Option<indexmap_like::Headers>,
    crawl_depth: Option<u32>,
    max_retries: Option<u32>,
    skip_navigation: Option<bool>,
    session_id: Option<String>,
    no_retry: bool,
    enqueue_strategy: Option<EnqueueStrategy>,
}

mod indexmap_like {
    pub type Headers = serde_json::Map<String, serde_json::Value>;
}

fn try_build_request(options: RequestOptions) -> Result<Request, crawlee::core::request::RequestError> {
    let mut builder = Request::builder(options.url)
        .use_extended_unique_key(options.use_extended_unique_key)
        .keep_url_fragment(options.keep_url_fragment)
        .no_retry(options.no_retry);
    if let Some(method) = options.method {
        builder = builder.method(method);
    }
    if let Some(payload) = options.payload {
        builder = builder.payload(payload);
    }
    if let Some(key) = options.unique_key {
        builder = builder.unique_key(key);
    }
    if let Some(user_data) = options.user_data {
        builder = builder.user_data_map(user_data);
    }
    if let Some(label) = options.label {
        builder = builder.label(label);
    }
    if let Some(headers) = options.headers {
        builder = builder.headers(headers.into_iter().map(|(k, v)| (k, v.as_str().unwrap_or_default().to_owned())));
    }
    if let Some(depth) = options.crawl_depth {
        builder = builder.crawl_depth(depth);
    }
    if let Some(retries) = options.max_retries {
        builder = builder.max_retries(retries);
    }
    if let Some(skip) = options.skip_navigation {
        builder = builder.skip_navigation(skip);
    }
    if let Some(session) = options.session_id {
        builder = builder.session_id(session);
    }
    if let Some(strategy) = options.enqueue_strategy {
        builder = builder.enqueue_strategy(strategy);
    }
    builder.build()
}

fn build_request(options: RequestOptions) -> Request {
    try_build_request(options).expect("valid request options")
}

#[test]
fn unique_keys_and_request_ids_match_js() {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Case {
        options: Value,
        unique_key: Option<String>,
        request_id: Option<String>,
        /// The message `new Request` throws with.
        error: Option<String>,
    }
    let mut report = Report::new("unique_key");
    for (i, case) in golden::<Case>("unique_key").into_iter().enumerate() {
        let input = case.options.to_string();
        match try_build_request(serde_json::from_value(case.options.clone()).unwrap()) {
            Ok(request) => {
                report.check(format!("{i}/key"), Some(request.unique_key.clone()), case.unique_key, &input);
                let id = unique_key_to_request_id(&request.unique_key);
                report.check(format!("{i}/id"), Some(id), case.request_id, &input);
            }
            Err(error) => report.check(format!("{i}/error"), Some(error.to_string()), case.error, &input),
        }
    }
    report.finish();
}

#[test]
fn request_json_matches_js() {
    #[derive(Deserialize)]
    struct Case {
        options: Value,
        json: Value,
    }
    let mut report = Report::new("request_json");
    for (i, case) in golden::<Case>("request_json").into_iter().enumerate() {
        let input = case.options.to_string();
        let built = build_request(serde_json::from_value(case.options.clone()).unwrap());
        report.check(format!("{i}/serialize"), serde_json::to_value(&built).unwrap(), case.json.clone(), &input);

        let parsed: Request = serde_json::from_value(case.json.clone()).unwrap();
        report.check(format!("{i}/round-trip"), serde_json::to_value(&parsed).unwrap(), case.json, &input);
    }
    report.finish();
}

#[test]
fn registrable_domains_match_tldts() {
    #[derive(Deserialize)]
    struct Case {
        hostname: String,
        expected: Option<String>,
    }
    let mut report = Report::new("registrable_domain");
    for case in golden::<Case>("registrable_domain") {
        // `URL.hostname` of an IDN is its punycode form; tldts gets hostnames that way.
        report.check(&case.hostname, registrable_domain(&case.hostname), case.expected, &case.hostname);
    }
    report.finish();
}

#[test]
fn enqueue_strategies_match_js() {
    #[derive(Deserialize)]
    struct Case {
        strategy: EnqueueStrategy,
        origin: String,
        target: String,
        expected: bool,
    }
    let mut report = Report::new("enqueue_strategy");
    for (i, case) in golden::<Case>("enqueue_strategy").into_iter().enumerate() {
        let actual = matches_enqueue_strategy(
            case.strategy,
            &Url::parse(&case.target).unwrap(),
            &Url::parse(&case.origin).unwrap(),
        );
        let input = format!("{} {} -> {}", case.strategy, case.origin, case.target);
        report.check(i, actual, case.expected, &input);
    }
    report.finish();
}

#[test]
fn streaming_link_extraction_matches_cheerio() {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Case {
        id: String,
        html: String,
        selector: String,
        base_url: String,
        expected: Vec<String>,
    }
    let mut report = Report::new("extract_links");
    for case in golden::<Case>("extract_links") {
        let links: Vec<String> =
            extract_links(case.html.as_bytes(), &case.selector, &Url::parse(&case.base_url).unwrap())
                .unwrap()
                .into_iter()
                .map(String::from)
                .collect();
        report.check(&case.id, links, case.expected, &case.html);
    }
    report.finish();
}

#[test]
fn charset_prescan_matches_js() {
    #[derive(Deserialize)]
    struct Case {
        html: String,
        expected: Option<String>,
    }
    let mut report = Report::new("charset_prescan");
    for (i, case) in golden::<Case>("charset_prescan").into_iter().enumerate() {
        // The JS side encodes the HTML as latin1; every char here is ASCII.
        report.check(i, extract_charset_from_html_bytes(case.html.as_bytes()), case.expected, &case.html);
    }
    report.finish();
}

#[test]
fn key_value_store_json_formatting_matches_js() {
    #[derive(Deserialize)]
    struct Case {
        value: Value,
        text: String,
    }
    let mut report = Report::new("kvs_json");
    for (i, case) in golden::<Case>("kvs_json").into_iter().enumerate() {
        let bytes = crawlee::core::storage::key_value_store::serialize_json(&case.value).unwrap();
        report.check(i, String::from_utf8(bytes.to_vec()).unwrap(), case.text, &case.value.to_string());
    }
    report.finish();
}

#[test]
fn robots_txt_matches_robots_parser() {
    #[derive(Deserialize)]
    struct Check {
        url: String,
        ua: String,
        allowed: bool,
    }
    #[derive(Deserialize)]
    struct Case {
        id: String,
        content: String,
        sitemaps: Vec<String>,
        #[serde(rename = "crawlDelay")]
        crawl_delay: std::collections::BTreeMap<String, Option<f64>>,
        allowed: Vec<Check>,
    }
    let mut report = Report::new("robots_txt");
    for case in golden::<Case>("robots_txt") {
        let robots = RobotsTxt::parse("https://example.com/robots.txt", &case.content);
        report.check(
            format!("{}/sitemaps", case.id),
            robots.sitemaps_matching(EnqueueStrategy::SameHostname),
            case.sitemaps,
            &case.content,
        );
        for (ua, delay) in &case.crawl_delay {
            report.check(format!("{}/crawl-delay/{ua}", case.id), robots.crawl_delay(ua), *delay, &case.content);
        }
        for check in &case.allowed {
            report.check(
                format!("{}/{} as {}", case.id, check.url, check.ua),
                robots.is_allowed(&check.url, &check.ua),
                check.allowed,
                &case.content,
            );
        }
    }
    report.finish();
}

#[test]
fn sitemap_xml_matches_js() {
    #[derive(Deserialize)]
    struct Case {
        id: String,
        content: String,
        items: Vec<Value>,
    }
    let mut report = Report::new("sitemap_xml");
    for case in golden::<Case>("sitemap_xml") {
        let items: Vec<Value> = parse_sitemap_xml(&case.content)
            .unwrap()
            .into_iter()
            .map(|item| match item {
                SitemapItem::Sitemap(loc) => serde_json::json!({ "sitemap": loc }),
                SitemapItem::Url(url) => serde_json::json!({
                    "loc": url.loc,
                    "lastmod": url.lastmod.map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
                    "changefreq": url.changefreq.map(|c| c.as_str()),
                    "priority": url.priority,
                }),
            })
            .collect();
        // JSON numbers compare as floats: `1` in JS is `1.0` here.
        let as_floats = |items: Vec<Value>| -> Vec<Value> {
            items
                .into_iter()
                .map(|mut item| {
                    if let Some(priority) = item.get("priority").and_then(Value::as_f64) {
                        item["priority"] = serde_json::json!(priority);
                    }
                    item
                })
                .collect()
        };
        report.check(case.id, as_floats(items), as_floats(case.items), &case.content);
    }
    report.finish();
}

#[test]
fn retry_after_matches_js() {
    #[derive(Deserialize)]
    struct Case {
        value: String,
        millis: Option<u64>,
    }
    let mut report = Report::new("retry_after");
    for case in golden::<Case>("retry_after") {
        let millis = parse_retry_after(Some(&case.value), chrono::Utc::now()).map(|d| d.as_millis() as u64);
        report.check(&case.value, millis, case.millis, &case.value);
    }
    report.finish();
}

#[test]
fn url_globs_match_js() {
    #[derive(Deserialize)]
    struct Case {
        glob: String,
        url: Option<String>,
        expected: Option<bool>,
    }
    let mut report = Report::new("url_glob");
    for (i, case) in golden::<Case>("url_glob").into_iter().enumerate() {
        let filter = UrlFilter::new(&[UrlPattern::glob(case.glob.clone())], &[]);
        match (case.url, case.expected) {
            // JS drops an empty glob, which leaves no include filter: everything passes.
            (None, _) => {
                let dropped = filter.is_ok_and(|filter| filter.is_allowed("https://anything.test/"));
                report.check(format!("{i}/dropped"), dropped, true, &format!("{:?}", case.glob));
            }
            (Some(url), Some(expected)) => {
                let actual = filter.map(|filter| filter.is_allowed(&url)).map_err(|err| err.to_string());
                report.check(format!("{i}"), actual, Ok(expected), &format!("{:?} on {url}", case.glob));
            }
            (Some(_), None) => panic!("case {i} has a URL and no expected result"),
        }
    }
    report.finish();
}

#[derive(Deserialize)]
struct HtmlCase {
    id: String,
    html: String,
    expected: Value,
}

#[test]
fn html_to_text_matches_js() {
    let mut report = Report::new("html_to_text");
    for case in golden::<HtmlCase>("html_to_text") {
        report.check(&case.id, Value::from(html_to_text(&case.html)), case.expected, &case.html);
    }
    report.finish();
}

#[test]
fn open_graph_matches_js() {
    let mut report = Report::new("open_graph");
    for case in golden::<HtmlCase>("open_graph") {
        let actual = Value::Object(parse_open_graph(&Document::parse(&case.html)));
        report.check(&case.id, actual, case.expected, &case.html);
    }
    report.finish();
}

#[test]
fn microdata_matches_js() {
    let mut report = Report::new("microdata");
    for case in golden::<HtmlCase>("microdata") {
        let actual = serde_json::to_value(extract_microdata(&Document::parse(&case.html))).unwrap();
        report.check(&case.id, actual, case.expected, &case.html);
    }
    report.finish();
}

#[test]
fn social_matches_js() {
    let mut report = Report::new("social");
    for case in golden::<Value>("social") {
        let id = case["id"].as_str().unwrap();
        let input = &case["input"];
        let strings = |value: &Value| -> Vec<String> {
            value.as_array().unwrap().iter().map(|v| v.as_str().unwrap().to_owned()).collect()
        };
        match case["kind"].as_str().unwrap() {
            "text" => {
                let text = input.as_str().unwrap();
                report.check(format!("{id}/emails"), social::emails_from_text(text), strings(&case["emails"]), text);
                report.check(format!("{id}/phones"), social::phones_from_text(text), strings(&case["phones"]), text);
            }
            "emailUrls" => {
                let urls = strings(input);
                report.check(id, social::emails_from_urls(&urls), strings(&case["expected"]), &input.to_string());
            }
            "phoneUrls" => {
                let urls = strings(input);
                report.check(id, social::phones_from_urls(&urls), strings(&case["expected"]), &input.to_string());
            }
            "profiles" => {
                let text = input.as_str().unwrap();
                for (name, regex) in [
                    ("LINKEDIN", &*social::LINKEDIN_REGEX_GLOBAL),
                    ("TWITTER", &*social::TWITTER_REGEX_GLOBAL),
                    ("INSTAGRAM", &*social::INSTAGRAM_REGEX_GLOBAL),
                    ("FACEBOOK", &*social::FACEBOOK_REGEX_GLOBAL),
                    ("YOUTUBE", &*social::YOUTUBE_REGEX_GLOBAL),
                    ("TIKTOK", &*social::TIKTOK_REGEX_GLOBAL),
                    ("PINTEREST", &*social::PINTEREST_REGEX_GLOBAL),
                    ("DISCORD", &*social::DISCORD_REGEX_GLOBAL),
                ] {
                    let expected = strings(&case["expected"][name]);
                    report.check(format!("{id}/{name}"), social::find_all(regex, text), expected, text);
                }
            }
            "handles" => {
                let html = input.as_str().unwrap();
                let parsed = parse_handles_from_html_with_data(html);
                report.check(id, serde_json::to_value(&parsed.handles).unwrap(), case["expected"].clone(), html);
                report.check(format!("{id}/text"), Value::from(parsed.text), case["text"].clone(), html);
            }
            kind => panic!("unknown kind {kind}"),
        }
    }
    report.finish();
}

#[test]
fn dom_selectors_and_traversal_match_cheerio() {
    #[derive(Deserialize)]
    struct Case {
        id: String,
        html: String,
        selector: String,
        ops: Vec<(String, Value)>,
        expected: Value,
    }
    let mut report = Report::new("dom_traversal");
    for case in golden::<Case>("dom_traversal") {
        let document = Document::parse(&case.html);
        let mut selection = document.select(&case.selector).unwrap();
        let mut answer = None;
        for (op, arg) in &case.ops {
            let css = arg.as_str();
            selection = match op.as_str() {
                "find" => selection.find(css.unwrap()).unwrap(),
                "filter" => selection.filter(css.unwrap()).unwrap(),
                "not" => selection.not(css.unwrap()).unwrap(),
                "has" => selection.has(css.unwrap()).unwrap(),
                "is" => {
                    answer = Some(selection.is(css.unwrap()).unwrap());
                    break;
                }
                "parent" => selection.parent(css).unwrap(),
                "parents" => selection.parents(css).unwrap(),
                "closest" => selection.closest(css.unwrap()).unwrap(),
                "children" => selection.children(css).unwrap(),
                "siblings" => selection.siblings(css).unwrap(),
                "next" => selection.next(css).unwrap(),
                "prev" => selection.prev(css).unwrap(),
                "nextAll" => selection.next_all(css).unwrap(),
                "prevAll" => selection.prev_all(css).unwrap(),
                "eq" => selection.eq(arg.as_i64().unwrap() as isize),
                "first" => selection.first_selection(),
                "last" => selection.last_selection(),
                other => panic!("unknown op {other}"),
            };
        }
        let actual = match answer {
            Some(answer) => Value::from(answer),
            None => Value::from(
                selection.iter().map(|el| el.attr("id").unwrap_or(el.name()).to_owned()).collect::<Vec<_>>(),
            ),
        };
        report.check(&case.id, actual, case.expected, &format!("{} {:?}", case.selector, case.ops));
    }
    report.finish();
}
