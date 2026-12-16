//! Fetching sitemaps: [`Sitemap::load`] follows nested sitemaps and returns the page URLs, like
//! `Sitemap.load` in Crawlee for JS, and [`parse_sitemap`] streams them as `parseSitemap` does.
//! [`discover_valid_sitemaps`] finds the sitemaps of sites. The [`SitemapRequestLoader`] crawls
//! their pages.
//!
//! [`SitemapRequestLoader`]: crate::sitemap_loader::SitemapRequestLoader

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use base64::Engine as _;
use futures::stream::{self, BoxStream, Stream, StreamExt};
use http::Method;
use http::header::{ACCEPT, CONTENT_TYPE, HeaderValue};
use indexmap::IndexMap;
use sha2::{Digest, Sha256};
use url::Url;

use crate::robots::RobotsTxtFile;

use crawlee_http_client::{HttpClient, HttpRequest, SendOptions};
use crawlee_utils::sitemap::{
    SITEMAP_SNIFF_LEN, SitemapError, SitemapItem, SitemapUrl, parse_sitemap_xml, read_sitemap, sitemap_format,
};
use crawlee_utils::{EnqueueStrategy, filter_url};

/// Decides whether a nested sitemap is followed (`nestedSitemapFilter`).
pub type NestedSitemapFilter = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// How sitemaps are fetched and filtered, with the defaults of `ParseSitemapOptions` in JS.
#[derive(Clone)]
pub struct SitemapOptions {
    /// Retries after a failed fetch or a sitemap of an unsupported type. A malformed sitemap, or
    /// one with corrupt gzip data, is not fetched again: the pages before the error are kept.
    pub retries: u32,
    pub timeout: Duration,
    /// Log failed fetches (malformed sitemaps are always logged). `None` is the default of each
    /// method, as in JS: yes for [`Sitemap::load`], no for [`Sitemap::try_common_names`].
    pub report_network_errors: Option<bool>,
    /// Pages and nested sitemaps outside this strategy, relative to the sitemap listing them,
    /// are dropped.
    pub enqueue_strategy: EnqueueStrategy,
    /// How deep nested sitemaps are followed; `None` for no limit.
    pub max_depth: Option<u32>,
    pub proxy_url: Option<Url>,
    /// Called with the URL of each nested sitemap of a sitemap index before it is fetched: only
    /// those it returns `true` for are followed (`nestedSitemapFilter`). `None` follows all.
    pub nested_sitemap_filter: Option<NestedSitemapFilter>,
    /// [`parse_sitemap`] also gives the nested sitemaps it follows, as
    /// [`ParsedSitemapItem::NestedSitemap`] (`emitNestedSitemaps`).
    pub emit_nested_sitemaps: bool,
}

impl std::fmt::Debug for SitemapOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SitemapOptions")
            .field("retries", &self.retries)
            .field("timeout", &self.timeout)
            .field("report_network_errors", &self.report_network_errors)
            .field("enqueue_strategy", &self.enqueue_strategy)
            .field("max_depth", &self.max_depth)
            .field("proxy_url", &self.proxy_url)
            .field("nested_sitemap_filter", &self.nested_sitemap_filter.is_some())
            .field("emit_nested_sitemaps", &self.emit_nested_sitemaps)
            .finish()
    }
}

impl Default for SitemapOptions {
    fn default() -> Self {
        SitemapOptions {
            retries: 3,
            timeout: Duration::from_secs(30),
            report_network_errors: None,
            enqueue_strategy: EnqueueStrategy::SameHostname,
            max_depth: None,
            proxy_url: None,
            nested_sitemap_filter: None,
            emit_nested_sitemaps: false,
        }
    }
}

/// A page from a sitemap.
#[derive(Clone, Debug, PartialEq)]
pub struct SitemapEntry {
    pub url: SitemapUrl,
    /// The sitemap that listed the page.
    pub origin_sitemap_url: String,
}

/// Whether the nested sitemap filter lets `nested` be followed.
fn passes_nested_filter(nested: &str, options: &SitemapOptions) -> bool {
    let passes = options.nested_sitemap_filter.as_ref().is_none_or(|filter| filter(nested));
    if !passes {
        tracing::debug!("Skipping sitemap {nested} due to nested_sitemap_filter.");
    }
    passes
}

/// A fetched sitemap whose entries are parsed as its body arrives, on the blocking thread pool,
/// as JS pipes the response through gunzip into its parser.
struct SitemapReader {
    items: tokio::sync::mpsc::Receiver<SitemapItem>,
    parser: tokio::task::JoinHandle<Result<(), SitemapError>>,
    /// Feeds the body to the parser; stopped when the reader is dropped.
    pump: tokio::task::JoinHandle<()>,
}

impl Drop for SitemapReader {
    fn drop(&mut self) {
        self.pump.abort();
    }
}

/// The body of a sitemap, as the parser reads it.
struct ChunkReader {
    chunks: tokio::sync::mpsc::Receiver<Result<bytes::Bytes, String>>,
    current: bytes::Bytes,
}

impl std::io::Read for ChunkReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        while self.current.is_empty() {
            match self.chunks.blocking_recv() {
                Some(Ok(chunk)) => self.current = chunk,
                Some(Err(message)) => return Err(std::io::Error::other(message)),
                None => return Ok(0),
            }
        }
        let len = buf.len().min(self.current.len());
        buf[..len].copy_from_slice(&self.current.split_to(len));
        Ok(len)
    }
}

/// Fetches a sitemap, with retries, and starts parsing it. `None` when every attempt failed: the
/// fetch, or the choice of a parser for what came back. What goes wrong once the parser started
/// ends the entries, and is not retried.
async fn open_sitemap(url: &str, client: &dyn HttpClient, options: &SitemapOptions) -> Option<SitemapReader> {
    let Ok(parsed) = Url::parse(url) else {
        tracing::warn!("Invalid sitemap URL: {url}");
        return None;
    };
    let send_options =
        SendOptions { proxy_url: options.proxy_url.clone(), timeout: Some(options.timeout), ..SendOptions::default() };

    for attempt in 0..=options.retries {
        let retries_left = options.retries - attempt;
        let note = if retries_left == 0 { "no retries left." } else { "retrying..." };
        let mut request = HttpRequest::get(parsed.clone());
        request.headers.insert(ACCEPT, HeaderValue::from_static("*/*"));
        let mut response = match client.send_request(request, &send_options).await {
            Ok(response) if response.status.is_success() => response,
            other => {
                if options.report_network_errors.unwrap_or(true) {
                    let status =
                        other.as_ref().map(|r| r.status.as_u16().to_string()).unwrap_or_else(|e| e.to_string());
                    tracing::warn!(
                        "Malformed sitemap content: {url}, {note} (Failed to fetch sitemap: {url}, status code: {status})"
                    );
                }
                continue;
            }
        };

        // The first bytes tell the type, as `fileTypeStream` does in JS.
        let mut prefix = Vec::new();
        let mut ended = false;
        while prefix.len() < SITEMAP_SNIFF_LEN && !ended {
            match response.body.chunk().await {
                Ok(Some(chunk)) => prefix.extend_from_slice(&chunk),
                Ok(None) => ended = true,
                Err(err) => {
                    tracing::warn!("Malformed sitemap content: {url}, {note} ({err})");
                    break;
                }
            }
        }
        if prefix.len() < SITEMAP_SNIFF_LEN && !ended {
            continue;
        }
        let content_type = response.headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).map(str::to_owned);
        let mut sitemap_url = parsed.clone();
        let format = match sitemap_format(&prefix, content_type.as_deref(), &mut sitemap_url) {
            Ok(format) => format,
            Err(err) => {
                tracing::warn!("Malformed sitemap content: {url}, {note} ({err})");
                continue;
            }
        };

        let (chunk_sender, chunks) = tokio::sync::mpsc::channel(8);
        let (item_sender, items) = tokio::sync::mpsc::channel(256);
        let mut body = response.body;
        let pump = tokio::spawn(async move {
            if chunk_sender.send(Ok(prefix.into())).await.is_err() || ended {
                return;
            }
            loop {
                let next = match body.chunk().await {
                    Ok(Some(chunk)) => Ok(chunk),
                    Ok(None) => return,
                    Err(err) => Err(err.to_string()),
                };
                let failed = next.is_err();
                if chunk_sender.send(next).await.is_err() || failed {
                    return;
                }
            }
        });
        let parser = tokio::task::spawn_blocking(move || {
            let reader = ChunkReader { chunks, current: bytes::Bytes::new() };
            read_sitemap(reader, format, &mut |item| item_sender.blocking_send(item).is_ok())
        });
        return Some(SitemapReader { items, parser, pump });
    }
    None
}

/// The item of a sitemap at `url`, if it passes the nested sitemap filter and the enqueue
/// strategy. Dropped pages are counted, for one warning a sitemap.
fn keep_item(item: SitemapItem, url: &str, options: &SitemapOptions, dropped: &mut usize) -> Option<SitemapItem> {
    match item {
        SitemapItem::Sitemap(nested) => {
            if !passes_nested_filter(&nested, options) {
                return None;
            }
            match filter_url(&nested, url, options.enqueue_strategy) {
                Ok(_) => Some(SitemapItem::Sitemap(nested)),
                Err(reason) => {
                    tracing::warn!("Skipping nested sitemap {nested} (parent {url}): {reason}.");
                    None
                }
            }
        }
        SitemapItem::Url(page) => match filter_url(&page.loc, url, options.enqueue_strategy) {
            Ok(_) => Some(SitemapItem::Url(page)),
            Err(reason) => {
                *dropped += 1;
                tracing::debug!("Skipping sitemap URL {} (parent {url}): {reason}.", page.loc);
                None
            }
        },
    }
}

/// Logs how reading a sitemap ended, once its entries are all out.
async fn finish_sitemap(reader: SitemapReader, url: &str, dropped: usize, options: &SitemapOptions) {
    let SitemapReader { items, parser, .. } = &mut { reader };
    items.close();
    // As in JS, which reads a sitemap as a stream: the entries before an error are kept, and
    // the sitemap is not fetched again.
    if let Ok(Err(err)) = parser.await {
        tracing::warn!("Malformed sitemap content: {url} ({err})");
    }
    if dropped > 0 {
        tracing::warn!(
            "Skipped {dropped} URL(s) from sitemap {url} not matching enqueue strategy '{}' (or using a non-http(s) \
             scheme). Enable debug logs to see each skipped URL.",
            options.enqueue_strategy
        );
    }
}

/// Where [`parse_sitemap`] reads a sitemap from (`SitemapSource`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SitemapSource {
    /// A sitemap to fetch.
    Url(String),
    /// The XML of a sitemap. Its pages are not filtered by the enqueue strategy, as there is no
    /// URL to compare them with; its nested sitemaps are fetched.
    Raw(String),
}

/// What [`parse_sitemap`] gives.
#[derive(Clone, Debug, PartialEq)]
pub enum ParsedSitemapItem {
    /// A page, with the sitemap that listed it: its URL, or `raw://` and the base64 SHA-256 of
    /// the content of a [`SitemapSource::Raw`].
    Url(SitemapEntry),
    /// A nested sitemap about to be followed, with [`SitemapOptions::emit_nested_sitemaps`]
    /// (`{ loc, originSitemapUrl: null }` in JS).
    NestedSitemap(String),
}

/// The entries of a raw sitemap, read as XML; those before an error are kept.
fn raw_sitemap_items(content: &str) -> Vec<SitemapItem> {
    match parse_sitemap_xml(content) {
        Ok(items) => items,
        Err(SitemapError::Xml { message, items_read }) => {
            tracing::warn!("Malformed sitemap content: malformed sitemap XML: {message}");
            items_read
        }
        Err(err) => {
            tracing::warn!("Malformed sitemap content: {err}");
            Vec::new()
        }
    }
}

fn raw_origin(content: &str) -> String {
    let digest = Sha256::digest(content.as_bytes());
    format!("raw://{}", base64::engine::general_purpose::STANDARD.encode(digest))
}

/// The state of [`parse_sitemap`].
struct ParseState<'a> {
    client: &'a dyn HttpClient,
    options: &'a SitemapOptions,
    sources: VecDeque<(SitemapSource, u32)>,
    /// Marked when queued, not when fetched, so a sitemap that is both a source and a nested
    /// entry is queued once (crawlee#4412). By the URL as written, and checked before the
    /// filters, as in JS.
    visited: HashSet<String>,
    ready: VecDeque<ParsedSitemapItem>,
    /// The sitemap being read: its reader, URL and depth, and the pages dropped so far.
    current: Option<(SitemapReader, String, u32, usize)>,
}

/// The pages of the sitemaps of `sources`, following nested sitemaps (each fetched once), as
/// they are read (`parseSitemap`). Sitemaps are fetched one at a time, when the stream is polled
/// for more, and their entries come out as their bodies are parsed.
pub fn parse_sitemap<'a>(
    sources: impl IntoIterator<Item = SitemapSource>,
    client: &'a dyn HttpClient,
    options: &'a SitemapOptions,
) -> impl Stream<Item = ParsedSitemapItem> + Send + 'a {
    // Every source is read, even one given twice; only nested sitemaps are skipped once visited.
    let sources: VecDeque<(SitemapSource, u32)> = sources.into_iter().map(|source| (source, 0)).collect();
    let visited = sources
        .iter()
        .filter_map(|(source, _)| match source {
            SitemapSource::Url(url) => Some(url.clone()),
            SitemapSource::Raw(_) => None,
        })
        .collect();
    let state = ParseState { client, options, sources, visited, ready: VecDeque::new(), current: None };
    stream::unfold(state, |mut state| async move {
        loop {
            if let Some(item) = state.ready.pop_front() {
                return Some((item, state));
            }
            if let Some((reader, url, depth, dropped)) = &mut state.current {
                match reader.items.recv().await {
                    Some(SitemapItem::Sitemap(nested)) if state.visited.contains(&nested) => {}
                    Some(item) => {
                        if let Some(item) = keep_item(item, url, state.options, dropped) {
                            let (url, depth) = (url.clone(), *depth);
                            state.queue_item(item, &url, depth);
                        }
                    }
                    None => {
                        let (reader, url, _, dropped) = state.current.take().expect("matched above");
                        finish_sitemap(reader, &url, dropped, state.options).await;
                    }
                }
                continue;
            }
            let (source, depth) = state.sources.pop_front()?;
            if state.options.max_depth.is_some_and(|max| depth > max) {
                continue;
            }
            match source {
                SitemapSource::Url(url) => {
                    if let Some(reader) = open_sitemap(&url, state.client, state.options).await {
                        state.current = Some((reader, url, depth, 0));
                    }
                }
                SitemapSource::Raw(content) => {
                    let origin = raw_origin(&content);
                    for item in raw_sitemap_items(&content) {
                        // Without a parent URL, only the nested sitemap filter applies.
                        let kept = match &item {
                            SitemapItem::Sitemap(nested) => {
                                !state.visited.contains(nested) && passes_nested_filter(nested, state.options)
                            }
                            SitemapItem::Url(_) => true,
                        };
                        if kept {
                            state.queue_item(item, &origin, depth);
                        }
                    }
                }
            }
        }
    })
}

impl ParseState<'_> {
    /// Queues a nested sitemap to follow (once), or a page to give.
    fn queue_item(&mut self, item: SitemapItem, origin: &str, depth: u32) {
        match item {
            SitemapItem::Sitemap(nested) => {
                if self.visited.insert(nested.clone()) {
                    self.sources.push_back((SitemapSource::Url(nested.clone()), depth + 1));
                    if self.options.emit_nested_sitemaps {
                        self.ready.push_back(ParsedSitemapItem::NestedSitemap(nested));
                    }
                }
            }
            SitemapItem::Url(page) => self
                .ready
                .push_back(ParsedSitemapItem::Url(SitemapEntry { url: page, origin_sitemap_url: origin.to_owned() })),
        }
    }
}

/// Page URLs from sitemaps.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Sitemap {
    pub urls: Vec<String>,
}

impl Sitemap {
    /// Every page of the sitemaps at `urls`, following nested sitemaps (each fetched once).
    pub async fn load_entries(urls: &[String], client: &dyn HttpClient, options: &SitemapOptions) -> Vec<SitemapEntry> {
        Self::entries(urls.iter().cloned().map(SitemapSource::Url), client, options).await
    }

    async fn entries(
        sources: impl IntoIterator<Item = SitemapSource>,
        client: &dyn HttpClient,
        options: &SitemapOptions,
    ) -> Vec<SitemapEntry> {
        let options = SitemapOptions { emit_nested_sitemaps: false, ..options.clone() };
        parse_sitemap(sources, client, &options)
            .filter_map(|item| async move {
                match item {
                    ParsedSitemapItem::Url(entry) => Some(entry),
                    ParsedSitemapItem::NestedSitemap(_) => None,
                }
            })
            .collect()
            .await
    }

    pub async fn load(urls: &[String], client: &dyn HttpClient, options: &SitemapOptions) -> Sitemap {
        let entries = Self::load_entries(urls, client, options).await;
        Sitemap { urls: entries.into_iter().map(|entry| entry.url.loc).collect() }
    }

    /// The pages of the sitemap XML `content`, following the sitemaps it lists
    /// (`Sitemap.fromXmlString`). Its own pages are kept whatever their site.
    pub async fn from_xml_string(content: &str, client: &dyn HttpClient, options: &SitemapOptions) -> Sitemap {
        let entries = Self::entries([SitemapSource::Raw(content.to_owned())], client, options).await;
        Sitemap { urls: entries.into_iter().map(|entry| entry.url.loc).collect() }
    }

    /// Tries `/sitemap.xml` and `/sitemap.txt` of the site `url` belongs to, without logging
    /// failed fetches.
    pub async fn try_common_names(url: &str, client: &dyn HttpClient, options: &SitemapOptions) -> Sitemap {
        let Ok(mut base) = Url::parse(url) else { return Sitemap::default() };
        base.set_query(None);
        base.set_fragment(None);
        let candidates: Vec<String> = ["/sitemap.xml", "/sitemap.txt"]
            .into_iter()
            .map(|path| {
                base.set_path(path);
                base.to_string()
            })
            .collect();
        Self::load(&candidates, client, &common_names_options(options)).await
    }
}

/// The options of [`discover_valid_sitemaps`], with the defaults of Crawlee for JS.
#[derive(Clone, Debug)]
pub struct DiscoverSitemapsOptions {
    pub proxy_url: Option<Url>,
    /// How long the whole discovery may take (`timeoutMillis`, 60 s): requests still pending
    /// then are abandoned, as failed. What was found stays, and a URL that names a sitemap is
    /// still given, as in JS.
    pub timeout: Duration,
    /// Abandons the pending requests the same way once cancelled (`signal`).
    pub signal: Option<tokio_util::sync::CancellationToken>,
    /// The timeout of each request (`requestTimeoutMillis`, 20 s).
    pub request_timeout: Duration,
}

impl Default for DiscoverSitemapsOptions {
    fn default() -> Self {
        DiscoverSitemapsOptions {
            proxy_url: None,
            timeout: Duration::from_secs(60),
            signal: None,
            request_timeout: Duration::from_secs(20),
        }
    }
}

/// A URL that names a sitemap file.
static SITEMAP_FILE_REGEX: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"(?i)sitemap(?:_index)?\.(?:xml|txt)(?:\.gz)?$").expect("valid regex"));

/// Whether a `HEAD` request for `url` answers with a 2xx or 3xx status.
async fn url_exists(url: String, client: &dyn HttpClient, options: &DiscoverSitemapsOptions) -> bool {
    let Ok(parsed) = Url::parse(&url) else { return false };
    let mut request = HttpRequest::get(parsed);
    request.method = Method::HEAD;
    let send_options = SendOptions {
        proxy_url: options.proxy_url.clone(),
        timeout: Some(options.request_timeout),
        ..SendOptions::default()
    };
    client
        .send_request(request, &send_options)
        .await
        .is_ok_and(|response| (200..400).contains(&response.status.as_u16()))
}

/// `future`, unless the discovery is aborted first (its timeout elapses or its signal is
/// cancelled), as JS passes its abort signal to every request.
async fn abortable<T>(
    future: impl Future<Output = T>,
    deadline: tokio::time::Instant,
    options: &DiscoverSitemapsOptions,
) -> Option<T> {
    // Checked first: the timer rounds a deadline up, so an elapsed one may not fire at once.
    if tokio::time::Instant::now() >= deadline || options.signal.as_ref().is_some_and(|signal| signal.is_cancelled()) {
        return None;
    }
    let cancelled = async {
        match &options.signal {
            Some(signal) => signal.cancelled().await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        () = tokio::time::sleep_until(deadline) => None,
        () = cancelled => None,
        output = future => Some(output),
    }
}

/// The sitemaps given so far, as parsed URLs, shared by the sites (`canonicalSitemapUrls`).
type GivenSitemaps = Arc<parking_lot::Mutex<HashSet<String>>>;

/// `url` as parsed, or as written if it doesn't parse (`canonicalizeSitemapUrl`).
fn canonical_sitemap_url(url: &str) -> String {
    Url::parse(url).map_or_else(|_| url.to_owned(), String::from)
}

/// The sitemaps of one site, found from `urls` of it: those its robots.txt lists as soon as it
/// is read, then the URL that names a sitemap or the well-known paths that exist. A well-known
/// path already given (by its robots.txt, or another site's) is not checked again.
fn discover_for_site<'a>(
    hostname: String,
    urls: Vec<String>,
    client: &'a dyn HttpClient,
    options: &'a DiscoverSitemapsOptions,
    deadline: tokio::time::Instant,
    given: GivenSitemaps,
) -> BoxStream<'a, String> {
    let send_options = SendOptions {
        proxy_url: options.proxy_url.clone(),
        timeout: Some(options.request_timeout),
        ..SendOptions::default()
    };
    let first = urls[0].clone();
    let robots = async move {
        let found = abortable(RobotsTxtFile::find_with_options(&first, client, &send_options), deadline, options).await;
        match found {
            // All the sitemaps it lists, also on other sites: they are scoped when loaded.
            Some(Ok(robots)) => robots.sitemaps_matching(EnqueueStrategy::All),
            Some(Err(error)) => {
                tracing::warn!(%error, "Failed to fetch robots.txt file for {hostname}");
                Vec::new()
            }
            None => {
                tracing::warn!(error = "This operation was aborted", "Failed to fetch robots.txt file for {hostname}");
                Vec::new()
            }
        }
    };
    let rest = async move {
        if let Some(sitemap) = urls.iter().find(|url| SITEMAP_FILE_REGEX.is_match(url)) {
            return vec![sitemap.clone()];
        }
        let Ok(mut first) = Url::parse(&urls[0]) else { return Vec::new() };
        // Well-known paths of the same origin, without the query and fragment of the URL.
        first.set_query(None);
        first.set_fragment(None);
        let candidates: Vec<String> = ["/sitemap.xml", "/sitemap.txt", "/sitemap_index.xml"]
            .into_iter()
            .map(|path| {
                first.set_path(path);
                first.to_string()
            })
            .filter(|url| !given.lock().contains(url))
            .collect();
        if candidates.is_empty() {
            return Vec::new();
        }
        let exists = futures::future::join_all(candidates.iter().map(|url| async move {
            abortable(url_exists(url.clone(), client, options), deadline, options).await.unwrap_or(false)
        }))
        .await;
        candidates.into_iter().zip(exists).filter_map(|(url, exists)| exists.then_some(url)).collect()
    };
    stream::once(robots).chain(stream::once(rest)).flat_map(stream::iter).boxed()
}

/// The sitemaps of the sites of `urls` (`discoverValidSitemaps`): for each site (by hostname),
/// the sitemaps its robots.txt lists, then the first of its URLs that names a sitemap file, or
/// else those of `/sitemap.xml`, `/sitemap.txt` and `/sitemap_index.xml` that exist. Sites are
/// searched at the same time; each sitemap is given once.
///
/// Fails on a URL that does not parse, as JS does.
pub fn discover_valid_sitemaps<'a>(
    urls: &[String],
    client: &'a dyn HttpClient,
    options: &'a DiscoverSitemapsOptions,
) -> Result<BoxStream<'a, String>, url::ParseError> {
    let mut sites: IndexMap<String, Vec<String>> = IndexMap::new();
    for url in urls {
        let hostname = Url::parse(url)?.host_str().unwrap_or_default().to_owned();
        sites.entry(hostname).or_default().push(url.clone());
    }
    let deadline = tokio::time::Instant::now() + options.timeout;
    let given = GivenSitemaps::default();
    let per_site = sites
        .into_iter()
        .filter(|(hostname, _)| !hostname.is_empty())
        .map(|(hostname, urls)| discover_for_site(hostname, urls, client, options, deadline, given.clone()))
        .collect::<Vec<_>>();
    let mut seen = HashSet::new();
    let discovered = stream::select_all(per_site).filter(move |url| {
        let new = seen.insert(url.clone());
        if new {
            given.lock().insert(canonical_sitemap_url(url));
        }
        std::future::ready(new)
    });
    Ok(discovered.boxed())
}

/// The options of [`Sitemap::try_common_names`]: failed fetches are not logged unless asked for,
/// as `{ reportNetworkErrors: false, ...parseSitemapOptions }` in JS.
fn common_names_options(options: &SitemapOptions) -> SitemapOptions {
    SitemapOptions { report_network_errors: Some(options.report_network_errors.unwrap_or(false)), ..options.clone() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn common_names_report_network_errors_only_when_asked_as_in_js() {
        // `{ reportNetworkErrors: false, ...parseSitemapOptions }` in JS.
        assert_eq!(common_names_options(&SitemapOptions::default()).report_network_errors, Some(false));
        let asked = SitemapOptions { report_network_errors: Some(true), ..SitemapOptions::default() };
        assert_eq!(common_names_options(&asked).report_network_errors, Some(true));
    }
}
