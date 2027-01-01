# Crawlee for Rust

A port of [Crawlee](https://crawlee.dev) to Rust, focused on what Rust is better at than
JavaScript for crawling: **fast HTTP crawling, HTML parsing and JSON processing**. It keeps
Crawlee's architecture and behavior; the JavaScript and Python versions remain the reference.

> Status: early. `BasicCrawler`, `HttpCrawler` and `HtmlCrawler` work end to end, and storage is
> written to `./storage` in the same format as Crawlee for JS and Python. See
> [What's not there yet](#whats-not-there-yet).

```rust
use crawlee::{EnqueueLinksOptions, HtmlContext, HtmlCrawler};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let crawler = HtmlCrawler::builder()
        .max_requests_per_crawl(50)
        .request_handler(|ctx: HtmlContext| async move {
            // Parsed lazily, once, on the blocking thread pool.
            let title = ctx.with_html(|doc| doc.title()).await?;
            ctx.push_data(&serde_json::json!({ "url": ctx.url().as_str(), "title": title })).await?;
            // Links are extracted by streaming the body, without a DOM.
            ctx.enqueue_links(EnqueueLinksOptions::new()).await?;
            Ok(())
        })
        .build()?;

    let stats = crawler.run(["https://crawlee.dev"]).await?;
    println!("{} pages", stats.requests_succeeded);
    Ok(())
}
```

## Try it

These templates are ready to run; see [templates/README.md](templates/README.md):

```sh
cd templates/getting-started && cargo run   # HtmlCrawler on crawlee.dev → storage/datasets/default
cd templates/html && cargo run              # router with list and detail pages
```

To start your own project from one of them:
`cargo generate --git https://github.com/apify/crawlee-rs templates/html --name my-crawler`.

## Benchmark

This is the same workload in both implementations, crawling a local fixture site of 58 KB product
listings. For each page the handler parses the DOM, extracts the title and 20 products (3 selectors
each), pushes one dataset item and runs `enqueue_links` (about 80 links per page, most of them
duplicates). Concurrency is pinned (min = max) in both, and storage is in memory.

| Scenario | Implementation | Pages/s | CPU per page | Peak RSS |
|---|---|---:|---:|---:|
| 5,000 pages, no latency, concurrency 50 | crawlee-rs `HtmlCrawler` (reqwest) | **2,326** | **1.32 ms** | **120 MiB** |
| | Crawlee for JS `CheerioCrawler` (impit) | 87 | 13.46 ms | 386 MiB |
| 2,000 pages, 100 ms latency, concurrency 100 | crawlee-rs | **856** | **1.36 ms** | **72 MiB** |
| | Crawlee for JS | 81 | 14.47 ms | 373 MiB |

- **Setup:** 4 vCPUs, one run each. Measured with `crates/crawlee/examples/bench_*.rs` and
  `conformance/bench/cheerio-crawl.mts`; see [conformance/README.md](conformance/README.md).
- **CPU per page is the comparable metric.** Rust spends about 10× less CPU per page.
- **Throughput also reflects cores:** Rust uses every core, while Node runs the handler on one.
- **In the latency run, JS is still CPU-bound on a single core.** Rust sits close to the latency
  ceiling, which at concurrency 100 and 100 ms is 1,000 pages/s.
- **Caveats:**
  - The JS numbers come from running Crawlee from its TypeScript sources with Node 22 type
    stripping. That changes load time, not steady-state speed.
  - JS uses its default client, `impit`, which impersonates browsers. Rust uses plain reqwest.

## Crates

| Crate | Crawlee for JS counterpart | Contents |
|---|---|---|
| `crawlee` | `crawlee` | Re-exports the crates below as modules (`crawlee::basic`, `crawlee::http`, …) and their main types at the top level. `crawlee-impit` is not included; add it as a dependency of its own |
| `crawlee-utils` | Part of `@crawlee/utils`, `@apify/utilities` | `normalize_url`, enqueue strategies, public-suffix domains, glob/regex URL filters, streaming link extraction (`lol_html`), HTML attribute entity decoding, charset prescan, robots.txt and sitemap parsing, `Retry-After`, emails, phone numbers and social profiles in text (`social`) |
| `crawlee-core` | `@crawlee/core`, `@crawlee/types`, `@crawlee/fs-storage` | `Request` (with the JS wire format), `Dataset`, `KeyValueStore`, `RequestQueue`, `RequestList`, the 4-trait `StorageBackend` contract, the file-system and in-memory backends, request-scoped `StorageTransaction`, `Configuration` (`CRAWLEE_*` variables, `crawlee.json`), `RequestLoader` / `RequestManagerTandem`, `EventManager`, `RecoverableState`, system info (cgroup-aware), `Services` |
| `crawlee-http-client` | `@crawlee/http-client` | The `HttpClient` / `Transport` traits, the shared redirect and cookie logic, a reqwest transport |
| `crawlee-basic` | `@crawlee/basic` | `BasicCrawler`: task loop, retries and error classification, sessions and proxies, router, statistics, `add_requests` filtering, the typed context pipeline, autoscaling (`ConcurrencySystem` and its load signals), robots.txt, `Sitemap` / `SitemapRequestLoader`, `ThrottlingRequestManager` |
| `crawlee-http` | `@crawlee/http`, `@crawlee/cheerio` | `HttpCrawler` (typed JSON via serde), `HtmlCrawler` (lazy DOM, streaming `enqueue_links`), `FileDownload` (the response body streamed to the handler), `DomCrawler` (a DOM parser of your own), body decoding, `html_to_text`, `parse_open_graph`, `extract_microdata` and `parse_handles_from_html` (`extract`) |
| `crawlee-impit` ([integrations/](integrations/crawlee-impit)) | `@crawlee/impit-client` | A transport with browser TLS and HTTP/2 fingerprints. It is kept outside the workspace because impit needs patched dependencies; see its [README](integrations/crawlee-impit/README.md) |

## Storage

Storage works as in Crawlee for JS. By default, crawlers write to `./storage`:

```text
storage/
  datasets/default/000000001.json, ...
  key_value_stores/default/<key>, <key>.__metadata__.json
  request_queues/default/<hash>.json
```

- **Shared format.** The format comes from
  [crawlee-storage](https://github.com/apify/crawlee-storage), the Rust core behind the
  file-system storage of Crawlee for JS and Python. Each of the three reads what the others wrote.
- **Purging.** When the first crawler of a process starts, the default storages and the
  unnamed (aliased) ones are emptied. Named storages are kept.
- **Restarts.** A request queue keeps its handled requests across runs. With
  `CRAWLEE_PURGE_ON_START=false`, a crawl resumes where it stopped.
- **Settings:** `CRAWLEE_STORAGE_DIR`, `CRAWLEE_PURGE_ON_START`, `CRAWLEE_PERSIST_STORAGE`
  (`false` keeps everything in memory), `CRAWLEE_INTERNAL_TIMEOUT`, `CRAWLEE_LOG_LEVEL`. The same
  settings can go in `crawlee.json` under camelCase keys, as in JS: `storageDir`, `purgeOnStart`,
  `persistStorage`, `internalTimeoutMillis`, `logLevel`. The environment wins over the file.
  crawlee-rs logs through `tracing`: the log level applies through the application's subscriber,
  with `Configuration::log_level_filter()`, as the templates do.
- **In code:** `Services::from_configuration(...)`, or `Services::in_memory()` for tests.
- **One instance per storage.** `Services::open_dataset` (and the other `open_*`) returns the
  instance already open for the same id, name or alias, as `StorageInstanceManager` does in JS.
  `Dataset::open(backend, id)` and the like open a new handle without that cache.
- **Remote URL lists.** `RequestQueue::add_requests_from_url(RequestsFromUrl::new(url), ..)` is the
  `{ requestsFromUrl }` source of JS. It downloads with the queue's `UrlListFetcher`; crawlers set
  one on the default queue that uses their HTTP client.
- **Request lists.** `RequestList::open(&services, Some("name"), sources)` is a static list of
  URLs, requests and remote lists. `.request_list(Arc::new(list))` makes a crawler read it before
  its queue. With a name (or `persist_state_key` / `persist_requests_key`), its position and its
  requests are saved, so a resumed crawl continues where it stopped. As in JS, the list's
  requests go through the queue. `.request_manager(Arc::new(list.with_queue(None).await?))`
  instead keeps them out of it: the list tracks them, and their retries, itself (see
  `RequestListAndQueue`).
- **A queue that starts in memory.** `SpillingRequestQueueBackend` keeps a request queue in memory
  and moves ("spills") it to another backend, typically a remote queue where each write is an API
  call, once `SpillingOptions::spill_after` has passed (30 s by default), once
  `SpillingOptions::max_requests` requests were added (no limit by default), or on `spill()`. A
  short crawl never calls the other backend. At the switch, the handled requests are added there
  as handled (so they are still deduplicated, also by a resumed crawl), the pending ones in their
  order, and the ones in progress last; those finish on the other backend, and are not handed out
  twice. The Apify SDK uses it for the default queue of an Actor run, so unlike in Crawlee for JS,
  the queue of a short run stays empty in the Apify console.

## Events and saved state

`Services` also holds the `EventManager`, which every crawler of the services shares, as JS
shares one per process. It starts with its first listener, and outlives the crawler runs: a
crawler neither starts nor closes it. It emits:
- `PersistState` every 60 s, and at the end of every run;
- `SystemInfo` every second while something listens to it (autoscaling does, during a run): CPU
  and memory, against the tightest cgroup limits of the process and its ancestors;
- `StatusMessage`.

Whoever calls `events.init()` takes over its lifecycle and calls `events.close()` too, which
saves the state once more. Unlike JS, a Rust process has no `beforeExit` hook, so state kept
outside a crawler, such as a standalone `RequestList`, is saved last by `close()`.

`Migrating` and `Aborting` pause the crawl (before its first request, if the event manager replays one
from before the run) and save the statistics, and `Migrating` stops the
request queues from handing out requests; the Apify SDK will emit them, and `Exit` with its exit
options. On `PersistState`, crawlers save their state to the default key-value store, under the
keys and in the record formats of Crawlee for JS:

| Key | What |
|---|---|
| `CRAWLEE_CRAWLER_STATISTICS_{id}` | Statistics. A resumed crawl continues its counters and runtime |
| `CRAWLEE_SESSION_POOL_STATE_{id}` | Sessions, with their cookies in tough-cookie's JSON |
| `CRAWLEE_STATE_{id}` | `ctx.use_state(default)` / `crawler.use_state(default)` |
| `CRAWLEE_REQUEST_LIST_STATE_{name}`, `CRAWLEE_REQUEST_LIST_REQUESTS_{name}` | Progress and requests of a named `RequestList` |
| `CRAWLEE_SITEMAP_REQUEST_LOADER_STATE` | Progress of a `SitemapRequestLoader` |
| `CRAWLEE_THROTTLED_DOMAINS_{id}` | Domains a `ThrottlingRequestManager` discovered |
| `CRAWLEE_PERSISTENCE_OWNERS` | Who owns each queue and record named by creation order |

The crawler's `{id}` is its `.id(..)`, or its creation index (`0` for the first crawler of the
process). The statistics, session pool and throttler a crawler creates take its id only when it
was set explicitly, and number themselves otherwise. Two live crawlers cannot share an id.

The first crawler of a process uses the default request queue, and every later one a queue of its own.
After a restart or an Actor migration, a crawler with an id gets its queue back even if the program
now creates its crawlers in a different order, or skips one. A crawler without an id is recognized only
by its class and route labels. Instead of giving it a queue or a record of another crawler, Crawlee
fails; crawlers that cannot be told apart get a warning. The same goes for a `Statistics`,
`SessionPool` or `ThrottlingRequestManager` created without an id. So resuming a crawl on kept storage
after changing the routes of a crawler without an id fails too: delete the
`CRAWLEE_PERSISTENCE_OWNERS` record to go on, as the queue and the other records are left intact, or
give each crawler a stable id from the start.

`RecoverableState` is the building block for all of them, and is public for custom state. Unlike in
JS, it does not write a record equal to the one it last saved or restored.

## Politeness: robots.txt, rate limits and sitemaps

- **robots.txt.** `.respect_robots_txt_file(true)` (or `.respect_robots_txt_file(RespectRobotsTxtFile::UserAgent("MyBot".into()))`) skips
  requests that robots.txt disallows. They are checked when enqueued and before they are fetched.
  robots.txt is cached per origin; the matching is a port of `robots-parser`.
- **Rate limits.** `ThrottlingRequestManager` keeps a request queue per domain. When a domain
  answers 429, its requests are held back: for the `Retry-After` delay, or with an exponential
  backoff of 2 s, 4 s, … up to 60 s.
  - The request is retried without spending a retry or blaming its session.
  - Each 429 also halves how many requests may be in flight to the domain; the cap grows back
    as its requests succeed.
  - robots.txt `Crawl-delay` is honoured as a minimum interval between requests to the domain
    (the longest one declared).
  - `.same_domain_delay(d)` sets such an interval for every site, and adds a throttling manager
    when the crawler has none.
  - A domain that answers 429 to every request for longer than `max_domain_stall` (15 min) ends
    the crawl with a `PersistentRateLimitError` once nothing else can be crawled, unless the
    crawler keeps alive. Its requests stay queued.
- **Sitemaps.** `Sitemap::load` fetches sitemaps, nested and gzipped ones included, and returns
  their pages; `Sitemap::from_xml_string` starts from sitemap XML instead.
  - `parse_sitemap` streams the pages with the sitemap that listed them, and optionally the nested
    sitemaps it follows; `nested_sitemap_filter` decides which ones are followed.
  - `discover_valid_sitemaps` finds the sitemaps of sites: from robots.txt, from URLs that name a
    sitemap file, or at the well-known paths.
  - `SitemapRequestLoader` crawls them in the background, loading `concurrency` sitemaps at once
    (one by default). Put it in front of a request queue with `RequestManagerTandem`.
  - Its progress is saved, so a resumed crawl continues where it stopped.

## Tracing and OpenTelemetry

crawlee-rs logs and traces through `tracing`. A crawl has the spans of `@crawlee/otel`, with the
same names and attributes: `crawlee.crawler.run`, `crawlee.crawler.handleRequest`,
`crawlee.crawler.runRequestHandler`, `crawlee.crawler.requestFunctionErrorHandler`,
`crawlee.crawler.handleFailedRequestHandler` and `crawlee.http.makeHttpRequest` (see
`crawlee::basic::telemetry`). To send them to an OpenTelemetry collector, add the
`tracing-opentelemetry` layer to your subscriber, and `opentelemetry-appender-tracing` for the
logs:

```rust
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

let tracer = provider.tracer("my-crawler"); // an `opentelemetry_sdk` tracer provider
tracing_subscriber::registry()
    .with(tracing_subscriber::fmt::layer())
    .with(tracing_opentelemetry::layer().with_tracer(tracer))
    .init();
```

## Design notes

The goal was to keep Crawlee v4's architecture and change it only where Rust needs a different design.

- **Context pipeline.** v4's `ContextPipeline` merges property bags at runtime. Here it is a typed
  chain of middlewares (`Middleware<In>`, composed with `Then`):
  `BasicContext → HttpContext → HtmlContext`. Each layer derefs to the one below, so
  `ctx.push_data`, `ctx.request()` and `ctx.url()` all work on an `HtmlContext`.
- **Handlers take the context by value.** They are plain `|ctx| async move { ... }` closures, with
  no lifetimes and `Send + 'static` futures.
  - The context owns its `Request` and hands it back to the crawler when dropped. Changes the
    handler (or `error_handler`) makes to the request are therefore kept for the retry, as in JS.
  - This works even when the handler times out or panics.
- **Transactions.** Each request is handled in a storage transaction, as with v4's default
  policy: the dataset and key-value store writes made while it runs are journaled and applied only
  when the handler succeeds, and reads in it see its own writes.
  - The transaction is a tokio task-local, so it covers what the handler awaits, not the tasks it
    spawns. `with_direct_storage_access` writes outside of it, and `with_storage_transaction` opens
    one outside of a crawler.
  - Requests are added to the queue right away, as with v4's `writeThrough` queue policy.
  - Error handlers run after the rollback, so their writes are applied right away.
  - `after_storage_commit` callbacks run once the commit was attempted, with its error if it
    failed. The commit has a timeout of its own (the crawler's internal timeout), outside the
    request timeout.
  - `.transactional_storage(false)` turns transactions off: writes are applied as they are made,
    so a failed attempt keeps them.
    `StorageWritePolicy { request_queue: StorageWriteMode::Deferred }` adds the requests a handler
    enqueues only when it succeeds (v4's `deferred` policy).
  - Items are serialized once, when pushed, into `RawValue` bytes. There is no `structuredClone`
    step, and a backend (such as a future Apify one) can send those bytes as they are.
- **HTML without `unsafe`.**
  - `scraper` is built with atomic tendrils, so the DOM is `Send`. `with_html` can parse it once
    on the blocking pool and cache it on the context.
  - Handlers stay `Send`, and parsing runs in parallel on every core without stalling the I/O
    threads.
- **Links without a DOM.** `enqueue_links` streams the body through `lol_html`. It decodes
  attribute entities with the WHATWG algorithm, using html5ever's entity table, and falls back
  to the DOM only for selectors `lol_html` cannot stream.
- **Zero-copy bodies.** A response body is `Bytes` from the socket to the handler. Valid UTF-8 is
  validated with SIMD and borrowed, not copied.
- **Errors.** Handlers return `anyhow::Result<()>`. To steer retries, return `SessionError`,
  `NonRetryableError`, `RetryRequestError`, `CriticalError` or `RequestThrottledError`; they are
  found anywhere in the error chain. The retry logic ports `requestFunctionErrorHandler`.
- **Autoscaling** ports `ConcurrencySystem` with the same defaults, except for the CPU signal:
  - It runs between `min_concurrency` (1) and `max_concurrency` (200). `HttpCrawler` and
    `HtmlCrawler` start at 10.
  - Every 10 s it scales by 5 % up or down, based on memory, CPU, storage rate limits and runtime
    responsiveness.
  - Runtime responsiveness stands in for the event loop signal of Node. It measures how late a
    timer task fires on the tokio runtime.
  - The CPU signal holds back only when the CPU was flagged over 95 % of the last 20 s (Crawlee
    for JS: 40 % of 5 s). On the Apify platform, a run near its best throughput uses its whole
    CPU share most of the time, which the platform flags. See
    [conformance/allowed-differences.md](conformance/allowed-differences.md).
  - `min_concurrency` and `max_concurrency` bound it, `initial_concurrency` sets where it starts,
    and `max_requests_per_minute` caps the rate. As in JS, anything else (load signals, scaling
    steps) goes on a `ConcurrencySystem` of one's own, passed with `concurrency_system`, which its
    owner starts and stops.
  - Custom load signals can be added that way. A signal that should only steer scaling, as in JS,
    returns no snapshots for the short window that decides request starts.
    `ConcurrencySystem::historical_status()` shows the load that scaling is based on.
- **`#![forbid(unsafe_code)]`** holds in every crate. The lint is set at the workspace level.

## Conformance with Crawlee for JS

`conformance/oracle` runs Crawlee for JS **from its sources** as an oracle and writes golden files
to `conformance/golden`. `crates/crawlee/tests/golden.rs` replays all of them against the Rust code.

- **All but seven of the 755 checks match**, and all 1,630 glob cases. The seven are probable bugs
  of Crawlee for JS. The cases cover:
  - `normalizeUrl` and unique keys;
  - request ids;
  - the `Request` JSON, including `userData.__crawlee`;
  - `tldts` domains;
  - enqueue strategies, and `include` / `exclude` globs (minimatch);
  - link extraction as `CheerioCrawler` does it;
  - the charset prescan;
  - KVS JSON formatting;
  - robots.txt matching (`robots-parser`), sitemap XML parsing and `Retry-After`.
- **Deliberate differences** are listed in
  [conformance/allowed-differences.md](conformance/allowed-differences.md). A golden-file mismatch
  that is not on that list fails CI.

## What's not there yet

These are planned in this order, following `docs/plan.md`:

1. **Side-by-side crawl comparison** (level 3 of the conformance plan): the same crawl run by
   both implementations against the fixture server, comparing their outputs. Today the two are
   compared function by function (golden files) and by benchmark.
2. **Later:** browser and adaptive crawlers.

Every part of Crawlee for JS v4 in the HTTP scope is ported; the deliberate differences are in
[conformance/allowed-differences.md](conformance/allowed-differences.md).

The Apify SDK for Rust, [apify-sdk-rs](https://github.com/apify/apify-sdk-rs), runs crawlee-rs
crawlers as Actors on the Apify platform.

## Development

```sh
cargo test --workspace                       # everything, including the golden files
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check

# Regenerate golden files (needs a crawlee checkout with `pnpm install` done)
CRAWLEE_JS_DIR=../crawlee node --experimental-transform-types --no-warnings conformance/oracle/generate-golden.mts
```

## License

Apache 2.0, like Crawlee.
