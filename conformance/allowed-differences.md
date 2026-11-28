# Allowed differences from Crawlee for JS

This file lists every deliberate difference between crawlee-rs and Crawlee for JS.

- **Golden-file cases.** A golden case that behaves differently must be listed in
  `ALLOWED_DIFFERENCES` in `crates/crawlee/tests/golden.rs`, under the id of the case, and
  explained here. The test fails for unlisted mismatches. It also fails for listed cases that
  match again, so the list cannot go stale.
- **Other differences.** Differences that no golden case covers yet are documented below, with the
  optimizations in a section of their own, so that reviewers and users know them.

## Golden-file cases

_None._ All 755 checks match.

## Optimizations

These differences exist to make crawls cheaper or faster.

### CPU and memory

Differences that use less CPU or memory for the same work.

| Area | Crawlee for JS | crawlee-rs | Why |
|---|---|---|---|
| Request queue caches | An LRU of up to 2M request records (id, unique key, handled state, forefront), filled by single adds, the first batch of `addRequestsBatched`, marking and reclaiming; plus a 1M-slot direct-mapped cache of full keys and ids, filled by every add, without the handled state. A batch add served from the latter reports `wasAlreadyHandled: false`; a single add that misses the LRU asks the backend | One hash table of 64-bit key fingerprints with a handled bit, 8 bytes a key, filled by every add, marking and reclaiming; every cached add reports the cached handled state. It starts at 8 KiB on the first add and doubles at 3/4 full, keeping every key up to about 3.1M (32 MiB); past that, a new key replaces the one in its slot. A fingerprint match could report an unseen request as present (about n × 2^-63 a lookup with n keys cached, so about 2^-41 at 3M keys), where JS's full keys never do | Memory: 2 MiB for 100k keys and 32 MiB for 3M, instead of a record, a key string and an id string a request |

### Fewer API calls

Differences that make fewer storage or platform API requests, such as queue or key-value store writes.

| Area | Crawlee for JS | crawlee-rs | Why |
|---|---|---|---|
| Saving unchanged state | `RecoverableState` and `getAutoSavedValue` write their records on every `persistState` event | A record equal to the one last saved (or restored) is not written again, on events, on teardown and on `persist()`. A state with no saved record starts as already saved, so its default is written only once it changes; JS writes the default on the first event. `KeyValueStore::get_auto_saved_value` values are saved the same way | Most state does not change between two events once a crawl idles or ends; each write is a key-value store write billed on the platform. Saves are also serialized, so an older record can no longer overwrite a newer one |
| Request list beside the queue (extra) | A `RequestList` is crawled through a `RequestManagerTandem`: each request is added to the front of the queue when fetched, then handled there | The same with `to_tandem`; `RequestList::with_queue` gives a `RequestListAndQueue`, in which the list serves and tracks its own requests. Its saved state is JS's (`nextIndex`, `nextUniqueKey`, `inProgress`) plus `retries`, the retry counts of the requests in progress that failed before. The queue is served first, then the list. A failed request stays in the list and is retried before its next request, unless a handler changed its data: that one is added to the front of the queue. A request added during the run with the unique key of a list request is not added, and reported as already present | The tandem costs two queue writes per list request (the add and the handled mark), which a list of inputs does not need. In a tandem, every list request goes to the front of the queue, so the requests a run adds and its retries wait behind the whole list, and pile up in a large one. A JS tandem deduplicates such a request in the queue too, but keeps whichever copy reached the queue first; here the list's copy always wins |

### Network traffic

Differences that send fewer bytes over the network or a proxy.

| Area | Crawlee for JS | crawlee-rs | Why |
|---|---|---|---|
| Leaving out the post-quantum key exchange (extra) | `ImpitHttpClient`, the default client, uses impit's Chrome fingerprints, which offer the hybrid X25519MLKEM768 first, as Chrome does; no option leaves it out | The same fingerprints through `crawlee-impit`; `ImpitTransport::without_post_quantum_key_exchange` leaves the hybrid out, so the ClientHello offers X25519 first, with a 32-byte key share | The hybrid's key share is 1,216 bytes of every ClientHello (and about 1.1 KB of the server's answer); through a proxy billed by the byte, that is a few percent of a small response |

### Run time and latency

Differences that make runs faster or waits shorter without doing less work.

| Area | Crawlee for JS | crawlee-rs | Why |
|---|---|---|---|
| CPU load signal and start window | The CPU signal is overloaded above 40 % of the window (`CpuLoadSignalOptions`), and a request starts only if every signal was idle over the last 5 s (`currentHistorySecs`) | 95 % and 20 s. The start window applies to every signal, so a memory, runtime or storage overload now holds back request starts once it lasted its ratio of 20 s, not of 5 s. Set `overloaded_ratio: 0.4` and `current_history: 5 s` for the JS behavior | The Apify platform flags `isCpuOverloaded` once a run uses about 96 % of its CPU share, which a run near its best throughput does 74–95 % of the time. With 0.4 over 5 s, requests started in stop-and-go and the concurrency stayed far below the best throughput. Over 24 runs of the Instagram profile scraper at 1–4 GB, 0.95 with 20 s was the fastest setting, about as fast as no CPU signal with half the concurrency |
| Scaling-only load signals (extra) | Every load signal both holds back request starts (5 s window) and drives scaling (30 s window) | Same by default; a `LoadSignal` whose `gates_task_start()` returns `false` only drives scaling. The current status still lists it, with `LoadSignalInfo::gates_task_start` set to `false`, and the state log marks it `(scaling only)` | Some signals, such as throughput per added concurrency, are only meaningful over the longer window; gating request starts on them makes the crawl stop and go |
| Final saves of a run | The statistics, then the session pool, then the other `persistState` listeners, one after the other; then the final status message (`Finished! Total ...`) | All at once, with the final status message (from the same final statistics) | They write different records; one after the other, a run's end waited for each write's round trip in turn |

## API and design differences

| Area | Crawlee for JS | crawlee-rs | Why |
|---|---|---|---|
| Crawling context | Flat object; `extendContext` merges properties | Nested typed contexts (`HtmlContext` → `HttpContext` → `BasicContext` via `Deref`); handlers take the context by value | Rust cannot grow a struct at runtime |
| Error handlers | Receive the (partial) context of the failed attempt | Receive a fresh `BasicContext` for the same request and session, plus `Arc<anyhow::Error>`. What the attempt's handlers stored with `set_unpersisted_state` is in it | The failed attempt's context was consumed by the handler |
| HTML API | cheerio `$` (jQuery API); `querySelectorAll` / `querySelectorOne` return Cheerio objects | `Document` / `Selection` / `Element` facade over `scraper`, used through `with_html`; `query_selector_all` / `query_selector_one` hand the matches to a closure | No jQuery in Rust; parsing runs off the async threads |
| `errorMessages` | `error.stack` | The error with its cause chain (`{error:#}`) | Rust errors have no JS stack traces |
| Error grouping in statistics | By error code, name, stack path and message placeholders | By first message line with digits masked | Same reason |
| Event loop load signal | Lateness of a Node timer | Lateness of a tokio timer task | There is no single event loop; a starved tokio runtime is the equivalent |
| Statistics key (extra) | `CRAWLEE_CRAWLER_STATISTICS_{id}` (`SDK_CRAWLER_STATISTICS_{id}` in Crawlee for JS 3) | The same by default; `Statistics::with_persist_state_key` saves them under another key and resumes from it; a record saved by Crawlee for JS 3 (`requestsFinished`, a numeric `statsId`) is restored too, where Crawlee for JS 4 discards it | A scraper ported from Crawlee for JS 3 can keep its key, and its statistics, with a single write |
| State saves on a migration or abort | The state is saved as the migration or abort starts (the Apify SDK's `persistState`), while the crawler waits for its running requests; only the statistics are saved again after them | The crawler waits for its running requests (at most 20 s), then emits `PersistState`, so every state (statistics, sessions, a request list, `use_state`, ...) is saved after them, all at once; the Apify SDK's exit and reboot wait for these saves | A request that finished during the wait stayed in progress in a saved request list, and a resurrected or migrated run crawled it again, with its item already stored. Saving all state the same way also keeps the other states in step with what was stored |
| State save interval (extra) | State is saved on `persistState` events only (every 60 s by default) | The same by default; `RecoverableState::persist_every` and `RequestListOptions::persist_state_interval` also save every interval, when the state changed | A request list saved every few seconds crawls fewer requests again after a crash, and costs nothing while nothing changes |
| `maxRequestsPerCrawl` | Can overshoot by in-flight requests (5042 of 5000 in the benchmark) | Never exceeded; what is enqueued is capped as in JS | Running tasks are counted before another one starts |
| SIGINT | `process.once('SIGINT')` during a run; outside one, Node's default | The first Ctrl+C during a run pauses and ends it; a second one, or one when no crawler runs, exits the process with status 130 | tokio's handler replaces the default one for the rest of the process, so the default is emulated |
| `statusMessageCallback` | Gets the crawler and the statistics state; `previousState` is the state just read | Gets the message and statistics snapshots; `previous_state` is the one of the previous status message | No typed crawler handle in a callback shared by every pipeline; the JS value is always the current state |
| Transaction capture | Ambient (`AsyncLocalStorage`) | Only writes made through the context | No ambient context in Rust; explicit is clearer |
| Request queue order numbers | `±Date.now()` | A process-wide counter | Same order, deterministic |
| `KeyValueStore.getValue` | One method returning an object, a string or a `Buffer` by content type; JSON parsed with JSON5 | `get_record_value` returns that as a `RecordValue` enum; `get_value::<T>` deserializes `T` by the content type (JSON parsed, text as a string, other records from their bytes; a record without a content type as JSON if it parses); JSON parsed strictly | Rust has no union return type; serde_json is strict JSON |
| `Dataset.exportTo` | Opens the target store from the `toKVS` option | Takes the target `KeyValueStore` as an argument | Storages are opened through explicit `Services`, not an ambient locator |
| `requestsFromUrl` | Downloaded with the `httpClient` option of the queue or `RequestList`, `fetch` by default; `crawler.addRequests()` takes such sources but drops them (no `url`) | Downloaded with a `UrlListFetcher`: the queue's (crawlers set one on their default queue) or the `url_list_fetcher` of a `RequestList` (such as `HttpUrlListFetcher`); without one, they fail. The crawler's `add_requests` takes requests only | crawlee-core has no HTTP client |
| `RequestList` | `RequestList.open(nameOrOptions, sources, options)`; `proxyConfiguration`; `keepDuplicateUrls` leaves sources with a `uniqueKey` property alone; `requestList` with the deprecated `requestQueue` makes a tandem of them | `open(services, name, sources)` and `open_with_options(services, options)`; a `proxy_url` closure; a request counts as having a unique key set when it differs from the one its URL gives; a list and a `request_manager` are combined by the caller, with `to_tandem` | Storages are opened through explicit `Services`; proxies live in crawlee-basic; a `Request` always has a unique key; there is no `request_queue` option |
| Pausing for a migration | Every request queue stops fetching on `MIGRATING` of the global event manager | Queues opened through `Services` (or given `with_events`) stop on `Event::Migrating` of its event manager | No ambient event manager |
| `Dataset.forEach` / `values` | Async iterables (and promises of arrays) | Methods taking async closures, and `Vec`s | No async iterators in stable Rust without extra dependencies |
| Default HTTP client | `impit` (browser impersonation) | reqwest (rustls, h2); impit through `integrations/crawlee-impit` | impit needs patched dependencies, which cannot be forced on every user |
| `createSessionFunction` | Also recreates the sessions restored from the saved pool, from their record | Makes new sessions only; restored sessions are rebuilt from their record (their proxy through `ProxySource::restored_proxy_info`) | A Rust `Session` is not built from an options bag holding its whole saved state |
| Navigation hooks | Async; may return a partial object whose properties are merged into the crawling context | Async; take the context by value and hand it on (`BasicContext`, or `PostNavigationContext` whose `response` can be replaced); they cannot add members | Rust cannot grow a struct at runtime (see Crawling context) |
| `skipNavigation` | The response members of the context are getters that throw `NavigationSkippedError` | Infallible response members (`status()`, `text()`, …) panic with that error's message, which the crawler turns back into the error; fallible ones (`json()`, `with_html()`, `enqueue_links()`, …) return it. Either way the request fails without retries | Rust has no throwing getters, and making every response member fallible would change every handler |
| `maxNewRequests` of `addRequestsBatched` | Without `waitForAllRequestsToBeAdded`, the batches after the first are added in the background and the requests over the budget are left in the source, unread; `requestsOverLimit` is reported only when it waits | `max_new_requests` always waits for every batch and reports `requests_over_limit` | The requests come in a `Vec`, not an async iterable, so finding the leftovers cannot block; JS stopped draining because a producer might never end |
| Error groups in saved statistics | `errors` / `retryErrors` hold the nested `ErrorTracker` tree | A flat `{ group: count }` map | Follows from the error grouping above; JS rebuilds its trackers from scratch on restore anyway |
| A request the queue's backend rejects | `RequestQueue.addRequest` returns a result without `requestId` or `wasAlreadyPresent`, which reads as added | `RequestQueue::add_request` fails with `StorageError::InvalidArgument`; batched adds warn and skip it, as in JS | `ProcessedRequest` has no optional fields to leave out, and reporting the request as present or added would hide the rejection |
| Where the configuration comes from | `new Configuration()` always reads the `CRAWLEE_*` variables and `crawlee.json` | `Configuration::from_env()` does, and so do `Services::new` and `Services::global`; `Configuration::default()` and `Services::in_memory()` hold the built-in defaults only | `Default` is the plain defaults in Rust, which code and tests extend with `..Configuration::default()`; tests on in-memory storage stay independent of the environment |
| An invalid configuration value | `new Configuration()` throws on a value its schema rejects; a `crawlee.json` that is not JSON5 is ignored | The value is skipped with a warning and the others apply; `crawlee.json` is parsed as strict JSON, and one that does not parse is ignored with a warning | `from_env` cannot fail; JSON is parsed strictly elsewhere too (see `KeyValueStore.getValue`) |

## Behavior differences not yet covered by golden cases

- **Parsing malformed HTML (DOM queries).**
  - `with_html` parses with html5ever, which follows the HTML5 spec like browsers and parse5.
    `CheerioCrawler` parses with htmlparser2, which does not follow the spec. Their trees differ
    on malformed markup, and `<template>` contents are not part of the scraper DOM.
  - Streaming link extraction does match htmlparser2 on every golden case. That includes
    `<noscript>` links, which are re-scanned for this reason.
- **XML responses.** A content type that contains `xml` (XHTML included) is parsed as XML, as
  `CheerioCrawler` does with `xmlMode`, by xml5ever. It resolves namespace prefixes, so
  `<dc:creator>` matches the selector `creator`, where cheerio matches it as `dc\:creator`.
- **Globs.**
  - Matched by `globset`, not `minimatch`, in both cases case-insensitively.
  - A `*` also matches segments that start with a dot, which `minimatch` does not do by default.
- **Regular expressions** use the `regex` crate syntax: no look-around and no backreferences.
- **Encoding labels.**
  - Labels are resolved with the WHATWG Encoding Standard, as browsers do. Crawlee for JS uses
    iconv-lite.
  - The difference that matters: `latin1` and `iso-8859-1` mean windows-1252 here.
- **JSON.**
  - Integers beyond 2^53 are kept exact; JS rounds them.
  - Lone UTF-16 surrogates in `\u` escapes are rejected by serde_json.
  - Object keys keep insertion order (`preserve_order`). JS moves integer-like keys first.
- **Sitemaps that fail to decompress.** A sitemap is parsed whole once fetched. When its gzip
  data is corrupt, it is discarded and fetched again, like a failed fetch. JS streams it and keeps
  the entries before the error. A malformed XML sitemap keeps the entries before the error and is
  not fetched again, as in JS.
- **Loaded sitemaps are compared normalized.** `SitemapRequestLoader` loads each sitemap once, as
  JS does. To tell whether a nested sitemap was loaded already, it compares URLs normalized by the
  `url` crate (as `Sitemap::load_entries` does), and saves them so in `processedSitemapUrls`. JS
  compares and saves them as written.
- **A failed background batch of `run`.** The requests passed to `run` after the first batch are
  added in the background. When adding a batch fails, the requests of that batch and the later ones
  are not crawled, as in JS, but an error is logged; JS ignores the failure. The run goes on either
  way.
- **Proxy credentials with a bad escape.** `ProxyInfo` percent-decodes the username and password
  of the proxy URL, as `decodeURIComponent` does. Where that throws, nothing fails: a text whose
  escapes do not decode to UTF-8 (such as `%FF`) is kept as it is, and a `%` not followed by two
  hex digits stays a `%`.
- **Stored requests with values of other types.** As in JS, a stored request may hold `null`s or
  numbers in `errorMessages` and non-string header values. crawlee-rs keeps the strings, prints
  numbers and booleans as text and drops the rest, so a request it writes back has no `null`s
  there; JS keeps them. A `userData.__crawlee` field of another type is kept as it was and
  otherwise ignored.
- **`Request.state` is not tracked.** Crawlee for JS sets `request.state` (`RequestState`) as a
  request goes through navigation, its handler and its error handling. crawlee-rs never sets it:
  the field only keeps a state another implementation wrote, so it survives a round trip through
  the queue.
- **Public Suffix List version.** Domains are computed with the `psl` crate's built-in list and
  `tldts`'s default ICANN-only mode is emulated. The two list snapshots can differ for newly added
  suffixes.
