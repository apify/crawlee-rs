# Allowed differences from Crawlee for JS

This file lists every difference between crawlee-rs and Crawlee for JS. crawlee-rs behaves like
Crawlee for JS, unless one of these holds:

1. **Rust forces it.** The language, or a library crawlee-rs has to use, cannot do what JS does.
   These are under [API and design differences](#api-and-design-differences) and
   [Behavior differences](#behavior-differences-not-yet-covered-by-golden-cases).
2. **It is an extra.** An option or API that JS does not have, with JS's behavior as the default.
   These are under [Extras](#extras), or marked "(extra)" in the section they belong to.
3. **It is an optimization.** A deliberate choice that makes crawls cheaper or faster, even where
   it changes what a run does, such as the defaults of the CPU signal or not writing unchanged
   state. These are under [Optimizations](#optimizations), each with its reason.
4. **The JS behavior is probably a bug.** These are under [Probable JS bugs](#probable-js-bugs),
   with what is wrong in JS, so that they can be reported and fixed there.

Any other difference is a parity bug. It is listed under [Differences to fix](#differences-to-fix)
until it is fixed.

- **Golden-file cases.** A golden case that behaves differently must be listed in
  `ALLOWED_DIFFERENCES` in `crates/crawlee/tests/golden.rs`, under the id of the case, and
  explained here. The test fails for unlisted mismatches. It also fails for listed cases that
  match again, so the list cannot go stale.
- **Other differences.** Differences that no golden case covers yet are documented below, with the
  optimizations in a section of their own, so that reviewers and users know them.

## Golden-file cases

_None._ All 755 checks match, and all 1,630 `url_glob` cases.

## Optimizations

These differences exist to make crawls cheaper or faster.

### CPU and memory

Differences that use less CPU or memory for the same work.

| Area | Crawlee for JS | crawlee-rs | Why |
|---|---|---|---|
| Request queue caches | An LRU of up to 2M request records (id, unique key, handled state, forefront), filled by single adds, the first batch of `addRequestsBatched`, marking and reclaiming; plus a 1M-slot direct-mapped cache of full keys and ids, filled by every add, without the handled state. A single add that misses the LRU asks the backend | One hash table of 64-bit key fingerprints with a handled bit, 8 bytes a key, filled by every add, marking and reclaiming. It starts at 8 KiB on the first add and doubles at 3/4 full, keeping every key up to about 3.1M (32 MiB); past that, a new key replaces the one in its slot. A fingerprint match could report an unseen request as present (about n × 2^-63 a lookup with n keys cached, so about 2^-41 at 3M keys), where JS's full keys never do. A cached add reports the request id computed from the unique key (as the Apify platform computes it), where JS reports the id its cache kept from the backend | Memory: 2 MiB for 100k keys and 32 MiB for 3M, instead of a record, a key string and an id string a request |
| Connections of released proxies | A client keeps its pooled connections through a proxy until they idle out | `HttpClient::release_proxy` drops the pooled connections (and the cached client) of a proxy whose session was retired, as soon as that happens | A crawl that rotates through many proxy sessions would otherwise keep a connection pool per retired session until it idles out |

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

## Extras

APIs and options that Crawlee for JS does not have. Each one keeps JS's behavior unless it is used.

| Extra | crawlee-rs | Default, as in JS |
|---|---|---|
| Body size limit | `HttpCrawlerOptions::max_body_size`: a larger body fails the request without retries | No limit |
| Redirect limit | `RedirectingClient::with_max_redirects` | 10, failing with JS's `Too many redirects (10) while requesting …` |
| `send_request` timeout | `CrawlerOptions::send_request_timeout`, and `timeout` per call | 30 s, the request timeout of impit, JS's default client (`sendRequest` sets none of its own) |
| Redirect chain | `HttpContext::redirects()`: the URLs the request was redirected through | JS keeps only `loadedUrl` |
| Sessions without a pool | `use_session_pool(false)`: every attempt gets a session of its own (a new proxy, no shared cookies). Crawlee for JS 3 had this option; v4 removed it | A pool (`true`) |
| Concurrency shortcut | `fixed_concurrency(n)` sets `min_concurrency` and `max_concurrency` to `n` | Autoscaled |
| Skipped requests in the final statistics | `FinalStatistics::requests_skipped` counts the requests the crawler skipped (robots.txt, `trySkipRequest`). It is not saved in the statistics record, so it starts from 0 when a crawl resumes | JS does not count them |
| JSON Lines export | `export_data` also writes `.jsonl`, one item per line | `.json` and `.csv` |
| Enqueueing a list of URLs | `BasicContext::enqueue_urls(urls, &EnqueueLinksOptions)`: what `enqueue_links` does with the links of a page (same-hostname strategy, base URL from the request), for URLs the handler found itself | `add_requests_with_options`, as JS's `addRequests(urls, options)`, with the `all` strategy |
| Key-value shortcuts on the context | `get_value`, `set_value`, `get_value_from` and `set_value_in` on `BasicContext`: reads see the attempt's own writes, and writes are part of its transaction | JS writes through `getKeyValueStore()`, captured by its ambient transaction (see Transaction capture) |
| Custom events | `Event::Custom` carries an application's own events through the `EventManager` | Only the events of JS |

## Probable JS bugs

Here crawlee-rs differs on purpose because the JS behavior looks wrong. Each one should be reported
to Crawlee for JS; once it is fixed there, the two behave the same and the entry goes.

| Area | Crawlee for JS | Why it is probably a bug | crawlee-rs |
|---|---|---|---|
| `maxRequestsPerCrawl` | Can overshoot by the requests in flight (5042 of 5000 in the benchmark) | The option is a maximum. JS checks the count of handled requests before a request starts, without the ones still running | Never exceeded: running tasks are counted before another one starts. What is enqueued is capped as in JS |
| State saves on a migration or abort | The state is saved as the migration or abort starts (the Apify SDK's `persistState`), while the crawler waits for its running requests; only the statistics are saved again after them | A request that finished during the wait stays in progress in a saved request list, so a resurrected or migrated run crawls it again, with its item already stored. The other states are out of step with what was stored | The crawler waits for its running requests (at most 20 s), then emits `PersistState`, so every state (statistics, sessions, a request list, `use_state`, ...) is saved after them, all at once; the Apify SDK's exit and reboot wait for these saves |
| `previousState` of `statusMessageCallback` | `getOperationMode` copies the current state into `previousState` just before the callback gets it | `previousState` always equals `state`, so a callback cannot compare two status messages | `previous_state` is the state of the previous status message |
| Proxy credentials with a bad escape | `newProxyInfo` decodes the username and password with `decodeURIComponent`, which throws on a `%` not followed by two hex digits, or on escapes that are not UTF-8 | `new URL` accepted the proxy URL, but every request through it fails with a `URIError` | Decodes as `decodeURIComponent` does where that succeeds. Otherwise nothing fails: text whose escapes do not decode to UTF-8 (such as `%FF`) is kept as it is, and a `%` not followed by two hex digits stays a `%` |
| The `latin1` and `iso-8859-1` labels | iconv-lite decodes them as ISO-8859-1, so the bytes 0x80–0x9F become control characters | The WHATWG Encoding Standard, which browsers follow, maps these labels to windows-1252. A page labeled `latin1` with a `€` or `“` shows them in a browser, and a crawler should read what the browser shows | Labels are resolved with the WHATWG Encoding Standard (`encoding_rs`), as browsers do |
| Handled state of a cached batch add | A batch add served from the 1M-slot cache of keys and ids reports `wasAlreadyHandled: false`, also for a handled request | The cache does not keep the handled state, so it reports a guess as a fact | Every cached add reports the handled state it cached |
| `requestsFromUrl` given to `crawler.addRequests()` | Accepted, then dropped without a message: the source has no `url` | The requests of the list are silently not crawled | The crawler's `add_requests` takes requests only, so such a source cannot be passed; see `requestsFromUrl` above |
| A request the queue's backend rejects | `RequestQueue.addRequest` returns `processedRequests[0]` of the backend's answer, which is missing: a result without `requestId` or `wasAlreadyPresent` | The result reads as "added", so the caller never learns that the request is not in the queue | `RequestQueue::add_request` fails with `StorageError::InvalidArgument`, naming the request. Batched adds warn and skip it, as in JS |
| Connection and proxy errors that retire the session | A request error retires the session when its message contains `ECONNRESET`, `ECONNREFUSED`, `ERR_PROXY_CONNECTION_FAILED`, `ERR_TUNNEL_CONNECTION_FAILED` or `Proxy responded with` (`ROTATE_PROXY_ERRORS`) | These are the messages of Node's network stack and got-scraping. The default client, impit, words them otherwise (`Failed to connect to the server`, `Proxy rejected the CONNECT tunnel`), so with it no connection or proxy error retires the session | An error the HTTP client reports as a proxy error (`HttpClientError::Proxy`: the proxy failed, refused the tunnel, or could not be reached) retires the session, whatever its wording |
| Proxy URL schemes | `ProxyConfiguration` takes a URL of any scheme | A scheme the HTTP clients cannot use is accepted, and then every request through it fails | Only `http`, `https`, `socks4`, `socks4a`, `socks5` and `socks5h` are accepted; another scheme fails when the configuration is made |
| Quoted local parts of email addresses (`EMAIL_REGEX`) | The pattern is a string literal, so its `\x5d` is a `]` before the `RegExp` is built, and closes the character class of the quoted local part early | Addresses such as `"john..doe"@example.com`, valid by RFC 5321 and meant to be matched, never are (golden case `social/text-1/emails`) | The pattern as intended: the class runs up to `\x7f` |
| `parseHandlesFromHtml` parses the page in XML mode | cheerio's `xml` option: an unclosed `<br>` holds the rest of its parent as children, which `htmlToText` skips; tag and attribute names are case-sensitive; HTML entities such as `&nbsp;` are not decoded; text outside any element is not searched | Phone numbers after a `<br>` are lost, `<A HREF="mailto:…">` links are ignored, and `&nbsp;` ends up in the text (golden cases `social/handles-1`, `social/handles-2`, `social/handles-4`) | Parses the page as HTML, as browsers do |
| `+` after a positional pseudo-class (cheerio-select) | Before a `+` or `~` that follows a positional pseudo-class, the siblings of the elements it kept are added to them (`prepareContext`), so `li:first + li` matches every `li` that follows another `li` | `li:first + li` means the `li` right after the first `li`, as jQuery reads it; with `~` the added siblings change nothing, which is presumably what the widening is for (golden case `dom_traversal/pos-then-adjacent`) | Only the element right after each kept one |
| Plain browser names of impit | `new ImpitHttpClient({ browser: Browser.Chrome })`, as in the JS templates, passes impit the plain `chrome` or `firefox`, which impit resolves to an older version (Chrome 124 and Firefox 128, the oldest Firefox, in impit 0.14). The client's own comment calls the plain names "a fingerprint giveaway" and avoids them for session fingerprints | An older browser version is rarer in real traffic, so it stands out to anti-bot checks; the client avoids it in one place and not the other | `Browser::Chrome` and `Browser::Firefox` of `crawlee-impit` are the newest versions that sessions pick from (Chrome 142, Firefox 144). Every other name of impit is there too (`Chrome124`, `Ios18`, `OkHttp4`, …), and `Safari` and `OkHttp` resolve as in impit |

## API and design differences

| Area | Crawlee for JS | crawlee-rs | Why |
|---|---|---|---|
| Crawling context | Flat object; `extendContext` merges properties | Nested typed contexts (`HtmlContext` → `HttpContext` → `BasicContext` via `Deref`); handlers take the context by value | Rust cannot grow a struct at runtime |
| Error handlers | Receive the (partial) context of the failed attempt | Receive a fresh `BasicContext` for the same request and session, plus `Arc<anyhow::Error>`. It shares the attempt's `id()`, what the attempt's handlers stored with `set_unpersisted_state`, and the cleanups they registered with `register_deferred_cleanup`, which run after it | The failed attempt's context was consumed by the handler |
| HTML API | cheerio `$` (jQuery API); `querySelectorAll` / `querySelectorOne` return Cheerio objects | `Document` / `Selection` / `Element` facade over `scraper`, used through `with_html`; `query_selector_all` / `query_selector_one` hand the matches to a closure. Selectors are css-select's (`:contains()`, `:icontains()` and its aliases such as `:checked` or `:header`) with cheerio-select's positional pseudo-classes (`:first`, `:eq()`, `:even`, …), and `Selection` has cheerio's traversal (`find`, `filter`, `not`, `is`, `has`, `parent(s)`, `closest`, `children`, `siblings`, `next(All)`, `prev(All)`, `eq`), with its result order (golden file `dom_traversal`). Methods that take an optional selector take an `Option<&str>` | No jQuery in Rust; parsing runs off the async threads |
| `errorMessages` | `error.stack` | The error with its cause chain (`{error:#}`) | Rust errors have no JS stack traces |
| Error grouping in statistics | By error code, name, stack path and message placeholders | By first message line with digits masked | Same reason |
| Event loop load signal | Lateness of a Node timer | Lateness of a tokio timer task | There is no single event loop; a starved tokio runtime is the equivalent |
| Statistics key (extra) | `CRAWLEE_CRAWLER_STATISTICS_{id}` (`SDK_CRAWLER_STATISTICS_{id}` in Crawlee for JS 3) | The same by default; `Statistics::with_persist_state_key` saves them under another key and resumes from it; a record saved by Crawlee for JS 3 (`requestsFinished`, a numeric `statsId`) is restored too, where Crawlee for JS 4 discards it | A scraper ported from Crawlee for JS 3 can keep its key, and its statistics, with a single write |
| State save interval (extra) | State is saved on `persistState` events only (every 60 s by default) | The same by default; `RecoverableState::persist_every` and `RequestListOptions::persist_state_interval` also save every interval, when the state changed | A request list saved every few seconds crawls fewer requests again after a crash, and costs nothing while nothing changes |
| SIGINT | `process.once('SIGINT')` during a run; outside one, Node's default | The first Ctrl+C during a run pauses and ends it; a second one, or one when no crawler runs, exits the process with status 130 | tokio's handler replaces the default one for the rest of the process, so the default is emulated |
| `statusMessageCallback` | Gets the crawler and the statistics state | Gets the message and statistics snapshots (for `previous_state`, see Probable JS bugs) | No typed crawler handle in a callback shared by every pipeline |
| Transaction capture | Ambient (`AsyncLocalStorage`) | Only writes made through the context | No ambient context in Rust; explicit is clearer |
| Request queue order numbers | `±Date.now()` | A process-wide counter | Same order, deterministic |
| `KeyValueStore.getValue` | One method returning an object, a string or a `Buffer` by content type | `get_record_value` returns that as a `RecordValue` enum; `get_value::<T>` deserializes `T` by the content type (JSON parsed, text as a string, other records from their bytes; a record without a content type as JSON if it parses) | Rust has no union return type |
| `Dataset.exportTo` | Opens the target store from the `toKVS` option | `Dataset::export_to_json` / `export_to_csv` take the target `KeyValueStore` as an argument; the static forms (`crawlee::dataset::export_to_json`) open it from `to_key_value_store`, as JS does | A `Dataset` handle holds no `Services` to open another storage with |
| `requestsFromUrl` | Downloaded with the `httpClient` option of the queue or `RequestList`, `fetch` by default; `crawler.addRequests()` takes such sources (see Probable JS bugs) | Downloaded with a `UrlListFetcher`: the queue's (crawlers set one on their default queue) or the `url_list_fetcher` of a `RequestList` (such as `HttpUrlListFetcher`); without one, they fail. The crawler's `add_requests` takes requests only | crawlee-core has no HTTP client |
| `RequestList` | `RequestList.open(nameOrOptions, sources, options)`; `proxyConfiguration`; `keepDuplicateUrls` leaves sources with a `uniqueKey` property alone; `requestList` with the deprecated `requestQueue` makes a tandem of them | `open(services, name, sources)` and `open_with_options(services, options)`; a `proxy_url` closure; a request counts as having a unique key set when it differs from the one its URL gives; a list and a `request_manager` are combined by the caller, with `to_tandem` | Storages are opened through explicit `Services`; proxies live in crawlee-basic; a `Request` always has a unique key; there is no `request_queue` option |
| `transformRequestFunction` | Gets request options and returns them, `'unchanged'`, or a falsy value or `'skip'`; the `Request`, and its unique key, are built after it | `transform` gets the built `Request` and returns `Option<Request>`. A unique key the transform leaves as it was, and that was computed from the URL, is computed again from the request it returns; `Request::recompute_unique_key` stands in for setting `keepUrlFragment` or `useExtendedUniqueKey` | A `Request` always has a unique key (see `RequestList`), so there is no options object without one |
| An empty `include` list | `include: []` fails the options validation | `include` is a `Vec`, and an empty one means no include filter, as when it is not set | A `Vec` has no unset state apart from empty, so the two cannot be told apart |
| Pausing for a migration | Every request queue stops fetching on `MIGRATING` of the global event manager | Queues opened through `Services` (or given `with_events`) stop on `Event::Migrating` of its event manager | No ambient event manager |
| `Dataset.forEach` / `values` | Async iterables (and promises of arrays) | Methods taking async closures, and `Vec`s | No async iterators in stable Rust without extra dependencies |
| `RecoverableState` codecs and `stateExtension` | `serialize` / `deserialize` conversions (functions or Standard Schemas) passed as options; `contentType` makes `deserialize` read a stream of the record | The state type implements `PersistedState`: `to_record` / `restore`, or `content_type` with `to_bytes` / `restore_bytes`, which get the whole record. The statistics' custom fields are a serde type (`Statistics::with_state_extension`), whose `Deserialize` validates them | Rust converts with traits and serde rather than option callbacks |
| `Router.use()` | Middlewares get the context and change it in place | `Router::use_middleware` gets the context by value and hands it on (`Ok(ctx)`) | Handlers own their context in Rust |
| OpenTelemetry (`@crawlee/otel`) | `CrawleeInstrumentation` patches the crawler's methods to open OpenTelemetry spans and forwards the logger's records; `customInstrumentation` wraps more methods | The crawler opens `tracing` spans with the same names and attributes (`otel.kind`, `otel.status_code` and `otel.status_message` for `tracing-opentelemetry`); the logs are `tracing` events. The application exports both with `tracing-opentelemetry` and `opentelemetry-appender-tracing`; there is nothing to register and no `customInstrumentation` (instrument your own code with `tracing`) | Rust has no method patching; `tracing` is how Rust libraries are instrumented |
| `transactionalStorage: false` | The request's writes are applied as they are made | They are applied when the attempt ends, whatever its outcome, so a failed attempt keeps them as in JS; a write that fails fails the request then, rather than at the call | The context's write methods (`push_data`, `set_value`) are synchronous and journal the write; applying it on the spot would need them async |
| `deferred` request queue policy | An add reports a request as already present (and handled) from the transaction's buffer, the queue's caches or a probe of the backend; `maxRequestsPerCrawl` limits the adds when they are made | Already present only when the same transaction holds it, with the id its unique key gives; the `max_requests_per_crawl` budget left at the call limits the adds when they are committed, and the requests over it are reported then | `RequestManager` has no lookup by unique key |
| Validating `userData` (schema routes) | A Standard Schema per route; the parsed (coerced) value replaces `userData` | A typed route (`add_typed_handler`) checks that `user_data` deserializes into its type; the data is kept as it is | Rust validates with serde types rather than schemas |
| Error snapshots (`saveErrorSnapshots`) | Named after a SHA-1 of the error's stack trace | Named after a SHA-256 of the error with its causes and its backtrace when one was captured (`RUST_BACKTRACE` or `RUST_LIB_BACKTRACE`), else of the error alone: then one message thrown from two places gives one key. The URLs are `firstErrorHtmlUrl` of the saved error groups, and in `FinalStatistics::error_snapshots` and `retry_error_snapshots`. HTML pages only: screenshots come with browser crawlers | Rust captures backtraces only when asked to |
| `parseSitemap` / `discoverValidSitemaps` | Async generators; `discoverValidSitemaps` takes an `AbortSignal`, and throws on a URL that does not parse once iterated | Streams: dropping one stops it, which is what the signal does. `discover_valid_sitemaps` returns the error of a URL that does not parse right away | No async generators in Rust; a dropped future is cancelled |
| Default HTTP client | `impit` (browser impersonation) | reqwest (rustls, h2); impit through `integrations/crawlee-impit` | impit needs patched dependencies, which cannot be forced on every user |
| `createSessionFunction` | Also recreates the sessions restored from the saved pool, from their record | Makes new sessions only; restored sessions are rebuilt from their record (their proxy through `ProxySource::restored_proxy_info`) | A Rust `Session` is not built from an options bag holding its whole saved state |
| Navigation hooks | Async; may return a partial object whose properties are merged into the crawling context | Async; take the context by value and hand it on (`BasicContext`, or `PostNavigationContext` whose `response` can be replaced); they cannot add members | Rust cannot grow a struct at runtime (see Crawling context) |
| `skipNavigation` | The response members of the context are getters that throw `NavigationSkippedError` | Infallible response members (`status()`, `text()`, …) panic with that error's message, which the crawler turns back into the error; fallible ones (`json()`, `with_html()`, `enqueue_links()`, …) return it. Either way the request fails without retries | Rust has no throwing getters, and making every response member fallible would change every handler |
| `maxNewRequests` of `addRequestsBatched` | Without `waitForAllRequestsToBeAdded`, the batches after the first are added in the background and the requests over the budget are left in the source, unread; `requestsOverLimit` is reported only when it waits | `max_new_requests` always waits for every batch and reports `requests_over_limit` | The requests come in a `Vec`, not an async iterable, so finding the leftovers cannot block; JS stopped draining because a producer might never end |
| Error groups in saved statistics | `errors` / `retryErrors` hold the nested `ErrorTracker` tree | A flat map of groups to the leaves of that tree, `{ count, firstErrorHtmlUrl }`; the plain counts of earlier versions are read too | Follows from the error grouping above; JS rebuilds its trackers from scratch on restore anyway |
| Where the configuration comes from | `new Configuration()` always reads the `CRAWLEE_*` variables and `crawlee.json` | `Configuration::from_env()` does, and so do `Services::new` and `Services::global`; `Configuration::default()` and `Services::in_memory()` hold the built-in defaults only | `Default` is the plain defaults in Rust, which code and tests extend with `..Configuration::default()`; tests on in-memory storage stay independent of the environment |
| `CRAWLEE_LOG_LEVEL` | `new Configuration()` sets the level of the global logger | `Configuration::log_level` holds it, and `log_level_filter()` turns it into a `tracing` level, which the application's subscriber filters by (the templates do, unless `RUST_LOG` is set) | crawlee-rs logs through `tracing`; the application installs the subscriber, and a library cannot change its level |
| `KeyValueStore.setValue` | Infers the content type: a `Buffer` or stream is `application/octet-stream`, a string `text/plain`, anything else JSON; `null` deletes the record; a `contentType` option stores the value as it is | `set_value` infers it the same way for strings, `None` / `()` (which delete the record) and other values. Bytes (`Vec<u8>`, `&[u8]`) serialize as a JSON array of numbers: store them with `set_bytes(key, bytes, content_type)`, which is also the `contentType` option; `set_text` stores any string as text | serde's `Serialize` cannot tell a byte buffer from a sequence of numbers |
| `json` of the HTTP crawling context | A getter: the parsed body when the content type is exactly `application/json`, else `null` | `json::<T>()`: `None` unless the content type is `application/json`, as in JS; otherwise the body deserialized into `T`, an error when it does not fit | Typed deserialization with serde; there is no untyped tree to hold |
| Static `Dataset` and `KeyValueStore` methods | `Dataset.open()`, `pushData()`, `getData()`, `exportToJSON()`, `exportToCSV()`; `KeyValueStore.open()`, `getValue()`, `getRecord()`, `recordExists()`, `getAutoSavedValue()`, `setValue()`, on the global service locator | Free functions of the same names in `crawlee::dataset` and `crawlee::key_value_store`, on `Services::global()`. `get_value` returns `None` for a missing record instead of taking a default (`.unwrap_or(default)`) | A Rust type cannot have an associated function and a method of the same name, so they live in modules; `Option` stands in for the default |
| `RequestManager` readiness (extra) | `checkReadiness()` is the only readiness method of `IRequestManager`; `RequestManagerTandem` takes the manager or a factory that opens it on first use | `check_readiness` is the one a manager must implement, and `RequestManagerTandem::with_manager_factory` opens the manager on first use. `is_empty` and `is_finished` are also provided, derived from `check_readiness` (a manager may answer them more cheaply) | Shorthands for the two questions callers ask most |
| Logging | `@apify/log` through a `CrawleeLogger`: printed to the console by default, each line prefixed with its component (`BasicCrawler`, `HttpCrawler`, …); `context.log` in handlers | `tracing` events with the same messages and levels (the router's `Page opened.` debug line included). Nothing is printed unless the application installs a subscriber, as the templates do with `tracing_subscriber::fmt`. The component is in the span instead of a prefix (`crawlee.crawler.run` with `crawlee.crawler.type`, then the request's span), and handlers log with `tracing::info!` and the like, which the request's span already covers, rather than `ctx.log` | Rust libraries log through a facade and leave the output to the application; a library that installed a global subscriber would clash with the application's |
| Default request headers (reqwest transport) | `ImpitHttpClient` sends the headers of the browser it impersonates, `sec-ch-ua` client hints included, picked from the session's fingerprint | The default reqwest transport sends a fixed Chrome `User-Agent`, `Accept` and `Accept-Language`, without client hints, and ignores the session's fingerprint; it decodes gzip, Brotli, zstd and deflate, as impit does. `crawlee-impit` sends the browser's headers and picks the browser from the session's fingerprint, as JS does | The TLS and HTTP/2 fingerprints of rustls and hyper are not Chrome's (see Default HTTP client). Client hints over them would only make the mismatch easier to spot; impersonation is what `crawlee-impit` is for |
| Blocking and status-code options | `blockedStatusCodes`, `retryOnBlocked`, `additionalHttpErrorStatusCodes` and `ignoreHttpErrorStatusCodes` are declared on `BasicCrawlerOptions`, where `BasicCrawler` does not use them | They are fields of `HttpCrawlerOptions`, for `HttpCrawler`, `HtmlCrawler` and `FileDownload` | `BasicCrawler` fetches nothing, so the options mean something only on the crawlers that do |
| Browser crawlers and their options | `PlaywrightCrawler`, `PuppeteerCrawler` and the browser pool, configured with `headless`, `xvfb`, `chromeExecutablePath`, `launchContext` and so on | None yet, so none of their options | Not ported yet: out of scope until browser crawlers exist |
| got-scraping client and CLI | `@crawlee/got-scraping-client` (`GotScrapingHttpClient`); `@crawlee/cli` creates projects from the templates (`npx crawlee create`) and runs them (`crawlee run`) | No got-scraping client; the HTTP clients are reqwest and impit. Projects are created with `cargo generate` from `templates/` and run with `cargo run` | got-scraping is a Node library; cargo already creates and runs projects |
| Templates | `getting-started-ts` uses `PlaywrightCrawler`; each template has a `-js` and a `-ts` variant; they fetch with `ImpitHttpClient` | `getting-started` uses `HtmlCrawler`; one variant per template, plus `json-api`, which JS lacks; they fetch with the reqwest transport. As in JS, the results go to the default dataset, and each template has a `README.md`, a `Dockerfile` and a `.dockerignore` | No browser crawlers yet; one language; impit's patched dependencies would be forced on every new project |
| `sendRequest` responses | A fetch `Response`, whose body the caller reads or streams | `send_request` returns the whole body (`HttpResponse`, within `max_body_size`); `HttpClient::send_request_streaming` returns a `StreamingResponse` whose body streams, under one deadline with its headers, as JS's signal also covers the body | Most handlers read the whole body, and a Rust struct has no lazy body getters; the streaming form covers the rest |
| Event manager | An abstract `EventManager`, with `LocalEventManager` and the Apify SDK's platform event manager as subclasses; the latter clears the protected `persistState` interval on a migration | One concrete `EventManager` (`EventManager::new`) that the platform layer feeds; `stop_periodic_persist_state` is public for that | Rust has no subclassing or protected members across crates |
| Input files of the file-system storage | The Apify SDK subclasses the file-system backend to read `INPUT` files | `FileSystemStorageBackend::with_input_keys` names the records read from such files and kept on purge | Rust has no subclassing; the SDK sets the keys instead |

## Behavior differences not yet covered by golden cases

- **Parsing malformed HTML (DOM queries).**
  - `with_html` parses with html5ever, which follows the HTML5 spec like browsers and parse5.
    `CheerioCrawler` parses with htmlparser2, which does not follow the spec. Their trees differ
    on malformed markup, and `<template>` contents are not part of the scraper DOM.
  - Streaming link extraction does match htmlparser2 on every golden case. That includes
    `<noscript>` links, which are re-scanned for this reason.
- **Case-insensitive JavaScript patterns** (`social`). They are compiled with Unicode case
  folding, so `[a-z]` also matches the Kelvin sign `K` (U+212A) and the long `ſ` (U+017F), which
  JavaScript's `i` flag without `u` does not fold to ASCII letters. `\w`, `\d`, `\s` and `.`
  keep their JavaScript meaning.
- **XML responses.** A content type that contains `xml` (XHTML included) is parsed as XML, as
  `CheerioCrawler` does with `xmlMode`, by xml5ever. It resolves namespace prefixes, so
  `<dc:creator>` matches the selector `creator`, where cheerio matches it as `dc\:creator`.
- **JSON.**
  - Integers beyond 2^53 are kept exact; JS rounds them.
  - Lone UTF-16 surrogates in `\u` escapes are rejected by serde_json.
  - Object keys keep insertion order (`preserve_order`). JS moves integer-like keys first.
- **Stored requests with values of other types.** As in JS, a stored request may hold `null`s or
  numbers in `errorMessages` and non-string header values. crawlee-rs keeps the strings, prints
  numbers and booleans as text and drops the rest, so a request it writes back has no `null`s
  there; JS keeps them. A `userData.__crawlee` field of another type is kept as it was and
  otherwise ignored.
- **Public Suffix List version.** Domains are computed with the `psl` crate's built-in list and
  `tldts`'s default ICANN-only mode is emulated. The two list snapshots can differ for newly added
  suffixes.

## Differences to fix

These are neither forced by Rust nor JS bugs, so crawlee-rs should behave as JS does.

_None._
