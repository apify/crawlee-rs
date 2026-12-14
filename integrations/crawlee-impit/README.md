# crawlee-impit

An HTTP transport for crawlee-rs backed by [impit](https://github.com/apify/impit). It sends
requests with the TLS and HTTP/2 fingerprints of real browsers (Chrome, Firefox or Safari), which
many anti-bot systems check. impit is also the default HTTP client of Crawlee for JS.

```rust
use std::sync::Arc;

use crawlee::http_client::{HttpClient, RedirectingClient};
use crawlee::{HtmlContext, HtmlCrawler};
use crawlee_impit::ImpitTransport;

let client: Arc<dyn HttpClient> = Arc::new(RedirectingClient::new(ImpitTransport::new()));
let crawler = HtmlCrawler::builder()
    .http_client(client)
    .request_handler(|ctx: HtmlContext| async move { Ok(()) })
    .build()?;
```

Each session impersonates the browser of its fingerprint (Chrome or Firefox, in a version picked
once per session; Edge and Safari fingerprints get Chrome), as `ImpitHttpClient` does in Crawlee
for JS. `ImpitTransport::with_browser(Browser::Firefox)` impersonates one browser for every
request instead.

The options of impit's client in `ImpitHttpClient` are builder methods: `with_http3()` (with the
`http3` feature, see below), `with_ignore_tls_errors(true)`, `with_headers([...])` (sent with every request, under the
request's own headers), `with_local_address("…")` and `with_vanilla_fallback(…)`.

`ImpitTransport` only does single request/response exchanges. `RedirectingClient` handles
redirects, cookies, sessions and timeouts, as it does for the default reqwest transport. The
impit clients of the 256 most recently used combinations of proxy, TLS mode and browser are kept,
so connections are reused.

## Why it is not part of the main workspace

impit only builds with patched `rustls`, `h2`, `tower-http` and `hyper-util` (Apify forks) and
`reqwest`. Cargo applies `[patch]` sections only in the workspace that
declares them. Adding the patches to the main workspace would force every crawlee-rs user onto
the forks, so this crate is its own workspace, and so is every project that uses it.

## Using it in your project

The crate is not published yet, so depend on it by git. Your project needs three things, and a
fourth for HTTP/3.

1. The dependency, in `Cargo.toml`:

   ```toml
   [dependencies]
   crawlee = { git = "https://github.com/apify/crawlee-rs" }
   crawlee-impit = { git = "https://github.com/apify/crawlee-rs" }
   ```

2. The patches, also in `Cargo.toml`, at the same revisions as in this crate's
   [`Cargo.toml`](Cargo.toml):

   ```toml
   [patch.crates-io]
   h2 = { git = "https://github.com/apify/h2", rev = "7d1c54a5e3f9c5c6ae31ce534d75a6d7cd82e22f" }
   rustls = { git = "https://github.com/apify/rustls", rev = "800ae48131094ddcaf9469d0ba773130b65ece63" }
   tower-http = { git = "https://github.com/apify/tower-http", rev = "4d96dbd81f86559c38cf76b8ce671089544a26e3" }
   hyper-util = { git = "https://github.com/apify/hyper-util", rev = "401e6fb99bb6bd4956a0fafca39f4b7b37be8a0a" }
   reqwest = { git = "https://github.com/seanmonstar/reqwest", rev = "2230ed3945fb2908692b88dad1dcd06db9fb2ca6" }
   ```

3. Versions that match the forks. The `h2` fork is version 0.4.13, and newer `hyper` releases
   require a newer `h2`. Cargo then resolves `h2` from crates.io and warns that the patch is
   unused. Pin the versions this crate is tested with (see [`Cargo.lock`](Cargo.lock)):

   ```sh
   cargo update -p hyper --precise 1.9.0
   cargo update -p h2 --precise 0.4.13
   ```

   Then check that `cargo tree -i h2` shows `h2 v0.4.13 (https://github.com/apify/h2...)`.

4. For HTTP/3 only: the `http3` feature, and the cfg flag that reqwest's HTTP/3 support needs, in
   `.cargo/config.toml`:

   ```toml
   [dependencies]
   crawlee-impit = { git = "https://github.com/apify/crawlee-rs", features = ["http3"] }
   ```

   ```toml
   [build]
   rustflags = ["--cfg", "reqwest_unstable"]
   ```

   The feature is off by default, as in impit: with it, every client sets up a QUIC endpoint (a
   UDP socket and a receive buffer of at least 2 MB), even when HTTP/3 is never used.

## Tests

```sh
cd integrations/crawlee-impit
cargo test
```

`tests/client_hello.rs` checks the impersonation on the wire. It captures the TLS ClientHello each
transport sends to a local listener, then checks for the browser markers:
- Chrome: a GREASE cipher suite, ALPS and ECH.
- Firefox: delegated credentials and a record size limit, without GREASE.
- Plain reqwest: none of these markers.

The test runs locally because a remote fingerprint echo service only sees whatever proxy sits in
between.

`cargo run --example fingerprint` prints the JA4 and HTTP/2 fingerprints reported by
https://tls.peet.ws, for a check against the real thing.
