# Getting started with Crawlee for Rust

This example uses `HtmlCrawler` to recursively crawl https://crawlee.dev. It logs the title of every page, follows the links that stay on the same hostname, and saves each title to the default dataset in `storage/datasets/default`.

Crawlee for JS uses `PlaywrightCrawler` for this example. crawlee-rs has no browser crawlers yet, so this one fetches the pages over HTTP and parses the HTML.

Run it with `cargo run`. Set `RUST_LOG=debug` for more detail, or `START_URL` to crawl another site.

You can find more examples and documentation at the following links:

- [crawlee-rs](https://github.com/apify/crawlee-rs) for the crates, their documentation and more examples
- [Crawlee for JS documentation](https://crawlee.dev/js/docs/quick-start), for the concepts the two share
