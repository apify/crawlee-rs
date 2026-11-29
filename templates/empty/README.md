# Crawlee for Rust empty project

This template is a `BasicCrawler` skeleton. `BasicCrawler` fetches nothing by itself, so the handler fetches each page with `send_request`, which uses the request's session (its cookies and proxy), and saves the status code to the default dataset in `storage/datasets/default`. Switch to `HtmlCrawler` or `HttpCrawler` to have pages fetched and parsed for you.

Run it with `cargo run`. Set `START_URL` to crawl another site.

You can find more examples and documentation at the following links:

- [crawlee-rs](https://github.com/apify/crawlee-rs) for the crates, their documentation and more examples
- [Crawlee for JS documentation](https://crawlee.dev/js/docs/quick-start), for the concepts the two share
