# Crawlee for Rust + HtmlCrawler project

This template is a boilerplate for developing with `HtmlCrawler`, the counterpart of `CheerioCrawler` in Crawlee for JS. The start page enqueues the pages of its site as `detail` pages, and the title of each detail page is saved to the default dataset in `storage/datasets/default`. The handlers are in `src/routes.rs`.

Run it with `cargo run`. Set `START_URL` to crawl another site.

You can find more examples and documentation at the following links:

- [crawlee-rs](https://github.com/apify/crawlee-rs) for the crates, their documentation and more examples
- [Crawlee for JS documentation](https://crawlee.dev/js/docs/quick-start), for the concepts the two share
