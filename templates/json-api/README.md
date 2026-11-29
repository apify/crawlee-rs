# Crawlee for Rust + HttpCrawler on a JSON API

This template fetches the top stories of the Hacker News API with `HttpCrawler`. Each story is fetched as its own request, labeled `ITEM`, and deserialized straight into a `serde` struct with `ctx.json()`. The stories are saved to the default dataset in `storage/datasets/default`.

Crawlee for JS has no template like this one.

Run it with `cargo run`. Set `MAX_STORIES` to change how many stories are fetched.

You can find more examples and documentation at the following links:

- [crawlee-rs](https://github.com/apify/crawlee-rs) for the crates, their documentation and more examples
- [Crawlee for JS documentation](https://crawlee.dev/js/docs/quick-start), for the concepts the two share
