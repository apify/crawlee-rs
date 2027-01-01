//! Shared utilities for crawlee-rs.
//!
//! Everything here is a pure function or a small value type, and most of it has a counterpart in
//! `@crawlee/utils` or `@apify/utilities` whose behavior it reproduces.

mod date;
pub mod entities;
pub mod http;
pub mod js;
pub mod links;
pub mod minimatch;
pub mod patterns;
pub mod robots;
pub mod sitemap;
pub mod social;
pub mod url;

pub use crate::links::{DEFAULT_LINK_SELECTOR, extract_charset_from_html_bytes, extract_links};
pub use crate::patterns::{UrlFilter, UrlPattern};
pub use crate::robots::RobotsTxt;
pub use crate::sitemap::{SitemapItem, SitemapUrl};
pub use crate::url::{
    EnqueueStrategy, UNSUPPORTED_SCHEME_MESSAGE, encode_uri_component, filter_url, is_allowed_url_scheme,
    matches_enqueue_strategy, normalize_url, registrable_domain,
};
