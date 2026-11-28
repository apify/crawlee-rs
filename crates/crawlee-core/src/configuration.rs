//! [`Configuration`]: global settings, with the environment variables and defaults of Crawlee for JS.
//!
//! Values are resolved in this order: values set in code, then `CRAWLEE_*` environment
//! variables, then `./crawlee.json` (camelCase keys, like in JS), then the defaults.

use std::path::PathBuf;
use std::time::Duration;

use serde_json::{Map, Value};

/// Global settings.
///
/// [`Default`] holds the built-in defaults only. [`Configuration::from_env`] reads the `CRAWLEE_*`
/// variables and `crawlee.json` over them, as `new Configuration()` does in JS; it is what
/// [`Services::new`](crate::Services::new) and [`Services::global`](crate::Services::global) use.
#[derive(Clone, Debug, PartialEq)]
pub struct Configuration {
    /// `CRAWLEE_STORAGE_DIR`, default `./storage`.
    pub storage_dir: PathBuf,
    /// `CRAWLEE_PERSIST_STORAGE`, default `true`: store data on disk (otherwise in memory).
    pub persist_storage: bool,
    /// `CRAWLEE_PURGE_ON_START`, default `true`: empty the default (and aliased) storages when a
    /// crawler starts.
    pub purge_on_start: bool,
    /// `CRAWLEE_PERSIST_STATE_INTERVAL_MILLIS`, default 60 s.
    pub persist_state_interval: Duration,
    /// Interval of `SystemInfo` events, default 1 s.
    pub system_info_interval: Duration,
    /// `CRAWLEE_AVAILABLE_MEMORY_RATIO`, default 0.25: share of the system memory the crawler may use.
    pub available_memory_ratio: f64,
    /// `CRAWLEE_MEMORY_MBYTES`: fixed memory limit in MiB; overrides `available_memory_ratio`.
    pub memory_mbytes: Option<u64>,
    /// CPU usage ratio above which the CPU counts as overloaded, default 0.95.
    pub max_used_cpu_ratio: f64,
    /// `CRAWLEE_CONTAINERIZED`: whether to read limits from cgroups (auto-detected when unset).
    pub containerized: Option<bool>,
    /// `CRAWLEE_INTERNAL_TIMEOUT` (milliseconds): the timeout of a crawler's own operations
    /// (`internalTimeoutMillis`). When unset, crawlers use twice their request handler timeout,
    /// but at least 5 minutes.
    pub internal_timeout: Option<Duration>,
}

impl Default for Configuration {
    fn default() -> Self {
        Configuration {
            storage_dir: PathBuf::from("./storage"),
            persist_storage: true,
            purge_on_start: true,
            persist_state_interval: Duration::from_millis(60_000),
            system_info_interval: Duration::from_millis(1_000),
            available_memory_ratio: 0.25,
            memory_mbytes: None,
            max_used_cpu_ratio: 0.95,
            containerized: None,
            internal_timeout: None,
        }
    }
}

/// `'0'` and `'false'` (any case) are false; any other non-empty value is true, as in JS.
fn parse_bool(value: &str) -> bool {
    !matches!(value.trim().to_ascii_lowercase().as_str(), "0" | "false")
}

/// A finite number, as `Number()` reads it in JS (`"6e4"`, `" 512 "`).
fn parse_number(text: &str) -> Option<f64> {
    text.trim().parse::<f64>().ok().filter(|n| n.is_finite())
}

/// A whole, non-negative count (of milliseconds or MiB), rounded.
fn whole(n: f64) -> Option<u64> {
    (n >= 0.0).then(|| n.round() as u64)
}

/// A boolean, or a string coerced as JS's `coerceBoolean` does.
fn bool_value(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(b) => Some(*b),
        Value::String(s) => Some(parse_bool(s)),
        _ => None,
    }
}

/// A number, or a string coerced as JS's `coerceNumber` does.
fn number_value(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => parse_number(s),
        _ => None,
    }
}

fn millis_value(value: &Value) -> Option<Duration> {
    number_value(value).and_then(whole).map(Duration::from_millis)
}

impl Configuration {
    /// Defaults overridden by `./crawlee.json` and then by the environment.
    pub fn from_env() -> Self {
        Self::from_sources(|name| std::env::var(name).ok(), std::fs::read_to_string("crawlee.json").ok())
    }

    /// Defaults overridden by `file` (the text of a `crawlee.json`) and then by the variables
    /// `env` returns. An SDK that adds its own aliases of the `CRAWLEE_*` variables resolves
    /// them in `env`.
    ///
    /// Values are coerced as in JS: `"false"` and `"0"` are false, and numbers may be written as
    /// strings or with a fraction or an exponent. Where JS throws on an invalid value, it is
    /// skipped with a warning here, and the other values still apply.
    pub fn from_sources(env: impl Fn(&str) -> Option<String>, file: Option<String>) -> Self {
        let mut config = Configuration::default();

        if let Some(text) = file {
            // Some Windows tools write a leading UTF-8 byte order mark, which JSON does not allow.
            match serde_json::from_str::<Map<String, Value>>(text.strip_prefix('\u{feff}').unwrap_or(&text)) {
                Ok(file) => config.apply_file(&file),
                Err(err) => tracing::warn!("Ignoring crawlee.json, which is not a JSON object: {err}"),
            }
        }

        // Empty environment variables count as unset.
        let var = |name: &str| env(name).filter(|value| !value.trim().is_empty());
        let number = |name: &str, whole_only: bool| {
            let value = var(name)?;
            let number = parse_number(&value).filter(|n| !whole_only || *n >= 0.0);
            if number.is_none() {
                tracing::warn!("Ignoring the invalid value of {name}: {value:?}");
            }
            number
        };
        if let Some(v) = var("CRAWLEE_STORAGE_DIR") {
            config.storage_dir = PathBuf::from(v);
        }
        if let Some(v) = var("CRAWLEE_PERSIST_STORAGE") {
            config.persist_storage = parse_bool(&v);
        }
        if let Some(v) = var("CRAWLEE_PURGE_ON_START") {
            config.purge_on_start = parse_bool(&v);
        }
        if let Some(v) = number("CRAWLEE_PERSIST_STATE_INTERVAL_MILLIS", true).and_then(whole) {
            config.persist_state_interval = Duration::from_millis(v);
        }
        if let Some(v) = number("CRAWLEE_AVAILABLE_MEMORY_RATIO", false) {
            config.available_memory_ratio = v;
        }
        // 0 means "not set", as in JS.
        if let Some(v) = number("CRAWLEE_MEMORY_MBYTES", true).and_then(whole) {
            config.memory_mbytes = (v > 0).then_some(v);
        }
        if let Some(v) = var("CRAWLEE_CONTAINERIZED") {
            config.containerized = Some(parse_bool(&v));
        }
        if let Some(v) = number("CRAWLEE_INTERNAL_TIMEOUT", true).and_then(whole) {
            config.internal_timeout = Some(Duration::from_millis(v));
        }
        config
    }

    /// Applies the settings of a `crawlee.json` (camelCase keys, as in JS) one by one, so that an
    /// invalid value does not drop the others.
    fn apply_file(&mut self, file: &Map<String, Value>) {
        for (key, value) in file {
            if value.is_null() {
                continue;
            }
            let applied = match key.as_str() {
                "storageDir" => value.as_str().map(|v| self.storage_dir = PathBuf::from(v)),
                "persistStorage" => bool_value(value).map(|v| self.persist_storage = v),
                "purgeOnStart" => bool_value(value).map(|v| self.purge_on_start = v),
                "persistStateIntervalMillis" => millis_value(value).map(|v| self.persist_state_interval = v),
                "systemInfoIntervalMillis" => millis_value(value).map(|v| self.system_info_interval = v),
                "availableMemoryRatio" => number_value(value).map(|v| self.available_memory_ratio = v),
                // 0 means "not set", as in JS.
                "memoryMbytes" => {
                    number_value(value).and_then(whole).map(|v| self.memory_mbytes = (v > 0).then_some(v))
                }
                "maxUsedCpuRatio" => number_value(value).map(|v| self.max_used_cpu_ratio = v),
                "containerized" => bool_value(value).map(|v| self.containerized = Some(v)),
                "internalTimeoutMillis" => millis_value(value).map(|v| self.internal_timeout = Some(v)),
                // Settings crawlee-rs does not read, such as the browser options of JS.
                _ => Some(()),
            };
            if applied.is_none() {
                tracing::warn!("Ignoring the invalid value of {key} in crawlee.json: {value}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn precedence_env_over_file_over_defaults() {
        let file = r#"{ "storageDir": "/from/file", "purgeOnStart": false, "memoryMbytes": 512 }"#;
        let env = |name: &str| match name {
            "CRAWLEE_STORAGE_DIR" => Some("/from/env".to_owned()),
            "CRAWLEE_PERSIST_STORAGE" => Some("FALSE".to_owned()),
            "CRAWLEE_MEMORY_MBYTES" => Some(String::new()),
            _ => None,
        };
        let config = Configuration::from_sources(env, Some(file.to_owned()));
        assert_eq!(config.storage_dir, PathBuf::from("/from/env"));
        assert!(!config.persist_storage);
        assert!(!config.purge_on_start, "from crawlee.json");
        assert_eq!(config.memory_mbytes, Some(512), "empty env var is ignored");
        assert_eq!(config.available_memory_ratio, 0.25);
        assert_eq!(config.internal_timeout, None);
    }

    #[test]
    fn a_crawlee_json_with_a_utf8_bom_is_read() {
        let file = "\u{feff}{ \"storageDir\": \"/from/file\" }";
        let config = Configuration::from_sources(|_| None, Some(file.to_owned()));
        assert_eq!(config.storage_dir, PathBuf::from("/from/file"));
    }

    #[test]
    fn crawlee_json_values_are_coerced_as_in_js() {
        // JS coerces strings to booleans and numbers, and takes any number for a number.
        let file = r#"{
            "purgeOnStart": "false",
            "persistStorage": "0",
            "memoryMbytes": 1024.0,
            "persistStateIntervalMillis": 6e4,
            "availableMemoryRatio": "0.5",
            "internalTimeoutMillis": "1500"
        }"#;
        let config = Configuration::from_sources(|_| None, Some(file.to_owned()));
        assert!(!config.purge_on_start);
        assert!(!config.persist_storage);
        assert_eq!(config.memory_mbytes, Some(1024));
        assert_eq!(config.persist_state_interval, Duration::from_millis(60_000));
        assert_eq!(config.available_memory_ratio, 0.5);
        assert_eq!(config.internal_timeout, Some(Duration::from_millis(1500)));
    }

    #[test]
    fn an_invalid_crawlee_json_value_does_not_drop_the_others() {
        let file = r#"{ "storageDir": "/from/file", "maxUsedCpuRatio": "high", "containerized": [] }"#;
        let config = Configuration::from_sources(|_| None, Some(file.to_owned()));
        assert_eq!(config.storage_dir, PathBuf::from("/from/file"));
        assert_eq!(config.max_used_cpu_ratio, 0.95, "the invalid value is skipped");
        assert_eq!(config.containerized, None);
    }

    #[test]
    fn environment_numbers_are_parsed_as_in_js() {
        let env = |name: &str| match name {
            "CRAWLEE_PERSIST_STATE_INTERVAL_MILLIS" => Some("9e4".to_owned()),
            "CRAWLEE_MEMORY_MBYTES" => Some(" 2048 ".to_owned()),
            "CRAWLEE_AVAILABLE_MEMORY_RATIO" => Some("lots".to_owned()),
            _ => None,
        };
        let config = Configuration::from_sources(env, None);
        assert_eq!(config.persist_state_interval, Duration::from_millis(90_000));
        assert_eq!(config.memory_mbytes, Some(2048));
        assert_eq!(config.available_memory_ratio, 0.25, "an invalid value is skipped");
    }

    #[test]
    fn internal_timeout() {
        let file = r#"{ "internalTimeoutMillis": 1500 }"#;
        let config = Configuration::from_sources(|_| None, Some(file.to_owned()));
        assert_eq!(config.internal_timeout, Some(Duration::from_millis(1500)));
        let env = |name: &str| (name == "CRAWLEE_INTERNAL_TIMEOUT").then(|| "2500".to_owned());
        let config = Configuration::from_sources(env, Some(file.to_owned()));
        assert_eq!(config.internal_timeout, Some(Duration::from_millis(2500)));
    }
}
