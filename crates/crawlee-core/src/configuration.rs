//! [`Configuration`]: global settings, with the environment variables and defaults of Crawlee for JS.
//!
//! Values are resolved in this order: values set in code, then `CRAWLEE_*` environment
//! variables, then `./crawlee.json` (camelCase keys, like in JS), then the defaults.

use std::path::PathBuf;
use std::time::Duration;

use serde_json::{Map, Value};
use tracing::level_filters::LevelFilter;

/// Global settings.
///
/// [`Default`] is [`Configuration::from_env`]: the built-in defaults with the `CRAWLEE_*`
/// variables and `crawlee.json` over them, as `new Configuration()` does in JS. So is what
/// [`Services::new`](crate::Services::new) and [`Services::global`](crate::Services::global) use.
/// [`Configuration::builtin_defaults`] skips the environment and the file.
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
    /// `CRAWLEE_CONTAINERIZED`: whether the process runs in a container (auto-detected when
    /// unset). The CPU and memory limits are read from the cgroups of the process either way;
    /// this only decides whether a missing cgroup is warned about.
    pub containerized: Option<bool>,
    /// `CRAWLEE_INTERNAL_TIMEOUT` (milliseconds): the timeout of a crawler's own operations
    /// (`internalTimeoutMillis`). When unset, crawlers use twice their request handler timeout,
    /// but at least 5 minutes.
    pub internal_timeout: Option<Duration>,
    /// `CRAWLEE_LOG_LEVEL`: the level to log at. Crawlee for JS sets it on its logger; crawlee-rs
    /// logs through `tracing`, whose subscriber the application installs, so the application
    /// applies it ([`log_level_filter`](Self::log_level_filter)), as the templates do.
    pub log_level: Option<LogLevel>,
}

/// The levels of Crawlee for JS's logger (`LogLevel` of `@apify/log`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LogLevel {
    Off = 0,
    Error = 1,
    SoftFail = 2,
    Warning = 3,
    Info = 4,
    Debug = 5,
    Perf = 6,
}

impl LogLevel {
    const ALL: [LogLevel; 7] = [
        LogLevel::Off,
        LogLevel::Error,
        LogLevel::SoftFail,
        LogLevel::Warning,
        LogLevel::Info,
        LogLevel::Debug,
        LogLevel::Perf,
    ];

    /// The level with this number (`LogLevel.INFO` is 4).
    pub fn from_number(n: f64) -> Option<LogLevel> {
        Self::ALL.into_iter().find(|level| *level as u8 as f64 == n)
    }

    /// A level given by its name in any case (`"debug"`, `"SOFT_FAIL"`) or its number (`"5"`),
    /// as JS's configuration reads it.
    pub fn parse(text: &str) -> Option<LogLevel> {
        if let Some(n) = parse_number(text) {
            return Self::from_number(n);
        }
        Some(match text.to_ascii_uppercase().as_str() {
            "OFF" => LogLevel::Off,
            "ERROR" => LogLevel::Error,
            "SOFT_FAIL" => LogLevel::SoftFail,
            "WARNING" => LogLevel::Warning,
            "INFO" => LogLevel::Info,
            "DEBUG" => LogLevel::Debug,
            "PERF" => LogLevel::Perf,
            _ => return None,
        })
    }

    /// The `tracing` level that lets the same messages through: soft failures are warnings, and
    /// performance messages are traces.
    pub fn level_filter(self) -> LevelFilter {
        match self {
            LogLevel::Off => LevelFilter::OFF,
            LogLevel::Error => LevelFilter::ERROR,
            LogLevel::SoftFail | LogLevel::Warning => LevelFilter::WARN,
            LogLevel::Info => LevelFilter::INFO,
            LogLevel::Debug => LevelFilter::DEBUG,
            LogLevel::Perf => LevelFilter::TRACE,
        }
    }
}

impl Default for Configuration {
    /// [`from_env`](Configuration::from_env), as `new Configuration()` in JS.
    ///
    /// # Panics
    ///
    /// On a value Crawlee for JS rejects, as its constructor throws.
    fn default() -> Self {
        Configuration::from_env()
    }
}

impl Configuration {
    /// The built-in defaults, without the environment or `crawlee.json`.
    pub fn builtin_defaults() -> Self {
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
            log_level: None,
        }
    }
}

/// A configuration value that Crawlee for JS rejects (its `new Configuration()` throws).
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error("Invalid value of {name}: {value} (expected {expected})")]
pub struct ConfigurationError {
    /// The environment variable, or the `crawlee.json` key, that holds the value.
    pub name: String,
    pub value: String,
    pub expected: &'static str,
}

/// The `crawlee.json` keys crawlee-rs reads, with the environment variable that overrides each.
const FILE_KEYS: [(&str, Option<&str>); 11] = [
    ("storageDir", Some("CRAWLEE_STORAGE_DIR")),
    ("persistStorage", Some("CRAWLEE_PERSIST_STORAGE")),
    ("purgeOnStart", Some("CRAWLEE_PURGE_ON_START")),
    ("persistStateIntervalMillis", Some("CRAWLEE_PERSIST_STATE_INTERVAL_MILLIS")),
    ("systemInfoIntervalMillis", None),
    ("availableMemoryRatio", Some("CRAWLEE_AVAILABLE_MEMORY_RATIO")),
    ("memoryMbytes", Some("CRAWLEE_MEMORY_MBYTES")),
    ("maxUsedCpuRatio", None),
    ("containerized", Some("CRAWLEE_CONTAINERIZED")),
    ("internalTimeoutMillis", Some("CRAWLEE_INTERNAL_TIMEOUT")),
    ("logLevel", Some("CRAWLEE_LOG_LEVEL")),
];

const LOG_LEVEL_EXPECTED: &str = "a log level: OFF, ERROR, SOFT_FAIL, WARNING, INFO, DEBUG, PERF or 0 to 6";

/// `'0'` and `'false'` (any case) are false; any other non-empty value is true, as in JS.
fn parse_bool(value: &str) -> bool {
    !matches!(value.trim().to_ascii_lowercase().as_str(), "0" | "false")
}

/// A finite number, as `Number()` reads it in JS (`"6e4"`, `" 512 "`); JS rejects `NaN`.
fn parse_number(text: &str) -> Option<f64> {
    text.trim().parse::<f64>().ok().filter(|n| n.is_finite())
}

/// A count of milliseconds or MiB, rounded. JS takes any number; a negative one is 0 here, as
/// the count cannot be negative.
fn whole(n: f64) -> u64 {
    n.max(0.0).round() as u64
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

impl Configuration {
    /// Defaults overridden by `./crawlee.json` and then by the environment.
    ///
    /// # Panics
    ///
    /// On a value Crawlee for JS rejects, as its `new Configuration()` throws. See
    /// [`try_from_env`](Self::try_from_env).
    pub fn from_env() -> Self {
        Self::try_from_env().unwrap_or_else(|err| panic!("{err}"))
    }

    /// The `tracing` level of [`log_level`](Self::log_level), `INFO` when unset (the default
    /// level of Crawlee for JS): what an application's subscriber filters by unless `RUST_LOG`
    /// says otherwise.
    pub fn log_level_filter(&self) -> LevelFilter {
        self.log_level.map_or(LevelFilter::INFO, LogLevel::level_filter)
    }

    /// [`from_env`](Self::from_env), returning an invalid value as an error.
    pub fn try_from_env() -> Result<Self, ConfigurationError> {
        Self::try_from_sources(|name| std::env::var(name).ok(), std::fs::read_to_string("crawlee.json").ok())
    }

    /// Defaults overridden by `file` (the text of a `crawlee.json`) and then by the variables
    /// `env` returns. An SDK that adds its own aliases of the `CRAWLEE_*` variables resolves
    /// them in `env`.
    ///
    /// # Panics
    ///
    /// On a value Crawlee for JS rejects. See [`try_from_sources`](Self::try_from_sources).
    pub fn from_sources(env: impl Fn(&str) -> Option<String>, file: Option<String>) -> Self {
        Self::try_from_sources(env, file).unwrap_or_else(|err| panic!("{err}"))
    }

    /// [`from_sources`](Self::from_sources), returning an invalid value as an error.
    ///
    /// As in JS: `file` is JSON5, and one that does not parse is ignored. Values are coerced as
    /// JS's schemas do (`"false"` and `"0"` are false; numbers may be strings, and have a fraction
    /// or an exponent). A value of another type, `null` included, is an error, unless the
    /// environment sets that setting, which then wins without the file's value being read.
    pub fn try_from_sources(
        env: impl Fn(&str) -> Option<String>,
        file: Option<String>,
    ) -> Result<Self, ConfigurationError> {
        let mut config = Configuration::builtin_defaults();
        // Empty environment variables count as unset.
        let var = |name: &str| env(name).filter(|value| !value.trim().is_empty());

        if let Some(text) = file {
            // JSON5, as in JS. A leading UTF-8 byte order mark, which some Windows tools write, is
            // allowed there too.
            let text = text.strip_prefix('\u{feff}').unwrap_or(&text);
            match serde_json::from_str::<Map<String, Value>>(text).or_else(|_| json5::from_str(text)) {
                Ok(file) => config.apply_file(&file, |name| var(name).is_some())?,
                Err(err) => tracing::warn!("Ignoring crawlee.json, which is not a JSON5 object: {err}"),
            }
        }

        let number = |name: &str| -> Result<Option<f64>, ConfigurationError> {
            let Some(value) = var(name) else { return Ok(None) };
            parse_number(&value).map(Some).ok_or(ConfigurationError {
                name: name.to_owned(),
                value: format!("{value:?}"),
                expected: "a number",
            })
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
        if let Some(v) = number("CRAWLEE_PERSIST_STATE_INTERVAL_MILLIS")? {
            config.persist_state_interval = Duration::from_millis(whole(v));
        }
        if let Some(v) = number("CRAWLEE_AVAILABLE_MEMORY_RATIO")? {
            config.available_memory_ratio = v;
        }
        // 0 means "not set", as in JS.
        if let Some(v) = number("CRAWLEE_MEMORY_MBYTES")? {
            config.memory_mbytes = Some(whole(v)).filter(|&mb| mb > 0);
        }
        if let Some(v) = var("CRAWLEE_CONTAINERIZED") {
            config.containerized = Some(parse_bool(&v));
        }
        if let Some(v) = number("CRAWLEE_INTERNAL_TIMEOUT")? {
            config.internal_timeout = Some(Duration::from_millis(whole(v)));
        }
        if let Some(v) = var("CRAWLEE_LOG_LEVEL") {
            config.log_level = Some(LogLevel::parse(&v).ok_or_else(|| ConfigurationError {
                name: "CRAWLEE_LOG_LEVEL".to_owned(),
                value: format!("{v:?}"),
                expected: LOG_LEVEL_EXPECTED,
            })?);
        }
        Ok(config)
    }

    /// Applies the settings of a `crawlee.json` (camelCase keys, as in JS), except the ones an
    /// environment variable sets (`in_env`).
    fn apply_file(
        &mut self,
        file: &Map<String, Value>,
        in_env: impl Fn(&str) -> bool,
    ) -> Result<(), ConfigurationError> {
        for (key, env_var) in FILE_KEYS {
            let Some(value) = file.get(key) else { continue };
            if env_var.is_some_and(&in_env) {
                continue;
            }
            let invalid = |expected| ConfigurationError {
                name: format!("{key} in crawlee.json"),
                value: value.to_string(),
                expected,
            };
            let number = || number_value(value).ok_or_else(|| invalid("a number"));
            let boolean = || bool_value(value).ok_or_else(|| invalid("a boolean"));
            match key {
                "storageDir" => {
                    self.storage_dir = PathBuf::from(value.as_str().ok_or_else(|| invalid("a string"))?);
                }
                "persistStorage" => self.persist_storage = boolean()?,
                "purgeOnStart" => self.purge_on_start = boolean()?,
                "persistStateIntervalMillis" => self.persist_state_interval = Duration::from_millis(whole(number()?)),
                "systemInfoIntervalMillis" => self.system_info_interval = Duration::from_millis(whole(number()?)),
                "availableMemoryRatio" => self.available_memory_ratio = number()?,
                // 0 means "not set", as in JS.
                "memoryMbytes" => self.memory_mbytes = Some(whole(number()?)).filter(|&mb| mb > 0),
                "maxUsedCpuRatio" => self.max_used_cpu_ratio = number()?,
                "containerized" => self.containerized = Some(boolean()?),
                "internalTimeoutMillis" => self.internal_timeout = Some(Duration::from_millis(whole(number()?))),
                "logLevel" => {
                    let level = match value {
                        Value::Number(n) => n.as_f64().and_then(LogLevel::from_number),
                        Value::String(s) => LogLevel::parse(s),
                        _ => None,
                    };
                    self.log_level = Some(level.ok_or_else(|| invalid(LOG_LEVEL_EXPECTED))?);
                }
                _ => unreachable!("every key of FILE_KEYS is handled"),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_level_from_names_or_numbers() {
        let env = |value: &'static str| move |name: &str| (name == "CRAWLEE_LOG_LEVEL").then(|| value.to_owned());
        let level = |value| Configuration::try_from_sources(env(value), None).map(|config| config.log_level);
        assert_eq!(level("debug"), Ok(Some(LogLevel::Debug)));
        assert_eq!(level("SOFT_FAIL"), Ok(Some(LogLevel::SoftFail)));
        assert_eq!(level("0"), Ok(Some(LogLevel::Off)));
        assert_eq!(level(" 6 "), Ok(Some(LogLevel::Perf)));
        assert!(level("7").is_err());
        assert!(level("verbose").is_err());
        assert!(level("4.5").is_err());
        assert_eq!(Configuration::try_from_sources(|_| None, None).unwrap().log_level, None);

        let file = |text: &str| Configuration::try_from_sources(|_| None, Some(text.to_owned())).map(|c| c.log_level);
        assert_eq!(file(r#"{ "logLevel": 3 }"#), Ok(Some(LogLevel::Warning)));
        assert_eq!(file(r#"{ "logLevel": "Error" }"#), Ok(Some(LogLevel::Error)));
        assert!(file(r#"{ "logLevel": true }"#).is_err());
        // The environment wins.
        let config = Configuration::try_from_sources(env("perf"), Some(r#"{ "logLevel": "nope" }"#.to_owned()));
        assert_eq!(config.unwrap().log_level, Some(LogLevel::Perf));
    }

    #[test]
    fn log_levels_map_to_tracing_levels() {
        assert_eq!(Configuration::builtin_defaults().log_level_filter(), LevelFilter::INFO);
        let filter =
            |level| Configuration { log_level: Some(level), ..Configuration::builtin_defaults() }.log_level_filter();
        assert_eq!(filter(LogLevel::Off), LevelFilter::OFF);
        assert_eq!(filter(LogLevel::Error), LevelFilter::ERROR);
        assert_eq!(filter(LogLevel::SoftFail), LevelFilter::WARN);
        assert_eq!(filter(LogLevel::Warning), LevelFilter::WARN);
        assert_eq!(filter(LogLevel::Debug), LevelFilter::DEBUG);
        assert_eq!(filter(LogLevel::Perf), LevelFilter::TRACE);
    }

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
    fn an_invalid_value_is_an_error_as_in_js() {
        // `new Configuration()` throws on a value its schema rejects, `null` included.
        for file in [r#"{ "maxUsedCpuRatio": "high" }"#, r#"{ "containerized": [] }"#, r#"{ "storageDir": null }"#] {
            let err = Configuration::try_from_sources(|_| None, Some(file.to_owned())).unwrap_err();
            assert!(err.to_string().contains("crawlee.json"), "{err}");
        }
        let env = |name: &str| (name == "CRAWLEE_AVAILABLE_MEMORY_RATIO").then(|| "lots".to_owned());
        let err = Configuration::try_from_sources(env, None).unwrap_err();
        assert!(err.to_string().contains("CRAWLEE_AVAILABLE_MEMORY_RATIO"), "{err}");
    }

    #[test]
    #[should_panic(expected = "CRAWLEE_MEMORY_MBYTES")]
    fn from_sources_panics_on_an_invalid_value() {
        let env = |name: &str| (name == "CRAWLEE_MEMORY_MBYTES").then(|| "much".to_owned());
        Configuration::from_sources(env, None);
    }

    #[test]
    fn environment_numbers_are_parsed_as_in_js() {
        let env = |name: &str| match name {
            "CRAWLEE_PERSIST_STATE_INTERVAL_MILLIS" => Some("9e4".to_owned()),
            "CRAWLEE_MEMORY_MBYTES" => Some(" 2048 ".to_owned()),
            _ => None,
        };
        let config = Configuration::from_sources(env, None);
        assert_eq!(config.persist_state_interval, Duration::from_millis(90_000));
        assert_eq!(config.memory_mbytes, Some(2048));
    }

    #[test]
    fn crawlee_json_is_json5_as_in_js() {
        let file = "{\n  // where to store\n  storageDir: '/from/file',\n  purgeOnStart: false,\n}";
        let config = Configuration::from_sources(|_| None, Some(file.to_owned()));
        assert_eq!(config.storage_dir, PathBuf::from("/from/file"));
        assert!(!config.purge_on_start);
    }

    #[test]
    fn a_crawlee_json_that_does_not_parse_is_ignored_as_in_js() {
        let config = Configuration::from_sources(|_| None, Some("{ storageDir: ".to_owned()));
        assert_eq!(config, Configuration::builtin_defaults());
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
