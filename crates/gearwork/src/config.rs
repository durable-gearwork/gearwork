//! Server configuration, loaded from a TOML file.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;

use serde::Deserialize;

use gearwork_engine::{ActivityDefinition, CacheConfig, ConcurrencyPolicy, RateLimitPolicy};

/// The top-level server configuration.
#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    /// Where the Fjall keyspace lives on disk.
    pub data_dir: PathBuf,
    /// The address the HTTP API binds to.
    #[serde(default = "default_bind")]
    pub bind_addr: SocketAddr,
    /// Optional static bearer token. When set, every HTTP request must carry
    /// `Authorization: Bearer <token>` or the server returns 401. When unset
    /// (the default), auth is off and the server must not be reachable from an
    /// untrusted network.
    #[serde(default)]
    pub api_token: Option<String>,
    /// The activity result cache.
    #[serde(default)]
    pub cache: CacheConfig,
    /// Activity definitions, keyed by the name workflows call. Each entry maps
    /// a name to an execution strategy:
    ///
    /// ```toml
    /// [activities.resize-image]
    /// type = "subprocess"
    /// cmd = "/usr/local/bin/resize"
    ///
    /// [activities.send-email]
    /// type = "queue"
    /// queue = "email"
    /// ```
    #[serde(default)]
    pub activities: HashMap<String, ActivityDefinition>,
    /// Named rate-limit buckets. Each bucket specifies how many dispatches
    /// are allowed per time window. Activities reference a bucket by setting
    /// `rate_limit_key` in their definition or `:rate-key` at the call site.
    ///
    /// ```toml
    /// [rate_limits.send-email]
    /// max_per_window = 100
    /// window_seconds = 60
    ///
    /// [rate_limits.external-api]
    /// max_per_window = 10
    /// window_seconds = 1
    /// ```
    #[serde(default)]
    pub rate_limits: HashMap<String, RateLimitPolicy>,
    /// Named concurrency buckets for sharing an in-flight cap across several
    /// activities. An activity references a bucket by setting `:concurrency-key`
    /// at the call site; a per-activity cap is set on the definition's
    /// `concurrency_limit` instead. When an activity has both, it holds a slot
    /// in each (acquire-both).
    ///
    /// ```toml
    /// [concurrency.outscraper]
    /// max_concurrent = 4
    /// ```
    #[serde(default)]
    pub concurrency: HashMap<String, ConcurrencyPolicy>,
    /// Server-wide ceiling on how many activity dispatches may run at once,
    /// across every execution and every bucket. This is the backstop that keeps
    /// a large `pmap` fan-out from spawning unbounded subprocesses. Set to 0 to
    /// disable the global cap (per-bucket limits still apply).
    #[serde(default = "default_max_concurrent_dispatches")]
    pub max_concurrent_dispatches: usize,
}

fn default_bind() -> SocketAddr {
    "127.0.0.1:8080".parse().expect("valid default bind addr")
}

/// The default server-wide in-flight dispatch cap. Chosen to keep a big fan-out
/// busy on a multi-core box without forking hundreds of subprocesses at once.
fn default_max_concurrent_dispatches() -> usize {
    64
}

impl Config {
    /// Loads and validates a config from a TOML file.
    pub fn load(path: &std::path::Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| ConfigError::Read(path.display().to_string(), e.to_string()))?;
        let config: Config =
            toml::from_str(&text).map_err(|e| ConfigError::Parse(e.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    /// Checks config invariants before the server starts, so a bad config fails
    /// fast with a clear message rather than panicking deep into startup.
    ///
    /// `bind_addr` is validated by the `SocketAddr` deserializer already; here we
    /// check the data directory and, for an S3 cache backend, the bucket name.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.data_dir.as_os_str().is_empty() {
            return Err(ConfigError::Invalid("data_dir must not be empty".into()));
        }
        if let gearwork_engine::CacheBackend::S3 { bucket, region, .. } = &self.cache.backend {
            validate_s3_bucket(bucket)?;
            if region.trim().is_empty() {
                return Err(ConfigError::Invalid("S3 region must not be empty".into()));
            }
        }
        for (name, def) in &self.activities {
            def.validate(name)
                .map_err(|e| ConfigError::Invalid(e.to_string()))?;
        }
        Ok(())
    }
}

/// Validates an S3 bucket name against the core AWS naming rules: 3–63 chars,
/// lowercase letters, digits, hyphens, and dots, not starting or ending with a
/// hyphen or dot. This is a fast pre-flight check, not a full AWS validator.
fn validate_s3_bucket(bucket: &str) -> Result<(), ConfigError> {
    let len = bucket.len();
    if !(3..=63).contains(&len) {
        return Err(ConfigError::Invalid(format!(
            "S3 bucket name must be 3-63 characters, got {len}"
        )));
    }
    let valid_chars = bucket
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '.');
    if !valid_chars {
        return Err(ConfigError::Invalid(
            "S3 bucket name may only contain lowercase letters, digits, '-', and '.'".into(),
        ));
    }
    let bad_edge = bucket.starts_with(['-', '.']) || bucket.ends_with(['-', '.']);
    if bad_edge {
        return Err(ConfigError::Invalid(
            "S3 bucket name must not start or end with '-' or '.'".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_a_valid_memory_config() {
        let cfg = Config {
            data_dir: "/var/lib/gearwork".into(),
            bind_addr: default_bind(),
            api_token: None,
            cache: gearwork_engine::CacheConfig::default(),
            activities: HashMap::new(),
            rate_limits: HashMap::new(),
            concurrency: HashMap::new(),
            max_concurrent_dispatches: default_max_concurrent_dispatches(),
        };
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn rejects_empty_data_dir() {
        let cfg = Config {
            data_dir: "".into(),
            bind_addr: default_bind(),
            api_token: None,
            cache: gearwork_engine::CacheConfig::default(),
            activities: HashMap::new(),
            rate_limits: HashMap::new(),
            concurrency: HashMap::new(),
            max_concurrent_dispatches: default_max_concurrent_dispatches(),
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn parses_and_validates_activity_definitions() {
        let text = r#"
            data_dir = "/var/lib/gearwork"

            [activities.resize-image]
            type = "subprocess"
            cmd = "/usr/local/bin/resize"
            args = ["--quality", "80"]
            timeout_seconds = 60

            [activities.fetch-weather]
            type = "http"
            url = "https://api.example.com/weather"

            [activities.send-email]
            type = "queue"
            queue = "email"
        "#;
        let cfg: Config = toml::from_str(text).expect("parse");
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.activities.len(), 3);

        // A definition targeting a reserved queue fails validation.
        let bad = r#"
            data_dir = "/var/lib/gearwork"

            [activities.sneaky]
            type = "queue"
            queue = "gw-errors"
        "#;
        let cfg: Config = toml::from_str(bad).expect("parse");
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn retry_policy_alias_keys_take_effect() {
        // Regression for the field incident: a hand-written gearwork.toml using
        // the short `max_attempts`/`initial_interval` spellings must actually
        // bound retries, not silently fall through to the unlimited default.
        let text = r#"
            data_dir = "/var/lib/gearwork"

            [activities.llm-direct]
            type = "subprocess"
            cmd  = "llm_direct.sh"

            [activities.llm-direct.retry_policy]
            max_attempts        = 3
            initial_interval    = 15
            backoff_coefficient = 2.0
        "#;
        let cfg: Config = toml::from_str(text).expect("alias keys must parse");
        let policy = cfg.activities["llm-direct"]
            .retry_policy
            .as_ref()
            .expect("a retry policy");
        assert_eq!(policy.maximum_attempts, 3, "must be capped, not unlimited");
        assert_eq!(policy.initial_interval_seconds, 15.0);
    }

    #[test]
    fn retry_policy_rejects_typo_keys() {
        // A genuine typo must fail loudly at load instead of being dropped.
        let text = r#"
            data_dir = "/var/lib/gearwork"

            [activities.oops]
            type = "subprocess"
            cmd  = "x.sh"

            [activities.oops.retry_policy]
            maxx_attempts = 3
        "#;
        assert!(
            toml::from_str::<Config>(text).is_err(),
            "an unknown retry-policy key must be rejected"
        );
    }

    #[test]
    fn parses_concurrency_buckets_and_global_cap() {
        let text = r#"
            data_dir = "/var/lib/gearwork"
            max_concurrent_dispatches = 32

            [concurrency.outscraper]
            max_concurrent = 4

            [activities.scrape]
            type = "subprocess"
            cmd = "scrape.sh"

            [activities.scrape.concurrency_limit]
            max_concurrent = 10
        "#;
        let cfg: Config = toml::from_str(text).expect("parse");
        assert_eq!(cfg.max_concurrent_dispatches, 32);
        assert_eq!(cfg.concurrency["outscraper"].max_concurrent, 4);
        assert_eq!(
            cfg.activities["scrape"]
                .concurrency_limit
                .as_ref()
                .expect("per-activity limit")
                .max_concurrent,
            10
        );
    }

    #[test]
    fn global_dispatch_cap_defaults_when_omitted() {
        let text = r#"data_dir = "/var/lib/gearwork""#;
        let cfg: Config = toml::from_str(text).expect("parse");
        assert_eq!(
            cfg.max_concurrent_dispatches, 64,
            "an omitted global cap must fall back to the default, not zero (unbounded)"
        );
        assert!(cfg.concurrency.is_empty());
    }

    #[test]
    fn validates_s3_bucket_names() {
        assert!(validate_s3_bucket("my-bucket").is_ok());
        assert!(validate_s3_bucket("ab").is_err()); // too short
        assert!(validate_s3_bucket("-leading").is_err());
        assert!(validate_s3_bucket("UPPER").is_err());
    }
}

/// Errors loading or validating the config.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// The config file could not be read.
    #[error("cannot read config {0}: {1}")]
    Read(String, String),
    /// The config file is not valid TOML / does not match the schema.
    #[error("invalid config syntax: {0}")]
    Parse(String),
    /// A config value failed validation.
    #[error("invalid config: {0}")]
    Invalid(String),
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
