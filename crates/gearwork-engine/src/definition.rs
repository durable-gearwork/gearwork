//! Activity definitions: the registry that says how a named activity runs.
//!
//! A workflow calls an activity by name; a definition binds that name to an
//! execution strategy. Four strategies exist: a builtin (a Rust function
//! registered in code), a subprocess (a fixed command template), an HTTP
//! request (a fixed method and URL), and a queue (the task is enqueued for
//! external consumers to poll). Definitions are declarative — the Gearwork
//! binary loads them from the `[activities]` section of its TOML config — so
//! adding an activity is a config change, not a recompile, for every strategy
//! except builtins.
//!
//! A name with no definition (and no programmatically-registered builtin) is a
//! dispatch error: the task lands on the reserved error queue and the workflow
//! sees a non-retryable `unknown-activity` failure. See
//! [`crate::dispatcher::ERROR_QUEUE`].

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

/// TTL used when `auto_cache` is enabled but no explicit `ttl_seconds` is set.
pub const AUTO_CACHE_DEFAULT_TTL: u64 = 3600;

/// Queue names starting with this prefix are reserved for the engine itself
/// (e.g. the `gw-errors` dead-letter queue).
pub const RESERVED_QUEUE_PREFIX: &str = "gw-";

/// How a defined activity executes.
///
/// Serialized with a `type` tag so a TOML table can select the strategy:
///
/// ```toml
/// [activities.resize-image]
/// type = "subprocess"
/// cmd = "/usr/local/bin/resize"
/// args = ["--quality", "80"]
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ActivitySpec {
    /// A Rust function registered in code under the same name. The definition
    /// declares the builtin so it shows up in the registry; the implementation
    /// must be registered via
    /// [`crate::dispatcher::ActivityDispatcher::register_builtin`].
    Builtin,
    /// A child process. The command and argument vector are fixed by the
    /// definition; the workflow's `:args` value is written to the child's
    /// stdin as JSON. The child writes its JSON result to stdout and exits 0.
    Subprocess {
        /// The program to run.
        cmd: String,
        /// Fixed arguments, in order. Workflow data never lands in argv.
        #[serde(default)]
        args: Vec<String>,
        /// Extra environment variables for the child.
        #[serde(default)]
        env: HashMap<String, String>,
    },
    /// An HTTP request. For `GET`, `HEAD`, and `DELETE` the workflow's `:args`
    /// map becomes the query string; for other methods it is sent as the JSON
    /// request body. The result is `{"status": <code>, "body": <parsed JSON,
    /// or the raw text when the response is not JSON>}`.
    Http {
        /// The request method. Defaults to `GET`.
        #[serde(default = "default_method")]
        method: String,
        /// The request URL.
        url: String,
        /// Fixed request headers (e.g. an `Authorization` header).
        #[serde(default)]
        headers: HashMap<String, String>,
    },
    /// No in-process execution at all: the task is enqueued on the named queue
    /// and an external consumer polls `GET /queues/:queue/poll`, does the
    /// work, and posts the result back via `POST /activities/:id/complete`.
    Queue {
        /// The queue external consumers poll.
        queue: String,
    },
}

/// Configuration for automatic cache-key derivation on an activity.
///
/// When present on an [`ActivityDefinition`], the dispatcher computes a cache
/// key from `XXH3(activity_name + canonical_args)` before each dispatch. A
/// `:cache-key` supplied at the call site overrides this and auto_cache is
/// skipped for that invocation.
///
/// ```toml
/// [activities.fetch-user]
/// type = "http"
/// url = "https://api.example.com/users"
/// auto_cache = { ttl_seconds = 7200 }
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AutoCacheConfig {
    /// How long the cached result is valid, in seconds. Defaults to 3600.
    #[serde(default = "default_auto_cache_ttl")]
    pub ttl_seconds: u64,
}

fn default_auto_cache_ttl() -> u64 {
    AUTO_CACHE_DEFAULT_TTL
}

fn default_method() -> String {
    "GET".to_string()
}

/// The methods an [`ActivitySpec::Http`] definition may use.
const HTTP_METHODS: &[&str] = &["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"];

/// A named activity's definition: its execution strategy plus defaults that
/// apply when the call site does not specify its own.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ActivityDefinition {
    /// How the activity executes.
    #[serde(flatten)]
    pub spec: ActivitySpec,
    /// Default per-attempt timeout, used when the `run-activity` form has no
    /// `:timeout-seconds`.
    #[serde(default)]
    pub timeout_seconds: Option<u64>,
    /// Default cache TTL, used when the form has no `:ttl-seconds`.
    #[serde(default)]
    pub ttl_seconds: Option<u64>,
    /// For queue-backed activities: the lease duration granted at poll time,
    /// used when the form has no `:lease-seconds`. Falls back to the engine
    /// default (60 seconds) when unset everywhere.
    #[serde(default)]
    pub lease_seconds: Option<u64>,
    /// For queue-backed activities: the longest the task may sit in its queue
    /// unleased before failing with a `schedule-timeout` error, used when the
    /// form has no `:schedule-timeout-seconds`. Unset means it waits forever.
    #[serde(default)]
    pub schedule_timeout_seconds: Option<u64>,
    /// Default retry policy, used when the form has no `:retry-policy`.
    /// Omitted fields fall back to the global [`RetryPolicy`] defaults.
    #[serde(default)]
    pub retry_policy: Option<crate::retry::RetryPolicy>,
    /// When set, the dispatcher automatically derives a cache key from the
    /// activity name and a canonical hash of the args (sorted map keys +
    /// XXH3), using this config's TTL. An explicit `:cache-key` on the call
    /// site takes priority and auto_cache is ignored for that invocation.
    #[serde(default)]
    pub auto_cache: Option<AutoCacheConfig>,
    /// Optional rate limit for this activity. When set, the dispatcher
    /// acquires a token from the named bucket before running the activity.
    /// The bucket key defaults to the activity name; a `:rate-key` on the
    /// call site can override it (e.g. to scope limits per-tenant).
    #[serde(default)]
    pub rate_limit: Option<crate::rate_limit::RateLimitPolicy>,
    /// Optional concurrency limit for synchronous tiers (builtin, subprocess,
    /// HTTP). When set, at most `max_concurrent` dispatches may be in-flight
    /// at once. The bucket key defaults to the activity name; a
    /// `:concurrency-key` on the call site can override it.
    #[serde(default)]
    pub concurrency_limit: Option<crate::rate_limit::ConcurrencyPolicy>,
    /// Whether to stream the subprocess's stdout to the activity log endpoint.
    /// Defaults to `false` because stdout carries the JSON result; logging it
    /// is usually noise. Set to `true` for activities whose stdout is verbose
    /// diagnostic output rather than a structured result.
    #[serde(default)]
    pub log_stdout: bool,
    /// Whether to stream the subprocess's stderr to the activity log endpoint.
    /// Defaults to `true`; stderr is where subprocesses write diagnostics.
    #[serde(default = "default_log_stderr")]
    pub log_stderr: bool,
}

fn default_log_stderr() -> bool {
    true
}

impl ActivityDefinition {
    /// Checks the definition's invariants, so a bad config fails at startup
    /// with a clear message rather than at first dispatch.
    pub fn validate(&self, name: &str) -> Result<(), DefinitionError> {
        let fail = |reason: String| {
            Err(DefinitionError {
                name: name.to_string(),
                reason,
            })
        };
        if name.trim().is_empty() {
            return fail("activity name must not be empty".into());
        }
        match &self.spec {
            ActivitySpec::Builtin => Ok(()),
            ActivitySpec::Subprocess { cmd, .. } => {
                if cmd.trim().is_empty() {
                    return fail("subprocess `cmd` must not be empty".into());
                }
                Ok(())
            }
            ActivitySpec::Http { method, url, .. } => {
                let upper = method.to_ascii_uppercase();
                if !HTTP_METHODS.contains(&upper.as_str()) {
                    return fail(format!(
                        "http `method` must be one of {HTTP_METHODS:?}, got `{method}`"
                    ));
                }
                if !(url.starts_with("http://") || url.starts_with("https://")) {
                    return fail(format!("http `url` must be http(s), got `{url}`"));
                }
                Ok(())
            }
            ActivitySpec::Queue { queue } => {
                if queue.trim().is_empty() {
                    return fail("queue name must not be empty".into());
                }
                if queue.starts_with(RESERVED_QUEUE_PREFIX) {
                    return fail(format!(
                        "queue `{queue}` uses the reserved `{RESERVED_QUEUE_PREFIX}` prefix"
                    ));
                }
                Ok(())
            }
        }
    }
}

/// A definition that failed validation.
#[derive(Debug, thiserror::Error)]
#[error("invalid activity definition `{name}`: {reason}")]
pub struct DefinitionError {
    /// The activity name the definition was registered under.
    pub name: String,
    /// What was wrong with it.
    pub reason: String,
}

/// The set of defined activities, looked up by name at dispatch time.
#[derive(Debug, Clone, Default)]
pub struct ActivityRegistry {
    defs: HashMap<String, ActivityDefinition>,
}

impl ActivityRegistry {
    /// An empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Validates and inserts a definition, replacing any existing one with the
    /// same name.
    pub fn insert(
        &mut self,
        name: impl Into<String>,
        def: ActivityDefinition,
    ) -> Result<(), DefinitionError> {
        let name = name.into();
        def.validate(&name)?;
        self.defs.insert(name, def);
        Ok(())
    }

    /// Looks up a definition by name.
    pub fn get(&self, name: &str) -> Option<&ActivityDefinition> {
        self.defs.get(name)
    }

    /// Whether `name` has a definition.
    pub fn contains(&self, name: &str) -> bool {
        self.defs.contains_key(name)
    }

    /// The number of definitions.
    pub fn len(&self) -> usize {
        self.defs.len()
    }

    /// Whether the registry is empty.
    pub fn is_empty(&self) -> bool {
        self.defs.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn toml_parses_each_spec_kind() {
        let text = r#"
            [echo]
            type = "builtin"

            [resize]
            type = "subprocess"
            cmd = "/usr/bin/resize"
            args = ["--fast"]
            timeout_seconds = 30

            # A partial retry policy: unset fields take the global defaults.
            [resize.retry_policy]
            maximum_attempts = 4

            [weather]
            type = "http"
            method = "GET"
            url = "https://api.example.com/weather"

            [email]
            type = "queue"
            queue = "email"
        "#;
        let defs: HashMap<String, ActivityDefinition> =
            toml::from_str(text).expect("parse definitions");
        assert_eq!(defs.len(), 4);
        assert_eq!(defs["echo"].spec, ActivitySpec::Builtin);
        match &defs["resize"].spec {
            ActivitySpec::Subprocess { cmd, args, .. } => {
                assert_eq!(cmd, "/usr/bin/resize");
                assert_eq!(args, &["--fast".to_string()]);
            }
            other => panic!("expected subprocess, got {other:?}"),
        }
        assert_eq!(defs["resize"].timeout_seconds, Some(30));
        let policy = defs["resize"].retry_policy.as_ref().expect("a policy");
        assert_eq!(policy.maximum_attempts, 4);
        // Unset fields take the global defaults.
        assert_eq!(policy.backoff_coefficient, 2.0);
        match &defs["email"].spec {
            ActivitySpec::Queue { queue } => assert_eq!(queue, "email"),
            other => panic!("expected queue, got {other:?}"),
        }
    }

    #[test]
    fn validation_rejects_bad_definitions() {
        let cases: &[(&str, ActivitySpec)] = &[
            (
                "empty-cmd",
                ActivitySpec::Subprocess {
                    cmd: "".into(),
                    args: vec![],
                    env: HashMap::new(),
                },
            ),
            (
                "bad-method",
                ActivitySpec::Http {
                    method: "YEET".into(),
                    url: "https://example.com".into(),
                    headers: HashMap::new(),
                },
            ),
            (
                "bad-url",
                ActivitySpec::Http {
                    method: "GET".into(),
                    url: "ftp://example.com".into(),
                    headers: HashMap::new(),
                },
            ),
            (
                "reserved-queue",
                ActivitySpec::Queue {
                    queue: "gw-errors".into(),
                },
            ),
        ];
        for (name, spec) in cases {
            let def = ActivityDefinition {
                spec: spec.clone(),
                timeout_seconds: None,
                ttl_seconds: None,
                lease_seconds: None,
                schedule_timeout_seconds: None,
                retry_policy: None,
                rate_limit: None,
                concurrency_limit: None,
                auto_cache: None,
                log_stdout: false,
                log_stderr: true,
            };
            assert!(def.validate(name).is_err(), "{name} should fail validation");
        }
    }

    #[test]
    fn registry_insert_validates() {
        let mut reg = ActivityRegistry::new();
        let bad = ActivityDefinition {
            spec: ActivitySpec::Queue {
                queue: "gw-private".into(),
            },
            timeout_seconds: None,
            ttl_seconds: None,
            lease_seconds: None,
            schedule_timeout_seconds: None,
            retry_policy: None,
            rate_limit: None,
            concurrency_limit: None,
            auto_cache: None,
            log_stdout: false,
            log_stderr: true,
        };
        assert!(reg.insert("x", bad).is_err());
        assert!(reg.is_empty());

        let good = ActivityDefinition {
            spec: ActivitySpec::Queue {
                queue: "email".into(),
            },
            timeout_seconds: None,
            ttl_seconds: None,
            lease_seconds: None,
            schedule_timeout_seconds: None,
            retry_policy: None,
            rate_limit: None,
            concurrency_limit: None,
            auto_cache: None,
            log_stdout: false,
            log_stderr: true,
        };
        reg.insert("send-email", good).expect("insert");
        assert!(reg.contains("send-email"));
        assert_eq!(reg.len(), 1);
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
