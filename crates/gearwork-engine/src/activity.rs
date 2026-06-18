//! Activity tasks: the unit of side-effectful work the engine dispatches.
//!
//! When partial evaluation hits a `(run-activity ...)` form it cannot reduce it
//! — the form is opaque. Instead the engine parses the form into an
//! [`ActivityTask`], dispatches it, and waits for a result to inject on the next
//! reduction cycle. This module owns the task type and the form-parsing logic.

use serde::{Deserialize, Serialize};
use trongoscript_parser::Expr;
use uuid::Uuid;

use gearwork_storage::ExecutionId;

use crate::error::EngineError;
use crate::retry::RetryPolicy;

pub use gearwork_storage::ActivityError;

/// The lease duration granted at poll time when neither the `run-activity`
/// form nor the activity definition specifies one. Sixty seconds keeps a dead
/// worker's task from hanging long, while leaving short tasks free to never
/// heartbeat at all.
pub const DEFAULT_LEASE_SECONDS: u64 = 60;

/// Which opaque form produced a task. The engine routes each kind differently:
/// activities to the dispatcher, subprocesses to the subprocess tier, sleeps to
/// the timer wheel, and save-result/report-progress/append-result/run-workflow
/// are handled inline in the runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityKind {
    /// `(run-activity ...)` — dispatched to a builtin, worker, or subprocess.
    Activity,
    /// `(run-subprocess ...)` — always run as a subprocess.
    Subprocess,
    /// `(sleep-until ...)` — converted to a timer insert, not a dispatch.
    Sleep,
    /// `(save-result :key "..." :value ...)` — written inline to the results
    /// partition; not dispatched to any external worker.
    SaveResult,
    /// `(run-workflow :name "..." :args {...})` — starts a child execution and
    /// suspends until it completes; handled inline in the runtime.
    RunWorkflow,
    /// `(report-progress :done N :total M :label "...")` — updates the
    /// execution's progress snapshot; handled inline in the runtime.
    ReportProgress,
    /// `(append-result :key "..." :value ...)` — appends a value to a named
    /// result list; handled inline in the runtime.
    AppendResult,
}

/// A side-effectful unit of work waiting on a result.
///
/// The `activity_id` is assigned once (by [`crate::inject::assign_activity_ids`])
/// and written into the AST, so the same logical activity carries the same id
/// across every replay — which is what lets a completed result be matched back
/// to its form deterministically.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActivityTask {
    /// Stable id for this activity invocation.
    pub activity_id: Uuid,
    /// The activity id of the form that spawned this task, if any. A `pmap`
    /// stamps each expanded `run-activity` with its own id here so the children
    /// can be grouped back to the pmap. `None` for top-level activities.
    #[serde(default)]
    pub parent_id: Option<Uuid>,
    /// The execution this task belongs to.
    pub execution_id: ExecutionId,
    /// Which opaque form produced the task.
    pub kind: ActivityKind,
    /// The activity name (e.g. `"SendEmail"`), or the subprocess command.
    pub name: String,
    /// The argument map passed to the activity.
    pub args: serde_json::Value,
    /// Optional cache key for memoization.
    pub cache_key: Option<String>,
    /// Optional cache TTL override, in seconds.
    pub ttl_seconds: Option<u64>,
    /// The retry policy from the form's `:retry-policy`, when it has one.
    /// `None` means the call site left it unspecified, so the activity
    /// definition's default policy (or the global default) governs — resolved
    /// at failure-decision time, not here.
    pub retry_policy: Option<RetryPolicy>,
    /// Optional per-attempt timeout, in seconds.
    pub timeout_seconds: Option<u64>,
    /// For queue-backed activities: how long a worker's lease lasts between
    /// heartbeats. `None` falls back to the engine default at poll time.
    #[serde(default)]
    pub lease_seconds: Option<u64>,
    /// For queue-backed activities: how long the task may wait in its queue
    /// unleased before failing with a `schedule-timeout` error. `None` means
    /// it waits indefinitely.
    #[serde(default)]
    pub schedule_timeout_seconds: Option<u64>,
    /// The current attempt number. 0 is the initial execution.
    pub attempt: u32,
    /// The rate-limit bucket key to acquire a token from before dispatching.
    /// `None` means no rate limiting applies to this task. When present but
    /// no bucket with this key is registered in the dispatcher's
    /// [`RateLimiter`](crate::rate_limit::RateLimiter), the call proceeds
    /// unconditionally.
    #[serde(default)]
    pub rate_key: Option<String>,
    /// The concurrency-limit bucket key. When present, the dispatcher acquires
    /// one slot from the [`ConcurrencyLimiter`](crate::rate_limit::ConcurrencyLimiter)
    /// before running the activity. Only applies to synchronous tiers.
    #[serde(default)]
    pub concurrency_key: Option<String>,
}

/// Reads the keyword arguments out of a `(run-activity :k v ...)` list.
///
/// Returns `None` if `items` is not a recognized opaque form. The head symbol
/// determines the [`ActivityKind`]; the remaining elements are `:keyword value`
/// pairs. An odd trailing element, or a non-keyword where a key is expected, is
/// a [`EngineError::MalformedActivity`].
pub fn parse_activity_form(
    items: &[Expr],
    execution_id: ExecutionId,
) -> Result<Option<ActivityTask>, EngineError> {
    let Some(Expr::Symbol(head)) = items.first() else {
        return Ok(None);
    };
    let kind = match head.as_str() {
        "run-activity" => ActivityKind::Activity,
        "run-subprocess" => ActivityKind::Subprocess,
        "sleep-until" => ActivityKind::Sleep,
        "save-result" => ActivityKind::SaveResult,
        "run-workflow" => ActivityKind::RunWorkflow,
        "report-progress" => ActivityKind::ReportProgress,
        "append-result" => ActivityKind::AppendResult,
        _ => return Ok(None),
    };

    let kwargs = parse_kwargs(&items[1..])?;

    let activity_id = match kwargs.get("activity-id") {
        Some(Expr::String(s)) => Uuid::parse_str(s)
            .map_err(|e| EngineError::MalformedActivity(format!("bad :activity-id: {e}")))?,
        Some(other) => {
            return Err(EngineError::MalformedActivity(format!(
                ":activity-id must be a string, got {other}"
            )))
        }
        // Missing id: the caller must run assign_activity_ids first.
        None => {
            return Err(EngineError::MalformedActivity(
                "run-activity form has no :activity-id; assign ids before parsing".into(),
            ))
        }
    };

    let parent_id = match kwargs.get("parent-id") {
        Some(Expr::String(s)) => Some(
            Uuid::parse_str(s)
                .map_err(|e| EngineError::MalformedActivity(format!("bad :parent-id: {e}")))?,
        ),
        Some(other) => {
            return Err(EngineError::MalformedActivity(format!(
                ":parent-id must be a string, got {other}"
            )))
        }
        None => None,
    };

    // `:name` is required for activities, subprocesses, and run-workflow.
    // Sleeps, save-result, report-progress, and append-result carry synthetic names.
    let name = match kwargs.get("name") {
        Some(Expr::String(s)) => s.clone(),
        Some(other) => {
            return Err(EngineError::MalformedActivity(format!(
                ":name must be a string, got {other}"
            )))
        }
        None => match kind {
            ActivityKind::Sleep => "sleep-until".to_string(),
            ActivityKind::SaveResult => "save-result".to_string(),
            ActivityKind::ReportProgress => "report-progress".to_string(),
            ActivityKind::AppendResult => "append-result".to_string(),
            _ => {
                return Err(EngineError::MalformedActivity(
                    "run-activity / run-workflow form is missing :name".into(),
                ))
            }
        },
    };

    // All user-facing task kinds (Activity, Subprocess, RunWorkflow) store args
    // as {"args": {...}} so every consumer has a uniform shape to read from.
    // The internal-only kinds (Sleep, SaveResult, etc.) keep their own encodings
    // because they are handled inline before dispatch and never leave the engine.
    let args = match kwargs.get("args") {
        Some(e) => {
            let raw = expr_to_value(e)?;
            match kind {
                ActivityKind::Activity | ActivityKind::Subprocess => {
                    serde_json::json!({"args": raw})
                }
                ActivityKind::RunWorkflow => {
                    let deadline = match kwargs.get("deadline-seconds") {
                        Some(Expr::Number(n)) if *n > 0.0 => serde_json::json!(n),
                        _ => serde_json::Value::Null,
                    };
                    serde_json::json!({"args": raw, "deadline_seconds": deadline})
                }
                _ => raw,
            }
        }
        None => {
            match kind {
                ActivityKind::Sleep => {
                    // Fold timing keywords into the args map so the timer
                    // layer can read them uniformly.
                    let mut map = serde_json::Map::new();
                    if let Some(e) = kwargs.get("seconds") {
                        map.insert("seconds".into(), expr_to_value(e)?);
                    }
                    if let Some(e) = kwargs.get("timestamp") {
                        map.insert("timestamp".into(), expr_to_value(e)?);
                    }
                    serde_json::Value::Object(map)
                }
                ActivityKind::SaveResult | ActivityKind::AppendResult => {
                    // `:key` and `:value` are required for both save-result and append-result.
                    let key = match kwargs.get("key") {
                        Some(Expr::String(s)) => serde_json::json!(s),
                        Some(other) => {
                            return Err(EngineError::MalformedActivity(format!(
                                ":key must be a string, got {other}"
                            )))
                        }
                        None => {
                            return Err(EngineError::MalformedActivity(
                                "save-result / append-result form is missing :key".into(),
                            ))
                        }
                    };
                    let value = match kwargs.get("value") {
                        Some(e) => expr_to_value(e)?,
                        None => {
                            return Err(EngineError::MalformedActivity(
                                "save-result / append-result form is missing :value".into(),
                            ))
                        }
                    };
                    serde_json::json!({"key": key, "value": value})
                }
                ActivityKind::ReportProgress => {
                    // `:done` and `:total` are required; `:label` is optional.
                    let done = match kwargs.get("done") {
                        Some(Expr::Number(n)) if *n >= 0.0 => *n as u64,
                        Some(other) => {
                            return Err(EngineError::MalformedActivity(format!(
                                "report-progress :done must be a non-negative number, got {other}"
                            )))
                        }
                        None => {
                            return Err(EngineError::MalformedActivity(
                                "report-progress form is missing :done".into(),
                            ))
                        }
                    };
                    let total = match kwargs.get("total") {
                        Some(Expr::Number(n)) if *n >= 0.0 => *n as u64,
                        Some(other) => {
                            return Err(EngineError::MalformedActivity(format!(
                                "report-progress :total must be a non-negative number, got {other}"
                            )))
                        }
                        None => {
                            return Err(EngineError::MalformedActivity(
                                "report-progress form is missing :total".into(),
                            ))
                        }
                    };
                    let label = match kwargs.get("label") {
                        Some(Expr::String(s)) => serde_json::json!(s),
                        Some(_) => serde_json::Value::Null,
                        None => serde_json::Value::Null,
                    };
                    serde_json::json!({"done": done, "total": total, "label": label})
                }
                ActivityKind::RunWorkflow => {
                    // `:args` is optional; omitting it means an empty map.
                    let deadline = match kwargs.get("deadline-seconds") {
                        Some(Expr::Number(n)) if *n > 0.0 => serde_json::json!(n),
                        _ => serde_json::Value::Null,
                    };
                    serde_json::json!({"args": {}, "deadline_seconds": deadline})
                }
                ActivityKind::Activity | ActivityKind::Subprocess => {
                    serde_json::json!({"args": {}})
                }
            }
        }
    };

    let cache_key = match kwargs.get("cache-key") {
        Some(Expr::String(s)) => Some(s.clone()),
        Some(other) => {
            return Err(EngineError::MalformedActivity(format!(
                ":cache-key must be a string, got {other}"
            )))
        }
        None => None,
    };

    let ttl_seconds = opt_u64(&kwargs, "ttl-seconds")?;
    let timeout_seconds = opt_u64(&kwargs, "timeout-seconds")?;
    let lease_seconds = opt_u64(&kwargs, "lease-seconds")?;
    let schedule_timeout_seconds = opt_u64(&kwargs, "schedule-timeout-seconds")?;

    let retry_policy = match kwargs.get("retry-policy") {
        Some(e) => Some(parse_retry_policy(e)?),
        None => None,
    };

    let rate_key = match kwargs.get("rate-key") {
        Some(Expr::String(s)) => Some(s.clone()),
        Some(other) => {
            return Err(EngineError::MalformedActivity(format!(
                ":rate-key must be a string, got {other}"
            )))
        }
        None => None,
    };

    let concurrency_key = match kwargs.get("concurrency-key") {
        Some(Expr::String(s)) => Some(s.clone()),
        Some(other) => {
            return Err(EngineError::MalformedActivity(format!(
                ":concurrency-key must be a string, got {other}"
            )))
        }
        None => None,
    };

    Ok(Some(ActivityTask {
        activity_id,
        parent_id,
        execution_id,
        kind,
        name,
        args,
        cache_key,
        ttl_seconds,
        retry_policy,
        timeout_seconds,
        lease_seconds,
        schedule_timeout_seconds,
        attempt: 0,
        rate_key,
        concurrency_key,
    }))
}

/// Collects `:keyword value` pairs into a map keyed by the keyword's name.
fn parse_kwargs(rest: &[Expr]) -> Result<std::collections::HashMap<String, Expr>, EngineError> {
    let mut map = std::collections::HashMap::new();
    let mut i = 0;
    while i < rest.len() {
        let key = match &rest[i] {
            Expr::Keyword(k) => k.clone(),
            other => {
                return Err(EngineError::MalformedActivity(format!(
                    "expected a keyword argument, got {other}"
                )))
            }
        };
        let value = rest
            .get(i + 1)
            .ok_or_else(|| EngineError::MalformedActivity(format!(":{key} has no value")))?;
        map.insert(key, value.clone());
        i += 2;
    }
    Ok(map)
}

/// Parses an optional `:keyword <non-negative number>` into a `u64`.
fn opt_u64(
    kwargs: &std::collections::HashMap<String, Expr>,
    key: &str,
) -> Result<Option<u64>, EngineError> {
    match kwargs.get(key) {
        None => Ok(None),
        Some(Expr::Number(n)) if *n >= 0.0 => Ok(Some(*n as u64)),
        Some(other) => Err(EngineError::MalformedActivity(format!(
            ":{key} must be a non-negative number, got {other}"
        ))),
    }
}

/// Parses a `:retry-policy {...}` map into a [`RetryPolicy`], falling back to
/// defaults for any field the workflow omits.
fn parse_retry_policy(e: &Expr) -> Result<RetryPolicy, EngineError> {
    let value = expr_to_value(e)?;
    let obj = value
        .as_object()
        .ok_or_else(|| EngineError::MalformedActivity(":retry-policy must be a map".into()))?;
    let mut policy = RetryPolicy::default();
    if let Some(v) = obj.get("initial-interval").and_then(|v| v.as_f64()) {
        policy.initial_interval_seconds = v;
    }
    if let Some(v) = obj.get("backoff-coefficient").and_then(|v| v.as_f64()) {
        policy.backoff_coefficient = v;
    }
    if let Some(v) = obj.get("maximum-interval").and_then(|v| v.as_f64()) {
        policy.maximum_interval_seconds = v;
    }
    // Numbers come through as f64 (Trongoscript has no integer type), so read
    // max-attempts as a float and round rather than expecting `as_u64`.
    if let Some(v) = obj.get("max-attempts").and_then(|v| v.as_f64()) {
        policy.maximum_attempts = v.round() as u32;
    }
    if let Some(arr) = obj.get("non-retryable").and_then(|v| v.as_array()) {
        policy.non_retryable_error_types = arr
            .iter()
            .filter_map(|v| v.as_str().map(String::from))
            .collect();
    }
    Ok(policy)
}

/// Converts an `Expr` (assumed already reduced to a literal by partial eval)
/// into a `serde_json::Value`. Symbols and unreduced forms are an error here:
/// a well-formed activity argument is always a literal at dispatch time.
pub fn expr_to_value(e: &Expr) -> Result<serde_json::Value, EngineError> {
    match e {
        Expr::Nil => Ok(serde_json::Value::Null),
        Expr::Bool(b) => Ok(serde_json::json!(b)),
        Expr::Number(n) => Ok(serde_json::json!(n)),
        Expr::String(s) | Expr::Keyword(s) => Ok(serde_json::json!(s)),
        Expr::Vector(items) | Expr::List(items) => {
            let arr: Result<Vec<_>, _> = items.iter().map(expr_to_value).collect();
            Ok(serde_json::Value::Array(arr?))
        }
        Expr::Map(pairs) => {
            let mut map = serde_json::Map::new();
            for (k, v) in pairs {
                let key = match k {
                    Expr::String(s) | Expr::Keyword(s) => s.clone(),
                    other => other.to_string(),
                };
                map.insert(key, expr_to_value(v)?);
            }
            Ok(serde_json::Value::Object(map))
        }
        Expr::Symbol(s) => Err(EngineError::MalformedActivity(format!(
            "activity argument contains unresolved symbol `{s}`"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use trongoscript_parser::parse_expr;

    fn parse_form(src: &str) -> ActivityTask {
        let expr = parse_expr(src).expect("parse");
        let items = match &expr {
            Expr::List(items) => items.as_slice(),
            _ => panic!("expected list"),
        };
        let eid = ExecutionId::new();
        parse_activity_form(items, eid)
            .expect("no parse error")
            .expect("recognized form")
    }

    /// When `run-workflow` is given an explicit `:args` map, the task's args
    /// must still be wrapped as `{"args": {...}, "deadline_seconds": ...}` so
    /// that `advance.rs` can extract them with `.get("args")`. Without the fix,
    /// the raw map is stored flat and both workflow params resolve to null.
    #[test]
    fn run_workflow_with_explicit_args_wraps_correctly() {
        let src = r#"(run-workflow :activity-id "00000000-0000-0000-0000-000000000001"
                                   :name "child-workflow"
                                   :args {:user-id "u1" :mode "fast"})"#;
        let task = parse_form(src);
        assert_eq!(task.kind, ActivityKind::RunWorkflow);
        // args must have the wrapping envelope
        assert_eq!(
            task.args["args"],
            serde_json::json!({"user-id": "u1", "mode": "fast"}),
            "inner args must be under the 'args' key"
        );
        assert!(
            task.args.get("deadline_seconds").is_some(),
            "deadline_seconds key must be present"
        );
    }

    /// Companion: `run-workflow` with no `:args` must still wrap correctly.
    #[test]
    fn run_workflow_without_args_wraps_correctly() {
        let src = r#"(run-workflow :activity-id "00000000-0000-0000-0000-000000000002"
                                   :name "spider")"#;
        let task = parse_form(src);
        assert_eq!(task.kind, ActivityKind::RunWorkflow);
        assert_eq!(task.args["args"], serde_json::json!({}));
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
