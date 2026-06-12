//! Retry policy: how a failed activity is re-attempted.
//!
//! The policy and [`next_interval`] are defined here in Phase 3 because the
//! engine's data model references them everywhere. Phase 7 wires them into the
//! actual failure-handling path; the types and the math live here so both
//! phases share one definition.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::activity::ActivityError;

/// Per-activity retry configuration.
///
/// A retry loop without bounded backoff hammers a struggling service and turns
/// a blip into an outage. This policy bounds both the interval (exponential
/// backoff with a ceiling) and the attempt count, and lets a workflow declare
/// error types that should never be retried.
/// Deserialization fills omitted fields from [`Default`], so a TOML activity
/// definition can override just `maximum_attempts` without restating the rest.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RetryPolicy {
    /// Delay before the first retry, in seconds.
    pub initial_interval_seconds: f64,
    /// Multiplier applied to the interval after each failed attempt.
    pub backoff_coefficient: f64,
    /// Upper bound on any single retry interval, in seconds.
    pub maximum_interval_seconds: f64,
    /// Maximum number of retries. `0` means unlimited.
    pub maximum_attempts: u32,
    /// Error types that immediately fail the activity without retrying.
    pub non_retryable_error_types: Vec<String>,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            initial_interval_seconds: 1.0,
            backoff_coefficient: 2.0,
            maximum_interval_seconds: 100.0,
            maximum_attempts: 0,
            non_retryable_error_types: vec![],
        }
    }
}

/// Error types that are never retryable, regardless of policy.
///
/// A retry cannot conjure a definition for an undefined activity name, and a
/// 4xx response says the request itself was rejected — re-sending the same
/// request yields the same rejection. A schedule timeout means no worker
/// polled the queue in the allowed window — usually a misconfiguration, and
/// re-enqueueing onto the same unattended queue would only wait again.
pub const INTRINSIC_NON_RETRYABLE_ERROR_TYPES: &[&str] =
    &["unknown-activity", "http-client-error", "schedule-timeout"];

/// Whether an error is retryable under a policy.
///
/// An error is retryable unless its `error_type` is intrinsically
/// non-retryable (see [`INTRINSIC_NON_RETRYABLE_ERROR_TYPES`]) or appears in
/// the policy's `non_retryable_error_types`. Classifying an error as
/// non-retryable stops Gearwork from wasting machine time on a failure that
/// will never succeed.
pub fn is_retryable(error: &ActivityError, policy: &RetryPolicy) -> bool {
    !INTRINSIC_NON_RETRYABLE_ERROR_TYPES.contains(&error.error_type.as_str())
        && !policy.non_retryable_error_types.contains(&error.error_type)
}

/// Builds the error literal that replaces a permanently-failed activity in the
/// residual AST, so a workflow can test it with `(get result :error)`.
///
/// Shape: `{:error true :error-type "..." :message "..."}`.
pub fn error_literal(error: &ActivityError) -> serde_json::Value {
    serde_json::json!({
        "error": true,
        "error-type": error.error_type,
        "message": error.message,
    })
}

/// Computes the delay before the next retry, or `None` when retries are
/// exhausted.
///
/// `attempt` is the number of the retry being scheduled: attempt 1 is the first
/// retry (attempt 0 was the original execution). The raw interval is
/// `initial * coefficient^(attempt - 1)`, capped at `maximum_interval_seconds`.
pub fn next_interval(policy: &RetryPolicy, attempt: u32) -> Option<Duration> {
    if policy.maximum_attempts > 0 && attempt > policy.maximum_attempts {
        return None;
    }
    let exp = (attempt as i32 - 1).max(0);
    let raw = policy.initial_interval_seconds * policy.backoff_coefficient.powi(exp);
    let capped = raw.min(policy.maximum_interval_seconds).max(0.0);
    Some(Duration::from_secs_f64(capped))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intrinsic_error_types_are_never_retryable() {
        // Even the most permissive policy cannot make these retryable.
        let policy = RetryPolicy::default();
        for t in INTRINSIC_NON_RETRYABLE_ERROR_TYPES {
            let e = ActivityError::new(*t, "boom");
            assert!(!is_retryable(&e, &policy), "{t} must not be retryable");
        }
        // An ordinary error under the same policy still is.
        assert!(is_retryable(&ActivityError::new("timeout", "boom"), &policy));
    }

    #[test]
    fn unlimited_attempts_never_exhausts() {
        let p = RetryPolicy::default();
        assert!(next_interval(&p, 1).is_some());
        assert!(next_interval(&p, 1000).is_some());
    }

    #[test]
    fn exhausts_past_maximum_attempts() {
        let p = RetryPolicy {
            maximum_attempts: 3,
            ..Default::default()
        };
        assert!(next_interval(&p, 3).is_some());
        assert!(next_interval(&p, 4).is_none());
    }

    #[test]
    fn backoff_is_exponential_and_capped() {
        let p = RetryPolicy {
            initial_interval_seconds: 1.0,
            backoff_coefficient: 2.0,
            maximum_interval_seconds: 5.0,
            ..Default::default()
        };
        assert_eq!(next_interval(&p, 1), Some(Duration::from_secs_f64(1.0)));
        assert_eq!(next_interval(&p, 2), Some(Duration::from_secs_f64(2.0)));
        assert_eq!(next_interval(&p, 3), Some(Duration::from_secs_f64(4.0)));
        // 8.0 would exceed the 5.0 cap.
        assert_eq!(next_interval(&p, 4), Some(Duration::from_secs_f64(5.0)));
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
