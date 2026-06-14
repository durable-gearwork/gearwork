//! Deciding what to do when an activity fails.
//!
//! A failure is not automatically terminal. The retry policy decides: a
//! retryable error with attempts left schedules a retry after a backoff delay; a
//! non-retryable error, or an exhausted one, fails the activity permanently and
//! surfaces an error literal into the workflow so it can route around the
//! failure. This module is the pure decision logic; the runtime carries it out.

use std::time::Duration;

use crate::activity::ActivityError;
use crate::retry::{error_literal, is_retryable, next_interval, RetryPolicy};

/// What should happen after an activity failure.
#[derive(Debug, Clone, PartialEq)]
pub enum FailureDecision {
    /// Retry the activity after `delay`, as attempt number `attempt`.
    Retry {
        /// The delay before the retry fires.
        delay: Duration,
        /// The attempt number this retry represents.
        attempt: u32,
    },
    /// Fail permanently; inject `error_value` as the activity's result so the
    /// workflow can handle it.
    Permanent {
        /// The error literal to substitute for the activity in the residual AST.
        error_value: serde_json::Value,
    },
}

/// Decides the fate of a failed activity.
///
/// `attempt` is the attempt that just failed (0 = the original execution). A
/// retryable error schedules attempt `attempt + 1` if the policy still permits
/// it; otherwise — non-retryable, or out of attempts — the activity fails
/// permanently and an error literal is produced.
pub fn decide(error: &ActivityError, policy: &RetryPolicy, attempt: u32) -> FailureDecision {
    if !is_retryable(error, policy) {
        return FailureDecision::Permanent {
            error_value: error_literal(error),
        };
    }
    let next_attempt = attempt + 1;
    match next_interval(policy, next_attempt) {
        Some(delay) => FailureDecision::Retry {
            delay,
            attempt: next_attempt,
        },
        None => FailureDecision::Permanent {
            error_value: error_literal(error),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn err(t: &str) -> ActivityError {
        ActivityError::new(t, "boom")
    }

    #[test]
    fn non_retryable_fails_immediately() {
        let policy = RetryPolicy {
            non_retryable_error_types: vec!["bad-request".into()],
            ..Default::default()
        };
        let d = decide(&err("bad-request"), &policy, 0);
        match d {
            FailureDecision::Permanent { error_value } => {
                assert_eq!(error_value["error"], serde_json::json!(true));
                assert_eq!(error_value["error-type"], serde_json::json!("bad-request"));
            }
            other => panic!("expected Permanent, got {other:?}"),
        }
    }

    #[test]
    fn retryable_schedules_a_retry() {
        let policy = RetryPolicy {
            initial_interval_seconds: 2.0,
            backoff_coefficient: 2.0,
            ..Default::default()
        };
        let d = decide(&err("timeout"), &policy, 0);
        assert_eq!(
            d,
            FailureDecision::Retry {
                delay: Duration::from_secs_f64(2.0),
                attempt: 1,
            }
        );
    }

    #[test]
    fn exhausted_attempts_fail_permanently() {
        let policy = RetryPolicy {
            maximum_attempts: 2,
            ..Default::default()
        };
        // `maximum_attempts` is total tries. With 2: the original (attempt 0)
        // plus retry 1 make two tries. When attempt 1 fails, the next try would
        // be the third — past the max — so the activity fails permanently.
        let d = decide(&err("timeout"), &policy, 1);
        assert!(matches!(d, FailureDecision::Permanent { .. }));
        // And retry 1 itself is still scheduled after the original fails.
        assert!(matches!(
            decide(&err("timeout"), &policy, 0),
            FailureDecision::Retry { attempt: 1, .. }
        ));
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
