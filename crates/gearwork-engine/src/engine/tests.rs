use trongoscript::eval::EvalConfig;

use gearwork_storage::{ExecutionId, ExecutionState, Store, WorkflowEvent};

use crate::definition::ActivityRegistry;
use crate::retry::RetryPolicy;

use super::digest::HistoryDigest;
use super::residualize::{residualize, residualize_with_digest};
use super::types::ResidualizeOutcome;

fn temp_store() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Store::open(dir.path()).expect("open");
    (dir, store)
}

fn default_config() -> EvalConfig {
    EvalConfig::new()
}

/// An empty registry, for tests where no activity definitions apply.
fn no_defs() -> ActivityRegistry {
    ActivityRegistry::new()
}

/// Starts an execution from source and returns its id.
fn start(store: &Store, source: &str) -> ExecutionId {
    let id = ExecutionId::new();
    let state = ExecutionState::new(id, "test-wf", chrono::Utc::now());
    store.put_execution(&state).expect("put");
    store
        .append_event(
            &id,
            &WorkflowEvent::WorkflowStarted {
                workflow_id: "test-wf".into(),
                source: source.into(),
            },
        )
        .expect("append started");
    id
}

#[tokio::test]
async fn pure_workflow_reduces_in_one_pass() {
    let (_dir, store) = temp_store();
    let id = start(&store, "(let [x (+ 1 2)] x)");
    let outcome = residualize(&store, &id, &default_config, &no_defs())
        .await
        .expect("residualize");
    match outcome {
        ResidualizeOutcome::Completed { result } => {
            assert_eq!(result, serde_json::json!(3));
        }
        other => panic!("expected Completed, got {other:?}"),
    }
}

#[tokio::test]
async fn single_activity_suspends_with_one_task() {
    let (_dir, store) = temp_store();
    let id = start(&store, r#"(run-activity :name "Foo" :args {})"#);
    let outcome = residualize(&store, &id, &default_config, &no_defs())
        .await
        .expect("residualize");
    match outcome {
        ResidualizeOutcome::Suspended { tasks, .. } => {
            assert_eq!(tasks.len(), 1);
            assert_eq!(tasks[0].name, "Foo");
        }
        other => panic!("expected Suspended, got {other:?}"),
    }
}

#[tokio::test]
async fn if_dispatches_only_the_live_branch() {
    let (_dir, store) = temp_store();
    let id = start(
        &store,
        r#"(if true (run-activity :name "A") (run-activity :name "B"))"#,
    );
    let outcome = residualize(&store, &id, &default_config, &no_defs())
        .await
        .expect("residualize");
    match outcome {
        ResidualizeOutcome::Suspended { tasks, .. } => {
            assert_eq!(tasks.len(), 1);
            assert_eq!(tasks[0].name, "A");
        }
        other => panic!("expected Suspended, got {other:?}"),
    }
}

#[tokio::test]
async fn second_pass_with_injected_result_completes() {
    let (_dir, store) = temp_store();
    let id = start(&store, r#"(run-activity :name "Foo" :args {})"#);
    // First pass: suspend and learn the activity id.
    let outcome = residualize(&store, &id, &default_config, &no_defs())
        .await
        .expect("pass 1");
    let task = match outcome {
        ResidualizeOutcome::Suspended { tasks, .. } => tasks.into_iter().next().expect("a task"),
        other => panic!("expected Suspended, got {other:?}"),
    };
    // Complete the activity in history.
    store
        .append_event(
            &id,
            &WorkflowEvent::ActivityCompleted {
                activity_id: task.activity_id,
                result: serde_json::json!(42),
            },
        )
        .expect("complete");
    // Second pass: the injected result reduces the workflow.
    let outcome = residualize(&store, &id, &default_config, &no_defs())
        .await
        .expect("pass 2");
    match outcome {
        ResidualizeOutcome::Completed { result } => {
            assert_eq!(result, serde_json::json!(42));
        }
        other => panic!("expected Completed, got {other:?}"),
    }
}

use gearwork_storage::ActivityError as StorageActivityError;

/// Suspends a single-activity workflow and returns its activity id.
async fn suspend_one(store: &Store, source: &str) -> (ExecutionId, uuid::Uuid) {
    let id = start(store, source);
    let outcome = residualize(store, &id, &default_config, &no_defs())
        .await
        .expect("pass 1");
    let aid = match outcome {
        ResidualizeOutcome::Suspended { tasks, .. } => {
            tasks.into_iter().next().expect("a task").activity_id
        }
        other => panic!("expected Suspended, got {other:?}"),
    };
    (id, aid)
}

#[tokio::test]
async fn retryable_failure_schedules_a_retry() {
    let (_dir, store) = temp_store();
    let src = r#"(run-activity :name "Flaky" :retry-policy {:initial-interval 3 :max-attempts 5})"#;
    let (id, aid) = suspend_one(&store, src).await;
    // The activity fails once with a retryable error.
    store
        .append_event(
            &id,
            &WorkflowEvent::ActivityFailed {
                activity_id: aid,
                error: StorageActivityError::new("timeout", "slow"),
            },
        )
        .expect("fail");
    let outcome = residualize(&store, &id, &default_config, &no_defs())
        .await
        .expect("pass 2");
    match outcome {
        ResidualizeOutcome::Suspended { retries, .. } => {
            assert_eq!(retries.len(), 1);
            assert_eq!(retries[0].activity_id, aid);
            assert_eq!(retries[0].attempt, 1);
            assert_eq!(retries[0].delay, std::time::Duration::from_secs_f64(3.0));
        }
        other => panic!("expected Suspended with a retry, got {other:?}"),
    }
}

/// Builds a registry with one queue-backed definition carrying a default
/// retry policy.
fn registry_with_policy(name: &str, policy: RetryPolicy) -> ActivityRegistry {
    use crate::definition::{ActivityDefinition, ActivitySpec};
    let mut registry = ActivityRegistry::new();
    registry
        .insert(
            name,
            ActivityDefinition {
                spec: ActivitySpec::Queue {
                    queue: "work".into(),
                },
                timeout_seconds: None,
                ttl_seconds: None,
                lease_seconds: None,
                schedule_timeout_seconds: None,
                retry_policy: Some(policy),
                rate_limit: None,
                concurrency_limit: None,
                auto_cache: None,
                log_stdout: false,
                log_stderr: true,
            },
        )
        .expect("insert");
    registry
}

#[tokio::test]
async fn definition_retry_policy_applies_when_form_has_none() {
    let (_dir, store) = temp_store();
    // The form sets no :retry-policy; the definition's governs.
    let (id, aid) = suspend_one(&store, r#"(run-activity :name "Flaky")"#).await;
    let registry = registry_with_policy(
        "Flaky",
        RetryPolicy {
            initial_interval_seconds: 7.0,
            ..Default::default()
        },
    );
    store
        .append_event(
            &id,
            &WorkflowEvent::ActivityFailed {
                activity_id: aid,
                error: StorageActivityError::new("timeout", "slow"),
            },
        )
        .expect("fail");
    let outcome = residualize(&store, &id, &default_config, &registry)
        .await
        .expect("pass 2");
    match outcome {
        ResidualizeOutcome::Suspended { retries, .. } => {
            assert_eq!(retries.len(), 1);
            assert_eq!(retries[0].delay, std::time::Duration::from_secs_f64(7.0));
        }
        other => panic!("expected Suspended with a retry, got {other:?}"),
    }
}

#[tokio::test]
async fn form_retry_policy_overrides_the_definition_default() {
    let (_dir, store) = temp_store();
    let src = r#"(run-activity :name "Flaky" :retry-policy {:initial-interval 2})"#;
    let (id, aid) = suspend_one(&store, src).await;
    let registry = registry_with_policy(
        "Flaky",
        RetryPolicy {
            initial_interval_seconds: 7.0,
            ..Default::default()
        },
    );
    store
        .append_event(
            &id,
            &WorkflowEvent::ActivityFailed {
                activity_id: aid,
                error: StorageActivityError::new("timeout", "slow"),
            },
        )
        .expect("fail");
    let outcome = residualize(&store, &id, &default_config, &registry)
        .await
        .expect("pass 2");
    match outcome {
        ResidualizeOutcome::Suspended { retries, .. } => {
            assert_eq!(retries[0].delay, std::time::Duration::from_secs_f64(2.0));
        }
        other => panic!("expected Suspended with a retry, got {other:?}"),
    }
}

#[tokio::test]
async fn non_retryable_failure_injects_error_literal() {
    let (_dir, store) = temp_store();
    // The workflow extracts :error from the activity result.
    let src =
        r#"(get (run-activity :name "Bad" :retry-policy {:non-retryable ["bad-request"]}) :error)"#;
    let (id, aid) = suspend_one(&store, src).await;
    store
        .append_event(
            &id,
            &WorkflowEvent::ActivityFailed {
                activity_id: aid,
                error: StorageActivityError::new("bad-request", "nope"),
            },
        )
        .expect("fail");
    // No retry is scheduled; the error literal reduces the workflow.
    let outcome = residualize(&store, &id, &default_config, &no_defs())
        .await
        .expect("pass 2");
    match outcome {
        ResidualizeOutcome::Completed { result } => {
            // (get error-literal :error) → true
            assert_eq!(result, serde_json::json!(true));
        }
        other => panic!("expected Completed with the error literal, got {other:?}"),
    }
}

#[tokio::test]
async fn exhausted_retries_fail_permanently_with_error_literal() {
    let (_dir, store) = temp_store();
    let src = r#"(get (run-activity :name "Flaky" :retry-policy {:max-attempts 2}) :error-type)"#;
    let (id, aid) = suspend_one(&store, src).await;
    // max-attempts 2 = two total tries. Recording three failures is past the
    // exhaustion point (the retry after attempt 1 is already refused), so the
    // activity is permanently failed and its error literal is injected.
    for _ in 0..3 {
        store
            .append_event(
                &id,
                &WorkflowEvent::ActivityFailed {
                    activity_id: aid,
                    error: StorageActivityError::new("timeout", "slow"),
                },
            )
            .expect("fail");
    }
    let outcome = residualize(&store, &id, &default_config, &no_defs())
        .await
        .expect("final pass");
    match outcome {
        ResidualizeOutcome::Completed { result } => {
            assert_eq!(result, serde_json::json!("timeout"));
        }
        other => panic!("expected Completed with the error literal, got {other:?}"),
    }
}

// --- Incremental history digest -----------------------------------------

/// A digest reused across passes must produce the same outcome as the
/// from-scratch path. This is the correctness contract for the O(n²) fix:
/// folding only the tail each turn cannot change what residualization decides.
#[tokio::test]
async fn reused_digest_matches_from_scratch() {
    let (_dir, store) = temp_store();
    let id = start(&store, r#"(run-activity :name "Foo" :args {})"#);

    let mut digest = HistoryDigest::default();
    // Pass 1 with the persistent digest: suspends on the activity.
    let outcome = residualize_with_digest(&store, &id, &default_config, &no_defs(), &mut digest)
        .await
        .expect("pass 1");
    let aid = match outcome {
        ResidualizeOutcome::Suspended { tasks, .. } => {
            tasks.into_iter().next().expect("a task").activity_id
        }
        other => panic!("expected Suspended, got {other:?}"),
    };

    store
        .append_event(
            &id,
            &WorkflowEvent::ActivityCompleted {
                activity_id: aid,
                result: serde_json::json!(42),
            },
        )
        .expect("complete");

    // Pass 2 reuses the same digest — it folds only the new completion event,
    // yet must reach the same Completed outcome the full-scan path would.
    let outcome = residualize_with_digest(&store, &id, &default_config, &no_defs(), &mut digest)
        .await
        .expect("pass 2");
    match outcome {
        ResidualizeOutcome::Completed { result } => assert_eq!(result, serde_json::json!(42)),
        other => panic!("expected Completed, got {other:?}"),
    }
}

/// The digest's scheduled-id set must survive across passes so an activity that
/// is already in flight is never dispatched a second time. Re-running the same
/// suspended pass with the same digest yields zero new tasks and writes no
/// duplicate scheduling event.
#[tokio::test]
async fn reused_digest_does_not_reschedule() {
    let (_dir, store) = temp_store();
    let id = start(&store, r#"(run-activity :name "Foo" :args {})"#);
    let mut digest = HistoryDigest::default();

    let first = residualize_with_digest(&store, &id, &default_config, &no_defs(), &mut digest)
        .await
        .expect("pass 1");
    let tasks = match first {
        ResidualizeOutcome::Suspended { tasks, .. } => tasks,
        other => panic!("expected Suspended, got {other:?}"),
    };
    assert_eq!(tasks.len(), 1, "first pass dispatches the activity once");

    // No new history, same digest: the activity is already scheduled, so the
    // second pass must dispatch nothing.
    let second = residualize_with_digest(&store, &id, &default_config, &no_defs(), &mut digest)
        .await
        .expect("pass 2");
    match second {
        ResidualizeOutcome::Suspended { tasks, .. } => {
            assert!(
                tasks.is_empty(),
                "must not re-dispatch a scheduled activity"
            );
        }
        other => panic!("expected Suspended, got {other:?}"),
    }

    // History carries exactly one ActivityScheduled event — no duplicate write.
    let scheduled = store
        .read_history(&id)
        .expect("history")
        .into_iter()
        .filter(|(_, e)| matches!(e, WorkflowEvent::ActivityScheduled { .. }))
        .count();
    assert_eq!(scheduled, 1);
}
