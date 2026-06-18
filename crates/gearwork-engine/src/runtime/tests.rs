use std::sync::Arc;

use chrono::Utc;
use tokio::sync::mpsc::Receiver;
use tokio::sync::Mutex;
use trongoscript::eval::EvalConfig;

use gearwork_storage::{ExecutionStatus, Store, WorkflowEvent};

use crate::dispatcher::ActivityDispatcher;
use crate::events::EngineEvent;
use crate::timer::TimerWheel;

use super::{ConfigFactory, WorkflowRuntime};

fn runtime() -> (tempfile::TempDir, WorkflowRuntime, Receiver<EngineEvent>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(Store::open(dir.path()).expect("open"));
    let (tx, rx) = tokio::sync::mpsc::channel(64);
    let mut dispatcher = ActivityDispatcher::new(store.clone());
    dispatcher.register_builtin("double", |args| {
        let n = args.get("n").and_then(|v| v.as_f64()).unwrap_or(0.0);
        Ok(serde_json::json!(n * 2.0))
    });
    let wheel = Arc::new(Mutex::new(TimerWheel::new(Utc::now())));
    let config: ConfigFactory = Arc::new(EvalConfig::new);
    let rt = WorkflowRuntime::new(store, Arc::new(dispatcher), wheel, config, tx);
    (dir, rt, rx)
}

#[tokio::test]
async fn advance_runs_a_builtin_workflow_to_completion() {
    let (_dir, rt, mut rx) = runtime();
    let id = rt
        .start_workflow(
            "w".into(),
            r#"(run-activity :name "double" :args {:n 21})"#.into(),
        )
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;
    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
}

#[tokio::test]
async fn advance_handles_a_pure_workflow() {
    let (_dir, rt, _rx) = runtime();
    let id = rt
        .start_workflow("w".into(), "(+ 1 2 3)".into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    let history = rt.store().read_history(&id).expect("history");
    let completed = history.iter().any(|(_, e)| {
        matches!(e, WorkflowEvent::WorkflowCompleted { result } if *result == serde_json::json!(6))
    });
    assert!(completed, "pure workflow should complete with 6");
}

#[tokio::test]
async fn failing_activity_retries_then_succeeds() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(Store::open(dir.path()).expect("open"));
    let (tx, mut rx) = tokio::sync::mpsc::channel(64);
    let mut dispatcher = ActivityDispatcher::new(store.clone());
    // Fail the first attempt, succeed thereafter.
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_inner = calls.clone();
    dispatcher.register_builtin("flaky", move |_| {
        let n = calls_inner.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            Err(crate::activity::ActivityError::new(
                "timeout",
                "first attempt fails",
            ))
        } else {
            Ok(serde_json::json!("ok"))
        }
    });
    let wheel = Arc::new(Mutex::new(TimerWheel::new(Utc::now())));
    let config: ConfigFactory = Arc::new(EvalConfig::new);
    let rt = WorkflowRuntime::new(
        store.clone(),
        Arc::new(dispatcher),
        wheel.clone(),
        config,
        tx,
    );

    // A short retry interval so the test does not wait long.
    let src =
        r#"(run-activity :name "flaky" :retry-policy {:initial-interval 0.05 :max-attempts 3})"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");

    // The first attempt failed and scheduled a retry. Drain the channel and
    // tick the wheel until the retry fires and the workflow completes.
    rt.drive_to_terminal(&mut rx, &id).await;
    assert!(
        calls.load(Ordering::SeqCst) >= 2,
        "activity should have re-run"
    );
}

#[tokio::test]
async fn unknown_activity_fails_without_retry_and_dead_letters() {
    let (_dir, rt, mut rx) = runtime();
    // No definition and no builtin named "nope": the activity fails
    // permanently (no retries, despite the default unlimited-attempt
    // policy) and the workflow receives the error literal.
    let id = rt
        .start_workflow("w".into(), r#"(run-activity :name "nope")"#.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let history = rt.store().read_history(&id).expect("history");
    let result = history.iter().find_map(|(_, e)| match e {
        WorkflowEvent::WorkflowCompleted { result } => Some(result.clone()),
        _ => None,
    });
    let result = result.expect("workflow should complete with the error literal");
    assert_eq!(result["error"], serde_json::json!(true));
    assert_eq!(result["error-type"], serde_json::json!("unknown-activity"));

    // The task was preserved on the dead-letter queue.
    let deq = rt
        .store()
        .dequeue_task(crate::dispatcher::ERROR_QUEUE)
        .expect("deq")
        .expect("a dead-lettered task");
    let record: serde_json::Value = serde_json::from_slice(&deq.payload).expect("parse");
    assert_eq!(record["task"]["name"], serde_json::json!("nope"));
}

#[tokio::test]
async fn sequential_activities_chain() {
    let (_dir, rt, mut rx) = runtime();
    // double(double(5).n) — feed the first result into the second.
    let src =
        r#"(run-activity :name "double" :args {:n (run-activity :name "double" :args {:n 5})})"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;
    let history = rt.store().read_history(&id).expect("history");
    let final_value = history.iter().find_map(|(_, e)| match e {
        WorkflowEvent::WorkflowCompleted { result } => Some(result.clone()),
        _ => None,
    });
    assert_eq!(final_value, Some(serde_json::json!(20)));
}

/// Builds a runtime whose only activity is queue-backed. The caller must
/// hold the returned receiver so engine notifications keep a live channel.
fn queue_runtime(
    def: crate::definition::ActivityDefinition,
) -> (tempfile::TempDir, WorkflowRuntime, Receiver<EngineEvent>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(Store::open(dir.path()).expect("open"));
    let (tx, rx) = tokio::sync::mpsc::channel(64);
    let mut registry = crate::definition::ActivityRegistry::new();
    registry.insert("remote", def).expect("insert");
    let dispatcher = ActivityDispatcher::new(store.clone()).with_registry(registry);
    let wheel = Arc::new(Mutex::new(TimerWheel::new(Utc::now())));
    let config: ConfigFactory = Arc::new(EvalConfig::new);
    let rt = WorkflowRuntime::new(store, Arc::new(dispatcher), wheel, config, tx);
    (dir, rt, rx)
}

fn queue_def() -> crate::definition::ActivityDefinition {
    crate::definition::ActivityDefinition {
        spec: crate::definition::ActivitySpec::Queue {
            queue: "work".into(),
        },
        timeout_seconds: None,
        ttl_seconds: None,
        lease_seconds: None,
        schedule_timeout_seconds: None,
        retry_policy: None,
        auto_cache: None,
        rate_limit: None,
        concurrency_limit: None,
        log_stdout: false,
        log_stderr: true,
    }
}

/// Queue dispatch now happens in the task spawned off `advance`, so a task is
/// not guaranteed to be on its queue the instant `advance` returns. Pump the
/// engine (timers + drained wakes) until a task appears on `queue`, then return
/// it. Panics after a bounded wait so a missing dispatch fails loudly.
async fn drain_until_queued(rt: &WorkflowRuntime, queue: &str) -> gearwork_storage::DequeuedTask {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        rt.process_timers().await.expect("timers");
        if let Some(task) = rt.store().dequeue_task(queue).expect("deq") {
            return task;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no task appeared on queue {queue}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn expired_lease_reclaims_the_task_and_requeues_it() {
    let (_dir, rt, _rx) = queue_runtime(queue_def());
    let src =
        r#"(run-activity :name "remote" :retry-policy {:initial-interval 0.01 :max-attempts 3})"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");

    // A "worker" polls the task and is granted a lease that lapses at once.
    // The queue dispatch runs in the spawned task, so pump until it appears.
    let deq = drain_until_queued(&rt, "work").await;
    let aid = deq.activity_id;
    rt.store()
        .put_lease(
            aid,
            &gearwork_storage::LeaseRecord {
                execution_id: id,
                queue_name: "work".into(),
                expires_at: Utc::now() - chrono::Duration::seconds(1),
                lease_seconds: 1,
            },
        )
        .expect("lease");

    // Arming an already-expired lease processes the expiry immediately:
    // the lease is gone, a worker-lost failure is recorded, and a retry
    // re-enqueues the task shortly after.
    rt.arm_lease_timer(id, aid, Utc::now() - chrono::Duration::seconds(1))
        .await
        .expect("arm");
    assert!(rt.store().get_lease(aid).expect("get").is_none());
    let history = rt.store().read_history(&id).expect("history");
    assert!(history.iter().any(|(_, e)| matches!(
        e,
        WorkflowEvent::ActivityFailed { error, .. } if error.error_type == "worker-lost"
    )));

    // Tick until the retry fires and the task is back in the queue.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        rt.process_timers().await.expect("timers");
        if let Some(requeued) = rt.store().dequeue_task("work").expect("deq") {
            assert_eq!(requeued.activity_id, aid, "the same activity is retried");
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "task was never re-enqueued"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn exhausted_worker_lost_retries_dead_letter_the_task() {
    let (_dir, rt, _rx) = queue_runtime(queue_def());
    // max-attempts 2 = two total tries: the first worker-lost failure schedules
    // the single retry; the second try's loss exhausts the policy. (Under the
    // documented contract `max-attempts 1` would mean no retry at all.)
    let src = r#"(get (run-activity :name "remote" :retry-policy {:initial-interval 0.01 :max-attempts 2}) :error-type)"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");

    let mut last_aid = None;
    // Lose two workers in a row.
    for _ in 0..2 {
        // Wait for the task to be available (the retry is on a timer).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let deq = loop {
            rt.process_timers().await.expect("timers");
            if let Some(deq) = rt.store().dequeue_task("work").expect("deq") {
                break deq;
            }
            assert!(std::time::Instant::now() < deadline, "task never appeared");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        };
        last_aid = Some(deq.activity_id);
        rt.store()
            .put_lease(
                deq.activity_id,
                &gearwork_storage::LeaseRecord {
                    execution_id: id,
                    queue_name: "work".into(),
                    expires_at: Utc::now() - chrono::Duration::seconds(1),
                    lease_seconds: 1,
                },
            )
            .expect("lease");
        rt.arm_lease_timer(
            id,
            deq.activity_id,
            Utc::now() - chrono::Duration::seconds(1),
        )
        .await
        .expect("arm");
    }

    // The workflow completed with the worker-lost error literal.
    let history = rt.store().read_history(&id).expect("history");
    let final_value = history.iter().find_map(|(_, e)| match e {
        WorkflowEvent::WorkflowCompleted { result } => Some(result.clone()),
        _ => None,
    });
    assert_eq!(final_value, Some(serde_json::json!("worker-lost")));

    // And the task was preserved on the dead-letter queue.
    let deq = rt
        .store()
        .dequeue_task(crate::dispatcher::ERROR_QUEUE)
        .expect("deq")
        .expect("a dead-lettered task");
    let record: serde_json::Value = serde_json::from_slice(&deq.payload).expect("parse");
    assert_eq!(record["error"]["type"], serde_json::json!("worker-lost"));
    assert_eq!(
        record["task"]["activity_id"],
        serde_json::json!(last_aid.expect("an activity").to_string())
    );
}

#[tokio::test]
async fn schedule_timeout_fails_an_unpolled_task() {
    let mut def = queue_def();
    def.schedule_timeout_seconds = Some(0); // clamped to the next tick
    let (_dir, rt, _rx) = queue_runtime(def);
    let src = r#"(get (run-activity :name "remote") :error-type)"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");

    // Nobody polls. Tick until the schedule timeout fires; it is
    // intrinsically non-retryable, so the workflow completes with the
    // error literal.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        rt.process_timers().await.expect("timers");
        let state = rt.store().require_execution(&id).expect("state");
        if state.status == ExecutionStatus::Completed {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "schedule timeout never fired"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let history = rt.store().read_history(&id).expect("history");
    let final_value = history.iter().find_map(|(_, e)| match e {
        WorkflowEvent::WorkflowCompleted { result } => Some(result.clone()),
        _ => None,
    });
    assert_eq!(final_value, Some(serde_json::json!("schedule-timeout")));
    // The queue is empty: the task was removed, not left to be polled.
    assert!(rt.store().dequeue_task("work").expect("deq").is_none());
}

#[tokio::test]
async fn cancel_stops_a_suspended_execution() {
    let (_dir, rt, _rx) = queue_runtime(queue_def());
    let id = rt
        .start_workflow("w".into(), r#"(run-activity :name "remote")"#.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    assert_eq!(
        rt.store().require_execution(&id).expect("state").status,
        ExecutionStatus::Suspended
    );

    rt.cancel_execution(id, Some("operator request".into()))
        .await
        .expect("cancel");
    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Cancelled);
    let history = rt.store().read_history(&id).expect("history");
    assert!(history.iter().any(|(_, e)| matches!(
        e,
        WorkflowEvent::WorkflowCancelled { reason: Some(r) } if r == "operator request"
    )));

    // Cancelling again, and advancing, are both no-ops.
    rt.cancel_execution(id, None).await.expect("cancel again");
    rt.advance(id).await.expect("advance after cancel");
    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Cancelled);
    // Exactly one cancellation event was recorded.
    let cancels = rt
        .store()
        .read_history(&id)
        .expect("history")
        .iter()
        .filter(|(_, e)| matches!(e, WorkflowEvent::WorkflowCancelled { .. }))
        .count();
    assert_eq!(cancels, 1);
}

#[tokio::test]
async fn cancelled_execution_ignores_late_timers_and_lease_expiries() {
    let (_dir, rt, _rx) = queue_runtime(queue_def());
    let id = rt
        .start_workflow("w".into(), r#"(run-activity :name "remote")"#.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");

    // A worker leases the task, then the execution is cancelled. The queue
    // dispatch runs in the spawned task, so pump until it appears.
    let deq = drain_until_queued(&rt, "work").await;
    rt.store()
        .put_lease(
            deq.activity_id,
            &gearwork_storage::LeaseRecord {
                execution_id: id,
                queue_name: "work".into(),
                expires_at: Utc::now() - chrono::Duration::seconds(1),
                lease_seconds: 1,
            },
        )
        .expect("lease");
    rt.cancel_execution(id, None).await.expect("cancel");

    // The lease expiry fires: the task is cleared, but no worker-lost
    // failure is recorded and nothing is re-enqueued.
    rt.arm_lease_timer(
        id,
        deq.activity_id,
        Utc::now() - chrono::Duration::seconds(1),
    )
    .await
    .expect("arm");
    assert!(rt
        .store()
        .get_lease(deq.activity_id)
        .expect("get")
        .is_none());
    assert!(rt
        .store()
        .task_execution(deq.activity_id)
        .expect("lookup")
        .is_none());
    let history = rt.store().read_history(&id).expect("history");
    assert!(!history
        .iter()
        .any(|(_, e)| matches!(e, WorkflowEvent::ActivityFailed { .. })));
    assert!(rt.store().dequeue_task("work").expect("deq").is_none());
}

#[tokio::test]
async fn deadline_fails_a_run_still_in_flight() {
    let (_dir, rt, _rx) = queue_runtime(queue_def());
    // The queue task never completes; the tiny deadline fires first.
    let id = rt
        .start_workflow_with_deadline(
            "w".into(),
            r#"(run-activity :name "remote")"#.into(),
            Some(0.01),
        )
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        rt.process_timers().await.expect("timers");
        let state = rt.store().require_execution(&id).expect("state");
        if state.status == ExecutionStatus::Failed {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "deadline never fired");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let history = rt.store().read_history(&id).expect("history");
    assert!(history.iter().any(|(_, e)| matches!(
        e,
        WorkflowEvent::WorkflowFailed { error } if error.contains("deadline-exceeded")
    )));
}

#[tokio::test]
async fn deadline_leaves_a_completed_run_alone() {
    let (_dir, rt, mut rx) = runtime();
    let id = rt
        .start_workflow_with_deadline(
            "w".into(),
            r#"(run-activity :name "double" :args {:n 21})"#.into(),
            Some(0.01),
        )
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;
    assert_eq!(
        rt.store().require_execution(&id).expect("state").status,
        ExecutionStatus::Completed
    );

    // Let the deadline fire; the completed run must stay completed.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    rt.process_timers().await.expect("timers");
    assert_eq!(
        rt.store().require_execution(&id).expect("state").status,
        ExecutionStatus::Completed
    );
}

#[tokio::test]
async fn heartbeat_extension_rearms_instead_of_reclaiming() {
    let (_dir, rt, _rx) = queue_runtime(queue_def());
    let src = r#"(run-activity :name "remote")"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");

    // Queue dispatch runs in the spawned task; pump until it appears.
    let deq = drain_until_queued(&rt, "work").await;
    let aid = deq.activity_id;
    // The lease record says "still alive for another minute" (a heartbeat
    // extended it after the original timer was armed).
    rt.store()
        .put_lease(
            aid,
            &gearwork_storage::LeaseRecord {
                execution_id: id,
                queue_name: "work".into(),
                expires_at: Utc::now() + chrono::Duration::seconds(60),
                lease_seconds: 60,
            },
        )
        .expect("lease");

    // The original expiry fires (simulated as already past): the handler
    // must consult the record, see the extension, and leave the lease be.
    rt.arm_lease_timer(id, aid, Utc::now() - chrono::Duration::seconds(1))
        .await
        .expect("arm");
    assert!(
        rt.store().get_lease(aid).expect("get").is_some(),
        "an extended lease must not be reclaimed"
    );
    let history = rt.store().read_history(&id).expect("history");
    assert!(
        !history.iter().any(|(_, e)| matches!(
            e,
            WorkflowEvent::ActivityFailed { error, .. } if error.error_type == "worker-lost"
        )),
        "no worker-lost failure for a live lease"
    );
}
