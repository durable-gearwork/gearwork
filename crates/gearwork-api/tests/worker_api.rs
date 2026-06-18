//! HTTP-level tests for the worker polling API.
//!
//! These drive the router directly with `oneshot` — no real socket — so they
//! exercise the full extract/handler/store path while staying fast.

use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use gearwork_engine::EngineEvent;
use gearwork_storage::{ExecutionId, LeaseRecord, QueuedTask, Store};
use uuid::Uuid;

fn setup() -> (
    tempfile::TempDir,
    Arc<Store>,
    tokio::sync::mpsc::Receiver<EngineEvent>,
    gearwork_api::AppState,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(Store::open(dir.path()).expect("open"));
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    let state = gearwork_api::AppState::new(store.clone(), tx, dir.path().join("logs"));
    (dir, store, rx, state)
}

/// Enqueues a minimal task and returns its activity id.
fn enqueue(store: &Store, exec: ExecutionId) -> Uuid {
    let aid = Uuid::new_v4();
    // The payload only needs to round-trip as JSON for the poll test.
    let payload = serde_json::to_vec(&serde_json::json!({
        "activity_id": aid.to_string(),
        "name": "RemoteThing"
    }))
    .expect("serialize");
    store
        .enqueue_task(
            QueuedTask {
                queue_name: "default",
                activity_id: aid,
                execution_id: exec,
                payload: &payload,
            },
            1,
        )
        .expect("enqueue");
    aid
}

/// Drives a GET against the router and returns the response.
async fn get(app: &axum::Router, uri: &str) -> axum::response::Response {
    app.clone()
        .oneshot(
            Request::builder()
                .uri(uri)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response")
}

/// Drives a JSON POST against the router and returns the response.
async fn post_json(
    app: &axum::Router,
    uri: &str,
    body: serde_json::Value,
) -> axum::response::Response {
    app.clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&body).expect("body")))
                .expect("request"),
        )
        .await
        .expect("response")
}

#[tokio::test]
async fn enqueued_task_appears_in_poll_with_a_lease() {
    let (_dir, store, _rx, state) = setup();
    let exec = ExecutionId::new();
    let aid = enqueue(&store, exec);
    let app = gearwork_api::worker_router(state);

    let resp = get(&app, "/queues/default/poll").await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let value: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["activity_id"], aid.to_string());
    // The poll granted a lease: the response says so, and the record exists.
    assert_eq!(value["lease_seconds"], 60);
    assert!(value["lease_expires_at"].is_string());
    let lease = store.get_lease(aid).expect("get").expect("a lease");
    assert_eq!(lease.execution_id, exec);
    assert_eq!(lease.queue_name, "default");
}

#[tokio::test]
async fn empty_queue_polls_204() {
    let (_dir, _store, _rx, state) = setup();
    let app = gearwork_api::worker_router(state);
    let resp = get(&app, "/queues/empty/poll").await;
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn completing_a_leased_task_marks_it_done_and_notifies() {
    let (_dir, store, mut rx, state) = setup();
    let exec = ExecutionId::new();
    let aid = enqueue(&store, exec);
    let app = gearwork_api::worker_router(state);

    // Poll first: completion requires holding the lease.
    let resp = get(&app, "/queues/default/poll").await;
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = post_json(
        &app,
        &format!("/activities/{aid}/complete"),
        serde_json::json!({"result": {"ok": true}}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);

    // The history carries the lease and the completion, and all queue
    // bookkeeping (entry, index, lease) is cleared.
    let history = store.read_history(&exec).expect("history");
    assert!(history
        .iter()
        .any(|(_, e)| matches!(e, gearwork_storage::WorkflowEvent::ActivityLeased { .. })));
    assert!(history
        .iter()
        .any(|(_, e)| matches!(e, gearwork_storage::WorkflowEvent::ActivityCompleted { .. })));
    assert!(store.task_execution(aid).expect("lookup").is_none());
    assert!(store.get_lease(aid).expect("lease").is_none());

    // The runtime saw the lease grant, then the completion.
    match rx.try_recv().expect("first event") {
        EngineEvent::ActivityLeased { activity_id, .. } => assert_eq!(activity_id, aid),
        other => panic!("unexpected event: {other:?}"),
    }
    match rx.try_recv().expect("second event") {
        EngineEvent::ActivityCompleted { activity_id, .. } => assert_eq!(activity_id, aid),
        other => panic!("unexpected event: {other:?}"),
    }
}

#[tokio::test]
async fn completing_an_unleased_queued_task_is_409() {
    let (_dir, store, _rx, state) = setup();
    let exec = ExecutionId::new();
    let aid = enqueue(&store, exec);
    let app = gearwork_api::worker_router(state);

    // No poll happened; the task is still queued and nobody holds a lease.
    let resp = post_json(
        &app,
        &format!("/activities/{aid}/complete"),
        serde_json::json!({"result": 1}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    // The task is untouched: still pollable.
    assert!(store.task_is_queued(aid).expect("queued"));
}

#[tokio::test]
async fn completing_with_an_expired_lease_is_409() {
    let (_dir, store, _rx, state) = setup();
    let exec = ExecutionId::new();
    let aid = enqueue(&store, exec);
    let app = gearwork_api::worker_router(state);

    let resp = get(&app, "/queues/default/poll").await;
    assert_eq!(resp.status(), StatusCode::OK);

    // Backdate the lease so it has lapsed but has not yet been reclaimed.
    let mut lease = store.get_lease(aid).expect("get").expect("lease");
    lease.expires_at = chrono::Utc::now() - chrono::Duration::seconds(1);
    store.put_lease(aid, &lease).expect("put");

    let resp = post_json(
        &app,
        &format!("/activities/{aid}/complete"),
        serde_json::json!({"result": 1}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    let resp = post_json(
        &app,
        &format!("/activities/{aid}/fail"),
        serde_json::json!({"error": {"type": "timeout", "message": "slow"}}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn heartbeat_extends_a_current_lease() {
    let (_dir, store, _rx, state) = setup();
    let exec = ExecutionId::new();
    let aid = enqueue(&store, exec);
    let app = gearwork_api::worker_router(state);

    let resp = get(&app, "/queues/default/poll").await;
    assert_eq!(resp.status(), StatusCode::OK);
    let before = store
        .get_lease(aid)
        .expect("get")
        .expect("lease")
        .expires_at;

    // A heartbeat pushes the deadline forward from now.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let resp = post_json(
        &app,
        &format!("/activities/{aid}/heartbeat"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let after = store
        .get_lease(aid)
        .expect("get")
        .expect("lease")
        .expires_at;
    assert!(after > before, "heartbeat must extend the lease");
}

#[tokio::test]
async fn heartbeat_without_a_lease_is_404_and_after_expiry_409() {
    let (_dir, store, _rx, state) = setup();
    let app = gearwork_api::worker_router(state);

    let unknown = Uuid::new_v4();
    let resp = post_json(
        &app,
        &format!("/activities/{unknown}/heartbeat"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // A lapsed lease cannot be revived by a late heartbeat.
    let aid = Uuid::new_v4();
    store
        .put_lease(
            aid,
            &LeaseRecord {
                execution_id: ExecutionId::new(),
                queue_name: "default".into(),
                expires_at: chrono::Utc::now() - chrono::Duration::seconds(1),
                lease_seconds: 60,
            },
        )
        .expect("put");
    let resp = post_json(
        &app,
        &format!("/activities/{aid}/heartbeat"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn completing_unknown_activity_is_404() {
    let (_dir, _store, _rx, state) = setup();
    let app = gearwork_api::worker_router(state);
    let aid = Uuid::new_v4();
    let resp = post_json(
        &app,
        &format!("/activities/{aid}/complete"),
        serde_json::json!({"result": 1}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn cancel_queues_the_request_and_workers_learn_via_heartbeat() {
    let (_dir, store, mut rx, state) = setup();
    // A suspended execution with a leased task.
    let exec = ExecutionId::new();
    store
        .put_execution(&gearwork_storage::ExecutionState::new(
            exec,
            "w",
            chrono::Utc::now(),
        ))
        .expect("put");
    let aid = enqueue(&store, exec);
    // The full router carries the cancel route; the runtime is not needed
    // because cancellation only queues an engine event.
    let app = gearwork_api::router(state, None);

    let resp = get(&app, "/queues/default/poll").await;
    assert_eq!(resp.status(), StatusCode::OK);
    let _ = rx.try_recv(); // drain the lease event

    // Cancel: accepted and queued for the engine loop.
    let resp = post_json(
        &app,
        &format!("/executions/{exec}/cancel"),
        serde_json::json!({"reason": "wrong args"}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    match rx.try_recv().expect("an engine event") {
        EngineEvent::CancelWorkflow {
            execution_id,
            reason,
        } => {
            assert_eq!(execution_id, exec);
            assert_eq!(reason.as_deref(), Some("wrong args"));
        }
        other => panic!("unexpected event: {other:?}"),
    }

    // Simulate the engine loop applying it.
    let mut exec_state = store.require_execution(&exec).expect("state");
    exec_state.status = gearwork_storage::ExecutionStatus::Cancelled;
    store.put_execution(&exec_state).expect("put");

    // The worker's heartbeat now says cancelled, and its result is rejected.
    let resp = post_json(
        &app,
        &format!("/activities/{aid}/heartbeat"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let value: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["cancelled"], serde_json::json!(true));

    let resp = post_json(
        &app,
        &format!("/activities/{aid}/complete"),
        serde_json::json!({"result": 1}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::CONFLICT);

    // Cancelling an already-cancelled execution is an idempotent 200.
    let resp = post_json(
        &app,
        &format!("/executions/{exec}/cancel"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn listing_filters_and_paginates_executions() {
    let (_dir, store, _rx, state) = setup();
    let now = chrono::Utc::now();
    // Two failed runs of "etl" (one with a recorded error), one running "web".
    let mut failed = gearwork_storage::ExecutionState::new(ExecutionId::new(), "etl", now);
    failed.status = gearwork_storage::ExecutionStatus::Failed;
    failed.error = Some("deadline-exceeded: too slow".into());
    store.put_execution(&failed).expect("put");
    store
        .append_event(
            &failed.execution_id,
            &gearwork_storage::WorkflowEvent::WorkflowFailed {
                error: "deadline-exceeded: too slow".into(),
            },
        )
        .expect("append");
    let mut failed2 = gearwork_storage::ExecutionState::new(ExecutionId::new(), "etl", now);
    failed2.status = gearwork_storage::ExecutionStatus::Failed;
    store.put_execution(&failed2).expect("put");
    store
        .put_execution(&gearwork_storage::ExecutionState::new(
            ExecutionId::new(),
            "web",
            now,
        ))
        .expect("put");

    let app = gearwork_api::router(state, None);

    // Filter by status: both failed runs, with the recorded error surfaced.
    let resp = get(&app, "/executions?status=failed").await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let value: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    let listed = value["executions"].as_array().expect("array");
    assert_eq!(listed.len(), 2);
    let with_error = listed
        .iter()
        .find(|e| e["execution_id"] == failed.execution_id.to_string())
        .expect("the failed run is listed");
    assert_eq!(with_error["status"], "failed");
    assert_eq!(with_error["error"], "deadline-exceeded: too slow");

    // Filter by workflow and paginate with limit 1: two pages of "etl".
    let resp = get(&app, "/executions?workflow=etl&limit=1").await;
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let page1: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(page1["executions"].as_array().expect("array").len(), 1);
    let cursor = page1["next_cursor"].as_str().expect("a cursor");

    let resp = get(
        &app,
        &format!("/executions?workflow=etl&limit=1&cursor={cursor}"),
    )
    .await;
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let page2: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(page2["executions"].as_array().expect("array").len(), 1);
    assert_ne!(
        page1["executions"][0]["execution_id"],
        page2["executions"][0]["execution_id"]
    );

    // An unknown status filter is a 400.
    let resp = get(&app, "/executions?status=exploded").await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn cancelling_a_finished_execution_is_409() {
    let (_dir, store, _rx, state) = setup();
    let exec = ExecutionId::new();
    let mut exec_state = gearwork_storage::ExecutionState::new(exec, "w", chrono::Utc::now());
    exec_state.status = gearwork_storage::ExecutionStatus::Completed;
    store.put_execution(&exec_state).expect("put");
    let app = gearwork_api::router(state, None);

    let resp = post_json(
        &app,
        &format!("/executions/{exec}/cancel"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn poll_skips_tasks_of_finished_executions() {
    let (_dir, store, _rx, state) = setup();
    // An execution that already completed, with a stale task still queued.
    let exec = ExecutionId::new();
    let mut exec_state = gearwork_storage::ExecutionState::new(exec, "w", chrono::Utc::now());
    exec_state.status = gearwork_storage::ExecutionStatus::Completed;
    store.put_execution(&exec_state).expect("put");
    let aid = enqueue(&store, exec);

    let app = gearwork_api::worker_router(state);
    let resp = get(&app, "/queues/default/poll").await;
    // The stale task is dropped, not delivered.
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert!(store.task_execution(aid).expect("lookup").is_none());
}

#[tokio::test]
async fn healthz_and_metrics_endpoints_respond() {
    let (_dir, store, _rx, state) = setup();
    // A couple of executions so the status gauges have something to count.
    store
        .put_execution(&gearwork_storage::ExecutionState::new(
            ExecutionId::new(),
            "w",
            chrono::Utc::now(),
        ))
        .expect("put");

    // Without a recorder handle, /metrics is 404 but /healthz still works.
    let bare = gearwork_api::router(state.clone(), None);
    let resp = get(&bare, "/healthz").await;
    assert_eq!(resp.status(), StatusCode::OK);
    let resp = get(&bare, "/metrics").await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // With one, /metrics renders Prometheus text including the gauges the
    // handler computes at scrape time. install_recorder is global; this is
    // the only test that installs one.
    let handle = metrics_exporter_prometheus::PrometheusBuilder::new()
        .install_recorder()
        .expect("install recorder");
    let app = gearwork_api::router(state.with_metrics(handle), None);
    // A queued task so the depth gauge has a series.
    let exec2 = ExecutionId::new();
    store
        .put_execution(&gearwork_storage::ExecutionState::new(
            exec2,
            "w",
            chrono::Utc::now(),
        ))
        .expect("put");
    let aid = enqueue(&store, exec2);

    let resp = get(&app, "/metrics").await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.expect("body");
    let text = String::from_utf8(bytes.to_vec()).expect("utf8");
    assert!(
        text.contains("gearwork_executions"),
        "status gauges present"
    );
    assert!(
        text.contains("gearwork_engine_channel_queued"),
        "channel gauge present"
    );
    assert!(
        text.contains(r#"gearwork_queue_depth{queue="default"} 1"#),
        "queue depth counted: {text}"
    );

    // Drain the queue; the next scrape must zero the gauge, not leave it
    // showing the last non-empty depth.
    store.complete_task(aid).expect("complete");
    let resp = get(&app, "/metrics").await;
    let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.expect("body");
    let text = String::from_utf8(bytes.to_vec()).expect("utf8");
    assert!(
        text.contains(r#"gearwork_queue_depth{queue="default"} 0"#),
        "drained queue gauge is zeroed: {text}"
    );
}

#[tokio::test]
async fn bearer_token_auth_guards_routes() {
    let (_dir, _store, _rx, state) = setup();
    let token = std::sync::Arc::new("secret-token".to_string());
    let app = gearwork_api::router(state, Some(token));

    // /healthz is always open.
    let resp = get(&app, "/healthz").await;
    assert_eq!(resp.status(), StatusCode::OK);

    // A protected route without the header gets 401.
    let resp = get(&app, "/executions").await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // With the correct token, it passes through (empty list, 200).
    let resp = Request::builder()
        .method("GET")
        .uri("/executions")
        .header("Authorization", "Bearer secret-token")
        .body(Body::empty())
        .expect("req");
    let resp = app.oneshot(resp).await.expect("resp");
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn peek_and_requeue_dlq_tasks() {
    use gearwork_storage::QueuedTask;

    let (_dir, store, _rx, state) = setup();
    let exec = ExecutionId::new();
    store
        .put_execution(&gearwork_storage::ExecutionState::new(
            exec,
            "w",
            chrono::Utc::now(),
        ))
        .expect("put");

    // Enqueue two tasks on the DLQ.
    let aid1 = Uuid::new_v4();
    let aid2 = Uuid::new_v4();
    let payload1 =
        serde_json::to_vec(&serde_json::json!({"task_id": aid1.to_string()})).expect("serialize");
    let payload2 =
        serde_json::to_vec(&serde_json::json!({"task_id": aid2.to_string()})).expect("serialize");
    store
        .enqueue_task(
            QueuedTask {
                queue_name: "gw-errors",
                activity_id: aid1,
                execution_id: exec,
                payload: &payload1,
            },
            1,
        )
        .expect("enqueue 1");
    store
        .enqueue_task(
            QueuedTask {
                queue_name: "gw-errors",
                activity_id: aid2,
                execution_id: exec,
                payload: &payload2,
            },
            2,
        )
        .expect("enqueue 2");

    let app = gearwork_api::router(state, None);

    // Peek: both tasks visible, nothing consumed.
    let resp = get(&app, "/queues/gw-errors").await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let value: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    let tasks = value["tasks"].as_array().expect("array");
    assert_eq!(tasks.len(), 2);
    // Tasks are still in the queue after a peek.
    assert!(store.task_is_queued(aid1).expect("check"));
    assert!(store.task_is_queued(aid2).expect("check"));

    // Requeue the first task to "work".
    let resp = post_json(
        &app,
        &format!("/queues/gw-errors/{aid1}/requeue"),
        serde_json::json!({"queue": "work"}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    // The task is now on "work" — verify by dequeuing it from there.
    let dequeued = store
        .dequeue_task("work")
        .expect("deq")
        .expect("a task on work");
    assert_eq!(dequeued.activity_id, aid1);
    // And it is no longer on "gw-errors".
    let remaining_dlq = store.peek_queue_page("gw-errors", None, 10).expect("peek");
    assert!(!remaining_dlq.iter().any(|t| t.activity_id == aid1));

    // DLQ peek now shows only the second task.
    let resp = get(&app, "/queues/gw-errors").await;
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let value: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["tasks"].as_array().expect("array").len(), 1);

    // Requeue to the same queue (no body = default).
    let resp = post_json(
        &app,
        &format!("/queues/gw-errors/{aid2}/requeue"),
        serde_json::json!({}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let value: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["queue"], serde_json::json!("gw-errors"));
}

#[tokio::test]
async fn wait_returns_immediately_for_completed_execution() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = std::sync::Arc::new(Store::open(dir.path()).expect("open"));
    let (tx, _rx) = tokio::sync::mpsc::channel(16);

    // Create an execution that is already completed.
    let exec = ExecutionId::new();
    let mut exec_state = gearwork_storage::ExecutionState::new(exec, "w", chrono::Utc::now());
    exec_state.status = gearwork_storage::ExecutionStatus::Completed;
    store.put_execution(&exec_state).expect("put");
    store
        .append_event(
            &exec,
            &gearwork_storage::WorkflowEvent::WorkflowCompleted {
                result: serde_json::json!(42),
            },
        )
        .expect("append");

    let state = gearwork_api::AppState::new(store, tx, dir.path().join("logs"));
    let app = gearwork_api::router(state, None);

    // The wait endpoint should return 200 immediately for an already-done run.
    let resp = get(&app, &format!("/executions/{exec}/wait?timeout_seconds=5")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let value: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["status"], "completed");
    assert_eq!(value["result"], serde_json::json!(42));
}

#[tokio::test]
async fn wait_times_out_and_returns_202_for_suspended_execution() {
    let (_dir, store, _rx, state) = setup();
    let exec = ExecutionId::new();
    store
        .put_execution(&gearwork_storage::ExecutionState::new(
            exec,
            "w",
            chrono::Utc::now(),
        ))
        .expect("put");

    let app = gearwork_api::router(state, None);

    // A suspended execution: should time out and return 202.
    let resp = get(&app, &format!("/executions/{exec}/wait?timeout_seconds=1")).await;
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let value: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["status"], "running");
}

#[tokio::test]
async fn list_results_empty_for_execution_with_no_saves() {
    let (_dir, store, _rx, state) = setup();
    let exec = ExecutionId::new();
    store
        .put_execution(&gearwork_storage::ExecutionState::new(
            exec,
            "w",
            chrono::Utc::now(),
        ))
        .expect("put");

    let app = gearwork_api::router(state, None);
    let resp = get(&app, &format!("/executions/{exec}/results")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let value: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["results"].as_array().expect("array").len(), 0);
}

#[tokio::test]
async fn save_and_retrieve_named_results() {
    let (_dir, store, _rx, state) = setup();
    let exec = ExecutionId::new();
    store
        .put_execution(&gearwork_storage::ExecutionState::new(
            exec,
            "w",
            chrono::Utc::now(),
        ))
        .expect("put");

    // Write two results directly through the store (as the engine would).
    let payload_a = serde_json::to_vec(&serde_json::json!({"score": 42})).expect("ser");
    let payload_b = serde_json::to_vec(&serde_json::json!("done")).expect("ser");
    store
        .put_result(&exec, "report", &payload_a)
        .expect("put_a");
    store
        .put_result(&exec, "summary", &payload_b)
        .expect("put_b");

    let app = gearwork_api::router(state, None);

    // List should show both.
    let resp = get(&app, &format!("/executions/{exec}/results")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let list: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    let results = list["results"].as_array().expect("array");
    assert_eq!(results.len(), 2);
    let keys: Vec<&str> = results
        .iter()
        .map(|r| r["key"].as_str().expect("key"))
        .collect();
    assert!(keys.contains(&"report"));
    assert!(keys.contains(&"summary"));

    // Fetch by key should return the value.
    let resp = get(&app, &format!("/executions/{exec}/results/report")).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    let value: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["score"], 42);
}

#[tokio::test]
async fn get_result_returns_404_for_missing_key() {
    let (_dir, store, _rx, state) = setup();
    let exec = ExecutionId::new();
    store
        .put_execution(&gearwork_storage::ExecutionState::new(
            exec,
            "w",
            chrono::Utc::now(),
        ))
        .expect("put");

    let app = gearwork_api::router(state, None);
    let resp = get(&app, &format!("/executions/{exec}/results/does-not-exist")).await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn results_endpoint_returns_404_for_unknown_execution() {
    let (_dir, _store, _rx, state) = setup();
    let fake = ExecutionId::new();

    let app = gearwork_api::router(state, None);
    let resp = get(&app, &format!("/executions/{fake}/results")).await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
