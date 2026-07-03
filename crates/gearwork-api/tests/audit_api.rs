//! HTTP-level tests for the control-plane audit log.
//!
//! Drives the full router with `oneshot` (no socket), so the source address is
//! absent — handlers take `Option<ConnectInfo>` precisely so they still record
//! an entry (with `source: null`) in that case.

use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use gearwork_engine::EngineEvent;
use gearwork_storage::{ExecutionId, QueuedTask, Store};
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

async fn post(app: &axum::Router, uri: &str) -> axum::response::Response {
    app.clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response")
}

async fn json_body(resp: axum::response::Response) -> serde_json::Value {
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.expect("body");
    serde_json::from_slice(&bytes).expect("json")
}

#[tokio::test]
async fn requeue_records_an_audit_entry_visible_via_the_endpoint() {
    let (_dir, store, _rx, state) = setup();

    // Put a task on gw-errors so it can be requeued.
    let aid = Uuid::new_v4();
    let exec = ExecutionId::new();
    let payload =
        serde_json::to_vec(&serde_json::json!({"activity_id": aid.to_string()})).expect("payload");
    store
        .enqueue_task(
            QueuedTask {
                queue_name: "gw-errors",
                activity_id: aid,
                execution_id: exec,
                payload: &payload,
            },
            1,
        )
        .expect("enqueue");

    let app = gearwork_api::router(state, None);

    // Requeue it into "default".
    let resp = post(&app, &format!("/queues/gw-errors/{aid}/requeue")).await;
    assert_eq!(resp.status(), StatusCode::OK);

    // The audit log should now hold one task.requeue entry.
    let resp = get(&app, "/audit").await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = json_body(resp).await;
    let entries = body["entries"].as_array().expect("entries array");
    assert_eq!(entries.len(), 1, "exactly one audit entry, got: {body}");
    assert_eq!(entries[0]["action"], "task.requeue");
    assert_eq!(entries[0]["target"], aid.to_string());
    // No socket in oneshot tests, so source is omitted.
    assert!(entries[0].get("source").is_none() || entries[0]["source"].is_null());
}

#[tokio::test]
async fn audit_endpoint_is_empty_before_any_mutation() {
    let (_dir, _store, _rx, state) = setup();
    let app = gearwork_api::router(state, None);
    let resp = get(&app, "/audit").await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = json_body(resp).await;
    assert_eq!(body["entries"].as_array().expect("array").len(), 0);
}

#[tokio::test]
async fn audit_rejects_a_malformed_cursor() {
    let (_dir, _store, _rx, state) = setup();
    let app = gearwork_api::router(state, None);
    let resp = get(&app, "/audit?cursor=not-a-real-cursor").await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
