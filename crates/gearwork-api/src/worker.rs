//! Worker-facing handlers: poll for tasks, heartbeat, report completion or
//! failure.
//!
//! Polling a task grants a *lease*, not ownership. The poll response carries
//! `lease_seconds` and `lease_expires_at`; a worker that may run longer than
//! the lease must call the heartbeat endpoint to extend it. A worker whose
//! lease lapses is presumed dead — the engine reclaims the task, and a late
//! `complete`/`fail` from that worker is rejected with `409 Conflict`.

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::Utc;
use serde::Deserialize;
use uuid::Uuid;

use gearwork_engine::{EngineEvent, DEFAULT_LEASE_SECONDS};
use gearwork_storage::{
    ActivityError, ActivityStatus, ExecutionStatus, LeaseRecord, Store, WorkflowEvent,
};

use crate::audit;
use crate::error::ApiError;
use crate::state::AppState;

/// `GET /queues/:queue_name/poll`
///
/// Dequeues the next task, grants a lease on it, and returns the task as JSON
/// with `lease_seconds` and `lease_expires_at` added. Returns `204 No Content`
/// when the queue is empty. Workers long-poll by retrying on 204 after a
/// short sleep.
///
/// Tasks whose owning execution has already finished are dropped silently and
/// the next task is considered — a worker never receives work nobody wants.
pub async fn poll(
    State(state): State<AppState>,
    Path(queue_name): Path<String>,
) -> Result<Response, ApiError> {
    loop {
        let Some(task) = state.store.dequeue_task(&queue_name)? else {
            return Ok(StatusCode::NO_CONTENT.into_response());
        };

        // Drop tasks of executions that finished or were cancelled while the
        // task waited.
        if let Some(exec) = state.store.get_execution(&task.execution_id)? {
            if is_terminal(exec.status) {
                state.store.fail_task(task.activity_id)?;
                continue;
            }
        }

        // The payload is an already-serialized ActivityTask; hand it back
        // with the lease grant stamped in.
        let mut value: serde_json::Value = serde_json::from_slice(&task.payload)
            .map_err(|e| ApiError::BadRequest(format!("corrupt task payload: {e}")))?;

        let lease_seconds = value
            .get("lease_seconds")
            .and_then(|v| v.as_u64())
            .unwrap_or(DEFAULT_LEASE_SECONDS);
        let expires_at = Utc::now() + chrono::Duration::seconds(lease_seconds as i64);

        state.store.put_lease(
            task.activity_id,
            &LeaseRecord {
                execution_id: task.execution_id,
                queue_name: queue_name.clone(),
                expires_at,
                lease_seconds,
            },
        )?;
        state.store.append_event(
            &task.execution_id,
            &WorkflowEvent::ActivityLeased {
                activity_id: task.activity_id,
                expires_at,
            },
        )?;
        if let Some(mut record) = state.store.get_activity_record(task.activity_id)? {
            record.status = ActivityStatus::Running;
            record.updated_at = Utc::now();
            state.store.put_activity_record(&record)?;
        }
        state
            .engine_tx
            .send(EngineEvent::ActivityLeased {
                execution_id: task.execution_id,
                activity_id: task.activity_id,
                expires_at,
            })
            .await
            .map_err(|_| ApiError::EngineUnavailable)?;

        if let Some(obj) = value.as_object_mut() {
            obj.insert("lease_seconds".into(), serde_json::json!(lease_seconds));
            obj.insert(
                "lease_expires_at".into(),
                serde_json::json!(expires_at.to_rfc3339()),
            );
        }
        return Ok((StatusCode::OK, Json(value)).into_response());
    }
}

/// Whether an execution status is terminal — no result can change it.
fn is_terminal(status: ExecutionStatus) -> bool {
    matches!(
        status,
        ExecutionStatus::Completed | ExecutionStatus::Failed | ExecutionStatus::Cancelled
    )
}

/// `POST /activities/:activity_id/heartbeat`
///
/// Extends the caller's lease by its original duration. Returns the new
/// expiry, or `404` when there is no current lease (the task completed,
/// failed, or was reclaimed) and `409` when the lease has already lapsed —
/// in both cases the worker should abandon the task.
///
/// The response carries `"cancelled": true` when the owning execution was
/// cancelled. This is how a long-running worker learns to halt: any result
/// it eventually reports will be rejected, so it should stop spending effort.
pub async fn heartbeat(
    State(state): State<AppState>,
    Path(activity_id): Path<String>,
) -> Result<Response, ApiError> {
    let activity_id = parse_uuid(&activity_id)?;
    let Some(mut lease) = state.store.get_lease(activity_id)? else {
        return Err(ApiError::NotFound(activity_id.to_string()));
    };
    let now = Utc::now();
    if lease.expires_at < now {
        return Err(ApiError::Conflict(
            "lease has expired; the task has been or will be reclaimed".into(),
        ));
    }

    // A cancelled (or otherwise finished) execution no longer wants the
    // result; tell the worker instead of extending the lease.
    if let Some(exec) = state.store.get_execution(&lease.execution_id)? {
        if is_terminal(exec.status) {
            return Ok(Json(serde_json::json!({"cancelled": true})).into_response());
        }
    }

    lease.expires_at = now + chrono::Duration::seconds(lease.lease_seconds as i64);
    state.store.put_lease(activity_id, &lease)?;
    Ok(Json(serde_json::json!({
        "expires_at": lease.expires_at.to_rfc3339(),
        "cancelled": false,
    }))
    .into_response())
}

/// Checks that the caller may still report a result for `activity_id`.
///
/// Allowed: the lease is current, or the task is in the reclaim window (no
/// lease, not re-queued yet) — accepting a finished result there beats
/// discarding real work. Rejected with 409: an expired lease, or a task that
/// is sitting in its queue unleased (never polled, or reclaimed and
/// re-enqueued for another worker).
fn check_lease(store: &Store, activity_id: Uuid) -> Result<(), ApiError> {
    match store.get_lease(activity_id)? {
        Some(lease) if lease.expires_at >= Utc::now() => Ok(()),
        Some(_) => Err(ApiError::Conflict(
            "lease has expired; the result was discarded".into(),
        )),
        None => {
            if store.task_is_queued(activity_id)? {
                Err(ApiError::Conflict(
                    "task is queued and not leased; poll it before reporting a result".into(),
                ))
            } else {
                Ok(())
            }
        }
    }
}

/// Rejects a result for an execution that finished or was cancelled. The
/// worker's effort is discarded; the 409 (with the status in the message)
/// tells it why.
fn check_execution_live(
    store: &Store,
    execution_id: &gearwork_storage::ExecutionId,
) -> Result<(), ApiError> {
    if let Some(exec) = store.get_execution(execution_id)? {
        if is_terminal(exec.status) {
            return Err(ApiError::Conflict(format!(
                "execution is {}; the result was discarded",
                crate::workflow::status_str(exec.status)
            )));
        }
    }
    Ok(())
}

/// Body of a completion request: `{"result": <value>}`.
#[derive(Debug, Deserialize)]
pub struct CompleteBody {
    /// The activity's result value.
    pub result: serde_json::Value,
}

/// `POST /activities/:activity_id/complete`
///
/// Records the result in history, clears the queued task and its lease, and
/// notifies the runtime so the owning workflow advances. Rejected with 409
/// when the caller's lease has lapsed (see `check_lease`).
pub async fn complete(
    State(state): State<AppState>,
    Path(activity_id): Path<String>,
    Json(body): Json<CompleteBody>,
) -> Result<Response, ApiError> {
    let activity_id = parse_uuid(&activity_id)?;
    let execution_id = state
        .store
        .task_execution(activity_id)?
        .ok_or_else(|| ApiError::NotFound(activity_id.to_string()))?;
    check_lease(&state.store, activity_id)?;
    check_execution_live(&state.store, &execution_id)?;

    // Append the result to history first — the durable record precedes the
    // side effect of waking the runtime.
    state.store.append_event(
        &execution_id,
        &WorkflowEvent::ActivityCompleted {
            activity_id,
            result: body.result.clone(),
        },
    )?;
    state.store.complete_task(activity_id)?;
    if let Some(mut record) = state.store.get_activity_record(activity_id)? {
        record.status = ActivityStatus::Completed;
        record.updated_at = Utc::now();
        state.store.put_activity_record(&record)?;
    }

    state
        .engine_tx
        .send(EngineEvent::ActivityCompleted {
            execution_id,
            activity_id,
            result: body.result,
        })
        .await
        .map_err(|_| ApiError::EngineUnavailable)?;

    // Wake any long-poll waiters so they can re-check their execution's status.
    // This is a best-effort notification; the wait handler handles missed wakes
    // by re-polling on the next tick regardless.
    state.completion_notifier.notify();

    Ok(StatusCode::OK.into_response())
}

/// Body of a failure request: `{"error": {"type": "...", "message": "..."}}`.
#[derive(Debug, Deserialize)]
pub struct FailBody {
    /// The failure detail.
    pub error: FailError,
}

/// The error payload of a failure request.
#[derive(Debug, Deserialize)]
pub struct FailError {
    /// A short classifier (`"type"` on the wire).
    #[serde(rename = "type")]
    pub error_type: String,
    /// A human-readable message.
    pub message: String,
    /// Optional structured detail.
    #[serde(default)]
    pub details: Option<serde_json::Value>,
}

/// `POST /activities/:activity_id/fail`
///
/// Records the failure in history, clears the queued task and its lease, and
/// notifies the runtime, which applies the retry policy. Rejected with 409
/// when the caller's lease has lapsed (see `check_lease`).
pub async fn fail(
    State(state): State<AppState>,
    Path(activity_id): Path<String>,
    Json(body): Json<FailBody>,
) -> Result<Response, ApiError> {
    let activity_id = parse_uuid(&activity_id)?;
    let execution_id = state
        .store
        .task_execution(activity_id)?
        .ok_or_else(|| ApiError::NotFound(activity_id.to_string()))?;
    check_lease(&state.store, activity_id)?;
    check_execution_live(&state.store, &execution_id)?;

    let error = ActivityError {
        error_type: body.error.error_type,
        message: body.error.message,
        details: body.error.details,
    };

    state.store.append_event(
        &execution_id,
        &WorkflowEvent::ActivityFailed {
            activity_id,
            error: error.clone(),
        },
    )?;
    state.store.fail_task(activity_id)?;
    if let Some(mut record) = state.store.get_activity_record(activity_id)? {
        record.status = ActivityStatus::Failed;
        record.updated_at = Utc::now();
        state.store.put_activity_record(&record)?;
    }

    state
        .engine_tx
        .send(EngineEvent::ActivityFailed {
            execution_id,
            activity_id,
            error,
        })
        .await
        .map_err(|_| ApiError::EngineUnavailable)?;

    state.completion_notifier.notify();

    Ok(StatusCode::OK.into_response())
}

/// Query parameters for the queue peek endpoint.
#[derive(Debug, serde::Deserialize, Default)]
pub struct PeekQuery {
    /// Page size, capped at 200. Defaults to 50.
    #[serde(default)]
    pub limit: Option<usize>,
    /// The `next_cursor` returned by the previous page (the enqueue timestamp
    /// of the last task seen, as a decimal nanosecond value).
    #[serde(default)]
    pub cursor: Option<u128>,
}

/// One task as returned by the peek endpoint.
#[derive(Debug, serde::Serialize)]
pub struct PeekedTask {
    /// The activity's stable id. Pass this to the requeue endpoint.
    pub activity_id: String,
    /// The owning execution id.
    pub execution_id: String,
    /// When the task was enqueued, as nanoseconds since the Unix epoch.
    pub enqueued_at_nanos: u128,
    /// The task payload as a JSON value.
    pub payload: serde_json::Value,
}

/// The peek response: one page plus the cursor for the next.
#[derive(Debug, serde::Serialize)]
pub struct PeekResponse {
    /// The tasks, oldest first.
    pub tasks: Vec<PeekedTask>,
    /// Pass as `?cursor=` to fetch the next page; absent on the last page.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<u128>,
}

/// `GET /queues/:queue_name`
///
/// Peeks at the queue without consuming tasks. Intended for the `gw-errors`
/// dead-letter queue so operators can inspect failed tasks before deciding
/// whether to requeue or discard them. Works on any queue, not just DLQs.
pub async fn peek_queue(
    State(state): State<AppState>,
    Path(queue_name): Path<String>,
    axum::extract::Query(query): axum::extract::Query<PeekQuery>,
) -> Result<Response, ApiError> {
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let tasks = state
        .store
        .peek_queue_page(&queue_name, query.cursor, limit)?;

    let next_cursor = if tasks.len() >= limit {
        tasks.last().map(|t| t.enqueued_at_nanos)
    } else {
        None
    };

    let mut out = Vec::with_capacity(tasks.len());
    for t in tasks {
        let payload: serde_json::Value =
            serde_json::from_slice(&t.payload).unwrap_or(serde_json::Value::Null);
        out.push(PeekedTask {
            activity_id: t.activity_id.to_string(),
            execution_id: t.execution_id.to_string(),
            enqueued_at_nanos: t.enqueued_at_nanos,
            payload,
        });
    }

    Ok(Json(PeekResponse {
        tasks: out,
        next_cursor,
    })
    .into_response())
}

/// Body of a requeue request: which queue to send the task to.
#[derive(Debug, serde::Deserialize)]
pub struct RequeueBody {
    /// The destination queue. Defaults to the task's original queue when
    /// absent — i.e., send it back where it came from. Pass a different
    /// queue to redirect.
    #[serde(default)]
    pub queue: Option<String>,
}

/// `POST /queues/:queue_name/:task_id/requeue`
///
/// Moves a dead-lettered task back to an active queue. The task must still be
/// sitting in `queue_name` (not yet consumed). On success the task is at the
/// back of the destination queue.
pub async fn requeue(
    State(state): State<AppState>,
    connect_info: Option<ConnectInfo<SocketAddr>>,
    Path((src_queue, task_id)): Path<(String, String)>,
    body: Option<Json<RequeueBody>>,
) -> Result<Response, ApiError> {
    let activity_id = parse_uuid(&task_id)?;
    let dst_queue = body
        .and_then(|Json(b)| b.queue)
        .unwrap_or_else(|| src_queue.clone());

    state
        .store
        .requeue_task(activity_id, &src_queue, &dst_queue)
        .map_err(|e| match e {
            gearwork_storage::StorageError::TaskNotFound(_) => ApiError::NotFound(task_id.clone()),
            other => ApiError::Storage(other),
        })?;

    audit::record(
        &state,
        audit::source_of(&connect_info),
        "task.requeue",
        &task_id,
        Some(format!("{src_queue} -> {dst_queue}")),
    );

    Ok(Json(serde_json::json!({
        "activity_id": task_id,
        "queue": dst_queue,
    }))
    .into_response())
}

/// Parses a path UUID, mapping a parse failure to a 400.
fn parse_uuid(s: &str) -> Result<Uuid, ApiError> {
    Uuid::parse_str(s).map_err(|e| ApiError::BadRequest(format!("invalid activity id: {e}")))
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
