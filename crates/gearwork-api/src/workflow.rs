//! Client-facing handlers: submit a workflow, query an execution.

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use tokio::time::{timeout, Duration};

use gearwork_storage::{ExecutionId, ExecutionStatus};

use crate::audit;
use crate::error::ApiError;
use crate::state::AppState;

/// Body of a workflow submission.
///
/// Two shapes are accepted:
/// - `{"source": "(defworkflow ...)"}` registers named definitions.
/// - `{"workflow_id": "...", "source": "..."}` runs raw source once (no
///   parameters), the one-shot form.
#[derive(Debug, Deserialize)]
pub struct SubmitBody {
    /// An optional run id for the one-shot raw-source form.
    #[serde(default)]
    pub workflow_id: Option<String>,
    /// The Trongoscript source: either `defworkflow` definitions or a raw body.
    pub source: String,
    /// Optional end-to-end deadline for the one-shot form, in seconds.
    #[serde(default)]
    pub deadline_seconds: Option<f64>,
}

/// Response to a registration: the names registered.
#[derive(Debug, Serialize)]
pub struct RegisterResponse {
    /// The workflow names that were registered.
    pub registered: Vec<String>,
}

/// Response to a run: the new execution id.
#[derive(Debug, Serialize)]
pub struct SubmitResponse {
    /// The id of the newly created execution.
    pub execution_id: String,
}

/// `POST /workflows`
///
/// If the source contains `defworkflow` forms, registers them and returns their
/// names. Otherwise runs the source once as a parameterless workflow and returns
/// the execution id. Requires a runtime; without one, returns 503.
pub async fn submit(
    State(state): State<AppState>,
    connect_info: Option<ConnectInfo<SocketAddr>>,
    Json(body): Json<SubmitBody>,
) -> Result<Response, ApiError> {
    let runtime = state.runtime.as_ref().ok_or(ApiError::EngineUnavailable)?;

    // Registration path: any `defworkflow` in the source.
    let registered = runtime
        .register_workflows(&body.source)
        .map_err(|e| ApiError::BadRequest(e.to_string()))?;
    if !registered.is_empty() {
        audit::record(
            &state,
            audit::source_of(&connect_info),
            "workflow.register",
            registered.join(","),
            None,
        );
        return Ok((StatusCode::CREATED, Json(RegisterResponse { registered })).into_response());
    }

    // One-shot path: run the raw source.
    let workflow_id = body.workflow_id.unwrap_or_else(|| "adhoc".to_string());
    let execution_id = runtime
        .start_workflow_with_deadline(workflow_id, body.source, body.deadline_seconds)
        .await
        .map_err(|e| ApiError::BadRequest(e.to_string()))?;
    Ok((
        StatusCode::CREATED,
        Json(SubmitResponse {
            execution_id: execution_id.to_string(),
        }),
    )
        .into_response())
}

/// Body of a named-workflow run: `{"args": {...}, "deadline_seconds": 60}`,
/// both optional.
#[derive(Debug, Deserialize, Default)]
pub struct RunBody {
    /// The argument map bound to the workflow's parameters.
    #[serde(default)]
    pub args: serde_json::Value,
    /// Overrides the definition's `:deadline-seconds` for this run.
    #[serde(default)]
    pub deadline_seconds: Option<f64>,
}

/// `POST /workflows/:name/runs`
///
/// Starts a run of a registered workflow, binding `args` to its parameters.
/// The run's deadline is the request's `deadline_seconds` when given,
/// otherwise the definition's `:deadline-seconds`.
pub async fn run_named(
    State(state): State<AppState>,
    Path(name): Path<String>,
    body: Option<Json<RunBody>>,
) -> Result<Response, ApiError> {
    let runtime = state.runtime.as_ref().ok_or(ApiError::EngineUnavailable)?;
    let (args, deadline) = body
        .map(|Json(b)| (b.args, b.deadline_seconds))
        .unwrap_or((serde_json::Value::Null, None));
    let execution_id = runtime
        .start_named(&name, args, deadline)
        .await
        .map_err(|e| ApiError::BadRequest(e.to_string()))?;
    Ok((
        StatusCode::CREATED,
        Json(SubmitResponse {
            execution_id: execution_id.to_string(),
        }),
    )
        .into_response())
}

/// The status view returned by the execution endpoint.
#[derive(Debug, Serialize)]
pub struct ExecutionView {
    /// The execution id.
    pub execution_id: String,
    /// The workflow definition name.
    pub workflow_id: String,
    /// The lifecycle status, lower-cased.
    pub status: String,
    /// The final result, present once completed.
    pub result: Option<serde_json::Value>,
    /// Terminal error message, present when status is `failed`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// `GET /executions/:id`
///
/// Returns the current state of an execution, including the final result for a
/// completed one.
pub async fn get_execution(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let execution_id = id
        .parse()
        .map_err(|e| ApiError::BadRequest(format!("invalid execution id: {e}")))?;
    let exec = state
        .store
        .get_execution(&execution_id)?
        .ok_or_else(|| ApiError::NotFound(id.clone()))?;

    // For a completed execution, recover the final result from history.
    let result = if exec.status == ExecutionStatus::Completed {
        state
            .store
            .read_history(&execution_id)?
            .into_iter()
            .rev()
            .find_map(|(_, e)| match e {
                gearwork_storage::WorkflowEvent::WorkflowCompleted { result } => Some(result),
                _ => None,
            })
    } else {
        None
    };

    Ok(Json(ExecutionView {
        execution_id: exec.execution_id.to_string(),
        workflow_id: exec.workflow_id,
        status: status_str(exec.status).to_string(),
        result,
        error: exec.error,
    })
    .into_response())
}

/// Query parameters of the execution listing.
#[derive(Debug, Deserialize, Default)]
pub struct ListQuery {
    /// Keep only executions in this status (`running`, `suspended`,
    /// `completed`, `failed`, `cancelled`).
    #[serde(default)]
    pub status: Option<String>,
    /// Keep only runs of this workflow name.
    #[serde(default)]
    pub workflow: Option<String>,
    /// Keep only executions belonging to this batch id.
    #[serde(default)]
    pub batch_id: Option<String>,
    /// Page size, capped at 500. Defaults to 50.
    #[serde(default)]
    pub limit: Option<usize>,
    /// The `next_cursor` of the previous page.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// One row of the execution listing.
#[derive(Debug, Serialize)]
pub struct ExecutionSummary {
    /// The execution id.
    pub execution_id: String,
    /// The workflow definition name.
    pub workflow_id: String,
    /// The lifecycle status, lower-cased.
    pub status: String,
    /// When the execution was created.
    pub created_at: String,
    /// When the execution was last written.
    pub updated_at: String,
    /// For a failed execution: the recorded failure description.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// The listing response: one page plus the cursor for the next.
#[derive(Debug, Serialize)]
pub struct ListResponse {
    /// The matching executions, in id order.
    pub executions: Vec<ExecutionSummary>,
    /// Pass as `?cursor=` to fetch the next page; absent on the last page.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// `GET /executions?status=failed&workflow=greet&limit=50&cursor=...`
///
/// Lists executions as summaries, newest filters first being the common case:
/// "what failed last night?" is `?status=failed`. Cursor pagination keyed on
/// execution id; an empty page with a `next_cursor` means the scan stopped
/// mid-partition — keep going.
pub async fn list_executions(
    State(state): State<AppState>,
    axum::extract::Query(query): axum::extract::Query<ListQuery>,
) -> Result<Response, ApiError> {
    let status = match query.status.as_deref() {
        None => None,
        Some("running") => Some(ExecutionStatus::Running),
        Some("suspended") => Some(ExecutionStatus::Suspended),
        Some("completed") => Some(ExecutionStatus::Completed),
        Some("failed") => Some(ExecutionStatus::Failed),
        Some("cancelled") => Some(ExecutionStatus::Cancelled),
        Some(other) => {
            return Err(ApiError::BadRequest(format!(
                "unknown status filter `{other}`"
            )))
        }
    };
    let cursor = match &query.cursor {
        None => None,
        Some(s) => Some(
            s.parse::<gearwork_storage::ExecutionId>()
                .map_err(|e| ApiError::BadRequest(format!("invalid cursor: {e}")))?,
        ),
    };
    let limit = query.limit.unwrap_or(50).clamp(1, 500);

    let page = state.store.list_executions_page(
        cursor.as_ref(),
        limit,
        status,
        query.workflow.as_deref(),
        query.batch_id.as_deref(),
    )?;

    let mut executions = Vec::with_capacity(page.executions.len());
    for exec in page.executions {
        executions.push(ExecutionSummary {
            execution_id: exec.execution_id.to_string(),
            workflow_id: exec.workflow_id,
            status: status_str(exec.status).to_string(),
            created_at: exec.created_at.to_rfc3339(),
            updated_at: exec.updated_at.to_rfc3339(),
            error: exec.error,
        });
    }

    Ok(Json(ListResponse {
        executions,
        next_cursor: page.next_cursor.map(|id| id.to_string()),
    })
    .into_response())
}

/// The lower-case wire form of an execution status.
pub(crate) fn status_str(status: ExecutionStatus) -> &'static str {
    match status {
        ExecutionStatus::Running => "running",
        ExecutionStatus::Suspended => "suspended",
        ExecutionStatus::Completed => "completed",
        ExecutionStatus::Failed => "failed",
        ExecutionStatus::Cancelled => "cancelled",
    }
}

/// Body of a cancellation request: `{"reason": "..."}`, all optional.
#[derive(Debug, Deserialize, Default)]
pub struct CancelBody {
    /// Why the execution is being cancelled. Recorded in history.
    #[serde(default)]
    pub reason: Option<String>,
}

/// `POST /executions/:id/cancel`
///
/// Asks the engine to cancel an execution. The cancellation is applied inside
/// the engine loop (so it cannot race a concurrent advance), which makes this
/// endpoint asynchronous: a `202 Accepted` means the request was queued, not
/// that the execution is already marked cancelled. Cancelling an execution
/// that already finished returns `409 Conflict`.
pub async fn cancel_execution(
    State(state): State<AppState>,
    connect_info: Option<ConnectInfo<SocketAddr>>,
    Path(id): Path<String>,
    body: Option<Json<CancelBody>>,
) -> Result<Response, ApiError> {
    let execution_id: gearwork_storage::ExecutionId = id
        .parse()
        .map_err(|e| ApiError::BadRequest(format!("invalid execution id: {e}")))?;
    let exec = state
        .store
        .get_execution(&execution_id)?
        .ok_or_else(|| ApiError::NotFound(id.clone()))?;
    match exec.status {
        ExecutionStatus::Completed | ExecutionStatus::Failed => {
            return Err(ApiError::Conflict(format!(
                "execution already {}",
                status_str(exec.status)
            )));
        }
        ExecutionStatus::Cancelled => {
            // Cancelling twice is a no-op, not an error.
            return Ok((
                StatusCode::OK,
                Json(serde_json::json!({"status": "cancelled"})),
            )
                .into_response());
        }
        ExecutionStatus::Running | ExecutionStatus::Suspended => {}
    }

    let reason = body.and_then(|Json(b)| b.reason);
    state
        .engine_tx
        .send(gearwork_engine::EngineEvent::CancelWorkflow {
            execution_id,
            reason: reason.clone(),
        })
        .await
        .map_err(|_| ApiError::EngineUnavailable)?;

    audit::record(
        &state,
        audit::source_of(&connect_info),
        "execution.cancel",
        execution_id.to_string(),
        reason,
    );

    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::json!({"status": "cancelling"})),
    )
        .into_response())
}

/// Query parameters of the long-poll wait endpoint.
#[derive(Debug, Deserialize, Default)]
pub struct WaitQuery {
    /// Maximum seconds to wait, capped at 60. Defaults to 30.
    #[serde(default)]
    pub timeout_seconds: Option<u64>,
}

/// `GET /executions/:id/wait?timeout_seconds=30`
///
/// Long-polls until the execution reaches a terminal state (completed, failed,
/// or cancelled), then returns the same response as `GET /executions/:id`.
/// Returns `202 Accepted` with the current state if the timeout elapses before
/// the execution finishes — the caller should retry.
///
/// Implemented with a global completion notifier so the request costs one
/// store read on wake, not a polling loop.
pub async fn wait_execution(
    State(state): State<AppState>,
    Path(id): Path<String>,
    axum::extract::Query(query): axum::extract::Query<WaitQuery>,
) -> Result<Response, ApiError> {
    let execution_id: ExecutionId = id
        .parse()
        .map_err(|e| ApiError::BadRequest(format!("invalid execution id: {e}")))?;

    let wait_secs = query.timeout_seconds.unwrap_or(30).clamp(1, 60);
    let deadline = Duration::from_secs(wait_secs);

    let mut rx = state.completion_notifier.subscribe();

    let result = timeout(deadline, async {
        loop {
            let exec = state
                .store
                .get_execution(&execution_id)?
                .ok_or_else(|| ApiError::NotFound(id.clone()))?;

            if is_terminal(exec.status) {
                return Ok::<_, ApiError>(exec);
            }

            // Wait for any execution to complete, then re-check ours.
            // False wakeups are harmless — we just re-read the store.
            let _ = rx.changed().await;
        }
    })
    .await;

    match result {
        Ok(Ok(exec)) => {
            let result = if exec.status == ExecutionStatus::Completed {
                state
                    .store
                    .read_history(&execution_id)?
                    .into_iter()
                    .rev()
                    .find_map(|(_, e)| match e {
                        gearwork_storage::WorkflowEvent::WorkflowCompleted { result } => {
                            Some(result)
                        }
                        _ => None,
                    })
            } else {
                None
            };
            Ok(Json(ExecutionView {
                execution_id: exec.execution_id.to_string(),
                workflow_id: exec.workflow_id,
                status: status_str(exec.status).to_string(),
                result,
                error: exec.error,
            })
            .into_response())
        }
        Ok(Err(e)) => Err(e),
        Err(_elapsed) => {
            // Timeout: return 202 with current state.
            let exec = state
                .store
                .get_execution(&execution_id)?
                .ok_or_else(|| ApiError::NotFound(id.clone()))?;
            Ok((
                StatusCode::ACCEPTED,
                Json(ExecutionView {
                    execution_id: exec.execution_id.to_string(),
                    workflow_id: exec.workflow_id,
                    status: status_str(exec.status).to_string(),
                    result: None,
                    error: exec.error,
                }),
            )
                .into_response())
        }
    }
}

fn is_terminal(status: ExecutionStatus) -> bool {
    matches!(
        status,
        ExecutionStatus::Completed | ExecutionStatus::Failed | ExecutionStatus::Cancelled
    )
}

// --- Results -----------------------------------------------------------------

/// Summary of one named result in the listing response.
#[derive(Serialize)]
pub struct ResultSummary {
    pub key: String,
    /// Byte length of the stored JSON payload.
    pub bytes: usize,
}

/// Response body for `GET /executions/:id/results`.
#[derive(Serialize)]
pub struct ResultsListView {
    pub execution_id: String,
    pub results: Vec<ResultSummary>,
}

/// `GET /executions/:id/results` — list all named results for an execution.
pub async fn list_results(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ResultsListView>, ApiError> {
    let execution_id: ExecutionId = id
        .parse()
        .map_err(|_| ApiError::BadRequest(format!("invalid execution id: {id}")))?;

    // Verify the execution exists before listing results.
    state
        .store
        .get_execution(&execution_id)?
        .ok_or_else(|| ApiError::NotFound(id.clone()))?;

    let items = state.store.list_results(&execution_id)?;
    let results = items
        .iter()
        .map(|(key, bytes)| ResultSummary {
            key: key.clone(),
            bytes: bytes.len(),
        })
        .collect();

    Ok(Json(ResultsListView {
        execution_id: id,
        results,
    }))
}

/// `GET /executions/:id/results/:key` — fetch one named result by key.
///
/// Returns 200 with `Content-Type: application/json` containing the stored
/// value, or 404 if the execution or key does not exist.
pub async fn get_result(
    State(state): State<AppState>,
    Path((id, key)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    let execution_id: ExecutionId = id
        .parse()
        .map_err(|_| ApiError::BadRequest(format!("invalid execution id: {id}")))?;

    // Verify the execution exists.
    state
        .store
        .get_execution(&execution_id)?
        .ok_or_else(|| ApiError::NotFound(id.clone()))?;

    let bytes = state
        .store
        .get_result(&execution_id, &key)?
        .ok_or_else(|| ApiError::NotFound(format!("{id}/results/{key}")))?;

    // The stored bytes are already serialized JSON, so return them directly
    // rather than double-encoding.
    let value: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|e| ApiError::BadRequest(format!("stored result is not valid JSON: {e}")))?;
    Ok(Json(value).into_response())
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
