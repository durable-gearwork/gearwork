//! Batch endpoints: start many executions of the same workflow at once, and
//! query them as a group.
//!
//! A batch is a named group of executions launched together via `POST /batches`.
//! All member executions carry the same `batch_id` on their `ExecutionState`,
//! so they can be queried and aggregated without external bookkeeping.

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};

use gearwork_storage::ExecutionStatus;

use crate::error::ApiError;
use crate::state::AppState;

/// Body of `POST /batches`.
#[derive(Debug, Deserialize)]
pub struct StartBatchBody {
    /// A stable, caller-supplied identifier for this batch. Reusing an id
    /// does not replace existing executions — it just tags the new ones with
    /// the same id.
    pub batch_id: String,
    /// The registered workflow to run for each item.
    pub workflow_name: String,
    /// One element per execution to start. Each element is bound to the
    /// workflow's parameters as its argument map.
    pub items: Vec<serde_json::Value>,
    /// Optional per-execution deadline, in seconds.
    #[serde(default)]
    pub deadline_seconds: Option<f64>,
}

/// Response from `POST /batches`.
#[derive(Debug, Serialize)]
pub struct StartBatchResponse {
    pub batch_id: String,
    pub execution_ids: Vec<String>,
}

/// `POST /batches`
///
/// Starts one execution per item in `items`, all tagged with `batch_id`.
pub async fn start_batch(
    State(state): State<AppState>,
    Json(body): Json<StartBatchBody>,
) -> Result<Response, ApiError> {
    let runtime = state.runtime.as_ref().ok_or(ApiError::EngineUnavailable)?;
    let ids = runtime
        .start_batch(
            body.batch_id.clone(),
            body.workflow_name,
            body.items,
            body.deadline_seconds,
        )
        .await
        .map_err(|e| ApiError::BadRequest(e.to_string()))?;
    Ok((
        StatusCode::CREATED,
        Json(StartBatchResponse {
            batch_id: body.batch_id,
            execution_ids: ids.iter().map(|id| id.to_string()).collect(),
        }),
    )
        .into_response())
}

/// Aggregate status counts for a batch.
#[derive(Debug, Serialize)]
pub struct BatchStatus {
    pub batch_id: String,
    pub total: usize,
    pub completed: usize,
    pub failed: usize,
    pub cancelled: usize,
    pub running: usize,
    pub suspended: usize,
}

/// `GET /batches/:batch_id`
///
/// Returns aggregate status counts for all executions in the batch.
pub async fn get_batch(
    State(state): State<AppState>,
    Path(batch_id): Path<String>,
) -> Result<Response, ApiError> {
    let mut total = 0usize;
    let mut completed = 0usize;
    let mut failed = 0usize;
    let mut cancelled = 0usize;
    let mut running = 0usize;
    let mut suspended = 0usize;

    let mut cursor = None;
    loop {
        let page = state.store.list_executions_page(
            cursor.as_ref(),
            500,
            None,
            None,
            Some(batch_id.as_str()),
        )?;
        for exec in &page.executions {
            total += 1;
            match exec.status {
                ExecutionStatus::Completed => completed += 1,
                ExecutionStatus::Failed => failed += 1,
                ExecutionStatus::Cancelled => cancelled += 1,
                ExecutionStatus::Running => running += 1,
                ExecutionStatus::Suspended => suspended += 1,
            }
        }
        match page.next_cursor {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }

    Ok(Json(BatchStatus {
        batch_id,
        total,
        completed,
        failed,
        cancelled,
        running,
        suspended,
    })
    .into_response())
}

/// One completed execution's result.
#[derive(Debug, Serialize)]
pub struct BatchResult {
    pub execution_id: String,
    pub result: serde_json::Value,
}

/// `GET /batches/:batch_id/results`
///
/// Returns the final result for every completed execution in the batch.
/// Executions still in progress are excluded.
pub async fn get_batch_results(
    State(state): State<AppState>,
    Path(batch_id): Path<String>,
) -> Result<Response, ApiError> {
    let mut results = Vec::new();
    let mut cursor = None;
    loop {
        let page = state.store.list_executions_page(
            cursor.as_ref(),
            500,
            Some(ExecutionStatus::Completed),
            None,
            Some(batch_id.as_str()),
        )?;
        for exec in &page.executions {
            // Read the WorkflowCompleted event to get the final result.
            let result = state
                .store
                .read_history(&exec.execution_id)?
                .into_iter()
                .find_map(|(_, event)| {
                    if let gearwork_storage::WorkflowEvent::WorkflowCompleted { result } = event {
                        Some(result)
                    } else {
                        None
                    }
                })
                .unwrap_or(serde_json::Value::Null);
            results.push(BatchResult {
                execution_id: exec.execution_id.to_string(),
                result,
            });
        }
        match page.next_cursor {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }
    Ok(Json(results).into_response())
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
