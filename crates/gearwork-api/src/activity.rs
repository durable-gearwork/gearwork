//! Activity listing and log endpoints: global and per-execution views.

use std::path::{Path, PathBuf};

use axum::body::Body;
use axum::extract::{Path as AxumPath, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

use gearwork_storage::{ActivityStatus, ExecutionId, WorkflowEvent};

use crate::error::ApiError;
use crate::state::AppState;

/// The wire representation of one activity.
#[derive(Debug, Serialize)]
pub struct ActivityView {
    pub activity_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    pub execution_id: String,
    pub name: String,
    pub args: serde_json::Value,
    pub status: String,
    pub scheduled_at: String,
    pub updated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_id: Option<String>,
}

impl From<gearwork_storage::ActivityRecord> for ActivityView {
    fn from(r: gearwork_storage::ActivityRecord) -> Self {
        ActivityView {
            activity_id: r.activity_id.to_string(),
            parent_id: r.parent_id.map(|id| id.to_string()),
            execution_id: r.execution_id.to_string(),
            name: r.name,
            args: r.args,
            status: status_str(r.status).to_string(),
            scheduled_at: r.scheduled_at.to_rfc3339(),
            updated_at: r.updated_at.to_rfc3339(),
            log_id: r.log_id.map(|id| id.to_string()),
        }
    }
}

fn status_str(s: ActivityStatus) -> &'static str {
    match s {
        ActivityStatus::Scheduled => "scheduled",
        ActivityStatus::Running => "running",
        ActivityStatus::Completed => "completed",
        ActivityStatus::Failed => "failed",
    }
}

fn parse_status(s: &str) -> Result<ActivityStatus, ApiError> {
    match s {
        "scheduled" => Ok(ActivityStatus::Scheduled),
        "running" => Ok(ActivityStatus::Running),
        "completed" => Ok(ActivityStatus::Completed),
        "failed" => Ok(ActivityStatus::Failed),
        other => Err(ApiError::BadRequest(format!(
            "unknown activity status `{other}`"
        ))),
    }
}

/// Returns `<log_dir>/<xx>/<uuid>` for a given log id.
fn log_path(log_dir: &Path, log_id: Uuid) -> PathBuf {
    let hex = format!("{:x}", log_id.as_simple());
    let prefix = &hex[..2];
    log_dir.join(prefix).join(hex)
}

// --- Global listing ----------------------------------------------------------

/// Query parameters for `GET /activities`.
#[derive(Debug, Deserialize, Default)]
pub struct ListActivitiesQuery {
    /// Filter to one execution.
    #[serde(default)]
    pub execution_id: Option<String>,
    /// Filter to one activity name.
    #[serde(default)]
    pub name: Option<String>,
    /// Filter by status (`scheduled`, `running`, `completed`, `failed`).
    #[serde(default)]
    pub status: Option<String>,
    /// Page size, capped at 500. Defaults to 50.
    #[serde(default)]
    pub limit: Option<usize>,
    /// The `next_cursor` of the previous page.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Response body for `GET /activities`.
#[derive(Debug, Serialize)]
pub struct ListActivitiesResponse {
    pub activities: Vec<ActivityView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// `GET /activities?execution_id=...&name=...&status=...&limit=50&cursor=...`
///
/// Lists activity invocations from the global index. Supports filtering by
/// execution, name, and status. Cursor-paginated on activity id.
pub async fn list_activities(
    State(state): State<AppState>,
    axum::extract::Query(query): axum::extract::Query<ListActivitiesQuery>,
) -> Result<Response, ApiError> {
    let execution_id = match &query.execution_id {
        None => None,
        Some(s) => Some(
            s.parse::<ExecutionId>()
                .map_err(|e| ApiError::BadRequest(format!("invalid execution_id: {e}")))?,
        ),
    };
    let status = match query.status.as_deref() {
        None => None,
        Some(s) => Some(parse_status(s)?),
    };
    let cursor = match &query.cursor {
        None => None,
        Some(s) => Some(
            Uuid::parse_str(s).map_err(|e| ApiError::BadRequest(format!("invalid cursor: {e}")))?,
        ),
    };
    let limit = query.limit.unwrap_or(50).clamp(1, 500);

    let page = state.store.list_activity_records_page(
        cursor,
        limit,
        execution_id.as_ref(),
        query.name.as_deref(),
        status,
    )?;

    let activities = page.records.into_iter().map(ActivityView::from).collect();

    Ok(Json(ListActivitiesResponse {
        activities,
        next_cursor: page.next_cursor.map(|id| id.to_string()),
    })
    .into_response())
}

// --- Per-execution listing ---------------------------------------------------

/// Response body for `GET /executions/:id/activities`.
#[derive(Debug, Serialize)]
pub struct ExecutionActivitiesResponse {
    pub execution_id: String,
    pub activities: Vec<ActivityView>,
}

/// `GET /executions/:id/activities`
///
/// Lists all activity invocations for one execution, in history order, with
/// current status from the index.
pub async fn list_execution_activities(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Result<Response, ApiError> {
    let execution_id: ExecutionId = id
        .parse()
        .map_err(|e| ApiError::BadRequest(format!("invalid execution id: {e}")))?;

    state
        .store
        .get_execution(&execution_id)?
        .ok_or_else(|| ApiError::NotFound(id.clone()))?;

    let history = state.store.read_history(&execution_id)?;

    // Collect activity ids in history order, then pull each record from the
    // index for accurate timestamps and status.
    let mut seen = std::collections::HashSet::new();
    let mut activity_ids: Vec<Uuid> = Vec::new();
    for (_seq, event) in &history {
        if let WorkflowEvent::ActivityScheduled { activity_id, .. } = event {
            if seen.insert(*activity_id) {
                activity_ids.push(*activity_id);
            }
        }
    }

    let mut activities = Vec::with_capacity(activity_ids.len());
    for activity_id in activity_ids {
        if let Some(record) = state.store.get_activity_record(activity_id)? {
            activities.push(ActivityView::from(record));
        }
    }

    Ok(Json(ExecutionActivitiesResponse {
        execution_id: id,
        activities,
    })
    .into_response())
}

// --- Pmap / parent progress --------------------------------------------------

/// Response body for `GET /activities/:parent_id/progress`.
///
/// Aggregate status of every activity spawned by one parent form (typically a
/// `pmap`). `total` is the number of child activities indexed so far; the four
/// status counts sum to `total`.
#[derive(Debug, Serialize)]
pub struct PmapProgressResponse {
    pub parent_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub total: u64,
    pub scheduled: u64,
    pub running: u64,
    pub completed: u64,
    pub failed: u64,
    /// Convenience: `completed + failed` over `total`, the fraction of children
    /// that have reached a terminal state. `0.0` when nothing is indexed yet.
    pub fraction_done: f64,
}

/// `GET /activities/:parent_id/progress`
///
/// Returns the in-progress status of the activities a parent form spawned —
/// the per-pmap view. Folds the child records into status counts in one scan.
/// A parent with no children indexed yet returns zeroed counts (not a 404):
/// the pmap may simply not have expanded its tasks yet.
pub async fn pmap_progress(
    State(state): State<AppState>,
    AxumPath(parent_id): AxumPath<String>,
) -> Result<Response, ApiError> {
    let parent_id = Uuid::parse_str(&parent_id)
        .map_err(|e| ApiError::BadRequest(format!("invalid parent id: {e}")))?;

    let progress = state.store.pmap_progress(parent_id)?;
    let terminal = progress.completed + progress.failed;
    let fraction_done = if progress.total == 0 {
        0.0
    } else {
        terminal as f64 / progress.total as f64
    };

    Ok(Json(PmapProgressResponse {
        parent_id: parent_id.to_string(),
        execution_id: progress.execution_id.map(|id| id.to_string()),
        name: progress.name,
        total: progress.total,
        scheduled: progress.scheduled,
        running: progress.running,
        completed: progress.completed,
        failed: progress.failed,
        fraction_done,
    })
    .into_response())
}

/// `GET /activities/:parent_id/children`
///
/// Lists every activity spawned by one parent form, in activity-id order. The
/// full per-child detail behind the aggregate `pmap_progress` returns.
pub async fn list_activity_children(
    State(state): State<AppState>,
    AxumPath(parent_id): AxumPath<String>,
) -> Result<Response, ApiError> {
    let parent_id = Uuid::parse_str(&parent_id)
        .map_err(|e| ApiError::BadRequest(format!("invalid parent id: {e}")))?;

    let activities: Vec<ActivityView> = state
        .store
        .list_activity_children(parent_id)?
        .into_iter()
        .map(ActivityView::from)
        .collect();

    Ok(Json(ListActivitiesResponse {
        activities,
        next_cursor: None,
    })
    .into_response())
}

// --- Activity logs -----------------------------------------------------------

/// `POST /activities/:activity_id/log`
///
/// Appends a chunk of plain-text log output to the activity's log file. Creates
/// the file (and its two-hex-digit subdirectory) on the first call, assigning a
/// new log id. The log id is stored on the activity record so `GET .../log` can
/// find it.
///
/// The request body is raw `text/plain`. No Content-Type enforcement — any body
/// bytes are appended verbatim.
pub async fn append_log(
    State(state): State<AppState>,
    AxumPath(activity_id): AxumPath<String>,
    body: axum::body::Bytes,
) -> Result<Response, ApiError> {
    let activity_id = Uuid::parse_str(&activity_id)
        .map_err(|e| ApiError::BadRequest(format!("invalid activity id: {e}")))?;

    let mut record = state
        .store
        .get_activity_record(activity_id)?
        .ok_or_else(|| ApiError::NotFound(activity_id.to_string()))?;

    // Assign a log id on first write, creating the shard directory.
    let log_id = match record.log_id {
        Some(id) => id,
        None => {
            let id = Uuid::new_v4();
            let path = log_path(&state.log_dir, id);
            let parent = path.parent().expect("log path has parent");
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| ApiError::Internal(format!("create log dir: {e}")))?;
            record.log_id = Some(id);
            record.updated_at = chrono::Utc::now();
            state.store.put_activity_record(&record)?;
            id
        }
    };

    let path = log_path(&state.log_dir, log_id);
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .await
        .map_err(|e| ApiError::Internal(format!("open log file: {e}")))?;
    file.write_all(&body)
        .await
        .map_err(|e| ApiError::Internal(format!("write log chunk: {e}")))?;

    Ok((
        StatusCode::OK,
        Json(serde_json::json!({"log_id": log_id.to_string()})),
    )
        .into_response())
}

/// `GET /activities/:activity_id/log`
///
/// Returns the full log file for an activity as `text/plain`. Returns 404 if
/// the activity has no log yet.
pub async fn get_log(
    State(state): State<AppState>,
    AxumPath(activity_id): AxumPath<String>,
) -> Result<Response, ApiError> {
    let activity_id = Uuid::parse_str(&activity_id)
        .map_err(|e| ApiError::BadRequest(format!("invalid activity id: {e}")))?;

    let record = state
        .store
        .get_activity_record(activity_id)?
        .ok_or_else(|| ApiError::NotFound(activity_id.to_string()))?;

    let log_id = record
        .log_id
        .ok_or_else(|| ApiError::NotFound(format!("{activity_id}/log")))?;

    let path = log_path(&state.log_dir, log_id);
    let bytes = tokio::fs::read(&path).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            ApiError::NotFound(format!("{activity_id}/log"))
        } else {
            ApiError::Internal(format!("read log file: {e}"))
        }
    })?;

    Ok((
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        Body::from(bytes),
    )
        .into_response())
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
