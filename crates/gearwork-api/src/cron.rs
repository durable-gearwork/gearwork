//! Cron schedule management endpoints.
//!
//! Cron schedules fire recurring workflow executions. The schedule expression
//! follows the standard 5-field cron format (`minute hour day-of-month month
//! day-of-week`).

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};

use gearwork_engine::CronDef;

use crate::audit;
use crate::error::ApiError;
use crate::state::AppState;

/// Body of `POST /crons` — register or overwrite a cron schedule.
#[derive(Debug, Deserialize)]
pub struct CreateCronBody {
    /// Unique name for this schedule.
    pub name: String,
    /// The registered workflow to invoke.
    pub workflow_name: String,
    /// Standard 5-field cron expression, e.g. `"0 2 * * *"`.
    pub schedule: String,
    /// Args passed to the workflow at each firing. Defaults to `{}`.
    #[serde(default)]
    pub args: serde_json::Value,
    /// Whether this schedule should fire. Defaults to `true`.
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Optional per-run deadline override, in seconds.
    #[serde(default)]
    pub deadline_seconds: Option<f64>,
    /// Optional IANA timezone (e.g. `"America/New_York"`) the schedule is
    /// interpreted in. Defaults to UTC when omitted.
    #[serde(default)]
    pub timezone: Option<String>,
}

fn default_enabled() -> bool {
    true
}

/// `POST /crons`
///
/// Registers or overwrites a cron schedule definition and arms the first
/// timer on the wheel.
pub async fn create_cron(
    State(state): State<AppState>,
    connect_info: Option<ConnectInfo<SocketAddr>>,
    Json(body): Json<CreateCronBody>,
) -> Result<Response, ApiError> {
    let runtime = state.runtime.as_ref().ok_or(ApiError::EngineUnavailable)?;

    // Validate the schedule expression before persisting. Promote 5-field
    // expressions to 7-field format the cron crate expects.
    let normalized = gearwork_engine::cron::normalize_schedule(&body.schedule);
    let _: cron::Schedule = normalized
        .parse()
        .map_err(|e| ApiError::BadRequest(format!("invalid cron expression: {e}")))?;

    // Reject an unknown timezone up front; otherwise the schedule would persist
    // but never fire (next-fire computation silently returns None).
    if let Some(tz) = &body.timezone {
        if !gearwork_engine::is_valid_timezone(tz) {
            return Err(ApiError::BadRequest(format!("unknown timezone: {tz}")));
        }
    }

    let def = CronDef {
        name: body.name.clone(),
        workflow_name: body.workflow_name,
        schedule: body.schedule,
        args: body.args,
        enabled: body.enabled,
        deadline_seconds: body.deadline_seconds,
        timezone: body.timezone,
    };
    let bytes = serde_json::to_vec(&def)
        .map_err(|e| ApiError::BadRequest(format!("failed to parse cron definition: {e}")))?;
    state.store.put_cron(&def.name, &bytes)?;

    // Arm the first firing if enabled.
    if def.enabled {
        runtime.schedule_cron_next(&def).await;
    }

    audit::record(
        &state,
        audit::source_of(&connect_info),
        "cron.create",
        &def.name,
        Some(format!(
            "workflow={} schedule={:?}",
            def.workflow_name, def.schedule
        )),
    );

    Ok((StatusCode::CREATED, Json(CronResponse::from(def))).into_response())
}

/// `GET /crons`
///
/// Lists all registered cron schedules.
pub async fn list_crons(State(state): State<AppState>) -> Result<Response, ApiError> {
    let mut crons = Vec::new();
    for (_, bytes) in state.store.list_crons()? {
        let def: CronDef = serde_json::from_slice(&bytes)
            .map_err(|e| ApiError::BadRequest(format!("failed to parse cron definition: {e}")))?;
        crons.push(CronResponse::from(def));
    }
    Ok(Json(crons).into_response())
}

/// `GET /crons/:name`
pub async fn get_cron(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let bytes = state
        .store
        .get_cron(&name)?
        .ok_or_else(|| ApiError::NotFound(format!("cron `{name}` not found")))?;
    let def: CronDef = serde_json::from_slice(&bytes)
        .map_err(|e| ApiError::BadRequest(format!("failed to parse cron definition: {e}")))?;
    Ok(Json(CronResponse::from(def)).into_response())
}

/// `DELETE /crons/:name`
///
/// Removes the cron schedule. Any already-armed timer fires harmlessly (it
/// finds no definition and logs a warning).
pub async fn delete_cron(
    State(state): State<AppState>,
    connect_info: Option<ConnectInfo<SocketAddr>>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    state.store.delete_cron(&name)?;
    audit::record(
        &state,
        audit::source_of(&connect_info),
        "cron.delete",
        &name,
        None,
    );
    Ok(StatusCode::NO_CONTENT.into_response())
}

/// `POST /crons/:name/trigger`
///
/// Fires the cron immediately, starting one execution. Useful for testing
/// and manual reruns without waiting for the scheduled time.
pub async fn trigger_cron(
    State(state): State<AppState>,
    connect_info: Option<ConnectInfo<SocketAddr>>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let runtime = state.runtime.as_ref().ok_or(ApiError::EngineUnavailable)?;
    let bytes = state
        .store
        .get_cron(&name)?
        .ok_or_else(|| ApiError::NotFound(format!("cron `{name}` not found")))?;
    let def: CronDef = serde_json::from_slice(&bytes)
        .map_err(|e| ApiError::BadRequest(format!("failed to parse cron definition: {e}")))?;

    let execution_id = runtime
        .start_named(&def.workflow_name, def.args.clone(), def.deadline_seconds)
        .await
        .map_err(|e| ApiError::BadRequest(e.to_string()))?;

    audit::record(
        &state,
        audit::source_of(&connect_info),
        "cron.trigger",
        &name,
        Some(format!("execution={execution_id}")),
    );

    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({
            "cron_name": name,
            "execution_id": execution_id.to_string(),
        })),
    )
        .into_response())
}

/// The API representation of a cron schedule (same as `CronDef` but as a
/// serializable response struct).
#[derive(Debug, Serialize)]
pub struct CronResponse {
    pub name: String,
    pub workflow_name: String,
    pub schedule: String,
    pub args: serde_json::Value,
    pub enabled: bool,
    pub deadline_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
}

impl From<CronDef> for CronResponse {
    fn from(def: CronDef) -> Self {
        Self {
            name: def.name,
            workflow_name: def.workflow_name,
            schedule: def.schedule,
            args: def.args,
            enabled: def.enabled,
            deadline_seconds: def.deadline_seconds,
            timezone: def.timezone,
        }
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
