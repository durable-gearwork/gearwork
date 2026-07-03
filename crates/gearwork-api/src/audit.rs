//! Control-plane audit endpoints and the shared recording helper.
//!
//! Every mutating control-plane handler (cron create/delete/trigger, execution
//! cancel, workflow register, dead-letter requeue) calls [`record`] to append an
//! [`AuditEntry`]. Recording is best-effort: a failed audit write is logged and
//! swallowed so it can never block the operation being audited.

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, State};
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::Utc;
use serde::{Deserialize, Serialize};

use gearwork_storage::{AuditEntry, StorageError};

use crate::error::ApiError;
use crate::state::AppState;

/// Appends an audit entry for a control-plane action. Best-effort: errors are
/// logged, never returned, so auditing failures don't fail the request.
///
/// `source` is the peer address from `ConnectInfo`, when available. Pass
/// `detail` for a cancel reason, the list of registered workflows, etc.
pub fn record(
    state: &AppState,
    source: Option<SocketAddr>,
    action: &str,
    target: impl Into<String>,
    detail: Option<String>,
) {
    let entry = AuditEntry::new(Utc::now(), action, target)
        .with_source(source.map(|a| a.to_string()))
        .with_detail(detail);
    if let Err(e) = state.store.append_audit(&entry) {
        tracing::warn!(action, error = %e, "failed to write audit entry");
    }
}

/// Query for `GET /audit`: cursor pagination, newest first.
#[derive(Debug, Deserialize)]
pub struct AuditQuery {
    /// Opaque cursor from a previous page's `next_cursor`.
    pub cursor: Option<String>,
    /// Page size, clamped to `1..=500`. Defaults to 50.
    pub limit: Option<usize>,
}

/// One audit entry on the wire.
#[derive(Debug, Serialize)]
pub struct AuditEntryResponse {
    pub timestamp: String,
    pub action: String,
    pub target: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// The `GET /audit` response.
#[derive(Debug, Serialize)]
pub struct AuditResponse {
    pub entries: Vec<AuditEntryResponse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// `GET /audit?cursor=...&limit=50`
///
/// Lists control-plane audit entries newest first.
pub async fn list_audit(
    State(state): State<AppState>,
    axum::extract::Query(query): axum::extract::Query<AuditQuery>,
) -> Result<Response, ApiError> {
    let limit = query.limit.unwrap_or(50).clamp(1, 500);
    let page = state
        .store
        .list_audit_page(query.cursor.as_deref(), limit)
        .map_err(|e| match e {
            // A bad cursor is the caller's fault, not a server error.
            StorageError::InvalidCursor(c) => ApiError::BadRequest(format!("invalid cursor: {c}")),
            other => ApiError::Storage(other),
        })?;

    let entries = page
        .entries
        .into_iter()
        .map(|e| AuditEntryResponse {
            timestamp: e.timestamp.to_rfc3339(),
            action: e.action,
            target: e.target,
            source: e.source,
            detail: e.detail,
        })
        .collect();

    Ok(Json(AuditResponse {
        entries,
        next_cursor: page.next_cursor,
    })
    .into_response())
}

/// Extracts the peer address from an optional `ConnectInfo` extractor. Handlers
/// take `Option<ConnectInfo<SocketAddr>>` so they still work in tests that route
/// without connect-info wiring.
pub fn source_of(connect_info: &Option<ConnectInfo<SocketAddr>>) -> Option<SocketAddr> {
    connect_info.as_ref().map(|ci| ci.0)
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
