//! The API error type and its HTTP rendering.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;

/// Anything an API handler can fail with.
#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    /// A storage operation failed.
    #[error("storage error: {0}")]
    Storage(#[from] gearwork_storage::StorageError),

    /// A path or body parameter was malformed (e.g. a non-UUID activity id).
    #[error("bad request: {0}")]
    BadRequest(String),

    /// The referenced activity has no pending task.
    #[error("activity not found: {0}")]
    NotFound(String),

    /// The request conflicts with the task's current state — e.g. completing
    /// a task whose lease expired, or one that was never leased.
    #[error("conflict: {0}")]
    Conflict(String),

    /// The runtime notification channel is closed — the engine has shut down.
    #[error("engine unavailable")]
    EngineUnavailable,

    /// An unexpected server-side failure (I/O error, etc.).
    #[error("internal error: {0}")]
    Internal(String),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self {
            ApiError::BadRequest(_) => StatusCode::BAD_REQUEST,
            ApiError::NotFound(_) => StatusCode::NOT_FOUND,
            ApiError::Conflict(_) => StatusCode::CONFLICT,
            ApiError::EngineUnavailable => StatusCode::SERVICE_UNAVAILABLE,
            ApiError::Storage(_) | ApiError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let body = Json(serde_json::json!({ "error": self.to_string() }));
        (status, body).into_response()
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
