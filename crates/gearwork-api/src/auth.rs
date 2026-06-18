//! Static bearer-token authentication middleware.
//!
//! When `api_token` is set in config, every request must carry
//! `Authorization: Bearer <token>`. Requests without the header, with the
//! wrong scheme, or with the wrong token get `401 Unauthorized`. A constant-
//! time comparison prevents timing attacks on the token value.
//!
//! When `api_token` is `None`, the middleware is a no-op; auth is off and
//! the caller is responsible for network-level access control.

use axum::extract::Request;
use axum::http::{header, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;

/// Axum middleware function that enforces bearer-token auth.
///
/// Attach with
/// ```ignore
/// Router::new()
///     ...
///     .layer(axum::middleware::from_fn_with_state(
///         token.clone(),
///         auth_layer,
///     ))
/// ```
/// where `token: Arc<String>` holds the expected token value.
pub async fn auth_layer(
    axum::extract::State(token): axum::extract::State<std::sync::Arc<String>>,
    req: Request,
    next: Next,
) -> Response {
    let provided = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "));

    match provided {
        Some(t) if constant_time_eq(t.as_bytes(), token.as_bytes()) => next.run(req).await,
        _ => (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({"error": "missing or invalid Authorization header"})),
        )
            .into_response(),
    }
}

/// Constant-time byte comparison to prevent timing-based token leakage.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter()
        .zip(b.iter())
        .fold(0u8, |acc, (x, y)| acc | (x ^ y))
        == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_time_eq_same() {
        assert!(constant_time_eq(b"secret", b"secret"));
    }

    #[test]
    fn constant_time_eq_diff() {
        assert!(!constant_time_eq(b"secret", b"wrong!"));
    }

    #[test]
    fn constant_time_eq_different_length() {
        assert!(!constant_time_eq(b"short", b"longer-value"));
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
