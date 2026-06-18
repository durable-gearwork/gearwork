//! The HTTP API: worker polling, activity completion, workflow submission, and
//! execution status.
//!
//! The layer is deliberately thin. It reads from and writes to the
//! [`Store`](gearwork_storage::Store), appends the right
//! [`gearwork_storage::WorkflowEvent`] to history, and pokes
//! the runtime — either through an mpsc channel of
//! [`gearwork_engine::EngineEvent`]s (worker results) or by calling the runtime
//! directly (workflow submission). All the real work of advancing a workflow
//! happens in the engine loop, not in a request handler.

pub mod activity;
pub mod audit;
pub mod auth;
pub mod batch;
pub mod cron;
pub mod error;
pub mod ops;
pub mod server;
pub mod state;
pub mod worker;
pub mod workflow;

pub use error::ApiError;
pub use server::{router, run};
pub use state::AppState;

use axum::routing::{get, post};
use axum::Router;

/// Builds just the worker-facing routes (polling and completion).
///
/// Used in isolation by tests and by deployments that expose only the worker
/// API. The full server uses [`server::router`].
pub fn worker_router(state: AppState) -> Router {
    Router::new()
        .route("/queues/:queue_name/poll", get(worker::poll))
        .route(
            "/activities/:activity_id/heartbeat",
            post(worker::heartbeat),
        )
        .route("/activities/:activity_id/complete", post(worker::complete))
        .route("/activities/:activity_id/fail", post(worker::fail))
        .with_state(state)
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
