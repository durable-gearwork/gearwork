//! The HTTP server: route table, binding, and graceful shutdown.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::middleware;
use axum::routing::{get, post};
use axum::Router;
use tokio_util::sync::CancellationToken;
use tower_http::trace::TraceLayer;

use crate::auth::auth_layer;
use crate::error::ApiError;
use crate::state::AppState;
use crate::{activity, audit, batch, cron, ops, worker, workflow};

/// Builds the full route table: client-facing workflow routes, the
/// worker-facing polling routes, and the operational endpoints, with a
/// request-tracing layer.
///
/// When `api_token` is `Some`, every route is guarded by a bearer-token
/// middleware. `GET /healthz` is always unguarded — probes should not need a
/// token.
pub fn router(state: AppState, api_token: Option<Arc<String>>) -> Router {
    let protected = Router::new()
        .route("/metrics", get(ops::metrics))
        .route("/stats", get(ops::stats))
        .route("/workflows", post(workflow::submit))
        .route("/workflows/:name/runs", post(workflow::run_named))
        .route("/activities", get(activity::list_activities))
        .route(
            "/activities/:activity_id/progress",
            get(activity::pmap_progress),
        )
        .route(
            "/activities/:activity_id/children",
            get(activity::list_activity_children),
        )
        .route("/executions", get(workflow::list_executions))
        .route("/executions/:id", get(workflow::get_execution))
        .route("/executions/:id/cancel", post(workflow::cancel_execution))
        .route("/executions/:id/wait", get(workflow::wait_execution))
        .route(
            "/executions/:id/activities",
            get(activity::list_execution_activities),
        )
        .route("/executions/:id/results", get(workflow::list_results))
        .route("/executions/:id/results/:key", get(workflow::get_result))
        .route("/queues/:queue_name/poll", get(worker::poll))
        .route("/queues/:queue_name", get(worker::peek_queue))
        .route(
            "/queues/:queue_name/:task_id/requeue",
            post(worker::requeue),
        )
        .route(
            "/activities/:activity_id/heartbeat",
            post(worker::heartbeat),
        )
        .route("/activities/:activity_id/complete", post(worker::complete))
        .route("/activities/:activity_id/fail", post(worker::fail))
        .route(
            "/activities/:activity_id/log",
            post(activity::append_log).get(activity::get_log),
        )
        .route("/batches", post(batch::start_batch))
        .route("/batches/:batch_id", get(batch::get_batch))
        .route("/batches/:batch_id/results", get(batch::get_batch_results))
        .route("/crons", post(cron::create_cron).get(cron::list_crons))
        .route(
            "/crons/:name",
            get(cron::get_cron).delete(cron::delete_cron),
        )
        .route("/crons/:name/trigger", post(cron::trigger_cron))
        .route("/audit", get(audit::list_audit));

    let protected = if let Some(token) = api_token {
        protected.layer(middleware::from_fn_with_state(token, auth_layer))
    } else {
        protected
    };

    Router::new()
        .route("/healthz", get(ops::healthz))
        .merge(protected)
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

/// Runs the HTTP server until `cancel` is triggered.
///
/// Binds `bind_addr`, serves the full router, and shuts down gracefully when the
/// cancellation token fires — letting in-flight requests finish.
///
/// `api_token` guards every route except `GET /healthz` when set; see
/// [`router`] for details.
pub async fn run(
    state: AppState,
    bind_addr: SocketAddr,
    cancel: CancellationToken,
    api_token: Option<Arc<String>>,
) -> Result<(), ApiError> {
    let app = router(state, api_token);
    let listener = tokio::net::TcpListener::bind(bind_addr)
        .await
        .map_err(|e| ApiError::BadRequest(format!("bind {bind_addr}: {e}")))?;
    tracing::info!("gearwork API listening on {bind_addr}");

    // `into_make_service_with_connect_info` exposes the peer address to handlers
    // via `ConnectInfo<SocketAddr>`, which the audit log records as the actor.
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        cancel.cancelled().await;
        tracing::info!("API server shutting down");
    })
    .await
    .map_err(|e| ApiError::BadRequest(format!("serve: {e}")))?;
    Ok(())
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
