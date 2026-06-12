//! Operational endpoints: liveness and Prometheus metrics.
//!
//! Counters and histograms accumulate where the work happens (the dispatcher,
//! the runtime, the store). Gauges that describe *current* state — executions
//! by status, queue depth, outstanding leases, timer wheel size, engine
//! channel depth — are computed here at scrape time, which a single-server
//! engine can afford and which guarantees they never go stale.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};

use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;

use gearwork_storage::ExecutionStatus;

use crate::error::ApiError;
use crate::state::AppState;

/// `GET /healthz`
///
/// Liveness only: a 200 means the process is up and serving requests. It
/// deliberately checks nothing else — a health probe that can fail for
/// incidental reasons causes more outages than it prevents.
pub async fn healthz() -> Response {
    Json(serde_json::json!({"status": "ok"})).into_response()
}

/// `GET /metrics`
///
/// Prometheus text-format metrics. Returns 404 when no recorder is installed
/// (the worker-only router, or tests).
pub async fn metrics(State(state): State<AppState>) -> Result<Response, ApiError> {
    let Some(handle) = &state.metrics else {
        return Err(ApiError::NotFound("metrics are not enabled".into()));
    };

    // Executions by status. Every status is set, including zeroes, so a
    // dashboard query never sees a vanishing series.
    let mut by_status: HashMap<ExecutionStatus, u64> = HashMap::new();
    for exec in state.store.list_executions()? {
        *by_status.entry(exec.status).or_insert(0) += 1;
    }
    for status in [
        ExecutionStatus::Running,
        ExecutionStatus::Suspended,
        ExecutionStatus::Completed,
        ExecutionStatus::Failed,
        ExecutionStatus::Cancelled,
    ] {
        let count = by_status.get(&status).copied().unwrap_or(0);
        metrics::gauge!("gearwork_executions", "status" => crate::workflow::status_str(status))
            .set(count as f64);
    }

    // Depth of every queue with waiting tasks. The recorder keeps a series
    // alive once it has seen its label, so a queue that drained since the
    // last scrape must be explicitly zeroed or its old depth lingers.
    static SEEN_QUEUES: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let mut by_queue: HashMap<String, u64> = HashMap::new();
    for task in state.store.list_queued_tasks()? {
        *by_queue.entry(task.queue_name).or_insert(0) += 1;
    }
    {
        let mut seen = SEEN_QUEUES
            .get_or_init(|| Mutex::new(HashSet::new()))
            .lock()
            .expect("seen-queues mutex poisoned");
        for queue in seen.iter() {
            if !by_queue.contains_key(queue) {
                metrics::gauge!("gearwork_queue_depth", "queue" => queue.clone()).set(0.0);
            }
        }
        seen.extend(by_queue.keys().cloned());
    }
    for (queue, depth) in by_queue {
        metrics::gauge!("gearwork_queue_depth", "queue" => queue).set(depth as f64);
    }

    metrics::gauge!("gearwork_leases_outstanding").set(state.store.list_leases()?.len() as f64);

    if let Some(runtime) = &state.runtime {
        metrics::gauge!("gearwork_timer_wheel_size").set(runtime.timer_count().await as f64);
    }

    // The engine channel is the main backpressure point: a 1024-buffer MPSC
    // between the API and the engine loop. Queued = capacity in use.
    let queued = state
        .engine_tx
        .max_capacity()
        .saturating_sub(state.engine_tx.capacity());
    metrics::gauge!("gearwork_engine_channel_queued").set(queued as f64);

    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        handle.render(),
    )
        .into_response())
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
