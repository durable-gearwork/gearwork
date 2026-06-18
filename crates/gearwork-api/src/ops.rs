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
use chrono::{DateTime, Duration, DurationRound, Utc};
use serde::{Deserialize, Serialize};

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

/// Query for `GET /stats`: `window` and `bucket` as duration strings
/// (e.g. `24h`, `1h`, `15m`). Both default sensibly when omitted.
#[derive(Debug, Deserialize)]
pub struct StatsQuery {
    /// How far back to look. Defaults to `24h`.
    pub window: Option<String>,
    /// Bucket width. Defaults to `1h`.
    pub bucket: Option<String>,
}

/// One time bucket of execution counts.
#[derive(Debug, Serialize)]
pub struct StatsBucket {
    /// Bucket start (inclusive), RFC 3339 UTC.
    pub bucket_start: String,
    /// Executions whose `created_at` falls in this bucket.
    pub started: u64,
    /// Executions that reached `Completed` in this bucket (by `updated_at`).
    pub completed: u64,
    /// Executions that reached `Failed` in this bucket.
    pub failed: u64,
    /// Executions that were `Cancelled` in this bucket.
    pub cancelled: u64,
}

/// The `GET /stats` response.
#[derive(Debug, Serialize)]
pub struct StatsResponse {
    /// Echoed window, in seconds.
    pub window_seconds: i64,
    /// Echoed bucket width, in seconds.
    pub bucket_seconds: i64,
    /// Buckets oldest-first, fully covering the window (gaps are zero-filled).
    pub buckets: Vec<StatsBucket>,
}

/// `GET /stats?window=24h&bucket=1h`
///
/// Time-bucketed execution counts over a trailing window. `started` counts by
/// `created_at`; terminal counts (`completed`/`failed`/`cancelled`) by
/// `updated_at`. Computed by scanning the executions partition — affordable for
/// a single-server engine and free of any external time-series database.
///
/// Buckets are aligned to the bucket width from the Unix epoch so the same
/// instant always lands in the same bucket regardless of when the query runs.
pub async fn stats(
    State(state): State<AppState>,
    axum::extract::Query(query): axum::extract::Query<StatsQuery>,
) -> Result<Response, ApiError> {
    let window = parse_window_duration(query.window.as_deref().unwrap_or("24h"))?;
    let bucket = parse_window_duration(query.bucket.as_deref().unwrap_or("1h"))?;
    if bucket > window {
        return Err(ApiError::BadRequest(
            "bucket must not be larger than window".into(),
        ));
    }

    let now = Utc::now();
    // Align the window end up to a bucket boundary so the newest bucket is whole.
    let end = now
        .duration_round(bucket)
        .map_err(|e| ApiError::BadRequest(format!("bad bucket width: {e}")))?;
    let end = if end < now { end + bucket } else { end };
    let start = end - window;
    let n_buckets = (window.num_seconds() / bucket.num_seconds()).max(1) as usize;

    // Zero-filled buckets, indexed by offset from `start`.
    let mut buckets: Vec<StatsBucket> = (0..n_buckets)
        .map(|i| StatsBucket {
            bucket_start: (start + bucket * (i as i32)).to_rfc3339(),
            started: 0,
            completed: 0,
            failed: 0,
            cancelled: 0,
        })
        .collect();

    let bucket_index = |t: DateTime<Utc>| -> Option<usize> {
        if t < start || t >= end {
            return None;
        }
        let idx = ((t - start).num_seconds() / bucket.num_seconds()) as usize;
        (idx < n_buckets).then_some(idx)
    };

    for exec in state.store.list_executions()? {
        if let Some(i) = bucket_index(exec.created_at) {
            buckets[i].started += 1;
        }
        // Terminal events are stamped on updated_at when the status was set.
        match exec.status {
            ExecutionStatus::Completed => {
                if let Some(i) = bucket_index(exec.updated_at) {
                    buckets[i].completed += 1;
                }
            }
            ExecutionStatus::Failed => {
                if let Some(i) = bucket_index(exec.updated_at) {
                    buckets[i].failed += 1;
                }
            }
            ExecutionStatus::Cancelled => {
                if let Some(i) = bucket_index(exec.updated_at) {
                    buckets[i].cancelled += 1;
                }
            }
            ExecutionStatus::Running | ExecutionStatus::Suspended => {}
        }
    }

    Ok(Json(StatsResponse {
        window_seconds: window.num_seconds(),
        bucket_seconds: bucket.num_seconds(),
        buckets,
    })
    .into_response())
}

/// Parses a duration string like `30s`, `15m`, `24h`, `7d` into a positive
/// [`chrono::Duration`]. A bare number is rejected — the unit is required so an
/// ambiguous value can never be silently misread.
fn parse_window_duration(s: &str) -> Result<Duration, ApiError> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).ok_or_else(|| {
        ApiError::BadRequest(format!("missing time unit in `{s}` (try `1h`, `15m`)"))
    })?;
    let (num, unit) = s.split_at(split);
    let value: i64 = num
        .parse()
        .map_err(|_| ApiError::BadRequest(format!("invalid number in duration `{s}`")))?;
    if value <= 0 {
        return Err(ApiError::BadRequest(format!(
            "duration `{s}` must be positive"
        )));
    }
    let secs = match unit {
        "s" | "sec" | "secs" => value,
        "m" | "min" | "mins" => value * 60,
        "h" | "hr" | "hrs" => value * 3600,
        "d" | "day" | "days" => value * 86_400,
        other => {
            return Err(ApiError::BadRequest(format!(
                "unknown time unit `{other}` (use s, m, h, or d)"
            )))
        }
    };
    Ok(Duration::seconds(secs))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_common_durations() {
        assert_eq!(parse_window_duration("30s").unwrap(), Duration::seconds(30));
        assert_eq!(parse_window_duration("15m").unwrap(), Duration::minutes(15));
        assert_eq!(parse_window_duration("24h").unwrap(), Duration::hours(24));
        assert_eq!(parse_window_duration("7d").unwrap(), Duration::days(7));
    }

    #[test]
    fn rejects_bare_number_and_bad_unit_and_nonpositive() {
        assert!(parse_window_duration("30").is_err());
        assert!(parse_window_duration("5y").is_err());
        assert!(parse_window_duration("0h").is_err());
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
