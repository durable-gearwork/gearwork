//! Tests that the engine actually dispatches activities in parallel, and that
//! the concurrency and rate limits bound that parallelism.
//!
//! These are the regression tests for the "serial engine" bug: the runtime had
//! a multi-thread tokio runtime but awaited each subprocess inline, so only one
//! activity ever ran at a time. The headline test fans a sleeping subprocess
//! out over a `pmap` and asserts the whole batch finishes in far less than the
//! serial sum of the sleeps — i.e. they overlapped. The limiter tests then show
//! that a cap of 1 forces them back into series, and that a rate limit defers
//! dispatches across a window.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use tokio::sync::mpsc::Receiver;
use tokio::sync::Mutex;
use trongoscript::eval::EvalConfig;

use gearwork_storage::{ExecutionStatus, Store};

use crate::definition::{ActivityDefinition, ActivityRegistry, ActivitySpec};
use crate::dispatcher::ActivityDispatcher;
use crate::events::EngineEvent;
use crate::rate_limit::{ConcurrencyLimiter, ConcurrencyPolicy, RateLimitPolicy, RateLimiter};
use crate::timer::TimerWheel;

use super::{ConfigFactory, WorkflowRuntime};

/// A subprocess activity that sleeps `secs` (fractional) then echoes a JSON
/// result. The sleep is what makes overlap observable: if two of these run at
/// once, wall-clock is ~one sleep, not two.
fn sleeping_activity(
    secs: f64,
    concurrency_limit: Option<ConcurrencyPolicy>,
) -> ActivityDefinition {
    ActivityDefinition {
        spec: ActivitySpec::Subprocess {
            cmd: "sh".into(),
            args: vec![
                "-c".into(),
                format!(r#"cat >/dev/null; sleep {secs}; echo '{{"ok":true}}'"#),
            ],
            env: HashMap::new(),
        },
        timeout_seconds: Some(30),
        ttl_seconds: None,
        lease_seconds: None,
        schedule_timeout_seconds: None,
        retry_policy: None,
        rate_limit: None,
        concurrency_limit,
        auto_cache: None,
        log_stdout: false,
        log_stderr: true,
    }
}

/// Builds a runtime over one named subprocess definition plus a `build` builtin
/// that turns a count into a collection for `pmap` to fan out over. The
/// dispatcher is wired with the supplied limiters so the tests can exercise the
/// real acquire path.
fn runtime(
    defs: Vec<(&str, ActivityDefinition)>,
    concurrency: Option<ConcurrencyLimiter>,
    rate: Option<RateLimiter>,
) -> (tempfile::TempDir, WorkflowRuntime, Receiver<EngineEvent>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(Store::open(dir.path()).expect("open store"));
    let (tx, rx) = tokio::sync::mpsc::channel(256);

    let mut registry = ActivityRegistry::new();
    for (name, def) in defs {
        registry.insert(name, def).expect("insert def");
    }

    let mut dispatcher = ActivityDispatcher::new(store.clone());
    dispatcher.register_builtin("build", |args| {
        let count = args
            .get("count")
            .and_then(|v| v.as_f64())
            .map(|f| f as u64)
            .unwrap_or(3);
        Ok(serde_json::Value::Array(
            (0..count).map(|i| serde_json::json!({"idx": i})).collect(),
        ))
    });
    let mut dispatcher = dispatcher.with_registry(registry);
    if let Some(cl) = concurrency {
        dispatcher = dispatcher.with_concurrency_limiter(cl);
    }
    if let Some(rl) = rate {
        dispatcher = dispatcher.with_rate_limiter(rl);
    }

    let wheel = Arc::new(Mutex::new(TimerWheel::new(Utc::now())));
    let config: ConfigFactory = Arc::new(EvalConfig::new);
    let rt = WorkflowRuntime::new(store, Arc::new(dispatcher), wheel, config, tx);
    (dir, rt, rx)
}

// ── headline: activities actually overlap ──────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subprocess_pmap_runs_in_parallel() {
    // 6 items, each sleeping 300 ms. Serial would be ~1.8 s; with real
    // parallelism on a 4-worker runtime it should finish in well under half
    // that. No per-activity cap and a generous global cap, so nothing throttles.
    let limiter = ConcurrencyLimiter::new().with_global_limit(16);
    let (_dir, rt, mut rx) = runtime(
        vec![("sleeper", sleeping_activity(0.3, None))],
        Some(limiter),
        None,
    );
    let src = r#"(let [items (run-activity :name "build" :args {:count 6})]
                   (pmap "sleeper" items))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");

    let started = std::time::Instant::now();
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;
    let elapsed = started.elapsed();

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    // The serial floor is 6 × 300 ms = 1.8 s. Parallel must beat 1.2 s with
    // room to spare; the assertion is loose enough to survive a slow CI box but
    // tight enough to fail the old one-at-a-time engine (which took ≥1.8 s).
    assert!(
        elapsed < std::time::Duration::from_millis(1200),
        "6 × 300 ms subprocesses took {elapsed:?}; expected overlap to finish under 1.2 s \
         (the serial engine would take ≥1.8 s)"
    );
}

// ── a per-activity cap of 1 forces them back into series ────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn per_activity_cap_of_one_serializes() {
    // Same workload, but the activity is capped at 1 in-flight. Now the sleeps
    // cannot overlap: wall-clock returns to roughly the serial sum.
    let limiter = ConcurrencyLimiter::new().with_global_limit(16);
    limiter.register("sleeper", ConcurrencyPolicy { max_concurrent: 1 });
    let (_dir, rt, mut rx) = runtime(
        vec![(
            "sleeper",
            sleeping_activity(0.2, Some(ConcurrencyPolicy { max_concurrent: 1 })),
        )],
        Some(limiter),
        None,
    );
    let src = r#"(let [items (run-activity :name "build" :args {:count 4})]
                   (pmap "sleeper" items))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");

    let started = std::time::Instant::now();
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;
    let elapsed = started.elapsed();

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    // 4 × 200 ms run one at a time → ~800 ms. Assert it took clearly longer
    // than a fully-parallel run (which would be ~200 ms) to prove the cap bit.
    assert!(
        elapsed >= std::time::Duration::from_millis(700),
        "a max_concurrent=1 cap must serialize the 4 sleeps (~800 ms); got {elapsed:?}"
    );
}

// ── the global cap bounds total in-flight across activities ─────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn global_cap_bounds_overlap() {
    // 8 items × 200 ms, but a global cap of 2 means at most two overlap. So the
    // batch runs in ~4 waves → ~800 ms, not the ~200 ms a free-for-all gives.
    let limiter = ConcurrencyLimiter::new().with_global_limit(2);
    let (_dir, rt, mut rx) = runtime(
        vec![("sleeper", sleeping_activity(0.2, None))],
        Some(limiter),
        None,
    );
    let src = r#"(let [items (run-activity :name "build" :args {:count 8})]
                   (pmap "sleeper" items))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");

    let started = std::time::Instant::now();
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;
    let elapsed = started.elapsed();

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    // 8 items, 2 at a time, 200 ms each → 4 waves → ~800 ms. Assert ≥600 ms so
    // an unbounded run (~200 ms) fails this, but slack remains for scheduling.
    assert!(
        elapsed >= std::time::Duration::from_millis(600),
        "a global cap of 2 must limit overlap (~800 ms for 8×200 ms); got {elapsed:?}"
    );
}

// ── rate limiting defers dispatches across a window ─────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rate_limit_defers_dispatch() {
    // Fast subprocesses, but the rate limiter allows only 2 per 1 s window. The
    // 3rd and 4th must wait for the window to roll, pushing wall-clock past 1 s
    // even though the work itself is near-instant.
    let rate = RateLimiter::new();
    rate.register(
        "limited",
        RateLimitPolicy {
            max_per_window: 2,
            window_seconds: 1,
        },
    );
    let mut def = sleeping_activity(0.0, None);
    // Mark the definition as rate-limited so the dispatcher checks the bucket
    // under the activity name.
    def.rate_limit = Some(RateLimitPolicy {
        max_per_window: 2,
        window_seconds: 1,
    });
    let limiter = ConcurrencyLimiter::new().with_global_limit(16);
    let (_dir, rt, mut rx) = runtime(vec![("limited", def)], Some(limiter), Some(rate));
    let src = r#"(let [items (run-activity :name "build" :args {:count 4})]
                   (pmap "limited" items))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");

    let started = std::time::Instant::now();
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;
    let elapsed = started.elapsed();

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    // 4 dispatches at 2 per 1 s window → the second pair waits ~1 window.
    assert!(
        elapsed >= std::time::Duration::from_millis(900),
        "rate limit of 2/s must defer the last two of four dispatches by ~1 s; got {elapsed:?}"
    );
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
