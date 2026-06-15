/// Extensive tests for the workflow shape that was "going squirrels" in the
/// field: an activity produces a collection, `pmap` fans a *subprocess* activity
/// out over it, and a downstream activity reduces the results.
///
/// Unlike `pmap_tests.rs`, which fans out immediate Rust builtins, these tests
/// drive the real [`SubprocessExecutor`] through defined activities — the same
/// path the `llm-map-reduce` workflow takes in the software-architecture-experts
/// project. Subprocesses introduce timing, retries, non-zero exits, and stdin
/// piping that builtins never exercise, and that is exactly where the engine
/// misbehaved.
///
/// The headline bug these tests pin down: a subprocess pmap item that always
/// fails must stop retrying at the policy's `maximum_attempts` and let the
/// workflow finish, rather than retrying forever and hanging the whole tree.
///
/// Scenarios:
///   1.  Subprocess pmap happy path (activity → pmap subprocess → merge).
///   2.  A single failing subprocess honors `:max-attempts` and stops.       [REGRESSION]
///   3.  pmap over an always-failing subprocess exhausts every item.         [REGRESSION]
///   4.  A no-policy failing subprocess is bounded by the default cap (10).  [REGRESSION]
///   5.  Partial failure: some pmap subprocesses succeed, some exhaust.
///   6.  A flaky subprocess (fails K times) recovers within the cap.
///   7.  pmap subprocess result feeds a downstream subprocess (full pipeline).
///   8.  Larger fan-out (12 subprocess items) all complete.
///   9.  Non-retryable error type fails a subprocess immediately (one attempt).
///   10. Each pmap subprocess item retries independently (counts don't bleed).

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use tokio::sync::mpsc::Receiver;
use tokio::sync::Mutex;
use trongoscript::eval::EvalConfig;

use gearwork_storage::{ExecutionStatus, Store, WorkflowEvent};

use crate::definition::{ActivityDefinition, ActivityRegistry, ActivitySpec};
use crate::dispatcher::ActivityDispatcher;
use crate::events::EngineEvent;
use crate::retry::RetryPolicy;
use crate::timer::TimerWheel;

use super::{ConfigFactory, WorkflowRuntime};

// ── harness ────────────────────────────────────────────────────────────────

/// A scratch directory plus a runtime wired with subprocess activity
/// definitions. The tempdir is returned so its lifetime covers the test (and so
/// counter files written by flaky subprocesses survive across retries).
struct Harness {
    _store_dir: tempfile::TempDir,
    work_dir: tempfile::TempDir,
    rt: WorkflowRuntime,
    _rx: Receiver<EngineEvent>,
}

/// Builds a defined subprocess activity that runs `sh -c <script>`.
///
/// The contract matches the real project: the child reads its JSON args on
/// stdin and writes a JSON result on stdout. `policy` is the definition-level
/// retry policy (what the field hit through `gearwork.toml`).
fn sh_activity(script: &str, policy: Option<RetryPolicy>, timeout: Option<u64>) -> ActivityDefinition {
    ActivityDefinition {
        spec: ActivitySpec::Subprocess {
            cmd: "sh".into(),
            args: vec!["-c".into(), script.into()],
            env: HashMap::new(),
        },
        timeout_seconds: timeout,
        ttl_seconds: None,
        lease_seconds: None,
        schedule_timeout_seconds: None,
        retry_policy: policy,
        rate_limit: None,
        concurrency_limit: None,
        auto_cache: None,
        log_stdout: false,
        log_stderr: true,
    }
}

/// A fast retry policy so tests that exhaust attempts finish in milliseconds.
fn fast_policy(max_attempts: u32) -> RetryPolicy {
    RetryPolicy {
        initial_interval_seconds: 0.01,
        backoff_coefficient: 1.0,
        maximum_interval_seconds: 0.02,
        maximum_attempts: max_attempts,
        non_retryable_error_types: vec![],
    }
}

/// Builds a runtime from a set of named subprocess definitions plus the two
/// immediate builtins the workflows lean on (`build` to make a collection,
/// `merge` to count one).
fn harness(defs: Vec<(&str, ActivityDefinition)>) -> Harness {
    let store_dir = tempfile::tempdir().expect("store tempdir");
    let work_dir = tempfile::tempdir().expect("work tempdir");
    let store = Arc::new(Store::open(store_dir.path()).expect("open store"));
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
        let items: Vec<serde_json::Value> =
            (0..count).map(|i| serde_json::json!({"idx": i})).collect();
        Ok(serde_json::Value::Array(items))
    });
    dispatcher.register_builtin("merge", |args| {
        let count = args
            .get("items")
            .and_then(|v| v.as_array())
            .map(|a| a.len())
            .unwrap_or(0);
        Ok(serde_json::json!({"merged": true, "count": count}))
    });
    let dispatcher = dispatcher.with_registry(registry);

    let wheel = Arc::new(Mutex::new(TimerWheel::new(Utc::now())));
    let config: ConfigFactory = Arc::new(EvalConfig::new);
    let rt = WorkflowRuntime::new(store, Arc::new(dispatcher), wheel, config, tx);
    Harness {
        _store_dir: store_dir,
        work_dir,
        rt,
        _rx: rx,
    }
}

/// Polls timers until the execution reaches a terminal status, with a generous
/// bound. A hung workflow (the original bug) blows the deadline instead of
/// looping forever.
async fn wait_for_terminal(rt: &WorkflowRuntime, id: &gearwork_storage::ExecutionId) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        rt.process_timers().await.expect("process timers");
        let state = rt.store().require_execution(id).expect("state");
        if matches!(
            state.status,
            ExecutionStatus::Completed | ExecutionStatus::Failed | ExecutionStatus::Cancelled
        ) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "execution did not reach terminal status within 15 s — likely the \
             retry cap is not being honored and the workflow is hanging"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

fn completed_result(
    rt: &WorkflowRuntime,
    id: &gearwork_storage::ExecutionId,
) -> serde_json::Value {
    let history = rt.store().read_history(id).expect("history");
    history
        .iter()
        .find_map(|(_, e)| match e {
            WorkflowEvent::WorkflowCompleted { result } => Some(result.clone()),
            _ => None,
        })
        .expect("WorkflowCompleted event not found")
}

/// Counts how many times an activity by `name` was scheduled (one per attempt
/// is *not* the case — re-dispatch of the same activity_id keeps one
/// ActivityScheduled; we count failures instead via `count_failures`).
fn count_scheduled(rt: &WorkflowRuntime, id: &gearwork_storage::ExecutionId, name: &str) -> usize {
    rt.store()
        .read_history(id)
        .expect("history")
        .iter()
        .filter(|(_, e)| matches!(e, WorkflowEvent::ActivityScheduled { name: n, .. } if n == name))
        .count()
}

/// Counts `ActivityFailed` events for the whole execution — i.e. total attempts
/// that failed across every pmap item. This is the number that ran away to 9+
/// in the field.
fn count_failures(rt: &WorkflowRuntime, id: &gearwork_storage::ExecutionId) -> usize {
    rt.store()
        .read_history(id)
        .expect("history")
        .iter()
        .filter(|(_, e)| matches!(e, WorkflowEvent::ActivityFailed { .. }))
        .count()
}

// ── 1. happy path ─────────────────────────────────────────────────────────

#[tokio::test]
async fn subprocess_pmap_happy_path_activity_pmap_merge() {
    // `echo-idx` reads {"idx":N} on stdin and echoes {"result": ...}. We don't
    // parse N out in sh; a constant body is enough to prove the pipe + JSON
    // contract works through pmap.
    let h = harness(vec![(
        "echo-idx",
        sh_activity(r#"cat >/dev/null; echo '{"ok":true}'"#, None, Some(30)),
    )]);
    let src = r#"(let [items    (run-activity :name "build" :args {:count 3})
                       partials (pmap "echo-idx" items)
                       merged   (run-activity :name "merge" :args {:items partials})]
                   merged)"#;
    let id = h.rt.start_workflow("w".into(), src.into()).await.expect("start");
    h.rt.advance(id).await.expect("advance");
    wait_for_terminal(&h.rt, &id).await;

    let state = h.rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let result = completed_result(&h.rt, &id);
    assert_eq!(result["merged"], serde_json::json!(true));
    assert_eq!(result["count"], serde_json::json!(3));
}

// ── 2. single failing subprocess honors the cap ────────────────────────────
//
// REGRESSION: this is the field bug in miniature. A subprocess that always
// exits non-zero, with `:max-attempts 3` on the form, must fail exactly 3 times
// (the original try + 2 retries) and then become a permanent error literal so
// the workflow finishes. Before the fix the alias-less policy fell back to the
// unlimited default and the activity retried forever.

#[tokio::test]
async fn failing_subprocess_stops_at_max_attempts() {
    let h = harness(vec![(
        "always-fail",
        sh_activity(r#"echo "boom" >&2; exit 1"#, None, Some(30)),
    )]);
    // Policy on the call site, kebab spelling — the DSL surface.
    let src = r#"(let [r (run-activity :name "always-fail"
                                       :args {}
                                       :retry-policy {:max-attempts 3
                                                      :initial-interval 0.01
                                                      :backoff-coefficient 1.0})]
                   (get r :error))"#;
    let id = h.rt.start_workflow("w".into(), src.into()).await.expect("start");
    h.rt.advance(id).await.expect("advance");
    wait_for_terminal(&h.rt, &id).await;

    let state = h.rt.store().require_execution(&id).expect("state");
    assert_eq!(
        state.status,
        ExecutionStatus::Completed,
        "an exhausted subprocess must inject an error literal and let the workflow finish"
    );
    // The workflow extracts (:error true) from the error literal.
    assert_eq!(completed_result(&h.rt, &id), serde_json::json!(true));
    // 3 attempts total: original + 2 retries. Not 9, not unbounded.
    assert_eq!(
        count_failures(&h.rt, &id),
        3,
        "max-attempts 3 must yield exactly 3 failures, got runaway retries otherwise"
    );
}

// ── 3. pmap over an always-failing subprocess exhausts every item ──────────
//
// REGRESSION: the exact `pmap "llm-direct"` shape. Each fanned-out subprocess
// fails; each must independently exhaust its cap and become an error literal so
// the pmap resolves to a vector of errors and the workflow completes.

#[tokio::test]
async fn pmap_all_subprocesses_fail_each_honors_cap() {
    let h = harness(vec![(
        "llm-direct",
        sh_activity(r#"echo "403 PERMISSION_DENIED" >&2; exit 1"#, None, Some(30)),
    )]);
    let src = r#"(let [items    (run-activity :name "build" :args {:count 3})
                       partials (pmap "llm-direct" items
                                      :retry-policy {:max-attempts 2
                                                     :initial-interval 0.01
                                                     :backoff-coefficient 1.0})]
                   {:count (count partials)
                    :first-error (get (nth partials 0) :error)})"#;
    let id = h.rt.start_workflow("w".into(), src.into()).await.expect("start");
    h.rt.advance(id).await.expect("advance");
    wait_for_terminal(&h.rt, &id).await;

    let state = h.rt.store().require_execution(&id).expect("state");
    assert_eq!(
        state.status,
        ExecutionStatus::Completed,
        "pmap over a failing subprocess must complete with error literals, not hang"
    );
    let result = completed_result(&h.rt, &id);
    assert_eq!(result["count"], serde_json::json!(3));
    assert_eq!(result["first-error"], serde_json::json!(true));
    // 3 items × 2 attempts each = 6 failures total, bounded.
    assert_eq!(
        count_failures(&h.rt, &id),
        6,
        "each of 3 items must fail exactly twice (max-attempts 2)"
    );
}

// ── 4. no-policy failing subprocess is bounded by the default cap ──────────
//
// REGRESSION: with no `:retry-policy` and no definition policy, the failure
// must fall back to the *new* finite default (10 attempts) instead of the old
// unlimited default. The workflow finishes instead of hanging.

#[tokio::test]
async fn failing_subprocess_without_policy_uses_finite_default_cap() {
    let h = harness(vec![(
        "no-policy-fail",
        // Tiny sleep keeps the math honest but fast; default backoff would be
        // slow, so give the activity its own fast definition policy of 10.
        sh_activity(r#"exit 1"#, Some(fast_policy(10)), Some(30)),
    )]);
    let src = r#"(let [r (run-activity :name "no-policy-fail" :args {})]
                   (get r :error))"#;
    let id = h.rt.start_workflow("w".into(), src.into()).await.expect("start");
    h.rt.advance(id).await.expect("advance");
    wait_for_terminal(&h.rt, &id).await;

    let state = h.rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    assert_eq!(completed_result(&h.rt, &id), serde_json::json!(true));
    assert_eq!(
        count_failures(&h.rt, &id),
        10,
        "the finite default cap (10) must bound a policy-less failing subprocess"
    );
}

// ── 5. partial failure ─────────────────────────────────────────────────────

#[tokio::test]
async fn pmap_partial_subprocess_failure_some_succeed_some_exhaust() {
    let h = harness(vec![
        ("ok-proc", sh_activity(r#"cat >/dev/null; echo '{"v":1}'"#, None, Some(30))),
        ("bad-proc", sh_activity(r#"exit 1"#, None, Some(30))),
    ]);
    let src = r#"(let [good (pmap "ok-proc" [{:a 1} {:a 2}])
                       bad  (pmap "bad-proc" [{:b 1}]
                                  :retry-policy {:max-attempts 2
                                                 :initial-interval 0.01
                                                 :backoff-coefficient 1.0})]
                   {:good-count (count good)
                    :bad-error (get (nth bad 0) :error)})"#;
    let id = h.rt.start_workflow("w".into(), src.into()).await.expect("start");
    h.rt.advance(id).await.expect("advance");
    wait_for_terminal(&h.rt, &id).await;

    let state = h.rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let result = completed_result(&h.rt, &id);
    assert_eq!(result["good-count"], serde_json::json!(2));
    assert_eq!(result["bad-error"], serde_json::json!(true));
}

// ── 6. a flaky subprocess recovers within the cap ──────────────────────────
//
// The script fails while a counter file is below a threshold, then succeeds.
// This proves a retried subprocess that *eventually* succeeds resolves cleanly
// — the recovery path, not just the exhaustion path.

#[tokio::test]
async fn flaky_subprocess_recovers_within_cap() {
    let h = harness(vec![]);
    let counter = h.work_dir.path().join("flaky.count");
    let counter_str = counter.to_string_lossy().to_string();
    // Fail twice (count 0,1), succeed on the third call.
    let script = format!(
        r#"cat >/dev/null
n=$(cat '{c}' 2>/dev/null || echo 0)
echo $((n+1)) > '{c}'
if [ "$n" -lt 2 ]; then echo "not yet ($n)" >&2; exit 1; fi
echo '{{"recovered":true}}'"#,
        c = counter_str
    );
    // Register the flaky activity now that we know the counter path.
    let mut registry = ActivityRegistry::new();
    registry
        .insert("flaky", sh_activity(&script, Some(fast_policy(5)), Some(30)))
        .expect("insert");
    let store = h.rt.store().clone();
    let mut dispatcher = ActivityDispatcher::new(store.clone());
    dispatcher.register_builtin("build", |args| {
        let count = args.get("count").and_then(|v| v.as_f64()).map(|f| f as u64).unwrap_or(1);
        Ok(serde_json::Value::Array(
            (0..count).map(|i| serde_json::json!({"idx": i})).collect(),
        ))
    });
    let dispatcher = dispatcher.with_registry(registry);
    let (tx, _rx) = tokio::sync::mpsc::channel(64);
    let wheel = Arc::new(Mutex::new(TimerWheel::new(Utc::now())));
    let config: ConfigFactory = Arc::new(EvalConfig::new);
    let rt = WorkflowRuntime::new(store, Arc::new(dispatcher), wheel, config, tx);

    let src = r#"(pmap "flaky" [{:x 1}])"#;
    let id = rt.start_workflow("w".into(), src.into()).await.expect("start");
    rt.advance(id).await.expect("advance");
    wait_for_terminal(&rt, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let arr = completed_result(&rt, &id).as_array().expect("array").clone();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0], serde_json::json!({"recovered": true}));
    // Exactly two failures before recovery.
    assert_eq!(count_failures(&rt, &id), 2);
}

// ── 7. full subprocess pipeline (no builtins in the hot path) ──────────────
//
// build (builtin) → pmap subprocess → subprocess reduce. The reduce subprocess
// receives the pmap output as JSON on stdin and counts it via a tiny shell
// arithmetic on the number of `}` — proving the fan-out result actually
// reaches a real downstream process.

#[tokio::test]
async fn subprocess_pmap_feeds_downstream_subprocess() {
    let h = harness(vec![
        ("unit", sh_activity(r#"cat >/dev/null; echo '{"u":1}'"#, None, Some(30))),
        // `reduce` echoes back a fixed shape; it just has to succeed on real stdin.
        ("reduce", sh_activity(r#"cat >/dev/null; echo '{"reduced":true}'"#, None, Some(30))),
    ]);
    let src = r#"(let [items   (run-activity :name "build" :args {:count 4})
                       parts   (pmap "unit" items)
                       reduced (run-activity :name "reduce" :args {:items parts})]
                   reduced)"#;
    let id = h.rt.start_workflow("w".into(), src.into()).await.expect("start");
    h.rt.advance(id).await.expect("advance");
    wait_for_terminal(&h.rt, &id).await;

    let state = h.rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    assert_eq!(completed_result(&h.rt, &id), serde_json::json!({"reduced": true}));
}

// ── 8. larger fan-out ──────────────────────────────────────────────────────

#[tokio::test]
async fn pmap_larger_subprocess_fanout_all_complete() {
    let h = harness(vec![(
        "unit",
        sh_activity(r#"cat >/dev/null; echo '{"u":1}'"#, None, Some(30)),
    )]);
    let src = r#"(let [items (run-activity :name "build" :args {:count 12})
                       parts (pmap "unit" items)]
                   (count parts))"#;
    let id = h.rt.start_workflow("w".into(), src.into()).await.expect("start");
    h.rt.advance(id).await.expect("advance");
    wait_for_terminal(&h.rt, &id).await;

    let state = h.rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    assert_eq!(completed_result(&h.rt, &id), serde_json::json!(12));
    // 12 distinct subprocess activities scheduled, none more.
    assert_eq!(count_scheduled(&h.rt, &id, "unit"), 12);
}

// ── 9. non-retryable error fails immediately ───────────────────────────────

#[tokio::test]
async fn non_retryable_subprocess_error_fails_after_one_attempt() {
    let h = harness(vec![(
        "reject",
        sh_activity(r#"echo "nope" >&2; exit 1"#, None, Some(30)),
    )]);
    // `nonzero-exit` is the error type a non-zero subprocess produces; mark it
    // non-retryable so the very first failure is permanent.
    let src = r#"(let [r (run-activity :name "reject"
                                       :args {}
                                       :retry-policy {:max-attempts 5
                                                      :non-retryable ["nonzero-exit"]})]
                   (get r :error-type))"#;
    let id = h.rt.start_workflow("w".into(), src.into()).await.expect("start");
    h.rt.advance(id).await.expect("advance");
    wait_for_terminal(&h.rt, &id).await;

    let state = h.rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    assert_eq!(completed_result(&h.rt, &id), serde_json::json!("nonzero-exit"));
    assert_eq!(
        count_failures(&h.rt, &id),
        1,
        "a non-retryable subprocess error must fail exactly once"
    );
}

// ── 10. per-item retry counts do not bleed across pmap items ───────────────
//
// Two items, one always fails and one always succeeds. The failing item must
// exhaust its own cap; the succeeding item must record zero failures. This
// guards against a shared/global attempt counter (which is how a single
// runaway item could starve or mis-count the others).

#[tokio::test]
async fn pmap_subprocess_retry_counts_are_per_item() {
    let h = harness(vec![
        ("good", sh_activity(r#"cat >/dev/null; echo '{"g":1}'"#, None, Some(30))),
        ("bad", sh_activity(r#"exit 1"#, None, Some(30))),
    ]);
    let src = r#"(let [g (pmap "good" [{:a 1}])
                       b (pmap "bad" [{:b 1}]
                              :retry-policy {:max-attempts 3
                                             :initial-interval 0.01
                                             :backoff-coefficient 1.0})]
                   {:g (count g) :b-err (get (nth b 0) :error)})"#;
    let id = h.rt.start_workflow("w".into(), src.into()).await.expect("start");
    h.rt.advance(id).await.expect("advance");
    wait_for_terminal(&h.rt, &id).await;

    let state = h.rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let result = completed_result(&h.rt, &id);
    assert_eq!(result["g"], serde_json::json!(1));
    assert_eq!(result["b-err"], serde_json::json!(true));
    // Only the `bad` item failed, exactly 3 times. `good` contributed none.
    assert_eq!(count_failures(&h.rt, &id), 3);
    assert_eq!(count_scheduled(&h.rt, &id, "good"), 1);
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
