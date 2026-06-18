use std::sync::atomic::{AtomicUsize, Ordering};
/// Comprehensive tests for workflows that call activities and then use `pmap`
/// to fan out over their results.
///
/// Scenarios covered:
///   1.  Literal-collection pmap resolves in one advance.
///   2.  Activity → pmap: two-cycle path through `advance`.
///   3.  Activity → pmap → activity (map-reduce).
///   4.  Parallel pmaps in the same workflow.
///   5.  Sequential pmap rounds (pmap → pmap).
///   6.  Activity → pmap → pmap (two fan-out tiers).
///   7.  pmap over empty collection.                        [ENGINE BUG]
///   8.  pmap where every item fails (non-retryable).
///   9.  pmap where some items fail and some succeed.
///   10. pmap where items retry and eventually succeed.
///   11. pmap over a large collection (100 items).
///   12. Complex pipeline: build→pmap→merge→pmap→merge.
///   13. pmap args contain multiple prior activity results.
///   14. Nested pmap (two levels of fan-out).
///   15. pmap result indexed with `nth` passed downstream.
///   16. pmap + save-result.
///   17. Activity fails before pmap.                       [ENGINE BUG]
///   18. Race-safety: double-advance is idempotent.
///   19. pmap :retry-policy keyword accepted without error.
///   20. pmap in conditional branch (dead branch not dispatched).
///   21. pmap result count drives downstream activity.
///   22. Long sequential chain: build→pmap→merge×2.
///   23. pmap IDs are stable across residual replays.
use std::sync::Arc;

use chrono::Utc;
use tokio::sync::mpsc::Receiver;
use tokio::sync::Mutex;
use trongoscript::eval::EvalConfig;

use gearwork_storage::{ExecutionStatus, Store, WorkflowEvent};

use crate::activity::ActivityError;
use crate::dispatcher::ActivityDispatcher;
use crate::events::EngineEvent;
use crate::timer::TimerWheel;

use super::{ConfigFactory, WorkflowRuntime};

// ── helpers ──────────────────────────────────────────────────────────────────

/// Builds a runtime with deterministic builtins.
///
/// Trongoscript stores all whole-number results as JSON integers (not floats)
/// after going through `num_from_f64`. Builtins read numeric args via
/// `as_f64()` since Trongoscript represents all numbers as f64 internally.
///
/// - `identity`  — returns `:value` unchanged.
/// - `double`    — returns `:n * 2`.
/// - `build`     — returns `[{:idx 0}, {:idx 1}, …]` with `:count` elements.
/// - `process`   — returns `{:result idx * 10}` for an `:idx` arg.
/// - `merge`     — returns `{:merged true, :count N}` for a `:items` array.
/// - `fail-all`  — always errors with `"forced-error"`.
/// - `fail-once` — errors on the first global call; succeeds thereafter.
fn runtime_with_builtins() -> (tempfile::TempDir, WorkflowRuntime, Receiver<EngineEvent>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(Store::open(dir.path()).expect("open store"));
    let (tx, rx) = tokio::sync::mpsc::channel(256);
    let mut dispatcher = ActivityDispatcher::new(store.clone());

    dispatcher.register_builtin("identity", |args| {
        Ok(args
            .get("value")
            .cloned()
            .unwrap_or(serde_json::Value::Null))
    });

    dispatcher.register_builtin("double", |args| {
        let n = args.get("n").and_then(|v| v.as_f64()).unwrap_or(0.0);
        Ok(serde_json::json!(n * 2.0))
    });

    // count comes in as a Trongoscript number (always f64 on the wire).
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

    dispatcher.register_builtin("process", |args| {
        let idx = args.get("idx").and_then(|v| v.as_f64()).unwrap_or(0.0);
        Ok(serde_json::json!({"result": (idx * 10.0) as i64}))
    });

    dispatcher.register_builtin("merge", |args| {
        let count = args
            .get("items")
            .and_then(|v| v.as_array())
            .map(|a| a.len())
            .unwrap_or(0);
        Ok(serde_json::json!({"merged": true, "count": count}))
    });

    dispatcher.register_builtin("fail-all", |_| {
        Err(ActivityError::new("forced-error", "forced failure"))
    });

    let fail_once_calls = Arc::new(AtomicUsize::new(0));
    let fail_once_inner = fail_once_calls.clone();
    dispatcher.register_builtin("fail-once", move |_| {
        let n = fail_once_inner.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            Err(ActivityError::new("transient", "first attempt fails"))
        } else {
            Ok(serde_json::json!("recovered"))
        }
    });

    let wheel = Arc::new(Mutex::new(TimerWheel::new(Utc::now())));
    let config: ConfigFactory = Arc::new(EvalConfig::new);
    let rt = WorkflowRuntime::new(store, Arc::new(dispatcher), wheel, config, tx);
    (dir, rt, rx)
}

/// Extracts the `WorkflowCompleted` result from a finished execution's history.
fn completed_result(rt: &WorkflowRuntime, id: &gearwork_storage::ExecutionId) -> serde_json::Value {
    let history = rt.store().read_history(id).expect("history");
    history
        .iter()
        .find_map(|(_, e)| match e {
            WorkflowEvent::WorkflowCompleted { result } => Some(result.clone()),
            _ => None,
        })
        .expect("WorkflowCompleted event not found")
}

// ── 1. Literal-collection pmap ────────────────────────────────────────────────

#[tokio::test]
async fn pmap_literal_collection_completes_in_one_advance() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(pmap "process" [{:idx 0} {:idx 1} {:idx 2}])"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(
        state.status,
        ExecutionStatus::Completed,
        "literal-collection pmap must complete in one advance"
    );
    let result = completed_result(&rt, &id);
    let arr = result.as_array().expect("result must be an array");
    assert_eq!(arr.len(), 3);
    // Trongoscript normalises whole-number floats to integers via num_from_f64.
    assert!(arr.contains(&serde_json::json!({"result": 0})));
    assert!(arr.contains(&serde_json::json!({"result": 10})));
    assert!(arr.contains(&serde_json::json!({"result": 20})));
}

/// Every activity a `pmap` expands carries the pmap's id as its `parent_id`,
/// and `pmap_progress` folds the children back into one summary keyed by that
/// id. This is the per-activity tracking the status API reads.
#[tokio::test]
async fn pmap_children_share_parent_id_and_progress_folds_them() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(pmap "process" [{:idx 0} {:idx 1} {:idx 2}])"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    // Pull every activity record for this execution from the global index.
    let page = rt
        .store()
        .list_activity_records_page(None, 500, Some(&id), None, None)
        .expect("list");
    let children: Vec<_> = page
        .records
        .iter()
        .filter(|r| r.parent_id.is_some())
        .collect();
    assert_eq!(
        children.len(),
        3,
        "all three process activities are pmap children"
    );

    // They must all share one parent id (the pmap's activity id).
    let parent_id = children[0].parent_id.expect("parent id");
    assert!(
        children.iter().all(|r| r.parent_id == Some(parent_id)),
        "all children share the same parent id"
    );
    // The child's own activity id is distinct from its parent's.
    assert!(
        children.iter().all(|r| r.activity_id != parent_id),
        "a child must not reuse the pmap's id as its own"
    );

    // The progress fold sees three children, all completed (builtins are sync).
    let progress = rt.store().pmap_progress(parent_id).expect("progress");
    assert_eq!(progress.total, 3);
    assert_eq!(progress.completed, 3);
    assert_eq!(progress.name.as_deref(), Some("process"));
}

// ── 2. Activity → pmap ────────────────────────────────────────────────────────

#[tokio::test]
async fn activity_then_pmap_requires_two_advances() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(let [items (run-activity :name "build" :args {:count 3})]
                   (pmap "process" items))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let arr = completed_result(&rt, &id)
        .as_array()
        .expect("array")
        .clone();
    assert_eq!(arr.len(), 3);
    assert!(arr.contains(&serde_json::json!({"result": 0})));
    assert!(arr.contains(&serde_json::json!({"result": 10})));
    assert!(arr.contains(&serde_json::json!({"result": 20})));
}

// ── 3. Activity → pmap → activity (map-reduce) ────────────────────────────────

#[tokio::test]
async fn map_reduce_activity_pmap_then_merge() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(let [items    (run-activity :name "build" :args {:count 4})
                       partials (pmap "process" items)
                       merged   (run-activity :name "merge" :args {:items partials})]
                   merged)"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let result = completed_result(&rt, &id);
    assert_eq!(result["merged"], serde_json::json!(true));
    assert_eq!(result["count"], serde_json::json!(4));
}

// ── 4. Parallel pmaps ─────────────────────────────────────────────────────────

#[tokio::test]
async fn two_parallel_pmaps_both_complete() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(let [a (pmap "process" [{:idx 0} {:idx 1}])
                       b (pmap "process" [{:idx 2} {:idx 3}])
                       combined (concat a b)]
                   (run-activity :name "merge" :args {:items combined}))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let result = completed_result(&rt, &id);
    assert_eq!(result["merged"], serde_json::json!(true));
    assert_eq!(result["count"], serde_json::json!(4));
}

// ── 5. Sequential pmap rounds ─────────────────────────────────────────────────

#[tokio::test]
async fn sequential_pmap_rounds() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    // Round 1: process → [{:result 10}, {:result 20}].
    // Round 2: wrap each in {:value …} and pass to identity.
    // identity({:value {:result 10}}) returns {:result 10}.
    let src = r#"(let [round1   (pmap "process" [{:idx 1} {:idx 2}])
                       wrapped  (map (fn [x] {:value x}) round1)
                       round2   (pmap "identity" wrapped)]
                   round2)"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let arr = completed_result(&rt, &id)
        .as_array()
        .expect("array")
        .clone();
    assert_eq!(arr.len(), 2);
    // identity returns the :value field, which is the process result.
    assert!(arr.contains(&serde_json::json!({"result": 10})));
    assert!(arr.contains(&serde_json::json!({"result": 20})));
}

// ── 6. Activity → pmap → pmap ────────────────────────────────────────────────

#[tokio::test]
async fn activity_then_two_pmap_tiers() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(let [items   (run-activity :name "build" :args {:count 2})
                       tier1   (pmap "process" items)
                       wrapped (map (fn [x] {:value x}) tier1)
                       tier2   (pmap "identity" wrapped)]
                   tier2)"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let arr = completed_result(&rt, &id)
        .as_array()
        .expect("array")
        .clone();
    assert_eq!(arr.len(), 2);
    assert!(arr.contains(&serde_json::json!({"result": 0})));
    assert!(arr.contains(&serde_json::json!({"result": 10})));
}

// ── 7. pmap over empty collection ─────────────────────────────────────────────
//
// ENGINE BUG: pmap over [] expands to an empty vector of run-activity forms.
// The partial evaluator suspends (no tasks, no completion), so the runtime
// loops until the advance guard gives up. The workflow never completes.
// Expected: pmap [] ⇒ Completed with result [].

#[tokio::test]
async fn pmap_empty_literal_collection_is_engine_bug() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(pmap "process" [])"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    // Document the bug: this should be Completed but is currently Suspended.
    assert_eq!(
        state.status,
        ExecutionStatus::Completed,
        "BUG: pmap over [] must complete immediately with [], but is {:?}",
        state.status
    );
}

#[tokio::test]
async fn activity_returns_empty_vector_then_pmap_is_engine_bug() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(let [items (run-activity :name "build" :args {:count 0})]
                   (pmap "process" items))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(
        state.status,
        ExecutionStatus::Completed,
        "BUG: pmap over empty result must complete with [], but is {:?}",
        state.status
    );
}

// ── 8. pmap where every item fails (non-retryable) ───────────────────────────

#[tokio::test]
async fn pmap_all_items_fail_non_retryable() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    // `:non-retryable ["forced-error"]` makes each failure inject an error
    // literal immediately rather than scheduling a retry.
    let src = r#"(let [results (pmap "fail-all"
                                     [{:x 1} {:x 2} {:x 3}]
                                     :retry-policy {:max-attempts 0
                                                    :non-retryable ["forced-error"]})]
                   (get (nth results 0) :error))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(
        state.status,
        ExecutionStatus::Completed,
        "non-retryable pmap failures must complete with error literals"
    );
    assert_eq!(completed_result(&rt, &id), serde_json::json!(true));
}

// ── 9. pmap partial failure ───────────────────────────────────────────────────

#[tokio::test]
async fn pmap_partial_failure_some_items_succeed() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(let [good (pmap "process" [{:idx 5}])
                       bad  (pmap "fail-all" [{:x 1}]
                                  :retry-policy {:max-attempts 0
                                                 :non-retryable ["forced-error"]})]
                   {:good good :bad-error (get (nth bad 0) :error)})"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let result = completed_result(&rt, &id);
    assert_eq!(result["bad-error"], serde_json::json!(true));
    let good = result["good"].as_array().expect("good array");
    assert_eq!(good[0]["result"], serde_json::json!(50));
}

// ── 10. pmap items retry and succeed ─────────────────────────────────────────

#[tokio::test]
async fn pmap_items_retry_and_succeed() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(pmap "fail-once"
                       [{:x 1}]
                       :retry-policy {:initial-interval 0.02 :max-attempts 3})"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let arr = completed_result(&rt, &id)
        .as_array()
        .expect("array")
        .clone();
    assert_eq!(arr[0], serde_json::json!("recovered"));
}

// ── 11. Large collection ──────────────────────────────────────────────────────

#[tokio::test]
async fn pmap_large_collection() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    // Build the collection string using Trongoscript keyword syntax {:idx N}.
    let items_src: String = (0i64..100)
        .map(|i| format!("{{:idx {i}}}"))
        .collect::<Vec<_>>()
        .join(" ");
    let src = format!(r#"(pmap "process" [{items_src}])"#);
    let id = rt.start_workflow("w".into(), src).await.expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let arr = completed_result(&rt, &id)
        .as_array()
        .expect("array")
        .clone();
    assert_eq!(arr.len(), 100);
    assert!(arr.contains(&serde_json::json!({"result": 0})));
    assert!(arr.contains(&serde_json::json!({"result": 500})));
    assert!(arr.contains(&serde_json::json!({"result": 990})));
}

// ── 12. Complex pipeline ──────────────────────────────────────────────────────

#[tokio::test]
async fn complex_pipeline_two_pmap_stages_with_activities() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"
    (let [items    (run-activity :name "build"  :args {:count 3})
          stage1   (pmap "process" items)
          merged1  (run-activity :name "merge"  :args {:items stage1})
          wrapped  (map (fn [x] {:value x}) stage1)
          stage2   (pmap "identity" wrapped)
          merged2  (run-activity :name "merge"  :args {:items stage2})]
      {:first merged1 :second merged2})"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let result = completed_result(&rt, &id);
    assert_eq!(result["first"]["merged"], serde_json::json!(true));
    assert_eq!(result["first"]["count"], serde_json::json!(3));
    assert_eq!(result["second"]["merged"], serde_json::json!(true));
    assert_eq!(result["second"]["count"], serde_json::json!(3));
}

// ── 13. pmap args from multiple prior activities ──────────────────────────────

#[tokio::test]
async fn pmap_args_include_multiple_activity_results() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    // double(3)=6, double(7)=14; process({:idx 6})={:result 60}, process({:idx 14})={:result 140}.
    let src = r#"(let [n1    (run-activity :name "double" :args {:n 3})
                       n2    (run-activity :name "double" :args {:n 7})
                       items [{:idx n1} {:idx n2}]]
                   (pmap "process" items))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let arr = completed_result(&rt, &id)
        .as_array()
        .expect("array")
        .clone();
    assert_eq!(arr.len(), 2);
    assert!(arr.contains(&serde_json::json!({"result": 60})));
    assert!(arr.contains(&serde_json::json!({"result": 140})));
}

// ── 14. Nested pmap (two levels) ──────────────────────────────────────────────

#[tokio::test]
async fn nested_pmap_two_levels() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(let [items   (run-activity :name "build" :args {:count 2})
                       inner   (pmap "process" items)
                       wrapped (map (fn [x] {:value x}) inner)
                       outer   (pmap "identity" wrapped)]
                   outer)"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let arr = completed_result(&rt, &id)
        .as_array()
        .expect("array")
        .clone();
    assert_eq!(arr.len(), 2);
    assert!(arr.contains(&serde_json::json!({"result": 0})));
    assert!(arr.contains(&serde_json::json!({"result": 10})));
}

// ── 15. pmap result indexed with nth ─────────────────────────────────────────

#[tokio::test]
async fn pmap_result_nth_index_passed_to_downstream_activity() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(let [items   (run-activity :name "build" :args {:count 3})
                       results (pmap "process" items)
                       first   (nth results 0)
                       merged  (run-activity :name "merge" :args {:items [first]})]
                   merged)"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let result = completed_result(&rt, &id);
    assert_eq!(result["merged"], serde_json::json!(true));
    assert_eq!(result["count"], serde_json::json!(1));
}

// ── 16. pmap + save-result ────────────────────────────────────────────────────

#[tokio::test]
async fn pmap_then_save_result_persists_fan_out_output() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(let [items   (run-activity :name "build" :args {:count 2})
                       results (pmap "process" items)
                       _       (save-result :key "fan-out" :value results)]
                   results)"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);

    let saved = rt
        .store()
        .get_result(&id, "fan-out")
        .expect("get result")
        .expect("result exists");
    let arr: Vec<serde_json::Value> = serde_json::from_slice(&saved).expect("parse");
    assert_eq!(arr.len(), 2);
}

// ── 17. Activity fails before pmap ────────────────────────────────────────────
//
// ENGINE BUG: when the collection activity fails with a non-retryable error,
// the error literal is injected into the let binding. pmap receives the error
// value (not a vector), fails to expand, and stays opaque forever. The workflow
// never completes. The test documents both the process-not-scheduled invariant
// (always true) and the completion expectation (currently broken).

#[tokio::test]
async fn failed_activity_before_pmap_process_never_scheduled() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(let [items (run-activity :name "fail-all"
                                           :args {}
                                           :retry-policy {:max-attempts 0
                                                          :non-retryable ["forced-error"]})]
                   (pmap "process" items))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let history = rt.store().read_history(&id).expect("history");
    let process_scheduled = history.iter().any(
        |(_, e)| matches!(e, WorkflowEvent::ActivityScheduled { name, .. } if name == "process"),
    );
    assert!(
        !process_scheduled,
        "process must never be dispatched when collection activity fails"
    );
}

#[tokio::test]
async fn failed_activity_before_pmap_is_engine_bug_workflow_hangs() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(let [items (run-activity :name "fail-all"
                                           :args {}
                                           :retry-policy {:max-attempts 0
                                                          :non-retryable ["forced-error"]})]
                   (pmap "process" items))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    // Document the bug: the workflow should complete but currently hangs Suspended.
    assert_eq!(
        state.status,
        ExecutionStatus::Completed,
        "BUG: pmap over an error literal must complete (propagate the error), but is {:?}",
        state.status
    );
}

// ── 18. Double-advance is idempotent ─────────────────────────────────────────

#[tokio::test]
async fn double_advance_is_idempotent() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(let [items (run-activity :name "build" :args {:count 2})]
                   (pmap "process" items))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");

    rt.advance(id).await.expect("first advance");
    rt.advance(id).await.expect("second advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);

    // Each of the two process activities scheduled exactly once.
    let history = rt.store().read_history(&id).expect("history");
    let count = history
        .iter()
        .filter(|(_, e)| {
            matches!(e, WorkflowEvent::ActivityScheduled { name, .. } if name == "process")
        })
        .count();
    assert_eq!(
        count, 2,
        "each pmap activity must be scheduled exactly once"
    );
}

// ── 19. :retry-policy keyword accepted ───────────────────────────────────────

#[tokio::test]
async fn pmap_retry_policy_keyword_accepted_without_parse_error() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(pmap "process"
                       [{:idx 0} {:idx 1}]
                       :retry-policy {:initial-interval 0.01 :max-attempts 2})"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
}

// ── 20. pmap in conditional branch ───────────────────────────────────────────

#[tokio::test]
async fn pmap_in_live_branch_executes() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(if true
                   (pmap "process" [{:idx 7} {:idx 8}])
                   (pmap "fail-all" [{:x 1}]))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let arr = completed_result(&rt, &id)
        .as_array()
        .expect("array")
        .clone();
    assert_eq!(arr.len(), 2);
    assert!(arr.contains(&serde_json::json!({"result": 70})));
    assert!(arr.contains(&serde_json::json!({"result": 80})));
}

#[tokio::test]
async fn pmap_in_dead_branch_not_dispatched() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(if false
                   (pmap "fail-all" [{:x 1}])
                   (pmap "process" [{:idx 3}]))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let arr = completed_result(&rt, &id)
        .as_array()
        .expect("array")
        .clone();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0], serde_json::json!({"result": 30}));

    let history = rt.store().read_history(&id).expect("history");
    let fail_all = history.iter().any(
        |(_, e)| matches!(e, WorkflowEvent::ActivityScheduled { name, .. } if name == "fail-all"),
    );
    assert!(!fail_all, "dead-branch pmap must not dispatch");
}

// ── 21. pmap count drives downstream ─────────────────────────────────────────

#[tokio::test]
async fn pmap_count_passed_to_downstream_activity() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    // build(5) → pmap(5 items) → count=5 → double(5)=10.
    let src = r#"(let [items   (run-activity :name "build" :args {:count 5})
                       results (pmap "process" items)
                       n       (count results)]
                   (run-activity :name "double" :args {:n n}))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    // count = 5 (integer); double(5) = 10.
    assert_eq!(completed_result(&rt, &id), serde_json::json!(10));
}

// ── 22. Long sequential chain ─────────────────────────────────────────────────

#[tokio::test]
async fn long_sequential_chain_build_pmap_merge_build_pmap_merge() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"
    (let [items1  (run-activity :name "build"  :args {:count 3})
          stage1  (pmap "process" items1)
          merge1  (run-activity :name "merge"  :args {:items stage1})
          items2  (run-activity :name "build"  :args {:count 2})
          stage2  (pmap "process" items2)
          merge2  (run-activity :name "merge"  :args {:items stage2})]
      {:m1 merge1 :m2 merge2})"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let result = completed_result(&rt, &id);
    assert_eq!(result["m1"]["count"], serde_json::json!(3));
    assert_eq!(result["m2"]["count"], serde_json::json!(2));
}

// ── 23. pmap IDs stable across residual replays ───────────────────────────────

#[tokio::test]
async fn pmap_activity_ids_are_stable_across_residual_replays() {
    // Use a queue-backed "slow" activity so we control timing.
    // `build` is still a builtin (immediate) to produce the collection.
    let dir = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(Store::open(dir.path()).expect("open store"));
    let (tx, mut rx) = tokio::sync::mpsc::channel(64);

    let mut registry = crate::definition::ActivityRegistry::new();
    registry
        .insert(
            "slow",
            crate::definition::ActivityDefinition {
                spec: crate::definition::ActivitySpec::Queue {
                    queue: "work".into(),
                },
                timeout_seconds: None,
                ttl_seconds: None,
                lease_seconds: None,
                schedule_timeout_seconds: None,
                retry_policy: None,
                rate_limit: None,
                concurrency_limit: None,
                auto_cache: None,
                log_stdout: false,
                log_stderr: true,
            },
        )
        .expect("insert");

    let mut base = ActivityDispatcher::new(store.clone());
    base.register_builtin("build", |args| {
        let count = args
            .get("count")
            .and_then(|v| v.as_f64())
            .map(|f| f as u64)
            .unwrap_or(2);
        let items: Vec<serde_json::Value> =
            (0..count).map(|i| serde_json::json!({"idx": i})).collect();
        Ok(serde_json::Value::Array(items))
    });
    let dispatcher = base.with_registry(registry);

    let wheel = Arc::new(Mutex::new(TimerWheel::new(Utc::now())));
    let config: ConfigFactory = Arc::new(EvalConfig::new);
    let rt = WorkflowRuntime::new(store.clone(), Arc::new(dispatcher), wheel, config, tx);

    let src = r#"(let [items (run-activity :name "build" :args {:count 2})]
                   (pmap "slow" items))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");

    // Advance 1 kicks off `build`. Dispatch is asynchronous now: `build` runs in
    // a spawned task and wakes the loop, the pmap expands on the re-advance, and
    // the two `slow` activities enqueue from their own spawned tasks. Pump the
    // loop (tick timers + drain wakes) until both tasks land on the queue.
    rt.advance(id).await.expect("advance 1");
    let (t1, t2) = {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut tasks = Vec::new();
        loop {
            rt.process_timers().await.expect("timers");
            while let Ok(event) = rx.try_recv() {
                rt.handle_event_for_test(event).await;
            }
            while let Some(t) = store.dequeue_task("work").expect("deq") {
                tasks.push(t);
            }
            if tasks.len() >= 2 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the two slow activities never reached the queue"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        (tasks.remove(0), tasks.remove(0))
    };
    let aid1 = t1.activity_id;
    let aid2 = t2.activity_id;

    // Advance again without results — the already-scheduled guard must prevent
    // re-dispatch; IDs in the residual must not shift.
    rt.advance(id).await.expect("advance 2 (no-op)");

    // Complete both activities with the original IDs.
    store
        .append_event(
            &id,
            &WorkflowEvent::ActivityCompleted {
                activity_id: aid1,
                result: serde_json::json!({"done": 1}),
            },
        )
        .expect("complete 1");
    store
        .append_event(
            &id,
            &WorkflowEvent::ActivityCompleted {
                activity_id: aid2,
                result: serde_json::json!({"done": 2}),
            },
        )
        .expect("complete 2");

    rt.advance(id).await.expect("advance 3");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = store.require_execution(&id).expect("state");
    assert_eq!(
        state.status,
        ExecutionStatus::Completed,
        "IDs must be stable across replays so injected results match"
    );
}

// ── extra: single-item pmap stays in a vector ─────────────────────────────────

#[tokio::test]
async fn pmap_single_item_result_stays_in_vector() {
    let (_dir, rt, mut rx) = runtime_with_builtins();
    let src = r#"(let [items (run-activity :name "build" :args {:count 1})]
                   (pmap "process" items))"#;
    let id = rt
        .start_workflow("w".into(), src.into())
        .await
        .expect("start");
    rt.advance(id).await.expect("advance");
    rt.drive_to_terminal(&mut rx, &id).await;

    let state = rt.store().require_execution(&id).expect("state");
    assert_eq!(state.status, ExecutionStatus::Completed);
    let arr = completed_result(&rt, &id)
        .as_array()
        .expect("array")
        .clone();
    assert_eq!(
        arr.len(),
        1,
        "single-item pmap must return a 1-element vector"
    );
    assert_eq!(arr[0], serde_json::json!({"result": 0}));
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
