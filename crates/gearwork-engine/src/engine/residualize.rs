//! The residualization cycle: advance one execution by one reduction pass.
//!
//! `residualize` is the heartbeat of the engine. Each call takes an execution
//! that has some newly-available results (or is brand new), reduces it as far as
//! it can, persists the new partially-evaluated state, and reports whether the
//! workflow suspended, completed, or failed. Every cycle is crash-safe: the
//! residual and the decision events are written durably before the outcome is
//! returned.

use trongoscript::eval::{Context, EvalConfig};
use uuid::Uuid;

use chrono::Utc;

use gearwork_storage::{
    ActivityRecord, ActivityStatus, ExecutionId, ExecutionStatus, Store, WorkflowEvent,
};

use crate::context::restore_context;
use crate::definition::ActivityRegistry;
use crate::error::EngineError;
use crate::partial_eval::partial_eval;

use super::digest::HistoryDigest;
use super::failures::resolve_failures;
use super::residual::load_residual;
use super::types::{ResidualSnapshot, ResidualizeOutcome};

/// Advances one execution by a single reduction pass.
///
/// `config_factory` supplies a fresh [`EvalConfig`] (sandbox + host builtins)
/// each call, since those are host configuration not persisted with the
/// workflow. The default in tests is `EvalConfig::new`. `registry` supplies
/// per-activity default retry policies for failure decisions.
pub async fn residualize(
    store: &Store,
    execution_id: &ExecutionId,
    config_factory: &(dyn Fn() -> EvalConfig + Send + Sync),
    registry: &ActivityRegistry,
) -> Result<ResidualizeOutcome, EngineError> {
    // No caller-supplied digest: fold history from scratch this call. Callers
    // on the hot path (the advance loop) pass a persistent digest instead.
    let mut digest = HistoryDigest::default();
    residualize_with_digest(store, execution_id, config_factory, registry, &mut digest).await
}

/// Like [`residualize`], but reuses a caller-owned [`HistoryDigest`] so the
/// per-turn history fold is incremental instead of a full rescan.
///
/// The digest must belong to this `execution_id` (one per execution); passing a
/// digest from another execution would mix their event folds.
#[tracing::instrument(skip(store, config_factory, registry, digest), fields(execution_id = %execution_id))]
pub(crate) async fn residualize_with_digest(
    store: &Store,
    execution_id: &ExecutionId,
    config_factory: &(dyn Fn() -> EvalConfig + Send + Sync),
    registry: &ActivityRegistry,
    digest: &mut HistoryDigest,
) -> Result<ResidualizeOutcome, EngineError> {
    let mut state = store.require_execution(execution_id)?;
    let snapshot = load_residual(store, &state)?;

    // One incremental pass folds completed results, failure counts, and
    // scheduled ids — replacing three separate full-history scans.
    digest.update(store, execution_id)?;
    let mut known = digest.completed();

    // Fold activity failures into the picture: permanent failures inject an
    // error literal (so the activity reduces to a handleable error value);
    // retryable ones surface as retry requests for the runtime to schedule.
    let (fail_counts, last_error) = digest.failures();
    let failures = resolve_failures(
        execution_id,
        &snapshot.residual,
        &known,
        fail_counts,
        last_error,
        registry,
    )?;
    for (activity_id, error_value) in failures.error_literals {
        known.insert(activity_id, error_value);
    }
    let retries = failures.retries;

    let mut ctx: Context = restore_context(snapshot.context, config_factory());
    let mut mint = || Uuid::new_v4();

    let outcome = partial_eval(
        &snapshot.residual,
        &mut ctx,
        *execution_id,
        &known,
        &mut mint,
    );

    let result = match outcome {
        Ok(r) => r,
        Err(e) => {
            // A reduction error is a terminal workflow failure.
            let msg = e.to_string();
            tracing::warn!(%execution_id, error = %msg, "workflow failed during reduction");
            state.status = ExecutionStatus::Failed;
            state.error = Some(msg.clone());
            store.put_execution(&state)?;
            store.append_event(
                execution_id,
                &WorkflowEvent::WorkflowFailed { error: msg.clone() },
            )?;
            return Ok(ResidualizeOutcome::Failed { error: msg });
        }
    };

    // Persist the new residual + context snapshot.
    let new_snapshot = ResidualSnapshot {
        residual: result.residual.clone(),
        context: result.context,
    };
    state.residual_ast = Some(serde_json::to_vec(&new_snapshot).map_err(EngineError::Serialize)?);

    if result.completed {
        let value = result.result.unwrap_or(serde_json::Value::Null);
        state.status = ExecutionStatus::Completed;
        store.put_execution(&state)?;
        store.append_event(
            execution_id,
            &WorkflowEvent::WorkflowCompleted {
                result: value.clone(),
            },
        )?;
        Ok(ResidualizeOutcome::Completed { result: value })
    } else {
        state.status = ExecutionStatus::Suspended;
        store.put_execution(&state)?;
        // An activity that was already scheduled (and is awaiting its result or
        // a retry) must not be dispatched a second time. Only forms that have
        // never been scheduled are genuinely new. The digest already knows the
        // scheduled set from its fold; mark each fresh one so a second task in
        // this same pass cannot double-schedule before the next fold.
        let mut newly_dispatched = Vec::new();
        for task in result.dispatched {
            if digest.is_scheduled(&task.activity_id) {
                continue;
            }
            digest.mark_scheduled(task.activity_id);
            store.append_event(
                execution_id,
                &WorkflowEvent::ActivityScheduled {
                    activity_id: task.activity_id,
                    name: task.name.clone(),
                    args: task.args.clone(),
                },
            )?;
            let now = Utc::now();
            store.put_activity_record(&ActivityRecord {
                activity_id: task.activity_id,
                parent_id: task.parent_id,
                execution_id: *execution_id,
                name: task.name.clone(),
                args: task.args.clone(),
                status: ActivityStatus::Scheduled,
                scheduled_at: now,
                updated_at: now,
                log_id: None,
            })?;
            newly_dispatched.push(task);
        }
        Ok(ResidualizeOutcome::Suspended {
            tasks: newly_dispatched,
            retries,
        })
    }
}
