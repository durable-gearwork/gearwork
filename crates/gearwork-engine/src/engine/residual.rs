use trongoscript_parser::Expr;
use uuid::Uuid;

use gearwork_storage::{ExecutionId, Store};

use crate::activity::{parse_activity_form, ActivityTask};
use crate::error::EngineError;

use super::types::ResidualSnapshot;
use super::history::source_from_history;

/// Parses a workflow's source into a single `Expr`.
///
/// A workflow is a Trongoscript module; its value is the value of the last form.
/// We wrap multiple top-level forms in a `(do ...)` so the whole module reduces
/// as one expression.
pub(super) fn parse_workflow(source: &str) -> Result<Expr, EngineError> {
    let module = trongoscript_parser::parse_module(source)
        .map_err(|e| EngineError::Parse(e.to_string()))?;
    Ok(match module.forms.len() {
        1 => module.forms.into_iter().next().expect("checked len == 1"),
        _ => {
            let mut items = vec![Expr::Symbol("do".into())];
            items.extend(module.forms);
            Expr::List(items)
        }
    })
}

/// Loads the current residual and context for an execution, parsing fresh from
/// source if this is the first cycle.
pub(super) fn load_residual(
    store: &Store,
    state: &gearwork_storage::ExecutionState,
) -> Result<ResidualSnapshot, EngineError> {
    match &state.residual_ast {
        Some(bytes) => {
            let snap: ResidualSnapshot =
                serde_json::from_slice(bytes).map_err(EngineError::Serialize)?;
            Ok(snap)
        }
        None => {
            let source = source_from_history(store, &state.execution_id)?;
            Ok(ResidualSnapshot {
                residual: parse_workflow(&source)?,
                context: crate::context::PersistedContext::default(),
            })
        }
    }
}

/// Finds the `ActivityTask` for `activity_id` by walking the residual AST. The
/// task carries the retry policy needed to decide a failure's fate. Returns
/// `None` if no matching form is present (e.g. the form was already reduced
/// away).
pub(super) fn find_task_in(
    expr: &Expr,
    execution_id: ExecutionId,
    activity_id: Uuid,
) -> Result<Option<ActivityTask>, EngineError> {
    match expr {
        Expr::List(items) => {
            // Only parse a form whose arguments are fully reduced; a form with a
            // nested unresolved activity in its args is not yet parseable.
            if crate::partial_eval::is_opaque_head(items)
                && !crate::partial_eval::args_contain_opaque(items)
            {
                if let Some(task) = parse_activity_form(items, execution_id)? {
                    if task.activity_id == activity_id {
                        return Ok(Some(task));
                    }
                }
            }
            for item in items {
                if let Some(found) = find_task_in(item, execution_id, activity_id)? {
                    return Ok(Some(found));
                }
            }
            Ok(None)
        }
        Expr::Vector(items) => {
            for item in items {
                if let Some(found) = find_task_in(item, execution_id, activity_id)? {
                    return Ok(Some(found));
                }
            }
            Ok(None)
        }
        Expr::Map(pairs) => {
            for (k, v) in pairs {
                if let Some(found) = find_task_in(k, execution_id, activity_id)? {
                    return Ok(Some(found));
                }
                if let Some(found) = find_task_in(v, execution_id, activity_id)? {
                    return Ok(Some(found));
                }
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

/// Loads an execution's current residual AST and finds the [`ActivityTask`] for
/// `activity_id` within it. Used by the runtime to reconstruct a task when its
/// retry timer fires, without threading the task through the timer.
pub fn task_from_residual(
    store: &Store,
    execution_id: &ExecutionId,
    activity_id: Uuid,
) -> Result<Option<ActivityTask>, EngineError> {
    let state = store.require_execution(execution_id)?;
    let snapshot = load_residual(store, &state)?;
    find_task_in(&snapshot.residual, *execution_id, activity_id)
}
