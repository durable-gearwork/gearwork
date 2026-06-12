use std::collections::{HashMap, HashSet};

use uuid::Uuid;

use gearwork_storage::{ExecutionId, Store, WorkflowEvent};

use crate::error::EngineError;

/// Builds the map of completed activity results from an execution's history.
///
/// Every `ActivityCompleted` event contributes one entry. On replay this map is
/// what makes a previously-dispatched activity static again, so the workflow
/// resumes past it without re-running the side effect.
pub(super) fn known_results_from_history(
    store: &Store,
    execution_id: &ExecutionId,
) -> Result<HashMap<Uuid, serde_json::Value>, EngineError> {
    let mut results = HashMap::new();
    for (_seq, event) in store.read_history(execution_id)? {
        if let WorkflowEvent::ActivityCompleted {
            activity_id,
            result,
        } = event
        {
            results.insert(activity_id, result);
        }
    }
    Ok(results)
}

/// The set of activity ids that already have an `ActivityScheduled` event, so
/// they are not dispatched again on a later cycle.
pub(super) fn scheduled_activity_ids(
    store: &Store,
    execution_id: &ExecutionId,
) -> Result<HashSet<Uuid>, EngineError> {
    let mut set = HashSet::new();
    for (_seq, event) in store.read_history(execution_id)? {
        if let WorkflowEvent::ActivityScheduled { activity_id, .. } = event {
            set.insert(activity_id);
        }
    }
    Ok(set)
}

/// Finds the original workflow source from the `WorkflowStarted` event.
pub(super) fn source_from_history(
    store: &Store,
    execution_id: &ExecutionId,
) -> Result<String, EngineError> {
    for (_seq, event) in store.read_history(execution_id)? {
        if let WorkflowEvent::WorkflowStarted { source, .. } = event {
            return Ok(source);
        }
    }
    Err(EngineError::Eval(
        "execution has no WorkflowStarted event".into(),
    ))
}
