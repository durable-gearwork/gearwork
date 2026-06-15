use gearwork_storage::{ExecutionId, Store, WorkflowEvent};

use crate::error::EngineError;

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
