use std::collections::HashMap;

use uuid::Uuid;

use gearwork_storage::{ExecutionId, Store, WorkflowEvent};
use trongoscript_parser::Expr;

use crate::definition::ActivityRegistry;
use crate::error::EngineError;
use crate::failure::{decide, FailureDecision};

use super::residual::find_task_in;
use super::types::RetryRequest;

/// The result of folding activity failures into the known-results map: error
/// literals to inject for permanent failures, and retries to schedule for
/// retryable ones.
pub(super) struct ResolvedFailures {
    /// activity_id -> error literal, injected as the activity's "result".
    pub error_literals: HashMap<Uuid, serde_json::Value>,
    /// Retries the runtime should schedule.
    pub retries: Vec<RetryRequest>,
}

/// Resolves the retry policy governing a task: the form's own `:retry-policy`,
/// then the activity definition's default, then the global default.
pub fn policy_for(
    task: &crate::activity::ActivityTask,
    registry: &ActivityRegistry,
) -> crate::retry::RetryPolicy {
    task.retry_policy
        .clone()
        .or_else(|| {
            registry
                .get(&task.name)
                .and_then(|d| d.retry_policy.clone())
        })
        .unwrap_or_default()
}

/// Walks history for `ActivityFailed` events and decides each one's fate.
///
/// An activity's *attempt count* is how many times it has failed so far. The
/// retry policy comes from the activity's form in the residual AST when the
/// form has one, falling back to the activity definition's default policy and
/// then the global default. A retryable failure with attempts remaining
/// becomes a [`RetryRequest`]; a non-retryable or exhausted one becomes an
/// error literal that the next reduction injects in place of the activity.
///
/// A failure whose activity has *also* since completed (a retry succeeded) is
/// ignored — the completion already resolved it.
pub(super) fn resolve_failures(
    store: &Store,
    execution_id: &ExecutionId,
    residual: &Expr,
    completed: &HashMap<Uuid, serde_json::Value>,
    registry: &ActivityRegistry,
) -> Result<ResolvedFailures, EngineError> {
    use std::collections::hash_map::Entry;

    // Count failures per activity and remember the latest error.
    let mut fail_counts: HashMap<Uuid, u32> = HashMap::new();
    let mut last_error: HashMap<Uuid, gearwork_storage::ActivityError> = HashMap::new();
    for (_seq, event) in store.read_history(execution_id)? {
        if let WorkflowEvent::ActivityFailed { activity_id, error } = event {
            *fail_counts.entry(activity_id).or_insert(0) += 1;
            last_error.insert(activity_id, error);
        }
    }

    let mut error_literals = HashMap::new();
    let mut retries = Vec::new();

    for (activity_id, count) in fail_counts {
        // A failure already superseded by a completion needs no action.
        if completed.contains_key(&activity_id) {
            continue;
        }
        let error = match last_error.get(&activity_id) {
            Some(e) => e.clone(),
            None => continue,
        };
        // Policy precedence: the form's own `:retry-policy`, then the activity
        // definition's default, then the global default.
        let task = find_task_in(residual, *execution_id, activity_id)?;
        let policy = task
            .as_ref()
            .map(|t| policy_for(t, registry))
            .unwrap_or_default();

        // `count` failures so far means the last attempt index was count - 1.
        let attempt = count - 1;
        match decide(&error, &policy, attempt) {
            FailureDecision::Permanent { error_value } => {
                if let Entry::Vacant(e) = error_literals.entry(activity_id) {
                    e.insert(error_value);
                }
            }
            FailureDecision::Retry { delay, attempt } => {
                retries.push(RetryRequest {
                    activity_id,
                    attempt,
                    delay,
                });
            }
        }
    }

    Ok(ResolvedFailures {
        error_literals,
        retries,
    })
}
