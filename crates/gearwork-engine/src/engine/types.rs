use serde::{Deserialize, Serialize};
use trongoscript_parser::Expr;
use uuid::Uuid;

use crate::activity::ActivityTask;
use crate::context::PersistedContext;

/// The persisted partially-evaluated state of a workflow: the residual AST plus
/// the evaluator context snapshot, stored together in the execution's
/// `residual_ast` field as one JSON blob.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct ResidualSnapshot {
    pub residual: Expr,
    pub context: PersistedContext,
}

/// A retry the runtime should schedule on the timer wheel.
#[derive(Debug, Clone)]
pub struct RetryRequest {
    /// The activity to retry.
    pub activity_id: Uuid,
    /// The attempt number this retry represents.
    pub attempt: u32,
    /// How long to wait before the retry fires.
    pub delay: std::time::Duration,
}

/// What a single residualization pass concluded.
#[derive(Debug, Clone)]
pub enum ResidualizeOutcome {
    /// The workflow suspended on one or more activities/timers.
    Suspended {
        /// The tasks newly ready to dispatch.
        tasks: Vec<ActivityTask>,
        /// Retries the runtime should schedule for failed-but-retryable
        /// activities.
        retries: Vec<RetryRequest>,
    },
    /// The workflow reduced to a final value.
    Completed {
        /// The final result.
        result: serde_json::Value,
    },
    /// The workflow failed terminally.
    Failed {
        /// A description of the failure.
        error: String,
    },
}
