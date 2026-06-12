//! Notifications the runtime reacts to.
//!
//! The engine's main loop is driven by an mpsc channel of [`EngineEvent`]s. The
//! HTTP layer sends one when a worker reports a result; the runtime itself sends
//! one when a new workflow starts. Each event names the execution that has new
//! work, so the loop knows which one to residualize next.

use gearwork_storage::ExecutionId;
use uuid::Uuid;

/// A wake-up for the runtime's event loop.
#[derive(Debug, Clone)]
pub enum EngineEvent {
    /// A new workflow was submitted and needs its first residualization.
    WorkflowStarted {
        /// The new execution.
        execution_id: ExecutionId,
    },
    /// A polling worker reported an activity result.
    ActivityCompleted {
        /// The execution the activity belongs to.
        execution_id: ExecutionId,
        /// The activity that completed.
        activity_id: Uuid,
        /// The result value.
        result: serde_json::Value,
    },
    /// A polling worker reported an activity failure.
    ActivityFailed {
        /// The execution the activity belongs to.
        execution_id: ExecutionId,
        /// The activity that failed.
        activity_id: Uuid,
        /// The failure detail.
        error: crate::activity::ActivityError,
    },
    /// A timer fired and its execution should be advanced.
    TimerFired {
        /// The execution whose timer fired.
        execution_id: ExecutionId,
    },
    /// An operator asked for an execution to be cancelled. The runtime applies
    /// it inside the engine loop, so cancellation never races a concurrent
    /// advance.
    CancelWorkflow {
        /// The execution to cancel.
        execution_id: ExecutionId,
        /// Why, when the caller said.
        reason: Option<String>,
    },
    /// A worker polled a queue task and was granted a lease. The runtime arms
    /// an expiry timer; the execution itself is not advanced (nothing about
    /// its state changed).
    ActivityLeased {
        /// The execution the leased activity belongs to.
        execution_id: ExecutionId,
        /// The leased activity.
        activity_id: Uuid,
        /// When the lease lapses unless extended by a heartbeat.
        expires_at: chrono::DateTime<chrono::Utc>,
    },
    /// A child workflow started by a `run-workflow` form completed. The
    /// runtime injects the result back into the parent execution and
    /// re-advances it.
    ChildWorkflowCompleted {
        /// The parent execution waiting for the child's result.
        parent_execution_id: ExecutionId,
        /// The child execution that finished.
        child_execution_id: ExecutionId,
        /// The `run-workflow` form's activity id, used to inject the result.
        activity_id: Uuid,
        /// The child's final result value.
        result: serde_json::Value,
    },
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
