//! The event log vocabulary.
//!
//! Every meaningful thing that happens to a workflow execution is recorded as a
//! [`WorkflowEvent`] in the append-only `history` partition. The current state
//! of an execution is always derivable by replaying its events from sequence 0.
//! That is the whole point of event sourcing here: a crash loses no committed
//! decision, because every decision is a durable event before it takes effect.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::id::ExecutionId;

/// A failure reported by an activity.
///
/// `error_type` is the classifier the retry policy keys off of (a value in a
/// policy's `non_retryable_error_types` list short-circuits the retry loop).
/// `message` is human-readable; `details` carries optional structured context.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ActivityError {
    /// A short, stable classifier such as `"not-found"` or `"timeout"`.
    pub error_type: String,
    /// A human-readable description of what went wrong.
    pub message: String,
    /// Optional structured detail for programmatic handling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

impl ActivityError {
    /// Builds an error with a type and message and no extra detail.
    pub fn new(error_type: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error_type: error_type.into(),
            message: message.into(),
            details: None,
        }
    }
}

impl std::fmt::Display for ActivityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.error_type, self.message)
    }
}

/// One entry in an execution's history log.
///
/// Serialized as externally-tagged JSON (`{"type": "...", ...}`) so the log is
/// readable with any JSON tool. JSON over a binary format is a deliberate
/// trade: at this layer, being able to read the history by eye is worth more
/// than the marginal size and speed difference.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkflowEvent {
    /// A workflow run was created from source.
    WorkflowStarted {
        /// The user-facing workflow definition name.
        workflow_id: String,
        /// The Trongoscript source of the workflow.
        source: String,
    },
    /// An activity was dispatched and is now awaited.
    ActivityScheduled {
        /// Stable id of this activity invocation, carried in the AST.
        activity_id: Uuid,
        /// The activity name (e.g. `"SendEmail"`).
        name: String,
        /// The argument map passed to the activity.
        args: serde_json::Value,
    },
    /// A worker polled the activity's task and was granted a lease on it.
    ActivityLeased {
        /// The activity invocation that was leased.
        activity_id: Uuid,
        /// The instant the lease lapses unless extended by a heartbeat.
        expires_at: DateTime<Utc>,
    },
    /// An activity returned a result.
    ActivityCompleted {
        /// The activity invocation that completed.
        activity_id: Uuid,
        /// The value it produced.
        result: serde_json::Value,
    },
    /// An activity failed (possibly to be retried).
    ActivityFailed {
        /// The activity invocation that failed.
        activity_id: Uuid,
        /// The failure detail.
        error: ActivityError,
    },
    /// A timer was created.
    TimerStarted {
        /// Stable id of the timer.
        timer_id: Uuid,
        /// Wall-clock instant the timer should fire at.
        fire_at: DateTime<Utc>,
    },
    /// A timer fired.
    TimerFired {
        /// The timer that fired.
        timer_id: Uuid,
    },
    /// The workflow reduced to a final value.
    WorkflowCompleted {
        /// The final result of the workflow.
        result: serde_json::Value,
    },
    /// The workflow failed terminally.
    WorkflowFailed {
        /// A description of the failure.
        error: String,
    },
    /// The workflow was stopped before reaching a final value.
    WorkflowCancelled {
        /// Why it was cancelled, when the caller said.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// A workflow saved an intermediate or final result under a named key.
    ResultSaved {
        /// The caller-supplied key under which the value was stored.
        key: String,
        /// Byte length of the stored payload, for audit without storing the
        /// value in the history log itself.
        bytes: usize,
    },
    /// A workflow appended a value to a named result list.
    ResultAppended {
        /// The key of the list being appended to.
        key: String,
        /// Byte length of the appended value, for audit.
        bytes: usize,
    },
    /// A child workflow was started by a `run-workflow` form.
    ChildWorkflowStarted {
        /// The new child execution's id.
        child_execution_id: ExecutionId,
        /// The name of the workflow definition that was invoked.
        workflow_name: String,
    },
    /// A child workflow completed and its result was injected back into the parent.
    ChildWorkflowCompleted {
        /// The child execution that finished.
        child_execution_id: ExecutionId,
        /// The child's final result value.
        result: serde_json::Value,
    },
    /// The workflow reported progress via a `report-progress` form.
    ProgressReported {
        /// Items processed so far.
        done: u64,
        /// Total items to process.
        total: u64,
        /// Optional label for the current phase.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
    /// A cron schedule fired and started a new workflow execution.
    CronTriggered {
        /// The name of the cron schedule that fired.
        cron_name: String,
    },
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
