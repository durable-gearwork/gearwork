//! Mutable per-execution state.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use trongoscript_parser::Expr;

use crate::ast_codec::{decode_expr, encode_expr};
use crate::error::StorageError;
use crate::id::ExecutionId;

/// A snapshot of workflow execution progress, written in-place on `ExecutionState`.
///
/// Written by `report-progress` forms; readable at any time via the API without
/// scanning the event history. The `done`/`total` values are whatever the
/// workflow declared — the engine does not validate or derive them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecutionProgress {
    /// Number of items processed so far.
    pub done: u64,
    /// Total items to process.
    pub total: u64,
    /// Optional human-readable label for the current phase.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// When this snapshot was last written.
    pub updated_at: DateTime<Utc>,
}

/// Where an execution is in its lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionStatus {
    /// Actively being reduced or has work in flight.
    Running,
    /// Reduced as far as it can go; waiting on an activity or timer.
    Suspended,
    /// Reduced to a final value.
    Completed,
    /// Failed terminally.
    Failed,
    /// Stopped by an operator before reaching a final value.
    Cancelled,
}

/// The mutable record for one execution, stored in the `executions` partition.
///
/// Unlike the history log (append-only), this struct is overwritten in place as
/// the execution advances. It holds the latest residual AST — the
/// partially-evaluated workflow — so resuming after a crash is a matter of
/// loading this record and continuing the reduction. The residual is stored as
/// opaque bytes here; [`crate::ast_codec`] does the encode/decode.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecutionState {
    /// This execution's id.
    pub execution_id: ExecutionId,
    /// The workflow definition name this run came from.
    pub workflow_id: String,
    /// Current lifecycle status.
    pub status: ExecutionStatus,
    /// The serialized residual `Expr`. `None` until the first residualization.
    pub residual_ast: Option<Vec<u8>>,
    /// The end-to-end deadline, when the workflow declared one. Recorded here
    /// (not only on the timer wheel) so a restart can re-arm it.
    #[serde(default)]
    pub deadline_at: Option<DateTime<Utc>>,
    /// The batch this execution belongs to, when it was started via `start_batch`.
    /// Used to group and query executions that were launched together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_id: Option<String>,
    /// Latest progress snapshot, written by `report-progress` forms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<ExecutionProgress>,
    /// When the execution was created.
    pub created_at: DateTime<Utc>,
    /// When the execution was last written.
    pub updated_at: DateTime<Utc>,
    /// Terminal error message, set when status transitions to `Failed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl ExecutionState {
    /// Creates a fresh `Running` execution record stamped at `now`.
    pub fn new(
        execution_id: ExecutionId,
        workflow_id: impl Into<String>,
        now: DateTime<Utc>,
    ) -> Self {
        Self {
            execution_id,
            workflow_id: workflow_id.into(),
            status: ExecutionStatus::Running,
            residual_ast: None,
            deadline_at: None,
            batch_id: None,
            progress: None,
            created_at: now,
            updated_at: now,
            error: None,
        }
    }

    /// Stores `expr` as this execution's residual AST.
    pub fn set_residual(&mut self, expr: &Expr) -> Result<(), StorageError> {
        self.residual_ast = Some(encode_expr(expr)?);
        Ok(())
    }

    /// Decodes the stored residual AST, or `None` if there is none yet.
    pub fn get_residual(&self) -> Result<Option<Expr>, StorageError> {
        match &self.residual_ast {
            None => Ok(None),
            Some(bytes) => decode_expr(bytes).map(Some),
        }
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
