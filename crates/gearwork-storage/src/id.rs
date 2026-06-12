//! Identifier and sequence types used across the storage layer.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Uniquely identifies one workflow execution.
///
/// An execution is a single run of a workflow definition. Its history, residual
/// AST, and pending tasks are all keyed by this id. Internally it wraps a v4
/// UUID; the 16 raw bytes are used as the key prefix in the `history` partition
/// so that a prefix scan returns exactly one execution's events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExecutionId(pub Uuid);

impl ExecutionId {
    /// Mints a fresh, random execution id.
    pub fn new() -> Self {
        ExecutionId(Uuid::new_v4())
    }

    /// Returns the nil execution id (all zeros). Used as a sentinel for timers
    /// that are not scoped to a specific execution (e.g. cron timers).
    pub fn nil() -> Self {
        ExecutionId(Uuid::nil())
    }

    /// The 16-byte big-endian representation, used as a key prefix.
    pub fn as_bytes(&self) -> &[u8; 16] {
        self.0.as_bytes()
    }
}

impl Default for ExecutionId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for ExecutionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::str::FromStr for ExecutionId {
    type Err = uuid::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(ExecutionId(Uuid::parse_str(s)?))
    }
}

/// A monotonic, per-execution event sequence number.
///
/// The first event appended to an execution gets sequence 0, the next 1, and so
/// on. Encoded big-endian in the history key, the lexicographic order of keys
/// matches insertion order, which is what makes a range scan return events in
/// the order they happened.
pub type SequenceNumber = u64;

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
