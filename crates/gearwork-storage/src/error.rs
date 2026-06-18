//! Storage error type.

/// Anything that can go wrong inside the storage layer.
///
/// I/O failures from Fjall, serialization failures from serde, and a small set
/// of logical errors (a missing execution, a malformed key) all funnel through
/// here so callers have one error type to match on.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    /// The underlying Fjall keyspace or partition returned an error.
    #[error("storage backend error: {0}")]
    Backend(#[from] fjall::Error),

    /// A value failed to serialize to JSON before being written.
    #[error("serialize error: {0}")]
    Serialize(serde_json::Error),

    /// A stored value failed to deserialize from JSON when read back.
    #[error("deserialize error: {0}")]
    Deserialize(serde_json::Error),

    /// An execution id was referenced that has no stored state.
    #[error("execution not found: {0}")]
    ExecutionNotFound(crate::id::ExecutionId),

    /// A key in a partition did not have the expected byte layout.
    #[error("malformed key in partition {partition}: {detail}")]
    MalformedKey {
        /// The partition the bad key was found in.
        partition: &'static str,
        /// What was wrong with it.
        detail: String,
    },

    /// A task was not found at the expected location (wrong queue or already
    /// consumed).
    #[error("task not found: {0}")]
    TaskNotFound(uuid::Uuid),

    /// A pagination cursor could not be decoded.
    #[error("invalid cursor: {0}")]
    InvalidCursor(String),
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
