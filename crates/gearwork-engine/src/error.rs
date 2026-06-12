//! The engine's error type.

/// Anything that can go wrong inside the engine: storage failures bubbling up,
/// Trongoscript evaluation errors, parse failures, and a few logical errors
/// specific to partial evaluation and dispatch.
#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    /// A storage-layer operation failed.
    #[error("storage error: {0}")]
    Storage(#[from] gearwork_storage::StorageError),

    /// The Trongoscript evaluator returned an error during partial evaluation.
    #[error("evaluation error: {0}")]
    Eval(String),

    /// A workflow's source failed to parse.
    #[error("parse error: {0}")]
    Parse(String),

    /// A `run-activity` (or similar) form was malformed — missing a required
    /// keyword argument, or an argument of the wrong shape.
    #[error("malformed activity form: {0}")]
    MalformedActivity(String),

    /// A JSON (de)serialization step failed.
    #[error("serialization error: {0}")]
    Serialize(#[from] serde_json::Error),

    /// An I/O operation (subprocess, cache backend) failed.
    #[error("io error: {0}")]
    Io(String),
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
