//! Control-plane audit log.
//!
//! Gearwork already event-sources every *workflow* decision in the `history`
//! partition. This module records the other half: *operator* actions against the
//! control plane — registering a workflow, creating or triggering a cron,
//! cancelling an execution, requeuing a dead-lettered task. Those mutations
//! leave no trace in workflow history, so "who cancelled prod execution X?" was
//! previously unanswerable.
//!
//! Entries live in the `audit` partition keyed so a plain forward scan yields
//! chronological order and a reverse scan yields newest-first. The key is
//! `millis_be (8) || counter_be (8)`: the timestamp orders entries, and the
//! per-process monotonic counter breaks ties between entries in the same
//! millisecond without losing any.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// One recorded control-plane action.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuditEntry {
    /// When the action was recorded.
    pub timestamp: DateTime<Utc>,
    /// A short verb identifying the action, e.g. `cron.create`, `execution.cancel`.
    pub action: String,
    /// The thing acted on — a cron name, execution id, workflow name, task id.
    pub target: String,
    /// Where the request came from (peer socket address), when known. Identity
    /// is only as strong as the transport today: a single shared bearer token
    /// carries no user, so the source address is the best available actor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// Optional free-form detail (a cancel reason, the workflow names registered).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl AuditEntry {
    /// Builds an entry stamped `now`, with no source or detail.
    pub fn new(now: DateTime<Utc>, action: impl Into<String>, target: impl Into<String>) -> Self {
        Self {
            timestamp: now,
            action: action.into(),
            target: target.into(),
            source: None,
            detail: None,
        }
    }

    /// Sets the request source (peer address).
    pub fn with_source(mut self, source: Option<String>) -> Self {
        self.source = source;
        self
    }

    /// Sets the free-form detail.
    pub fn with_detail(mut self, detail: Option<String>) -> Self {
        self.detail = detail;
        self
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
