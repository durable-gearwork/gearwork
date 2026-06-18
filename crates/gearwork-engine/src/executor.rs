//! Activity executors: the three ways Gearwork runs a side effect.
//!
//! From the engine's view every activity has the same shape — take a task, give
//! back a result or an error. Behind that uniform interface sit three very
//! different latency and operational profiles:
//!
//! - [`BuiltinExecutor`]: in-process Rust functions, nanoseconds, synchronous.
//! - [`crate::subprocess::SubprocessExecutor`]: a child process, startup cost,
//!   the right tool for legacy scripts.
//! - polling workers (handled via the task queue, not an executor here): may be
//!   on another machine entirely.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;

use crate::activity::{ActivityError, ActivityTask};

/// A handler that runs one activity to completion.
#[async_trait]
pub trait ActivityExecutor: Send + Sync {
    /// The executor's name, for logging and routing.
    fn name(&self) -> &str;

    /// Runs the task, returning its result or a typed error.
    async fn execute(&self, task: &ActivityTask) -> Result<serde_json::Value, ActivityError>;
}

/// The signature of an in-process builtin activity: a pure-ish function from the
/// argument value to a result value (or error). Builtins may do I/O; they just
/// must not block the async runtime for long.
pub type BuiltinFn =
    Arc<dyn Fn(serde_json::Value) -> Result<serde_json::Value, ActivityError> + Send + Sync>;

/// Runs activities registered by name as Rust functions.
///
/// The Gearwork binary pre-registers builtins like `gw/http-get`,
/// `gw/write-file`, and so on; consumers add their own with [`Self::register`].
#[derive(Clone, Default)]
pub struct BuiltinExecutor {
    builtins: HashMap<String, BuiltinFn>,
}

impl BuiltinExecutor {
    /// An empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a builtin under `name`, replacing any existing one.
    pub fn register(
        &mut self,
        name: impl Into<String>,
        f: impl Fn(serde_json::Value) -> Result<serde_json::Value, ActivityError>
            + Send
            + Sync
            + 'static,
    ) {
        self.builtins.insert(name.into(), Arc::new(f));
    }

    /// Returns true if `name` is a registered builtin.
    pub fn contains(&self, name: &str) -> bool {
        self.builtins.contains_key(name)
    }

    /// Looks up a builtin by name.
    pub fn get(&self, name: &str) -> Option<&BuiltinFn> {
        self.builtins.get(name)
    }
}

#[async_trait]
impl ActivityExecutor for BuiltinExecutor {
    fn name(&self) -> &str {
        "builtin"
    }

    async fn execute(&self, task: &ActivityTask) -> Result<serde_json::Value, ActivityError> {
        match self.builtins.get(&task.name) {
            Some(f) => {
                let inner = task
                    .args
                    .get("args")
                    .cloned()
                    .unwrap_or_else(|| task.args.clone());
                f(inner)
            }
            None => Err(ActivityError::new(
                "unknown-builtin",
                format!("no builtin registered for `{}`", task.name),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::activity::ActivityKind;
    use gearwork_storage::ExecutionId;
    use uuid::Uuid;

    fn task(name: &str, args: serde_json::Value) -> ActivityTask {
        ActivityTask {
            activity_id: Uuid::new_v4(),
            parent_id: None,
            execution_id: ExecutionId::new(),
            kind: ActivityKind::Activity,
            name: name.to_string(),
            args,
            cache_key: None,
            ttl_seconds: None,
            retry_policy: None,
            timeout_seconds: None,
            lease_seconds: None,
            schedule_timeout_seconds: None,
            rate_key: None,
            concurrency_key: None,
            attempt: 0,
        }
    }

    #[tokio::test]
    async fn registered_builtin_runs_synchronously() {
        let mut exec = BuiltinExecutor::new();
        exec.register("double", |args| {
            let n = args
                .get("n")
                .and_then(|v| v.as_i64())
                .ok_or_else(|| ActivityError::new("bad-args", "missing :n"))?;
            Ok(serde_json::json!(n * 2))
        });
        let out = exec
            .execute(&task("double", serde_json::json!({"args": {"n": 21}})))
            .await
            .expect("execute");
        assert_eq!(out, serde_json::json!(42));
    }

    #[tokio::test]
    async fn unknown_builtin_errors() {
        let exec = BuiltinExecutor::new();
        let err = exec
            .execute(&task("nope", serde_json::json!({})))
            .await
            .expect_err("should error");
        assert_eq!(err.error_type, "unknown-builtin");
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
