//! The subprocess activity tier.
//!
//! Some activities are best run as a child process: a legacy script, a CLI tool,
//! anything not worth reimplementing in Rust. Two paths land here:
//!
//! - An inline `(run-subprocess :cmd ... :args [...])` form, where the workflow
//!   supplies the command and argv directly and stdin is closed.
//! - A defined subprocess activity ([`crate::definition::ActivitySpec::Subprocess`]),
//!   where the definition fixes the command, argv, and environment, and the
//!   workflow's `:args` value is written to the child's stdin as JSON. Workflow
//!   data never lands in argv, which closes off argument-injection mistakes.
//!
//! Either way the contract is the same: the child writes its result as JSON to
//! stdout and exits 0. A non-zero exit, unparseable stdout, or a timeout
//! becomes an [`ActivityError`].
//!
//! Care is taken to stay async-clean: stdout and stderr are read with Tokio's
//! async readers (never a blocking `std::io::BufReader`, which would stall the
//! runtime), and a timeout kills the child rather than leaking it.

use std::collections::HashMap;
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

use crate::activity::{ActivityError, ActivityTask};
use crate::executor::ActivityExecutor;

/// Runs activities as child processes.
pub struct SubprocessExecutor;

impl SubprocessExecutor {
    /// Reads the command and argument vector out of a task's args map.
    ///
    /// Expects `{"cmd": "prog", "args": ["a", "b"]}`. `args` is optional.
    fn command_of(task: &ActivityTask) -> Result<(String, Vec<String>), ActivityError> {
        // For a `run-subprocess` form the name is the command unless an explicit
        // `:cmd` arg overrides it.
        let cmd = task
            .args
            .get("cmd")
            .and_then(|v| v.as_str())
            .map(String::from)
            .unwrap_or_else(|| task.name.clone());
        if cmd.is_empty() {
            return Err(ActivityError::new(
                "bad-args",
                "subprocess activity has no command",
            ));
        }
        let args = match task.args.get("args") {
            None => Vec::new(),
            Some(serde_json::Value::Array(items)) => items
                .iter()
                .map(|v| match v {
                    serde_json::Value::String(s) => s.clone(),
                    other => other.to_string(),
                })
                .collect(),
            Some(_) => {
                return Err(ActivityError::new(
                    "bad-args",
                    "subprocess :args must be an array",
                ))
            }
        };
        Ok((cmd, args))
    }

    /// Runs a defined subprocess activity: the command, argv, and environment
    /// come from the definition, and the task's args are piped to the child as
    /// JSON on stdin.
    pub async fn execute_defined(
        &self,
        cmd: &str,
        args: &[String],
        env: &HashMap<String, String>,
        task: &ActivityTask,
    ) -> Result<serde_json::Value, ActivityError> {
        let input = serde_json::to_vec(&task.args)
            .map_err(|e| ActivityError::new("bad-args", format!("serialize args: {e}")))?;
        run_command(cmd, args, env, Some(input), task.timeout_seconds).await
    }
}

#[async_trait]
impl ActivityExecutor for SubprocessExecutor {
    fn name(&self) -> &str {
        "subprocess"
    }

    async fn execute(&self, task: &ActivityTask) -> Result<serde_json::Value, ActivityError> {
        let (cmd, args) = Self::command_of(task)?;
        run_command(&cmd, &args, &HashMap::new(), None, task.timeout_seconds).await
    }
}

/// Spawns a child process and applies the subprocess contract: optional JSON on
/// stdin, JSON result on stdout, exit 0. A timeout kills the child.
async fn run_command(
    cmd: &str,
    args: &[String],
    env: &HashMap<String, String>,
    stdin: Option<Vec<u8>>,
    timeout_seconds: Option<u64>,
) -> Result<serde_json::Value, ActivityError> {
    let mut child = Command::new(cmd)
        .args(args)
        .envs(env)
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| ActivityError::new("spawn-failed", format!("spawn {cmd}: {e}")))?;

    // Take the pipes so we can drive them concurrently with the wait.
    let stdin_pipe = child.stdin.take();
    let mut stdout_pipe = child
        .stdout
        .take()
        .ok_or_else(|| ActivityError::new("spawn-failed", "no stdout pipe"))?;
    let mut stderr_pipe = child
        .stderr
        .take()
        .ok_or_else(|| ActivityError::new("spawn-failed", "no stderr pipe"))?;

    let run = async {
        // Write stdin first and drop the handle to close the pipe, so a child
        // that reads to EOF (e.g. `cat`) can finish.
        if let (Some(mut pipe), Some(input)) = (stdin_pipe, stdin) {
            pipe.write_all(&input)
                .await
                .map_err(|e| ActivityError::new("io", format!("write stdin: {e}")))?;
            drop(pipe);
        }
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        // Read both streams, then wait for exit.
        let (ro, re) = tokio::join!(
            stdout_pipe.read_to_end(&mut stdout),
            stderr_pipe.read_to_end(&mut stderr),
        );
        ro.map_err(|e| ActivityError::new("io", format!("read stdout: {e}")))?;
        re.map_err(|e| ActivityError::new("io", format!("read stderr: {e}")))?;
        let status = child
            .wait()
            .await
            .map_err(|e| ActivityError::new("io", format!("wait: {e}")))?;
        Ok::<_, ActivityError>((status, stdout, stderr))
    };

    let (status, stdout, stderr) = match timeout_seconds {
        Some(secs) => match tokio::time::timeout(Duration::from_secs(secs), run).await {
            Ok(result) => result?,
            Err(_elapsed) => {
                // The child may still be alive; kill it before returning.
                let _ = child.kill().await;
                return Err(ActivityError::new(
                    "timeout",
                    format!("subprocess `{cmd}` exceeded {secs}s timeout"),
                ));
            }
        },
        None => run.await?,
    };

    if !status.success() {
        let code = status.code().map(|c| c.to_string()).unwrap_or_else(|| "signal".into());
        let stderr_text = String::from_utf8_lossy(&stderr);
        return Err(ActivityError::new(
            "nonzero-exit",
            format!("subprocess `{cmd}` exited {code}: {stderr_text}"),
        ));
    }

    let parsed: serde_json::Value = serde_json::from_slice(&stdout).map_err(|e| {
        ActivityError::new(
            "bad-output",
            format!("subprocess `{cmd}` stdout was not JSON: {e}"),
        )
    })?;
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::activity::ActivityKind;
    use gearwork_storage::ExecutionId;
    use uuid::Uuid;

    fn subprocess_task(args: serde_json::Value, timeout: Option<u64>) -> ActivityTask {
        ActivityTask {
            activity_id: Uuid::new_v4(),
            execution_id: ExecutionId::new(),
            kind: ActivityKind::Subprocess,
            name: "sh".to_string(),
            args,
            cache_key: None,
            ttl_seconds: None,
            retry_policy: None,
            timeout_seconds: timeout,
            lease_seconds: None,
            schedule_timeout_seconds: None,
            attempt: 0,
            rate_key: None,
            concurrency_key: None,
        }
    }

    #[tokio::test]
    async fn echoes_json_from_stdout() {
        let task = subprocess_task(
            serde_json::json!({"cmd": "sh", "args": ["-c", "echo '{\"ok\":true}'"]}),
            None,
        );
        let out = SubprocessExecutor.execute(&task).await.expect("execute");
        assert_eq!(out, serde_json::json!({"ok": true}));
    }

    #[tokio::test]
    async fn nonzero_exit_is_an_error() {
        let task = subprocess_task(
            serde_json::json!({"cmd": "sh", "args": ["-c", "echo oops >&2; exit 3"]}),
            None,
        );
        let err = SubprocessExecutor.execute(&task).await.expect_err("should fail");
        assert_eq!(err.error_type, "nonzero-exit");
        assert!(err.message.contains("oops"));
    }

    #[tokio::test]
    async fn defined_subprocess_receives_args_on_stdin() {
        // `cat` copies stdin to stdout, so the result is the args themselves.
        let task = subprocess_task(serde_json::json!({"a": 1, "b": "two"}), None);
        let out = SubprocessExecutor
            .execute_defined("cat", &[], &HashMap::new(), &task)
            .await
            .expect("execute");
        assert_eq!(out, serde_json::json!({"a": 1, "b": "two"}));
    }

    #[tokio::test]
    async fn defined_subprocess_sees_its_environment() {
        let env = HashMap::from([("GW_GREETING".to_string(), "hello".to_string())]);
        let args = vec!["-c".to_string(), r#"printf '{"v": "%s"}' "$GW_GREETING""#.to_string()];
        let task = subprocess_task(serde_json::json!({}), None);
        let out = SubprocessExecutor
            .execute_defined("sh", &args, &env, &task)
            .await
            .expect("execute");
        assert_eq!(out, serde_json::json!({"v": "hello"}));
    }

    #[tokio::test]
    async fn timeout_kills_and_errors() {
        let task = subprocess_task(
            serde_json::json!({"cmd": "sh", "args": ["-c", "sleep 5"]}),
            Some(1),
        );
        let err = SubprocessExecutor.execute(&task).await.expect_err("should time out");
        assert_eq!(err.error_type, "timeout");
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
