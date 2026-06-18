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
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::Mutex;

use crate::activity::{ActivityError, ActivityTask};
use crate::executor::ActivityExecutor;

/// How often buffered log output is flushed to the activity log endpoint.
pub const LOG_FLUSH_INTERVAL_MS: u64 = 500;

/// Credentials for posting log chunks to the Gearwork API.
///
/// When present on a [`SubprocessExecutor`], subprocess output is streamed
/// to `POST /activities/:id/log` at most once every [`LOG_FLUSH_INTERVAL_MS`]
/// milliseconds. Flush failures are ignored — logging is best-effort and must
/// not affect the subprocess result.
#[derive(Clone)]
pub struct ActivityLogger {
    pub(crate) client: reqwest::Client,
    /// Base URL of the Gearwork API, e.g. `http://127.0.0.1:7700`. No trailing slash.
    pub(crate) base_url: String,
}

impl ActivityLogger {
    /// Creates a logger that will POST to `{base_url}/activities/{id}/log`.
    pub fn new(client: reqwest::Client, base_url: impl Into<String>) -> Self {
        Self {
            client,
            base_url: base_url.into(),
        }
    }

    async fn flush(&self, activity_id: uuid::Uuid, buf: &mut Vec<u8>) {
        if buf.is_empty() {
            return;
        }
        let body = std::mem::take(buf);
        let url = format!("{}/activities/{}/log", self.base_url, activity_id);
        // Best-effort: ignore errors.
        let _ = self
            .client
            .post(&url)
            .body(body)
            .header("Content-Type", "text/plain")
            .send()
            .await;
    }
}

/// Runs activities as child processes.
pub struct SubprocessExecutor {
    pub(crate) logger: Option<ActivityLogger>,
}

impl SubprocessExecutor {
    /// Creates an executor with no activity logging.
    pub fn new() -> Self {
        Self { logger: None }
    }

    /// Attaches an activity logger so subprocess output is streamed to the API.
    pub fn with_logger(mut self, logger: ActivityLogger) -> Self {
        self.logger = Some(logger);
        self
    }

    /// Reads the command and argument vector out of a task's args map.
    ///
    /// Expects `{"args": {"cmd": "prog", "args": ["a", "b"]}}`. `cmd` and
    /// `args` inside the envelope are both optional.
    fn command_of(task: &ActivityTask) -> Result<(String, Vec<String>), ActivityError> {
        let inner = task.args.get("args").unwrap_or(&serde_json::Value::Null);
        // For a `run-subprocess` form the name is the command unless an explicit
        // `:cmd` arg overrides it.
        let cmd = inner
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
        let args = match inner.get("args") {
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
        log_stdout: bool,
        log_stderr: bool,
    ) -> Result<serde_json::Value, ActivityError> {
        let inner = task
            .args
            .get("args")
            .cloned()
            .unwrap_or(serde_json::json!({}));
        let input = serde_json::to_vec(&inner)
            .map_err(|e| ActivityError::new("bad-args", format!("serialize args: {e}")))?;
        run_command(
            cmd,
            args,
            env,
            Some(input),
            task.timeout_seconds,
            self.logger.as_ref(),
            task.activity_id,
            log_stdout,
            log_stderr,
        )
        .await
    }
}

impl Default for SubprocessExecutor {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl ActivityExecutor for SubprocessExecutor {
    fn name(&self) -> &str {
        "subprocess"
    }

    async fn execute(&self, task: &ActivityTask) -> Result<serde_json::Value, ActivityError> {
        let (cmd, args) = Self::command_of(task)?;
        // Inline `run-subprocess` forms have no definition, so stderr logging
        // is on by default and stdout logging is off.
        run_command(
            &cmd,
            &args,
            &HashMap::new(),
            None,
            task.timeout_seconds,
            self.logger.as_ref(),
            task.activity_id,
            false,
            true,
        )
        .await
    }
}

/// Spawns a child process and applies the subprocess contract: optional JSON on
/// stdin, JSON result on stdout, exit 0. A timeout kills the child.
///
/// When `logger` is `Some` and `log_stdout` / `log_stderr` are set, the
/// respective streams are tailed line-by-line and flushed to the activity log
/// endpoint at most once every [`LOG_FLUSH_INTERVAL_MS`] milliseconds.
#[allow(clippy::too_many_arguments)]
async fn run_command(
    cmd: &str,
    args: &[String],
    env: &HashMap<String, String>,
    stdin: Option<Vec<u8>>,
    timeout_seconds: Option<u64>,
    logger: Option<&ActivityLogger>,
    activity_id: uuid::Uuid,
    log_stdout: bool,
    log_stderr: bool,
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
    let stdout_pipe = child
        .stdout
        .take()
        .ok_or_else(|| ActivityError::new("spawn-failed", "no stdout pipe"))?;
    let stderr_pipe = child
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

        // Shared log buffer: the reader tasks push bytes in; the interval
        // ticker drains and POSTs them.
        let stdout_log_buf: Option<Arc<Mutex<Vec<u8>>>> = if log_stdout && logger.is_some() {
            Some(Arc::new(Mutex::new(Vec::new())))
        } else {
            None
        };
        let stderr_log_buf: Option<Arc<Mutex<Vec<u8>>>> = if log_stderr && logger.is_some() {
            Some(Arc::new(Mutex::new(Vec::new())))
        } else {
            None
        };

        // stdout reader: always accumulates the full output for JSON parsing;
        // also appends to the log buffer when logging is enabled.
        let stdout_accum: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let stdout_task = {
            let accum = stdout_accum.clone();
            let log_buf = stdout_log_buf.clone();
            async move {
                let mut reader = BufReader::new(stdout_pipe);
                let mut line = String::new();
                loop {
                    line.clear();
                    match reader.read_line(&mut line).await {
                        Ok(0) => break,
                        Ok(_) => {
                            accum.lock().await.extend_from_slice(line.as_bytes());
                            if let Some(buf) = &log_buf {
                                buf.lock().await.extend_from_slice(line.as_bytes());
                            }
                        }
                        Err(e) => {
                            return Err(ActivityError::new("io", format!("read stdout: {e}")))
                        }
                    }
                }
                Ok(())
            }
        };

        // stderr reader: accumulates for error messages; also appends to log
        // buffer when logging is enabled.
        let stderr_accum: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let stderr_task = {
            let accum = stderr_accum.clone();
            let log_buf = stderr_log_buf.clone();
            async move {
                let mut reader = BufReader::new(stderr_pipe);
                let mut line = String::new();
                loop {
                    line.clear();
                    match reader.read_line(&mut line).await {
                        Ok(0) => break,
                        Ok(_) => {
                            accum.lock().await.extend_from_slice(line.as_bytes());
                            if let Some(buf) = &log_buf {
                                buf.lock().await.extend_from_slice(line.as_bytes());
                            }
                        }
                        Err(e) => {
                            return Err(ActivityError::new("io", format!("read stderr: {e}")))
                        }
                    }
                }
                Ok(())
            }
        };

        // Interval flusher: runs concurrently with the readers and drains both
        // log buffers to the API at most once every LOG_FLUSH_INTERVAL_MS ms.
        // It stops when the readers complete (via the join below).
        let flush_task = {
            let stdout_buf = stdout_log_buf.clone();
            let stderr_buf = stderr_log_buf.clone();
            let logger = logger.cloned();
            async move {
                if logger.is_none() || (stdout_buf.is_none() && stderr_buf.is_none()) {
                    return;
                }
                let logger = logger.expect("guarded by the is_none() check above");
                let mut interval =
                    tokio::time::interval(Duration::from_millis(LOG_FLUSH_INTERVAL_MS));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                // First tick fires immediately; skip it so we don't POST an
                // empty body before the process has written anything.
                interval.tick().await;
                loop {
                    interval.tick().await;
                    if let Some(buf) = &stdout_buf {
                        logger.flush(activity_id, &mut *buf.lock().await).await;
                    }
                    if let Some(buf) = &stderr_buf {
                        logger.flush(activity_id, &mut *buf.lock().await).await;
                    }
                }
            }
        };

        // Spawn the flusher so it can be aborted once the readers are done.
        let flush_handle = tokio::spawn(flush_task);

        let (ro, re) = tokio::join!(stdout_task, stderr_task);

        // Readers are done; stop the flusher.
        flush_handle.abort();

        ro?;
        re?;

        // Final flush: drain whatever the readers wrote after the last tick.
        if let Some(logger) = logger {
            if let Some(buf) = &stdout_log_buf {
                logger.flush(activity_id, &mut *buf.lock().await).await;
            }
            if let Some(buf) = &stderr_log_buf {
                logger.flush(activity_id, &mut *buf.lock().await).await;
            }
        }

        let status = child
            .wait()
            .await
            .map_err(|e| ActivityError::new("io", format!("wait: {e}")))?;

        let stdout = Arc::try_unwrap(stdout_accum)
            .unwrap_or_else(|a| Mutex::new(std::mem::take(&mut *a.blocking_lock())))
            .into_inner();
        let stderr = Arc::try_unwrap(stderr_accum)
            .unwrap_or_else(|a| Mutex::new(std::mem::take(&mut *a.blocking_lock())))
            .into_inner();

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
        let code = status
            .code()
            .map(|c| c.to_string())
            .unwrap_or_else(|| "signal".into());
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
            parent_id: None,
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
            serde_json::json!({"args": {"cmd": "sh", "args": ["-c", "echo '{\"ok\":true}'"]}}),
            None,
        );
        let out = SubprocessExecutor::new()
            .execute(&task)
            .await
            .expect("execute");
        assert_eq!(out, serde_json::json!({"ok": true}));
    }

    #[tokio::test]
    async fn nonzero_exit_is_an_error() {
        let task = subprocess_task(
            serde_json::json!({"args": {"cmd": "sh", "args": ["-c", "echo oops >&2; exit 3"]}}),
            None,
        );
        let err = SubprocessExecutor::new()
            .execute(&task)
            .await
            .expect_err("should fail");
        assert_eq!(err.error_type, "nonzero-exit");
        assert!(err.message.contains("oops"));
    }

    #[tokio::test]
    async fn defined_subprocess_receives_args_on_stdin() {
        // `cat` copies stdin to stdout, so the result is the args themselves.
        let task = subprocess_task(serde_json::json!({"args": {"a": 1, "b": "two"}}), None);
        let out = SubprocessExecutor::new()
            .execute_defined("cat", &[], &HashMap::new(), &task, false, false)
            .await
            .expect("execute");
        assert_eq!(out, serde_json::json!({"a": 1, "b": "two"}));
    }

    #[tokio::test]
    async fn defined_subprocess_sees_its_environment() {
        let env = HashMap::from([("GW_GREETING".to_string(), "hello".to_string())]);
        let args = vec![
            "-c".to_string(),
            r#"printf '{"v": "%s"}' "$GW_GREETING""#.to_string(),
        ];
        let task = subprocess_task(serde_json::json!({"args": {}}), None);
        let out = SubprocessExecutor::new()
            .execute_defined("sh", &args, &env, &task, false, false)
            .await
            .expect("execute");
        assert_eq!(out, serde_json::json!({"v": "hello"}));
    }

    #[tokio::test]
    async fn timeout_kills_and_errors() {
        let task = subprocess_task(
            serde_json::json!({"args": {"cmd": "sh", "args": ["-c", "sleep 5"]}}),
            Some(1),
        );
        let err = SubprocessExecutor::new()
            .execute(&task)
            .await
            .expect_err("should time out");
        assert_eq!(err.error_type, "timeout");
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
