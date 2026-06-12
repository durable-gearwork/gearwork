//! Routing a task to the right activity tier.
//!
//! Given an [`ActivityTask`], the dispatcher decides where it runs:
//!
//! - a builtin registered in code → run in-process, return the result now;
//! - a `run-subprocess` form → run as a child process, return the result now;
//! - a name with an [`ActivityDefinition`] → run per its spec: builtin,
//!   subprocess template, HTTP request, or enqueue on the definition's queue
//!   for external consumers;
//! - a name with no definition → a non-retryable `unknown-activity` failure,
//!   with the task preserved on the [`ERROR_QUEUE`] for inspection.
//!
//! Synchronous strategies produce an [`ActivityDispatchOutcome::Immediate`];
//! queue-backed ones produce [`ActivityDispatchOutcome::Enqueued`]. The runtime
//! (Phase 8) feeds immediate results straight back into the next
//! residualization cycle and waits for enqueued ones.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use gearwork_storage::memo_index::MemoIndexEntry;
use gearwork_storage::{QueuedTask, Store};

use crate::activity::{ActivityError, ActivityKind, ActivityTask};
use crate::definition::{ActivityRegistry, ActivitySpec};
use crate::error::EngineError;
use crate::executor::{ActivityExecutor, BuiltinExecutor};
use crate::http::HttpExecutor;
use crate::memo::MemoStore;
use crate::subprocess::SubprocessExecutor;

/// The dead-letter queue. A task whose name has no definition lands here, so an
/// operator can poll `GET /queues/gw-errors/poll` and see exactly what was
/// dropped and why. The `gw-` prefix is reserved; user definitions cannot
/// target it.
pub const ERROR_QUEUE: &str = "gw-errors";

/// What happened when a task was dispatched.
#[derive(Debug)]
pub enum ActivityDispatchOutcome {
    /// The task ran synchronously and produced a result.
    Immediate(serde_json::Value),
    /// The task ran synchronously and failed.
    ImmediateError(ActivityError),
    /// The task was enqueued; its result will arrive later via the HTTP API.
    Enqueued {
        /// The schedule timeout governing the wait in queue, after definition
        /// defaults were applied. The runtime arms the timer; the dispatcher
        /// only knows the deadline.
        schedule_timeout_seconds: Option<u64>,
        /// The enqueue timestamp baked into the task's queue key. Identifies
        /// this stay in the queue, so a stale schedule-timeout timer cannot
        /// fail a later re-enqueue of the same activity.
        enqueued_at_nanos: u128,
    },
}

/// Routes tasks to builtins, the subprocess tier, HTTP, or a worker queue,
/// guided by the activity registry.
#[derive(Clone)]
pub struct ActivityDispatcher {
    builtins: BuiltinExecutor,
    subprocess: Arc<SubprocessExecutor>,
    http: Arc<HttpExecutor>,
    registry: ActivityRegistry,
    store: Arc<Store>,
    memo: Option<MemoStore>,
}

impl ActivityDispatcher {
    /// Builds a dispatcher over a store, with an empty builtin registry, an
    /// empty activity registry, and no memoization.
    pub fn new(store: Arc<Store>) -> Self {
        Self {
            builtins: BuiltinExecutor::new(),
            subprocess: Arc::new(SubprocessExecutor),
            http: Arc::new(HttpExecutor::new()),
            registry: ActivityRegistry::new(),
            store,
            memo: None,
        }
    }

    /// Builds a dispatcher with a pre-populated builtin registry.
    pub fn with_builtins(store: Arc<Store>, builtins: BuiltinExecutor) -> Self {
        let mut dispatcher = Self::new(store);
        dispatcher.builtins = builtins;
        dispatcher
    }

    /// Attaches the activity definitions loaded from config.
    pub fn with_registry(mut self, registry: ActivityRegistry) -> Self {
        self.registry = registry;
        self
    }

    /// Attaches a memoization store, enabling cache lookups before dispatch and
    /// cache writes after a synchronous result.
    pub fn with_memo(mut self, memo: MemoStore) -> Self {
        self.memo = Some(memo);
        self
    }

    /// Whether memoization is enabled.
    pub fn has_memo(&self) -> bool {
        self.memo.is_some()
    }

    /// The activity definitions this dispatcher routes with. The runtime also
    /// consults them for per-activity default retry policies.
    pub fn registry(&self) -> &ActivityRegistry {
        &self.registry
    }

    /// Registers an in-process builtin activity.
    pub fn register_builtin(
        &mut self,
        name: impl Into<String>,
        f: impl Fn(serde_json::Value) -> Result<serde_json::Value, ActivityError>
            + Send
            + Sync
            + 'static,
    ) {
        self.builtins.register(name, f);
    }

    /// Dispatches one task and reports the outcome.
    ///
    /// If the task carries a `cache_key` and memoization is enabled, the cache
    /// is consulted first; a hit short-circuits dispatch and returns the cached
    /// value. A synchronous miss writes its result back to the cache before
    /// returning, so the next replay hits.
    #[tracing::instrument(
        skip(self, task),
        fields(activity_id = %task.activity_id, name = %task.name, attempt = task.attempt)
    )]
    pub async fn dispatch(
        &self,
        task: ActivityTask,
    ) -> Result<ActivityDispatchOutcome, EngineError> {
        // Cache lookup, if applicable.
        if let (Some(memo), Some(key)) = (&self.memo, &task.cache_key) {
            if let Some(value) = memo
                .get(key)
                .await
                .map_err(|e| EngineError::Io(e.to_string()))?
            {
                metrics::counter!("gearwork_activity_dispatches_total", "name" => task.name.clone(), "tier" => "cache").increment(1);
                return Ok(ActivityDispatchOutcome::Immediate(value));
            }
        }

        // Inline subprocess tier: the workflow supplied the command itself.
        if task.kind == ActivityKind::Subprocess {
            metrics::counter!("gearwork_activity_dispatches_total", "name" => task.name.clone(), "tier" => "subprocess").increment(1);
            let started = std::time::Instant::now();
            let result = self.subprocess.execute(&task).await;
            return self.finish_immediate(&task, result, started).await;
        }

        // Builtins registered in code win over definitions: an embedder's Rust
        // function is the most specific binding a name can have.
        if self.builtins.contains(&task.name) {
            metrics::counter!("gearwork_activity_dispatches_total", "name" => task.name.clone(), "tier" => "builtin").increment(1);
            let started = std::time::Instant::now();
            let result = self.builtins.execute(&task).await;
            return self.finish_immediate(&task, result, started).await;
        }

        let Some(def) = self.registry.get(&task.name).cloned() else {
            // No definition anywhere: preserve the task on the error queue and
            // fail it. `unknown-activity` is intrinsically non-retryable — a
            // retry cannot conjure a definition.
            let error = ActivityError::new(
                "unknown-activity",
                format!("no activity defined as `{}`", task.name),
            );
            tracing::warn!(name = %task.name, "undefined activity; dead-lettering");
            metrics::counter!("gearwork_activity_dispatches_total", "name" => task.name.clone(), "tier" => "dead-letter").increment(1);
            self.dead_letter(&task, &error)?;
            return Ok(ActivityDispatchOutcome::ImmediateError(error));
        };

        // Definition defaults fill in what the call site left unspecified.
        let mut task = task;
        if task.timeout_seconds.is_none() {
            task.timeout_seconds = def.timeout_seconds;
        }
        if task.ttl_seconds.is_none() {
            task.ttl_seconds = def.ttl_seconds;
        }
        if task.lease_seconds.is_none() {
            task.lease_seconds = def.lease_seconds;
        }
        if task.schedule_timeout_seconds.is_none() {
            task.schedule_timeout_seconds = def.schedule_timeout_seconds;
        }

        let started = std::time::Instant::now();
        match &def.spec {
            // Declared as a builtin but absent from the code registry (checked
            // above): executing surfaces the config/code mismatch as a typed
            // `unknown-builtin` error.
            ActivitySpec::Builtin => {
                metrics::counter!("gearwork_activity_dispatches_total", "name" => task.name.clone(), "tier" => "builtin").increment(1);
                let result = self.builtins.execute(&task).await;
                self.finish_immediate(&task, result, started).await
            }
            ActivitySpec::Subprocess { cmd, args, env } => {
                metrics::counter!("gearwork_activity_dispatches_total", "name" => task.name.clone(), "tier" => "subprocess").increment(1);
                let result = self.subprocess.execute_defined(cmd, args, env, &task).await;
                self.finish_immediate(&task, result, started).await
            }
            ActivitySpec::Http {
                method,
                url,
                headers,
            } => {
                metrics::counter!("gearwork_activity_dispatches_total", "name" => task.name.clone(), "tier" => "http").increment(1);
                let result = self.http.execute(method, url, headers, &task).await;
                self.finish_immediate(&task, result, started).await
            }
            ActivitySpec::Queue { queue } => {
                metrics::counter!("gearwork_activity_dispatches_total", "name" => task.name.clone(), "tier" => "queue").increment(1);
                let payload = serde_json::to_vec(&task)?;
                let enqueued_at_nanos = self.enqueue(queue, &task, &payload)?;
                Ok(ActivityDispatchOutcome::Enqueued {
                    schedule_timeout_seconds: task.schedule_timeout_seconds,
                    enqueued_at_nanos,
                })
            }
        }
    }

    /// Wraps a synchronous executor result, caching a success and recording
    /// the outcome counters and latency histogram.
    async fn finish_immediate(
        &self,
        task: &ActivityTask,
        result: Result<serde_json::Value, ActivityError>,
        started: std::time::Instant,
    ) -> Result<ActivityDispatchOutcome, EngineError> {
        metrics::histogram!("gearwork_activity_duration_seconds", "name" => task.name.clone())
            .record(started.elapsed().as_secs_f64());
        Ok(match result {
            Ok(value) => {
                metrics::counter!("gearwork_activity_completions_total", "name" => task.name.clone()).increment(1);
                self.cache_result(task, &value).await?;
                ActivityDispatchOutcome::Immediate(value)
            }
            Err(err) => {
                metrics::counter!("gearwork_activity_failures_total", "name" => task.name.clone(), "error_type" => err.error_type.clone()).increment(1);
                ActivityDispatchOutcome::ImmediateError(err)
            }
        })
    }

    /// Appends a task to a queue with a current-time FIFO key. Returns the
    /// enqueue timestamp baked into the key.
    fn enqueue(
        &self,
        queue: &str,
        task: &ActivityTask,
        payload: &[u8],
    ) -> Result<u128, EngineError> {
        let ts_nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        self.store.enqueue_task(
            QueuedTask {
                queue_name: queue,
                activity_id: task.activity_id,
                execution_id: task.execution_id,
                payload,
            },
            ts_nanos,
        )?;
        Ok(ts_nanos)
    }

    /// Preserves a task the engine had to kill on the [`ERROR_QUEUE`], wrapped
    /// with the error that put it there. Used for undispatchable tasks here
    /// and by the runtime when a leased task exhausts its retries after its
    /// workers were lost.
    pub fn dead_letter(&self, task: &ActivityTask, error: &ActivityError) -> Result<(), EngineError> {
        let payload = serde_json::to_vec(&serde_json::json!({
            "error": {
                "type": error.error_type,
                "message": error.message,
            },
            "task": task,
        }))?;
        self.enqueue(ERROR_QUEUE, task, &payload)?;
        Ok(())
    }

    /// Writes a result to the cache and its Fjall index, if the task is
    /// cacheable and memoization is enabled. Used both for synchronous results
    /// here and (via [`Self::cache_completed`]) for results that arrive later.
    async fn cache_result(
        &self,
        task: &ActivityTask,
        value: &serde_json::Value,
    ) -> Result<(), EngineError> {
        let (Some(memo), Some(key)) = (&self.memo, &task.cache_key) else {
            return Ok(());
        };
        let ttl = task.ttl_seconds.map(Duration::from_secs);
        memo.set(key, value, ttl)
            .await
            .map_err(|e| EngineError::Io(e.to_string()))?;
        // Mirror a lightweight record into the Fjall index for visibility.
        let expires_at = chrono::Utc::now()
            + chrono::Duration::seconds(task.ttl_seconds.unwrap_or(3600) as i64);
        self.store.put_memo_index(
            key,
            &MemoIndexEntry {
                expires_at,
                activity_name: task.name.clone(),
            },
        )?;
        Ok(())
    }

    /// Caches a result that arrived asynchronously (from a polling worker). The
    /// runtime calls this when an `ActivityCompleted` event lands for a task
    /// that had a cache key.
    pub async fn cache_completed(
        &self,
        task: &ActivityTask,
        value: &serde_json::Value,
    ) -> Result<(), EngineError> {
        self.cache_result(task, value).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gearwork_storage::ExecutionId;
    use uuid::Uuid;

    fn temp_store() -> (tempfile::TempDir, Arc<Store>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(Store::open(dir.path()).expect("open"));
        (dir, store)
    }

    fn task(kind: ActivityKind, name: &str, args: serde_json::Value) -> ActivityTask {
        ActivityTask {
            activity_id: Uuid::new_v4(),
            execution_id: ExecutionId::new(),
            kind,
            name: name.to_string(),
            args,
            cache_key: None,
            ttl_seconds: None,
            retry_policy: None,
            timeout_seconds: None,
            lease_seconds: None,
            schedule_timeout_seconds: None,
            attempt: 0,
        }
    }

    #[tokio::test]
    async fn builtin_runs_immediately() {
        let (_dir, store) = temp_store();
        let mut d = ActivityDispatcher::new(store);
        d.register_builtin("ping", |_| Ok(serde_json::json!("pong")));
        let out = d
            .dispatch(task(ActivityKind::Activity, "ping", serde_json::json!({})))
            .await
            .expect("dispatch");
        match out {
            ActivityDispatchOutcome::Immediate(v) => assert_eq!(v, serde_json::json!("pong")),
            other => panic!("expected Immediate, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn unknown_activity_errors_and_dead_letters() {
        let (_dir, store) = temp_store();
        let d = ActivityDispatcher::new(store.clone());
        let t = task(ActivityKind::Activity, "NoSuchThing", serde_json::json!({}));
        let aid = t.activity_id;
        let out = d.dispatch(t).await.expect("dispatch");
        match out {
            ActivityDispatchOutcome::ImmediateError(err) => {
                assert_eq!(err.error_type, "unknown-activity");
                assert!(err.message.contains("NoSuchThing"));
            }
            other => panic!("expected ImmediateError, got {other:?}"),
        }
        // The task is preserved on the error queue, wrapped with the error.
        let deq = store.dequeue_task(ERROR_QUEUE).expect("deq").expect("some");
        let record: serde_json::Value = serde_json::from_slice(&deq.payload).expect("parse");
        assert_eq!(record["error"]["type"], "unknown-activity");
        assert_eq!(record["task"]["activity_id"], aid.to_string());
        // And nothing landed on any worker queue.
        assert!(store.dequeue_task("default").expect("deq").is_none());
    }

    #[tokio::test]
    async fn queue_definition_routes_to_its_named_queue() {
        use crate::definition::{ActivityDefinition, ActivityRegistry, ActivitySpec};

        let (_dir, store) = temp_store();
        let mut registry = ActivityRegistry::new();
        registry
            .insert(
                "send-email",
                ActivityDefinition {
                    spec: ActivitySpec::Queue {
                        queue: "email".into(),
                    },
                    timeout_seconds: None,
                    ttl_seconds: None,
                    lease_seconds: None,
                    schedule_timeout_seconds: None,
                    retry_policy: None,
                },
            )
            .expect("insert");
        let d = ActivityDispatcher::new(store.clone()).with_registry(registry);

        let t = task(
            ActivityKind::Activity,
            "send-email",
            serde_json::json!({"to": "ada@example.com"}),
        );
        let aid = t.activity_id;
        let out = d.dispatch(t).await.expect("dispatch");
        assert!(matches!(out, ActivityDispatchOutcome::Enqueued { .. }));
        let deq = store.dequeue_task("email").expect("deq").expect("some");
        let parsed: ActivityTask = serde_json::from_slice(&deq.payload).expect("parse");
        assert_eq!(parsed.activity_id, aid);
    }

    #[tokio::test]
    async fn subprocess_definition_pipes_args_and_applies_default_timeout() {
        use crate::definition::{ActivityDefinition, ActivityRegistry, ActivitySpec};

        let (_dir, store) = temp_store();
        let mut registry = ActivityRegistry::new();
        registry
            .insert(
                "passthrough",
                ActivityDefinition {
                    spec: ActivitySpec::Subprocess {
                        cmd: "cat".into(),
                        args: vec![],
                        env: Default::default(),
                    },
                    timeout_seconds: Some(10),
                    ttl_seconds: None,
                    lease_seconds: None,
                    schedule_timeout_seconds: None,
                    retry_policy: None,
                },
            )
            .expect("insert");
        let d = ActivityDispatcher::new(store).with_registry(registry);

        let t = task(
            ActivityKind::Activity,
            "passthrough",
            serde_json::json!({"n": 1}),
        );
        let out = d.dispatch(t).await.expect("dispatch");
        match out {
            ActivityDispatchOutcome::Immediate(v) => assert_eq!(v, serde_json::json!({"n": 1})),
            other => panic!("expected Immediate, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn cache_hit_skips_the_executor() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc as StdArc;

        let (_dir, store) = temp_store();
        let memo = crate::memo::MemoStore::from_config(&crate::memo::CacheConfig::default())
            .expect("memo");
        let mut d = ActivityDispatcher::new(store).with_memo(memo);

        let calls = StdArc::new(AtomicUsize::new(0));
        let calls_inner = calls.clone();
        d.register_builtin("expensive", move |_| {
            calls_inner.fetch_add(1, Ordering::SeqCst);
            Ok(serde_json::json!("result"))
        });

        let mut t = task(ActivityKind::Activity, "expensive", serde_json::json!({}));
        t.cache_key = Some("the-key".into());

        // First call runs the builtin and caches the result.
        let out = d.dispatch(t.clone()).await.expect("dispatch 1");
        assert!(matches!(out, ActivityDispatchOutcome::Immediate(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Second call hits the cache; the builtin is not invoked again.
        let mut t2 = task(ActivityKind::Activity, "expensive", serde_json::json!({}));
        t2.cache_key = Some("the-key".into());
        let out = d.dispatch(t2).await.expect("dispatch 2");
        match out {
            ActivityDispatchOutcome::Immediate(v) => assert_eq!(v, serde_json::json!("result")),
            other => panic!("expected Immediate, got {other:?}"),
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1, "executor must not re-run on a cache hit");
    }

    #[tokio::test]
    async fn subprocess_runs_immediately() {
        let (_dir, store) = temp_store();
        let d = ActivityDispatcher::new(store);
        let t = task(
            ActivityKind::Subprocess,
            "sh",
            serde_json::json!({"cmd": "sh", "args": ["-c", "echo '{\"done\":1}'"]}),
        );
        let out = d.dispatch(t).await.expect("dispatch");
        match out {
            ActivityDispatchOutcome::Immediate(v) => assert_eq!(v, serde_json::json!({"done": 1})),
            other => panic!("expected Immediate, got {other:?}"),
        }
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
