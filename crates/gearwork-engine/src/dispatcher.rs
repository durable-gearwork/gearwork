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

use twox_hash::xxhash3_64::Hasher as XxHash3_64;

use crate::activity::{ActivityError, ActivityKind, ActivityTask};
use crate::definition::{ActivityRegistry, ActivitySpec};
use crate::error::EngineError;
use crate::executor::{ActivityExecutor, BuiltinExecutor};
use crate::http::HttpExecutor;
use crate::memo::MemoStore;
use crate::rate_limit::{ConcurrencyLimiter, RateLimiter};
use crate::subprocess::{ActivityLogger, SubprocessExecutor};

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
    /// The activity's rate-limit bucket was exhausted. The runtime should
    /// re-dispatch after `retry_after` has elapsed.
    RateLimited {
        /// How long to wait before retrying.
        retry_after: std::time::Duration,
    },
    /// All concurrency slots for this activity are occupied. The runtime should
    /// re-dispatch after `retry_after` has elapsed.
    ConcurrencyLimited {
        /// How long to wait before retrying.
        retry_after: std::time::Duration,
    },
}

/// Produces a stable, content-derived cache key for an activity invocation.
///
/// The key is `format!("{:016x}", XXH3_64(canonical))` where `canonical` is
/// `"<name>\0<sorted_json_args>"`. Map keys are sorted recursively so
/// `{"b":1,"a":2}` and `{"a":2,"b":1}` hash identically. The `\0` separator
/// prevents a name that ends with a JSON prefix from colliding with a
/// differently-named activity whose args produce the same suffix.
pub fn derive_cache_key(name: &str, args: &serde_json::Value) -> String {
    let canonical_args = canonical_json(args);
    let mut input = String::with_capacity(name.len() + 1 + canonical_args.len());
    input.push_str(name);
    input.push('\0');
    input.push_str(&canonical_args);
    let hash = XxHash3_64::oneshot(input.as_bytes());
    format!("{hash:016x}")
}

/// Serializes a JSON value to a compact, deterministic string with map keys
/// sorted at every level.
fn canonical_json(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Object(map) => {
            let mut pairs: Vec<_> = map.iter().collect();
            pairs.sort_by_key(|(k, _)| k.as_str());
            let inner: Vec<String> = pairs
                .into_iter()
                .map(|(k, v)| {
                    format!(
                        "{}:{}",
                        serde_json::Value::String(k.clone()),
                        canonical_json(v)
                    )
                })
                .collect();
            format!("{{{}}}", inner.join(","))
        }
        serde_json::Value::Array(arr) => {
            let inner: Vec<String> = arr.iter().map(canonical_json).collect();
            format!("[{}]", inner.join(","))
        }
        other => other.to_string(),
    }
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
    rate_limiter: Option<RateLimiter>,
    concurrency_limiter: Option<ConcurrencyLimiter>,
}

impl ActivityDispatcher {
    /// Builds a dispatcher over a store, with an empty builtin registry, an
    /// empty activity registry, and no memoization.
    pub fn new(store: Arc<Store>) -> Self {
        Self {
            builtins: BuiltinExecutor::new(),
            subprocess: Arc::new(SubprocessExecutor::new()),
            http: Arc::new(HttpExecutor::new()),
            registry: ActivityRegistry::new(),
            store,
            memo: None,
            rate_limiter: None,
            concurrency_limiter: None,
        }
    }

    /// Attaches an activity logger so subprocess output is streamed to the API.
    pub fn with_activity_logger(mut self, logger: ActivityLogger) -> Self {
        self.subprocess = Arc::new(SubprocessExecutor::new().with_logger(logger));
        self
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

    /// Attaches a rate limiter. When set, any activity whose definition (or
    /// call site) names a rate-limit key will be checked before dispatch.
    pub fn with_rate_limiter(mut self, limiter: RateLimiter) -> Self {
        self.rate_limiter = Some(limiter);
        self
    }

    /// Attaches a concurrency limiter. When set, any synchronous-tier activity
    /// whose definition (or call site) names a concurrency key will be checked
    /// before dispatch.
    pub fn with_concurrency_limiter(mut self, limiter: ConcurrencyLimiter) -> Self {
        self.concurrency_limiter = Some(limiter);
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

    /// The concurrency limiter, if one is attached. The runtime acquires its
    /// permits before spawning a dispatch.
    pub fn concurrency_limiter(&self) -> Option<&ConcurrencyLimiter> {
        self.concurrency_limiter.as_ref()
    }

    /// The concurrency-limiter keys a task should acquire before dispatch.
    ///
    /// Acquire-both: the per-activity bucket (the activity name, when its
    /// definition declares a `concurrency_limit`) *and* the shared bucket named
    /// by a call-site `:concurrency-key`, when present. Either or both may be
    /// absent. Unregistered keys are skipped at acquire time, so a key listed
    /// here that was never registered is simply never limited.
    ///
    /// Returns an empty vec for inline tiers (`Subprocess`/builtins handled
    /// before a definition is consulted) and for tasks whose definition has no
    /// concurrency limit and no call-site key.
    pub fn concurrency_keys(&self, task: &ActivityTask) -> Vec<String> {
        let mut keys = Vec::new();
        // Per-activity bucket: only when the definition opts in via
        // `concurrency_limit`. Inline subprocess/builtin tasks have no
        // definition and contribute nothing here.
        if let Some(def) = self.registry.get(&task.name) {
            if def.concurrency_limit.is_some() {
                keys.push(task.name.clone());
            }
        }
        // Shared cross-activity bucket from the call site.
        if let Some(key) = &task.concurrency_key {
            if !key.is_empty() {
                keys.push(key.clone());
            }
        }
        keys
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
        // No definition exists here, so no concurrency limit applies.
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

        // Auto-cache: if the definition has auto_cache set and the call site
        // did not supply an explicit :cache-key, derive one from XXH3 of the
        // activity name + canonical args. Also propagate the TTL if none was
        // set at the call site.
        if task.cache_key.is_none() {
            if let Some(ac) = &def.auto_cache {
                task.cache_key = Some(derive_cache_key(&task.name, &task.args));
                if task.ttl_seconds.is_none() {
                    task.ttl_seconds = Some(ac.ttl_seconds);
                }
            }
        }

        // Rate-limit check: if the definition declares a limit (or the call
        // site supplied a :rate-key), attempt to acquire a token. On a miss
        // return RateLimited so the runtime can re-dispatch after the window
        // resets without recording a failure in the workflow's history.
        if let Some(limiter) = &self.rate_limiter {
            // Call-site key takes priority; fall back to the activity name
            // when the definition has a rate_limit configured.
            let effective_key = task
                .rate_key
                .as_deref()
                .or_else(|| def.rate_limit.as_ref().map(|_| task.name.as_str()));
            if let Some(key) = effective_key {
                if let Some(retry_after) = limiter.try_acquire(key) {
                    metrics::counter!(
                        "gearwork_activity_rate_limited_total",
                        "name" => task.name.clone()
                    )
                    .increment(1);
                    tracing::debug!(
                        name = %task.name, key, ?retry_after,
                        "activity rate-limited; deferring dispatch"
                    );
                    return Ok(ActivityDispatchOutcome::RateLimited { retry_after });
                }
            }
        }

        // Concurrency limiting is no longer enforced here: the runtime acquires
        // the permits (await, acquire-both) before it spawns the dispatch, and
        // holds them for the dispatch's lifetime. See
        // `ActivityDispatcher::concurrency_keys` and the runtime's spawn path.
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
                let result = self
                    .subprocess
                    .execute_defined(cmd, args, env, &task, def.log_stdout, def.log_stderr)
                    .await;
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
    pub fn dead_letter(
        &self,
        task: &ActivityTask,
        error: &ActivityError,
    ) -> Result<(), EngineError> {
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
        let expires_at =
            chrono::Utc::now() + chrono::Duration::seconds(task.ttl_seconds.unwrap_or(3600) as i64);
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
            parent_id: None,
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
            rate_key: None,
            concurrency_key: None,
        }
    }

    #[tokio::test]
    async fn builtin_runs_immediately() {
        let (_dir, store) = temp_store();
        let mut d = ActivityDispatcher::new(store);
        d.register_builtin("ping", |_| Ok(serde_json::json!("pong")));
        let out = d
            .dispatch(task(
                ActivityKind::Activity,
                "ping",
                serde_json::json!({"args": {}}),
            ))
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
        let t = task(
            ActivityKind::Activity,
            "NoSuchThing",
            serde_json::json!({"args": {}}),
        );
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
                    rate_limit: None,
                    concurrency_limit: None,
                    auto_cache: None,
                    log_stdout: false,
                    log_stderr: true,
                },
            )
            .expect("insert");
        let d = ActivityDispatcher::new(store.clone()).with_registry(registry);

        let t = task(
            ActivityKind::Activity,
            "send-email",
            serde_json::json!({"args": {"to": "ada@example.com"}}),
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
                    rate_limit: None,
                    concurrency_limit: None,
                    auto_cache: None,
                    log_stdout: false,
                    log_stderr: true,
                },
            )
            .expect("insert");
        let d = ActivityDispatcher::new(store).with_registry(registry);

        let t = task(
            ActivityKind::Activity,
            "passthrough",
            serde_json::json!({"args": {"n": 1}}),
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

        let mut t = task(
            ActivityKind::Activity,
            "expensive",
            serde_json::json!({"args": {}}),
        );
        t.cache_key = Some("the-key".into());

        // First call runs the builtin and caches the result.
        let out = d.dispatch(t.clone()).await.expect("dispatch 1");
        assert!(matches!(out, ActivityDispatchOutcome::Immediate(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Second call hits the cache; the builtin is not invoked again.
        let mut t2 = task(
            ActivityKind::Activity,
            "expensive",
            serde_json::json!({"args": {}}),
        );
        t2.cache_key = Some("the-key".into());
        let out = d.dispatch(t2).await.expect("dispatch 2");
        match out {
            ActivityDispatchOutcome::Immediate(v) => assert_eq!(v, serde_json::json!("result")),
            other => panic!("expected Immediate, got {other:?}"),
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "executor must not re-run on a cache hit"
        );
    }

    #[test]
    fn derive_cache_key_is_stable_and_order_independent() {
        // Same args, different key order → same key.
        let k1 = derive_cache_key("fetch-user", &serde_json::json!({"b": 2, "a": 1}));
        let k2 = derive_cache_key("fetch-user", &serde_json::json!({"a": 1, "b": 2}));
        assert_eq!(k1, k2, "map key order must not affect the cache key");

        // Different name → different key.
        let k3 = derive_cache_key("other-activity", &serde_json::json!({"a": 1, "b": 2}));
        assert_ne!(k1, k3, "different names must produce different keys");

        // Different args → different key.
        let k4 = derive_cache_key("fetch-user", &serde_json::json!({"a": 99, "b": 2}));
        assert_ne!(k1, k4, "different args must produce different keys");

        // Nested maps also sort keys.
        let k5 = derive_cache_key("x", &serde_json::json!({"outer": {"z": 1, "a": 2}}));
        let k6 = derive_cache_key("x", &serde_json::json!({"outer": {"a": 2, "z": 1}}));
        assert_eq!(k5, k6, "nested map key order must not affect the cache key");

        // Output is 16 hex chars.
        assert_eq!(k1.len(), 16);
        assert!(k1.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[tokio::test]
    async fn auto_cache_key_is_derived_when_no_explicit_key() {
        use crate::definition::{
            ActivityDefinition, ActivityRegistry, ActivitySpec, AutoCacheConfig,
        };

        let (_dir, store) = temp_store();
        let mut registry = ActivityRegistry::new();
        registry
            .insert(
                "greet",
                ActivityDefinition {
                    spec: ActivitySpec::Subprocess {
                        cmd: "cat".into(),
                        args: vec![],
                        env: Default::default(),
                    },
                    timeout_seconds: None,
                    ttl_seconds: None,
                    lease_seconds: None,
                    schedule_timeout_seconds: None,
                    retry_policy: None,
                    auto_cache: Some(AutoCacheConfig { ttl_seconds: 300 }),
                    rate_limit: None,
                    concurrency_limit: None,
                    log_stdout: false,
                    log_stderr: true,
                },
            )
            .expect("insert");

        let memo = crate::memo::MemoStore::from_config(&crate::memo::CacheConfig::default())
            .expect("memo");
        let d = ActivityDispatcher::new(store)
            .with_registry(registry)
            .with_memo(memo);

        let task_args = serde_json::json!({"args": {"name": "ada"}});
        let expected_key = derive_cache_key("greet", &task_args);

        let mut t = task(ActivityKind::Activity, "greet", task_args);
        // No explicit cache key.
        assert!(t.cache_key.is_none());

        let out = d.dispatch(t.clone()).await.expect("dispatch");
        match out {
            ActivityDispatchOutcome::Immediate(_) => {}
            other => panic!("expected Immediate, got {other:?}"),
        }

        // A second dispatch with same args hits the cache.
        t.activity_id = Uuid::new_v4();
        let out2 = d.dispatch(t).await.expect("dispatch 2");
        match out2 {
            ActivityDispatchOutcome::Immediate(v) => {
                // The value came from cache — result is the inner args echo from `cat`.
                assert_eq!(v, serde_json::json!({"name": "ada"}));
            }
            other => panic!("expected Immediate from cache, got {other:?}"),
        }

        // The key stored in the cache matches what derive_cache_key produces.
        let cached = d
            .memo
            .as_ref()
            .unwrap()
            .get(&expected_key)
            .await
            .expect("get");
        assert!(
            cached.is_some(),
            "auto-derived key must be populated in the cache"
        );
    }

    #[tokio::test]
    async fn explicit_cache_key_overrides_auto_cache() {
        use crate::definition::{
            ActivityDefinition, ActivityRegistry, ActivitySpec, AutoCacheConfig,
        };

        let (_dir, store) = temp_store();
        let mut registry = ActivityRegistry::new();
        registry
            .insert(
                "greet",
                ActivityDefinition {
                    spec: ActivitySpec::Subprocess {
                        cmd: "cat".into(),
                        args: vec![],
                        env: Default::default(),
                    },
                    timeout_seconds: None,
                    ttl_seconds: None,
                    lease_seconds: None,
                    schedule_timeout_seconds: None,
                    retry_policy: None,
                    auto_cache: Some(AutoCacheConfig { ttl_seconds: 300 }),
                    rate_limit: None,
                    concurrency_limit: None,
                    log_stdout: false,
                    log_stderr: true,
                },
            )
            .expect("insert");

        let memo = crate::memo::MemoStore::from_config(&crate::memo::CacheConfig::default())
            .expect("memo");
        let d = ActivityDispatcher::new(store)
            .with_registry(registry)
            .with_memo(memo);

        // Supply an explicit key; auto_cache must not overwrite it.
        let task_args = serde_json::json!({"args": {"name": "ada"}});
        let mut t = task(ActivityKind::Activity, "greet", task_args.clone());
        t.cache_key = Some("my-explicit-key".into());

        let _ = d.dispatch(t).await.expect("dispatch");

        // The explicit key has a cached value; the auto-derived key does not.
        let explicit = d
            .memo
            .as_ref()
            .unwrap()
            .get("my-explicit-key")
            .await
            .expect("get");
        assert!(explicit.is_some(), "explicit key must be cached");

        let auto_key = derive_cache_key("greet", &task_args);
        let auto = d.memo.as_ref().unwrap().get(&auto_key).await.expect("get");
        assert!(
            auto.is_none(),
            "auto-cache key must not be populated when explicit key was supplied"
        );
    }

    #[tokio::test]
    async fn subprocess_runs_immediately() {
        let (_dir, store) = temp_store();
        let d = ActivityDispatcher::new(store);
        let t = task(
            ActivityKind::Subprocess,
            "sh",
            serde_json::json!({"args": {"cmd": "sh", "args": ["-c", "echo '{\"done\":1}'"]}}),
        );
        let out = d.dispatch(t).await.expect("dispatch");
        match out {
            ActivityDispatchOutcome::Immediate(v) => assert_eq!(v, serde_json::json!({"done": 1})),
            other => panic!("expected Immediate, got {other:?}"),
        }
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
