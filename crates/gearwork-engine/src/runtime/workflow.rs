use chrono::Utc;

use gearwork_storage::{ExecutionId, ExecutionState, ExecutionStatus, WorkflowEvent};

use crate::error::EngineError;
use crate::events::EngineEvent;

use super::WorkflowRuntime;

impl WorkflowRuntime {
    /// Submits a new workflow with no deadline. See
    /// [`start_workflow_with_deadline`](Self::start_workflow_with_deadline).
    pub async fn start_workflow(
        &self,
        workflow_id: String,
        source: String,
    ) -> Result<ExecutionId, EngineError> {
        self.start_workflow_with_deadline(workflow_id, source, None)
            .await
    }

    /// Submits a new workflow and returns its execution id.
    ///
    /// Persists the initial state and the `WorkflowStarted` event, then notifies
    /// the loop to perform the first residualization. The side-effectful
    /// advancement happens in the loop, keeping submission fast and durable.
    ///
    /// With `deadline_seconds` set, the run is bounded end-to-end: a deadline
    /// timer is armed now, recorded on the execution state (so a restart
    /// re-arms it), and a run still in flight when it fires is failed with a
    /// `deadline-exceeded` error.
    pub async fn start_workflow_with_deadline(
        &self,
        workflow_id: String,
        source: String,
        deadline_seconds: Option<f64>,
    ) -> Result<ExecutionId, EngineError> {
        // Validate the source parses before accepting it.
        trongoscript_parser::parse_module(&source)
            .map_err(|e| EngineError::Parse(e.to_string()))?;
        if let Some(secs) = deadline_seconds {
            if !(secs > 0.0 && secs.is_finite()) {
                return Err(EngineError::Parse(format!(
                    "deadline_seconds must be a positive number, got {secs}"
                )));
            }
        }

        let execution_id = ExecutionId::new();
        let now = Utc::now();
        let mut state = ExecutionState::new(execution_id, workflow_id.clone(), now);
        let deadline_at = deadline_seconds
            .map(|secs| now + chrono::Duration::milliseconds((secs * 1000.0).round() as i64));
        state.deadline_at = deadline_at;
        self.store.put_execution(&state)?;
        self.store.append_event(
            &execution_id,
            &WorkflowEvent::WorkflowStarted {
                workflow_id,
                source,
            },
        )?;

        if let Some(deadline_at) = deadline_at {
            self.arm_deadline_timer(execution_id, deadline_at).await;
        }

        self.engine_tx
            .send(EngineEvent::WorkflowStarted { execution_id })
            .await
            .map_err(|_| EngineError::Io("engine loop is not running".into()))?;
        Ok(execution_id)
    }

    /// Registers every `(defworkflow ...)` in `source`, persisting each by name.
    ///
    /// Returns the names registered. A definition with the same name as an
    /// existing one overwrites it (the latest deployment wins).
    pub fn register_workflows(&self, source: &str) -> Result<Vec<String>, EngineError> {
        let defs = crate::workflow_def::extract_definitions(source)?;
        let mut names = Vec::with_capacity(defs.len());
        for def in defs {
            let bytes = serde_json::to_vec(&def)?;
            self.store.put_workflow_def(&def.name, &bytes)?;
            names.push(def.name);
        }
        Ok(names)
    }

    /// Starts a run of a previously-registered workflow, binding `args` to its
    /// parameters.
    ///
    /// Looks up the definition by name, binds each parameter to its argument
    /// value (missing args bind to `nil`), and starts the resulting source as a
    /// run. Returns [`EngineError::Parse`] if the name is not registered.
    ///
    /// The run's deadline is `deadline_override` when given, otherwise the
    /// definition's `:deadline-seconds`, otherwise none.
    pub async fn start_named(
        &self,
        name: &str,
        args: serde_json::Value,
        deadline_override: Option<f64>,
    ) -> Result<ExecutionId, EngineError> {
        let bytes = self
            .store
            .get_workflow_def(name)?
            .ok_or_else(|| EngineError::Parse(format!("no workflow registered as `{name}`")))?;
        let def: crate::workflow_def::WorkflowDef = serde_json::from_slice(&bytes)?;
        let source = crate::workflow_def::bind_args(&def, &args)?;
        let deadline = deadline_override.or(def.deadline_seconds);
        self.start_workflow_with_deadline(name.to_string(), source, deadline)
            .await
    }

    /// Cancels an execution: appends the `WorkflowCancelled` event and moves
    /// the status to `Cancelled`. Idempotent — cancelling a finished or
    /// already-cancelled execution does nothing.
    ///
    /// Cleanup is lazy by design. Pending wheel timers fire and find a
    /// terminal execution; queued tasks are dropped at the next poll; leased
    /// tasks are cleared when their lease lapses, and the worker holding one
    /// learns from its heartbeat (`{"cancelled": true}`) or from the 409 on
    /// its eventual `complete`/`fail`.
    pub async fn cancel_execution(
        &self,
        execution_id: ExecutionId,
        reason: Option<String>,
    ) -> Result<(), EngineError> {
        let Some(mut state) = self.store.get_execution(&execution_id)? else {
            return Ok(());
        };
        if matches!(
            state.status,
            ExecutionStatus::Completed | ExecutionStatus::Failed | ExecutionStatus::Cancelled
        ) {
            return Ok(());
        }
        tracing::info!(%execution_id, ?reason, "cancelling execution");
        // The durable record precedes the status flip, mirroring every other
        // decision the engine makes.
        self.store.append_event(
            &execution_id,
            &WorkflowEvent::WorkflowCancelled { reason },
        )?;
        state.status = ExecutionStatus::Cancelled;
        self.store.put_execution(&state)?;
        // A cancelled execution will never advance again; drop its in-memory
        // history digest so the cache does not retain it forever.
        self.history_digests.lock().await.remove(&execution_id);
        Ok(())
    }

    /// Starts N executions of `workflow_name`, one per item in `items`, all
    /// tagged with `batch_id`. Returns all execution ids.
    pub async fn start_batch(
        &self,
        batch_id: String,
        workflow_name: String,
        items: Vec<serde_json::Value>,
        deadline_override: Option<f64>,
    ) -> Result<Vec<ExecutionId>, EngineError> {
        let bytes = self
            .store
            .get_workflow_def(&workflow_name)?
            .ok_or_else(|| {
                EngineError::Parse(format!("no workflow registered as `{workflow_name}`"))
            })?;
        let def: crate::workflow_def::WorkflowDef = serde_json::from_slice(&bytes)?;
        let deadline = deadline_override.or(def.deadline_seconds);

        let mut ids = Vec::with_capacity(items.len());
        for args in items {
            let source = crate::workflow_def::bind_args(&def, &args)?;
            let execution_id = ExecutionId::new();
            let now = Utc::now();
            let mut state = ExecutionState::new(execution_id, workflow_name.clone(), now);
            state.batch_id = Some(batch_id.clone());
            let deadline_at = deadline
                .map(|secs| now + chrono::Duration::milliseconds((secs * 1000.0).round() as i64));
            state.deadline_at = deadline_at;
            self.store.put_execution(&state)?;
            self.store.append_event(
                &execution_id,
                &WorkflowEvent::WorkflowStarted {
                    workflow_id: workflow_name.clone(),
                    source,
                },
            )?;
            if let Some(deadline_at) = deadline_at {
                self.arm_deadline_timer(execution_id, deadline_at).await;
            }
            self.engine_tx
                .send(EngineEvent::WorkflowStarted { execution_id })
                .await
                .map_err(|_| EngineError::Io("engine loop is not running".into()))?;
            ids.push(execution_id);
        }
        Ok(ids)
    }
}
