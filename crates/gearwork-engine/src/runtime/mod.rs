//! The workflow runtime: the loop that turns building blocks into a running
//! engine.
//!
//! Phases 1–7 produced parts; the runtime is the motor. It owns the store, the
//! activity dispatcher, the cache, and the timer wheel, and it drives the cycle:
//! advance an execution, dispatch what it suspended on, feed results back, repeat
//! until the workflow completes. New work arrives two ways — an
//! [`EngineEvent`] on the channel (a worker result, a new workflow) and a timer
//! firing — and both funnel into the same `advance` path.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;

use tokio::sync::mpsc::{Receiver, Sender};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use trongoscript::eval::EvalConfig;
use uuid::Uuid;

use gearwork_storage::{ExecutionId, ExecutionStatus, Store};

use crate::dispatcher::ActivityDispatcher;
use crate::engine::HistoryDigest;
use crate::error::EngineError;
use crate::events::EngineEvent;
use crate::timer::TimerWheel;

mod advance;
mod cron;
mod timer;
mod workflow;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod pmap_tests;

#[cfg(test)]
mod pmap_subprocess_tests;

#[cfg(test)]
mod concurrency_tests;

/// How often the runtime ticks the timer wheel.
pub(crate) const TICK_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);

/// A factory for fresh evaluator configs (sandbox + host builtins), which are
/// host configuration and not persisted with a workflow.
pub type ConfigFactory = Arc<dyn Fn() -> EvalConfig + Send + Sync>;

/// Maps a child execution id to the parent execution and the `run-workflow`
/// form's activity id that is waiting for it. Entries are added when a child
/// is started and removed when the child completes.
pub(crate) type ChildMap = Arc<Mutex<HashMap<ExecutionId, (ExecutionId, Uuid)>>>;

/// Owns every subsystem and drives the execution loop.
#[derive(Clone)]
pub struct WorkflowRuntime {
    pub(crate) store: Arc<Store>,
    pub(crate) dispatcher: Arc<ActivityDispatcher>,
    pub(crate) timer_wheel: Arc<Mutex<TimerWheel>>,
    pub(crate) config_factory: ConfigFactory,
    pub(crate) engine_tx: Sender<EngineEvent>,
    /// The highest retry attempt already scheduled per activity, so re-advancing
    /// while a retry is pending does not schedule duplicate timers.
    pub(crate) scheduled_retries: Arc<Mutex<HashMap<Uuid, u32>>>,
    /// Maps child execution ids to their waiting parent + activity id.
    pub(crate) child_map: ChildMap,
    /// Per-execution incremental history fold, reused across advances so a turn
    /// scans only events appended since the last one. Dropped when an execution
    /// reaches a terminal state. Without this the residual fold would rescan the
    /// whole event log every turn — O(n²) over a long synchronous run.
    pub(crate) history_digests: Arc<Mutex<HashMap<ExecutionId, HistoryDigest>>>,
    /// Optional "last activity" clock (unix millis). When set, the run loop
    /// stamps it every time it does real work — handling an engine event or
    /// firing at least one timer. The host reads it to implement idle
    /// shutdown; the engine itself never reads it.
    pub(crate) activity_clock: Option<Arc<std::sync::atomic::AtomicI64>>,
}

impl WorkflowRuntime {
    /// Builds a runtime from its subsystems.
    ///
    /// `engine_tx` is the sender half of the same channel the loop drains; the
    /// runtime uses it to re-enqueue an execution that has more synchronous work
    /// to do without recursing.
    pub fn new(
        store: Arc<Store>,
        dispatcher: Arc<ActivityDispatcher>,
        timer_wheel: Arc<Mutex<TimerWheel>>,
        config_factory: ConfigFactory,
        engine_tx: Sender<EngineEvent>,
    ) -> Self {
        Self {
            store,
            dispatcher,
            timer_wheel,
            config_factory,
            engine_tx,
            scheduled_retries: Arc::new(Mutex::new(HashMap::new())),
            child_map: Arc::new(Mutex::new(HashMap::new())),
            history_digests: Arc::new(Mutex::new(HashMap::new())),
            activity_clock: None,
        }
    }

    /// Attaches an activity clock the run loop will stamp (with unix-millis)
    /// whenever it handles an event or fires a timer. Used by the host to
    /// detect idleness; leave unset to disable the bookkeeping entirely.
    pub fn with_activity_clock(mut self, clock: Arc<std::sync::atomic::AtomicI64>) -> Self {
        self.activity_clock = Some(clock);
        self
    }

    /// The store handle, for callers that need to read state (e.g. the HTTP
    /// status endpoint).
    pub fn store(&self) -> &Arc<Store> {
        &self.store
    }

    /// The number of timers currently scheduled on the wheel. Exposed for the
    /// metrics endpoint.
    pub async fn timer_count(&self) -> usize {
        self.timer_wheel.lock().await.len()
    }

    /// Whether an execution has reached a state no event should advance.
    pub(crate) fn execution_is_terminal(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<bool, EngineError> {
        match self.store.get_execution(execution_id)? {
            Some(state) => Ok(matches!(
                state.status,
                ExecutionStatus::Completed | ExecutionStatus::Failed | ExecutionStatus::Cancelled
            )),
            // No record at all: nothing to advance.
            None => Ok(true),
        }
    }

    /// The main loop: tick the wheel on an interval and react to engine events.
    ///
    /// Runs until `cancel` is triggered. Each fired timer and each engine event
    /// re-advances the relevant execution.
    pub async fn run(
        self,
        mut rx: Receiver<EngineEvent>,
        cancel: CancellationToken,
    ) -> Result<(), EngineError> {
        let mut ticker = tokio::time::interval(TICK_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    tracing::info!("runtime loop shutting down");
                    return Ok(());
                }
                _ = ticker.tick() => {
                    if self.process_timers().await? {
                        self.mark_activity();
                    }
                }
                maybe_event = rx.recv() => {
                    match maybe_event {
                        Some(event) => {
                            self.mark_activity();
                            self.handle_event(event).await?;
                        }
                        None => {
                            // All senders dropped — nothing more will arrive.
                            tracing::info!("engine channel closed; loop exiting");
                            return Ok(());
                        }
                    }
                }
            }
        }
    }

    /// Stamps the activity clock with the current time, if one is attached.
    fn mark_activity(&self) {
        if let Some(clock) = &self.activity_clock {
            clock.store(
                Utc::now().timestamp_millis(),
                std::sync::atomic::Ordering::Relaxed,
            );
        }
    }

    /// Test driver: run the real engine loop — tick timers and drain queued
    /// engine events through [`handle_event`](Self::handle_event) — until the
    /// execution reaches a terminal state or the deadline elapses.
    ///
    /// Dispatch is asynchronous (each activity is spawned and reports back via
    /// an engine event), so a single [`advance`](Self::advance) no longer drives
    /// a workflow to completion. Tests that used to assert right after `advance`
    /// must pump this loop, exactly as the production [`run`](Self::run) loop
    /// does. Panics on timeout so a stalled workflow fails loudly rather than
    /// hanging the test binary.
    #[cfg(test)]
    pub(crate) async fn drive_to_terminal(
        &self,
        rx: &mut Receiver<EngineEvent>,
        execution_id: &ExecutionId,
    ) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        loop {
            self.process_timers().await.expect("process timers");
            // Drain whatever wakes have queued without blocking.
            while let Ok(event) = rx.try_recv() {
                self.handle_event(event).await.expect("handle event");
            }
            if self
                .execution_is_terminal(execution_id)
                .expect("terminal check")
            {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "execution {execution_id} did not reach a terminal state within 15 s \
                 (a stalled async dispatch or a dropped wake event)"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// Test access to [`handle_event`](Self::handle_event) for drivers that need
    /// to drain wakes without looping all the way to a terminal state.
    #[cfg(test)]
    pub(crate) async fn handle_event_for_test(&self, event: EngineEvent) {
        self.handle_event(event).await.expect("handle event");
    }

    /// Handles one engine event by advancing the relevant execution.
    async fn handle_event(&self, event: EngineEvent) -> Result<(), EngineError> {
        let execution_id = match event {
            EngineEvent::CancelWorkflow {
                execution_id,
                reason,
            } => {
                return self.cancel_execution(execution_id, reason).await;
            }
            EngineEvent::ActivityLeased {
                execution_id,
                activity_id,
                expires_at,
            } => {
                // A lease grant arms its expiry timer; the execution itself
                // has nothing new to reduce.
                return self
                    .arm_lease_timer(execution_id, activity_id, expires_at)
                    .await;
            }
            EngineEvent::ChildWorkflowCompleted {
                parent_execution_id,
                child_execution_id,
                activity_id,
                result,
            } => {
                // Remove the child from the map so a second completion is a no-op.
                {
                    let mut map = self.child_map.lock().await;
                    map.remove(&child_execution_id);
                }
                // Inject the child's result back into the parent as an ActivityCompleted.
                self.store.append_event(
                    &parent_execution_id,
                    &gearwork_storage::WorkflowEvent::ChildWorkflowCompleted {
                        child_execution_id,
                        result: result.clone(),
                    },
                )?;
                self.store.append_event(
                    &parent_execution_id,
                    &gearwork_storage::WorkflowEvent::ActivityCompleted {
                        activity_id,
                        result,
                    },
                )?;
                return self.advance(parent_execution_id).await;
            }
            EngineEvent::WorkflowStarted { execution_id }
            | EngineEvent::ActivityCompleted { execution_id, .. }
            | EngineEvent::ActivityFailed { execution_id, .. }
            | EngineEvent::TimerFired { execution_id } => execution_id,
        };
        // Skip executions that already finished.
        if self.execution_is_terminal(&execution_id)? {
            return Ok(());
        }
        self.advance(execution_id).await
    }
}
