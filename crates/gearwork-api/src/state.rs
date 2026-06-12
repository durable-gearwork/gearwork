//! Shared state threaded through every handler.

use std::path::PathBuf;
use std::sync::Arc;

use metrics_exporter_prometheus::PrometheusHandle;
use tokio::sync::mpsc::Sender;
use tokio::sync::watch;

use gearwork_engine::{EngineEvent, WorkflowRuntime};
use gearwork_storage::Store;

/// A completion notifier for the long-poll wait endpoint.
///
/// The runtime calls [`CompletionNotifier::notify`] whenever any execution
/// reaches a terminal state. Long-polling waiters hold a receiver and wake
/// up to check their own execution's status. Using a single global channel
/// rather than per-execution channels keeps the overhead negligible — false
/// wakeups are harmless, just a store read.
#[derive(Clone)]
pub struct CompletionNotifier {
    tx: Arc<watch::Sender<u64>>,
}

impl CompletionNotifier {
    /// Creates a new notifier.
    pub fn new() -> (Self, watch::Receiver<u64>) {
        let (tx, rx) = watch::channel(0u64);
        (Self { tx: Arc::new(tx) }, rx)
    }

    /// Wakes all current waiters by incrementing the generation counter.
    pub fn notify(&self) {
        self.tx.send_modify(|v| *v += 1);
    }

    /// Subscribes a new receiver, starting at the current generation.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.tx.subscribe()
    }
}

impl Default for CompletionNotifier {
    fn default() -> Self {
        Self::new().0
    }
}

/// The state every Axum handler is given.
///
/// Cheap to clone: the store is an `Arc` and the sender is a channel handle.
/// Handlers read and write the store directly, notify the runtime through
/// `engine_tx`, and (for submission) call the runtime when one is attached.
#[derive(Clone)]
pub struct AppState {
    /// The durable store.
    pub store: Arc<Store>,
    /// Channel for waking the runtime when a result arrives.
    pub engine_tx: Sender<EngineEvent>,
    /// The runtime, present when the full server is running. The worker-only
    /// router (used in isolation by tests) leaves this `None`.
    pub runtime: Option<WorkflowRuntime>,
    /// The Prometheus recorder handle, present when the binary installed one.
    /// Without it, `GET /metrics` answers 404.
    pub metrics: Option<PrometheusHandle>,
    /// Notifier for `GET /executions/:id/wait`. Any execution reaching a
    /// terminal state triggers a broadcast; waiters then check their own
    /// execution's status.
    pub completion_notifier: CompletionNotifier,
    /// Directory where activity log files are stored. Layout:
    /// `<log_dir>/<xx>/<uuid>` where `xx` is the first two hex chars of the
    /// log id UUID.
    pub log_dir: Arc<PathBuf>,
}

impl AppState {
    /// Builds worker-facing state from a store, a runtime notification sender,
    /// and the directory where activity log files will be written.
    pub fn new(store: Arc<Store>, engine_tx: Sender<EngineEvent>, log_dir: PathBuf) -> Self {
        Self {
            store,
            engine_tx,
            runtime: None,
            metrics: None,
            completion_notifier: CompletionNotifier::default(),
            log_dir: Arc::new(log_dir),
        }
    }

    /// Attaches the runtime, enabling the workflow submission endpoint.
    pub fn with_runtime(mut self, runtime: WorkflowRuntime) -> Self {
        self.runtime = Some(runtime);
        self
    }

    /// Attaches the Prometheus recorder handle, enabling `GET /metrics`.
    pub fn with_metrics(mut self, handle: PrometheusHandle) -> Self {
        self.metrics = Some(handle);
        self
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
