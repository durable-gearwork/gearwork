//! The `gearwork run` subcommand: execute a workflow locally without a server.
//!
//! Reads a directory of `.gw` Trongoscript files (and an optional
//! `activities.toml`), opens a durable store in a local data directory (a
//! temp dir by default, printed so you can pass it to `--data-dir` to resume),
//! runs the named workflow to completion, and prints the result as JSON.
//!
//! Queue-backed activities require an external HTTP worker; they are not
//! supported here and cause an early error rather than hanging forever.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use clap::Args;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use gearwork_engine::{
    rebuild_wheel, ActivityDefinition, ActivityDispatcher, ActivityRegistry, ActivitySpec,
    CacheConfig, ConfigFactory, EngineEvent, MemoStore, WorkflowRuntime,
};
use gearwork_storage::{ExecutionId, ExecutionStatus, Store};
use trongoscript::eval::EvalConfig;

/// Arguments for `gearwork run`.
#[derive(Debug, Args)]
pub struct RunArgs {
    /// Directory containing `.gw` workflow files and an optional
    /// `activities.toml`.
    #[arg(short, long)]
    pub dir: PathBuf,

    /// Name of the workflow to run (must be declared with `defworkflow` in one
    /// of the `.gw` files).
    #[arg(short, long)]
    pub workflow: String,

    /// Workflow arguments as a JSON object, e.g. `'{"order_id": 42}'`.
    /// Prefix with `@` to read from a file: `@params.json`.
    #[arg(short, long, default_value = "{}")]
    pub params: String,

    /// Where to store execution state. Defaults to a fresh temp directory whose
    /// path is printed at startup so you can pass it to `--data-dir` to resume
    /// a stopped run.
    #[arg(long)]
    pub data_dir: Option<PathBuf>,

    /// Directory to write named results into after the workflow completes.
    ///
    /// Each result saved by `(save-result :key "name" :value ...)` is written
    /// to `<output-dir>/name.json`. The directory is created if it does not
    /// exist.
    #[arg(short, long)]
    pub output_dir: Option<PathBuf>,
}

/// Minimal subset of `gearwork.toml` accepted by `activities.toml` inside a
/// workflow directory. Only the `[activities.*]` section is recognized.
#[derive(Debug, Default, Deserialize)]
struct ActivitiesToml {
    #[serde(default)]
    activities: HashMap<String, ActivityDefinition>,
}

pub async fn run(args: RunArgs) -> Result<(), Box<dyn std::error::Error>> {
    // Resolve workflow params (literal JSON or @file).
    let params: serde_json::Value = if args.params.starts_with('@') {
        let path = &args.params[1..];
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read params file {path}: {e}"))?;
        serde_json::from_str(&text).map_err(|e| format!("invalid JSON in {path}: {e}"))?
    } else {
        serde_json::from_str(&args.params)
            .map_err(|e| format!("--params is not valid JSON: {e}"))?
    };

    // Determine or create the data directory.
    let data_dir = match args.data_dir {
        Some(p) => p,
        None => {
            let ts = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let pid = std::process::id();
            let p = std::env::temp_dir().join(format!("gearwork-{pid}-{ts}"));
            std::fs::create_dir_all(&p).map_err(|e| format!("cannot create temp data dir: {e}"))?;
            p
        }
    };
    // Print the data dir unconditionally so a Ctrl-C'd run can be resumed.
    println!("data-dir: {}", data_dir.display());
    tracing::info!(data_dir = %data_dir.display(), "using data directory");

    // Load activity definitions from `activities.toml` if present.
    let mut activity_defs: HashMap<String, ActivityDefinition> = HashMap::new();
    let activities_toml = args.dir.join("activities.toml");
    if activities_toml.exists() {
        let text = std::fs::read_to_string(&activities_toml)
            .map_err(|e| format!("cannot read activities.toml: {e}"))?;
        let parsed: ActivitiesToml =
            toml::from_str(&text).map_err(|e| format!("invalid activities.toml: {e}"))?;
        activity_defs = parsed.activities;
    }

    // Queue-backed activities require external HTTP workers, which are absent
    // in oneshot mode. Fail fast rather than enqueuing tasks nobody polls.
    for (name, def) in &activity_defs {
        if matches!(def.spec, ActivitySpec::Queue { .. }) {
            return Err(format!(
                "activity `{name}` uses type \"queue\", which requires an external worker; \
                 oneshot mode only supports builtin, subprocess, and http activities"
            )
            .into());
        }
    }

    // Validate each definition.
    for (name, def) in &activity_defs {
        def.validate(name)
            .map_err(|e| format!("invalid activity `{name}`: {e}"))?;
    }

    // Collect all .gw source files.
    let gw_sources = collect_gw_sources(&args.dir)?;
    if gw_sources.is_empty() {
        return Err(format!("no .gw files found in {}", args.dir.display()).into());
    }

    // Open durable store.
    let store = Arc::new(Store::open(&data_dir)?);

    // Build the activity registry.
    let mut registry = ActivityRegistry::new();
    for (name, def) in &activity_defs {
        registry.insert(name.clone(), def.clone())?;
    }

    // In-memory cache — no distributed caching needed for a local run.
    let memo = MemoStore::from_config(&CacheConfig::default())?;

    let dispatcher = ActivityDispatcher::new(store.clone())
        .with_memo(memo)
        .with_registry(registry);
    let dispatcher = register_default_builtins(dispatcher);
    let dispatcher = Arc::new(dispatcher);

    let now = chrono::Utc::now();
    let rebuilt = rebuild_wheel(&store, now).await?;
    let timer_wheel = Arc::new(Mutex::new(rebuilt.wheel));

    let (engine_tx, engine_rx) = mpsc::channel(1024);

    let config_factory: ConfigFactory = Arc::new(EvalConfig::new);

    let runtime = WorkflowRuntime::new(
        store.clone(),
        dispatcher,
        timer_wheel,
        config_factory,
        engine_tx.clone(),
    );

    // Fire timers that came due while the process was stopped (resume path).
    for entry in rebuilt.already_due {
        if let Err(e) = runtime.fire_timer(entry).await {
            tracing::error!("firing recovered timer: {e}");
        }
    }

    // Register all workflow definitions from the .gw files.
    for (path, source) in &gw_sources {
        let names = runtime
            .register_workflows(source)
            .map_err(|e| format!("failed to register workflows from {}: {e}", path.display()))?;
        for name in &names {
            tracing::info!("registered workflow `{name}` from {}", path.display());
        }
    }

    // Start the engine loop.
    let cancel = CancellationToken::new();
    let loop_handle = {
        let rt = runtime.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move {
            if let Err(e) = rt.run(engine_rx, cancel).await {
                tracing::error!("engine loop error: {e}");
            }
        })
    };

    // Start the workflow, or resume an existing non-terminal run if the
    // data dir was passed explicitly.
    let execution_id = match find_resumable_run(&store, &args.workflow)? {
        Some(id) => {
            tracing::info!(%id, "resuming existing execution");
            // Poke the engine loop so it re-advances the resumed execution.
            engine_tx
                .send(EngineEvent::WorkflowStarted { execution_id: id })
                .await
                .map_err(|_| "engine loop not running")?;
            id
        }
        None => {
            let id = runtime.start_named(&args.workflow, params, None).await?;
            tracing::info!(%id, workflow = %args.workflow, "started workflow");
            id
        }
    };

    // Poll until the execution reaches a terminal status.
    let terminal_status = wait_for_completion(&store, execution_id).await?;

    cancel.cancel();
    let _ = loop_handle.await;
    store.flush()?;

    // Emit result or error.
    match terminal_status {
        ExecutionStatus::Completed => {
            let history = store.read_history(&execution_id)?;
            let result = history.iter().find_map(|(_, e)| {
                if let gearwork_storage::WorkflowEvent::WorkflowCompleted { result } = e {
                    Some(result.clone())
                } else {
                    None
                }
            });
            let out = serde_json::to_string_pretty(&result.unwrap_or(serde_json::Value::Null))?;
            println!("{out}");

            // Write named results to the output directory, if requested.
            if let Some(output_dir) = &args.output_dir {
                std::fs::create_dir_all(output_dir).map_err(|e| {
                    format!("cannot create output dir {}: {e}", output_dir.display())
                })?;
                let results = store.list_results(&execution_id)?;
                for (key, bytes) in &results {
                    let filename = if key.ends_with(".json") {
                        key.clone()
                    } else {
                        format!("{key}.json")
                    };
                    // Reject keys that would escape the output directory.
                    if filename.contains('/')
                        || filename.contains('\\')
                        || filename.starts_with('.')
                    {
                        tracing::warn!(key, "skipping result with unsafe key");
                        continue;
                    }
                    let path = output_dir.join(&filename);
                    // Re-pretty-print so the file is human-readable.
                    let value: serde_json::Value = serde_json::from_slice(bytes)
                        .map_err(|e| format!("result `{key}` is not valid JSON: {e}"))?;
                    let pretty = serde_json::to_string_pretty(&value)?;
                    std::fs::write(&path, pretty)
                        .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
                    tracing::info!(key, path = %path.display(), "wrote result");
                }
                if !results.is_empty() {
                    eprintln!(
                        "wrote {} result(s) to {}",
                        results.len(),
                        output_dir.display()
                    );
                }
            }

            Ok(())
        }
        ExecutionStatus::Failed => {
            let history = store.read_history(&execution_id)?;
            let error = history.iter().find_map(|(_, e)| {
                if let gearwork_storage::WorkflowEvent::WorkflowFailed { error } = e {
                    Some(error.clone())
                } else {
                    None
                }
            });
            eprintln!(
                "workflow failed: {}",
                error.unwrap_or_else(|| "unknown".into())
            );
            std::process::exit(1);
        }
        ExecutionStatus::Cancelled => {
            eprintln!("workflow was cancelled");
            std::process::exit(1);
        }
        other => {
            eprintln!("unexpected terminal status: {other:?}");
            std::process::exit(1);
        }
    }
}

fn register_default_builtins(mut dispatcher: ActivityDispatcher) -> ActivityDispatcher {
    dispatcher.register_builtin("gw/echo", Ok);
    dispatcher
}

/// Collects `(path, source)` pairs for every `.gw` file in `dir`.
fn collect_gw_sources(dir: &Path) -> Result<Vec<(PathBuf, String)>, Box<dyn std::error::Error>> {
    let mut sources = Vec::new();
    for entry in std::fs::read_dir(dir)
        .map_err(|e| format!("cannot read directory {}: {e}", dir.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) == Some("gw") {
            let source = std::fs::read_to_string(&path)
                .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
            sources.push((path, source));
        }
    }
    Ok(sources)
}

/// Returns the most recent non-terminal execution of the named workflow, if
/// any. Used to resume a stopped `gearwork run` against the same data dir.
fn find_resumable_run(
    store: &Store,
    workflow_name: &str,
) -> Result<Option<ExecutionId>, Box<dyn std::error::Error>> {
    let executions = store.list_executions()?;
    let candidate = executions.into_iter().find(|e| {
        e.workflow_id == workflow_name
            && matches!(
                e.status,
                ExecutionStatus::Running | ExecutionStatus::Suspended
            )
    });
    Ok(candidate.map(|e| e.execution_id))
}

/// Polls the store until the execution reaches a terminal status.
async fn wait_for_completion(
    store: &Store,
    execution_id: ExecutionId,
) -> Result<ExecutionStatus, Box<dyn std::error::Error>> {
    loop {
        let state = store
            .get_execution(&execution_id)?
            .ok_or("execution disappeared from store")?;
        match state.status {
            ExecutionStatus::Completed | ExecutionStatus::Failed | ExecutionStatus::Cancelled => {
                return Ok(state.status);
            }
            _ => {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
