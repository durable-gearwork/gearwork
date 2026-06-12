//! The `gearwork` binary: wires every subsystem together and runs either the
//! long-running HTTP server (`gearwork serve`) or a one-shot local workflow
//! execution (`gearwork run`).

mod config;
mod oneshot;

use std::sync::Arc;

use clap::{Parser, Subcommand};
use tokio::sync::mpsc;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use gearwork_engine::{
    rebuild_wheel, ActivityDispatcher, ActivityRegistry, ConfigFactory, MemoStore,
    WorkflowRuntime,
};
use gearwork_storage::Store;
use trongoscript::eval::EvalConfig;

use crate::config::Config;

/// Command-line arguments.
#[derive(Debug, Parser)]
#[command(name = "gearwork", version, about = "A single-server durable execution engine")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start the durable execution server (HTTP API + worker polling).
    Serve(ServeArgs),
    /// Run a workflow locally to completion without starting a server.
    Run(oneshot::RunArgs),
}

/// Arguments for `gearwork serve`.
#[derive(Debug, clap::Args)]
struct ServeArgs {
    /// Path to the TOML configuration file.
    #[arg(short, long, default_value = "gearwork.toml")]
    config: std::path::PathBuf,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Serve(args) => serve(args).await,
        Commands::Run(args) => oneshot::run(args).await,
    }
}

async fn serve(args: ServeArgs) -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load(&args.config)?;
    tracing::info!(data_dir = %config.data_dir.display(), "starting gearwork");

    let metrics_handle = match metrics_exporter_prometheus::PrometheusBuilder::new()
        .install_recorder()
    {
        Ok(handle) => Some(handle),
        Err(e) => {
            tracing::warn!("metrics recorder not installed: {e}");
            None
        }
    };

    let store = Arc::new(Store::open(&config.data_dir)?);

    let mut registry = ActivityRegistry::new();
    for (name, def) in &config.activities {
        registry.insert(name.clone(), def.clone())?;
    }
    tracing::info!(count = registry.len(), "loaded activity definitions");

    let memo = MemoStore::from_config(&config.cache)?;
    let dispatcher = ActivityDispatcher::new(store.clone())
        .with_memo(memo.clone())
        .with_registry(registry);
    let dispatcher = register_default_builtins(dispatcher);
    let dispatcher = Arc::new(dispatcher);

    let now = chrono::Utc::now();
    let rebuilt = rebuild_wheel(&store, now).await?;
    let timer_wheel = Arc::new(Mutex::new(rebuilt.wheel));

    let (engine_tx, engine_rx) = mpsc::channel(1024);

    let config_factory: ConfigFactory = {
        let memo = memo.clone();
        Arc::new(move || make_eval_config(&memo))
    };

    let runtime = WorkflowRuntime::new(
        store.clone(),
        dispatcher,
        timer_wheel,
        config_factory,
        engine_tx.clone(),
    );

    let cancel = CancellationToken::new();

    for entry in rebuilt.already_due {
        if let Err(e) = runtime.fire_timer(entry).await {
            tracing::error!("firing recovered timer: {e}");
        }
    }

    let loop_handle = {
        let runtime = runtime.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move {
            if let Err(e) = runtime.run(engine_rx, cancel).await {
                tracing::error!("engine loop error: {e}");
            }
        })
    };

    let mut app_state =
        gearwork_api::AppState::new(store.clone(), engine_tx).with_runtime(runtime);
    if let Some(handle) = metrics_handle {
        app_state = app_state.with_metrics(handle);
    }
    let api_token = config
        .api_token
        .filter(|t| !t.is_empty())
        .map(|t| Arc::new(t));
    let server_handle = {
        let cancel = cancel.clone();
        let bind = config.bind_addr;
        tokio::spawn(async move {
            if let Err(e) = gearwork_api::run(app_state, bind, cancel, api_token).await {
                tracing::error!("api server error: {e}");
            }
        })
    };

    wait_for_shutdown().await;
    tracing::info!("shutdown signal received; stopping");
    cancel.cancel();

    let _ = loop_handle.await;
    let _ = server_handle.await;
    store.flush()?;
    tracing::info!("flushed; goodbye");
    Ok(())
}

fn register_default_builtins(mut dispatcher: ActivityDispatcher) -> ActivityDispatcher {
    dispatcher.register_builtin("gw/echo", Ok);
    dispatcher
}

fn make_eval_config(memo: &MemoStore) -> EvalConfig {
    use trongoscript::Value;

    let memo = memo.clone();
    EvalConfig::new().with_host_builtin(
        "gw/invalidate-cache",
        std::sync::Arc::new(move |_ctx: &mut trongoscript::eval::Context, args: &[Value]| {
            let key = args
                .first()
                .and_then(|v| v.as_str())
                .ok_or_else(|| trongoscript::BuiltinError::ArgError {
                    function: "gw/invalidate-cache".to_string(),
                    message: "expects a string cache key".to_string(),
                })?
                .to_string();
            let memo = memo.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = memo.invalidate(&key).await;
                });
            }
            Ok(Value::Null)
        }),
    )
}

async fn wait_for_shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        let mut sigint = match signal(SignalKind::interrupt()) {
            Ok(s) => s,
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = sigterm.recv() => {}
            _ = sigint.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
