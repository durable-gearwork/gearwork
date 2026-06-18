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
    rebuild_wheel, ActivityDispatcher, ActivityLogger, ActivityRegistry, ConcurrencyLimiter,
    ConfigFactory, MemoStore, RateLimiter, WorkflowRuntime,
};
use gearwork_storage::Store;
use trongoscript::eval::EvalConfig;

use crate::config::Config;

/// Command-line arguments.
#[derive(Debug, Parser)]
#[command(
    name = "gearwork",
    version,
    about = "A single-server durable execution engine"
)]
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
    /// Optional path to a supplemental `activities.toml` file. Activity
    /// definitions in this file are merged with those in `--config`. If both
    /// files define a name the server fails at startup.
    #[arg(long)]
    activities_file: Option<std::path::PathBuf>,
    /// Shut down after this much wall-clock time, regardless of activity.
    /// Accepts durations like `30s`, `5m`, `1h`, `2d`.
    #[arg(long, value_parser = parse_duration)]
    die_after: Option<std::time::Duration>,
    /// Shut down once the engine has been idle (no events handled and no timers
    /// fired) for this long. Accepts durations like `30s`, `5m`, `1h`.
    #[arg(long, value_parser = parse_duration)]
    die_when_idle: Option<std::time::Duration>,
}

/// Parses a human-friendly duration such as `30s`, `5m`, `1h`, or `2d`.
///
/// A bare number is rejected: the unit is required so `--die-after 30` cannot
/// be silently read as either seconds or milliseconds.
fn parse_duration(s: &str) -> Result<std::time::Duration, String> {
    let s = s.trim();
    let split = s
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(|| format!("missing time unit in `{s}` (try `30s`, `5m`, `1h`)"))?;
    let (num, unit) = s.split_at(split);
    let value: u64 = num
        .parse()
        .map_err(|_| format!("invalid number in duration `{s}`"))?;
    let secs = match unit {
        "s" | "sec" | "secs" => value,
        "m" | "min" | "mins" => value * 60,
        "h" | "hr" | "hrs" => value * 3600,
        "d" | "day" | "days" => value * 86_400,
        other => return Err(format!("unknown time unit `{other}` (use s, m, h, or d)")),
    };
    Ok(std::time::Duration::from_secs(secs))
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

/// Minimal TOML structure for a standalone `activities.toml` file.
#[derive(serde::Deserialize, Default)]
struct ActivitiesToml {
    #[serde(default)]
    activities: std::collections::HashMap<String, gearwork_engine::ActivityDefinition>,
}

async fn serve(args: ServeArgs) -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load(&args.config)?;
    tracing::info!(data_dir = %config.data_dir.display(), "starting gearwork");

    // Load and merge a supplemental activities file, if one was provided.
    let extra_activities: std::collections::HashMap<String, gearwork_engine::ActivityDefinition> =
        if let Some(path) = &args.activities_file {
            let text = std::fs::read_to_string(path)
                .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
            let parsed: ActivitiesToml = toml::from_str(&text)
                .map_err(|e| format!("invalid activities file {}: {e}", path.display()))?;
            for (name, def) in &parsed.activities {
                def.validate(name)
                    .map_err(|e| format!("invalid activity `{name}` in {}: {e}", path.display()))?;
            }
            // Reject any name that also appears in the main config.
            for name in parsed.activities.keys() {
                if config.activities.contains_key(name) {
                    return Err(format!(
                        "activity `{name}` is defined in both {} and {}; remove one",
                        path.display(),
                        args.config.display(),
                    )
                    .into());
                }
            }
            tracing::info!(
                count = parsed.activities.len(),
                file = %path.display(),
                "loaded supplemental activity definitions"
            );
            parsed.activities
        } else {
            std::collections::HashMap::new()
        };

    let metrics_handle =
        match metrics_exporter_prometheus::PrometheusBuilder::new().install_recorder() {
            Ok(handle) => Some(handle),
            Err(e) => {
                tracing::warn!("metrics recorder not installed: {e}");
                None
            }
        };

    let log_dir = config.data_dir.join("logs");
    std::fs::create_dir_all(&log_dir)
        .map_err(|e| format!("cannot create log dir {}: {e}", log_dir.display()))?;

    let store = Arc::new(Store::open(&config.data_dir)?);

    let mut registry = ActivityRegistry::new();
    for (name, def) in config.activities.iter().chain(extra_activities.iter()) {
        registry.insert(name.clone(), def.clone())?;
    }
    tracing::info!(count = registry.len(), "loaded activity definitions");

    let memo = MemoStore::from_config(&config.cache)?;

    let rate_limiter = RateLimiter::new();
    for (key, policy) in &config.rate_limits {
        rate_limiter.register(key.clone(), policy.clone());
    }
    if !config.rate_limits.is_empty() {
        tracing::info!(
            count = config.rate_limits.len(),
            "loaded rate-limit buckets"
        );
    }

    // Concurrency limiting. The global cap bounds total in-flight dispatches so
    // a large pmap fan-out cannot fork unbounded subprocesses. Per-activity
    // buckets come from each definition's `concurrency_limit` (registered under
    // the activity name); shared cross-activity buckets come from the
    // `[concurrency]` config block (referenced by a call-site :concurrency-key).
    let concurrency_limiter =
        ConcurrencyLimiter::new().with_global_limit(config.max_concurrent_dispatches);
    let mut per_activity_limits = 0usize;
    for (name, def) in config.activities.iter().chain(extra_activities.iter()) {
        if let Some(policy) = &def.concurrency_limit {
            concurrency_limiter.register(name.clone(), policy.clone());
            per_activity_limits += 1;
        }
    }
    for (key, policy) in &config.concurrency {
        concurrency_limiter.register(key.clone(), policy.clone());
    }
    tracing::info!(
        global = config.max_concurrent_dispatches,
        per_activity = per_activity_limits,
        shared = config.concurrency.len(),
        "configured concurrency limiting"
    );

    let api_base_url = format!("http://{}", config.bind_addr);
    let activity_logger = ActivityLogger::new(reqwest::Client::new(), api_base_url);

    let dispatcher = ActivityDispatcher::new(store.clone())
        .with_memo(memo.clone())
        .with_registry(registry)
        .with_rate_limiter(rate_limiter)
        .with_concurrency_limiter(concurrency_limiter)
        .with_activity_logger(activity_logger);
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

    // Shared "last activity" clock (unix millis), seeded to now. The engine
    // stamps it on every event/timer; the idle watcher reads it. Only attached
    // when `--die-when-idle` is in play, so the common path pays nothing.
    let activity_clock = Arc::new(std::sync::atomic::AtomicI64::new(now.timestamp_millis()));

    let mut runtime = WorkflowRuntime::new(
        store.clone(),
        dispatcher,
        timer_wheel,
        config_factory,
        engine_tx.clone(),
    );
    if args.die_when_idle.is_some() {
        runtime = runtime.with_activity_clock(activity_clock.clone());
    }

    let cancel = CancellationToken::new();

    for entry in rebuilt.already_due {
        if let Err(e) = runtime.fire_timer(entry).await {
            tracing::error!("firing recovered timer: {e}");
        }
    }

    // Run the engine on its own dedicated runtime, on a separate OS thread,
    // rather than sharing the main `#[tokio::main]` runtime that also serves
    // HTTP. The store (fjall) applies write backpressure by sleeping the
    // calling thread; isolating the engine here means a wedged store parks the
    // engine's own threads, not the workers serving `/healthz` and the API.
    let engine_thread = {
        let runtime = runtime.clone();
        let cancel = cancel.clone();
        std::thread::Builder::new()
            .name("gearwork-engine".to_string())
            .spawn(move || {
                let rt = match tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .thread_name("gearwork-engine-worker")
                    .build()
                {
                    Ok(rt) => rt,
                    Err(e) => {
                        tracing::error!("failed to build engine runtime: {e}");
                        return;
                    }
                };
                rt.block_on(async move {
                    if let Err(e) = runtime.run(engine_rx, cancel).await {
                        tracing::error!("engine loop error: {e}");
                    }
                });
            })
            .expect("spawn engine thread")
    };

    let mut app_state =
        gearwork_api::AppState::new(store.clone(), engine_tx, log_dir).with_runtime(runtime);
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

    // `--die-after`: fire `cancel` once the deadline passes.
    if let Some(after) = args.die_after {
        let cancel = cancel.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = cancel.cancelled() => {}
                _ = tokio::time::sleep(after) => {
                    tracing::info!(after = ?after, "die-after deadline reached; stopping");
                    cancel.cancel();
                }
            }
        });
    }

    // `--die-when-idle`: poll the activity clock and stop after the idle window
    // elapses with no engine activity.
    if let Some(idle) = args.die_when_idle {
        let cancel = cancel.clone();
        let clock = activity_clock.clone();
        let idle_ms = idle.as_millis() as i64;
        // Check a few times per window so we react promptly without busy-looping.
        let poll = (idle / 4).max(std::time::Duration::from_secs(1));
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(poll) => {}
                }
                let last = clock.load(std::sync::atomic::Ordering::Relaxed);
                let elapsed = chrono::Utc::now().timestamp_millis() - last;
                if elapsed >= idle_ms {
                    tracing::info!(idle = ?idle, "die-when-idle window elapsed; stopping");
                    cancel.cancel();
                    return;
                }
            }
        });
    }

    // Wait for an OS signal or for a watcher above to trip the token.
    tokio::select! {
        _ = wait_for_shutdown() => {
            tracing::info!("shutdown signal received; stopping");
        }
        _ = cancel.cancelled() => {
            tracing::info!("internal shutdown triggered; stopping");
        }
    }
    cancel.cancel();

    let _ = server_handle.await;
    // The engine runs on its own thread/runtime; join it off the async worker
    // so we do not block this thread waiting on it.
    let _ = tokio::task::spawn_blocking(move || {
        let _ = engine_thread.join();
    })
    .await;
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
        std::sync::Arc::new(
            move |_ctx: &mut trongoscript::eval::Context, args: &[Value]| {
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
            },
        ),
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

#[cfg(test)]
mod tests {
    use super::parse_duration;
    use std::time::Duration;

    #[test]
    fn parses_each_unit() {
        assert_eq!(parse_duration("30s").unwrap(), Duration::from_secs(30));
        assert_eq!(parse_duration("5m").unwrap(), Duration::from_secs(300));
        assert_eq!(parse_duration("1h").unwrap(), Duration::from_secs(3600));
        assert_eq!(parse_duration("2d").unwrap(), Duration::from_secs(172_800));
    }

    #[test]
    fn accepts_long_unit_aliases_and_whitespace() {
        assert_eq!(parse_duration("10sec").unwrap(), Duration::from_secs(10));
        assert_eq!(
            parse_duration("  2mins ").unwrap(),
            Duration::from_secs(120)
        );
        assert_eq!(parse_duration("3hrs").unwrap(), Duration::from_secs(10_800));
    }

    #[test]
    fn rejects_bare_number_and_bad_unit() {
        assert!(parse_duration("30").is_err());
        assert!(parse_duration("5x").is_err());
        assert!(parse_duration("s").is_err());
        assert!(parse_duration("").is_err());
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
