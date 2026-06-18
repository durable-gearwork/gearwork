//! End-to-end tests against the real `gearwork` binary.
//!
//! Each test writes a config to a tempdir, starts the binary as a subprocess on
//! a free port, drives it over HTTP, and shuts it down. These exercise the full
//! lifecycle — startup, submission, the engine loop, completion, and (for the
//! recovery test) crash and restart.

use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

/// Picks a free localhost port by binding to :0 and reading back the address.
fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    listener.local_addr().expect("addr").port()
}

/// Writes a config file pointing at `data_dir` and binding `port`.
fn write_config(dir: &Path, data_dir: &Path, port: u16) -> std::path::PathBuf {
    let path = dir.join("gearwork.toml");
    let body = format!(
        "data_dir = \"{}\"\nbind_addr = \"127.0.0.1:{}\"\n\n[cache]\ndefault_ttl_seconds = 3600\n\n[cache.backend]\ntype = \"memory\"\n",
        data_dir.display(),
        port
    );
    std::fs::write(&path, body).expect("write config");
    path
}

/// Starts the binary with the given config.
fn spawn_server(config: &Path) -> Child {
    Command::new(env!("CARGO_BIN_EXE_gearwork"))
        .arg("serve")
        .arg("--config")
        .arg(config)
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("spawn gearwork")
}

/// Blocks until the server answers (or panics after a timeout).
async fn wait_until_up(client: &reqwest::Client, base: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        // Any response (even 404) means the listener is up.
        if client.get(format!("{base}/healthz")).send().await.is_ok() {
            return;
        }
        if Instant::now() > deadline {
            panic!("server did not come up in time");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Submits a workflow and returns its execution id.
async fn submit(client: &reqwest::Client, base: &str, source: &str) -> String {
    let resp = client
        .post(format!("{base}/workflows"))
        .json(&serde_json::json!({"workflow_id": "test", "source": source}))
        .send()
        .await
        .expect("submit");
    assert!(
        resp.status().is_success(),
        "submit failed: {}",
        resp.status()
    );
    let body: serde_json::Value = resp.json().await.expect("json");
    body["execution_id"]
        .as_str()
        .expect("execution_id")
        .to_string()
}

/// Polls the execution until it reaches a terminal status, returning the view.
async fn await_completion(client: &reqwest::Client, base: &str, id: &str) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let resp = client
            .get(format!("{base}/executions/{id}"))
            .send()
            .await
            .expect("get execution");
        if resp.status().is_success() {
            let view: serde_json::Value = resp.json().await.expect("json");
            let status = view["status"].as_str().unwrap_or("");
            if status == "completed" || status == "failed" {
                return view;
            }
        }
        if Instant::now() > deadline {
            panic!("workflow did not complete in time");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Sends SIGTERM and waits for a clean exit, returning the exit status code.
fn shutdown(mut child: Child) -> Option<i32> {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        // SIGTERM via libc would need a dep; use the kill command instead.
        let pid = child.id();
        let _ = Command::new("kill")
            .arg("-TERM")
            .arg(pid.to_string())
            .status();
        // Give it a moment to flush and exit.
        for _ in 0..150 {
            if let Ok(Some(status)) = child.try_wait() {
                return status.code().or_else(|| status.signal());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    None
}

#[tokio::test]
async fn submit_and_complete_a_workflow() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().join("data");
    let port = free_port();
    let config = write_config(dir.path(), &data, port);
    let child = spawn_server(&config);
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    wait_until_up(&client, &base).await;

    // A workflow with a let binding and a builtin activity (gw/echo).
    let id = submit(
        &client,
        &base,
        r#"(let [x (run-activity :name "gw/echo" :args {:v 7})] (get x :v))"#,
    )
    .await;
    let view = await_completion(&client, &base, &id).await;
    assert_eq!(view["status"], "completed");
    assert_eq!(view["result"], serde_json::json!(7));

    let code = shutdown(child);
    assert_eq!(code, Some(0), "clean SIGTERM should exit 0");
}

#[tokio::test]
async fn register_and_run_a_named_workflow_with_args() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().join("data");
    let port = free_port();
    let config = write_config(dir.path(), &data, port);
    let child = spawn_server(&config);
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    wait_until_up(&client, &base).await;

    // Register a parameterized workflow.
    let resp = client
        .post(format!("{base}/workflows"))
        .json(&serde_json::json!({
            "source": "(defworkflow greet [who] (run-activity :name \"gw/echo\" :args {:hello who}))"
        }))
        .send()
        .await
        .expect("register");
    assert!(resp.status().is_success());
    let body: serde_json::Value = resp.json().await.expect("json");
    assert_eq!(body["registered"], serde_json::json!(["greet"]));

    // Run it twice with different arguments; each binds independently.
    for who in ["ada", "grace"] {
        let resp = client
            .post(format!("{base}/workflows/greet/runs"))
            .json(&serde_json::json!({"args": {"who": who}}))
            .send()
            .await
            .expect("run");
        assert!(resp.status().is_success());
        let id = resp.json::<serde_json::Value>().await.expect("json")["execution_id"]
            .as_str()
            .expect("id")
            .to_string();
        let view = await_completion(&client, &base, &id).await;
        assert_eq!(view["result"], serde_json::json!({"hello": who}));
    }

    shutdown(child);
}

#[tokio::test]
async fn two_workflows_complete_concurrently() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().join("data");
    let port = free_port();
    let config = write_config(dir.path(), &data, port);
    let child = spawn_server(&config);
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    wait_until_up(&client, &base).await;

    let a = submit(&client, &base, "(+ 1 2 3)").await;
    let b = submit(
        &client,
        &base,
        r#"(run-activity :name "gw/echo" :args {:ok true})"#,
    )
    .await;

    let va = await_completion(&client, &base, &a).await;
    let vb = await_completion(&client, &base, &b).await;
    assert_eq!(va["result"], serde_json::json!(6));
    assert_eq!(vb["result"], serde_json::json!({"ok": true}));

    shutdown(child);
}

#[tokio::test]
async fn workflow_resumes_after_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().join("data");
    let port = free_port();
    let config = write_config(dir.path(), &data, port);
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");

    // Start, submit a workflow that sleeps briefly then echoes, then SIGKILL
    // mid-flight to simulate a crash.
    let child = spawn_server(&config);
    wait_until_up(&client, &base).await;
    let id = submit(
        &client,
        &base,
        r#"(do (sleep-until :seconds 1) (run-activity :name "gw/echo" :args {:done true}))"#,
    )
    .await;
    // Kill hard (no graceful shutdown) almost immediately.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let mut child = child;
    let _ = child.kill();
    let _ = child.wait();

    // Restart against the same data dir; the workflow must resume and complete.
    let child2 = spawn_server(&config);
    wait_until_up(&client, &base).await;
    let view = await_completion(&client, &base, &id).await;
    assert_eq!(view["status"], "completed");
    assert_eq!(view["result"], serde_json::json!({"done": true}));

    shutdown(child2);
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
