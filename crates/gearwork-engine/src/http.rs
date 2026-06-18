//! The HTTP activity tier.
//!
//! An [`crate::definition::ActivitySpec::Http`] definition fixes the method,
//! URL, and headers; the workflow's `:args` supply the variable part of the
//! request. For `GET`, `HEAD`, and `DELETE` the args map becomes the query
//! string; for every other method it is sent as the JSON request body.
//!
//! The result is always `{"status": <code>, "body": <value>}`, where the body
//! is parsed JSON when the response is JSON and the raw text otherwise — a
//! workflow fetching an HTML page should not fail on a successful response.
//!
//! Failure classification matters for retries: a 4xx response (other than 408
//! and 429) is `http-client-error`, which the retry layer treats as
//! intrinsically non-retryable — re-sending a request the server already
//! rejected as malformed cannot succeed. Everything else — connection errors,
//! 5xx, 408, 429 — is retryable under the task's policy.

use std::collections::HashMap;
use std::time::Duration;

use crate::activity::{ActivityError, ActivityTask};

/// How much response body to quote in an error message before truncating.
const ERROR_BODY_SNIPPET: usize = 256;

/// Runs activities as HTTP requests.
pub struct HttpExecutor {
    client: reqwest::Client,
}

impl Default for HttpExecutor {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpExecutor {
    /// Builds an executor with a shared connection pool.
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
        }
    }

    /// Executes one request described by a definition, with `task.args` as the
    /// variable input.
    pub async fn execute(
        &self,
        method: &str,
        url: &str,
        headers: &HashMap<String, String>,
        task: &ActivityTask,
    ) -> Result<serde_json::Value, ActivityError> {
        let method =
            reqwest::Method::from_bytes(method.to_ascii_uppercase().as_bytes()).map_err(|_| {
                ActivityError::new("bad-definition", format!("invalid HTTP method `{method}`"))
            })?;

        let args_in_query = matches!(
            method,
            reqwest::Method::GET | reqwest::Method::HEAD | reqwest::Method::DELETE
        );

        let mut request = self.client.request(method.clone(), url);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        if let Some(secs) = task.timeout_seconds {
            request = request.timeout(Duration::from_secs(secs));
        }

        let inner = task.args.get("args").unwrap_or(&task.args);
        if args_in_query {
            request = request.query(&query_pairs(inner));
        } else {
            request = request.json(inner);
        }

        let response = request.send().await.map_err(|e| {
            ActivityError::new(
                if e.is_timeout() {
                    "timeout"
                } else {
                    "http-request-failed"
                },
                format!("{method} {url}: {e}"),
            )
        })?;

        let status = response.status();
        let text = response.text().await.map_err(|e| {
            ActivityError::new(
                "http-request-failed",
                format!("{method} {url}: read body: {e}"),
            )
        })?;

        if !status.is_success() {
            let code = status.as_u16();
            // 408 and 429 are transient by definition; group them with server
            // errors so the retry policy applies.
            let error_type = if status.is_client_error() && code != 408 && code != 429 {
                "http-client-error"
            } else {
                "http-server-error"
            };
            let snippet: String = text.chars().take(ERROR_BODY_SNIPPET).collect();
            return Err(ActivityError::new(
                error_type,
                format!("{method} {url} returned {code}: {snippet}"),
            ));
        }

        let body = serde_json::from_str::<serde_json::Value>(&text)
            .unwrap_or(serde_json::Value::String(text));
        Ok(serde_json::json!({
            "status": status.as_u16(),
            "body": body,
        }))
    }
}

/// Flattens an args value into query-string pairs. Scalar values render
/// plainly (no JSON quoting on strings); arrays and maps render as JSON. A
/// non-object args value contributes nothing — a query string needs keys.
fn query_pairs(args: &serde_json::Value) -> Vec<(String, String)> {
    let Some(map) = args.as_object() else {
        return Vec::new();
    };
    map.iter()
        .filter(|(_, v)| !v.is_null())
        .map(|(k, v)| {
            let rendered = match v {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            (k.clone(), rendered)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::activity::ActivityKind;
    use gearwork_storage::ExecutionId;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use uuid::Uuid;

    fn task(args: serde_json::Value) -> ActivityTask {
        ActivityTask {
            activity_id: Uuid::new_v4(),
            parent_id: None,
            execution_id: ExecutionId::new(),
            kind: ActivityKind::Activity,
            name: "http-test".to_string(),
            args,
            cache_key: None,
            ttl_seconds: None,
            retry_policy: None,
            timeout_seconds: Some(5),
            lease_seconds: None,
            schedule_timeout_seconds: None,
            attempt: 0,
            rate_key: None,
            concurrency_key: None,
        }
    }

    /// A one-shot HTTP server: accepts a single connection, captures the
    /// request head, and replies with a canned response. Returns the bound
    /// address and a handle resolving to the captured request text.
    async fn one_shot_server(
        status_line: &'static str,
        content_type: &'static str,
        body: &'static str,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<String>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let handle = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut buf = vec![0u8; 8192];
            let n = socket.read(&mut buf).await.expect("read");
            let request = String::from_utf8_lossy(&buf[..n]).to_string();
            let response = format!(
                "{status_line}\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.expect("write");
            socket.shutdown().await.ok();
            request
        });
        (addr, handle)
    }

    #[tokio::test]
    async fn get_sends_args_as_query_and_parses_json_body() {
        let (addr, captured) =
            one_shot_server("HTTP/1.1 200 OK", "application/json", r#"{"temp": 21}"#).await;
        let headers = HashMap::from([("x-api-key".to_string(), "secret".to_string())]);
        let out = HttpExecutor::new()
            .execute(
                "GET",
                &format!("http://{addr}/weather"),
                &headers,
                &task(serde_json::json!({"city": "berlin"})),
            )
            .await
            .expect("execute");
        assert_eq!(out["status"], serde_json::json!(200));
        assert_eq!(out["body"], serde_json::json!({"temp": 21}));

        let request = captured.await.expect("captured request");
        assert!(request.contains("GET /weather?city=berlin"), "{request}");
        assert!(request.contains("x-api-key: secret"), "{request}");
    }

    #[tokio::test]
    async fn server_error_is_retryable_client_error_is_not() {
        let (addr, _captured) =
            one_shot_server("HTTP/1.1 400 Bad Request", "text/plain", "nope").await;
        let err = HttpExecutor::new()
            .execute(
                "GET",
                &format!("http://{addr}/"),
                &HashMap::new(),
                &task(serde_json::json!({})),
            )
            .await
            .expect_err("400 should error");
        assert_eq!(err.error_type, "http-client-error");
        assert!(err.message.contains("400"));

        let (addr, _captured) =
            one_shot_server("HTTP/1.1 503 Service Unavailable", "text/plain", "later").await;
        let err = HttpExecutor::new()
            .execute(
                "GET",
                &format!("http://{addr}/"),
                &HashMap::new(),
                &task(serde_json::json!({})),
            )
            .await
            .expect_err("503 should error");
        assert_eq!(err.error_type, "http-server-error");
    }

    #[tokio::test]
    async fn post_sends_args_as_json_body() {
        let (addr, captured) = one_shot_server("HTTP/1.1 200 OK", "text/plain", "created").await;
        let out = HttpExecutor::new()
            .execute(
                "POST",
                &format!("http://{addr}/things"),
                &HashMap::new(),
                &task(serde_json::json!({"n": 7})),
            )
            .await
            .expect("execute");
        // A non-JSON body comes back as the raw text.
        assert_eq!(out["body"], serde_json::json!("created"));

        let request = captured.await.expect("captured request");
        assert!(request.contains(r#"{"n":7}"#), "{request}");
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
