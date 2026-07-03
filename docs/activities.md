# Defining Activities

An activity is a named unit of side-effectful work. Workflows call activities by name; the `[activities]` section of `gearwork.toml` defines what each name does. Four execution strategies are available.

## Subprocess

Runs a fixed command. The workflow's `:args` arrive on the child's stdin as JSON, so workflow data never appears in argv. The child writes its JSON result to stdout and exits 0. A non-zero exit is a retryable failure.

```toml
[activities.resize-image]
type            = "subprocess"
cmd             = "/usr/local/bin/resize"
args            = ["--quality", "80"]      # fixed argv; :args go to stdin
timeout_seconds = 60

[activities.resize-image.env]               # optional extra environment for the child
RESIZE_TMPDIR = "/var/tmp/resize"
```

`log_stdout` (default `false`) and `log_stderr` (default `true`) control whether the child's stdout/stderr stream to the activity log (`GET /activities/:id/log`). stdout defaults off because it carries the JSON result; stderr defaults on because that's where diagnostics go.

With retry policy:

```toml
[activities.resize-image.retry_policy]
maximum_attempts    = 4
initial_interval_seconds = 2
backoff_coefficient = 1.5
```

The `:args` you pass from the workflow (`run-activity :name "resize-image" :args {:src "..." :dst "..."}`) become the child's stdin JSON. The `args` array in the config is appended to the command as literal argv — it does not receive workflow data.

## HTTP

Issues a fixed HTTP request. The method and URL are set in config; workflow `:args` become the request body (for POST/PUT/PATCH) or query string (for GET/HEAD/DELETE).

```toml
[activities.fetch-weather]
type   = "http"
method = "GET"
url    = "https://api.example.com/wx"

[activities.fetch-weather.headers]
Authorization = "Bearer secret-key"
```

The result is `{:status <code> :body <value>}`. The body is parsed as JSON when the response content-type is JSON; otherwise it's a string.

**Retry behavior:** A 4xx response other than 408 (Request Timeout) and 429 (Too Many Requests) fails immediately as `http-client-error` and is never retried — re-sending an identical request to a server that rejected it won't succeed. Connection errors, 5xx responses, 408, and 429 are retried under the activity's retry policy.

```toml
[activities.create-order]
type   = "http"
method = "POST"
url    = "https://api.example.com/orders"
timeout_seconds = 15

[activities.create-order.retry_policy]
maximum_attempts         = 5
initial_interval_seconds = 1
backoff_coefficient      = 2.0
maximum_interval_seconds = 30
```

## Queue

No in-process execution. The task is enqueued in Fjall; the workflow suspends until an external worker posts a result.

```toml
[activities.send-email]
type  = "queue"
queue = "email"
```

Workers long-poll `GET /queues/email/poll`. The poll response carries the task payload plus `lease_seconds` and `lease_expires_at`. The worker completes the task with `POST /activities/:id/complete` or reports failure with `POST /activities/:id/fail`.

### Leases

Polling grants a **lease**, not ownership. A task finishes within its lease with no extra ceremony. A longer-running worker extends its lease:

```
POST /activities/:id/heartbeat
{}
```

Response:

```json
{"expires_at": "2026-06-12T10:02:00Z", "cancelled": false}
```

If the lease lapses, the worker is presumed dead. The engine marks a `worker-lost` failure and applies the retry policy. A late `complete` or `fail` from the presumed-dead worker is rejected with `409 Conflict`.

Lease length defaults to 60 seconds. Override per definition or per `run-activity` form:

```toml
[activities.transcode-video]
type           = "queue"
queue          = "video"
lease_seconds  = 600    # 10 minutes
```

Or in the workflow:

```lisp
(run-activity :name "transcode-video"
              :args {:src "..."}
              :lease-seconds 600)
```

### Schedule timeout

If no worker polls a task within `schedule_timeout_seconds`, the task fails fast with a non-retryable `schedule-timeout` error. An unattended queue is usually a misconfiguration; failing loudly is better than leaving a workflow suspended indefinitely.

```toml
[activities.send-email]
type                      = "queue"
queue                     = "email"
schedule_timeout_seconds  = 120
```

## Builtin

A Rust function registered on the dispatcher, run synchronously in the engine process. The binary ships with one builtin **activity**:

- `gw/echo` — returns its `:args` unchanged. Useful for smoke tests.

Cache invalidation, `gw/invalidate-cache`, is a *language* builtin (a host function) rather than a `run-activity` activity — call it directly with the cache key as a positional argument. See [Memoization](memoization.md#invalidation).

Custom builtins are registered in code (not TOML), but the TOML entry still declares the name to the config validator:

```toml
[activities."gw/echo"]
type = "builtin"
```

## Defaults and overrides

A definition may carry defaults for `timeout_seconds`, `ttl_seconds`, `lease_seconds`, `schedule_timeout_seconds`, and a `retry_policy` table. These apply when the `run-activity` form doesn't set its own values. The form always wins when it does.

```toml
[activities.external-api]
type                      = "queue"
queue                     = "external"
timeout_seconds           = 30
lease_seconds             = 60
schedule_timeout_seconds  = 300

[activities.external-api.retry_policy]
initial_interval_seconds  = 2
backoff_coefficient       = 2.0
maximum_interval_seconds  = 60
maximum_attempts          = 5
non_retryable_error_types = ["bad-request", "not-found"]
```

### Auto-cache, rate, and concurrency

A definition can also carry:

- **`auto_cache = { ttl_seconds = N }`** — derive a cache key automatically from the activity name and a canonical hash of its `:args` (no manual `:cache-key` needed). `ttl_seconds` defaults to 3600. An explicit `:cache-key` at the call site overrides it. See [Memoization](memoization.md).
- **`rate_limit`** — an inline `{ max_per_window, window_seconds }` bucket gating dispatch, or reference a named bucket from `[rate_limits]` in config. A `:rate-key` at the call site picks the bucket. See [Configuration](configuration.md).
- **`concurrency_limit = { max_concurrent = N }`** — caps in-flight dispatches for the synchronous tiers (builtin, subprocess, HTTP). A `:concurrency-key` at the call site picks the bucket.

```toml
[activities.fetch-user]
type       = "http"
url        = "https://api.example.com/users"
auto_cache = { ttl_seconds = 7200 }
rate_limit = { max_per_window = 100, window_seconds = 60 }
```

## Undefined activity names

Calling an activity with no definition is an error, not a silent enqueue. The activity fails immediately with a non-retryable `unknown-activity` error and the task is pushed to the reserved `gw-errors` dead-letter queue. Inspect it with the non-consuming peek, `GET /queues/gw-errors`, to see exactly what was dropped and why (don't `/poll` it — that would lease and consume the evidence). Recover a task with `POST /queues/gw-errors/:task_id/requeue` once the definition is fixed.

Queue names starting with `gw-` are reserved for the engine.

## Retry policy fields

| Field | Type | Default | Meaning |
|---|---|---|---|
| `initial_interval_seconds` | float | 1 | First retry delay |
| `backoff_coefficient` | float | 2.0 | Multiplier per attempt |
| `maximum_interval_seconds` | float | 100 | Cap on retry delay |
| `maximum_attempts` | int | 10 | Total attempts (1 = no retry, 0 = unlimited) |
| `non_retryable_error_types` | string[] | [] | Error types that skip retries |

Backoff is: `min(initial * coefficient^(attempt-1), maximum)`.

Each field also accepts a short/kebab alias: `initial_interval`, `backoff-coefficient`, `maximum_interval`, `max_attempts`/`max-attempts`, `non_retryable`/`non-retryable`. Unknown keys are rejected at startup. Note that the in-workflow `:retry-policy` map (on a `run-activity` form) uses a *different, fixed* key set — `:initial-interval`, `:backoff-coefficient`, `:maximum-interval`, `:max-attempts`, `:non-retryable` — see [Workflow Language](workflow-language.md). A `maximum_attempts` of 1 means no retry; 0 means unlimited.
