# Configuration

Gearwork is configured with a TOML file passed via `--config` (defaults to `gearwork.toml` in the working directory):

```
$ gearwork serve --config gearwork.toml
```

Config is validated at startup. A missing required field or malformed value (such as an invalid S3 bucket name) fails fast with a clear message.

## CLI flags (`gearwork serve`)

| Flag | Default | Description |
|---|---|---|
| `--config <path>`, `-c` | `gearwork.toml` | TOML config file |
| `--activities-file <path>` | — | Extra activity definitions, merged into `--config`. A name that appears in both files is an error at startup. |
| `--die-after <dur>` | — | Exit after this much wall time (useful for tests / ephemeral runs) |
| `--die-when-idle <dur>` | — | Exit after no execution activity for this long |

Durations use a unit suffix — `30s`, `5m`, `1h`, `2d`. A bare number is rejected, so `--die-after 30` is an error (write `30s`).

## Top-level fields

```toml
data_dir  = "./gearwork-data"    # required: path to Fjall keyspace
bind_addr = "127.0.0.1:8080"    # optional, default shown

# Optional: bearer token. When set, all API endpoints except /healthz
# require "Authorization: Bearer <api_token>".
# api_token = "your-secret-token"
```

`data_dir` is created if it doesn't exist. Use an absolute path in production.

## Cache

```toml
[cache]
default_ttl_seconds = 3600
```

Activities that set `:cache-key` store their results here. TTL is embedded in the payload, so it's backend-agnostic.

### Memory backend

```toml
[cache.backend]
type = "memory"
```

In-process, fast, lost on restart. Good for development or when activities are idempotent and re-running them on restart is fine.

### Filesystem backend

```toml
[cache.backend]
type = "filesystem"
root = "/var/cache/gearwork"
```

Persists to local disk. Survives restarts. `root` is created if it doesn't exist.

### S3 backend

```toml
[cache.backend]
type   = "s3"
bucket = "my-cache-bucket"
region = "us-east-1"
prefix = "gearwork/"           # optional, trailing slash required
```

Uses standard AWS credential resolution (environment variables, instance profile, etc.). The bucket must exist; Gearwork will not create it.

S3 bucket names are validated at startup — they must be 3–63 characters, lowercase letters, digits, `-`, or `.`, with no leading or trailing `-`/`.`. An invalid name fails immediately. The S3 `region` must be non-empty.

## Rate limits

A top-level `[rate_limits]` table defines named token-bucket limiters that activities can gate dispatch on. Each bucket has a `max_per_window` count over a `window_seconds` window (defaults: 100 per 60 s):

```toml
[rate_limits.send-email]
max_per_window = 100
window_seconds = 60

[rate_limits.external-api]
max_per_window = 10
window_seconds = 1
```

An activity opts into a bucket either with an inline `rate_limit` on its definition or by matching name; a `:rate-key` on a `run-activity` form picks the bucket at the call site (e.g. to scope a limit per tenant). When the limit is hit, dispatch is deferred and `gearwork_activity_rate_limited_total` increments.

**Concurrency limits** are configured per-activity only (there is no top-level table) via `concurrency_limit = { max_concurrent = N }`, and apply to the synchronous tiers (builtin, subprocess, HTTP). Note: the binary does not yet wire a concurrency limiter into the dispatcher, so `concurrency_limit` is currently inert — track this before relying on it.

## Activity definitions

```toml
[activities.<name>]
type = "subprocess" | "http" | "queue" | "builtin"
```

Refer to [activities.md](activities.md) for the full set of options per type.

### Common defaults

Any definition may include:

```toml
[activities.my-activity]
type                      = "queue"
queue                     = "my-queue"
timeout_seconds           = 30
ttl_seconds               = 3600     # cache TTL if :cache-key is set on the form
lease_seconds             = 60
schedule_timeout_seconds  = 300

[activities.my-activity.retry_policy]
initial_interval_seconds  = 1
backoff_coefficient       = 2.0
maximum_interval_seconds  = 100
maximum_attempts          = 3
non_retryable_error_types = ["bad-input"]
```

Definitions may also carry `auto_cache = { ttl_seconds = N }` (derive a cache key automatically — see [Memoization](memoization.md)), `rate_limit` / `concurrency_limit` (above), and for subprocess activities `env` (extra child environment), `log_stdout` (default `false`), and `log_stderr` (default `true`). Retry policy fields accept short aliases (`max_attempts`, `initial_interval`, …); unknown keys are rejected at startup. See [Activities](activities.md) for the full per-type reference.

## Complete example

```toml
data_dir  = "/var/lib/gearwork"
bind_addr = "0.0.0.0:8080"
api_token = "change-me-in-production"

[cache]
default_ttl_seconds = 7200

[cache.backend]
type   = "s3"
bucket = "my-gearwork-cache"
region = "us-east-1"

# Built-in echo — useful for tests
[activities."gw/echo"]
type = "builtin"

# HTTP activity — GET request, :args become query params
[activities.fetch-user]
type   = "http"
method = "GET"
url    = "https://api.internal/users"
timeout_seconds = 10

[activities.fetch-user.headers]
Authorization = "Bearer internal-service-token"

[activities.fetch-user.retry_policy]
maximum_attempts = 3

# Subprocess activity — :args arrive on stdin as JSON
[activities.generate-pdf]
type            = "subprocess"
cmd             = "/usr/local/bin/pdf-gen"
args            = ["--quality", "high"]
timeout_seconds = 120

[activities.generate-pdf.retry_policy]
maximum_attempts         = 2
initial_interval_seconds = 5

# Queue activity — external workers poll
[activities.send-email]
type                     = "queue"
queue                    = "email"
lease_seconds            = 30
schedule_timeout_seconds = 120

# Queue activity with long-running lease
[activities.transcode-video]
type                     = "queue"
queue                    = "video"
lease_seconds            = 600
schedule_timeout_seconds = 3600

[activities.transcode-video.retry_policy]
maximum_attempts         = 3
initial_interval_seconds = 10
backoff_coefficient      = 2.0
```

## Environment variables

`RUST_LOG` controls structured tracing output. The `gearwork` target is the most useful filter:

```
RUST_LOG=gearwork=debug gearwork serve --config gearwork.toml
RUST_LOG=gearwork=info,gearwork_engine=debug gearwork serve --config gearwork.toml
```

Valid levels: `error`, `warn`, `info`, `debug`, `trace`.
