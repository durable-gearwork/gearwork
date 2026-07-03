# Operations Guide

## Running the server

```
gearwork serve --config /etc/gearwork/gearwork.toml
```

Or run a one-shot workflow from the command line (no HTTP server):

```
gearwork run --dir examples/parallel \
             --workflow parallel \
             --params '{"city":"Halifax","topic":"tech","symbol":"ACME"}'
```

## First-time setup

```bash
# Build
cargo build --release

# Create data directory
mkdir -p /var/lib/gearwork

# Minimal config
cat > /etc/gearwork/gearwork.toml <<EOF
data_dir  = "/var/lib/gearwork"
bind_addr = "0.0.0.0:8080"
api_token = "change-me"

[cache]
default_ttl_seconds = 3600

[cache.backend]
type = "memory"
EOF

# Start
./target/release/gearwork serve --config /etc/gearwork/gearwork.toml
```

## Systemd unit

```ini
[Unit]
Description=Gearwork workflow engine
After=network.target

[Service]
Type=simple
User=gearwork
Group=gearwork
ExecStart=/usr/local/bin/gearwork serve --config /etc/gearwork/gearwork.toml
Restart=on-failure
RestartSec=5
Environment=RUST_LOG=gearwork=info

# Protect the data directory
ReadWritePaths=/var/lib/gearwork
PrivateTmp=true
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
```

```bash
systemctl daemon-reload
systemctl enable gearwork
systemctl start gearwork
```

## Graceful shutdown

On `SIGTERM` or `SIGINT`, Gearwork cancels its shutdown token, then in order:

1. Stops the Axum server (awaits the server task to drain in-flight HTTP handlers)
2. Joins the engine thread (the engine runs on its own runtime/OS thread)
3. Flushes the Fjall keyspace
4. Exits

There is no separately configurable drain period — the steps run to completion. In-flight subprocess and HTTP activities are not waited for; they were dispatched asynchronously and will be retried on restart if their results haven't arrived.

Systemd sends SIGTERM by default. Allow enough time for the flush:

```ini
TimeoutStopSec=30
```

### Engine isolation

The engine runs on a **dedicated Tokio runtime on its own OS thread**, separate from the HTTP runtime. This is operationally important: if the storage layer stalls — for example, a Fjall write-buffer flush under heavy write load — the engine's own threads park, but the HTTP workers serving `/healthz` and the API keep responding. A wedged store no longer takes the liveness endpoint down with it.

## Health check

```
GET /healthz
```

Returns `200` when the process is up. No auth required. Use this for load balancer health checks and readiness probes.

```yaml
# Kubernetes readiness probe
readinessProbe:
  httpGet:
    path: /healthz
    port: 8080
  initialDelaySeconds: 5
  periodSeconds: 10
```

## Metrics

```
GET /metrics
```

Prometheus text format. Scrape with a standard Prometheus scrape config:

```yaml
scrape_configs:
  - job_name: gearwork
    static_configs:
      - targets: ["gearwork-host:8080"]
```

Key metrics to alert on:

| Metric | Alert condition | Meaning |
|---|---|---|
| `gearwork_activity_failures_total` | Rate > 0 (sustained) | Activities failing — break down by `error_type` |
| `gearwork_executions{status="failed"}` | Climbing | Failed executions accumulating |
| `gearwork_engine_channel_queued` | > 100 (sustained) | Engine backlog; too many events |
| `gearwork_leases_outstanding` | Growing unbounded | Workers not completing tasks |
| `gearwork_queue_depth{queue="..."}` | Growing unbounded | Workers not polling |
| `gearwork_activity_duration_seconds` | p99 > SLO | Activities running slowly |
| `gearwork_activity_rate_limited_total` | Rising | Activities deferred by a rate limit |
| `gearwork_schedule_timeouts_total` | Rising | Queue tasks expiring unleased — an unattended queue |

The full metric list is in the [API reference](api-reference.md#metrics). Note `/metrics` is behind the bearer token when `api_token` is set; configure your scraper with the `Authorization` header.

## Data directory

The `data_dir` contains the Fjall keyspace: a set of files and directories. Do not modify them manually. Do not run two Gearwork processes against the same `data_dir` simultaneously.

### Backup

Fjall is an LSM-tree engine. A consistent backup requires either:

- Stopping the server and copying the directory
- Using filesystem-level snapshots (LVM, ZFS, EBS snapshots) that capture a consistent point-in-time view

A simple `rsync` of a running server may produce an inconsistent copy. Use filesystem snapshots.

### Storage growth

The history partition is append-only and grows continuously. Old completed executions accumulate. There is no built-in compaction or expiry of history records — this is a planned future feature.

Monitor disk usage. On a volume that fills up, Fjall will fail writes and the server will stop accepting new work.

### Write-buffer saturation (distinct from disk-full)

Fjall also halts writes when its in-memory write buffer (the memtable) saturates — independent of free disk. Under a burst of writes faster than the flush workers can drain, you'll see `write halt because of write buffer saturation` in the log even with plenty of disk free. Gearwork opens the keyspace with a 512 MiB write buffer and 4 flush workers to give that headroom, and runs the engine on its own runtime so a stall doesn't take the HTTP server down (see [Engine isolation](#engine-isolation)). There is currently no metric for write-buffer size on `/metrics`, so this condition is visible in the logs but not yet scrapeable.

## Logging

Set the `RUST_LOG` environment variable. The most useful targets:

```bash
# Recommended for production
RUST_LOG=gearwork=info

# More detail on the engine
RUST_LOG=gearwork=info,gearwork_engine=debug

# Everything (very verbose)
RUST_LOG=debug

# Silence background noise
RUST_LOG=gearwork=info,hyper=warn,tower=warn
```

Log output is structured (key=value pairs) and goes to stderr.

## Dead-letter queue

Activities that fail with `unknown-activity` (no definition found) — and tasks that exhaust their retries — are pushed to `gw-errors`. **Peek** it (don't `/poll`, which would lease and consume the evidence):

```bash
curl localhost:8080/queues/gw-errors \
  -H "Authorization: Bearer your-token"
```

The response is `{"tasks": [...], "next_cursor": ...}`; each task's payload includes the activity name and args that were attempted. Check for typos in workflow source or missing activity definitions. Once fixed, requeue a task to a live queue:

```bash
curl -X POST localhost:8080/queues/gw-errors/<task_id>/requeue \
  -H "Authorization: Bearer your-token" \
  -H "content-type: application/json" \
  -d '{"queue": "email"}'
```

## Stuck workflows

A workflow stuck in `suspended` has pending activities that haven't completed. Common causes:

1. **No workers polling the queue** — Check `gearwork_queue_depth` metrics. Start or fix workers.
2. **Workers posting to wrong activity ID** — Check worker logs for `409` responses.
3. **Schedule timeout not set** — Without `schedule_timeout_seconds`, a queue with no workers hangs indefinitely. Set it to get a fast failure.
4. **Subprocess or HTTP activity timing out** — Check `timeout_seconds` in the definition. The default is not infinite, but may be longer than expected.

To manually cancel a stuck workflow:

```bash
curl -X POST localhost:8080/executions/<id>/cancel \
  -H "Authorization: Bearer your-token" \
  -H "content-type: application/json" \
  -d '{"reason": "Manually cancelled — worker was misconfigured"}'
```

## Deployment

Gearwork is a single binary with no runtime dependencies. Deploy it like any other Rust binary:

```bash
scp ./target/release/gearwork user@host:/usr/local/bin/
```

The binary is statically linked (no glibc dependency if built with `musl`). Use `devenv.nix` for a reproducible build environment.

## Version upgrades

There is no migration tooling yet. The storage format may change between versions. Before upgrading:

1. Stop the server
2. Back up `data_dir`
3. Deploy the new binary
4. Start the server

If the new version cannot read the old data format, it will fail at startup with a clear error — it will not silently corrupt data.
