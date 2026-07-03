# Architecture

Gearwork collapses what most durable-execution systems split across three layers — execution engine, state store, and workflow runtime — into a single Rust process with embedded storage. This document describes how the pieces fit together.

## The four crates

```
gearwork              Binary: config, startup, signal handling
gearwork-api          HTTP server (Axum): submission, status, worker polling
gearwork-engine       Partial evaluator, dispatch, timers, retries, runtime
gearwork-storage      Fjall-backed event-sourced storage
```

Each crate has a clear owner and direction of dependency: `gearwork` depends on everything; `gearwork-api` and `gearwork-engine` depend on `gearwork-storage`; storage depends on nothing above it. The workflow language (`external/trongoscript`) is a path dependency shared by the engine.

## Startup sequence

`main.rs` wires subsystems in a fixed order:

1. Parse config (TOML + CLI flags)
2. Open Fjall keyspace at `data_dir` (with a 512 MiB write buffer and 4 flush workers — see [Operations](operations.md))
3. Load activity definitions into an `ActivityRegistry`
4. Create the memo store (OpenDAL-backed cache) and the rate limiter
5. Create `ActivityDispatcher` (routes tasks to executors)
6. Rebuild the timer wheel from the event log
7. Spawn the engine event loop on its **own dedicated Tokio runtime, on a separate OS thread**
8. Spawn the Axum HTTP server on the main runtime
9. Block on SIGTERM/SIGINT, then cancel, join the engine thread, flush storage, exit

Steps 6 and 7 happen before step 8, so the server never accepts traffic until timers are armed and the engine is ready. Running the engine on a separate runtime is deliberate: if the store stalls (e.g. a write-buffer flush), the engine's own threads park while the HTTP workers serving `/healthz` and the API keep responding.

## Core data flow

```
HTTP request
     │
     ▼
gearwork-api
 (validate, persist, send EngineEvent)
     │
     ▼
mpsc channel ──────────────────────────────────────────┐
     │                                                  │
     ▼                                                  │
WorkflowRuntime                                         │
 (receive event, load execution)                        │
     │                                                  │
     ▼                                                  │
partial_eval()                                          │
 (reduce pure expressions)                              │
 (collect side-effecting forms)                         │
     │                                                  │
     ├──────────── builtin/subprocess/http ─────────────┤
     │                (immediate result)                │
     │                                                  │
     └──────────── queue enqueue ───────────────────────┘
                   (suspend until worker posts result)
```

The key invariant: every mutation to execution state goes through the engine event loop via that mpsc channel. The HTTP handlers write events to storage and send a channel message; they don't advance execution state themselves.

## Partial evaluation as the durability mechanism

The central idea: a workflow is an AST. The engine walks it, reduces expressions it can reduce right now, and leaves the rest in place. The residual AST — the part not yet reduced — is persisted to storage after every step.

```
(let [a (fetch-order :id 1)      ; ← not reducible yet
      b (send-receipt :id a)]    ; ← depends on a, also not reducible
  b)
```

After `fetch-order` completes with result `{:id 42 ...}`, the engine substitutes that value and reduces again:

```
(let [b (send-receipt :id {:id 42 ...})]  ; ← now reducible
  b)
```

The engine does not record decisions ("dispatch fetch-order, then send-receipt"). It records *results* ("fetch-order produced this value"). Replaying that log means substituting recorded values back into the tree — which is exactly what running the workflow does. Replay is evaluation. There is no separate replay code path.

## Event sourcing

`gearwork-storage` keeps two representations of every execution:

- **history partition**: append-only log of `WorkflowEvent` records. This is the source of truth.
- **executions partition**: mutable `ExecutionState` record. This is a cache.

The cache holds the residual AST, current status, deadline, and a `PersistedContext` (evaluator variable bindings, RNG state). It exists so the engine does not replay from the first event on every step; it fast-forwards to the current residual and continues.

If the cache and the log disagree, the log wins. In practice the engine always writes both atomically, so disagreement means a crash happened mid-write — the log has the true state.

## The engine event loop

`WorkflowRuntime` owns an mpsc receiver. The rest of the system sends `EngineEvent` variants:

| Event | Sent by |
|---|---|
| `StartExecution` | API: new run |
| `ActivityCompleted` | API: worker posted result |
| `ActivityFailed` | API: worker posted error |
| `TimerFired` | Timer wheel |
| `CancelExecution` | API: cancel request |
| `CronFire` | Timer wheel |
| `ChildWorkflowCompleted` | A child `run-workflow` finished, resuming its parent |

On each event, the runtime:

1. Loads the `ExecutionState` from storage
2. Restores `PersistedContext` into the Trongoscript evaluator
3. Calls `partial_eval()` with the residual AST and any injected result
4. Dispatches newly-ready tasks via `ActivityDispatcher` — `run-activity`, `run-workflow` (child execution), `save-result`/`append-result`, `report-progress`
5. Persists the new residual, context, and updated `ExecutionState`

If all tasks from step 4 have immediate results (builtins, subprocess, HTTP), the engine loops without suspending, reducing the workflow as far as it can go in one pass. That loop is bounded — it yields to the runtime every 64 iterations and caps at 10,000 iterations per turn — so a long synchronous run can't starve the channel or the store's flush workers.

### Incremental residualization

Re-residualizing after every synchronous step once meant re-scanning the whole history each time (O(n²) over a long synchronous run). The runtime now keeps a per-execution `HistoryDigest` that it advances incrementally: each turn reads only the new tail of the history (`read_history_from`) and folds it into the digest, so a step costs O(new events) rather than O(history). The digest is a cache rebuilt from the log, never the source of truth.

## Activity dispatch tiers

`ActivityDispatcher` routes each task to one of four executors based on the activity definition:

| Tier | What runs | When result arrives |
|---|---|---|
| Builtin | Rust closure, in-process | Immediately, same reduction pass |
| Subprocess | Child process, JSON on stdin/stdout | Immediately on process exit |
| HTTP | Outbound HTTP request | Immediately on response |
| Queue | Enqueued to Fjall | Later, when external worker posts result |

Builtin, subprocess, and HTTP results arrive synchronously within the engine tick. Queue results arrive as a future `ActivityCompleted` event.

## Timer wheel

Timers back sleeps, retry backoff, lease expiry, workflow deadlines, and cron scheduling. The wheel is three-level hierarchical:

- Level 0: 256 slots × 10 ms = 2.56 s range
- Level 1: 256 slots × 2.56 s = ~10.9 min range
- Level 2: 512 slots × 10.9 min = ~93 day range
- Overflow: `BTreeMap` for anything beyond ~93 days

Insert and per-tick cost are O(1); the tick loop skips empty spans (`next_event_tick`) so advancing across a far-future gap is cheap. A timer cascades down one level as its slot arrives; it never cascades more than once per level. The wheel is rebuilt from the event log at startup, so durability is the event log's concern, not the wheel's.

## Storage layout (Fjall column families)

| Partition | Content | Access pattern |
|---|---|---|
| `executions` | `ExecutionState` (residual AST, status, deadline) | Read/write per step |
| `history` | `WorkflowEvent` log (append-only) | Append per event; tail-scan for digest |
| `task_queues` | Queued tasks (`q/...`), leases (`l/{id}`), reverse index (`a/...`) | FIFO dequeue by prefix scan |
| `memoization` | Cache *index* (per key: expiry + activity name) | Read on dispatch, write on first result |
| `workflows` | Registered `WorkflowDef` records | Read on run start |
| `results` | Named results from `save-result`/`append-result` | Read/write on demand |
| `cron_schedules` | `CronDef` records | Read at startup, write on create/delete |
| `activity_index` | One `ActivityRecord` per invocation, keyed by activity id | Read/write per dispatch; list endpoints |

There is no separate `leases` partition — leases live under `l/` keys inside `task_queues`. And `memoization` holds only the lightweight index; the actual cached payloads live in the OpenDAL backend (memory, filesystem, or S3), not in Fjall. See [Memoization](memoization.md).

## Metrics and observability

The `GET /metrics` endpoint emits Prometheus text. Counters cover activity dispatches/completions/failures, rate- and concurrency-limited dispatches, cron fires, history appends, and lease reclaims; the `gearwork_executions` gauge breaks executions down by status. Histograms cover activity latency. Gauges track queue depth, outstanding leases, timer wheel size, and engine channel backlog. The full list is in the [API reference](api-reference.md#metrics). `RUST_LOG` controls structured tracing output.
