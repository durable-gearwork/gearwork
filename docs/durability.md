# Durability and Recovery

Gearwork provides durable execution: workflows survive process crashes, machine reboots, and arbitrary delays between steps. This document explains the mechanism and what it guarantees.

## The event log

Every decision the engine makes — an activity dispatched, a result received, a timer started — is recorded as an event in an append-only log before it takes effect. The log is the source of truth.

```
WorkflowStarted       { execution_id, workflow, args, started_at }
ActivityScheduled     { activity_id, name, args, attempt }
ActivityLeased        { activity_id, worker_lease }
ActivityCompleted     { activity_id, result }
ActivityFailed        { activity_id, error }
TimerStarted          { timer_id, fire_at }
TimerFired            { timer_id }
ResultSaved           { key, value }        ; save-result
ResultAppended        { key, value }        ; append-result
ProgressReported      { done, total, label }
ChildWorkflowStarted  { child_execution_id }
CronTriggered         { cron_name }
WorkflowCompleted     { result }
WorkflowFailed        { error }
WorkflowCancelled     { reason }
```

(The list is illustrative — see `gearwork-storage`'s `WorkflowEvent` for the exact set.)

Events are appended atomically via Fjall's write-ahead log before the engine acts on them. A crash after writing an event leaves the engine in a consistent state — it will re-process that event on restart. A crash before writing an event means it never happened — nothing to undo.

## The residual AST

Alongside the event log, the engine persists the **residual AST** after every step: the portion of the workflow expression that hasn't been reduced yet, with known results already substituted in.

If the workflow starts as:

```lisp
(let [a (run-activity :name "fetch-user" :args {:id 1})
      b (run-activity :name "send-email" :args {:user a})]
  b)
```

After `fetch-user` completes with `{:id 1 :name "Ada"}`, the persisted residual is:

```lisp
(let [b (run-activity :name "send-email"
                      :args {:user {:id 1 :name "Ada"}})]
  b)
```

Resuming a workflow means loading this residual and continuing to reduce it. There is no "replay from the beginning" — the engine picks up exactly where it left off.

## Context preservation

The engine also persists a `PersistedContext` snapshot alongside the residual: all variable bindings, first-class functions defined by the workflow, enabled language modules, and the RNG state. This ensures that a resumed workflow sees the same environment it would have seen if it had never stopped.

Without this, a variable bound early in a workflow could be lost across a restart.

## Timer durability

Timers back sleeps, retry delays, lease expiry, and workflow deadlines. They are in-memory structures (the timer wheel) for O(1) performance, but they are durable via the event log.

On startup, `rebuild_wheel` reconstructs **four** families of timer from storage, not just sleeps:

1. **Sleeps** — `TimerStarted` events with no matching `TimerFired`.
2. **Workflow deadlines** — re-armed for executions still in flight.
3. **Lease expiries** — recomputed for every outstanding lease.
4. **Schedule timeouts** — recomputed from each queued task's enqueue timestamp.

Each reconstructed entry is inserted into the wheel; any whose `fire_at` is already in the past is fired immediately. A sleep that should have elapsed while the server was down fires on restart, waking the workflow immediately — the workflow sees no gap.

## What survives a crash

| State | Survives? | Mechanism |
|---|---|---|
| Workflow definitions | Yes | Stored in `workflows` partition |
| Execution state (residual AST) | Yes | Written to `executions` after every step |
| Event history | Yes | Append-only `history` partition, Fjall WAL |
| Pending queue tasks | Yes | Stored in `task_queues` partition |
| Active leases | Yes | Stored under `l/` keys in `task_queues`; expiry re-armed on restart |
| Pending timers | Yes | Rebuilt from event log on startup |
| Cron schedules | Yes | Stored in `cron_schedules`; next fire re-armed |
| In-flight subprocess/HTTP | No (retried) | These run in-process; they restart |
| Cache index (`memoization`) | Yes | Durable Fjall partition (expiry + name per key) |
| Memoized payloads (memory) | No | Memory backend, gone on restart |
| Memoized payloads (filesystem/S3) | Yes | Persisted outside the process |

Note the split: the `memoization` partition (the index) is durable, but with the memory backend the *payloads* are not — so after a restart the index can name a key whose value is gone. The lookup treats that as a miss and re-runs the activity.

## In-flight activities at crash time

Subprocess and HTTP activities run synchronously in the engine process. If the process dies mid-execution, the activity is in an indeterminate state — the side effect may or may not have taken effect. The engine does not know.

On restart, the engine sees the `ActivityScheduled` event without a corresponding `ActivityCompleted` or `ActivityFailed`. It re-dispatches the activity (increments the attempt counter). The retry policy applies normally.

This is why activity implementations should be idempotent when retryable. For non-idempotent operations, use `:non-retryable` error types aggressively so the workflow can handle the error explicitly rather than silently retrying a side effect that may have already taken place.

## Queue tasks at crash time

Queue tasks are in Fjall. They survive a crash with no special handling. Leases survive too (under `l/` keys in `task_queues`). On restart, the engine re-arms all lease expiry timers; a worker whose lease was active at crash time will find its heartbeat returning `409` once the original lease expires.

## Durability boundaries

Gearwork provides **local-disk durability** via Fjall's write-ahead log. The guarantees are:

- An appended event will not be lost as long as the disk does not fail
- A crash mid-write leaves the last partial entry unreadable; Fjall recovers by discarding it

For machine-level durability (disk failure, hardware loss), put the `data_dir` on replicated storage (e.g. an EBS volume with replication, a ZFS mirror, a DRBD pair) or run a warm standby that syncs the data directory and can be promoted. Gearwork does not provide built-in replication.

## Testing durability

The e2e test suite includes a `recovery_test.rb` that:

1. Starts a Gearwork server
2. Submits a workflow with a queue activity (so it suspends)
3. Kills the server with SIGKILL (no graceful shutdown)
4. Restarts the server
5. Posts the activity result
6. Verifies the workflow completes correctly

This is the minimum meaningful durability test. A more thorough test would kill and restart between every step of the workflow.
