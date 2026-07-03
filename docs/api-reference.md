# HTTP API Reference

All endpoints except `/healthz` require a bearer token when `api_token` is set in config — including `/metrics`. Pass it as `Authorization: Bearer <token>`. A missing or malformed header returns `401` with body `{"error": "missing or invalid Authorization header"}`.

All request and response bodies are JSON. Dates are RFC3339 strings. Error responses have the shape `{"error": "<message>"}`.

---

## Workflows

### Register workflow definitions

```
POST /workflows
```

Parses the source for `defworkflow` forms and registers each one. Returns the list of registered names.

**Request:**

```json
{
  "source": "(defworkflow greet [who] (run-activity :name \"gw/echo\" :args {:hello who}))",
  "workflow_id": "greet",
  "deadline_seconds": 3600
}
```

| Field | Required | Description |
|---|---|---|
| `source` | Yes | Trongoscript source |
| `workflow_id` | No | Names the one-shot run when the source has no `defworkflow` (defaults to `"adhoc"`); ignored otherwise |
| `deadline_seconds` | No | Default deadline for runs that don't specify their own |

**Response 201:**

```json
{"registered": ["greet"]}
```

If the source contains **no** `defworkflow` form, it is run once instead of registered (there is no separate `run` flag). In that case the response is an `execution_id`:

```json
{"execution_id": "e1536d75-e258-411e-9f2e-7fc4a60eaf5f"}
```

---

### Start a named workflow run

```
POST /workflows/:name/runs
```

**Request:**

```json
{
  "args": {"user-id": 42, "plan": "pro"},
  "deadline_seconds": 7200
}
```

`args` is a JSON object whose keys are bound to workflow parameters. `deadline_seconds` overrides the definition's value.

**Response 201:**

```json
{"execution_id": "e1536d75-e258-411e-9f2e-7fc4a60eaf5f"}
```

---

## Executions

### List executions

```
GET /executions
```

Query parameters:

| Parameter | Description |
|---|---|
| `status` | Filter by status: `running`, `suspended`, `completed`, `failed`, `cancelled` |
| `workflow` | Filter by workflow name |
| `batch_id` | Filter to members of a batch |
| `limit` | Page size (default 50, clamped to 1–500) |
| `cursor` | Opaque pagination cursor from a previous response |

**Response 200:**

```json
{
  "executions": [
    {
      "execution_id": "e1536d75-...",
      "workflow_id": "greet",
      "status": "completed",
      "created_at": "2026-06-12T10:00:00Z",
      "updated_at": "2026-06-12T10:00:01Z"
    }
  ],
  "next_cursor": "opaque-cursor-string"
}
```

Summary rows carry `created_at` and `updated_at` (not `started_at`/`completed_at`), and do **not** include the `result` — fetch a single execution for that. `error` appears only on failed rows. `next_cursor` is absent when there are no more pages.

---

### Get execution

```
GET /executions/:id
```

**Response 200:**

```json
{
  "execution_id": "e1536d75-...",
  "workflow_id": "greet",
  "status": "completed",
  "result": {"hello": "ada"}
}
```

`status` values: `running`, `suspended`, `completed`, `failed`, `cancelled`.

The body has exactly these fields: `execution_id`, `workflow_id`, `status`, and — when present — `result` and `error`. There are no `started_at`/`completed_at` timestamps here. `result` appears only when `status` is `completed`; `error` appears only when `status` is `failed` (the key is omitted otherwise, not set to `null`).

---

### Wait for completion

```
GET /executions/:id/wait
```

Long-polls until the execution reaches a terminal state (`completed`, `failed`, or `cancelled`), then returns the same body as `GET /executions/:id`. The wait is bounded by the `timeout_seconds` query parameter (default 30, clamped to 1–60). On timeout it returns `202` with the current execution view (without a `result`) — poll again.

---

### Cancel execution

```
POST /executions/:id/cancel
```

**Request (optional):**

```json
{"reason": "User requested cancellation"}
```

**Response 202:** Cancellation queued — `{"status": "cancelling"}`.

**Response 200:** The execution is already `cancelled` — `{"status": "cancelled"}` (cancel is idempotent).

**Response 409:** The execution already finished (`completed` or `failed`); it cannot be cancelled.

---

### Named results

```
GET /executions/:id/results
```

Lists all named results saved by `save-result` / `append-result` forms.

```
GET /executions/:id/results/:name
```

Returns a single named result. `save-result` / `append-result` name results with their `:key`, so `:name` here is that key.

---

### Activities of an execution

```
GET /executions/:id/activities
```

Returns every activity invocation for the execution.

**Response 200:**

```json
{
  "execution_id": "e1536d75-...",
  "activities": [
    {
      "activity_id": "a7f2c3d1-...",
      "execution_id": "e1536d75-...",
      "name": "send-email",
      "args": {"to": "ada@example.com"},
      "status": "completed",
      "scheduled_at": "2026-06-12T10:00:00Z",
      "updated_at": "2026-06-12T10:00:01Z",
      "log_id": "l9a8b..."
    }
  ]
}
```

Activity `status` values are `scheduled`, `running`, `completed`, `failed` — a separate vocabulary from execution status. `log_id` is present only when the activity has a log. `parent_id`, present on activities a `pmap` (or other parent form) spawned, points at the parent's activity id — see [Pmap / parent progress](#pmap--parent-progress).

---

## Worker API

Workers implement three calls: poll for a task, heartbeat to extend the lease, then complete or fail.

### Poll for a task

```
GET /queues/:queue/poll
```

Long-polls up to 20 seconds. Returns a task if one is available, `204` if the queue is empty at timeout.

**Response 200:**

```json
{
  "activity_id": "a7f2c3d1-...",
  "execution_id": "e1536d75-...",
  "name": "send-email",
  "args": {"to": "ada@example.com", "subject": "Hello"},
  "lease_seconds": 60,
  "lease_expires_at": "2026-06-12T10:01:00Z"
}
```

The server always stamps in `lease_seconds` and `lease_expires_at`. Other fields (such as an `attempt` count) are only present if the enqueued task payload already carries them — do not rely on `attempt` being set.

**Response 204:** Queue empty.

### Peek a queue (non-consuming)

```
GET /queues/:queue
```

Lists tasks waiting in the queue **without** leasing them — for inspecting backlog or the `gw-errors` dead-letter queue. Query parameters: `limit` (default 50, clamped to 1–200) and `cursor` (a nanosecond timestamp from a prior `next_cursor`).

**Response 200:**

```json
{
  "tasks": [
    {
      "activity_id": "a7f2c3d1-...",
      "execution_id": "e1536d75-...",
      "enqueued_at_nanos": 1718186400000000000,
      "payload": {"name": "send-email", "args": {"to": "ada@example.com"}}
    }
  ],
  "next_cursor": 1718186400000000001
}
```

There is no `depth` count — count the `tasks` you page through, or watch `gearwork_queue_depth` on `/metrics`.

### Requeue a task

```
POST /queues/:queue/:task_id/requeue
```

Moves a waiting task back into a queue — typically to recover a task from `gw-errors` after fixing the underlying problem. The optional body chooses the destination; it defaults to the source queue.

**Request (optional):**

```json
{"queue": "email"}
```

**Response 200:**

```json
{"activity_id": "a7f2c3d1-...", "queue": "email"}
```

**Response 404:** No such task in the source queue.

---

### Heartbeat

```
POST /activities/:id/heartbeat
```

Extends the worker's lease. The response carries the new expiry and tells the worker whether the execution has been cancelled.

**Response 200:**

```json
{"expires_at": "2026-06-12T10:02:00Z", "cancelled": false}
```

If `cancelled` is `true`, the worker should stop and not post a result.

**Response 404:** No active lease for this activity (never leased, or already reclaimed).

**Response 409:** Lease expired.

---

### Complete

```
POST /activities/:id/complete
```

**Request:**

```json
{"result": {"charge_id": "ch_123", "amount": 4200}}
```

**Response 200:** Result accepted.

**Response 409:** Lease expired. The execution has already moved on (the worker was presumed dead). Discard the result.

---

### Fail

```
POST /activities/:id/fail
```

**Request:**

```json
{
  "error": {
    "type": "card-declined",
    "message": "Card ending in 4242 was declined.",
    "details": {"decline_code": "insufficient_funds"}
  }
}
```

`details` is optional.

**Response 200:** Failure recorded. The engine applies the retry policy.

**Response 409:** Lease expired.

---

## Activities

### List activities

```
GET /activities
```

Lists activity invocations across all executions. Query parameters: `execution_id`, `name`, `status` (`scheduled`/`running`/`completed`/`failed`), `limit` (default 50, max 500), `cursor`.

**Response 200:**

```json
{
  "activities": [
    {
      "activity_id": "a7f2c3d1-...",
      "parent_id": "9b0e1a44-...",
      "execution_id": "e1536d75-...",
      "name": "send-email",
      "args": {"to": "ada@example.com"},
      "status": "completed",
      "scheduled_at": "2026-06-12T10:00:00Z",
      "updated_at": "2026-06-12T10:00:01Z"
    }
  ],
  "next_cursor": "opaque-cursor-string"
}
```

`parent_id` is present only on activities spawned by a parent form. A `pmap` stamps each `run-activity` it expands with its own id, so every child of one `pmap` shares a `parent_id`. Top-level activities omit the field.

### Pmap / parent progress

```
GET /activities/:id/progress
```

Folds the activities spawned by one parent form (typically a `pmap`) into a status summary in a single pass — the per-pmap, in-progress view. `:id` is the parent activity's id (the `parent_id` carried by its children). A parent with no children indexed yet returns zeroed counts rather than `404`.

**Response 200:**

```json
{
  "parent_id": "9b0e1a44-...",
  "execution_id": "e1536d75-...",
  "name": "send-email",
  "total": 100,
  "scheduled": 12,
  "running": 30,
  "completed": 55,
  "failed": 3,
  "fraction_done": 0.58
}
```

`scheduled + running + completed + failed == total`. `fraction_done` is `(completed + failed) / total`, the share of children in a terminal state (`0.0` when nothing is indexed yet).

### List a parent's children

```
GET /activities/:id/children
```

Lists the individual child activities behind a `progress` summary, in activity-id order. Same `ActivityView` shape as `GET /activities`. Not paginated — a parent's fan-out is bounded.

### Append to an activity log

```
POST /activities/:id/log
```

Appends to the activity's log. The request body is raw `text/plain` (not JSON). Returns `200` with `{"log_id": "..."}`.

### Read an activity log

```
GET /activities/:id/log
```

Returns the accumulated log as `text/plain`, or `404` if the activity has no log.

---

## Batches

### Start a batch

```
POST /batches
```

Starts one execution per item, all sharing the caller-supplied `batch_id`.

**Request:**

```json
{
  "batch_id": "orders-2026-06-12",
  "workflow_name": "process-order",
  "items": [
    {"order-id": 1},
    {"order-id": 2},
    {"order-id": 3}
  ],
  "deadline_seconds": 7200
}
```

| Field | Required | Description |
|---|---|---|
| `batch_id` | Yes | Caller-supplied batch identifier (the server does not generate it) |
| `workflow_name` | Yes | Registered workflow to run for each item |
| `items` | Yes | Array of arg maps — one run per element, each bound like a single run's `args` |
| `deadline_seconds` | No | Per-run end-to-end deadline |

**Response 201:**

```json
{
  "batch_id": "orders-2026-06-12",
  "execution_ids": ["e1...", "e2...", "e3..."]
}
```

---

### Get batch status

```
GET /batches/:batch_id
```

**Response 200:**

```json
{
  "batch_id": "b4c8e2f1-...",
  "total": 3,
  "running": 1,
  "suspended": 0,
  "completed": 2,
  "failed": 0,
  "cancelled": 0
}
```

---

### Get batch results

```
GET /batches/:batch_id/results
```

Returns a bare JSON array of `{"execution_id": ..., "result": ...}` for the batch's **completed** executions only. This endpoint takes no query parameters and is not caller-paginated — it returns the full set.

```json
[
  {"execution_id": "e1...", "result": {"status": "shipped"}},
  {"execution_id": "e2...", "result": {"status": "shipped"}}
]
```

---

## Cron

### Create a schedule

```
POST /crons
```

**Request:**

```json
{
  "name": "daily-report",
  "workflow_name": "generate-report",
  "schedule": "0 6 * * *",
  "args": {"format": "pdf"},
  "deadline_seconds": 3600,
  "enabled": true
}
```

`schedule` accepts 5-, 6-, or 7-field cron expressions (see [Cron Schedules](cron.md)). `args` are passed to each triggered run. Re-posting an existing `name` overwrites it.

**Response 201** — the full schedule record (there is no `next_fire_at`):

```json
{
  "name": "daily-report",
  "workflow_name": "generate-report",
  "schedule": "0 6 * * *",
  "args": {"format": "pdf"},
  "enabled": true,
  "deadline_seconds": 3600
}
```

---

### List schedules

```
GET /crons
```

**Response 200** — a bare array of schedule records (not wrapped in a `crons` object):

```json
[
  {
    "name": "daily-report",
    "workflow_name": "generate-report",
    "schedule": "0 6 * * *",
    "args": {"format": "pdf"},
    "enabled": true,
    "deadline_seconds": 3600
  }
]
```

---

### Get a schedule

```
GET /crons/:name
```

Returns a single schedule record, or `404` if none exists by that name.

---

### Delete a schedule

```
DELETE /crons/:name
```

**Response 204**

---

### Manually trigger a schedule

```
POST /crons/:name/trigger
```

Fires the cron immediately, starting one execution with the schedule's configured args.

**Response 201:**

```json
{"cron_name": "daily-report", "execution_id": "e1536d75-..."}
```

---

## Operations

### Health check

```
GET /healthz
```

Always returns `200` when the process is up. No authentication required.

**Response 200:**

```json
{"status": "ok"}
```

---

### Metrics

```
GET /metrics
```

Prometheus text format. `/metrics` is behind the bearer token. Emitted metrics:

| Metric | Type | Labels | Description |
|---|---|---|---|
| `gearwork_executions` | gauge | `status` | Executions in each status |
| `gearwork_activity_dispatches_total` | counter | `name`, `tier` | Activities dispatched |
| `gearwork_activity_completions_total` | counter | | Activities completed |
| `gearwork_activity_failures_total` | counter | `name`, `error_type` | Activities failed |
| `gearwork_activity_duration_seconds` | histogram | `name` | Activity wall time |
| `gearwork_activity_rate_limited_total` | counter | `name` | Dispatches deferred by a rate limit |
| `gearwork_activity_concurrency_limited_total` | counter | `name` | Dispatches deferred by a concurrency limit |
| `gearwork_queue_depth` | gauge | `queue` | Tasks waiting in each queue |
| `gearwork_leases_outstanding` | gauge | | Active worker leases |
| `gearwork_lease_reclaims_total` | counter | | Leases reclaimed after expiry |
| `gearwork_schedule_timeouts_total` | counter | | Tasks failed for waiting unleased too long |
| `gearwork_timer_wheel_size` | gauge | | Pending timer entries |
| `gearwork_engine_channel_queued` | gauge | | Engine event backlog |
| `gearwork_history_appends_total` | counter | | Events appended to the history log |
| `gearwork_cron_fires_total` | counter | `name` | Cron firings |
| `gearwork_cron_errors_total` | counter | `name` | Cron firings that failed to start a run |

---

## Status codes

| Code | Meaning |
|---|---|
| 200 | Success |
| 201 | Created (workflow registered, run/batch/cron started, schedule created) |
| 202 | Accepted (async operation queued) |
| 204 | Empty / no content |
| 400 | Bad request (parse error, validation failure) |
| 401 | Missing or invalid bearer token |
| 404 | Not found |
| 409 | Conflict (lease expired, execution already terminal, etc.) |
| 500 | Internal error |
| 503 | Engine unavailable — the runtime is not accepting work (e.g. during startup or a store stall) |
