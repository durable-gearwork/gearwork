# Worker Protocol

A worker is any process that polls a queue, performs work, and posts results. Workers are language-agnostic — they talk HTTP. This document specifies exactly what a conforming worker must do.

## Overview

```
Worker                          Gearwork
  │                                │
  │── GET /queues/:queue/poll ─────>│ (long-poll, up to 20s)
  │<── 200 task + lease ───────────│
  │                                │
  │  (do the work)                 │
  │                                │
  │── POST /activities/:id/heartbeat ──>│ (optional, extend lease)
  │<── 200 {expires_at, cancelled} ─│
  │                                │
  │── POST /activities/:id/complete ──>│
  │<── 200 ────────────────────────│
```

Or on failure:

```
  │── POST /activities/:id/fail ───>│
  │<── 200 ────────────────────────│
```

## Step 1: Poll

```
GET /queues/:queue/poll
```

Long-polls up to 20 seconds. Workers should poll in a loop, backing off on `204` responses.

**Response 200 (task available):**

```json
{
  "activity_id": "a7f2c3d1-4b5e-6f78-9a0b-c1d2e3f4a5b6",
  "execution_id": "e1536d75-e258-411e-9f2e-7fc4a60eaf5f",
  "name": "send-email",
  "args": {
    "to": "ada@example.com",
    "subject": "Welcome!",
    "body": "..."
  },
  "lease_seconds": 60,
  "lease_expires_at": "2026-06-12T10:01:00Z"
}
```

**Response 204:** Queue empty. Wait briefly (1–5 seconds) and poll again.

The server always sets `lease_seconds` and `lease_expires_at`. It does **not** add an `attempt` field — only fields already in the enqueued payload are present. Because a lapsed lease re-enqueues the **same** `activity_id`, a worker may legitimately see the same task more than once; make activity handlers idempotent (key off `activity_id`) rather than relying on an attempt counter.

## Step 2: Do the work

The `args` field contains the workflow-supplied arguments. Parse them and execute the activity's logic.

The lease timer starts from the moment the `200` was returned. If the work will take longer than `lease_seconds`, send heartbeats (see step 2a).

## Step 2a: Heartbeat (optional but recommended for long work)

```
POST /activities/:id/heartbeat
Content-Type: application/json

{}
```

Send this before the lease expires to extend it. Rule of thumb: heartbeat at `lease_seconds / 2` intervals.

**Response 200:**

```json
{"expires_at": "2026-06-12T10:02:00Z", "cancelled": false}
```

`expires_at` is the new lease deadline. If `cancelled` is `true`, the workflow has been cancelled — stop work and do not post a result.

**Response 404:** No active lease for this activity (it was never leased, or already reclaimed). Stop.

**Response 409:** Lease expired. The engine has already presumed this worker dead and moved on. Discard the result and stop.

## Step 3a: Complete

```
POST /activities/:id/complete
Content-Type: application/json

{"result": <any JSON value>}
```

`result` is any JSON value. The workflow receives it as the return value of `run-activity`.

**Response 200:** Accepted. The engine resumes the workflow.

**Response 409:** Lease expired. The result was too late; discard it.

## Step 3b: Fail

```
POST /activities/:id/fail
Content-Type: application/json

{
  "error": {
    "type": "card-declined",
    "message": "Card ending in 4242 was declined.",
    "details": {"decline_code": "insufficient_funds"}
  }
}
```

`type` is required. It's the error type string the workflow can match against in `:non-retryable`.

`details` is optional — any JSON object.

**Response 200:** Failure recorded. The engine applies the retry policy. If retries remain, the task will reappear in the queue. If not, the workflow receives an error literal.

**Response 409:** Lease expired.

## Lease semantics

A lease is a commitment: "this worker is alive and making progress." It is not a transaction or a lock.

- Multiple workers may poll the same queue. Each gets a different task.
- A lapsed lease does not corrupt state — it triggers a `worker-lost` failure, which goes through the retry policy normally.
- A `409` on complete/fail means the engine has moved on. Do not retry the HTTP call. The result has been discarded.

## Lease expiry and retry

When a lease lapses, the engine:

1. Records a `worker-lost` failure for the activity
2. Applies the retry policy
3. If retries remain: re-enqueues the task under the same `activity_id`
4. If exhausted: injects an error literal into the workflow at that activity's position

The re-enqueued task appears to the next polling worker as a normal task with the same `activity_id` — which is why handlers must be idempotent.

## Cancellation during work

The only way a worker learns about cancellation is through a heartbeat response with `{"cancelled": true}`. There is no push notification.

Workers that don't heartbeat will not learn about cancellation until the lease lapses. Design long-running activities to heartbeat regularly if cancellation responsiveness matters.

## Dead-letter queue

Activities with no matching definition fail immediately with `unknown-activity` (non-retryable), and the task is pushed to the reserved `gw-errors` queue. Tasks that exhaust their retries land there too.

Inspect it with the non-consuming **peek**, not `/poll` — polling would lease and consume the evidence like ordinary work:

```
GET /queues/gw-errors
```

That returns `{"tasks": [...], "next_cursor": ...}` (see the [API reference](api-reference.md#peek-a-queue-non-consuming)). Once you've fixed the underlying definition, move a task back to a live queue with:

```
POST /queues/gw-errors/:task_id/requeue
Content-Type: application/json

{"queue": "email"}
```

Use this for debugging and recovery, not normal operation. Queue names starting with `gw-` are reserved for the engine.

## Worker implementation sketch (pseudocode)

```python
def run_worker(queue, handler):
    while True:
        task = poll(f"/queues/{queue}/poll")
        if task is None:
            sleep(2)
            continue

        activity_id = task["activity_id"]

        def heartbeat_loop():
            interval = task["lease_seconds"] / 2
            while not done:
                sleep(interval)
                resp = heartbeat(activity_id)
                if resp["cancelled"]:
                    raise CancelledError()

        try:
            threading.Thread(target=heartbeat_loop, daemon=True).start()
            # handler must be idempotent — key off activity_id, not an attempt count
            result = handler(task["name"], task["args"], activity_id)
            complete(activity_id, result)
        except CancelledError:
            pass  # don't post anything
        except ActivityError as e:
            fail(activity_id, e.type, e.message, e.details)
        except LeaseExpired:
            pass  # 409 — too late
        finally:
            done = True
```

## Minimal worker example (curl)

```bash
#!/bin/bash
QUEUE="email"
BASE="http://localhost:8080"

while true; do
  TASK=$(curl -sf "$BASE/queues/$QUEUE/poll")
  
  if [ $? -ne 0 ] || [ -z "$TASK" ]; then
    sleep 2
    continue
  fi

  ID=$(echo "$TASK" | jq -r .activity_id)
  ARGS=$(echo "$TASK" | jq .args)

  # Do the work
  TO=$(echo "$ARGS" | jq -r .to)
  sendmail -t <<EOF
To: $TO
Subject: $(echo "$ARGS" | jq -r .subject)

$(echo "$ARGS" | jq -r .body)
EOF

  if [ $? -eq 0 ]; then
    curl -sf -X POST "$BASE/activities/$ID/complete" \
      -H 'content-type: application/json' \
      -d '{"result": {"sent": true}}'
  else
    curl -sf -X POST "$BASE/activities/$ID/fail" \
      -H 'content-type: application/json' \
      -d "{\"error\": {\"type\": \"send-failed\", \"message\": \"sendmail exited non-zero\"}}"
  fi
done
```
