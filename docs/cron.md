# Cron Schedules

Gearwork can start workflow executions on a recurring schedule. Cron schedules are durable — they survive restarts, and a firing missed while the server was down runs once immediately on restart (see [Missed firings](#missed-firings)).

## Creating a schedule

```
POST /crons
```

```json
{
  "name": "daily-report",
  "workflow_name": "generate-report",
  "schedule": "0 6 * * *",
  "args": {"format": "pdf", "recipients": ["ops@example.com"]},
  "deadline_seconds": 3600,
  "enabled": true
}
```

| Field | Required | Description |
|---|---|---|
| `name` | Yes | Unique schedule identifier. Re-posting an existing name overwrites it. |
| `workflow_name` | Yes | Name of the registered workflow to run |
| `schedule` | Yes | Cron expression (5, 6, or 7 fields — see below) |
| `args` | No | Arguments passed to each triggered run. Defaults to `{}`. |
| `deadline_seconds` | No | End-to-end deadline for each triggered run |
| `enabled` | No | Default `true`. Set `false` to register the schedule without arming it. |

**Response 201** — the full schedule record (there is no `next_fire_at` field):

```json
{
  "name": "daily-report",
  "workflow_name": "generate-report",
  "schedule": "0 6 * * *",
  "args": {"format": "pdf", "recipients": ["ops@example.com"]},
  "enabled": true,
  "deadline_seconds": 3600
}
```

## Cron expression format

Schedules are parsed by the [`cron`](https://crates.io/crates/cron) crate, which accepts 5, 6, or 7 fields:

- **5 fields** — `minute hour day-of-month month day-of-week`. Gearwork promotes this to `0 {expr} *` (seconds fixed at 0, every year).
- **6 fields** — a leading seconds field: `second minute hour day-of-month month day-of-week`. Promoted to `{expr} *`.
- **7 fields** — also a trailing year: `second minute hour day-of-month month day-of-week year`.

Field semantics follow the `cron` crate (named days like `MON`, ranges, `*/n` steps). Day-of-week is `0`–`6` with Sunday at `0`/`7`.

```
# Every day at 6am
0 6 * * *

# Every hour
0 * * * *

# Every 15 minutes
*/15 * * * *

# Every Monday at 9am
0 9 * * 1

# First day of each month at midnight
0 0 1 * *

# Every 30 seconds (6-field form with a leading seconds column)
*/30 * * * * *
```

## Listing and deleting

```
GET /crons
```

Returns a JSON array of schedule records (the same shape as the create response). The array is bare — not wrapped in a `{"crons": [...]}` object.

```
GET /crons/:name
```

Returns a single schedule record, or `404` if no schedule by that name exists.

```
DELETE /crons/:name
```

Removes the schedule and responds `204 No Content`. Any already-armed timer fires harmlessly (it finds no schedule and is skipped). Already-running executions are not affected.

## Manual trigger

```
POST /crons/:name/trigger
```

Fires the schedule immediately, starting one execution with the schedule's configured `args` and `deadline_seconds`. Does not affect the regular schedule — the next scheduled firing happens at the normal time.

**Response 201:**

```json
{"cron_name": "daily-report", "execution_id": "e1536d75-..."}
```

## How cron firing works

The schedule's next fire time is computed when the schedule is created and stored in the timer wheel. When the timer fires:

1. A new execution starts for the configured workflow with the configured args
2. The next fire time is computed and a new timer is inserted

The two steps happen atomically. There is no case where a schedule fires without arming the next firing.

## Missed firings

A schedule's next firing is a durable timer in the event log. If the server is down when that time passes, the timer is recovered at startup as *already due* and fires once, immediately. That single firing then arms the next one for the current time. So one run is started to cover the outage, regardless of how many intervals were skipped — Gearwork does not backfill every missed interval.

Note: this recovery depends on the next-fire timer having been persisted before shutdown. A schedule created with `"enabled": false` is recorded but not armed, so it has no timer to recover.

## Disabling a schedule

Schedules can be disabled by deleting and recreating them with `"enabled": false`, or by deleting them entirely. There is no separate enable/disable endpoint.

## Cron and deadlines

Each triggered execution can have an end-to-end deadline:

```json
{
  "name": "nightly-cleanup",
  "workflow_name": "cleanup-old-records",
  "schedule": "0 2 * * *",
  "deadline_seconds": 7200
}
```

If the cleanup run is still in flight when the 2-hour deadline passes, it fails with `deadline-exceeded`. The next nightly run still starts at 2am the following day.

## Example: scheduled data export

```bash
# Register the workflow
curl -X POST localhost:8080/workflows \
  -H 'content-type: application/json' \
  -d '{
    "source": "(defworkflow export-data [dest format] (run-activity :name \"export\" :args {:dest dest :format format}))"
  }'

# Create the cron schedule
curl -X POST localhost:8080/crons \
  -H 'content-type: application/json' \
  -d '{
    "name": "weekly-export",
    "workflow_name": "export-data",
    "schedule": "0 3 * * 0",
    "args": {"dest": "s3://my-bucket/exports/", "format": "parquet"},
    "deadline_seconds": 14400
  }'

# Check the schedule
curl localhost:8080/crons

# Trigger manually for testing
curl -X POST localhost:8080/crons/weekly-export/trigger

# Clean up
curl -X DELETE localhost:8080/crons/weekly-export
```
