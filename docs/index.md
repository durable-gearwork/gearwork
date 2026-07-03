# Gearwork Documentation

Gearwork is a single-server durable execution engine. Workflows are written in Trongoscript (a LISP dialect) and run inside one Rust binary with embedded storage — no external database, no service mesh, no separate worker fleet.

## Guides

| Document | What it covers |
|---|---|
| [Architecture](architecture.md) | How the four crates fit together, the event loop, partial evaluation as the durability mechanism, the timer wheel, and storage layout |
| [Workflow Language](workflow-language.md) | Trongoscript syntax, `defworkflow`, `run-activity`, timers, error handling, implicit parallelism |
| [Activities](activities.md) | Subprocess, HTTP, queue, and builtin activity types; retry policy fields; undefined activity names |
| [Worker Protocol](worker-protocol.md) | How external workers poll for tasks, hold leases, heartbeat, and post results |
| [API Reference](api-reference.md) | Every HTTP endpoint: request/response shapes, status codes, pagination |
| [Configuration](configuration.md) | `gearwork.toml` fields, cache backends, activity definition examples |
| [Durability and Recovery](durability.md) | What the event log guarantees, what survives a crash, the residual AST, timer rebuild |
| [Memoization](memoization.md) | Cache keys, TTL, backends, invalidation |
| [Cron Schedules](cron.md) | Creating schedules, cron expression format, manual triggers, missed firings |
| [Operations](operations.md) | Deployment, systemd, backups, metrics, logging, stuck workflows |

## Start here

If you're new to Gearwork, read in this order:

1. **Architecture** — understand the core model (partial evaluation, event sourcing)
2. **Workflow Language** — write your first workflow
3. **Activities** — define what the workflow can call
4. **Configuration** — wire it all together
5. **Worker Protocol** — if you're building a worker in another language
6. **API Reference** — when you need the exact request/response shapes

## Key concepts

**Partial evaluation.** A workflow is an expression tree. The engine reduces the pure parts eagerly and suspends at side effects (`run-activity`, `sleep-until`), persisting the residual tree. Resuming is just continuing to reduce. There is no separate replay code path.

**Implicit parallelism.** Two activities with no data dependency between them are dispatched in the same reduction pass and run concurrently. No annotation required.

**Leases, not transactions.** Queue workers receive a lease when they poll. A lapsed lease triggers a `worker-lost` failure and the retry policy applies normally. A late result returns `409 Conflict`.

**Four activity tiers.** Builtin (in-process Rust), subprocess (JSON on stdin/stdout), HTTP (outbound request), queue (external worker). All present the same interface to the workflow.

**Composition and control.** Workflows can start child workflows (`run-workflow`), record intermediate output (`save-result` / `append-result`) and progress (`report-progress`), memoize activity results (manual `:cache-key` or definition-level `auto_cache`), and gate dispatch with rate limits. Recurring runs are driven by [cron schedules](cron.md), and many at once by [batches](api-reference.md#batches).
