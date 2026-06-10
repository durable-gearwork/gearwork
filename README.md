# Gearwork

A single-binary durable execution engine for Rust applications, using a LISP-flavored workflow language and embedded storage — no external database required.

---

Distributed systems promise resilience, but the infrastructure to achieve it often comes with substantial overhead. Temporal and Cadence are powerful, but they require Cassandra or PostgreSQL clusters, gRPC service meshes, and separate worker pools just to run a workflow. You spend as much time operating the orchestration layer as you do writing application logic. Gearwork takes a different approach: it collapses the execution engine, the state store, and the workflow runtime into a single Rust binary. You get durable execution semantics — retries, timers, activity isolation, crash recovery — without the distributed infrastructure.

This is a deliberate trade-off. Gearwork is not trying to replace Temporal for systems that need horizontal scaling across dozens of nodes. It is designed for the large class of problems where a single reliable server is sufficient and operational simplicity matters.

---

## Features

- **Embedded storage via Fjall** — Gearwork uses Fjall, a pure-Rust LSM-tree storage engine, as its default persistence layer. There is no external database to provision, replicate, or back up separately. Your workflow event history lives in the same process.

- **Trongoscript workflow language** — Workflows are written in Trongoscript, a homoiconic LISP dialect. Because a workflow is an AST that can be walked, rewritten, and serialized, the engine can pause execution mid-workflow by persisting the residual expression tree. This is not a convention layered on top of a general-purpose language — it is a structural property of the representation.

- **Partial evaluation over blocking** — Instead of blocking a thread waiting for each activity to complete, Gearwork performs binding-time analysis on the workflow AST and eagerly evaluates all pure, static nodes in any order. Only nodes marked as side-effects are quarantined and deferred. This means the engine can make progress on independent parts of a workflow concurrently without explicit parallelism annotations.

- **Three activity tiers** — Activities can run as in-process Rust functions, as polyglot polling workers over HTTP or gRPC, or as async subprocesses via Tokio. You choose the right execution boundary for each activity based on isolation, language, and latency requirements.

- **Non-cascading timer wheels** — The timer system uses a multi-layer BitWheel architecture (milliseconds through days) with non-cascading promotion. Long-scheduled timers do not cause GC-style spikes when they fire. All timer state is persisted in the event history, so timers survive process restarts.

- **Apache OpenDAL memoization** — Activity results can be cached through a unified abstraction over local filesystem, S3, GCS, Azure Blob, and Redis. Cache policies are declared directly on activity nodes in the workflow AST — no separate caching infrastructure to wire up.

- **Exponential backoff retry policies** — Each activity can declare its own retry configuration, including maximum attempts, base delay, maximum delay, and a list of non-retryable error codes. Retries are tracked in the durable event history, not in ephemeral in-process state.

---

## Quick Start

Add Gearwork to your `Cargo.toml`:

```toml
[dependencies]
gearwork = "0.1"
```

A minimal workflow that calls an external service and sends a notification:

```lisp
(defworkflow process-alert [alert-id]
  (let [details   (run-effect :fetch-alert {:id alert-id}
                               :retry {:max-attempts 3
                                       :base-delay-ms 500})
        recipient (run-effect :lookup-oncall {:team (:team details)})]
    (run-effect :send-notification {:to      recipient
                                    :subject (str "Alert: " (:title details))
                                    :body    (:description details)})))
```

Register your activities and start the engine:

```rust
use gearwork::{Engine, EngineConfig, ActivityRegistry};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut registry = ActivityRegistry::new();

    registry.register("fetch-alert", |args| async move {
        // Your implementation here
        todo!()
    });

    registry.register("lookup-oncall", |args| async move {
        todo!()
    });

    registry.register("send-notification", |args| async move {
        todo!()
    });

    let engine = Engine::new(EngineConfig::default(), registry)?;
    engine.run().await
}
```

---

## Installation

Add the dependency to your `Cargo.toml`:

```toml
[dependencies]
gearwork = "0.1"
```

Gearwork has no native system dependencies beyond what Rust's standard toolchain provides. The embedded Fjall storage engine compiles as a regular Rust dependency.

For CLI tooling:

```
$ cargo install gearwork-cli
```

---

## Workflow Definitions

Workflows are Trongoscript expressions — a LISP dialect with first-class functions, closures, macros, and a small standard library. The `defworkflow` form defines a named, durable workflow that the engine can execute, pause, and resume.

### Basic Structure

```lisp
(defworkflow fulfill-order [order-id]
  (let [order   (run-effect :load-order {:id order-id}
                             :retry {:max-attempts 5
                                     :base-delay-ms 200
                                     :max-delay-ms  10000})
        _       (run-effect :reserve-inventory {:items (:items order)}
                             :retry {:max-attempts 3
                                     :non-retryable [:out-of-stock]})
        payment (run-effect :charge-payment {:customer (:customer-id order)
                                             :amount   (:total order)}
                             :retry {:max-attempts 2
                                     :non-retryable [:card-declined
                                                     :insufficient-funds]})]
    (if (:success payment)
      (do
        (run-effect :ship-order {:order-id order-id
                                 :address  (:shipping-address order)})
        (run-effect :send-receipt {:email (:email order)
                                   :order order}))
      (run-effect :cancel-order {:order-id order-id
                                 :reason   (:failure-reason payment)}))))
```

The `:non-retryable` list names error codes that the engine will not retry. A `:card-declined` response from your payment processor should not be retried — the outcome will not change. A network timeout might recover on the next attempt.

### Timers and Scheduled Delays

The `sleep-until` form pauses workflow execution until a specific instant. The timer is persisted in the event history, so a process restart does not lose the scheduled wakeup.

```lisp
(defworkflow trial-lifecycle [user-id trial-end-epoch]
  (run-effect :send-trial-started {:user-id user-id})

  ; Wait until three days before the trial ends
  (sleep-until (- trial-end-epoch (* 3 24 60 60 1000)))
  (run-effect :send-trial-ending-soon {:user-id user-id})

  ; Wait for the actual end of the trial
  (sleep-until trial-end-epoch)

  (let [status (run-effect :check-subscription {:user-id user-id})]
    (if (= (:state status) :active)
      (run-effect :send-welcome-subscriber {:user-id user-id})
      (run-effect :send-trial-expired {:user-id      user-id
                                       :upgrade-url  (:upgrade-url status)}))))
```

`sleep-until` takes an epoch timestamp in milliseconds. The timer wheel persists and promotes the timer across layers as the deadline approaches, without cascading requeue spikes at the top of each interval.

### Memoization with Cache Rules

Activities that return stable results can declare cache policies using `:cache`. The cache key is derived from the activity name and its arguments.

```lisp
(defworkflow enrich-lead [lead-id]
  ; Company data from a third-party API: cache for 24 hours in S3
  (let [company (run-effect :fetch-company-data {:domain (:domain lead)}
                             :cache {:backend :s3
                                     :bucket  "gearwork-cache"
                                     :ttl-s   86400})
        ; Credit score: cache locally for 1 hour
        credit  (run-effect :check-credit-score {:company-id (:id company)}
                             :cache {:backend :local
                                     :ttl-s   3600})
        score   (+ (* 0.6 (:revenue-score company))
                   (* 0.4 (:credit-rating credit)))]
    (run-effect :update-lead-score {:lead-id lead-id :score score})))
```

The cache backend is resolved through Apache OpenDAL, so switching from local to S3 requires changing the `:backend` and `:bucket` keywords, not your application code.

### Conditionals and Functional Composition

Trongoscript provides standard `if`, `when`, and `do` forms. You can compose activity results with `map`, `filter`, `reduce`, and the rest of the standard library.

```lisp
(defworkflow sync-user-data [user-id sources]
  (let [results  (map (fn [source]
                        (run-effect :fetch-from-source {:user-id user-id
                                                        :source  source}
                                    :retry {:max-attempts 3
                                            :base-delay-ms 1000}))
                      sources)
        failures (filter (fn [r] (not (:success r))) results)
        merged   (reduce merge {} (map :data (filter :success results)))]
    (when (not (empty? failures))
      (run-effect :log-sync-failures {:user-id  user-id
                                      :failures (map :source failures)}))
    (run-effect :write-user-data {:user-id user-id :data merged})))
```

---

## Activity Types

Gearwork organizes activities into three tiers. The tier determines where the activity code runs, not how you invoke it from a workflow — the `run-effect` form looks the same regardless.

### Tier 1: In-Process Rust Functions

Activities registered directly with the engine via `ActivityRegistry::register` run in the same process as the workflow engine. They have the lowest latency and can share memory with other in-process state. Use this tier for activities that need tight coupling with your application's data structures or that have strict latency requirements.

The trade-off is isolation: a panic in a tier-1 activity requires robust panic handling to avoid destabilizing the engine process.

### Tier 2: Polyglot Polling Workers

External workers communicate with the engine over HTTP or gRPC by polling for tasks, executing them, and reporting results back. The engine does not need to know what language or runtime the worker uses. This tier is suitable for activities that must run in Python, Go, or another language, or for activities that you want to scale or deploy independently.

Polling introduces latency proportional to your polling interval. Workers that go offline do not block workflow progress indefinitely — the retry policy handles timeouts and failures.

### Tier 3: Async Subprocess Execution

Gearwork can spawn OS subprocesses via Tokio and treat them as activities. This is useful for shell commands, compiled binaries, or legacy tools that you cannot wrap as polling workers. Subprocess activities inherit the engine's retry and timeout semantics.

---

## Storage

Gearwork uses Fjall as its default embedded storage engine. Fjall is a pure-Rust LSM-tree implementation with column-family isolation via Manifold-DB. Workflow event histories, timer records, and activity results all persist to the same on-disk store.

The engine uses event sourcing internally. When a workflow resumes after a crash, the engine replays the event history to reconstruct the AST residual — the partially evaluated workflow expression — and continues from where it left off. Activities that already completed are not re-executed; their results are replayed from the event log.

There is no WAL separate from your application's storage stack. The Fjall instance is the authoritative state store.

---

## Timer Scheduling

The timer system uses a multi-layer wheel, moving from milliseconds through seconds, minutes, hours, and days. Each layer is implemented as a non-cascading BitWheel, meaning timers due in the next outer interval are promoted into the inner wheel in bulk at interval boundaries. This avoids the burst-and-pause behavior that cascading timer wheels produce when many long-scheduled timers become ready simultaneously.

All scheduled timers write to the event history at creation time. If the process restarts before a timer fires, the engine recovers pending timers from the event log during startup and reinserts them into the wheel. You do not need to track timer state at the application level.

---

## Memoization

Activity memoization is handled through Apache OpenDAL, a unified storage abstraction that supports local filesystem, S3-compatible object stores, Google Cloud Storage, Azure Blob Storage, and Redis, among others.

Cache policies are expressed inline on `run-effect` calls using `:cache` keyword arguments. The cache key is deterministically derived from the activity name and the serialized arguments, so the same logical call with the same inputs will hit the same cache entry.

TTLs are enforced by OpenDAL's backend when the backend supports it natively (Redis, for example) or by Gearwork at read time for backends that do not (local filesystem). A cache miss causes the activity to execute and the result to be written back to the cache.

---

## Trade-offs and Limitations

Gearwork is a single-server engine. That is the source of its operational simplicity and the source of its constraints.

**There is no built-in replication.** If the machine running Gearwork fails and you have not arranged for backup or replication of the Fjall data directory, you lose your workflow history. For many deployments, a daily snapshot to object storage and a recovery time objective measured in minutes is acceptable. For workloads requiring near-zero RTO, you will need additional infrastructure.

**Throughput scales vertically, not horizontally.** All workflow execution runs in a single process. You can saturate a large multi-core machine, but you cannot shard workflows across multiple Gearwork instances in the current version. Systems that need to process hundreds of thousands of concurrent workflows may outgrow this model.

**Trongoscript is not a general-purpose language.** It is a workflow definition language. Standard library coverage is intentional and bounded — you will not find a full HTTP client or cryptography library in Trongoscript. Side-effecting operations belong in activities, not in workflow expressions.

**The partial evaluation model assumes workflow functions are pure.** The engine eagerly evaluates static subexpressions in arbitrary order. If you introduce side effects in non-activity positions — for example, in a `let` binding that performs I/O directly rather than through `run-effect` — you will get incorrect behavior that is difficult to diagnose. The model is sound as long as you respect the activity boundary.

**Subprocess activities inherit process resource limits.** A tier-3 activity that spawns a subprocess can exhaust file descriptors, memory, or disk on the same machine as the engine. Plan resource limits accordingly.

---

## Contributing

Contributions are welcome. Before opening a pull request, please check the open issues to see whether your change is already under discussion.

For bug reports, include the Gearwork version, your Rust toolchain version (`rustc --version`), and a minimal reproducible case. For workflow language questions, note whether the issue is in the Trongoscript interpreter or in the Gearwork workflow layer built on top of it.

The Trongoscript interpreter lives in `external/trongoscript` as a standalone crate. Changes to the interpreter that are not specific to Gearwork's use case may be more appropriate as contributions to that crate directly.

Run the test suite with:

```
$ cargo test --workspace
```

---

## License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT License ([LICENSE-MIT](LICENSE-MIT))

at your option.
