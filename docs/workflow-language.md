# Workflow Language (Trongoscript)

Workflows are written in Trongoscript, a homoiconic LISP dialect. Because the program is an AST that can be walked, rewritten, and serialized, the engine can pause it mid-flight by persisting the partially-reduced tree.

## Basics

Trongoscript has: `let` for sequential bindings, `if`/`when` for conditionals, `and`/`or` for short-circuit logic, `do` for sequencing, first-class functions via `fn` and top-level helpers via `defn`, maps (`{}`), vectors (`[]`), keywords (`:name`), strings, numbers, and booleans. It also has `def`, `defmacro`/`macroexpand`, and `quote`/`quasiquote` for metaprogramming.

The standard library provides the usual functional toolkit — `get`, `count`, `keys`, `values`, `assoc`, `merge`, `conj`, `map`, `filter`, `reduce`, `range`, `str`, arithmetic (`+ - * / mod`), and comparisons (`< > <= >= = not=`), among others. The examples below lean on it (`get`, `count`).

```lisp
; comment

(let [x 1
      y 2]
  (+ x y))
; => 3

(if (> 10 5)
  "yes"
  "no")
; => "yes"

(do
  (run-activity :name "log-start" :args {})
  (run-activity :name "do-work"   :args {}))
```

Map access:

```lisp
(let [m {:a 1 :b 2}]
  (get m :a))
; => 1
```

## Defining a workflow

```lisp
(defworkflow name [param1 param2]
  body ...)
```

Parameters are bound from the JSON argument map when a run starts. If the run is started with `{"args": {"user-id": 42, "plan": "pro"}}`, then `user-id` and `plan` are bound in the workflow body.

```lisp
(defworkflow provision-account [user-id plan]
  (let [user (run-activity :name "fetch-user" :args {:id user-id})]
    (run-activity :name "apply-plan" :args {:user user :plan plan})))
```

One source file may define multiple workflows. `POST /workflows` with that source registers all of them.

### End-to-end deadline

```lisp
(defworkflow long-job [input]
  :deadline-seconds 3600
  (run-activity :name "expensive-step" :args {:input input}))
```

If the run is still in flight when the deadline passes, the engine fails it with a `deadline-exceeded` error literal. A `deadline_seconds` field on the run-start request overrides the definition's value.

## Activities

`run-activity` is the durable side-effect boundary:

```lisp
(run-activity
  :name    "send-email"
  :args    {:to "user@example.com" :subject "Hello"})
```

Every invocation gets a stable id and is dispatched exactly once. On crash-and-restart the engine substitutes the recorded result rather than re-running the side effect.

### Full option set

```lisp
(run-activity
  :name                     "charge-card"
  :args                     {:amount 4200 :token "tok_visa"}
  :cache-key                "charge-4200-tok_visa"   ; memoize result
  :ttl-seconds              3600                     ; cache lifetime
  :timeout-seconds          30                       ; per-attempt wall time
  :lease-seconds            60                       ; worker lease length (queue activities)
  :schedule-timeout-seconds 600                      ; max unleased wait (queue activities)
  :rate-key                 "payments"               ; rate-limit bucket (overrides definition)
  :concurrency-key          "payments"               ; concurrency bucket (overrides definition)
  :retry-policy             {:initial-interval       1
                             :backoff-coefficient    2.0
                             :maximum-interval       100
                             :max-attempts           5
                             :non-retryable          ["card-declined"]})
```

Options on the form override the activity definition's defaults.

The in-workflow `:retry-policy` map accepts exactly these keys: `:initial-interval`, `:backoff-coefficient`, `:maximum-interval`, `:max-attempts`, `:non-retryable`. These are a distinct, smaller set from the snake_case field names used in the TOML activity definition (`initial_interval_seconds`, `maximum_attempts`, …) — see [Activities](activities.md). `:rate-key` and `:concurrency-key` name which limiter bucket this call counts against; the buckets themselves are configured in `gearwork.toml` (see [Configuration](configuration.md)).

### Implicit parallelism

Activities with no data dependency between them are dispatched in the same reduction pass and run concurrently:

```lisp
(let [weather (run-activity :name "fetch-weather"  :args {:city "Halifax"})
      news    (run-activity :name "fetch-headlines" :args {:topic "tech"})
      quote   (run-activity :name "fetch-quote"     :args {:symbol "ACME"})]
  {:weather weather :news news :quote quote})
```

All three dispatch at once. No annotation needed.

### Sequential ordering by dependency

Activities that depend on earlier results run after them automatically:

```lisp
(let [user   (run-activity :name "fetch-user"   :args {:email "ada@example.com"})
      orders (run-activity :name "fetch-orders" :args {:user-id (get user :id)})]
  {:user user :orders orders})
```

`fetch-orders` cannot dispatch until `fetch-user` resolves. The engine handles this; the workflow code just uses the value.

## Timers

```lisp
(sleep-until :seconds 30)
(sleep-until :timestamp "2026-07-01T00:00:00Z")
```

A sleep suspends the workflow and inserts a timer entry. When it fires the workflow resumes. Timers are durable: if the server restarts while a sleep is pending, the timer rebuilds from the event log and fires on startup if it already elapsed.

## Subprocesses (inline)

For one-off commands where no activity definition is needed. `run-subprocess` requires `:name` — the command to run — and `:args`, a map that the engine writes to the child's stdin as JSON. The argv comes from an `:args` vector *inside* that map; an optional `:cmd` inside it overrides `:name` as the executable.

```lisp
(run-subprocess :name "/usr/bin/convert"
                :args {:args ["-resize" "800x600" "/tmp/in.jpg" "/tmp/out.jpg"]})
```

The inner `:args` vector becomes the command's argv. If the process exits 0, its stdout (parsed as JSON if possible) is the result. Non-zero exit is a retryable failure. (A per-attempt `:timeout-seconds` applies as it does to `run-activity`.)

Use activity definitions when the command is fixed and only the data varies; use this form as an escape hatch.

## Named results and progress

```lisp
(save-result   :key "report" :value {:rows 1042 :status "ok"})
(append-result :key "rows"   :value {:id 7})
(report-progress :done 42 :total 100 :label "processing")
```

`save-result` records a named intermediate value, readable via `GET /executions/:id/results/report`. `append-result` adds to a named list under the same key. Both are named by their `:key` — note this is `:key`, not `:name`. `report-progress` updates the execution's progress snapshot (`:done` and `:total` required, `:label` optional). All are useful for long-running workflows where callers want output or status before completion.

## Child workflows

```lisp
(run-workflow :name "process-shipment"
              :args {:order-id 42}
              :deadline-seconds 600)
```

`run-workflow` starts another registered workflow as a child execution and suspends the parent until the child completes; the child's result substitutes back in just like an activity result. `:deadline-seconds` is optional and bounds the child run.

## Error handling

When an activity fails permanently, the engine replaces it with an error literal:

```lisp
{:error true :error-type "card-declined" :message "Card was declined."}
```

The workflow tests for it:

```lisp
(let [result (run-activity :name "charge-card"
                           :args {:amount 4200}
                           :retry-policy {:max-attempts 5
                                          :non-retryable ["card-declined"]})]
  (if (get result :error)
    (run-activity :name "record-failed-payment"
                  :args {:reason (get result :error-type)})
    (run-activity :name "fulfil-order"
                  :args {:charge-id (get result :id)})))
```

`get result :error` is `nil` (falsy) on success; it's `true` on failure. The `:error-type` string matches the error type from the activity.

### Non-retryable errors

Pass `:non-retryable` a vector of error type strings. The engine will not retry any error whose type matches. Activities also have system-level non-retryable types:

- `unknown-activity` — no definition found for the name
- `http-client-error` — 4xx response (except 408/429); re-sending the same request cannot succeed
- `schedule-timeout` — task was never leased within `schedule_timeout_seconds`

## Cancellation

When a run is cancelled via `POST /executions/:id/cancel`, execution stops. The workflow cannot detect or react to cancellation from within the language — it simply stops advancing.

## Complete example

```lisp
(defworkflow onboard-customer [email plan]
  :deadline-seconds 7200
  (let [; parallel: fetch user and check fraud simultaneously
        user  (run-activity :name "fetch-or-create-user" :args {:email email})
        fraud (run-activity :name "check-fraud"          :args {:email email})]

    (if (get fraud :flagged)
      {:status "rejected" :reason (get fraud :reason)}

      (let [charge (run-activity
                     :name "charge-card"
                     :args {:user-id (get user :id) :plan plan}
                     :retry-policy {:max-attempts 3 :non-retryable ["card-declined"]})]

        (if (get charge :error)
          {:status "payment-failed" :reason (get charge :error-type)}

          (do
            (run-activity :name "provision-account"
                          :args {:user-id (get user :id) :plan plan})
            (run-activity :name "send-welcome-email"
                          :args {:to email :plan plan})
            {:status "ok" :user-id (get user :id)}))))))
```

`fetch-or-create-user` and `check-fraud` run in parallel because neither depends on the other. Everything after the fraud check is sequential by data dependency.
