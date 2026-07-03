# Memoization

Activity results can be cached so that repeated calls with the same logical inputs skip execution and return the stored result. This is useful for expensive or rate-limited operations called from multiple workflows, or for making replayed workflows cheaper.

## Enabling the cache

Set `:cache-key` on a `run-activity` form:

```lisp
(run-activity
  :name      "fetch-exchange-rate"
  :args      {:from "USD" :to "EUR"}
  :cache-key "exchange-rate-USD-EUR"
  :ttl-seconds 300)
```

If a result for `"exchange-rate-USD-EUR"` exists in the cache and hasn't expired, the activity is not dispatched — the cached value is substituted directly. If no result exists, the activity runs normally and the result is stored.

`:ttl-seconds` overrides the `default_ttl_seconds` from config (which itself defaults to 3600 s). Every cached entry gets a TTL — there is no "never expires" path; to keep something effectively forever, set a very large `:ttl-seconds`.

## Cache key design

A manual cache key is an arbitrary string. You are responsible for including all the inputs that should distinguish one result from another:

```lisp
; Good: key includes both currencies
:cache-key (str "exchange-" from "-" to)

; Bad: key doesn't include input values
:cache-key "exchange-rate"  ; all pairs share one cache slot
```

A cache hit from a prior run is only valid if the inputs that would affect the result are the same. When in doubt, include all relevant inputs in the key.

### Automatic keys (`auto_cache`)

To avoid hand-building keys, set `auto_cache` on the activity definition. The dispatcher then derives the key for you as `XXH3-64(activity_name + canonical_json(args))` — the args are hashed with sorted map keys, so the result is stable regardless of arg order:

```toml
[activities.fetch-exchange-rate]
type       = "http"
url        = "https://api.example.com/rates"
auto_cache = { ttl_seconds = 300 }
```

With `auto_cache`, no `:cache-key` is needed — calls with the same args hit the same entry automatically. An explicit `:cache-key` at the call site overrides auto-derivation for that invocation.

## Per-definition defaults

A definition-level `ttl_seconds` applies to all invocations of that activity that set `:cache-key` without `:ttl-seconds`:

```toml
[activities.fetch-exchange-rate]
type       = "http"
method     = "GET"
url        = "https://api.example.com/rates"
ttl_seconds = 300
```

The form's `:ttl-seconds` always wins when both are set.

## Backends

The backend is configured in `gearwork.toml`. Three options are available:

### Memory

```toml
[cache.backend]
type = "memory"
```

Fast, in-process, lost on restart. Use for development or truly idempotent activities where re-execution after restart is acceptable.

### Filesystem

```toml
[cache.backend]
type = "filesystem"
root = "/var/cache/gearwork"
```

Persists to local disk. Survives restarts. `root` is created if it doesn't exist.

### S3

```toml
[cache.backend]
type   = "s3"
bucket = "my-gearwork-cache"
region = "us-east-1"
prefix = "gearwork/"
```

Useful when multiple Gearwork instances share a cache, or when you want cache durability independent of the server's disk. Uses standard AWS credential resolution.

## TTL semantics

TTL is embedded in the stored payload rather than relying on backend-native expiry. This means:

- TTL behavior is identical across all three backends
- A cached entry is checked for expiry at read time; an expired entry is treated as a miss
- Backend-level object expiry (e.g. S3 lifecycle rules) can still clean up old entries but is not required

### Two tiers: index and payload

A cached result lives in two places. The payload (the actual value) is written to the OpenDAL backend chosen below. A lightweight **index** — one entry per key holding the expiry and the activity name — is kept in Fjall's `memoization` partition. The index is durable; with the memory backend the payload is not, so after a restart the index may name a key whose value is gone. The lookup then treats it as a miss and re-runs the activity.

## Invalidation

`gw/invalidate-cache` is a **language builtin** (a host function), not a `run-activity` activity. Call it directly, passing the cache key as a positional string argument:

```lisp
(gw/invalidate-cache "exchange-rate-USD-EUR")
```

It returns `nil`. The eviction is fire-and-forget — it's scheduled but not awaited, so the call does not block on (or confirm) the removal. The next call to an activity with that cache key will execute and re-populate it.

## When memoization does not help

Memoization is for **cross-run** result sharing. Within a single execution, the engine already avoids re-dispatching an activity whose result it has recorded — the event log handles that. Memoization only matters when you want a result from a previous run (or a different concurrent run) to be reusable.

It also does not help with the first execution. The activity runs on the first call; memoization only benefits subsequent calls.
