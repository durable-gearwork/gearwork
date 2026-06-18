//! Activity rate limiting and concurrency limiting.
//!
//! **Rate limiting** (`RateLimiter`): fixed-window buckets keyed by a string.
//! The default key is the activity name; a workflow can override it at the call
//! site (`:rate-key "..."`) to share a quota across types or scope per-tenant.
//! Windows reset on fixed epoch boundaries, not on the first request.
//!
//! **Concurrency limiting** (`ConcurrencyLimiter`): caps how many in-flight
//! dispatches of a given activity may run at once. A workflow can override the
//! bucket key with `:concurrency-key "..."`. The limiter is async: a caller
//! `await`s a permit, so a blocked dispatch parks until a slot frees instead of
//! poll-retrying. Acquisition is *acquire-both*: when an activity names both a
//! per-activity limit and a shared `:concurrency-key`, the caller holds a permit
//! for each, plus a server-wide global permit that caps total in-flight
//! dispatches. Dropping the returned [`ConcurrencyGuard`] releases every permit
//! it holds.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The per-activity-definition rate limit configuration: capacity and window
/// size. The key is supplied by the registry (the activity name) or overridden
/// at the call site.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RateLimitPolicy {
    /// Maximum number of dispatch attempts allowed per window.
    pub max_per_window: u32,
    /// The window size. Resets on fixed epoch boundaries.
    pub window_seconds: u64,
}

impl Default for RateLimitPolicy {
    fn default() -> Self {
        Self {
            max_per_window: 100,
            window_seconds: 60,
        }
    }
}

#[derive(Debug)]
struct Bucket {
    max_per_window: u32,
    window_seconds: u64,
    count: u32,
    window_start: Instant,
}

impl Bucket {
    fn new(policy: &RateLimitPolicy) -> Self {
        Self {
            max_per_window: policy.max_per_window,
            window_seconds: policy.window_seconds,
            count: 0,
            window_start: Instant::now(),
        }
    }

    /// Tries to acquire one token. Returns `None` on success (the caller may
    /// proceed); returns `Some(retry_after)` when the bucket is exhausted,
    /// indicating how long to wait before the window resets.
    fn try_acquire(&mut self) -> Option<Duration> {
        let elapsed = self.window_start.elapsed();
        let window = Duration::from_secs(self.window_seconds);
        if elapsed >= window {
            self.window_start = Instant::now();
            self.count = 0;
        }
        if self.count < self.max_per_window {
            self.count += 1;
            None
        } else {
            let remaining = window.saturating_sub(self.window_start.elapsed());
            // Always at least one tick so the retry timer has a positive delay.
            Some(remaining.max(Duration::from_millis(20)))
        }
    }
}

/// Holds all named rate-limit buckets. Shared behind an `Arc` so the
/// dispatcher and the runtime (for testing) both hold a reference without
/// cloning the state.
#[derive(Clone, Default)]
pub struct RateLimiter {
    buckets: Arc<Mutex<HashMap<String, Bucket>>>,
}

impl RateLimiter {
    /// Creates a new, empty limiter.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a named bucket with its policy. Calling this again for a
    /// name that already exists replaces the policy (and resets the window).
    pub fn register(&self, key: impl Into<String>, policy: RateLimitPolicy) {
        let mut guard = self.buckets.lock().expect("rate-limiter lock");
        guard.insert(key.into(), Bucket::new(&policy));
    }

    /// Tries to acquire a token from the named bucket.
    ///
    /// Returns `None` when the call is allowed. Returns `Some(retry_after)`
    /// when the bucket is full; the caller should delay for that duration
    /// before retrying.
    ///
    /// If `key` has no registered bucket the call is allowed unconditionally
    /// (an unregistered key is not rate-limited).
    pub fn try_acquire(&self, key: &str) -> Option<Duration> {
        let mut guard = self.buckets.lock().expect("rate-limiter lock");
        guard.get_mut(key)?.try_acquire()
    }

    /// The number of registered buckets.
    #[cfg(test)]
    pub fn bucket_count(&self) -> usize {
        self.buckets.lock().expect("lock").len()
    }
}

// ---------------------------------------------------------------------------
// Concurrency limiting
// ---------------------------------------------------------------------------

/// The per-activity concurrency limit configuration.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ConcurrencyPolicy {
    /// Maximum number of in-flight synchronous dispatches allowed at once.
    pub max_concurrent: u32,
}

/// RAII guard holding every permit a dispatch acquired — the global permit plus
/// the per-activity and shared-key permits. Each is an [`OwnedSemaphorePermit`]
/// whose `Drop` returns the slot to its semaphore, so dropping this guard
/// releases all of them at once. Held for the lifetime of the dispatch.
pub struct ConcurrencyGuard {
    // Permits are released in field order on drop; the order does not matter.
    _permits: Vec<OwnedSemaphorePermit>,
}

/// Holds the named per-key semaphores plus the server-wide global cap. Shared
/// behind `Arc`s so the dispatcher and runtime hold cheap clones.
#[derive(Clone)]
pub struct ConcurrencyLimiter {
    /// Per-key semaphores, keyed by activity name or shared `:concurrency-key`.
    keys: Arc<Mutex<HashMap<String, Arc<Semaphore>>>>,
    /// Server-wide cap on total in-flight dispatches. `None` disables it.
    global: Option<Arc<Semaphore>>,
}

impl Default for ConcurrencyLimiter {
    fn default() -> Self {
        Self {
            keys: Arc::new(Mutex::new(HashMap::new())),
            global: None,
        }
    }
}

impl ConcurrencyLimiter {
    /// Creates a new limiter with no global cap and no registered keys.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the server-wide cap on total in-flight dispatches. Every acquire
    /// takes one global permit in addition to its per-key permits, so this
    /// bounds parallelism even for activities that declare no per-activity
    /// limit. A `max` of zero leaves the global cap disabled.
    pub fn with_global_limit(mut self, max: usize) -> Self {
        self.global = (max > 0).then(|| Arc::new(Semaphore::new(max)));
        self
    }

    /// Registers a named semaphore with its policy. Re-registering a name
    /// replaces the semaphore (its in-flight count resets to zero); only call
    /// this at startup before any dispatch runs.
    pub fn register(&self, key: impl Into<String>, policy: ConcurrencyPolicy) {
        let mut guard = self.keys.lock().expect("concurrency-limiter lock");
        guard.insert(
            key.into(),
            Arc::new(Semaphore::new(policy.max_concurrent as usize)),
        );
    }

    /// Looks up the semaphore for a key, if one is registered.
    fn semaphore(&self, key: &str) -> Option<Arc<Semaphore>> {
        self.keys
            .lock()
            .expect("concurrency-limiter lock")
            .get(key)
            .cloned()
    }

    /// Acquires a slot for a dispatch, awaiting until one is free.
    ///
    /// Acquire-both: every registered key in `keys` contributes a permit, and
    /// (when configured) the global cap contributes one more. Unregistered keys
    /// are skipped — an unknown `:concurrency-key` is never limited, matching
    /// the [`RateLimiter`] convention. Pass the activity name and/or the
    /// shared-key, in any order; duplicates collapse since both resolve to the
    /// same semaphore only if they are the same string.
    ///
    /// The returned guard holds all acquired permits until dropped. Because the
    /// semaphores are never closed, acquisition cannot fail; the awaits resolve
    /// as slots free.
    pub async fn acquire(&self, keys: &[&str]) -> ConcurrencyGuard {
        let mut permits = Vec::with_capacity(keys.len() + 1);
        // Global permit first so a flood of one activity cannot starve the
        // global pool only after taking its per-key slot.
        if let Some(global) = &self.global {
            permits.push(
                Arc::clone(global)
                    .acquire_owned()
                    .await
                    .expect("global concurrency semaphore is never closed"),
            );
        }
        // De-dup keys so passing the same string twice does not take two slots.
        let mut seen: Vec<&str> = Vec::with_capacity(keys.len());
        for key in keys {
            if key.is_empty() || seen.contains(key) {
                continue;
            }
            seen.push(key);
            if let Some(sem) = self.semaphore(key) {
                permits.push(
                    sem.acquire_owned()
                        .await
                        .expect("per-key concurrency semaphore is never closed"),
                );
            }
        }
        ConcurrencyGuard { _permits: permits }
    }

    /// Whether any per-key limit or a global cap is configured. When false the
    /// limiter is a no-op and callers can skip the acquire hop entirely.
    pub fn is_active(&self) -> bool {
        self.global.is_some() || !self.keys.lock().expect("lock").is_empty()
    }

    /// The number of registered keys.
    #[cfg(test)]
    pub fn slot_count(&self) -> usize {
        self.keys.lock().expect("lock").len()
    }

    /// The number of permits currently available for a key (for assertions).
    /// Returns `None` for an unregistered key.
    #[cfg(test)]
    pub fn available(&self, key: &str) -> Option<usize> {
        self.semaphore(key).map(|s| s.available_permits())
    }

    /// Available global permits, if a global cap is set.
    #[cfg(test)]
    pub fn global_available(&self) -> Option<usize> {
        self.global.as_ref().map(|s| s.available_permits())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allows_up_to_max_then_blocks() {
        let rl = RateLimiter::new();
        rl.register(
            "send-email",
            RateLimitPolicy {
                max_per_window: 3,
                window_seconds: 60,
            },
        );

        // First three succeed.
        assert!(rl.try_acquire("send-email").is_none());
        assert!(rl.try_acquire("send-email").is_none());
        assert!(rl.try_acquire("send-email").is_none());
        // Fourth is blocked.
        let delay = rl.try_acquire("send-email");
        assert!(delay.is_some(), "expected a retry delay");
        assert!(delay.unwrap() > Duration::ZERO);
    }

    #[test]
    fn unregistered_key_is_never_blocked() {
        let rl = RateLimiter::new();
        for _ in 0..1000 {
            assert!(rl.try_acquire("not-registered").is_none());
        }
    }

    #[test]
    fn window_reset_refills_the_bucket() {
        let rl = RateLimiter::new();
        // A one-second window so we can actually expire it in a unit test.
        rl.register(
            "fast",
            RateLimitPolicy {
                max_per_window: 1,
                window_seconds: 1,
            },
        );
        assert!(rl.try_acquire("fast").is_none()); // allowed
        assert!(rl.try_acquire("fast").is_some()); // blocked

        // Force the window to expire by reaching directly into the bucket.
        {
            let mut guard = rl.buckets.lock().unwrap();
            let bucket = guard.get_mut("fast").unwrap();
            // Wind the window start back past the expiry.
            bucket.window_start = Instant::now() - Duration::from_secs(2);
        }

        // Now the window has reset; the next call should succeed.
        assert!(
            rl.try_acquire("fast").is_none(),
            "should succeed after window reset"
        );
    }

    // --- ConcurrencyLimiter tests ---

    #[tokio::test]
    async fn concurrency_allows_up_to_max_then_parks() {
        let cl = ConcurrencyLimiter::new();
        cl.register("resize", ConcurrencyPolicy { max_concurrent: 2 });

        let g1 = cl.acquire(&["resize"]).await;
        let g2 = cl.acquire(&["resize"]).await;
        assert_eq!(cl.available("resize"), Some(0), "both slots taken");

        // A third acquire must park until a slot frees: a tiny timeout around
        // it must elapse while the pool is full.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), cl.acquire(&["resize"]))
                .await
                .is_err(),
            "a third acquire must block while both slots are held"
        );

        // Dropping one guard frees a slot, so the next acquire resolves.
        drop(g1);
        let _g3 = cl.acquire(&["resize"]).await;
        assert_eq!(cl.available("resize"), Some(0));
        drop(g2);
    }

    #[tokio::test]
    async fn concurrency_unregistered_key_is_never_limited() {
        let cl = ConcurrencyLimiter::new();
        // No global cap, no registered key: acquiring takes no permits and
        // never blocks, no matter how many are outstanding.
        let mut guards = Vec::new();
        for _ in 0..1000 {
            guards.push(cl.acquire(&["not-registered"]).await);
        }
        assert!(
            !cl.is_active(),
            "a limiter with no keys or global cap is inert"
        );
    }

    #[tokio::test]
    async fn concurrency_guard_releases_on_drop() {
        let cl = ConcurrencyLimiter::new();
        cl.register("task", ConcurrencyPolicy { max_concurrent: 1 });

        assert_eq!(cl.available("task"), Some(1));
        let g = cl.acquire(&["task"]).await;
        assert_eq!(cl.available("task"), Some(0));
        drop(g);
        assert_eq!(cl.available("task"), Some(1), "slot returns on drop");
    }

    #[tokio::test]
    async fn global_cap_bounds_total_in_flight() {
        // Global cap of 2, no per-key limits. The third dispatch parks.
        let cl = ConcurrencyLimiter::new().with_global_limit(2);
        let g1 = cl.acquire(&["a"]).await;
        let g2 = cl.acquire(&["b"]).await;
        assert_eq!(cl.global_available(), Some(0));

        assert!(
            tokio::time::timeout(Duration::from_millis(50), cl.acquire(&["c"]))
                .await
                .is_err(),
            "the global cap must block a third dispatch even across different keys"
        );
        drop(g1);
        let _g3 = cl.acquire(&["c"]).await;
        drop(g2);
    }

    #[tokio::test]
    async fn acquire_both_takes_activity_and_shared_key_slots() {
        // An activity with its own limit AND a shared-key bucket must take a
        // slot from each (acquire-both, not or-else).
        let cl = ConcurrencyLimiter::new();
        cl.register("scrape", ConcurrencyPolicy { max_concurrent: 5 });
        cl.register("outscraper", ConcurrencyPolicy { max_concurrent: 2 });

        let _g1 = cl.acquire(&["scrape", "outscraper"]).await;
        let _g2 = cl.acquire(&["scrape", "outscraper"]).await;
        // The shared bucket is now full though the per-activity limit (5) is not.
        assert_eq!(cl.available("outscraper"), Some(0));
        assert_eq!(cl.available("scrape"), Some(3));

        assert!(
            tokio::time::timeout(
                Duration::from_millis(50),
                cl.acquire(&["scrape", "outscraper"])
            )
            .await
            .is_err(),
            "the shared outscraper bucket (2) must gate even though scrape (5) has room"
        );
    }

    #[tokio::test]
    async fn acquire_dedups_repeated_key() {
        // Passing the same key twice must not consume two slots.
        let cl = ConcurrencyLimiter::new();
        cl.register("k", ConcurrencyPolicy { max_concurrent: 1 });
        let _g = cl.acquire(&["k", "k"]).await;
        assert_eq!(
            cl.available("k"),
            Some(0),
            "duplicate key takes one slot, not two"
        );
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
