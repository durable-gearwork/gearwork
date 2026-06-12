//! Activity rate limiting and concurrency limiting.
//!
//! **Rate limiting** (`RateLimiter`): fixed-window buckets keyed by a string.
//! The default key is the activity name; a workflow can override it at the call
//! site (`:rate-key "..."`) to share a quota across types or scope per-tenant.
//! Windows reset on fixed epoch boundaries, not on the first request.
//!
//! **Concurrency limiting** (`ConcurrencyLimiter`): caps how many synchronous
//! dispatches of a given activity may be in-flight at once. A workflow can
//! override the bucket key with `:concurrency-key "..."`. The limiter hands
//! back a [`ConcurrencyGuard`]; dropping it releases the slot.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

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

#[derive(Debug)]
struct ConcurrencySlot {
    max_concurrent: u32,
    in_flight: u32,
}

impl ConcurrencySlot {
    fn new(policy: &ConcurrencyPolicy) -> Self {
        Self {
            max_concurrent: policy.max_concurrent,
            in_flight: 0,
        }
    }

    /// Tries to acquire one slot. Returns `true` on success.
    fn try_acquire(&mut self) -> bool {
        if self.in_flight < self.max_concurrent {
            self.in_flight += 1;
            true
        } else {
            false
        }
    }

    fn release(&mut self) {
        self.in_flight = self.in_flight.saturating_sub(1);
    }
}

/// RAII guard that releases one concurrency slot when dropped.
pub struct ConcurrencyGuard {
    key: String,
    slots: Arc<Mutex<HashMap<String, ConcurrencySlot>>>,
}

impl Drop for ConcurrencyGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.slots.lock() {
            if let Some(slot) = guard.get_mut(&self.key) {
                slot.release();
            }
        }
    }
}

/// Holds all named concurrency slots. Shared behind an `Arc`.
#[derive(Clone, Default)]
pub struct ConcurrencyLimiter {
    slots: Arc<Mutex<HashMap<String, ConcurrencySlot>>>,
}

impl ConcurrencyLimiter {
    /// Creates a new, empty limiter.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a named slot with its policy. Calling this again for an
    /// existing name replaces the policy (in-flight count resets to zero).
    pub fn register(&self, key: impl Into<String>, policy: ConcurrencyPolicy) {
        let mut guard = self.slots.lock().expect("concurrency-limiter lock");
        guard.insert(key.into(), ConcurrencySlot::new(&policy));
    }

    /// Tries to acquire a slot from the named bucket.
    ///
    /// Returns `Some(guard)` when the slot was acquired; the slot is released
    /// when the guard is dropped. Returns `None` when all slots are occupied.
    ///
    /// Unregistered keys are never limited (same convention as `RateLimiter`).
    pub fn try_acquire(&self, key: &str) -> Option<ConcurrencyGuard> {
        let mut guard = self.slots.lock().expect("concurrency-limiter lock");
        let slot = guard.get_mut(key)?;
        if slot.try_acquire() {
            Some(ConcurrencyGuard {
                key: key.to_string(),
                slots: Arc::clone(&self.slots),
            })
        } else {
            None
        }
    }

    /// The number of registered slots.
    #[cfg(test)]
    pub fn slot_count(&self) -> usize {
        self.slots.lock().expect("lock").len()
    }

    /// The current in-flight count for a key.
    #[cfg(test)]
    pub fn in_flight(&self, key: &str) -> u32 {
        self.slots
            .lock()
            .expect("lock")
            .get(key)
            .map(|s| s.in_flight)
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allows_up_to_max_then_blocks() {
        let rl = RateLimiter::new();
        rl.register("send-email", RateLimitPolicy { max_per_window: 3, window_seconds: 60 });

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
        rl.register("fast", RateLimitPolicy { max_per_window: 1, window_seconds: 1 });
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
        assert!(rl.try_acquire("fast").is_none(), "should succeed after window reset");
    }

    // --- ConcurrencyLimiter tests ---

    #[test]
    fn concurrency_allows_up_to_max_then_blocks() {
        let cl = ConcurrencyLimiter::new();
        cl.register("resize", ConcurrencyPolicy { max_concurrent: 2 });

        let g1 = cl.try_acquire("resize");
        assert!(g1.is_some());
        let g2 = cl.try_acquire("resize");
        assert!(g2.is_some());
        // Third is over the limit.
        assert!(cl.try_acquire("resize").is_none());

        // Dropping one guard frees a slot.
        drop(g1);
        assert!(cl.try_acquire("resize").is_some());
    }

    #[test]
    fn concurrency_unregistered_key_is_never_blocked() {
        let cl = ConcurrencyLimiter::new();
        for _ in 0..1000 {
            assert!(cl.try_acquire("not-registered").is_none(),
                "unregistered key must always return None (no guard, never limited)");
        }
    }

    #[test]
    fn concurrency_guard_releases_on_drop() {
        let cl = ConcurrencyLimiter::new();
        cl.register("task", ConcurrencyPolicy { max_concurrent: 1 });

        assert_eq!(cl.in_flight("task"), 0);
        let g = cl.try_acquire("task").expect("first acquire");
        assert_eq!(cl.in_flight("task"), 1);
        drop(g);
        assert_eq!(cl.in_flight("task"), 0);
        // Slot is available again.
        assert!(cl.try_acquire("task").is_some());
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
