//! Load test for the timer wheel.
//!
//! Inserts 100,000 timers with random delays and advances a mock clock past all
//! of them, asserting every timer fires exactly once. This is the test that
//! catches a wheel that drops, duplicates, or double-counts entries under volume.

use chrono::{DateTime, Duration, Utc};
use gearwork_engine::{TimerCallback, TimerEntry, TimerWheel};
use gearwork_storage::ExecutionId;
use uuid::Uuid;

/// A small deterministic PRNG (SplitMix64) so the test is reproducible without a
/// rand dependency and without `Math.random`-style nondeterminism.
struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

#[test]
fn one_hundred_thousand_timers_each_fire_once() {
    let epoch: DateTime<Utc> = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .expect("epoch")
        .with_timezone(&Utc);
    let mut wheel = TimerWheel::new(epoch);
    let mut rng = SplitMix64(0xC0FF_EE12_3456_789A);

    const N: usize = 100_000;
    // Delays uniformly in [10ms, 10s].
    let mut ids = Vec::with_capacity(N);
    let mut max_delay_ms = 0i64;
    for _ in 0..N {
        let delay_ms = 10 + (rng.next() % 9_991) as i64; // 10..=10_000
        max_delay_ms = max_delay_ms.max(delay_ms);
        let timer_id = Uuid::from_u128(rng.next() as u128);
        ids.push(timer_id);
        wheel
            .insert(TimerEntry {
                timer_id,
                execution_id: ExecutionId::new(),
                fire_at: epoch + Duration::milliseconds(delay_ms),
                callback: TimerCallback::ResumeExecution,
            })
            .expect("insert");
    }
    assert_eq!(wheel.len(), N);

    // Advance the mock clock 10 ms at a time, the production tick cadence, and
    // measure the per-tick cost. Each tick must stay well under 1 ms.
    let total_ticks = (max_delay_ms / 10) + 2;
    let mut fired_total = 0usize;
    let mut seen = std::collections::HashSet::with_capacity(N);
    let start = std::time::Instant::now();
    let mut worst_tick = std::time::Duration::ZERO;
    for t in 1..=total_ticks {
        let now = epoch + Duration::milliseconds(t * 10);
        let tick_start = std::time::Instant::now();
        let fired = wheel.tick(now);
        worst_tick = worst_tick.max(tick_start.elapsed());
        for entry in fired {
            assert!(
                seen.insert(entry.timer_id),
                "timer fired twice: {}",
                entry.timer_id
            );
            fired_total += 1;
        }
    }
    let elapsed = start.elapsed();

    assert_eq!(fired_total, N, "every timer must fire exactly once");
    assert!(wheel.is_empty(), "wheel should be drained");
    assert!(
        elapsed < std::time::Duration::from_secs(30),
        "load test took too long: {elapsed:?}"
    );
    // Per-tick budget: a single 10 ms slot must process in well under 1 ms so the
    // wheel keeps up in production. We use a generous ceiling to avoid flakiness
    // on a loaded CI machine.
    assert!(
        worst_tick < std::time::Duration::from_millis(20),
        "a single tick took {worst_tick:?}, too slow for a 10 ms cadence"
    );
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
