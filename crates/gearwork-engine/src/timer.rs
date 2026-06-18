//! A hierarchical timer wheel for workflow sleeps and activity retries.
//!
//! Why a wheel and not a database query: scanning the history for expired
//! timers on every tick is O(N) over potentially millions of rows. A wheel is
//! O(1) to insert and O(1) to check per tick. Durability — surviving a crash —
//! is met not by querying continuously but by rebuilding the wheel from the
//! event log once at startup ([`rebuild_wheel`](crate::timer_store::rebuild_wheel)).
//!
//! The wheel is a canonical *nested* hierarchy: each level's slot spans one full
//! revolution of the level below it, plus an overflow map for the far future.
//!
//! | Level | Slots | Resolution | Span      |
//! |-------|-------|------------|-----------|
//! | 0     | 256   | 10 ms      | 0–2.56 s  |
//! | 1     | 256   | 2.56 s     | 0–~10.9 m |
//! | 2     | 512   | ~10.9 m    | 0–~93 d   |
//! | over  | —     | —          | beyond    |
//!
//! Each tick advances level 0 by one 10 ms slot. When level 0 completes a
//! revolution the corresponding level-1 slot cascades down into the finer
//! levels; likewise level 2 into level 1, and the overflow
//! [`std::collections::BTreeMap`] into level 2. An entry lives in exactly one
//! slot and cascades at most once per level, which is what keeps insertion and
//! per-tick cost O(1).
//!
//! The nested resolutions differ from a flat "10 ms / 1 s / 60 s" scheme: clean
//! nesting is what makes the cascade correct and O(1). For workflow scheduling
//! the coarser upper-level granularity is immaterial — a multi-minute or
//! multi-hour sleep does not need sub-second precision at its deadline.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use gearwork_storage::ExecutionId;

/// One scheduled timer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimerEntry {
    /// Stable id of the timer.
    pub timer_id: Uuid,
    /// The execution the timer belongs to.
    pub execution_id: ExecutionId,
    /// When the timer should fire (wall clock).
    pub fire_at: DateTime<Utc>,
    /// What firing the timer should do.
    pub callback: TimerCallback,
}

/// What happens when a timer fires.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TimerCallback {
    /// Resume the suspended execution (a `sleep-until` elapsed).
    ResumeExecution,
    /// Retry a failed activity at the given attempt number.
    RetryActivity {
        /// The activity to retry.
        activity_id: Uuid,
        /// The attempt number this retry represents.
        attempt: u32,
    },
    /// A worker's lease on a queue task may have lapsed. The handler checks
    /// the durable lease record: a heartbeat may have extended it, in which
    /// case the timer is re-armed instead of reclaiming the task.
    LeaseExpired {
        /// The leased activity.
        activity_id: Uuid,
    },
    /// A workflow's end-to-end deadline arrived. If the execution is still in
    /// flight it fails with a `deadline-exceeded` error; a finished one is
    /// left alone.
    WorkflowDeadline,
    /// A queued task may have waited too long without being polled. The
    /// handler checks whether the task is still sitting in its queue *from
    /// the same enqueue*; if a worker has since leased it, or it was
    /// reclaimed and re-enqueued, nothing happens.
    ScheduleTimeout {
        /// The queued activity.
        activity_id: Uuid,
        /// The enqueue timestamp this timer was armed for, identifying one
        /// stay in the queue.
        enqueued_at_nanos: u128,
    },
    /// A cron schedule's next-fire time arrived. The handler starts a new
    /// execution of the cron's workflow and then schedules the next firing.
    /// Unlike execution-scoped timers, `CronFire` has no `execution_id` —
    /// it creates one.
    CronFire {
        /// The name of the cron schedule to fire.
        cron_name: String,
    },
}

const TICK_MS: u64 = 10;
const L0_SLOTS: u64 = 256;
const L1_SLOTS: u64 = 256;
const L2_SLOTS: u64 = 512;

// A canonical nested wheel: each level's slot spans one full revolution of the
// level below it. Resolutions follow from the slot counts:
//   L0: 1 base tick per slot      → 10 ms,   span 2.56 s
//   L1: L0_SLOTS ticks per slot   → 2.56 s,  span ~10.9 min
//   L2: L0*L1 ticks per slot      → ~10.9 m, span ~93 days
// The nesting is what keeps insertion and per-tick cost O(1): an entry lives in
// exactly one slot and cascades down at most once per level as time approaches.
const L0_SPAN: u64 = L0_SLOTS; // 256 ticks = 2.56 s
const L1_SPAN: u64 = L0_SLOTS * L1_SLOTS; // 65 536 ticks ≈ 10.9 min
const L2_SPAN: u64 = L0_SLOTS * L1_SLOTS * L2_SLOTS; // ≈ 93 days

/// Anything that can go wrong inserting into the wheel.
#[derive(Debug, thiserror::Error)]
pub enum TimerError {
    /// A timer's deadline was in the past at insertion (callers should fire it
    /// immediately rather than insert it).
    #[error("timer deadline is in the past")]
    PastDeadline,
}

/// A hierarchical timer wheel.
///
/// The wheel is driven by [`tick`](Self::tick), called once per `TICK_MS`. It
/// tracks elapsed ticks since a fixed epoch; deadlines are stored as absolute
/// tick counts so re-bucketing is a pure function of the current tick.
pub struct TimerWheel {
    /// Ticks elapsed since the epoch the wheel was created at.
    now_tick: u64,
    level0: Vec<Vec<Slotted>>,
    level1: Vec<Vec<Slotted>>,
    level2: Vec<Vec<Slotted>>,
    /// Timers beyond level 2's span, keyed by absolute deadline tick.
    overflow: BTreeMap<u64, Vec<Slotted>>,
    /// Wall-clock instant corresponding to `now_tick == 0`.
    epoch: DateTime<Utc>,
}

/// A timer entry paired with its absolute deadline tick.
#[derive(Clone)]
struct Slotted {
    deadline_tick: u64,
    entry: TimerEntry,
}

impl TimerWheel {
    /// Creates an empty wheel whose tick-0 epoch is `epoch`.
    ///
    /// Deadlines are computed relative to this epoch, so all inserts must use
    /// `fire_at` values comparable to it. Production passes `Utc::now()`.
    pub fn new(epoch: DateTime<Utc>) -> Self {
        Self {
            now_tick: 0,
            level0: vec![Vec::new(); L0_SLOTS as usize],
            level1: vec![Vec::new(); L1_SLOTS as usize],
            level2: vec![Vec::new(); L2_SLOTS as usize],
            overflow: BTreeMap::new(),
            epoch,
        }
    }

    /// The wheel's tick-0 epoch.
    pub fn epoch(&self) -> DateTime<Utc> {
        self.epoch
    }

    /// Converts a wall-clock instant into an absolute tick count from the epoch,
    /// rounding up so a timer never fires early.
    fn tick_of(&self, when: DateTime<Utc>) -> u64 {
        let delta_ms = (when - self.epoch).num_milliseconds();
        if delta_ms <= 0 {
            0
        } else {
            delta_ms as u64 / TICK_MS + u64::from(!(delta_ms as u64).is_multiple_of(TICK_MS))
        }
    }

    /// Inserts a timer. Returns [`TimerError::PastDeadline`] if the deadline is
    /// at or before the current tick — the caller should fire it immediately
    /// instead of scheduling it.
    pub fn insert(&mut self, entry: TimerEntry) -> Result<(), TimerError> {
        let deadline_tick = self.tick_of(entry.fire_at);
        if deadline_tick <= self.now_tick {
            return Err(TimerError::PastDeadline);
        }
        self.place(Slotted {
            deadline_tick,
            entry,
        });
        Ok(())
    }

    /// Places an entry into the finest level that can hold its remaining delay.
    ///
    /// Slot index within a level is the deadline expressed in that level's slot
    /// units, modulo the slot count — the standard nested-wheel addressing.
    fn place(&mut self, s: Slotted) {
        let delta = s.deadline_tick.saturating_sub(self.now_tick);
        if delta < L0_SPAN {
            let slot = (s.deadline_tick % L0_SLOTS) as usize;
            self.level0[slot].push(s);
        } else if delta < L1_SPAN {
            let slot = ((s.deadline_tick / L0_SLOTS) % L1_SLOTS) as usize;
            self.level1[slot].push(s);
        } else if delta < L2_SPAN {
            let slot = ((s.deadline_tick / (L0_SLOTS * L1_SLOTS)) % L2_SLOTS) as usize;
            self.level2[slot].push(s);
        } else {
            self.overflow.entry(s.deadline_tick).or_default().push(s);
        }
    }

    /// Advances the wheel to `new_now_tick`, returning every entry that fired.
    ///
    /// Stepping is single-tick so cascading across level boundaries stays
    /// correct, but empty stretches are skipped: when nothing can cascade or
    /// fire before the next deadline, `now_tick` jumps straight there. That keeps
    /// a far-future advance (a multi-day sleep) cheap instead of iterating every
    /// 10 ms slot between here and then.
    fn advance_to(&mut self, new_now_tick: u64) -> Vec<TimerEntry> {
        let mut fired = Vec::new();
        while self.now_tick < new_now_tick {
            // Skip ahead to the next tick where work could happen: the earliest
            // of the next deadline and the next cascade boundary. If that is
            // past the target, we are done.
            if let Some(skip_to) = self.next_event_tick() {
                let jump = skip_to.min(new_now_tick);
                if jump > self.now_tick + 1 {
                    // Nothing fires or cascades strictly between now and `jump`,
                    // so we may set the cursor directly to `jump - 1` and then
                    // fall through to process tick `jump`.
                    self.now_tick = jump - 1;
                }
            } else if new_now_tick > self.now_tick + 1 {
                // No timers at all — jump to the target.
                self.now_tick = new_now_tick - 1;
            }

            self.now_tick += 1;

            // Cascade level 1 → finer when level 0 completes a revolution.
            if self.now_tick.is_multiple_of(L0_SPAN) {
                let slot = ((self.now_tick / L0_SPAN) % L1_SLOTS) as usize;
                for s in std::mem::take(&mut self.level1[slot]) {
                    self.place(s);
                }
            }
            // Cascade level 2 → finer when level 1 completes a revolution.
            if self.now_tick.is_multiple_of(L1_SPAN) {
                let slot = ((self.now_tick / L1_SPAN) % L2_SLOTS) as usize;
                for s in std::mem::take(&mut self.level2[slot]) {
                    self.place(s);
                }
            }
            // Cascade overflow → finer when level 2 completes a revolution.
            if self.now_tick.is_multiple_of(L2_SPAN) {
                let horizon = self.now_tick + L2_SPAN;
                let due: Vec<u64> = self.overflow.range(..horizon).map(|(k, _)| *k).collect();
                for k in due {
                    if let Some(entries) = self.overflow.remove(&k) {
                        for s in entries {
                            self.place(s);
                        }
                    }
                }
            }

            // Fire everything in the level-0 slot we just landed on.
            let slot = (self.now_tick % L0_SLOTS) as usize;
            let here = std::mem::take(&mut self.level0[slot]);
            let mut keep = Vec::new();
            for s in here {
                if s.deadline_tick <= self.now_tick {
                    fired.push(s.entry);
                } else {
                    keep.push(s);
                }
            }
            self.level0[slot] = keep;
        }
        fired
    }

    /// The next tick at which something could fire or a cascade is required: the
    /// minimum of the earliest scheduled deadline and the next cascade boundary
    /// for any non-empty coarse level. `None` when the wheel is empty.
    ///
    /// This is what lets [`advance_to`] skip empty spans. It is intentionally
    /// conservative — it may return a boundary where nothing actually moves —
    /// but never skips a tick where something should have fired.
    fn next_event_tick(&self) -> Option<u64> {
        let mut next: Option<u64> = None;
        let mut consider = |t: u64| {
            next = Some(match next {
                Some(c) => c.min(t),
                None => t,
            });
        };

        // Earliest deadline currently in level 0 (within the next revolution).
        for slot in &self.level0 {
            for s in slot {
                consider(s.deadline_tick);
            }
        }
        // If a coarser level holds anything, the next cascade boundary for that
        // level bounds when its entries must be re-placed.
        if self.level1.iter().any(|s| !s.is_empty()) {
            let boundary = ((self.now_tick / L0_SPAN) + 1) * L0_SPAN;
            consider(boundary);
        }
        if self.level2.iter().any(|s| !s.is_empty()) {
            let boundary = ((self.now_tick / L1_SPAN) + 1) * L1_SPAN;
            consider(boundary);
        }
        if !self.overflow.is_empty() {
            let boundary = ((self.now_tick / L2_SPAN) + 1) * L2_SPAN;
            consider(boundary);
        }
        next
    }

    /// Number of entries parked in the overflow map. Test helper.
    #[cfg(test)]
    pub fn overflow_len(&self) -> usize {
        self.overflow.values().map(Vec::len).sum()
    }

    /// Advances the wheel to wall-clock `now`, returning entries that fired.
    ///
    /// The runtime calls this once per `TICK_MS`. Passing a `now` that has
    /// jumped forward by many ticks (after a pause) is handled: the wheel steps
    /// internally one tick at a time so nothing is skipped.
    pub fn tick(&mut self, now: DateTime<Utc>) -> Vec<TimerEntry> {
        let target = self.tick_of(now);
        if target <= self.now_tick {
            return Vec::new();
        }
        self.advance_to(target)
    }

    /// The number of timers currently scheduled across all levels. Test/metric
    /// helper.
    pub fn len(&self) -> usize {
        let l0: usize = self.level0.iter().map(Vec::len).sum();
        let l1: usize = self.level1.iter().map(Vec::len).sum();
        let l2: usize = self.level2.iter().map(Vec::len).sum();
        let ov: usize = self.overflow.values().map(Vec::len).sum();
        l0 + l1 + l2 + ov
    }

    /// True when no timers are scheduled.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(fire_at: DateTime<Utc>) -> TimerEntry {
        TimerEntry {
            timer_id: Uuid::new_v4(),
            execution_id: ExecutionId::new(),
            fire_at,
            callback: TimerCallback::ResumeExecution,
        }
    }

    fn epoch() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .expect("parse epoch")
            .with_timezone(&Utc)
    }

    #[test]
    fn fires_a_near_timer_at_the_right_tick() {
        let e0 = epoch();
        let mut wheel = TimerWheel::new(e0);
        // 50 ms out → tick 5.
        wheel
            .insert(entry(e0 + chrono::Duration::milliseconds(50)))
            .expect("insert");
        // Before 50 ms: nothing.
        assert!(wheel
            .tick(e0 + chrono::Duration::milliseconds(40))
            .is_empty());
        // At/after 50 ms: fires once.
        let fired = wheel.tick(e0 + chrono::Duration::milliseconds(60));
        assert_eq!(fired.len(), 1);
        assert!(wheel.is_empty());
    }

    #[test]
    fn fires_a_level1_timer() {
        let e0 = epoch();
        let mut wheel = TimerWheel::new(e0);
        // 10 s out — lands in level 1.
        wheel
            .insert(entry(e0 + chrono::Duration::seconds(10)))
            .expect("insert");
        assert!(wheel.tick(e0 + chrono::Duration::seconds(9)).is_empty());
        let fired = wheel.tick(e0 + chrono::Duration::seconds(11));
        assert_eq!(fired.len(), 1);
    }

    #[test]
    fn fires_a_level2_timer() {
        let e0 = epoch();
        let mut wheel = TimerWheel::new(e0);
        // 30 min out — lands in level 2.
        wheel
            .insert(entry(e0 + chrono::Duration::minutes(30)))
            .expect("insert");
        assert!(wheel.tick(e0 + chrono::Duration::minutes(29)).is_empty());
        let fired = wheel.tick(e0 + chrono::Duration::minutes(31));
        assert_eq!(fired.len(), 1);
    }

    #[test]
    fn overflow_timer_eventually_fires() {
        let e0 = epoch();
        let mut wheel = TimerWheel::new(e0);
        // 100 days out — beyond level 2's ~93-day span, so it lands in overflow.
        let when = e0 + chrono::Duration::days(100);
        wheel.insert(entry(when)).expect("insert");
        assert_eq!(wheel.len(), 1);
        // It is genuinely in the overflow map, not a wheel level.
        assert!(wheel.overflow_len() > 0, "should be parked in overflow");
        // Jump straight past its deadline; the cascade pulls it down and fires.
        let fired = wheel.tick(when + chrono::Duration::seconds(1));
        assert_eq!(fired.len(), 1, "overflow timer must fire after migration");
        assert!(wheel.is_empty());
    }

    #[test]
    fn past_deadline_is_rejected() {
        let e0 = epoch();
        let mut wheel = TimerWheel::new(e0);
        wheel.tick(e0 + chrono::Duration::seconds(5));
        let err = wheel
            .insert(entry(e0 + chrono::Duration::seconds(1)))
            .expect_err("should reject");
        assert!(matches!(err, TimerError::PastDeadline));
    }

    #[test]
    fn many_timers_each_fire_once() {
        let e0 = epoch();
        let mut wheel = TimerWheel::new(e0);
        // A spread across all three levels.
        for ms in [20, 100, 2000, 5000, 90_000, 200_000] {
            wheel
                .insert(entry(e0 + chrono::Duration::milliseconds(ms)))
                .expect("insert");
        }
        assert_eq!(wheel.len(), 6);
        let fired = wheel.tick(e0 + chrono::Duration::milliseconds(250_000));
        assert_eq!(fired.len(), 6);
        assert!(wheel.is_empty());
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
