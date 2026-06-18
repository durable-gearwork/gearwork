//! Persisting timers and rebuilding the wheel after a restart.
//!
//! A timer's existence is durable because creating one appends a
//! [`WorkflowEvent::TimerStarted`] to history, and firing one appends a
//! [`WorkflowEvent::TimerFired`]. The in-memory wheel is a performance cache; on
//! startup [`rebuild_wheel`] reconstructs it by replaying those events. A timer
//! that should have fired while the server was down fires immediately on rebuild.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use gearwork_storage::{ExecutionId, Store, WorkflowEvent};

use crate::error::EngineError;
use crate::timer::{TimerCallback, TimerEntry, TimerWheel};

/// Records a new timer in history. Call this when inserting into the wheel so
/// the timer survives a crash.
pub fn record_timer_started(
    store: &Store,
    execution_id: &ExecutionId,
    timer_id: Uuid,
    fire_at: DateTime<Utc>,
) -> Result<(), EngineError> {
    store.append_event(
        execution_id,
        &WorkflowEvent::TimerStarted { timer_id, fire_at },
    )?;
    Ok(())
}

/// Records that a timer fired. Call this when the wheel returns the entry so it
/// is not re-inserted on the next rebuild.
pub fn record_timer_fired(
    store: &Store,
    execution_id: &ExecutionId,
    timer_id: Uuid,
) -> Result<(), EngineError> {
    store.append_event(execution_id, &WorkflowEvent::TimerFired { timer_id })?;
    Ok(())
}

/// Computes a `sleep-until` task's wall-clock deadline from its args.
///
/// A sleep form carries either `:seconds <n>` (relative to `now`) or
/// `:timestamp "<rfc3339>"` (absolute). The parsed args put these under the
/// `seconds` / `timestamp` keys. A missing or malformed pair is a
/// [`EngineError::MalformedActivity`].
pub fn sleep_deadline(
    args: &serde_json::Value,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, EngineError> {
    if let Some(secs) = args.get("seconds").and_then(|v| v.as_f64()) {
        let millis = (secs * 1000.0).round() as i64;
        return Ok(now + chrono::Duration::milliseconds(millis));
    }
    if let Some(ts) = args.get("timestamp").and_then(|v| v.as_str()) {
        let parsed = DateTime::parse_from_rfc3339(ts)
            .map_err(|e| EngineError::MalformedActivity(format!("bad :timestamp: {e}")))?;
        return Ok(parsed.with_timezone(&Utc));
    }
    Err(EngineError::MalformedActivity(
        "sleep-until needs :seconds or :timestamp".into(),
    ))
}

/// The result of rebuilding the wheel: the populated wheel plus any timers whose
/// deadline had already passed and must fire right away.
pub struct RebuiltWheel {
    /// The reconstructed wheel, holding all still-pending future timers.
    pub wheel: TimerWheel,
    /// Timers that were already due at rebuild time — fire these immediately.
    pub already_due: Vec<TimerEntry>,
}

/// Reconstructs the timer wheel from the durable event log.
///
/// Three timer families are recovered, each from its own durable source:
///
/// - **Sleeps** — for every execution, `TimerStarted` is paired with
///   `TimerFired` by `timer_id`; any started-but-not-fired timer is still
///   pending. These use the [`TimerCallback::ResumeExecution`] callback.
///   Retry timers carry their replan in the `ActivityFailed` event and are
///   re-scheduled by the retry layer, not here.
/// - **Leases** — every outstanding lease record re-arms a
///   [`TimerCallback::LeaseExpired`] timer at its recorded deadline.
/// - **Schedule timeouts** — every task still waiting in a queue whose
///   payload carries a `schedule_timeout_seconds` re-arms a
///   [`TimerCallback::ScheduleTimeout`] timer, with the deadline computed
///   from the enqueue timestamp baked into its queue key.
///
/// A timer whose deadline passed while the server was down lands in
/// `already_due` for the caller to fire immediately.
pub async fn rebuild_wheel(store: &Store, now: DateTime<Utc>) -> Result<RebuiltWheel, EngineError> {
    let mut wheel = TimerWheel::new(now);
    let mut already_due = Vec::new();

    // A small closure-free helper: route an entry into the wheel or the
    // already-due list depending on its deadline.
    fn arm(
        wheel: &mut TimerWheel,
        already_due: &mut Vec<TimerEntry>,
        entry: TimerEntry,
        now: DateTime<Utc>,
    ) {
        if entry.fire_at > now {
            // insert can only fail on a past deadline, which we just ruled
            // out; treat a failure defensively as "fire now".
            if let Err(_e) = wheel.insert(entry.clone()) {
                already_due.push(entry);
            }
        } else {
            already_due.push(entry);
        }
    }

    for state in store.list_executions()? {
        // A live execution with a recorded deadline gets its deadline timer
        // re-armed; the handler re-checks the record before failing anything.
        let live = matches!(
            state.status,
            gearwork_storage::ExecutionStatus::Running
                | gearwork_storage::ExecutionStatus::Suspended
        );
        if let (true, Some(deadline_at)) = (live, state.deadline_at) {
            let entry = TimerEntry {
                timer_id: Uuid::new_v4(),
                execution_id: state.execution_id,
                fire_at: deadline_at,
                callback: TimerCallback::WorkflowDeadline,
            };
            arm(&mut wheel, &mut already_due, entry, now);
        }

        let history = store.read_history(&state.execution_id)?;
        // started: timer_id -> fire_at; remove on fired.
        let mut pending: HashMap<Uuid, DateTime<Utc>> = HashMap::new();
        for (_seq, event) in history {
            match event {
                WorkflowEvent::TimerStarted { timer_id, fire_at } => {
                    pending.insert(timer_id, fire_at);
                }
                WorkflowEvent::TimerFired { timer_id } => {
                    pending.remove(&timer_id);
                }
                _ => {}
            }
        }
        for (timer_id, fire_at) in pending {
            let entry = TimerEntry {
                timer_id,
                execution_id: state.execution_id,
                fire_at,
                callback: TimerCallback::ResumeExecution,
            };
            arm(&mut wheel, &mut already_due, entry, now);
        }
    }

    // Outstanding leases: the durable lease records are the source of truth.
    for (activity_id, lease) in store.list_leases()? {
        let entry = TimerEntry {
            timer_id: Uuid::new_v4(),
            execution_id: lease.execution_id,
            fire_at: lease.expires_at,
            callback: TimerCallback::LeaseExpired { activity_id },
        };
        arm(&mut wheel, &mut already_due, entry, now);
    }

    // Schedule timeouts: recomputed from each waiting task's enqueue
    // timestamp. Tasks on the dead-letter queue (or whose payload is not an
    // `ActivityTask`, such as dead-letter wrappers) are skipped.
    for scanned in store.list_queued_tasks()? {
        if scanned.queue_name == crate::dispatcher::ERROR_QUEUE {
            continue;
        }
        let Ok(task) = serde_json::from_slice::<crate::activity::ActivityTask>(&scanned.payload)
        else {
            continue;
        };
        let Some(timeout_seconds) = task.schedule_timeout_seconds else {
            continue;
        };
        let enqueued_at = DateTime::from_timestamp_nanos(scanned.enqueued_at_nanos as i64);
        let entry = TimerEntry {
            timer_id: Uuid::new_v4(),
            execution_id: scanned.execution_id,
            fire_at: enqueued_at + chrono::Duration::seconds(timeout_seconds as i64),
            callback: TimerCallback::ScheduleTimeout {
                activity_id: scanned.activity_id,
                enqueued_at_nanos: scanned.enqueued_at_nanos,
            },
        };
        arm(&mut wheel, &mut already_due, entry, now);
    }

    Ok(RebuiltWheel { wheel, already_due })
}

#[cfg(test)]
mod tests {
    use super::*;
    use gearwork_storage::{ExecutionState, Store};

    fn temp_store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Store::open(dir.path()).expect("open");
        (dir, store)
    }

    fn seed_execution(store: &Store) -> ExecutionId {
        let id = ExecutionId::new();
        store
            .put_execution(&ExecutionState::new(id, "w", Utc::now()))
            .expect("put");
        id
    }

    #[tokio::test]
    async fn rebuild_reinserts_future_timers() {
        let (_dir, store) = temp_store();
        let exec = seed_execution(&store);
        let now = Utc::now();
        let timer_id = Uuid::new_v4();
        record_timer_started(&store, &exec, timer_id, now + chrono::Duration::seconds(60))
            .expect("record");

        let rebuilt = rebuild_wheel(&store, now).await.expect("rebuild");
        assert_eq!(rebuilt.wheel.len(), 1);
        assert!(rebuilt.already_due.is_empty());
    }

    #[tokio::test]
    async fn rebuild_fires_past_timers_immediately() {
        let (_dir, store) = temp_store();
        let exec = seed_execution(&store);
        let now = Utc::now();
        let timer_id = Uuid::new_v4();
        // Deadline already passed while the server was "down".
        record_timer_started(&store, &exec, timer_id, now - chrono::Duration::seconds(5))
            .expect("record");

        let rebuilt = rebuild_wheel(&store, now).await.expect("rebuild");
        assert!(rebuilt.wheel.is_empty());
        assert_eq!(rebuilt.already_due.len(), 1);
        assert_eq!(rebuilt.already_due[0].timer_id, timer_id);
    }

    #[tokio::test]
    async fn rebuild_rearms_deadlines_for_live_executions_only() {
        let (_dir, store) = temp_store();
        let now = Utc::now();

        // A live execution with a future deadline: re-armed.
        let live = ExecutionId::new();
        let mut state = ExecutionState::new(live, "w", now);
        state.deadline_at = Some(now + chrono::Duration::seconds(60));
        store.put_execution(&state).expect("put");

        // One whose deadline passed during downtime: fires immediately.
        let overdue = ExecutionId::new();
        let mut state = ExecutionState::new(overdue, "w", now);
        state.deadline_at = Some(now - chrono::Duration::seconds(60));
        store.put_execution(&state).expect("put");

        // A completed one: its deadline is moot.
        let done = ExecutionId::new();
        let mut state = ExecutionState::new(done, "w", now);
        state.deadline_at = Some(now + chrono::Duration::seconds(60));
        state.status = gearwork_storage::ExecutionStatus::Completed;
        store.put_execution(&state).expect("put");

        let rebuilt = rebuild_wheel(&store, now).await.expect("rebuild");
        assert_eq!(rebuilt.wheel.len(), 1);
        assert_eq!(rebuilt.already_due.len(), 1);
        assert_eq!(rebuilt.already_due[0].execution_id, overdue);
        assert!(matches!(
            rebuilt.already_due[0].callback,
            TimerCallback::WorkflowDeadline
        ));
    }

    #[tokio::test]
    async fn rebuild_recovers_outstanding_leases() {
        let (_dir, store) = temp_store();
        let exec = seed_execution(&store);
        let now = Utc::now();
        let live = Uuid::new_v4();
        let lapsed = Uuid::new_v4();
        for (aid, expires_at) in [
            (live, now + chrono::Duration::seconds(30)),
            (lapsed, now - chrono::Duration::seconds(30)),
        ] {
            store
                .put_lease(
                    aid,
                    &gearwork_storage::LeaseRecord {
                        execution_id: exec,
                        queue_name: "work".into(),
                        expires_at,
                        lease_seconds: 30,
                    },
                )
                .expect("put");
        }

        let rebuilt = rebuild_wheel(&store, now).await.expect("rebuild");
        assert_eq!(rebuilt.wheel.len(), 1, "the live lease is re-armed");
        assert_eq!(rebuilt.already_due.len(), 1, "the lapsed lease fires now");
        match &rebuilt.already_due[0].callback {
            TimerCallback::LeaseExpired { activity_id } => assert_eq!(*activity_id, lapsed),
            other => panic!("expected LeaseExpired, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn rebuild_recovers_schedule_timeouts_for_waiting_tasks() {
        let (_dir, store) = temp_store();
        let exec = seed_execution(&store);
        let now = Utc::now();
        let aid = Uuid::new_v4();
        let task = crate::activity::ActivityTask {
            activity_id: aid,
            parent_id: None,
            execution_id: exec,
            kind: crate::activity::ActivityKind::Activity,
            name: "remote".into(),
            args: serde_json::json!({}),
            cache_key: None,
            ttl_seconds: None,
            retry_policy: None,
            timeout_seconds: None,
            lease_seconds: None,
            schedule_timeout_seconds: Some(300),
            attempt: 0,
            rate_key: None,
            concurrency_key: None,
        };
        let payload = serde_json::to_vec(&task).expect("serialize");
        let enqueued_at_nanos = now.timestamp_nanos_opt().expect("nanos") as u128;
        store
            .enqueue_task(
                gearwork_storage::QueuedTask {
                    queue_name: "work",
                    activity_id: aid,
                    execution_id: exec,
                    payload: &payload,
                },
                enqueued_at_nanos,
            )
            .expect("enqueue");

        let rebuilt = rebuild_wheel(&store, now).await.expect("rebuild");
        assert_eq!(rebuilt.wheel.len(), 1, "the schedule timeout is re-armed");
        assert!(rebuilt.already_due.is_empty());
    }

    #[tokio::test]
    async fn fired_timers_are_not_reinserted() {
        let (_dir, store) = temp_store();
        let exec = seed_execution(&store);
        let now = Utc::now();
        let timer_id = Uuid::new_v4();
        record_timer_started(&store, &exec, timer_id, now + chrono::Duration::seconds(60))
            .expect("record");
        record_timer_fired(&store, &exec, timer_id).expect("fire");

        let rebuilt = rebuild_wheel(&store, now).await.expect("rebuild");
        assert!(rebuilt.wheel.is_empty());
        assert!(rebuilt.already_due.is_empty());
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
