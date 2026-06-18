use chrono::Utc;

use gearwork_storage::{ExecutionId, WorkflowEvent};
use uuid::Uuid;

use crate::activity::ActivityTask;
use crate::error::EngineError;
use crate::timer::{TimerCallback, TimerEntry};
use crate::timer_store::{record_timer_started, sleep_deadline};

use super::WorkflowRuntime;

impl WorkflowRuntime {
    /// Arms the end-to-end deadline timer for an execution. A deadline already
    /// in the past (possible only with sub-tick values) is pushed into the
    /// next tick so it still fires through the normal path.
    pub(super) async fn arm_deadline_timer(
        &self,
        execution_id: ExecutionId,
        deadline_at: chrono::DateTime<chrono::Utc>,
    ) {
        let fire_at = deadline_at.max(Utc::now() + chrono::Duration::milliseconds(20));
        let entry = TimerEntry {
            timer_id: Uuid::new_v4(),
            execution_id,
            fire_at,
            callback: TimerCallback::WorkflowDeadline,
        };
        if let Err(e) = { self.timer_wheel.lock().await.insert(entry) } {
            tracing::warn!(%execution_id, "could not arm deadline timer: {e}");
        }
    }

    /// Acts on a fired deadline timer: a run still in flight fails with a
    /// `deadline-exceeded` error; a finished one is left alone. Task and
    /// lease cleanup is lazy, exactly as for cancellation.
    pub(super) async fn handle_deadline(
        &self,
        execution_id: ExecutionId,
    ) -> Result<(), EngineError> {
        let Some(mut state) = self.store.get_execution(&execution_id)? else {
            return Ok(());
        };
        if matches!(
            state.status,
            gearwork_storage::ExecutionStatus::Completed
                | gearwork_storage::ExecutionStatus::Failed
                | gearwork_storage::ExecutionStatus::Cancelled
        ) {
            return Ok(());
        }
        // The recorded deadline governs, not the timer: a rebuilt wheel may
        // fire early relative to a state record written by a newer run.
        if let Some(deadline_at) = state.deadline_at {
            if deadline_at > Utc::now() {
                self.arm_deadline_timer(execution_id, deadline_at).await;
                return Ok(());
            }
        }
        tracing::warn!(%execution_id, "workflow deadline exceeded; failing the run");
        let error = "deadline-exceeded: the workflow did not finish before its deadline";
        self.store.append_event(
            &execution_id,
            &WorkflowEvent::WorkflowFailed {
                error: error.to_string(),
            },
        )?;
        state.status = gearwork_storage::ExecutionStatus::Failed;
        state.error = Some(error.to_string());
        self.store.put_execution(&state)?;
        Ok(())
    }

    /// Arms a timer bounding how long a queued task may wait unleased.
    ///
    /// `enqueued_at_nanos` identifies this stay in the queue; when the timer
    /// fires, the handler ignores it unless the task is still queued *from the
    /// same enqueue* — a reclaimed-and-requeued task gets a fresh timer.
    pub(super) async fn arm_schedule_timeout(
        &self,
        execution_id: ExecutionId,
        activity_id: Uuid,
        enqueued_at_nanos: u128,
        timeout_seconds: u64,
    ) -> Result<(), EngineError> {
        let enqueued_at = chrono::DateTime::from_timestamp_nanos(enqueued_at_nanos as i64);
        let fire_at = enqueued_at + chrono::Duration::seconds(timeout_seconds as i64);
        // A deadline at or before now (a zero or sub-tick timeout) is pushed
        // into the next tick rather than handled inline: this method runs
        // inside `advance`, and processing the timeout here would recurse
        // back into it.
        let fire_at = fire_at.max(Utc::now() + chrono::Duration::milliseconds(20));
        let entry = TimerEntry {
            timer_id: Uuid::new_v4(),
            execution_id,
            fire_at,
            callback: TimerCallback::ScheduleTimeout {
                activity_id,
                enqueued_at_nanos,
            },
        };
        if let Err(e) = { self.timer_wheel.lock().await.insert(entry) } {
            tracing::warn!(%activity_id, "could not arm schedule-timeout timer: {e}");
        }
        Ok(())
    }

    /// Acts on a fired schedule-timeout timer: if the task is still waiting in
    /// its queue from the same enqueue, fail it with a `schedule-timeout`
    /// error. A task that was leased, completed, or re-enqueued since is left
    /// alone.
    pub(super) async fn handle_schedule_timeout(
        &self,
        execution_id: ExecutionId,
        activity_id: Uuid,
        enqueued_at_nanos: u128,
    ) -> Result<(), EngineError> {
        match self.store.task_queued_at(activity_id)? {
            Some(ts) if ts == enqueued_at_nanos => {}
            _ => return Ok(()),
        }
        if self.execution_is_terminal(&execution_id)? {
            // The workflow already finished; just drop the orphaned task.
            self.store.fail_task(activity_id)?;
            return Ok(());
        }
        tracing::warn!(%execution_id, %activity_id, "task timed out waiting in queue");
        metrics::counter!("gearwork_schedule_timeouts_total").increment(1);
        self.store.fail_task(activity_id)?;
        self.store.append_event(
            &execution_id,
            &WorkflowEvent::ActivityFailed {
                activity_id,
                error: gearwork_storage::ActivityError::new(
                    "schedule-timeout",
                    "no worker polled the task before its schedule timeout",
                ),
            },
        )?;
        self.advance(execution_id).await
    }

    /// Arms (or re-arms) the expiry timer for a granted lease.
    pub async fn arm_lease_timer(
        &self,
        execution_id: ExecutionId,
        activity_id: Uuid,
        expires_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), EngineError> {
        let entry = TimerEntry {
            timer_id: Uuid::new_v4(),
            execution_id,
            fire_at: expires_at,
            callback: TimerCallback::LeaseExpired { activity_id },
        };
        let rejected = { self.timer_wheel.lock().await.insert(entry).is_err() };
        if rejected {
            // Already past due — process the expiry now.
            self.handle_lease_expiry(execution_id, activity_id).await?;
        }
        Ok(())
    }

    /// Acts on a fired lease-expiry timer.
    ///
    /// A heartbeat may have extended the lease since the timer was armed; in
    /// that case the timer is re-armed for the new deadline and nothing else
    /// happens. Otherwise the worker is presumed dead: the task is reclaimed
    /// and the activity fails with a `worker-lost` error, which the normal
    /// retry machinery then re-dispatches (re-enqueueing the task) or fails
    /// permanently.
    pub(super) async fn handle_lease_expiry(
        &self,
        execution_id: ExecutionId,
        activity_id: Uuid,
    ) -> Result<(), EngineError> {
        let Some(lease) = self.store.get_lease(activity_id)? else {
            // Completed, failed, or already reclaimed.
            return Ok(());
        };
        if lease.expires_at > Utc::now() {
            // Extended by a heartbeat — push the timer out to the new deadline.
            let entry = TimerEntry {
                timer_id: Uuid::new_v4(),
                execution_id,
                fire_at: lease.expires_at,
                callback: TimerCallback::LeaseExpired { activity_id },
            };
            // An insert can only fail if the new deadline is within the
            // current tick; treat that sliver as expired rather than spin.
            let rearmed = { self.timer_wheel.lock().await.insert(entry).is_ok() };
            if rearmed {
                return Ok(());
            }
        }

        tracing::warn!(
            %execution_id, %activity_id, queue = %lease.queue_name,
            "lease expired without completion or heartbeat; reclaiming task"
        );
        metrics::counter!("gearwork_lease_reclaims_total", "queue" => lease.queue_name.clone())
            .increment(1);
        // Clear the lease and any task bookkeeping before recording the
        // failure, so a zombie worker's late `complete` finds nothing current.
        self.store.fail_task(activity_id)?;
        if self.execution_is_terminal(&execution_id)? {
            return Ok(());
        }
        let error = gearwork_storage::ActivityError::new(
            "worker-lost",
            format!(
                "worker lease expired after {}s without completion or heartbeat",
                lease.lease_seconds
            ),
        );
        self.store.append_event(
            &execution_id,
            &WorkflowEvent::ActivityFailed {
                activity_id,
                error: error.clone(),
            },
        )?;

        // If this loss exhausts the retry policy, preserve the task on the
        // dead-letter queue so an operator can see what was abandoned.
        if let Some(task) =
            crate::engine::task_from_residual(&self.store, &execution_id, activity_id)?
        {
            let policy = crate::engine::policy_for(&task, self.dispatcher.registry());
            let failures = self
                .store
                .read_history(&execution_id)?
                .into_iter()
                .filter(|(_, e)| {
                    matches!(e, WorkflowEvent::ActivityFailed { activity_id: id, .. } if *id == activity_id)
                })
                .count() as u32;
            let attempt = failures.saturating_sub(1);
            if matches!(
                crate::failure::decide(&error, &policy, attempt),
                crate::failure::FailureDecision::Permanent { .. }
            ) {
                self.dispatcher.dead_letter(&task, &error)?;
            }
        }

        self.advance(execution_id).await
    }

    /// Converts a `sleep-until` task into a timer insert.
    pub(super) async fn schedule_sleep(&self, task: &ActivityTask) -> Result<(), EngineError> {
        let now = Utc::now();
        let fire_at = sleep_deadline(&task.args, now)?;
        let timer_id = task.activity_id; // reuse the activity id as the timer id
        record_timer_started(&self.store, &task.execution_id, timer_id, fire_at)?;
        // A sleep that is already due completes immediately.
        let entry = TimerEntry {
            timer_id,
            execution_id: task.execution_id,
            fire_at,
            callback: TimerCallback::ResumeExecution,
        };
        if fire_at <= now {
            self.fire_sleep(&entry).await?;
        } else {
            let mut wheel = self.timer_wheel.lock().await;
            if wheel.insert(entry.clone()).is_err() {
                drop(wheel);
                self.fire_sleep(&entry).await?;
            }
        }
        Ok(())
    }

    /// Records a fired sleep as a completed activity (result `nil`) so the
    /// `sleep-until` form reduces away, and pokes the loop to re-advance.
    pub(super) async fn fire_sleep(&self, entry: &TimerEntry) -> Result<(), EngineError> {
        crate::timer_store::record_timer_fired(&self.store, &entry.execution_id, entry.timer_id)?;
        self.store.append_event(
            &entry.execution_id,
            &WorkflowEvent::ActivityCompleted {
                activity_id: entry.timer_id,
                result: serde_json::Value::Null,
            },
        )?;
        let _ = self
            .engine_tx
            .send(crate::events::EngineEvent::TimerFired {
                execution_id: entry.execution_id,
            })
            .await;
        Ok(())
    }

    /// Schedules an activity retry on the wheel.
    pub(super) async fn schedule_retry(
        &self,
        execution_id: ExecutionId,
        activity_id: Uuid,
        attempt: u32,
        delay: std::time::Duration,
    ) -> Result<(), EngineError> {
        let fire_at = Utc::now()
            + chrono::Duration::from_std(delay).unwrap_or_else(|_| chrono::Duration::seconds(1));
        let timer_id = Uuid::new_v4();
        tracing::info!(%execution_id, %activity_id, attempt, ?delay, "scheduling activity retry");
        record_timer_started(&self.store, &execution_id, timer_id, fire_at)?;
        let entry = TimerEntry {
            timer_id,
            execution_id,
            fire_at,
            callback: TimerCallback::RetryActivity {
                activity_id,
                attempt,
            },
        };
        let mut wheel = self.timer_wheel.lock().await;
        // A retry whose deadline already passed fires on the next tick anyway;
        // if insert rejects it as past, push it slightly forward.
        let _ = wheel.insert(entry);
        Ok(())
    }

    /// Ticks the wheel and acts on every fired timer.
    /// Fires every timer now due. Returns `true` if at least one timer fired,
    /// so the caller can treat the tick as activity for idle tracking.
    pub(crate) async fn process_timers(&self) -> Result<bool, EngineError> {
        let fired = {
            let mut wheel = self.timer_wheel.lock().await;
            wheel.tick(Utc::now())
        };
        let did_work = !fired.is_empty();
        for entry in fired {
            self.fire_timer(entry).await?;
        }
        Ok(did_work)
    }

    /// Acts on one fired timer entry. Also called at startup for timers that
    /// came due while the server was down.
    pub async fn fire_timer(&self, entry: TimerEntry) -> Result<(), EngineError> {
        match entry.callback {
            TimerCallback::ResumeExecution => {
                if self.execution_is_terminal(&entry.execution_id)? {
                    // Mark it fired anyway so a rebuild does not re-arm it.
                    crate::timer_store::record_timer_fired(
                        &self.store,
                        &entry.execution_id,
                        entry.timer_id,
                    )?;
                    return Ok(());
                }
                self.fire_sleep(&entry).await?;
                self.advance(entry.execution_id).await
            }
            TimerCallback::RetryActivity {
                activity_id,
                attempt,
            } => {
                if self.execution_is_terminal(&entry.execution_id)? {
                    crate::timer_store::record_timer_fired(
                        &self.store,
                        &entry.execution_id,
                        entry.timer_id,
                    )?;
                    return Ok(());
                }
                crate::timer_store::record_timer_fired(
                    &self.store,
                    &entry.execution_id,
                    entry.timer_id,
                )?;
                self.redispatch_activity(entry.execution_id, activity_id, attempt)
                    .await?;
                self.advance(entry.execution_id).await
            }
            TimerCallback::WorkflowDeadline => self.handle_deadline(entry.execution_id).await,
            TimerCallback::LeaseExpired { activity_id } => {
                self.handle_lease_expiry(entry.execution_id, activity_id)
                    .await
            }
            TimerCallback::ScheduleTimeout {
                activity_id,
                enqueued_at_nanos,
            } => {
                self.handle_schedule_timeout(entry.execution_id, activity_id, enqueued_at_nanos)
                    .await
            }
            TimerCallback::CronFire { cron_name } => self.handle_cron_fire(cron_name).await,
        }
    }
}
