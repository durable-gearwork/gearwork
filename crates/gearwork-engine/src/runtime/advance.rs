use chrono::Utc;

use gearwork_storage::{ExecutionId, WorkflowEvent};
use uuid::Uuid;

use crate::activity::{ActivityKind, ActivityTask};
use crate::dispatcher::ActivityDispatchOutcome;
use crate::engine::{residualize_with_digest, HistoryDigest, ResidualizeOutcome};
use crate::error::EngineError;
use crate::events::EngineEvent;

use super::WorkflowRuntime;

/// How an advance turn ended, so [`advance`](WorkflowRuntime::advance) knows
/// whether to retire or retain the execution's history digest.
enum Disposition {
    /// The execution completed or failed — it will never advance again.
    Terminal,
    /// The execution is waiting on external work (or hit the per-turn bound).
    Suspended,
}

impl WorkflowRuntime {
    /// Advances one execution as far as it can go this turn.
    ///
    /// Residualizes, then handles the outcome: completed/failed terminate;
    /// suspended dispatches each new task. A synchronous dispatch result is
    /// written to history and the execution is re-advanced (looping here rather
    /// than recursing) until it suspends on external work, completes, or fails.
    pub async fn advance(&self, execution_id: ExecutionId) -> Result<(), EngineError> {
        // A finished or cancelled execution is never advanced; without this
        // guard a late event could resurrect it through residualization.
        if self.execution_is_terminal(&execution_id)? {
            return Ok(());
        }
        // Take this execution's incremental history fold out of the cache for
        // the duration of the turn (or start a fresh one). It is reused across
        // every loop iteration below, so each `residualize_with_digest` scans
        // only events appended since the previous pass instead of the whole log.
        let mut digest = {
            let mut cache = self.history_digests.lock().await;
            cache.remove(&execution_id).unwrap_or_default()
        };
        let result = self.advance_loop(execution_id, &mut digest).await;
        // A completed/failed execution will never advance again, so drop its
        // digest; otherwise return it to the cache for the next turn.
        match &result {
            Ok(Disposition::Terminal) => {}
            _ => {
                self.history_digests
                    .lock()
                    .await
                    .insert(execution_id, digest);
            }
        }
        result.map(|_| ())
    }

    /// The synchronous advance loop, factored out so [`advance`](Self::advance)
    /// can manage the per-execution [`HistoryDigest`] around it regardless of
    /// how the loop exits.
    async fn advance_loop(
        &self,
        execution_id: ExecutionId,
        digest: &mut HistoryDigest,
    ) -> Result<Disposition, EngineError> {
        // Bound the synchronous loop so a pathological workflow cannot spin
        // forever in one turn; anything still pending yields to the channel.
        for iteration in 0..10_000 {
            // Each iteration may drive several synchronous fjall writes, which
            // block the calling thread when the store applies backpressure.
            // Yield periodically so the runtime can poll the listener, drain
            // the engine channel, and let the store's flush workers make
            // progress instead of starving behind a hot reduction loop.
            if iteration > 0 && iteration % 64 == 0 {
                tokio::task::yield_now().await;
            }
            let outcome = residualize_with_digest(
                &self.store,
                &execution_id,
                self.config_factory.as_ref(),
                self.dispatcher.registry(),
                digest,
            )
            .await?;
            match outcome {
                ResidualizeOutcome::Completed { result } => {
                    // If this is a child execution, notify the parent.
                    let parent_entry = {
                        let map = self.child_map.lock().await;
                        map.get(&execution_id).copied()
                    };
                    if let Some((parent_id, activity_id)) = parent_entry {
                        let _ = self
                            .engine_tx
                            .send(EngineEvent::ChildWorkflowCompleted {
                                parent_execution_id: parent_id,
                                child_execution_id: execution_id,
                                activity_id,
                                result,
                            })
                            .await;
                    }
                    return Ok(Disposition::Terminal);
                }
                ResidualizeOutcome::Failed { .. } => {
                    // Failed child: inject an error into the parent.
                    let parent_entry = {
                        let map = self.child_map.lock().await;
                        map.get(&execution_id).copied()
                    };
                    if let Some((parent_id, activity_id)) = parent_entry {
                        {
                            let mut map = self.child_map.lock().await;
                            map.remove(&execution_id);
                        }
                        let error_value = serde_json::json!({
                            "error": true,
                            "error-type": "child-workflow-failed",
                            "message": format!("child execution {} failed", execution_id),
                        });
                        let _ = self
                            .engine_tx
                            .send(EngineEvent::ChildWorkflowCompleted {
                                parent_execution_id: parent_id,
                                child_execution_id: execution_id,
                                activity_id,
                                result: error_value,
                            })
                            .await;
                    }
                    return Ok(Disposition::Terminal);
                }
                ResidualizeOutcome::Suspended { tasks, retries } => {
                    // Schedule retries on the wheel, deduping so a re-advance
                    // while a retry is already pending does not double-schedule.
                    for retry in retries {
                        let already = {
                            let mut guard = self.scheduled_retries.lock().await;
                            let entry = guard.entry(retry.activity_id).or_insert(0);
                            if *entry >= retry.attempt {
                                true
                            } else {
                                *entry = retry.attempt;
                                false
                            }
                        };
                        if !already {
                            self.schedule_retry(
                                execution_id,
                                retry.activity_id,
                                retry.attempt,
                                retry.delay,
                            )
                            .await?;
                        }
                    }

                    let mut made_progress = false;
                    for task in tasks {
                        if self.dispatch_task(task).await? {
                            made_progress = true;
                        }
                    }
                    // If a synchronous result landed, loop and re-advance.
                    // Otherwise the execution waits for an external event.
                    if !made_progress {
                        return Ok(Disposition::Suspended);
                    }
                }
            }
        }
        // Hit the per-turn iteration bound with work still pending; the digest
        // is kept so the next turn resumes the incremental fold.
        Ok(Disposition::Suspended)
    }

    /// Transitions an activity's index record to `status`, if the record
    /// exists. A no-op when the activity was never indexed (internal kinds like
    /// save-result never write a record). Failures to read/write are swallowed
    /// with a warning: the index is observability, not correctness state, and
    /// must never block the reduction loop.
    fn mark_activity_record(
        &self,
        activity_id: Uuid,
        status: gearwork_storage::ActivityStatus,
    ) -> Result<(), EngineError> {
        match self.store.get_activity_record(activity_id) {
            Ok(Some(mut record)) => {
                record.status = status;
                record.updated_at = Utc::now();
                if let Err(e) = self.store.put_activity_record(&record) {
                    tracing::warn!(%activity_id, error = %e, "failed to update activity record status");
                }
            }
            Ok(None) => {}
            Err(e) => {
                tracing::warn!(%activity_id, error = %e, "failed to read activity record for status update");
            }
        }
        Ok(())
    }

    /// Dispatches one task. Returns `true` if a synchronous result (or sleep
    /// scheduling) was recorded, meaning the execution can be re-advanced now.
    pub(super) async fn dispatch_task(&self, task: ActivityTask) -> Result<bool, EngineError> {
        // A sleep is a timer insert, not a dispatch.
        if task.kind == ActivityKind::Sleep {
            self.schedule_sleep(&task).await?;
            return Ok(false);
        }

        // save-result is handled inline: write to the results partition, record
        // the audit event, then signal completion so the execution re-advances.
        if task.kind == ActivityKind::SaveResult {
            let key = task
                .args
                .get("key")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let value = task
                .args
                .get("value")
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            let bytes = serde_json::to_vec(&value).map_err(EngineError::Serialize)?;
            let byte_len = bytes.len();
            self.store.put_result(&task.execution_id, &key, &bytes)?;
            self.store.append_event(
                &task.execution_id,
                &WorkflowEvent::ResultSaved {
                    key,
                    bytes: byte_len,
                },
            )?;
            self.store.append_event(
                &task.execution_id,
                &WorkflowEvent::ActivityCompleted {
                    activity_id: task.activity_id,
                    result: serde_json::Value::Null,
                },
            )?;
            return Ok(true);
        }

        // append-result: push a value onto a named list in the results partition.
        if task.kind == ActivityKind::AppendResult {
            let key = task
                .args
                .get("key")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let value = task
                .args
                .get("value")
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            let bytes = serde_json::to_vec(&value).map_err(EngineError::Serialize)?;
            let byte_len = bytes.len();
            self.store.append_result(&task.execution_id, &key, &bytes)?;
            self.store.append_event(
                &task.execution_id,
                &WorkflowEvent::ResultAppended {
                    key,
                    bytes: byte_len,
                },
            )?;
            self.store.append_event(
                &task.execution_id,
                &WorkflowEvent::ActivityCompleted {
                    activity_id: task.activity_id,
                    result: serde_json::Value::Null,
                },
            )?;
            return Ok(true);
        }

        // report-progress: update the execution's progress snapshot in place.
        if task.kind == ActivityKind::ReportProgress {
            let done = task.args.get("done").and_then(|v| v.as_u64()).unwrap_or(0);
            let total = task.args.get("total").and_then(|v| v.as_u64()).unwrap_or(0);
            let label = task
                .args
                .get("label")
                .and_then(|v| v.as_str())
                .map(String::from);
            if let Ok(Some(mut st)) = self.store.get_execution(&task.execution_id) {
                st.progress = Some(gearwork_storage::ExecutionProgress {
                    done,
                    total,
                    label: label.clone(),
                    updated_at: Utc::now(),
                });
                self.store.put_execution(&st)?;
            }
            self.store.append_event(
                &task.execution_id,
                &WorkflowEvent::ProgressReported { done, total, label },
            )?;
            self.store.append_event(
                &task.execution_id,
                &WorkflowEvent::ActivityCompleted {
                    activity_id: task.activity_id,
                    result: serde_json::Value::Null,
                },
            )?;
            return Ok(true);
        }

        // run-workflow: start a child execution and register it in child_map.
        // The parent suspends until the child completes (ChildWorkflowCompleted event).
        if task.kind == ActivityKind::RunWorkflow {
            let wf_name = task.name.clone();
            let wf_args = task
                .args
                .get("args")
                .cloned()
                .unwrap_or(serde_json::json!({}));
            let deadline_override = task.args.get("deadline_seconds").and_then(|v| v.as_f64());
            match self.start_named(&wf_name, wf_args, deadline_override).await {
                Ok(child_id) => {
                    {
                        let mut map = self.child_map.lock().await;
                        map.insert(child_id, (task.execution_id, task.activity_id));
                    }
                    self.store.append_event(
                        &task.execution_id,
                        &WorkflowEvent::ChildWorkflowStarted {
                            child_execution_id: child_id,
                            workflow_name: wf_name,
                        },
                    )?;
                    // Parent suspends — return false so the loop does not re-advance it yet.
                    return Ok(false);
                }
                Err(e) => {
                    // Unknown workflow name or parse error: fail the activity.
                    self.store.append_event(
                        &task.execution_id,
                        &WorkflowEvent::ActivityFailed {
                            activity_id: task.activity_id,
                            error: gearwork_storage::ActivityError::new(
                                "child-workflow-error",
                                e.to_string(),
                            ),
                        },
                    )?;
                    return Ok(true);
                }
            }
        }

        // Every remaining tier (defined builtin/subprocess/http, inline
        // subprocess, queue-backed, rate-limited) is dispatched *off* the
        // advance loop. The loop used to `.await` the subprocess here, which
        // made the whole engine serial: one activity ran at a time while the
        // worker threads sat idle. Now we resolve the concurrency keys, spawn
        // the dispatch onto the runtime, and return `false` so the loop moves
        // straight on to the next execution. The spawned task records the
        // result durably and wakes the loop with an engine event — the same
        // path a polling worker's completion takes.
        //
        // Safety: the activity already has its `ActivityScheduled` event and is
        // marked in the digest's scheduled set (see residualize), so a
        // re-advance of this execution before the dispatch finishes will skip
        // it rather than dispatch it twice.
        let keys = self.dispatcher.concurrency_keys(&task);
        let runtime = self.clone();
        tokio::spawn(async move {
            runtime.run_dispatch(task, keys).await;
        });
        Ok(false)
    }

    /// Runs one dispatch to completion off the advance loop and feeds the
    /// outcome back. Spawned per activity, so many run in parallel across the
    /// engine runtime's worker threads.
    ///
    /// Concurrency permits (global cap + per-activity + shared-key, acquire-all)
    /// are held from just before dispatch until this returns. Errors are logged
    /// rather than propagated — there is no caller to return them to — and the
    /// engine event the loop needs is best-effort, exactly like the worker HTTP
    /// path.
    async fn run_dispatch(&self, task: ActivityTask, keys: Vec<String>) {
        let execution_id = task.execution_id;
        let activity_id = task.activity_id;
        let attempt = task.attempt;
        let cache_task = task.clone();

        // Acquire concurrency slots (await until free). Held until the guard
        // drops at the end of this task, covering the whole dispatch.
        let _guard = if let Some(limiter) = self.dispatcher.concurrency_limiter() {
            if keys.is_empty() && limiter.is_active() {
                // No per-key bucket but a global cap still applies.
                Some(limiter.acquire(&[]).await)
            } else if !keys.is_empty() {
                let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
                Some(limiter.acquire(&refs).await)
            } else {
                None
            }
        } else {
            None
        };

        let outcome = match self.dispatcher.dispatch(task).await {
            Ok(o) => o,
            Err(e) => {
                tracing::error!(%execution_id, %activity_id, error = %e, "dispatch errored");
                return;
            }
        };

        match outcome {
            ActivityDispatchOutcome::Immediate(value) => {
                let _ = self.dispatcher.cache_completed(&cache_task, &value).await;
                let _ = self
                    .mark_activity_record(activity_id, gearwork_storage::ActivityStatus::Completed);
                if let Err(e) = self.store.append_event(
                    &execution_id,
                    &WorkflowEvent::ActivityCompleted {
                        activity_id,
                        result: value.clone(),
                    },
                ) {
                    tracing::error!(%execution_id, %activity_id, error = %e, "recording completion");
                    return;
                }
                self.wake(EngineEvent::ActivityCompleted {
                    execution_id,
                    activity_id,
                    result: value,
                })
                .await;
            }
            ActivityDispatchOutcome::ImmediateError(error) => {
                tracing::warn!(
                    %execution_id,
                    %activity_id,
                    error_type = %error.error_type,
                    message = %error.message,
                    "activity failed"
                );
                let _ = self
                    .mark_activity_record(activity_id, gearwork_storage::ActivityStatus::Failed);
                if let Err(e) = self.store.append_event(
                    &execution_id,
                    &WorkflowEvent::ActivityFailed {
                        activity_id,
                        error: error.clone(),
                    },
                ) {
                    tracing::error!(%execution_id, %activity_id, error = %e, "recording failure");
                    return;
                }
                self.wake(EngineEvent::ActivityFailed {
                    execution_id,
                    activity_id,
                    error,
                })
                .await;
            }
            ActivityDispatchOutcome::Enqueued {
                schedule_timeout_seconds,
                enqueued_at_nanos,
            } => {
                // Bound the unleased wait if the task carries a schedule
                // timeout; otherwise it waits for a poll indefinitely. The
                // result will arrive later via the worker HTTP path.
                if let Some(secs) = schedule_timeout_seconds {
                    if let Err(e) = self
                        .arm_schedule_timeout(execution_id, activity_id, enqueued_at_nanos, secs)
                        .await
                    {
                        tracing::error!(%execution_id, %activity_id, error = %e, "arming schedule timeout");
                    }
                }
            }
            ActivityDispatchOutcome::RateLimited { retry_after }
            | ActivityDispatchOutcome::ConcurrencyLimited { retry_after } => {
                // Re-use the retry timer path: same attempt number, so the
                // re-dispatch does not count as a failure attempt.
                if let Err(e) = self
                    .schedule_retry(execution_id, activity_id, attempt, retry_after)
                    .await
                {
                    tracing::error!(%execution_id, %activity_id, error = %e, "scheduling rate-limit retry");
                }
            }
        }
    }

    /// Sends an engine event to wake the run loop so it re-advances the
    /// execution now that a dispatched activity has finished.
    ///
    /// This is the *only* signal that re-advances an execution suspended on an
    /// async dispatch — such an execution has no timer of its own, so a dropped
    /// wake would strand it. The channel is bounded; `send` awaits a free slot
    /// rather than dropping the event. Only a closed channel (shutdown) loses
    /// the wake, at which point the engine is going away anyway.
    async fn wake(&self, event: EngineEvent) {
        if self.engine_tx.send(event).await.is_err() {
            tracing::debug!("engine channel closed; wake dropped");
        }
    }

    /// Re-dispatches an activity for a retry attempt.
    ///
    /// Reconstructs the task from the execution's residual (so it carries the
    /// correct args and policy), stamps the new attempt number, and dispatches.
    /// The result or failure is recorded just like a first attempt, so the
    /// failure machinery applies uniformly on a later advance.
    ///
    /// The `scheduled_retries` dedup marker is deliberately *not* cleared here.
    /// It holds the highest retry attempt already scheduled for this activity,
    /// and that number only ever increases: once this attempt fails, the next
    /// residualize requests `attempt + 1`, which clears the `>=` dedup check and
    /// bumps the marker. Clearing it would reopen a window — dispatch is now
    /// asynchronous, so between spawning this attempt and recording its result a
    /// sibling activity's advance could re-request the *same* attempt and, with
    /// the marker gone, schedule a duplicate retry timer. That duplicate is what
    /// produced one extra attempt past `maximum_attempts`.
    pub(super) async fn redispatch_activity(
        &self,
        execution_id: ExecutionId,
        activity_id: Uuid,
        attempt: u32,
    ) -> Result<(), EngineError> {
        let Some(mut task) =
            crate::engine::task_from_residual(&self.store, &execution_id, activity_id)?
        else {
            // The activity is no longer in the residual (already resolved); the
            // retry is moot.
            return Ok(());
        };
        task.attempt = attempt;
        self.dispatch_task(task).await?;
        Ok(())
    }
}
