use chrono::Utc;

use gearwork_storage::{ExecutionId, WorkflowEvent};

use crate::error::EngineError;
use crate::timer::{TimerCallback, TimerEntry};

use super::WorkflowRuntime;

impl WorkflowRuntime {
    /// Fires a cron schedule: starts a new execution and schedules the next firing.
    pub(super) async fn handle_cron_fire(
        &self,
        cron_name: String,
    ) -> Result<(), EngineError> {
        let Some(bytes) = self.store.get_cron(&cron_name)? else {
            tracing::warn!(cron_name, "cron schedule not found; skipping");
            return Ok(());
        };
        let def: crate::cron::CronDef =
            serde_json::from_slice(&bytes).map_err(EngineError::Serialize)?;
        if !def.enabled {
            return Ok(());
        }
        // Start the workflow execution.
        let result = self
            .start_named(&def.workflow_name, def.args.clone(), def.deadline_seconds)
            .await;
        match result {
            Ok(execution_id) => {
                tracing::info!(cron_name, %execution_id, "cron triggered execution");
                metrics::counter!("gearwork_cron_fires_total", "name" => cron_name.clone())
                    .increment(1);
                // Record the trigger on the execution's history.
                self.store.append_event(
                    &execution_id,
                    &WorkflowEvent::CronTriggered {
                        cron_name: cron_name.clone(),
                    },
                )?;
            }
            Err(e) => {
                tracing::warn!(cron_name, error = %e, "cron failed to start workflow");
                metrics::counter!("gearwork_cron_errors_total", "name" => cron_name.clone())
                    .increment(1);
            }
        }
        // Schedule the next firing regardless of whether this one succeeded.
        self.schedule_cron_next(&def).await;
        Ok(())
    }

    /// Inserts a timer for a cron schedule's next fire time.
    pub async fn schedule_cron_next(&self, def: &crate::cron::CronDef) {
        let Some(next) = crate::cron::next_fire_after(&def.schedule, Utc::now()) else {
            tracing::warn!(name = %def.name, "cron schedule has no future fire time");
            return;
        };
        let entry = TimerEntry {
            timer_id: uuid::Uuid::new_v4(),
            // CronFire timers are not scoped to an execution; use a nil id.
            execution_id: ExecutionId::nil(),
            fire_at: next,
            callback: TimerCallback::CronFire {
                cron_name: def.name.clone(),
            },
        };
        if let Err(e) = { self.timer_wheel.lock().await.insert(entry) } {
            tracing::warn!(name = %def.name, "could not schedule cron timer: {e}");
        }
    }

    /// Loads all enabled cron schedules from the store and primes the timer
    /// wheel with their next fire times. Call once at startup.
    pub async fn load_crons(&self) -> Result<(), EngineError> {
        for (_, bytes) in self.store.list_crons()? {
            let def: crate::cron::CronDef =
                serde_json::from_slice(&bytes).map_err(EngineError::Serialize)?;
            if def.enabled {
                self.schedule_cron_next(&def).await;
            }
        }
        Ok(())
    }
}
