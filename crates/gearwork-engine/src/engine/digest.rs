//! Incremental history digest — the engine's defence against re-scanning the
//! whole event log every residualization pass.
//!
//! `residualize` needs three things derived from history: the map of completed
//! activity results, the per-activity failure counts (plus the latest error),
//! and the set of already-scheduled activity ids. Each was historically built
//! by its own full prefix scan + deserialize of the execution's entire log, so
//! a long synchronous run made every turn O(history) and the whole run O(n²).
//!
//! A [`HistoryDigest`] folds all three in a single pass and remembers the
//! highest sequence number it has already consumed. On the next call it pulls
//! only the tail (`read_history_from`), so steady-state cost is O(new events).

use std::collections::{HashMap, HashSet};

use uuid::Uuid;

use gearwork_storage::{ActivityError, ExecutionId, SequenceNumber, Store, WorkflowEvent};

use crate::error::EngineError;

/// A running fold of an execution's history, advanced incrementally.
///
/// Construct one per execution and keep it alive across residualization passes.
/// A fresh digest (the [`Default`]) folds from sequence 0, so it is a drop-in
/// for code that has no cache yet — it simply does the full scan once.
#[derive(Default, Clone)]
pub(crate) struct HistoryDigest {
    /// Highest sequence number already folded in. `None` means nothing yet, so
    /// the next update reads from the very beginning.
    last_seq: Option<SequenceNumber>,
    /// activity_id -> result, from `ActivityCompleted` events.
    completed: HashMap<Uuid, serde_json::Value>,
    /// activity_id -> number of `ActivityFailed` events seen so far.
    fail_counts: HashMap<Uuid, u32>,
    /// activity_id -> the latest failure error.
    last_error: HashMap<Uuid, ActivityError>,
    /// activity_ids with an `ActivityScheduled` event.
    scheduled: HashSet<Uuid>,
}

impl HistoryDigest {
    /// Folds in every history event newer than what this digest has already
    /// seen, advancing the watermark. Cheap to call repeatedly: it reads only
    /// the tail past `last_seq`.
    pub(crate) fn update(
        &mut self,
        store: &Store,
        execution_id: &ExecutionId,
    ) -> Result<(), EngineError> {
        let events = match self.last_seq {
            Some(seq) => store.read_history_from(execution_id, seq)?,
            None => store.read_history(execution_id)?,
        };
        for (seq, event) in events {
            match event {
                WorkflowEvent::ActivityCompleted {
                    activity_id,
                    result,
                } => {
                    self.completed.insert(activity_id, result);
                }
                WorkflowEvent::ActivityFailed { activity_id, error } => {
                    *self.fail_counts.entry(activity_id).or_insert(0) += 1;
                    self.last_error.insert(activity_id, error);
                }
                WorkflowEvent::ActivityScheduled { activity_id, .. } => {
                    self.scheduled.insert(activity_id);
                }
                _ => {}
            }
            self.last_seq = Some(match self.last_seq {
                Some(prev) => prev.max(seq),
                None => seq,
            });
        }
        Ok(())
    }

    /// The completed-activity results map. The caller may layer failure error
    /// literals on top, so this is cloned rather than borrowed.
    pub(crate) fn completed(&self) -> HashMap<Uuid, serde_json::Value> {
        self.completed.clone()
    }

    /// Failure count and latest error per activity, for the failure decider.
    pub(crate) fn failures(
        &self,
    ) -> (&HashMap<Uuid, u32>, &HashMap<Uuid, ActivityError>) {
        (&self.fail_counts, &self.last_error)
    }

    /// Whether an activity already has an `ActivityScheduled` event.
    pub(crate) fn is_scheduled(&self, activity_id: &Uuid) -> bool {
        self.scheduled.contains(activity_id)
    }

    /// Records a freshly-appended `ActivityScheduled` so the same pass does not
    /// re-dispatch it. `residualize` writes scheduling events after reading the
    /// digest; marking them here keeps the in-memory view consistent without a
    /// re-read. The watermark still advances naturally on the next `update`.
    pub(crate) fn mark_scheduled(&mut self, activity_id: Uuid) {
        self.scheduled.insert(activity_id);
    }
}
