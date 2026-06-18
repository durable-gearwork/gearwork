//! Global activity index: one record per activity invocation, keyed by activity id.
//!
//! The history partition is keyed `(execution_id, seq)`, so a global listing of
//! activities would require a full history scan. This index avoids that by writing
//! one record per activity at schedule time and updating it on completion or failure.
//!
//! Key layout: `activity_id_bytes (16)` — matches the UUID layout used for leases
//! and the reverse queue index.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::StorageError;
use crate::id::ExecutionId;
use crate::store::Store;

/// The lifecycle status of one activity invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityStatus {
    /// Scheduled but not yet polled by a worker.
    Scheduled,
    /// Polled by a worker and currently leased.
    Running,
    /// Completed successfully.
    Completed,
    /// Failed (terminal or awaiting retry — the history log has details).
    Failed,
}

/// One row in the activity index.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActivityRecord {
    /// Stable id for this activity invocation.
    pub activity_id: Uuid,
    /// The execution this activity belongs to.
    pub execution_id: ExecutionId,
    /// The activity id of the form that spawned this one, if any. A `pmap`
    /// stamps each expanded `run-activity` with its own id here, so the set of
    /// children of a pmap is exactly the records sharing that `parent_id`.
    /// `None` for top-level activities written directly in the workflow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<Uuid>,
    /// The activity name, e.g. `"SendEmail"`.
    pub name: String,
    /// The argument map passed to the activity.
    pub args: serde_json::Value,
    /// Current lifecycle status.
    pub status: ActivityStatus,
    /// When the activity was first scheduled.
    pub scheduled_at: DateTime<Utc>,
    /// When the record was last updated.
    pub updated_at: DateTime<Utc>,
    /// Id of the log file for this activity, if any chunks have been written.
    /// The log lives at `<log_dir>/<xx>/<log_id>` where `xx` is the first two
    /// hex chars of the id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_id: Option<Uuid>,
}

impl Store {
    /// Writes (creates or overwrites) one activity record.
    pub fn put_activity_record(&self, record: &ActivityRecord) -> Result<(), StorageError> {
        let value = serde_json::to_vec(record).map_err(StorageError::Serialize)?;
        self.activity_index()
            .insert(record.activity_id.as_bytes(), value)?;
        Ok(())
    }

    /// Reads one activity record by id, or `None` if it was never indexed.
    pub fn get_activity_record(
        &self,
        activity_id: Uuid,
    ) -> Result<Option<ActivityRecord>, StorageError> {
        match self.activity_index().get(activity_id.as_bytes())? {
            None => Ok(None),
            Some(bytes) => {
                let record = serde_json::from_slice(&bytes).map_err(StorageError::Deserialize)?;
                Ok(Some(record))
            }
        }
    }

    /// Lists one page of activity records, optionally filtered, in activity-id order.
    ///
    /// `cursor` is the `activity_id` of the last record seen on the previous page
    /// (exclusive lower bound). Filters are applied in-scan.
    pub fn list_activity_records_page(
        &self,
        cursor: Option<Uuid>,
        limit: usize,
        execution_id: Option<&ExecutionId>,
        name: Option<&str>,
        status: Option<ActivityStatus>,
    ) -> Result<ActivityPage, StorageError> {
        use std::ops::Bound;

        let lower: Bound<Vec<u8>> = match cursor {
            Some(id) => Bound::Excluded(id.as_bytes().to_vec()),
            None => Bound::Unbounded,
        };

        let mut records = Vec::new();
        let mut next_cursor = None;

        for item in self
            .activity_index()
            .range((lower, Bound::<Vec<u8>>::Unbounded))
        {
            let (_key, value) = item?;
            let record: ActivityRecord =
                serde_json::from_slice(&value).map_err(StorageError::Deserialize)?;

            if let Some(eid) = execution_id {
                if record.execution_id != *eid {
                    continue;
                }
            }
            if let Some(n) = name {
                if record.name != n {
                    continue;
                }
            }
            if let Some(s) = status {
                if record.status != s {
                    continue;
                }
            }

            let id = record.activity_id;
            records.push(record);
            if records.len() >= limit {
                next_cursor = Some(id);
                break;
            }
        }

        Ok(ActivityPage {
            records,
            next_cursor,
        })
    }

    /// Lists every activity record whose `parent_id` matches `parent_id`, in
    /// activity-id order.
    ///
    /// This is the per-pmap child set: each `run-activity` a pmap expands into
    /// carries the pmap's id as its `parent_id`. The scan is over the whole
    /// index (the index is not keyed by parent), so callers fetching this on a
    /// hot path should prefer [`Store::pmap_progress`], which folds counts in a
    /// single pass without materializing every child.
    pub fn list_activity_children(
        &self,
        parent_id: Uuid,
    ) -> Result<Vec<ActivityRecord>, StorageError> {
        let mut children = Vec::new();
        for item in self.activity_index().iter() {
            let (_key, value) = item?;
            let record: ActivityRecord =
                serde_json::from_slice(&value).map_err(StorageError::Deserialize)?;
            if record.parent_id == Some(parent_id) {
                children.push(record);
            }
        }
        children.sort_by_key(|r| r.activity_id);
        Ok(children)
    }

    /// Folds the children of `parent_id` into a progress summary in one scan.
    ///
    /// Returns counts by status plus the activity name (taken from the first
    /// child seen — every child of a pmap shares one name). When the parent has
    /// no children indexed yet, `total` is 0 and `name` is `None`; the caller
    /// decides whether that means "not started" or "unknown parent".
    pub fn pmap_progress(&self, parent_id: Uuid) -> Result<PmapProgress, StorageError> {
        let mut progress = PmapProgress::default();
        for item in self.activity_index().iter() {
            let (_key, value) = item?;
            let record: ActivityRecord =
                serde_json::from_slice(&value).map_err(StorageError::Deserialize)?;
            if record.parent_id != Some(parent_id) {
                continue;
            }
            if progress.name.is_none() {
                progress.name = Some(record.name.clone());
                progress.execution_id = Some(record.execution_id);
            }
            progress.total += 1;
            match record.status {
                ActivityStatus::Scheduled => progress.scheduled += 1,
                ActivityStatus::Running => progress.running += 1,
                ActivityStatus::Completed => progress.completed += 1,
                ActivityStatus::Failed => progress.failed += 1,
            }
        }
        Ok(progress)
    }
}

/// Aggregate progress over one pmap's expanded children.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PmapProgress {
    /// The shared activity name of the children, or `None` if none are indexed.
    pub name: Option<String>,
    /// The execution the children belong to, or `None` if none are indexed.
    pub execution_id: Option<ExecutionId>,
    /// Total children indexed for this parent.
    pub total: u64,
    /// Children scheduled but not yet polled.
    pub scheduled: u64,
    /// Children currently leased by a worker.
    pub running: u64,
    /// Children that completed successfully.
    pub completed: u64,
    /// Children that failed (terminal or awaiting retry).
    pub failed: u64,
}

/// One page of activity records plus the cursor for the next page.
pub struct ActivityPage {
    /// The matching records, in activity-id order.
    pub records: Vec<ActivityRecord>,
    /// Pass as `?cursor=` to fetch the next page; absent on the last page.
    pub next_cursor: Option<Uuid>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Store::open(dir.path()).expect("open");
        (dir, store)
    }

    fn record(parent: Option<Uuid>, name: &str, status: ActivityStatus) -> ActivityRecord {
        let now = Utc::now();
        ActivityRecord {
            activity_id: Uuid::new_v4(),
            parent_id: parent,
            execution_id: ExecutionId::new(),
            name: name.into(),
            args: serde_json::json!({}),
            status,
            scheduled_at: now,
            updated_at: now,
            log_id: None,
        }
    }

    #[test]
    fn pmap_progress_folds_children_by_status() {
        let (_dir, store) = temp_store();
        let parent = Uuid::new_v4();
        let other_parent = Uuid::new_v4();

        // Four children of `parent` across the status spectrum.
        store
            .put_activity_record(&record(Some(parent), "llm", ActivityStatus::Scheduled))
            .unwrap();
        store
            .put_activity_record(&record(Some(parent), "llm", ActivityStatus::Running))
            .unwrap();
        store
            .put_activity_record(&record(Some(parent), "llm", ActivityStatus::Completed))
            .unwrap();
        store
            .put_activity_record(&record(Some(parent), "llm", ActivityStatus::Failed))
            .unwrap();
        // Noise: a child of a different parent and a top-level activity.
        store
            .put_activity_record(&record(Some(other_parent), "x", ActivityStatus::Completed))
            .unwrap();
        store
            .put_activity_record(&record(None, "top", ActivityStatus::Running))
            .unwrap();

        let progress = store.pmap_progress(parent).unwrap();
        assert_eq!(progress.total, 4);
        assert_eq!(progress.scheduled, 1);
        assert_eq!(progress.running, 1);
        assert_eq!(progress.completed, 1);
        assert_eq!(progress.failed, 1);
        assert_eq!(progress.name.as_deref(), Some("llm"));
    }

    #[test]
    fn pmap_progress_for_unknown_parent_is_zeroed() {
        let (_dir, store) = temp_store();
        let progress = store.pmap_progress(Uuid::new_v4()).unwrap();
        assert_eq!(progress.total, 0);
        assert!(progress.name.is_none());
    }

    #[test]
    fn list_activity_children_returns_only_matching_parent() {
        let (_dir, store) = temp_store();
        let parent = Uuid::new_v4();
        store
            .put_activity_record(&record(Some(parent), "llm", ActivityStatus::Scheduled))
            .unwrap();
        store
            .put_activity_record(&record(Some(parent), "llm", ActivityStatus::Completed))
            .unwrap();
        store
            .put_activity_record(&record(None, "top", ActivityStatus::Running))
            .unwrap();

        let children = store.list_activity_children(parent).unwrap();
        assert_eq!(children.len(), 2);
        assert!(children.iter().all(|r| r.parent_id == Some(parent)));
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
