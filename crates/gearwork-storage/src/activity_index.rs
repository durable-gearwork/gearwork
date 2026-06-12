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
        self.activity_index().insert(record.activity_id.as_bytes(), value)?;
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
}

/// One page of activity records plus the cursor for the next page.
pub struct ActivityPage {
    /// The matching records, in activity-id order.
    pub records: Vec<ActivityRecord>,
    /// Pass as `?cursor=` to fetch the next page; absent on the last page.
    pub next_cursor: Option<Uuid>,
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
