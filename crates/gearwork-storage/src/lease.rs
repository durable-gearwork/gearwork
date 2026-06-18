//! Task leases over the `task_queues` partition.
//!
//! Polling a task grants a *lease*, not ownership. The lease record is the
//! durable proof that some worker holds the task and a deadline by which it
//! must complete, fail, or heartbeat. If the deadline passes, the engine
//! reclaims the task: the worker is presumed dead and the activity fails with
//! a `worker-lost` error, subject to the normal retry policy.
//!
//! Records live under the `l/{activity_id}` key space in the `task_queues`
//! partition, beside the FIFO entries (`q/...`) and the reverse index
//! (`a/...`). They are mutable (a heartbeat overwrites `expires_at`) and are
//! removed when the task completes, fails, or is reclaimed. On startup the
//! engine scans them to re-arm expiry timers, which is what makes a lease
//! survive a server crash.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::StorageError;
use crate::id::ExecutionId;
use crate::store::Store;

/// The durable record of one granted lease.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LeaseRecord {
    /// The execution the leased task belongs to.
    pub execution_id: ExecutionId,
    /// The queue the task was polled from, so a reclaimed task can be traced.
    pub queue_name: String,
    /// The instant the lease lapses unless extended by a heartbeat.
    pub expires_at: DateTime<Utc>,
    /// The lease duration, so a heartbeat knows how far to extend.
    pub lease_seconds: u64,
}

/// Builds the lease key `l/{activity_id}`.
fn lease_key(activity_id: Uuid) -> Vec<u8> {
    let mut key = Vec::with_capacity(2 + 16);
    key.extend_from_slice(b"l/");
    key.extend_from_slice(activity_id.as_bytes());
    key
}

impl Store {
    /// Writes (creates or overwrites) the lease record for an activity.
    pub fn put_lease(&self, activity_id: Uuid, lease: &LeaseRecord) -> Result<(), StorageError> {
        let value = serde_json::to_vec(lease).map_err(StorageError::Serialize)?;
        self.task_queues().insert(lease_key(activity_id), value)?;
        Ok(())
    }

    /// Reads the lease record for an activity, or `None` if it is not leased.
    pub fn get_lease(&self, activity_id: Uuid) -> Result<Option<LeaseRecord>, StorageError> {
        match self.task_queues().get(lease_key(activity_id))? {
            None => Ok(None),
            Some(bytes) => {
                let lease = serde_json::from_slice(&bytes).map_err(StorageError::Deserialize)?;
                Ok(Some(lease))
            }
        }
    }

    /// Removes the lease record for an activity. Idempotent.
    pub fn remove_lease(&self, activity_id: Uuid) -> Result<(), StorageError> {
        self.task_queues().remove(lease_key(activity_id))?;
        Ok(())
    }

    /// Lists every outstanding lease as `(activity_id, record)`. Used at
    /// startup to re-arm expiry timers.
    pub fn list_leases(&self) -> Result<Vec<(Uuid, LeaseRecord)>, StorageError> {
        let mut out = Vec::new();
        for item in self.task_queues().prefix(b"l/") {
            let (key, value) = item?;
            if key.len() != 2 + 16 {
                return Err(StorageError::MalformedKey {
                    partition: "task_queues",
                    detail: format!("lease key must be 18 bytes, got {}", key.len()),
                });
            }
            let mut id_bytes = [0u8; 16];
            id_bytes.copy_from_slice(&key[2..]);
            let lease = serde_json::from_slice(&value).map_err(StorageError::Deserialize)?;
            out.push((Uuid::from_bytes(id_bytes), lease));
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Store::open(dir.path()).expect("open");
        (dir, store)
    }

    fn lease(exec: ExecutionId) -> LeaseRecord {
        LeaseRecord {
            execution_id: exec,
            queue_name: "default".into(),
            expires_at: Utc::now() + chrono::Duration::seconds(60),
            lease_seconds: 60,
        }
    }

    #[test]
    fn put_get_remove_round_trips() {
        let (_dir, store) = temp_store();
        let aid = Uuid::new_v4();
        let record = lease(ExecutionId::new());
        store.put_lease(aid, &record).expect("put");
        assert_eq!(store.get_lease(aid).expect("get"), Some(record));
        store.remove_lease(aid).expect("remove");
        assert_eq!(store.get_lease(aid).expect("get"), None);
        // Removing again is a no-op.
        store.remove_lease(aid).expect("remove again");
    }

    #[test]
    fn list_returns_every_lease() {
        let (_dir, store) = temp_store();
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        store
            .put_lease(a, &lease(ExecutionId::new()))
            .expect("put a");
        store
            .put_lease(b, &lease(ExecutionId::new()))
            .expect("put b");
        let listed = store.list_leases().expect("list");
        assert_eq!(listed.len(), 2);
        let ids: Vec<Uuid> = listed.iter().map(|(id, _)| *id).collect();
        assert!(ids.contains(&a) && ids.contains(&b));
    }

    #[test]
    fn leases_do_not_collide_with_queue_keys() {
        let (_dir, store) = temp_store();
        let exec = ExecutionId::new();
        let aid = Uuid::new_v4();
        store
            .enqueue_task(
                crate::queue::QueuedTask {
                    queue_name: "default",
                    activity_id: aid,
                    execution_id: exec,
                    payload: b"t",
                },
                1,
            )
            .expect("enqueue");
        store.put_lease(aid, &lease(exec)).expect("put");
        // The queue still dequeues normally and the lease is still readable.
        assert!(store.dequeue_task("default").expect("deq").is_some());
        assert!(store.get_lease(aid).expect("get").is_some());
        assert_eq!(store.list_leases().expect("list").len(), 1);
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
