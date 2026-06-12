//! Task-queue operations over the `task_queues` partition.
//!
//! Fjall partitions are ordered key-value stores, not FIFO queues, so we build
//! FIFO ordering into the key: `q/{queue}/{timestamp_nanos}/{activity_id}`. A
//! forward range scan over a queue's prefix yields tasks oldest-first.
//!
//! A second key space, `a/{activity_id}`, is a reverse index from an activity id
//! to its queue key. The HTTP completion endpoints receive only an activity id;
//! this index lets them find and remove the queued entry (and recover the owning
//! execution id) without scanning every queue.
//!
//! The task type itself lives in `gearwork-engine`, so this module works in
//! terms of raw JSON bytes plus the small bits of metadata the storage layer
//! needs to key on — the `queue_name` and `activity_id` are passed in
//! explicitly by the caller.

use uuid::Uuid;

use crate::error::StorageError;
use crate::id::ExecutionId;
use crate::store::Store;

/// Metadata the storage layer needs to enqueue a task, independent of the
/// engine's full `ActivityTask` type.
pub struct QueuedTask<'a> {
    /// The queue (worker pool) the task is destined for.
    pub queue_name: &'a str,
    /// The activity's stable id.
    pub activity_id: Uuid,
    /// The owning execution, recorded so completion can be routed back.
    pub execution_id: ExecutionId,
    /// The serialized `ActivityTask` payload.
    pub payload: &'a [u8],
}

/// A task dequeued for a worker: its payload plus the identifiers the caller
/// needs to lease it and route its result.
pub struct DequeuedTask {
    /// The activity's stable id.
    pub activity_id: Uuid,
    /// The owning execution.
    pub execution_id: ExecutionId,
    /// The serialized `ActivityTask` payload.
    pub payload: Vec<u8>,
}

/// A task still sitting in a queue, as seen by a full scan: where it is, when
/// it was enqueued, and its payload. Used at startup to re-arm
/// schedule-timeout timers.
pub struct ScannedTask {
    /// The queue the task is waiting on.
    pub queue_name: String,
    /// The enqueue timestamp, in nanoseconds since the Unix epoch.
    pub enqueued_at_nanos: u128,
    /// The activity's stable id.
    pub activity_id: Uuid,
    /// The owning execution.
    pub execution_id: ExecutionId,
    /// The serialized `ActivityTask` payload.
    pub payload: Vec<u8>,
}

/// Builds the FIFO queue key `q/{queue}/{ts_be}/{activity_id}`.
///
/// The timestamp is big-endian so lexicographic order is chronological. The
/// activity id breaks ties between tasks enqueued in the same nanosecond.
fn queue_key(queue_name: &str, ts_nanos: u128, activity_id: Uuid) -> Vec<u8> {
    let mut key = Vec::with_capacity(2 + queue_name.len() + 1 + 16 + 16);
    key.extend_from_slice(b"q/");
    key.extend_from_slice(queue_name.as_bytes());
    key.push(b'/');
    key.extend_from_slice(&ts_nanos.to_be_bytes());
    key.extend_from_slice(activity_id.as_bytes());
    key
}

/// Builds the reverse-index key `a/{activity_id}`.
fn index_key(activity_id: Uuid) -> Vec<u8> {
    let mut key = Vec::with_capacity(2 + 16);
    key.extend_from_slice(b"a/");
    key.extend_from_slice(activity_id.as_bytes());
    key
}

/// The value stored under the reverse index: the queue key plus execution id,
/// so a completion can locate and remove the queued task and route the result.
fn index_value(execution_id: ExecutionId, queue_key: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(16 + queue_key.len());
    v.extend_from_slice(execution_id.as_bytes());
    v.extend_from_slice(queue_key);
    v
}

/// Splits a reverse-index value back into `(execution_id, queue_key)`.
fn split_index_value(v: &[u8]) -> Result<(ExecutionId, Vec<u8>), StorageError> {
    if v.len() < 16 {
        return Err(StorageError::MalformedKey {
            partition: "task_queues",
            detail: "reverse-index value shorter than 16 bytes".into(),
        });
    }
    let mut id_bytes = [0u8; 16];
    id_bytes.copy_from_slice(&v[..16]);
    let execution_id = ExecutionId(Uuid::from_bytes(id_bytes));
    Ok((execution_id, v[16..].to_vec()))
}

impl Store {
    /// Enqueues a task for a polling worker.
    ///
    /// `ts_nanos` is the enqueue timestamp; the caller passes it (rather than
    /// reading the clock here) so the operation stays deterministic and
    /// testable. Two keys are written: the FIFO queue entry and the reverse
    /// index.
    pub fn enqueue_task(&self, task: QueuedTask<'_>, ts_nanos: u128) -> Result<(), StorageError> {
        let qkey = queue_key(task.queue_name, ts_nanos, task.activity_id);
        self.task_queues().insert(&qkey, task.payload)?;
        self.task_queues().insert(
            index_key(task.activity_id),
            index_value(task.execution_id, &qkey),
        )?;
        Ok(())
    }

    /// Removes and returns the oldest task in `queue_name`, or `None` if empty.
    ///
    /// Dequeuing deletes the FIFO entry but *keeps* the reverse index, so a
    /// later `complete_task`/`fail_task` can still find the owning execution.
    /// The index is cleaned up on completion.
    pub fn dequeue_task(&self, queue_name: &str) -> Result<Option<DequeuedTask>, StorageError> {
        let mut prefix = Vec::with_capacity(2 + queue_name.len() + 1);
        prefix.extend_from_slice(b"q/");
        prefix.extend_from_slice(queue_name.as_bytes());
        prefix.push(b'/');

        let first = self.task_queues().prefix(&prefix).next().transpose()?;
        let Some((key, payload)) = first else {
            return Ok(None);
        };

        // Recover the owning execution id from the reverse index. The activity
        // id is the trailing 16 bytes of the queue key.
        if key.len() < 16 {
            return Err(StorageError::MalformedKey {
                partition: "task_queues",
                detail: "queue key shorter than 16 bytes".into(),
            });
        }
        let mut id_bytes = [0u8; 16];
        id_bytes.copy_from_slice(&key[key.len() - 16..]);
        let activity_id = Uuid::from_bytes(id_bytes);

        let execution_id = match self.task_queues().get(index_key(activity_id))? {
            Some(v) => split_index_value(&v)?.0,
            None => {
                return Err(StorageError::MalformedKey {
                    partition: "task_queues",
                    detail: "dequeued task has no reverse index".into(),
                })
            }
        };

        // Remove the FIFO entry so it is not handed out twice.
        self.task_queues().remove(key.clone())?;

        Ok(Some(DequeuedTask {
            activity_id,
            execution_id,
            payload: payload.to_vec(),
        }))
    }

    /// Looks up the owning execution id for an activity, via the reverse index.
    pub fn task_execution(&self, activity_id: Uuid) -> Result<Option<ExecutionId>, StorageError> {
        match self.task_queues().get(index_key(activity_id))? {
            Some(v) => Ok(Some(split_index_value(&v)?.0)),
            None => Ok(None),
        }
    }

    /// Whether an activity's task is still sitting in its queue (enqueued and
    /// not yet dequeued by a poll). Used to distinguish a waiting task from a
    /// leased one, and by the schedule-timeout sweep.
    pub fn task_is_queued(&self, activity_id: Uuid) -> Result<bool, StorageError> {
        Ok(self.task_queued_at(activity_id)?.is_some())
    }

    /// The enqueue timestamp of an activity's task, if it is still sitting in
    /// its queue. The timestamp identifies one stay in the queue: a task that
    /// was reclaimed and re-enqueued has a newer one, which is how a stale
    /// schedule-timeout timer recognizes it should not fire.
    pub fn task_queued_at(&self, activity_id: Uuid) -> Result<Option<u128>, StorageError> {
        let Some(v) = self.task_queues().get(index_key(activity_id))? else {
            return Ok(None);
        };
        let (_execution_id, qkey) = split_index_value(&v)?;
        if self.task_queues().get(&qkey)?.is_none() {
            return Ok(None);
        }
        if qkey.len() < 32 {
            return Err(StorageError::MalformedKey {
                partition: "task_queues",
                detail: format!("queue key too short: {} bytes", qkey.len()),
            });
        }
        let ts_start = qkey.len() - 32;
        let mut ts_bytes = [0u8; 16];
        ts_bytes.copy_from_slice(&qkey[ts_start..ts_start + 16]);
        Ok(Some(u128::from_be_bytes(ts_bytes)))
    }

    /// Removes an activity's task from its queue without touching the reverse
    /// index, so a later history append can still resolve the execution.
    /// Returns whether a queue entry was actually present.
    pub fn unqueue_task(&self, activity_id: Uuid) -> Result<bool, StorageError> {
        let Some(v) = self.task_queues().get(index_key(activity_id))? else {
            return Ok(false);
        };
        let (_execution_id, qkey) = split_index_value(&v)?;
        let present = self.task_queues().get(&qkey)?.is_some();
        self.task_queues().remove(qkey)?;
        Ok(present)
    }

    /// Returns one page of tasks from `queue_name` without consuming them.
    ///
    /// Unlike `dequeue_task`, the queue entries are left in place — this is a
    /// read-only peek. Intended for the dead-letter queue management endpoint
    /// (`GET /queues/gw-errors`), where operators need to inspect tasks before
    /// deciding whether to requeue or discard them.
    ///
    /// `cursor_nanos` is the timestamp of the last task seen on the previous
    /// page (exclusive lower bound). `None` starts from the beginning.
    /// Returns tasks oldest-first, with at most `limit` entries.
    pub fn peek_queue_page(
        &self,
        queue_name: &str,
        cursor_nanos: Option<u128>,
        limit: usize,
    ) -> Result<Vec<ScannedTask>, StorageError> {
        use std::ops::Bound;

        let prefix_plain: Vec<u8> = {
            let mut p = Vec::with_capacity(2 + queue_name.len() + 1);
            p.extend_from_slice(b"q/");
            p.extend_from_slice(queue_name.as_bytes());
            p.push(b'/');
            p
        };

        // Build the exclusive lower bound when a cursor is given.
        let lower: Bound<Vec<u8>> = match cursor_nanos {
            None => Bound::Included(prefix_plain.clone()),
            Some(ts) => {
                let mut bound = prefix_plain.clone();
                bound.extend_from_slice(&ts.to_be_bytes());
                // Advance past all tasks at this exact timestamp by appending
                // 16 0xFF bytes (the max possible activity-id bytes).
                bound.extend_from_slice(&[0xFF_u8; 16]);
                Bound::Excluded(bound)
            }
        };

        // Upper bound: first key that is no longer under this queue's prefix.
        let upper: Bound<Vec<u8>> = {
            let mut p = prefix_plain.clone();
            // Increment the last byte of the prefix to get the exclusive upper
            // bound. The prefix always ends in '/' (0x2F), never overflows.
            *p.last_mut().expect("non-empty prefix") += 1;
            Bound::Excluded(p)
        };

        let mut out = Vec::new();
        for item in self.task_queues().range((lower, upper)) {
            if out.len() >= limit {
                break;
            }
            let (key, payload) = item?;
            if key.len() < 2 + 1 + 16 + 16 {
                return Err(StorageError::MalformedKey {
                    partition: "task_queues",
                    detail: format!("queue key too short: {} bytes", key.len()),
                });
            }
            let id_start = key.len() - 16;
            let ts_start = id_start - 16;
            let mut id_bytes = [0u8; 16];
            id_bytes.copy_from_slice(&key[id_start..]);
            let activity_id = Uuid::from_bytes(id_bytes);
            let mut ts_bytes = [0u8; 16];
            ts_bytes.copy_from_slice(&key[ts_start..id_start]);
            let enqueued_at_nanos = u128::from_be_bytes(ts_bytes);
            let queue_name_str = String::from_utf8_lossy(&key[2..ts_start - 1]).to_string();
            let execution_id = match self.task_queues().get(index_key(activity_id))? {
                Some(v) => split_index_value(&v)?.0,
                None => {
                    return Err(StorageError::MalformedKey {
                        partition: "task_queues",
                        detail: "peeked task has no reverse index".into(),
                    })
                }
            };
            out.push(ScannedTask {
                queue_name: queue_name_str,
                enqueued_at_nanos,
                activity_id,
                execution_id,
                payload: payload.to_vec(),
            });
        }
        Ok(out)
    }

    /// Moves a task from `src_queue` to `dst_queue`, leaving its payload and
    /// activity id unchanged. Used to requeue a dead-lettered task after the
    /// operator has fixed the underlying problem.
    ///
    /// Fails with [`StorageError::TaskNotFound`] if the task is not in
    /// `src_queue` at the given `activity_id`.
    pub fn requeue_task(
        &self,
        activity_id: Uuid,
        src_queue: &str,
        dst_queue: &str,
    ) -> Result<(), StorageError> {
        let idx = index_key(activity_id);
        let Some(v) = self.task_queues().get(&idx)? else {
            return Err(StorageError::TaskNotFound(activity_id));
        };
        let (execution_id, src_qkey) = split_index_value(&v)?;

        // Verify the task is in the expected source queue. The queue key's
        // prefix encodes the queue name: `q/{queue}/`.
        let expected_prefix = {
            let mut p = Vec::with_capacity(2 + src_queue.len() + 1);
            p.extend_from_slice(b"q/");
            p.extend_from_slice(src_queue.as_bytes());
            p.push(b'/');
            p
        };
        if !src_qkey.starts_with(&expected_prefix) {
            return Err(StorageError::TaskNotFound(activity_id));
        }

        // Verify the task is still sitting in the queue (not consumed).
        let Some(payload) = self.task_queues().get(&src_qkey)? else {
            return Err(StorageError::TaskNotFound(activity_id));
        };
        let payload = payload.to_vec();

        // Use the current time as the new enqueue timestamp so the requeued
        // task lands at the back of the destination queue.
        let ts_nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dst_qkey = queue_key(dst_queue, ts_nanos, activity_id);

        // Remove the old queue entry.
        self.task_queues().remove(src_qkey)?;
        // Insert under the new queue.
        self.task_queues().insert(&dst_qkey, &payload)?;
        // Update the reverse index to point at the new queue key, preserving
        // the execution_id.
        self.task_queues()
            .insert(idx, index_value(execution_id, &dst_qkey))?;

        Ok(())
    }

    /// Lists every task currently waiting in any queue. Used at startup to
    /// re-arm schedule-timeout timers for tasks enqueued before a restart.
    pub fn list_queued_tasks(&self) -> Result<Vec<ScannedTask>, StorageError> {
        let mut out = Vec::new();
        for item in self.task_queues().prefix(b"q/") {
            let (key, payload) = item?;
            // Key shape: `q/{queue}/{ts:16}{activity_id:16}`. The timestamp is
            // binary and may contain any byte (including `/`), so parse from
            // the fixed-width tail, not by splitting on separators.
            if key.len() < 2 + 1 + 16 + 16 {
                return Err(StorageError::MalformedKey {
                    partition: "task_queues",
                    detail: format!("queue key too short: {} bytes", key.len()),
                });
            }
            let id_start = key.len() - 16;
            let ts_start = id_start - 16;
            let mut id_bytes = [0u8; 16];
            id_bytes.copy_from_slice(&key[id_start..]);
            let activity_id = Uuid::from_bytes(id_bytes);
            let mut ts_bytes = [0u8; 16];
            ts_bytes.copy_from_slice(&key[ts_start..id_start]);
            let enqueued_at_nanos = u128::from_be_bytes(ts_bytes);
            // Queue name sits between `q/` and the trailing `/{ts}{id}`.
            let queue_name = String::from_utf8_lossy(&key[2..ts_start - 1]).to_string();

            let execution_id = match self.task_queues().get(index_key(activity_id))? {
                Some(v) => split_index_value(&v)?.0,
                None => {
                    return Err(StorageError::MalformedKey {
                        partition: "task_queues",
                        detail: "queued task has no reverse index".into(),
                    })
                }
            };
            out.push(ScannedTask {
                queue_name,
                enqueued_at_nanos,
                activity_id,
                execution_id,
                payload: payload.to_vec(),
            });
        }
        Ok(out)
    }

    /// Marks a task done: removes its queue entry (if still present) and its
    /// reverse index. Returns the owning execution id so the caller can append
    /// the corresponding history event.
    ///
    /// The result value itself is recorded in history by the engine, not here —
    /// storage stays out of the event-semantics business for the queue.
    pub fn complete_task(&self, activity_id: Uuid) -> Result<Option<ExecutionId>, StorageError> {
        self.clear_task(activity_id)
    }

    /// Marks a task failed: same cleanup as completion. The error detail is
    /// recorded in history by the engine.
    pub fn fail_task(&self, activity_id: Uuid) -> Result<Option<ExecutionId>, StorageError> {
        self.clear_task(activity_id)
    }

    /// Removes the queue entry, the reverse index, and any lease record for an
    /// activity.
    fn clear_task(&self, activity_id: Uuid) -> Result<Option<ExecutionId>, StorageError> {
        let idx = index_key(activity_id);
        let Some(v) = self.task_queues().get(&idx)? else {
            return Ok(None);
        };
        let (execution_id, qkey) = split_index_value(&v)?;
        // The queue entry may already be gone (dequeued); remove is idempotent.
        self.task_queues().remove(qkey)?;
        self.task_queues().remove(idx)?;
        self.remove_lease(activity_id)?;
        Ok(Some(execution_id))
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

    #[test]
    fn enqueue_dequeue_is_fifo() {
        let (_dir, store) = temp_store();
        let exec = ExecutionId::new();
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        store
            .enqueue_task(
                QueuedTask {
                    queue_name: "default",
                    activity_id: a,
                    execution_id: exec,
                    payload: b"task-a",
                },
                1,
            )
            .expect("enqueue a");
        store
            .enqueue_task(
                QueuedTask {
                    queue_name: "default",
                    activity_id: b,
                    execution_id: exec,
                    payload: b"task-b",
                },
                2,
            )
            .expect("enqueue b");

        let first = store.dequeue_task("default").expect("deq").expect("some");
        assert_eq!(first.payload, b"task-a");
        let second = store.dequeue_task("default").expect("deq").expect("some");
        assert_eq!(second.payload, b"task-b");
        assert!(store.dequeue_task("default").expect("deq").is_none());
    }

    #[test]
    fn queues_are_isolated() {
        let (_dir, store) = temp_store();
        let exec = ExecutionId::new();
        store
            .enqueue_task(
                QueuedTask {
                    queue_name: "email",
                    activity_id: Uuid::new_v4(),
                    execution_id: exec,
                    payload: b"e",
                },
                1,
            )
            .expect("enqueue");
        assert!(store.dequeue_task("sms").expect("deq").is_none());
        assert!(store.dequeue_task("email").expect("deq").is_some());
    }

    #[test]
    fn complete_clears_index_and_returns_execution() {
        let (_dir, store) = temp_store();
        let exec = ExecutionId::new();
        let a = Uuid::new_v4();
        store
            .enqueue_task(
                QueuedTask {
                    queue_name: "default",
                    activity_id: a,
                    execution_id: exec,
                    payload: b"t",
                },
                1,
            )
            .expect("enqueue");
        store.dequeue_task("default").expect("deq");
        // Still resolvable after dequeue, before completion.
        assert_eq!(store.task_execution(a).expect("lookup"), Some(exec));
        assert_eq!(store.complete_task(a).expect("complete"), Some(exec));
        // Index gone now.
        assert_eq!(store.task_execution(a).expect("lookup"), None);
        // Completing again is a no-op.
        assert_eq!(store.complete_task(a).expect("complete"), None);
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
