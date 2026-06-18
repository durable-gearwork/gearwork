//! The `Store`: the engine's single durable surface.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use chrono::Utc;
use fjall::{Config, Keyspace, PartitionCreateOptions, PartitionHandle, PersistMode};

use crate::error::StorageError;
use crate::event::WorkflowEvent;
use crate::id::{ExecutionId, SequenceNumber};
use crate::state::ExecutionState;

/// Owns the Fjall keyspace and the column-family partitions.
///
/// `Store` is cheap to clone — Fjall partition handles are reference-counted, so
/// a clone shares the same on-disk state. Wrap it in an `Arc` (or just clone it)
/// to share across Tokio tasks. All reads and writes go through one of the
/// partitions:
///
/// - `executions`      — mutable [`ExecutionState`], one per execution.
/// - `history`         — append-only [`WorkflowEvent`] log, keyed by `(id, seq)`.
/// - `task_queues`     — activity tasks waiting for a polling worker.
/// - `memoization`     — a lightweight index of cached activity results.
/// - `workflows`       — registered workflow definitions keyed by name.
/// - `results`         — named intermediate/final results saved by `save-result`.
/// - `cron_schedules`  — registered cron schedule definitions keyed by name.
/// - `activity_index`  — one [`ActivityRecord`] per activity invocation, keyed by activity id.
///
/// [`ActivityRecord`]: crate::activity_index::ActivityRecord
#[derive(Clone)]
pub struct Store {
    keyspace: Keyspace,
    executions: PartitionHandle,
    history: PartitionHandle,
    task_queues: PartitionHandle,
    memoization: PartitionHandle,
    workflows: PartitionHandle,
    results: PartitionHandle,
    cron_schedules: PartitionHandle,
    activity_index: PartitionHandle,
    audit: PartitionHandle,
    /// Monotonic tie-breaker for audit keys written in the same millisecond.
    audit_seq: Arc<AtomicU64>,
    /// Best-effort cache of the next sequence number per recently-touched
    /// execution, so the common append path skips a range scan. Correctness
    /// never depends on it — a miss falls back to reading the log tail.
    seq_hint: Arc<dashmap_shim::Map>,
}

/// A tiny stand-in for a concurrent map so we avoid pulling in `dashmap` for one
/// optimization. Keyed by execution id bytes, holds the next sequence number.
mod dashmap_shim {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;

    /// Mutex-guarded map of execution id -> next sequence number hint.
    pub struct Map(Mutex<HashMap<[u8; 16], Arc<AtomicU64>>>);

    impl Map {
        pub fn new() -> Self {
            Map(Mutex::new(HashMap::new()))
        }

        /// Returns the per-execution counter, creating it seeded at `seed` if
        /// this is the first time we have seen the execution.
        pub fn counter(&self, id: [u8; 16], seed: u64) -> Arc<AtomicU64> {
            let mut guard = self.0.lock().expect("seq_hint mutex poisoned");
            guard
                .entry(id)
                .or_insert_with(|| Arc::new(AtomicU64::new(seed)))
                .clone()
        }
    }
}

impl Store {
    /// Opens (or creates) a store rooted at `path`.
    ///
    /// The four partitions are created on first open and recovered on
    /// subsequent opens. Fjall's own write-ahead log provides durability, so we
    /// do not layer another WAL on top.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        // Fjall throttles writes by sleeping the *calling* thread (10ms at a
        // time) once the in-memory write buffer saturates. Under a burst of
        // synchronous appends — e.g. a workflow emitting many save-result /
        // append-result steps in one engine turn — the default 64 MiB buffer
        // fills faster than the flush workers can drain it, and the engine
        // thread spins in that backpressure loop. Give the buffer real
        // headroom and dedicate more flush workers so it drains promptly.
        //
        // These are deliberately generous for a single-server design; the
        // memtables live in RAM, so the ceiling is bounded by host memory.
        let keyspace = Config::new(path)
            .max_write_buffer_size(512 * 1_024 * 1_024)
            .flush_workers(4)
            .open()?;
        let opts = PartitionCreateOptions::default();
        let executions = keyspace.open_partition("executions", opts.clone())?;
        let history = keyspace.open_partition("history", opts.clone())?;
        let task_queues = keyspace.open_partition("task_queues", opts.clone())?;
        let memoization = keyspace.open_partition("memoization", opts.clone())?;
        let workflows = keyspace.open_partition("workflows", opts.clone())?;
        let results = keyspace.open_partition("results", opts.clone())?;
        let cron_schedules = keyspace.open_partition("cron_schedules", opts.clone())?;
        let activity_index = keyspace.open_partition("activity_index", opts.clone())?;
        let audit = keyspace.open_partition("audit", opts)?;

        Ok(Self {
            keyspace,
            executions,
            history,
            task_queues,
            memoization,
            workflows,
            results,
            cron_schedules,
            activity_index,
            audit,
            audit_seq: Arc::new(AtomicU64::new(0)),
            seq_hint: Arc::new(dashmap_shim::Map::new()),
        })
    }

    /// The `task_queues` partition handle, used by the activity dispatch layer.
    pub fn task_queues(&self) -> &PartitionHandle {
        &self.task_queues
    }

    /// The `memoization` index partition handle.
    pub fn memoization(&self) -> &PartitionHandle {
        &self.memoization
    }

    /// The `workflows` partition handle, holding registered workflow
    /// definitions keyed by name.
    pub fn workflows(&self) -> &PartitionHandle {
        &self.workflows
    }

    /// The `results` partition handle, holding named results saved by
    /// `save-result` keyed by `(execution_id, key_utf8)`.
    pub fn results(&self) -> &PartitionHandle {
        &self.results
    }

    /// The `activity_index` partition handle.
    pub fn activity_index(&self) -> &PartitionHandle {
        &self.activity_index
    }

    /// Stores a workflow definition's serialized bytes under `name`.
    ///
    /// The definition shape (params, body) is the engine's concern; the store
    /// keeps it as opaque bytes keyed by the workflow name.
    pub fn put_workflow_def(&self, name: &str, bytes: &[u8]) -> Result<(), StorageError> {
        self.workflows.insert(name.as_bytes(), bytes)?;
        Ok(())
    }

    /// Reads a workflow definition's bytes by name, or `None` if unregistered.
    pub fn get_workflow_def(&self, name: &str) -> Result<Option<Vec<u8>>, StorageError> {
        Ok(self.workflows.get(name.as_bytes())?.map(|v| v.to_vec()))
    }

    /// Lists every registered workflow definition as `(name, bytes)`.
    pub fn list_workflow_defs(&self) -> Result<Vec<(String, Vec<u8>)>, StorageError> {
        let mut out = Vec::new();
        for item in self.workflows.iter() {
            let (key, value) = item?;
            out.push((String::from_utf8_lossy(&key).to_string(), value.to_vec()));
        }
        Ok(out)
    }

    // --- Cron schedule definitions ------------------------------------------

    /// Stores a cron schedule definition's serialized bytes under `name`.
    pub fn put_cron(&self, name: &str, bytes: &[u8]) -> Result<(), StorageError> {
        self.cron_schedules.insert(name.as_bytes(), bytes)?;
        Ok(())
    }

    /// Reads a cron schedule definition by name, or `None` if unregistered.
    pub fn get_cron(&self, name: &str) -> Result<Option<Vec<u8>>, StorageError> {
        Ok(self
            .cron_schedules
            .get(name.as_bytes())?
            .map(|v| v.to_vec()))
    }

    /// Lists all `(name, bytes)` cron schedule definitions.
    pub fn list_crons(&self) -> Result<Vec<(String, Vec<u8>)>, StorageError> {
        let mut out = Vec::new();
        for item in self.cron_schedules.iter() {
            let (key, value) = item?;
            out.push((String::from_utf8_lossy(&key).to_string(), value.to_vec()));
        }
        Ok(out)
    }

    /// Deletes a cron schedule definition by name. No-op if it does not exist.
    pub fn delete_cron(&self, name: &str) -> Result<(), StorageError> {
        self.cron_schedules.remove(name.as_bytes())?;
        Ok(())
    }

    // --- Control-plane audit log --------------------------------------------

    /// Builds the 16-byte audit key: `millis_be (8) || counter_be (8)`. The
    /// timestamp orders entries chronologically; the counter breaks ties between
    /// entries written in the same millisecond so none overwrite each other.
    fn audit_key(&self, entry: &crate::audit::AuditEntry) -> [u8; 16] {
        let millis = entry.timestamp.timestamp_millis() as u64;
        let counter = self.audit_seq.fetch_add(1, Ordering::Relaxed);
        let mut key = [0u8; 16];
        key[..8].copy_from_slice(&millis.to_be_bytes());
        key[8..].copy_from_slice(&counter.to_be_bytes());
        key
    }

    /// Appends an audit entry. Best-effort by convention at the call sites: an
    /// audit-write failure should never block the operation being audited.
    pub fn append_audit(&self, entry: &crate::audit::AuditEntry) -> Result<(), StorageError> {
        let key = self.audit_key(entry);
        let bytes = serde_json::to_vec(entry).map_err(StorageError::Serialize)?;
        self.audit.insert(key, bytes)?;
        Ok(())
    }

    /// Lists one page of audit entries, newest first.
    ///
    /// `cursor` is the opaque hex key returned as `next_cursor` by the previous
    /// page; pass `None` for the first page. Iteration is a bounded reverse range
    /// scan, so a page costs one scan regardless of log size.
    pub fn list_audit_page(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<AuditPage, StorageError> {
        use std::ops::Bound;

        // Newest-first means we scan the key space in reverse. The cursor is the
        // last key we returned; continue strictly before it (smaller keys).
        let upper: Bound<Vec<u8>> = match cursor {
            Some(hex) => {
                let key = decode_hex16(hex)
                    .ok_or_else(|| StorageError::InvalidCursor(hex.to_string()))?;
                Bound::Excluded(key.to_vec())
            }
            None => Bound::Unbounded,
        };

        let mut entries = Vec::new();
        let mut next_cursor = None;
        for item in self.audit.range((Bound::<Vec<u8>>::Unbounded, upper)).rev() {
            let (key, value) = item?;
            let entry: crate::audit::AuditEntry =
                serde_json::from_slice(&value).map_err(StorageError::Deserialize)?;
            let key_hex = encode_hex(&key);
            entries.push(entry);
            if entries.len() >= limit {
                next_cursor = Some(key_hex);
                break;
            }
        }
        Ok(AuditPage {
            entries,
            next_cursor,
        })
    }

    // --- Named results (save-result opaque form) ----------------------------

    /// Key layout: `execution_id_bytes (16) || key_utf8`.
    fn result_key(execution_id: &ExecutionId, key: &str) -> Vec<u8> {
        let mut buf = Vec::with_capacity(16 + key.len());
        buf.extend_from_slice(execution_id.as_bytes());
        buf.extend_from_slice(key.as_bytes());
        buf
    }

    /// Writes (or overwrites) a named result for `execution_id`.
    pub fn put_result(
        &self,
        execution_id: &ExecutionId,
        key: &str,
        value: &[u8],
    ) -> Result<(), StorageError> {
        self.results
            .insert(Self::result_key(execution_id, key), value)?;
        Ok(())
    }

    /// Reads a named result, or `None` if the key was never saved.
    pub fn get_result(
        &self,
        execution_id: &ExecutionId,
        key: &str,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        Ok(self
            .results
            .get(Self::result_key(execution_id, key))?
            .map(|v| v.to_vec()))
    }

    /// Lists all `(key, bytes)` saved for an execution, in key order.
    pub fn list_results(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<Vec<(String, Vec<u8>)>, StorageError> {
        let prefix = *execution_id.as_bytes();
        let mut out = Vec::new();
        for item in self.results.prefix(prefix) {
            let (raw_key, value) = item?;
            if raw_key.len() <= 16 {
                return Err(StorageError::MalformedKey {
                    partition: "results",
                    detail: format!("key too short: {} bytes", raw_key.len()),
                });
            }
            let key = String::from_utf8_lossy(&raw_key[16..]).to_string();
            out.push((key, value.to_vec()));
        }
        Ok(out)
    }

    /// Appends a JSON value to a named result list for `execution_id`.
    ///
    /// The list is stored as a JSON array at the same key used by `put_result`.
    /// If no list exists yet, a new one is created. The append is a
    /// read-modify-write under no concurrency guarantee beyond what Fjall
    /// provides for a single writer — in Gearwork's single-server model this
    /// is always safe since the engine loop is serialised per execution.
    pub fn append_result(
        &self,
        execution_id: &ExecutionId,
        key: &str,
        value: &[u8],
    ) -> Result<(), StorageError> {
        let result_key = Self::result_key(execution_id, key);
        let new_item: serde_json::Value =
            serde_json::from_slice(value).map_err(StorageError::Deserialize)?;
        let mut list: Vec<serde_json::Value> = match self.results.get(&result_key)? {
            None => Vec::new(),
            Some(existing) => {
                serde_json::from_slice(&existing).map_err(StorageError::Deserialize)?
            }
        };
        list.push(new_item);
        let serialized = serde_json::to_vec(&list).map_err(StorageError::Serialize)?;
        self.results.insert(result_key, serialized)?;
        Ok(())
    }

    /// Flushes all buffered writes to disk. Called on graceful shutdown.
    pub fn flush(&self) -> Result<(), StorageError> {
        self.keyspace.persist(PersistMode::SyncAll)?;
        Ok(())
    }

    // --- History (append-only event log) -----------------------------------

    /// Builds the `history` key for `(execution_id, seq)`: the 16-byte id
    /// followed by the big-endian sequence number. Big-endian keeps
    /// lexicographic key order equal to numeric sequence order.
    fn history_key(execution_id: &ExecutionId, seq: SequenceNumber) -> [u8; 24] {
        let mut key = [0u8; 24];
        key[..16].copy_from_slice(execution_id.as_bytes());
        key[16..].copy_from_slice(&seq.to_be_bytes());
        key
    }

    /// Returns the next sequence number for an execution by reading the tail of
    /// its history range. Used to seed the in-memory hint on first touch.
    fn next_seq_from_disk(&self, execution_id: &ExecutionId) -> Result<u64, StorageError> {
        let id = execution_id.as_bytes();
        // Scan this execution's key range in reverse and take the first key.
        let mut start = [0u8; 16];
        start.copy_from_slice(id);
        let prefix = start;
        let last = self.history.prefix(prefix).next_back().transpose()?;
        match last {
            None => Ok(0),
            Some((key, _)) => {
                if key.len() != 24 {
                    return Err(StorageError::MalformedKey {
                        partition: "history",
                        detail: format!("expected 24-byte key, got {}", key.len()),
                    });
                }
                let mut seq_bytes = [0u8; 8];
                seq_bytes.copy_from_slice(&key[16..24]);
                Ok(u64::from_be_bytes(seq_bytes) + 1)
            }
        }
    }

    /// Appends `event` to `execution_id`'s history and returns its sequence
    /// number. Appends are strictly increasing per execution.
    pub fn append_event(
        &self,
        execution_id: &ExecutionId,
        event: &WorkflowEvent,
    ) -> Result<SequenceNumber, StorageError> {
        let seed = self.next_seq_from_disk(execution_id)?;
        let counter = self.seq_hint.counter(*execution_id.as_bytes(), seed);
        // The hint may lag if another process wrote concurrently; in a
        // single-server design that does not happen, but we still floor the
        // counter at the on-disk tail to stay correct after a fresh open.
        let current = counter.load(Ordering::SeqCst);
        if current < seed {
            counter.store(seed, Ordering::SeqCst);
        }
        let seq = counter.fetch_add(1, Ordering::SeqCst).max(seed);

        let key = Self::history_key(execution_id, seq);
        let value = serde_json::to_vec(event).map_err(StorageError::Serialize)?;
        self.history.insert(key, value)?;
        metrics::counter!("gearwork_history_appends_total").increment(1);
        Ok(seq)
    }

    /// Reads the full event history for an execution, in sequence order.
    pub fn read_history(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<Vec<(SequenceNumber, WorkflowEvent)>, StorageError> {
        let prefix = *execution_id.as_bytes();
        let mut out = Vec::new();
        for item in self.history.prefix(prefix) {
            let (key, value) = item?;
            if key.len() != 24 {
                return Err(StorageError::MalformedKey {
                    partition: "history",
                    detail: format!("expected 24-byte key, got {}", key.len()),
                });
            }
            let mut seq_bytes = [0u8; 8];
            seq_bytes.copy_from_slice(&key[16..24]);
            let seq = u64::from_be_bytes(seq_bytes);
            let event: WorkflowEvent =
                serde_json::from_slice(&value).map_err(StorageError::Deserialize)?;
            out.push((seq, event));
        }
        Ok(out)
    }

    /// Reads only the history events whose sequence number is strictly greater
    /// than `after`, in sequence order.
    ///
    /// This is the incremental counterpart to [`read_history`](Self::read_history):
    /// a caller that has already folded events up to and including `after` can
    /// pull just the tail instead of rescanning the whole log. That turns the
    /// engine's per-turn residualization from O(history) into O(new events).
    pub fn read_history_from(
        &self,
        execution_id: &ExecutionId,
        after: SequenceNumber,
    ) -> Result<Vec<(SequenceNumber, WorkflowEvent)>, StorageError> {
        // Lower bound is the first sequence strictly after `after`; saturating
        // so `after == u64::MAX` yields an empty (start > end) range rather than
        // wrapping to 0 and rescanning everything.
        let start = Self::history_key(execution_id, after.saturating_add(1));
        let end = Self::history_key(execution_id, SequenceNumber::MAX);
        let mut out = Vec::new();
        for item in self.history.range(start..=end) {
            let (key, value) = item?;
            if key.len() != 24 {
                return Err(StorageError::MalformedKey {
                    partition: "history",
                    detail: format!("expected 24-byte key, got {}", key.len()),
                });
            }
            let mut seq_bytes = [0u8; 8];
            seq_bytes.copy_from_slice(&key[16..24]);
            let seq = u64::from_be_bytes(seq_bytes);
            let event: WorkflowEvent =
                serde_json::from_slice(&value).map_err(StorageError::Deserialize)?;
            out.push((seq, event));
        }
        Ok(out)
    }

    // --- Execution state (mutable record) ----------------------------------

    /// Writes (creates or overwrites) an execution's state record, stamping
    /// `updated_at` to now.
    pub fn put_execution(&self, state: &ExecutionState) -> Result<(), StorageError> {
        let mut state = state.clone();
        state.updated_at = Utc::now();
        let value = serde_json::to_vec(&state).map_err(StorageError::Serialize)?;
        self.executions
            .insert(state.execution_id.as_bytes(), value)?;
        Ok(())
    }

    /// Loads an execution's state record, or `None` if it does not exist.
    pub fn get_execution(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<Option<ExecutionState>, StorageError> {
        match self.executions.get(execution_id.as_bytes())? {
            None => Ok(None),
            Some(bytes) => {
                let state = serde_json::from_slice(&bytes).map_err(StorageError::Deserialize)?;
                Ok(Some(state))
            }
        }
    }

    /// Loads an execution's state, returning [`StorageError::ExecutionNotFound`]
    /// if it is absent. Convenience for the common "must exist" path.
    pub fn require_execution(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<ExecutionState, StorageError> {
        self.get_execution(execution_id)?
            .ok_or(StorageError::ExecutionNotFound(*execution_id))
    }

    /// Lists every execution's state record. Used at startup to rebuild
    /// in-memory state such as the timer wheel.
    pub fn list_executions(&self) -> Result<Vec<ExecutionState>, StorageError> {
        let mut out = Vec::new();
        for item in self.executions.iter() {
            let (_key, value) = item?;
            let state: ExecutionState =
                serde_json::from_slice(&value).map_err(StorageError::Deserialize)?;
            out.push(state);
        }
        Ok(out)
    }

    /// Lists one page of executions, optionally filtered, in key order.
    ///
    /// `cursor` is exclusive: pass the `next_cursor` of the previous page to
    /// continue where it stopped. The page is full when `limit` matching
    /// records were collected; `next_cursor` is then the id of the last one,
    /// or `None` when the scan reached the end of the partition. This is the
    /// min-id-cursor scheme — it maps directly onto Fjall's ordered range
    /// scans, so a page costs one bounded scan regardless of table size.
    pub fn list_executions_page(
        &self,
        cursor: Option<&ExecutionId>,
        limit: usize,
        status: Option<crate::state::ExecutionStatus>,
        workflow: Option<&str>,
        batch_id: Option<&str>,
    ) -> Result<ExecutionPage, StorageError> {
        use std::ops::Bound;

        let lower: Bound<Vec<u8>> = match cursor {
            Some(id) => Bound::Excluded(id.as_bytes().to_vec()),
            None => Bound::Unbounded,
        };
        let mut executions = Vec::new();
        let mut next_cursor = None;
        for item in self.executions.range((lower, Bound::<Vec<u8>>::Unbounded)) {
            let (_key, value) = item?;
            let state: ExecutionState =
                serde_json::from_slice(&value).map_err(StorageError::Deserialize)?;
            if let Some(want) = status {
                if state.status != want {
                    continue;
                }
            }
            if let Some(want) = workflow {
                if state.workflow_id != want {
                    continue;
                }
            }
            if let Some(want) = batch_id {
                if state.batch_id.as_deref() != Some(want) {
                    continue;
                }
            }
            let id = state.execution_id;
            executions.push(state);
            if executions.len() >= limit {
                next_cursor = Some(id);
                break;
            }
        }
        Ok(ExecutionPage {
            executions,
            next_cursor,
        })
    }
}

/// One page of execution records plus the cursor for the next page.
pub struct ExecutionPage {
    /// The matching records, in key order.
    pub executions: Vec<ExecutionState>,
    /// Pass this as the next call's `cursor` to continue. `None` means the
    /// scan exhausted the partition (the *filtered* result may still be empty
    /// while more pages existed — only `None` ends the iteration).
    pub next_cursor: Option<ExecutionId>,
}

/// One page of audit entries (newest first) plus the cursor for the next page.
pub struct AuditPage {
    /// The entries, newest first.
    pub entries: Vec<crate::audit::AuditEntry>,
    /// Opaque hex cursor; pass to the next call to continue. `None` at the end.
    pub next_cursor: Option<String>,
}

/// Lowercase-hex encoding of a byte slice (audit cursor serialization).
fn encode_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(char::from_digit((b >> 4) as u32, 16).unwrap_or('0'));
        s.push(char::from_digit((b & 0x0f) as u32, 16).unwrap_or('0'));
    }
    s
}

/// Decodes exactly 32 hex chars into a 16-byte audit key. Returns `None` on any
/// malformed input (wrong length or non-hex char).
fn decode_hex16(s: &str) -> Option<[u8; 16]> {
    if s.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    let bytes = s.as_bytes();
    for (i, slot) in out.iter_mut().enumerate() {
        let hi = (bytes[i * 2] as char).to_digit(16)?;
        let lo = (bytes[i * 2 + 1] as char).to_digit(16)?;
        *slot = ((hi << 4) | lo) as u8;
    }
    Some(out)
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
