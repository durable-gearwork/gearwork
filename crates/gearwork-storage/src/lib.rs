//! Event-sourced embedded storage for Gearwork.
//!
//! This crate is the durable foundation every other Gearwork crate builds on.
//! It wraps a single [`fjall`] keyspace into a [`Store`] exposing four column
//! families and the event-sourcing primitives — [`Store::append_event`] and
//! [`Store::read_history`] — that the engine reads from and writes to.
//!
//! The design choice that shapes everything: a workflow's truth lives in its
//! append-only event history. The mutable [`ExecutionState`] record (including
//! the residual AST) is a cache of state derivable from that history, kept so we
//! do not replay from sequence 0 on every tick.

#![deny(clippy::unwrap_used)]

pub mod activity_index;
pub mod ast_codec;
pub mod audit;
pub mod error;
pub mod event;
pub mod id;
pub mod lease;
pub mod memo_index;
pub mod queue;
pub mod state;
pub mod store;

pub use activity_index::{ActivityPage, ActivityRecord, ActivityStatus, PmapProgress};
pub use audit::AuditEntry;
pub use error::StorageError;
pub use event::{ActivityError, WorkflowEvent};
pub use id::{ExecutionId, SequenceNumber};
pub use lease::LeaseRecord;
pub use queue::{DequeuedTask, QueuedTask, ScannedTask};
pub use state::{ExecutionProgress, ExecutionState, ExecutionStatus};
pub use store::{AuditPage, ExecutionPage, Store};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::WorkflowEvent;

    fn temp_store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().expect("create tempdir");
        let store = Store::open(dir.path()).expect("open store");
        (dir, store)
    }

    fn started(name: &str) -> WorkflowEvent {
        WorkflowEvent::WorkflowStarted {
            workflow_id: name.to_string(),
            source: "(+ 1 2)".to_string(),
        }
    }

    fn completed(n: i64) -> WorkflowEvent {
        WorkflowEvent::WorkflowCompleted {
            result: serde_json::json!(n),
        }
    }

    #[test]
    fn append_and_read_history_orders_by_sequence() {
        let (_dir, store) = temp_store();
        let a = ExecutionId::new();
        let b = ExecutionId::new();

        // Five events on a, three on b — interleaved to prove isolation.
        for i in 0..5 {
            let seq = store.append_event(&a, &completed(i)).expect("append a");
            assert_eq!(seq, i as u64);
        }
        for i in 0..3 {
            let seq = store
                .append_event(&b, &completed(100 + i))
                .expect("append b");
            assert_eq!(seq, i as u64);
        }

        let ha = store.read_history(&a).expect("read a");
        let hb = store.read_history(&b).expect("read b");
        assert_eq!(ha.len(), 5);
        assert_eq!(hb.len(), 3);

        // Sequence numbers are 0..n and strictly increasing.
        for (i, (seq, _)) in ha.iter().enumerate() {
            assert_eq!(*seq, i as u64);
        }
        // The first event of b carries the value we wrote, not a's.
        match &hb[0].1 {
            WorkflowEvent::WorkflowCompleted { result } => {
                assert_eq!(result, &serde_json::json!(100));
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn read_history_from_returns_only_the_tail() {
        let (_dir, store) = temp_store();
        let id = ExecutionId::new();
        for i in 0..6 {
            store.append_event(&id, &completed(i)).expect("append");
        }

        // Strictly-after semantics: `after = 2` skips seqs 0,1,2 and yields 3,4,5.
        let tail = store.read_history_from(&id, 2).expect("tail");
        let seqs: Vec<u64> = tail.iter().map(|(s, _)| *s).collect();
        assert_eq!(seqs, vec![3, 4, 5]);

        // `after = last seq` yields nothing; `after = MAX` must not wrap to 0.
        assert!(store.read_history_from(&id, 5).expect("empty").is_empty());
        assert!(store
            .read_history_from(&id, u64::MAX)
            .expect("saturated")
            .is_empty());

        // The full scan still sees all six.
        assert_eq!(store.read_history(&id).expect("full").len(), 6);
    }

    #[test]
    fn read_history_from_is_isolated_per_execution() {
        let (_dir, store) = temp_store();
        let a = ExecutionId::new();
        let b = ExecutionId::new();
        for i in 0..4 {
            store.append_event(&a, &completed(i)).expect("a");
            store.append_event(&b, &completed(100 + i)).expect("b");
        }
        // a's tail past seq 1 must not leak b's events even though their seq
        // numbers overlap (both run 0..4).
        let tail = store.read_history_from(&a, 1).expect("a tail");
        assert_eq!(tail.len(), 2);
        for (_seq, event) in tail {
            match event {
                WorkflowEvent::WorkflowCompleted { result } => {
                    assert!(result.as_i64().unwrap() < 100, "leaked b's event: {result}");
                }
                other => panic!("unexpected: {other:?}"),
            }
        }
    }

    #[test]
    fn sequence_continues_after_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let id = ExecutionId::new();
        {
            let store = Store::open(dir.path()).expect("open 1");
            store.append_event(&id, &started("w")).expect("append");
            store.append_event(&id, &completed(1)).expect("append");
            store.flush().expect("flush");
        }
        // Reopen: a fresh Store has an empty hint, so it must read the tail.
        let store = Store::open(dir.path()).expect("open 2");
        let seq = store.append_event(&id, &completed(2)).expect("append");
        assert_eq!(seq, 2, "sequence must continue after reopen");
        assert_eq!(store.read_history(&id).expect("read").len(), 3);
    }

    #[test]
    fn execution_state_round_trips() {
        let (_dir, store) = temp_store();
        let id = ExecutionId::new();
        let now = chrono::Utc::now();
        let mut state = ExecutionState::new(id, "order-workflow", now);

        store.put_execution(&state).expect("put");
        let loaded = store.require_execution(&id).expect("get");
        assert_eq!(loaded.execution_id, id);
        assert_eq!(loaded.workflow_id, "order-workflow");
        assert_eq!(loaded.status, ExecutionStatus::Running);
        assert!(loaded.residual_ast.is_none());

        // Update and read back.
        state.status = ExecutionStatus::Completed;
        state.residual_ast = Some(vec![1, 2, 3]);
        store.put_execution(&state).expect("put 2");
        let loaded = store.require_execution(&id).expect("get 2");
        assert_eq!(loaded.status, ExecutionStatus::Completed);
        assert_eq!(loaded.residual_ast.as_deref(), Some(&[1u8, 2, 3][..]));
    }

    #[test]
    fn missing_execution_is_an_error() {
        let (_dir, store) = temp_store();
        let id = ExecutionId::new();
        assert!(store.get_execution(&id).expect("get").is_none());
        assert!(matches!(
            store.require_execution(&id),
            Err(StorageError::ExecutionNotFound(_))
        ));
    }

    #[test]
    fn list_executions_returns_all() {
        let (_dir, store) = temp_store();
        let now = chrono::Utc::now();
        for i in 0..4 {
            let id = ExecutionId::new();
            store
                .put_execution(&ExecutionState::new(id, format!("w{i}"), now))
                .expect("put");
        }
        assert_eq!(store.list_executions().expect("list").len(), 4);
    }

    #[test]
    fn list_executions_page_paginates_with_a_cursor() {
        let (_dir, store) = temp_store();
        let now = chrono::Utc::now();
        for _ in 0..7 {
            store
                .put_execution(&ExecutionState::new(ExecutionId::new(), "w", now))
                .expect("put");
        }

        // Walk the whole table in pages of 3, collecting unique ids.
        let mut seen = std::collections::HashSet::new();
        let mut cursor: Option<ExecutionId> = None;
        loop {
            let page = store
                .list_executions_page(cursor.as_ref(), 3, None, None, None)
                .expect("page");
            for exec in &page.executions {
                assert!(seen.insert(exec.execution_id), "no id repeats across pages");
            }
            match page.next_cursor {
                Some(c) => cursor = Some(c),
                None => break,
            }
        }
        assert_eq!(seen.len(), 7);
    }

    #[test]
    fn list_executions_page_filters_by_status_and_workflow() {
        let (_dir, store) = temp_store();
        let now = chrono::Utc::now();
        let mut failed = ExecutionState::new(ExecutionId::new(), "alpha", now);
        failed.status = ExecutionStatus::Failed;
        store.put_execution(&failed).expect("put");
        store
            .put_execution(&ExecutionState::new(ExecutionId::new(), "alpha", now))
            .expect("put");
        store
            .put_execution(&ExecutionState::new(ExecutionId::new(), "beta", now))
            .expect("put");

        let page = store
            .list_executions_page(None, 50, Some(ExecutionStatus::Failed), None, None)
            .expect("page");
        assert_eq!(page.executions.len(), 1);
        assert_eq!(page.executions[0].execution_id, failed.execution_id);

        let page = store
            .list_executions_page(None, 50, None, Some("alpha"), None)
            .expect("page");
        assert_eq!(page.executions.len(), 2);

        let page = store
            .list_executions_page(None, 50, Some(ExecutionStatus::Failed), Some("beta"), None)
            .expect("page");
        assert!(page.executions.is_empty());
        assert!(page.next_cursor.is_none());
    }

    #[test]
    fn audit_log_lists_newest_first_and_paginates() {
        use crate::audit::AuditEntry;
        let (_dir, store) = temp_store();
        let base = chrono::Utc::now();

        // Ten entries with strictly increasing timestamps.
        for i in 0..10 {
            let ts = base + chrono::Duration::seconds(i);
            store
                .append_audit(
                    &AuditEntry::new(ts, "cron.create", format!("c{i}"))
                        .with_source(Some("1.2.3.4:5".into())),
                )
                .expect("append");
        }

        // First page of 4 is newest-first: c9, c8, c7, c6.
        let page = store.list_audit_page(None, 4).expect("page");
        assert_eq!(page.entries.len(), 4);
        assert_eq!(page.entries[0].target, "c9");
        assert_eq!(page.entries[3].target, "c6");
        assert_eq!(page.entries[0].source.as_deref(), Some("1.2.3.4:5"));

        // Walk the rest via the cursor; collect all targets.
        let mut seen = vec![];
        for e in &page.entries {
            seen.push(e.target.clone());
        }
        let mut cursor = page.next_cursor;
        while let Some(c) = cursor {
            let p = store.list_audit_page(Some(&c), 4).expect("page");
            for e in &p.entries {
                seen.push(e.target.clone());
            }
            cursor = p.next_cursor;
        }
        assert_eq!(seen.len(), 10, "all entries returned exactly once");
        assert_eq!(seen.first().map(String::as_str), Some("c9"));
        assert_eq!(seen.last().map(String::as_str), Some("c0"));
    }

    #[test]
    fn audit_same_millisecond_entries_do_not_collide() {
        use crate::audit::AuditEntry;
        let (_dir, store) = temp_store();
        let ts = chrono::Utc::now();
        for i in 0..5 {
            store
                .append_audit(&AuditEntry::new(ts, "execution.cancel", format!("e{i}")))
                .expect("append");
        }
        let page = store.list_audit_page(None, 50).expect("page");
        assert_eq!(page.entries.len(), 5, "tie-broken keys, none overwritten");
    }

    #[test]
    fn audit_bad_cursor_is_an_error() {
        let (_dir, store) = temp_store();
        assert!(matches!(
            store.list_audit_page(Some("not-hex"), 10),
            Err(StorageError::InvalidCursor(_))
        ));
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
