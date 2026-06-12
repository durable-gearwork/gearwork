//! A lightweight index of memoized activity results.
//!
//! The actual cached payloads live in the OpenDAL backend, which may hold
//! gigabytes. This Fjall partition holds only a small record per cache key —
//! the expiry and the activity name — so the engine can list and manage cached
//! items (and a future sweeper can find expired keys) without pulling payloads.
//! Keeping the index small is the point: Fjall stays lean even when the cache is
//! large.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::StorageError;
use crate::store::Store;

/// The per-key index record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemoIndexEntry {
    /// When the cached value expires.
    pub expires_at: DateTime<Utc>,
    /// The activity that produced it, for operator visibility.
    pub activity_name: String,
}

impl Store {
    /// Records (or overwrites) the index entry for a cache key.
    pub fn put_memo_index(
        &self,
        cache_key: &str,
        entry: &MemoIndexEntry,
    ) -> Result<(), StorageError> {
        let value = serde_json::to_vec(entry).map_err(StorageError::Serialize)?;
        self.memoization().insert(cache_key.as_bytes(), value)?;
        Ok(())
    }

    /// Reads the index entry for a cache key, if present.
    pub fn get_memo_index(
        &self,
        cache_key: &str,
    ) -> Result<Option<MemoIndexEntry>, StorageError> {
        match self.memoization().get(cache_key.as_bytes())? {
            None => Ok(None),
            Some(bytes) => {
                let entry = serde_json::from_slice(&bytes).map_err(StorageError::Deserialize)?;
                Ok(Some(entry))
            }
        }
    }

    /// Removes a cache key from the index. Removing an absent key is a no-op.
    pub fn remove_memo_index(&self, cache_key: &str) -> Result<(), StorageError> {
        self.memoization().remove(cache_key.as_bytes())?;
        Ok(())
    }

    /// Lists every `(cache_key, entry)` in the index. Used by a sweeper and by
    /// operator tooling.
    pub fn list_memo_index(&self) -> Result<Vec<(String, MemoIndexEntry)>, StorageError> {
        let mut out = Vec::new();
        for item in self.memoization().iter() {
            let (key, value) = item?;
            let cache_key = String::from_utf8_lossy(&key).to_string();
            let entry: MemoIndexEntry =
                serde_json::from_slice(&value).map_err(StorageError::Deserialize)?;
            out.push((cache_key, entry));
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

    #[test]
    fn index_round_trips_and_lists() {
        let (_dir, store) = temp_store();
        let entry = MemoIndexEntry {
            expires_at: Utc::now(),
            activity_name: "Transform".into(),
        };
        store.put_memo_index("key-1", &entry).expect("put");
        assert_eq!(store.get_memo_index("key-1").expect("get"), Some(entry));
        assert_eq!(store.list_memo_index().expect("list").len(), 1);
        store.remove_memo_index("key-1").expect("remove");
        assert_eq!(store.get_memo_index("key-1").expect("get"), None);
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
