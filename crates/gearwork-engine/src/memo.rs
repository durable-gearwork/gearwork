//! Activity result memoization over a pluggable cache backend.
//!
//! Without memoization, a workflow that processes an expensive dataset and then
//! crashes re-processes it on replay. With it, the result is served from cache —
//! the difference between minutes and milliseconds on recovery.
//!
//! The backend is [OpenDAL](https://opendal.apache.org): one [`Operator`] type
//! fronts in-memory, filesystem, and S3 storage identically, so the caching
//! logic here never changes when a deployment swaps backends. TTL is embedded in
//! the stored payload rather than relying on backend-native expiry, which OpenDAL
//! does not expose uniformly.

use std::path::PathBuf;
use std::time::Duration;

use chrono::{DateTime, Utc};
use opendal::layers::{LoggingLayer, RetryLayer};
use opendal::{services, Operator};
use serde::{Deserialize, Serialize};

use crate::error::EngineError;

/// How the cache stores data and for how long by default.
#[derive(Debug, Clone, Deserialize)]
pub struct CacheConfig {
    /// Which storage backend to use.
    pub backend: CacheBackend,
    /// Default TTL applied when an activity does not specify one, in seconds.
    pub default_ttl_seconds: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            backend: CacheBackend::Memory,
            default_ttl_seconds: 3600,
        }
    }
}

/// The supported cache backends.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CacheBackend {
    /// In-process memory. Essential for tests; not durable across restarts.
    Memory,
    /// Local filesystem under `root`. The default for local deployments.
    Filesystem {
        /// Directory to store cache files under.
        root: PathBuf,
    },
    /// Amazon S3 (or compatible). The common production backend.
    S3 {
        /// The bucket name.
        bucket: String,
        /// The AWS region.
        region: String,
        /// Optional key prefix within the bucket.
        prefix: Option<String>,
    },
}

/// Builds an OpenDAL [`Operator`] from a [`CacheConfig`].
///
/// Every operator is wrapped with a [`RetryLayer`] (so a transient backend blip
/// does not fail an activity) and a [`LoggingLayer`] (so cache traffic is
/// observable).
pub fn build_operator(config: &CacheConfig) -> Result<Operator, EngineError> {
    // Each backend's `Operator::new(builder)?` yields a *different* opaque
    // builder type, so the layers and `.finish()` must be applied inside each
    // arm to converge on the single `Operator` type.
    let op = match &config.backend {
        CacheBackend::Memory => Operator::new(services::Memory::default())
            .map_err(|e| EngineError::Io(e.to_string()))?
            .layer(RetryLayer::new())
            .layer(LoggingLayer::default())
            .finish(),
        CacheBackend::Filesystem { root } => {
            let root = root.to_string_lossy().to_string();
            Operator::new(services::Fs::default().root(&root))
                .map_err(|e| EngineError::Io(e.to_string()))?
                .layer(RetryLayer::new())
                .layer(LoggingLayer::default())
                .finish()
        }
        CacheBackend::S3 {
            bucket,
            region,
            prefix,
        } => {
            let mut builder = services::S3::default().bucket(bucket).region(region);
            if let Some(prefix) = prefix {
                builder = builder.root(prefix);
            }
            Operator::new(builder)
                .map_err(|e| EngineError::Io(e.to_string()))?
                .layer(RetryLayer::new())
                .layer(LoggingLayer::default())
                .finish()
        }
    };
    Ok(op)
}

/// The on-disk shape of a cached value: the payload plus its expiry.
#[derive(Debug, Serialize, Deserialize)]
struct CacheEnvelope {
    expires_at: DateTime<Utc>,
    value: serde_json::Value,
}

/// Anything the cache layer can fail with.
#[derive(Debug, thiserror::Error)]
pub enum MemoError {
    /// A backend read/write/delete failed.
    #[error("cache backend error: {0}")]
    Backend(String),

    /// A stored envelope failed to (de)serialize.
    #[error("cache serialization error: {0}")]
    Serialize(#[from] serde_json::Error),
}

/// A memoization store fronting an OpenDAL [`Operator`].
///
/// Keys are cache-key strings; values are JSON envelopes carrying the result and
/// an absolute expiry. A `get` past the expiry is treated as a miss and the
/// stale entry is deleted.
#[derive(Clone)]
pub struct MemoStore {
    op: Operator,
    default_ttl: Duration,
}

impl MemoStore {
    /// Builds a store over an operator with a default TTL.
    pub fn new(op: Operator, default_ttl: Duration) -> Self {
        Self { op, default_ttl }
    }

    /// Builds a store directly from a [`CacheConfig`].
    pub fn from_config(config: &CacheConfig) -> Result<Self, EngineError> {
        let op = build_operator(config)?;
        Ok(Self::new(
            op,
            Duration::from_secs(config.default_ttl_seconds),
        ))
    }

    /// Maps a cache key to a backend path. Keys may contain characters awkward
    /// for a path, so we store them under a flat `memo/` prefix with the raw key
    /// as the filename; OpenDAL handles escaping per backend.
    fn path_for(key: &str) -> String {
        format!("memo/{key}")
    }

    /// Fetches a cached value, or `None` on a miss or an expired entry.
    ///
    /// An expired entry is deleted as a side effect so it does not linger.
    pub async fn get(&self, key: &str) -> Result<Option<serde_json::Value>, MemoError> {
        let path = Self::path_for(key);
        let bytes = match self.op.read(&path).await {
            Ok(b) => b,
            Err(e) if e.kind() == opendal::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(MemoError::Backend(e.to_string())),
        };
        let envelope: CacheEnvelope = serde_json::from_slice(&bytes.to_vec())?;
        if envelope.expires_at <= Utc::now() {
            // Expired: clean up and report a miss.
            self.invalidate(key).await?;
            return Ok(None);
        }
        Ok(Some(envelope.value))
    }

    /// Stores a value with an optional TTL override (else the default TTL).
    pub async fn set(
        &self,
        key: &str,
        value: &serde_json::Value,
        ttl: Option<Duration>,
    ) -> Result<(), MemoError> {
        let ttl = ttl.unwrap_or(self.default_ttl);
        let expires_at = Utc::now()
            + chrono::Duration::from_std(ttl).unwrap_or_else(|_| chrono::Duration::seconds(3600));
        let envelope = CacheEnvelope {
            expires_at,
            value: value.clone(),
        };
        let bytes = serde_json::to_vec(&envelope)?;
        self.op
            .write(&Self::path_for(key), bytes)
            .await
            .map_err(|e| MemoError::Backend(e.to_string()))
    }

    /// Removes a cached value. Removing a missing key is not an error.
    pub async fn invalidate(&self, key: &str) -> Result<(), MemoError> {
        self.op
            .delete(&Self::path_for(key))
            .await
            .map_err(|e| MemoError::Backend(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory_store() -> MemoStore {
        MemoStore::from_config(&CacheConfig::default()).expect("build memory store")
    }

    #[tokio::test]
    async fn set_then_get_returns_the_value() {
        let store = memory_store();
        store
            .set("k1", &serde_json::json!({"n": 1}), None)
            .await
            .expect("set");
        let got = store.get("k1").await.expect("get");
        assert_eq!(got, Some(serde_json::json!({"n": 1})));
    }

    #[tokio::test]
    async fn missing_key_is_none() {
        let store = memory_store();
        assert_eq!(store.get("absent").await.expect("get"), None);
    }

    #[tokio::test]
    async fn expired_entry_is_a_miss() {
        let store = memory_store();
        // A zero TTL is already expired by the time we read it.
        store
            .set("k2", &serde_json::json!("v"), Some(Duration::from_secs(0)))
            .await
            .expect("set");
        // Sleep a hair so Utc::now() advances past expires_at.
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(store.get("k2").await.expect("get"), None);
    }

    #[tokio::test]
    async fn invalidate_removes_the_entry() {
        let store = memory_store();
        store
            .set("k3", &serde_json::json!(true), None)
            .await
            .expect("set");
        store.invalidate("k3").await.expect("invalidate");
        assert_eq!(store.get("k3").await.expect("get"), None);
    }
}

// Copyright (c) 2026 Durable Programming, LLC. All rights reserved.
