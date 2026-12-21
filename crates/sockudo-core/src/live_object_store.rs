//! Storage contract shared by all distributed LiveObjects drivers.
//! Each document is isolated from channel message history and version streams.

use crate::{cache::CacheManager, error::Result};
use async_trait::async_trait;
use std::sync::Arc;

/// Keys are lowercase SHA-256 hex strings of a length-prefixed app/channel
/// pair. A record includes the snapshot, commit position and retry receipts.
#[async_trait]
pub trait LiveObjectStore: Send + Sync {
    /// Maximum serialized size of a single record, including retry receipts.
    fn max_document_bytes(&self) -> usize {
        usize::MAX
    }

    /// Return the current committed document. Expired records count as absent.
    async fn read(&self, key: &str) -> Result<Option<String>>;

    /// Atomically replace exactly the supplied predecessor. None means insert
    /// only when absent. A conflict is Ok(false), an outage is an error.
    async fn compare_exchange(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &str,
        ttl_seconds: u64,
    ) -> Result<bool>;
}

/// Only use cache managers that guarantee atomic insert and compare-and-swap
/// and propagate outages without switching to local fallback state.
pub struct CacheObjectStore(pub Arc<dyn CacheManager + Send + Sync>);

#[async_trait]
impl LiveObjectStore for CacheObjectStore {
    async fn read(&self, key: &str) -> Result<Option<String>> {
        self.0.get(&format!("objects:v1:{key}")).await
    }

    async fn compare_exchange(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &str,
        ttl_seconds: u64,
    ) -> Result<bool> {
        let key = format!("objects:v1:{key}");
        match expected {
            Some(old) => self.0.compare_and_swap(&key, old, value, ttl_seconds).await,
            None => self.0.set_if_not_exists(&key, value, ttl_seconds).await,
        }
    }
}
