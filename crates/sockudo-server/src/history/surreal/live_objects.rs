//! One conditional record mutation per channel. SurrealDB evaluates the expiry
//! condition on the server, so clients need no synchronized wall clocks.
use super::{Error, Result, SurrealHistoryStore};
use sockudo_core::live_object_store::LiveObjectStore;
use surrealdb_types::QueryError;

// Query diagnostics may include the stored graph and must not escape to logs.
fn storage_error(_: surrealdb::Error) -> Error {
    tracing::error!("surrealdb live object query failed");
    Error::Internal("SurrealDB LiveObjects operation failed".into())
}

#[async_trait::async_trait]
impl LiveObjectStore for SurrealHistoryStore {
    async fn read(&self, key: &str) -> Result<Option<String>> {
        let mut response = self
            .db
            .query(
                "SELECT VALUE doc FROM type::record($table, $key) WHERE expires_at > time::now()",
            )
            .bind(("table", self.tables.live_objects.clone()))
            .bind(("key", key.to_owned()))
            .await
            .map_err(storage_error)?;
        let mut rows: Vec<String> = response.take(0usize).map_err(storage_error)?;
        Ok(rows.pop())
    }

    async fn compare_exchange(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &str,
        ttl_seconds: u64,
    ) -> Result<bool> {
        // UPSERT ignores WHERE when creating a record. Only insert-if-absent
        // can use it. UPDATE must never resurrect a missing predecessor.
        let sql = match expected {
            Some(_) => "UPDATE type::record($table, $key) SET doc = $doc, expires_at = time::now() + duration::from_secs($ttl)
                        WHERE expires_at > time::now() AND doc == $expected RETURN VALUE true",
            None => "UPSERT type::record($table, $key) SET doc = $doc, expires_at = time::now() + duration::from_secs($ttl)
                     WHERE expires_at <= time::now() RETURN VALUE true",
        };
        let result = self
            .db
            .query(sql)
            .bind(("table", self.tables.live_objects.clone()))
            .bind(("key", key.to_owned()))
            .bind(("doc", value.to_owned()))
            .bind(("expected", expected.map(str::to_owned)))
            .bind(("ttl", ttl_seconds))
            .await
            .and_then(|mut response| response.take::<Vec<bool>>(0usize));
        match result {
            Ok(rows) => Ok(rows == [true]),
            Err(error)
                if matches!(error.query_details(), Some(QueryError::TransactionConflict))
                    || error.is_already_exists() =>
            {
                Ok(false)
            }
            Err(error) => Err(storage_error(error)),
        }
    }
}

impl SurrealHistoryStore {
    pub(super) async fn purge_expired_objects(&self, batch_size: usize) -> Result<()> {
        // Recheck expiry on delete so a concurrently renewed document survives.
        let sql = format!(
            "DELETE (SELECT VALUE id FROM {} WHERE expires_at <= time::now() LIMIT $limit)
             WHERE expires_at <= time::now() RETURN NONE",
            self.tables.live_objects
        );
        self.db
            .query(sql)
            .bind(("limit", batch_size.min(512) as i64))
            .await
            .and_then(|response| response.check())
            .map_err(storage_error)?;
        Ok(())
    }
}
