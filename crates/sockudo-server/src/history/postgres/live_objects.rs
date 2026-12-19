use super::PostgresHistoryStore;
use crate::history::live_object_sql::{storage_error, table_name};
use sockudo_core::{error::Result, live_object_store::LiveObjectStore};
use sqlx::AssertSqlSafe;

/// Construct SQL once per pool. Only the validated identifier is dynamic.
pub(super) struct ObjectQueries {
    pub(super) table: String,
    read: String,
    insert: String,
    replace: String,
    purge: String,
}

impl ObjectQueries {
    pub(super) fn new(prefix: &str) -> Self {
        let table = table_name(prefix);
        Self {
            read: format!(
                "SELECT document FROM {table} WHERE channel_key = $1 AND expires_at > NOW()"
            ),
            insert: format!(
                "INSERT INTO {table} (channel_key, document, expires_at) \
                 VALUES ($1, $2, NOW() + $3::bigint * INTERVAL '1 second') \
                 ON CONFLICT (channel_key) DO UPDATE SET document = EXCLUDED.document, \
                 expires_at = EXCLUDED.expires_at WHERE {table}.expires_at <= NOW()"
            ),
            replace: format!(
                "UPDATE {table} SET document = $2, expires_at = NOW() + $3::bigint * INTERVAL '1 second' \
                 WHERE channel_key = $1 AND expires_at > NOW() AND document = $4"
            ),
            purge: format!(
                "DELETE FROM {table} WHERE expires_at <= NOW() AND channel_key IN \
                 (SELECT channel_key FROM {table} WHERE expires_at <= NOW() \
                  ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED)"
            ),
            table,
        }
    }
}

impl PostgresHistoryStore {
    pub(super) async fn purge_expired_objects(&self, batch_size: usize) -> Result<()> {
        sqlx::query(AssertSqlSafe(self.objects.purge.as_str()))
            .bind(batch_size as i64)
            .execute(&self.pool)
            .await
            .map_err(storage_error)?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl LiveObjectStore for PostgresHistoryStore {
    async fn read(&self, key: &str) -> Result<Option<String>> {
        sqlx::query_scalar(AssertSqlSafe(self.objects.read.as_str()))
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(storage_error)
    }

    async fn compare_exchange(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &str,
        ttl_seconds: u64,
    ) -> Result<bool> {
        let sql = if expected.is_some() {
            &self.objects.replace
        } else {
            &self.objects.insert
        };
        let mut query = sqlx::query(AssertSqlSafe(sql.as_str()))
            .bind(key)
            .bind(value)
            .bind(ttl_seconds as i64);
        if let Some(expected) = expected {
            query = query.bind(expected);
        }
        Ok(query
            .execute(&self.pool)
            .await
            .map_err(storage_error)?
            .rows_affected()
            == 1)
    }
}
