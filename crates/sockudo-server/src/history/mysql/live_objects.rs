use super::MySqlHistoryStore;
use crate::history::live_object_sql::{storage_error, table_name};
use sockudo_core::{error::Result, live_object_store::LiveObjectStore};
use sqlx::AssertSqlSafe;

pub(super) struct ObjectQueries {
    pub(super) table: String,
    read: String,
    insert: String,
    replace: String,
    reclaim: String,
    purge: String,
}

impl ObjectQueries {
    pub(super) fn new(prefix: &str) -> Self {
        let table = table_name(prefix);
        let update = format!(
            "UPDATE {table} SET document = ?, expires_at = TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)) \
             WHERE channel_key = ?"
        );
        Self {
            read: format!(
                "SELECT document FROM {table} WHERE channel_key = ? AND expires_at > UTC_TIMESTAMP(6)"
            ),
            insert: format!(
                "INSERT INTO {table} (document, expires_at, channel_key) \
                 VALUES (?, TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)), ?)"
            ),
            // Compare bytes, including trailing whitespace, regardless of server collation.
            replace: format!(
                "{update} AND expires_at > UTC_TIMESTAMP(6) AND CAST(document AS BINARY) = CAST(? AS BINARY)"
            ),
            reclaim: format!("{update} AND expires_at <= UTC_TIMESTAMP(6)"),
            purge: format!(
                "DELETE FROM {table} WHERE expires_at <= UTC_TIMESTAMP(6) ORDER BY expires_at LIMIT ?"
            ),
            table,
        }
    }
}

impl MySqlHistoryStore {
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
impl LiveObjectStore for MySqlHistoryStore {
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
            .bind(value)
            .bind(ttl_seconds)
            .bind(key);
        if let Some(expected) = expected {
            query = query.bind(expected);
        }
        // A no-op ON DUPLICATE KEY UPDATE can report a matched row. Only a
        // successful insert or a conditional replacement wins the race.
        let result = match query.execute(&self.pool).await {
            Err(sqlx::Error::Database(error))
                if expected.is_none() && error.is_unique_violation() =>
            {
                sqlx::query(AssertSqlSafe(self.objects.reclaim.as_str()))
                    .bind(value)
                    .bind(ttl_seconds)
                    .bind(key)
                    .execute(&self.pool)
                    .await
                    .map_err(storage_error)?
            }
            result => result.map_err(storage_error)?,
        };
        Ok(result.rows_affected() == 1)
    }
}
