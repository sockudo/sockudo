use super::ScyllaHistoryStore;
use scylla::deserialize::row::ColumnIterator;
use scylla::statement::{Consistency, SerialConsistency, prepared::PreparedStatement};
use sockudo_core::error::{Error, Result};
use sockudo_core::live_object_store::LiveObjectStore;

pub(super) struct Statements {
    read: PreparedStatement,
    replace: PreparedStatement,
}

// Driver errors may contain CQL or serialized values.
fn failure(operation: &'static str) -> Error {
    tracing::error!(operation, "scylladb live object storage operation failed");
    Error::Internal(format!("ScyllaDB LiveObjects {operation} failed"))
}

impl ScyllaHistoryStore {
    async fn object_statements(&self) -> Result<&Statements> {
        self.live_objects
            .get_or_try_init(|| self.prepare_live_objects())
            .await
    }

    async fn prepare_live_objects(&self) -> Result<Statements> {
        // The history constructor validates both identifiers before provisioning.
        let table = format!(
            "{}.{}_live_objects",
            self.tables.keyspace, self.config.scylladb.table_prefix
        );
        let schema = format!(
            "CREATE TABLE IF NOT EXISTS {table} (object_key text PRIMARY KEY, document text)"
        );
        self.session
            .query_unpaged(schema, ())
            .await
            .map_err(|_| failure("create table"))?;

        let mut read = self
            .session
            .prepare(format!("SELECT document FROM {table} WHERE object_key = ?"))
            .await
            .map_err(|_| failure("prepare read"))?;
        read.set_consistency(Consistency::Serial);

        // A null predecessor matches a missing cell. UPDATE creates no row
        // marker, so a shorter replacement TTL expires the entire record.
        let mut replace = self
            .session
            .prepare(format!(
                "UPDATE {table} USING TTL ? SET document = ? WHERE object_key = ? IF document = ?"
            ))
            .await
            .map_err(|_| failure("prepare compare exchange"))?;
        replace.set_consistency(Consistency::Quorum);
        replace.set_serial_consistency(Some(SerialConsistency::Serial));
        Ok(Statements { read, replace })
    }
}

#[async_trait::async_trait]
impl LiveObjectStore for ScyllaHistoryStore {
    async fn read(&self, key: &str) -> Result<Option<String>> {
        let statements = self.object_statements().await?;
        let rows = self
            .session
            .execute_unpaged(&statements.read, (key,))
            .await
            .map_err(|_| failure("read"))?
            .into_rows_result()
            .map_err(|_| failure("decode read"))?;
        Ok(rows
            .maybe_first_row::<(String,)>()
            .map_err(|_| failure("decode document"))?
            .map(|(document,)| document))
    }

    async fn compare_exchange(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &str,
        ttl_seconds: u64,
    ) -> Result<bool> {
        let ttl = i32::try_from(ttl_seconds)
            .map_err(|_| Error::Configuration("Invalid ScyllaDB LiveObjects TTL".into()))?;
        // TTL 0 disables CQL expiry. Bind a null value to expire immediately.
        let value = (ttl > 0).then_some(value);
        let statements = self.object_statements().await?;
        let rows = self
            .session
            .execute_unpaged(&statements.replace, (ttl, value, key, expected))
            .await
            .map_err(|_| failure("compare exchange"))?
            .into_rows_result()
            .map_err(|_| failure("decode compare exchange"))?;
        // Only decode [applied]. On contention the response may also
        // include the old document, which the caller does not need here.
        let mut columns = rows
            .single_row::<ColumnIterator>()
            .map_err(|_| failure("decode conditional result"))?;
        match columns
            .next()
            .transpose()
            .map_err(|_| failure("decode applied flag"))?
            .and_then(|column| column.slice)
            .map(|slice| slice.as_slice())
        {
            Some([1]) => Ok(true),
            Some([0]) => Ok(false),
            _ => Err(failure("invalid applied flag")),
        }
    }
}
