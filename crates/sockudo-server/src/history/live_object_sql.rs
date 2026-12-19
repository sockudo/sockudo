//! Shared SQL naming and error policy. Only the validated table identifier is
//! interpolated. The channel key and both documents are bound parameters.
use sockudo_core::{error::Error, idempotency::publish_fingerprint};

pub(super) fn table_name(prefix: &str) -> String {
    // Older deployments can have long or database-specific identifiers. Keep
    // them usable without interpolating arbitrary input into the new SQL. The
    // expiry index must also fit PostgreSQL's 63-byte identifier limit.
    if prefix.len() + "_live_objects_expiry".len() <= 63
        && prefix
            .as_bytes()
            .first()
            .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_')
        && prefix
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_')
    {
        return format!("{prefix}_live_objects");
    }
    let digest = publish_fingerprint(prefix.as_bytes());
    format!("live_objects_{}", &digest[..40])
}

pub(super) fn storage_error(error: sqlx::Error) -> Error {
    // Driver errors can contain the document or a connection string.
    let code = error.as_database_error().and_then(|db| db.code());
    tracing::warn!(
        sql_code = code.as_deref().unwrap_or(""),
        "live object sql operation failed"
    );
    Error::Internal("LiveObjects storage unavailable".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::create_history_store;
    use sockudo_core::options::{DatabaseConfig, HistoryBackend, HistoryConfig};

    #[test]
    fn live_objects_table_prefix_is_a_single_sql_identifier() {
        assert_eq!(table_name("test_123"), "test_123_live_objects");
        for legacy in [
            "",
            "hi;",
            "hello world",
            "a.b",
            "bad-prefix",
            &"x".repeat(44),
        ] {
            let table = table_name(legacy);
            assert_eq!(table, table_name(legacy));
            assert_ne!(table, table_name(&format!("{legacy}x")));
            assert!(table.len() + "_expiry".len() <= 63);
            assert!(
                table
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_')
            );
        }
    }

    async fn conformance(backend: HistoryBackend, driver: &str) {
        // Only create tables against explicitly provisioned test databases.
        if std::env::var("SOCKUDO_REQUIRE_LIVE_OBJECT_STORES").as_deref() != Ok("1") {
            eprintln!("Skipping {driver} without SOCKUDO_REQUIRE_LIVE_OBJECT_STORES=1");
            return;
        }
        let setting = |name| std::env::var(format!("DATABASE_{driver}_{name}"));
        let mut db = DatabaseConfig::default();
        let db_connection = match backend {
            HistoryBackend::Postgres => &mut db.postgres,
            HistoryBackend::Mysql => &mut db.mysql,
            _ => unreachable!(),
        };
        db_connection.host = setting("HOST").unwrap_or_else(|_| "127.0.0.1".into());
        db_connection.port = setting("PORT").unwrap().parse().unwrap();
        db_connection.username = setting("USERNAME").unwrap();
        db_connection.password = setting("PASSWORD").unwrap();
        db_connection.database = setting("DATABASE").unwrap();
        let mut config = HistoryConfig {
            enabled: true,
            backend,
            ..Default::default()
        };
        let prefix = format!("lo_{}", &uuid::Uuid::new_v4().simple().to_string()[..10]);
        config.postgres.table_prefix.clone_from(&prefix);
        config.mysql.table_prefix = prefix;
        let history = create_history_store(&config, &db, &Default::default(), None, None)
            .await
            .unwrap();
        let storage = history.clone().live_object_store().unwrap();
        crate::history::live_object_tests::conformance(storage.clone()).await;
        history.purge_before(i64::MAX, 10).await.unwrap();
        assert_eq!(
            storage.read(&"a".repeat(64)).await.unwrap().as_deref(),
            Some("renewed")
        );
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn live_objects_postgres_compare_exchange() {
        conformance(HistoryBackend::Postgres, "POSTGRES").await;
    }

    #[cfg(feature = "mysql")]
    #[tokio::test]
    async fn live_objects_mysql_compare_exchange() {
        conformance(HistoryBackend::Mysql, "MYSQL").await;
    }
}
