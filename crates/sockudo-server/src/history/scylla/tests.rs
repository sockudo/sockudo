use super::*;
use sockudo_core::history_conformance::HistoryStoreConformance;

use scylla::errors::TranslationError;
use scylla::policies::address_translator::{AddressTranslator, UntranslatedPeer};
use std::net::SocketAddr;

struct TestAddressTranslator {
    endpoint: SocketAddr,
}

#[async_trait::async_trait]
impl AddressTranslator for TestAddressTranslator {
    async fn translate_address(
        &self,
        _untranslated_peer: &UntranslatedPeer,
    ) -> std::result::Result<SocketAddr, TranslationError> {
        Ok(self.endpoint)
    }
}

fn fixture_builder() -> SessionBuilder {
    let endpoint = "127.0.0.1:19042".parse().unwrap();
    SessionBuilder::new()
        .known_node("127.0.0.1:19042")
        // Translate Docker's private address back to its published port.
        .address_translator(Arc::new(TestAddressTranslator { endpoint }))
        .disallow_shard_aware_port(true)
}

pub(super) async fn fixture_session() -> Arc<Session> {
    Arc::new(fixture_builder().build().await.unwrap())
}

async fn is_scylla_available() -> bool {
    let session = fixture_builder().build().await;
    let Ok(session) = session else {
        return false;
    };
    session
        .query_unpaged("SELECT cluster_name FROM system.local", ())
        .await
        .is_ok()
}

async fn build_store() -> Arc<dyn HistoryStore + Send + Sync> {
    let db = ScyllaDbSettings {
        nodes: vec!["127.0.0.1:19042".to_string()],
        keyspace: format!("history_{}", uuid::Uuid::new_v4().simple()),
        username: None,
        password: None,
        table_name: "applications".to_string(),
        replication_class: "SimpleStrategy".to_string(),
        replication_factor: 1,
    };
    let config = HistoryConfig {
        enabled: true,
        backend: sockudo_core::options::HistoryBackend::ScyllaDb,
        scylladb: sockudo_core::options::ScyllaDbHistoryConfig {
            table_prefix: "history".to_string(),
            ..sockudo_core::options::ScyllaDbHistoryConfig::default()
        },
        ..HistoryConfig::default()
    };
    Arc::new(
        ScyllaHistoryStore::with_session(fixture_session().await, &db, config, None, None)
            .await
            .unwrap(),
    )
}

#[tokio::test]
async fn scylla_history_store_conformance_serial_and_stream_continuity() {
    if !is_scylla_available().await {
        eprintln!("Skipping test: ScyllaDB not available");
        return;
    }
    let store = build_store().await;
    HistoryStoreConformance::assert_serial_monotonicity(store.clone())
        .await
        .unwrap();
    HistoryStoreConformance::assert_stream_id_continuity(store)
        .await
        .unwrap();
}

#[tokio::test]
async fn scylla_history_store_conformance_pagination_and_reset_semantics() {
    if !is_scylla_available().await {
        eprintln!("Skipping test: ScyllaDB not available");
        return;
    }
    let store = build_store().await;
    HistoryStoreConformance::assert_cursor_pagination(store.clone())
        .await
        .unwrap();
    HistoryStoreConformance::assert_purge_and_reset_semantics(store)
        .await
        .unwrap();
}

#[cfg(feature = "live-objects")]
#[tokio::test]
async fn scylla_live_objects_compare_exchange_and_expiry() {
    if !is_scylla_available().await {
        assert!(
            std::env::var_os("SOCKUDO_REQUIRE_LIVE_OBJECT_STORES").is_none(),
            "Required ScyllaDB test server unavailable"
        );
        eprintln!("Skipping test: ScyllaDB not available");
        return;
    }
    let store = build_store().await.live_object_store().unwrap();
    // A CQL TTL of zero would otherwise leave the cell in place indefinitely.
    let key = "c".repeat(64);
    assert!(
        store
            .compare_exchange(&key, None, "fresh", 60)
            .await
            .unwrap()
    );
    assert!(
        store
            .compare_exchange(&key, Some("fresh"), "expired", 0)
            .await
            .unwrap()
    );
    assert_eq!(store.read(&key).await.unwrap(), None);
    crate::history::live_object_tests::conformance(store).await;
}
