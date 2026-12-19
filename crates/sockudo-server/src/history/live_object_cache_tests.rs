use super::live_object_tests::conformance;
use sockudo_core::live_object_store::CacheObjectStore;
use std::sync::Arc;

#[cfg(feature = "redis")]
#[tokio::test]
async fn redis_live_objects_compare_exchange_and_expiry() {
    use sockudo_cache::RedisCacheManager;
    if std::env::var("SOCKUDO_REQUIRE_LIVE_OBJECT_STORES").as_deref() != Ok("1") {
        return;
    }
    let host = std::env::var("DATABASE_REDIS_HOST").unwrap();
    let port = std::env::var("DATABASE_REDIS_PORT").unwrap();
    let prefix = uuid::Uuid::new_v4().simple().to_string();
    let cache = RedisCacheManager::with_url(&format!("redis://{host}:{port}/"), Some(&prefix))
        .await
        .unwrap();
    conformance(Arc::new(CacheObjectStore(Arc::new(cache)))).await;
}

#[cfg(feature = "redis-cluster")]
#[tokio::test]
async fn redis_cluster_live_objects_compare_exchange_and_expiry() {
    use sockudo_cache::RedisClusterCacheManager;
    if std::env::var("SOCKUDO_REQUIRE_LIVE_OBJECT_STORES").as_deref() != Ok("1") {
        return;
    }
    let nodes = std::env::var("REDIS_CLUSTER_NODES")
        .unwrap()
        .split(',')
        .map(|node| format!("redis://{node}/"))
        .collect();
    let prefix = uuid::Uuid::new_v4().simple().to_string();
    let cache = RedisClusterCacheManager::with_nodes(nodes, Some(&prefix))
        .await
        .unwrap();
    conformance(Arc::new(CacheObjectStore(Arc::new(cache)))).await;
}
