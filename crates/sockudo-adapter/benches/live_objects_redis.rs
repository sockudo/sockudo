//! Opt in with an isolated, disposable Redis-compatible instance.
use criterion::{Criterion, criterion_group, criterion_main};
use serde_json::json;
use sockudo_cache::RedisCacheManager;
use sockudo_live_objects::LiveObjects;
use std::sync::Arc;

fn redis(c: &mut Criterion) {
    let Ok(url) = std::env::var("SOCKUDO_BENCH_REDIS_URL") else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let prefix = format!("bench:{}:", uuid::Uuid::new_v4().simple());
    let cache = runtime
        .block_on(RedisCacheManager::with_url(&url, Some(&prefix)))
        .expect("benchmark cache unavailable");
    let store = LiveObjects::shared(Arc::new(cache));
    let publish = |op| {
        runtime
            .block_on(store.publish_current("bench", "game", op, None, None))
            .unwrap()
    };
    publish(json!({"path":"score","counterCreate":{}}));
    let inc = json!({"path":"score","counterInc":{"number":1}});
    // Fill the persisted operation tail before measuring steady-state updates.
    for _ in 0..32 {
        publish(inc.clone());
    }
    c.bench_function("redis_increment", |b| b.iter(|| publish(inc.clone())));
    c.bench_function("redis_read", |b| {
        b.iter(|| {
            runtime
                .block_on(store.read_current("bench", "game", None, Some("score"), true))
                .unwrap()
        })
    });
}
criterion_group!(benches, redis);
criterion_main!(benches);
