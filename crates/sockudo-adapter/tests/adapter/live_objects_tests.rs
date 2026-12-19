use super::horizontal_adapter_helpers::{MockConfig, MockTransport};
use serde_json::json;
use sockudo_adapter::ConnectionManager;
use sockudo_adapter::handler::ConnectionHandler;
use sockudo_adapter::horizontal_adapter::{RequestBody, RequestType};
use sockudo_adapter::horizontal_adapter_base::HorizontalAdapterBase;
use sockudo_app::memory_app_manager::MemoryAppManager;
use sockudo_cache::MemoryCacheManager;
use sockudo_core::error::Error;
use sockudo_core::options::{AdapterDriver, CacheDriver, ServerOptions, ServerRole};
use std::sync::Arc;
use tokio::time::{Duration, timeout};

type Adapter = HorizontalAdapterBase<MockTransport>;

async fn node(
    cache: Arc<MemoryCacheManager>,
    role: ServerRole,
) -> (ConnectionHandler, Arc<Adapter>) {
    let mut adapter = Adapter::new(MockConfig {
        node_states: Vec::new(),
        simulate_failures: true,
        ..Default::default()
    })
    .await
    .unwrap();
    adapter.cluster_health_enabled = false;
    adapter.set_api_only(role.is_api());
    adapter.init().await;
    let adapter = Arc::new(adapter);
    // Both handlers use one in-memory atomic cache in place of a Redis server.
    let mut options = ServerOptions {
        server_role: role,
        ..Default::default()
    };
    options.cache.driver = CacheDriver::Redis;
    options.adapter.driver = AdapterDriver::Redis;
    let handler = ConnectionHandler::builder(
        Arc::new(MemoryAppManager::new()),
        adapter.clone(),
        cache,
        options,
    )
    .build();
    assert!(handler.supports_live_objects());
    (handler, adapter)
}

async fn next_hint(adapter: &Adapter) -> RequestBody {
    timeout(Duration::from_secs(2), async {
        loop {
            if let Some(request) = adapter
                .transport
                .get_published_requests()
                .await
                .into_iter()
                .find(|request| request.request_type == RequestType::LiveObjectChanged)
            {
                return request;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("publisher should send an internal notification")
}

#[tokio::test(start_paused = true)]
async fn live_objects_api_only_wakes_native_and_ably_via_internal_requests() {
    let cache = Arc::new(MemoryCacheManager::new("test".into(), Default::default()));
    let (writer, source) = node(cache.clone(), ServerRole::Api).await;
    let (reader, peer) = node(cache, ServerRole::Default).await;
    let subscribe = |native| reader.live_objects.subscribe_current("app", "room", native);
    let (_, mut native) = subscribe(true).await.unwrap();
    let (_, mut ably) = subscribe(false).await.unwrap();
    let (_, mut incremental) = reader
        .live_objects
        .subscribe_incremental("app", "room")
        .await
        .unwrap();
    let operation = json!({"path":"score","counterCreate":{"count":5}});
    let receipt = writer
        .live_objects
        .publish_current("app", "room", operation, None, None)
        .await
        .unwrap();

    let request = next_hint(&source).await;
    let wire = sonic_rs::to_string(&request).unwrap();
    assert!(!wire.contains("score"));
    assert!(!wire.contains("counterCreate"));
    let request: RequestBody = sonic_rs::from_str(&wire).unwrap();
    assert_eq!(request.node_id, source.node_id);
    assert_eq!(request.app_id, "app");
    assert_eq!(request.channels, Some(vec!["room".to_owned()]));
    assert!(request.request_type.is_fire_and_forget());
    assert!(request.reply_to.is_none());
    assert!(source.horizontal.pending_requests.is_empty());
    assert!(source.transport.get_published_broadcasts().await.is_empty());

    let mut local = request.clone();
    local.node_id = peer.node_id.clone();
    assert!(matches!(
        peer.transport.deliver_request(local).await,
        Err(Error::OwnRequestIgnored)
    ));
    let mut other = request.clone();
    other.app_id = "another-app".into();
    let mut unrelated = request.clone();
    unrelated.channels = Some(vec!["another-room".into()]);
    let mut oversized = request.clone();
    oversized.channels = Some(vec!["room".into(); 1000]);
    for ignored in [other, unrelated, oversized] {
        assert!(matches!(
            peer.transport.deliver_request(ignored).await,
            Err(Error::NoResponseNeeded)
        ));
    }
    // Longer than standalone polling. Wired engines should still be asleep.
    assert!(
        timeout(Duration::from_millis(250), native.recv())
            .await
            .is_err()
    );
    assert!(ably.is_empty());
    assert!(matches!(
        peer.transport.deliver_request(request.clone()).await,
        Err(Error::NoResponseNeeded)
    ));
    let update = timeout(Duration::from_secs(2), native.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(update.native.as_ref().unwrap()["serial"], receipt["serial"]);
    let update = timeout(Duration::from_secs(2), incremental.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(update.native.as_ref().unwrap()["serial"], receipt["serial"]);
    let update = timeout(Duration::from_secs(2), ably.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(!update.reset);
    assert!(!update.state.as_array().unwrap().is_empty());

    assert!(matches!(
        peer.transport.deliver_request(request).await,
        Err(Error::NoResponseNeeded)
    ));
    assert!(
        timeout(Duration::from_millis(250), native.recv())
            .await
            .is_err()
    );
    assert!(ably.is_empty());
    assert!(incremental.is_empty());
    assert!(peer.transport.get_published_broadcasts().await.is_empty());
    assert!(
        peer.transport
            .get_published_requests()
            .await
            .iter()
            .all(|request| request.request_type != RequestType::LiveObjectChanged)
    );
}

#[tokio::test(start_paused = true)]
async fn live_objects_stalled_broker_cannot_block_writes_or_grow_an_unbounded_queue() {
    let cache = Arc::new(MemoryCacheManager::new("test".into(), Default::default()));
    let (writer, source) = node(cache, ServerRole::Api).await;
    let publish = async |app: &str, room: &str| {
        let operation = json!({"mapSet":{"key":"team","value":{"string":"Blue"}}});
        writer
            .live_objects
            .publish_current(app, room, operation, None, None)
            .await
            .unwrap();
    };
    // The first publish never resolves. Keep virtual time frozen while we
    // fill the queue with duplicate hints and exceed its 1024-entry bound.
    publish("hang_request", "room").await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let start = tokio::time::Instant::now();
    for i in 0..1024 {
        publish("app", &format!("room-{}", i / 2)).await;
    }
    publish("app", "overflow").await;
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert!(source.transport.get_published_requests().await.is_empty());
    // A timed-out bus send frees the worker to drain and coalesce the queue.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let sent = source.transport.get_published_requests().await;
    assert_eq!(sent.len(), 64);
    for packet in &sent {
        assert_eq!(packet.app_id, "app");
        let channels = packet.channels.as_ref().unwrap();
        assert_eq!(channels.len(), 8);
        assert!(channels.windows(2).all(|pair| pair[0] < pair[1]));
    }
    // Notification overflow never loses the durable write.
    let value = writer
        .live_objects
        .read_current("app", "overflow", None, None, true)
        .await
        .unwrap();
    assert_eq!(value["team"], "Blue");
    publish("app", "recovered").await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    let sent = source.transport.get_published_requests().await;
    assert_eq!(
        sent.last().unwrap().channels,
        Some(vec!["recovered".into()])
    );
}

#[tokio::test(start_paused = true)]
async fn live_objects_missed_notification_recovers_from_shared_storage() {
    let cache = Arc::new(MemoryCacheManager::new("test".into(), Default::default()));
    let (writer, source) = node(cache.clone(), ServerRole::Default).await;
    let (reader, _peer) = node(cache, ServerRole::Default).await;
    let (_, mut receiver) = reader
        .live_objects
        .subscribe_current("app", "room", false)
        .await
        .unwrap();
    let operation = json!({"path":"score","counterCreate":{"count":5}});
    writer
        .live_objects
        .publish_current("app", "room", operation, None, None)
        .await
        .unwrap();
    // Drop the packet. Polling should reconcile even without another commit.
    let _lost = next_hint(&source).await;
    assert!(
        timeout(Duration::from_secs(2), receiver.recv())
            .await
            .is_err()
    );
    let update = timeout(Duration::from_secs(31), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(!update.reset);
    assert!(!update.state.as_array().unwrap().is_empty());
}
