use super::*;
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::time::Instant;
use tokio::time::{Duration, sleep, timeout};

#[test]
fn legacy_horizontal_payloads_default_to_empty_trace_context() {
    let request: RequestBody = sonic_rs::from_str(
        r#"{
            "request_id":"request-1",
            "node_id":"node-1",
            "app_id":"app-1",
            "request_type":"Heartbeat",
            "channel":null,
            "socket_id":null,
            "user_id":null,
            "user_info":null,
            "timestamp":1,
            "dead_node_id":null,
            "target_node_id":null
        }"#,
    )
    .expect("legacy horizontal request should deserialize");
    assert!(request.trace_context.is_empty());

    let broadcast: BroadcastMessage = sonic_rs::from_str(
        r#"{
            "node_id":"node-1",
            "app_id":"app-1",
            "channel":"channel-1",
            "message":"{}",
            "except_socket_id":null
        }"#,
    )
    .expect("legacy horizontal broadcast should deserialize");
    assert!(broadcast.trace_context.is_empty());

    let encoded = sonic_rs::to_string(&broadcast).expect("broadcast should serialize");
    assert!(!encoded.contains("trace_context"));
}

#[tokio::test]
async fn request_cleanup_operates_on_live_pending_requests() {
    let adapter = HorizontalAdapter::new();
    adapter.requests_timeout.store(1, Ordering::Relaxed);
    adapter.start_request_cleanup();
    adapter.pending_requests.insert(
        "expired".to_string(),
        PendingRequest {
            start_time: Instant::now() - Duration::from_secs(1),
            app_id: "app".to_string(),
            responses: Vec::new(),
            notify: Arc::new(Notify::new()),
            expected_peers: Vec::new(),
            expected_remaining: 1,
            expected_total: 1,
        },
    );

    timeout(Duration::from_secs(2), async {
        loop {
            if !adapter.pending_requests.contains_key("expired") {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("cleanup should remove expired live requests");
}

#[tokio::test]
async fn send_request_wakes_on_notify_without_polling_delay() {
    let adapter = Arc::new(HorizontalAdapter::new());
    adapter.pending_requests.insert(
        "req-1".to_string(),
        PendingRequest {
            start_time: Instant::now(),
            app_id: "app".to_string(),
            responses: Vec::new(),
            notify: Arc::new(Notify::new()),
            expected_peers: Vec::new(),
            expected_remaining: 1,
            expected_total: 1,
        },
    );

    let wait_adapter = Arc::clone(&adapter);
    let waiter = tokio::spawn(async move {
        wait_adapter
            .wait_for_request_responses(
                "req-1",
                &RequestType::ChannelSockets,
                Instant::now(),
                Duration::from_millis(40),
                1,
            )
            .await
    });

    sleep(Duration::from_millis(10)).await;
    adapter
        .process_response(ResponseBody {
            request_id: "req-1".to_string(),
            node_id: "node-2".to_string(),
            app_id: "app".to_string(),
            members: AHashMap::new(),
            channels_with_sockets_count: AHashMap::new(),
            socket_ids: vec!["socket-1".to_string()],
            sockets_count: 1,
            exists: true,
            channels: HashSet::new(),
            members_count: 0,
            responses_received: 0,
            expected_responses: 0,
            complete: true,
        })
        .await
        .unwrap();

    let result = timeout(Duration::from_millis(20), waiter)
        .await
        .expect("notify should wake waiter before timeout");
    let outcome = result.unwrap();
    assert_eq!(outcome.responses.len(), 1);
    assert!(
        !outcome.timed_out,
        "waiter should complete via notify, not timeout"
    );
}

#[tokio::test]
async fn swept_pending_request_wakes_and_fails_closed() {
    let adapter = Arc::new(HorizontalAdapter::new());
    adapter.pending_requests.insert(
        "swept-1".to_string(),
        PendingRequest {
            start_time: Instant::now(),
            app_id: "app".to_string(),
            responses: Vec::new(),
            notify: Arc::new(Notify::new()),
            expected_peers: vec!["node-2".to_string()],
            expected_remaining: 1,
            expected_total: 1,
        },
    );

    let wait_adapter = Arc::clone(&adapter);
    let waiter = tokio::spawn(async move {
        wait_adapter
            .wait_for_request_responses(
                "swept-1",
                &RequestType::ChannelSockets,
                Instant::now(),
                Duration::from_secs(2),
                1,
            )
            .await
    });

    sleep(Duration::from_millis(10)).await;
    if let Some((_, req)) = adapter.pending_requests.remove("swept-1") {
        req.notify.notify_waiters();
    }

    let outcome = timeout(Duration::from_millis(200), waiter)
        .await
        .expect("sweep notify should wake waiter before timeout")
        .unwrap();
    assert!(outcome.timed_out, "swept request must fail closed");
    assert_eq!(outcome.expected_total, 1);
    assert_eq!(outcome.expected_remaining, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn old_departure_cannot_remove_recovered_peer_from_newer_request() {
    let adapter = Arc::new(HorizontalAdapter::new());
    adapter
        .add_discovered_node_for_test("node-2".to_string())
        .await;
    assert_eq!(
        adapter
            .register_pending_request_from_heartbeats("req-old".to_string(), "app", Instant::now())
            .await,
        Some(1)
    );

    // Hold the shard read lock on `req-old` so `remove_dead_node` pauses inside
    // `settle_pending_requests` after removing `node-2` from `node_heartbeats`.
    let shard_guard = adapter
        .pending_requests
        .get("req-old")
        .expect("req-old must be registered");

    let depart_adapter = Arc::clone(&adapter);
    let depart_task = tokio::spawn(async move {
        depart_adapter.remove_dead_node("node-2").await;
    });

    // Wait until `remove_dead_node` holds the `node_heartbeats` write lock.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while adapter.node_heartbeats.try_write().is_ok() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "remove_dead_node must hold node_heartbeats write lock during settlement"
        );
        sleep(Duration::from_millis(1)).await;
    }

    // While the old departure is still settling, `node-2` heartbeats again and a
    // newer request registers. Because the write lock is held across settlement,
    // the heartbeat and newer registration must serialize strictly after it.
    let recover_adapter = Arc::clone(&adapter);
    let recover_task = tokio::spawn(async move {
        recover_adapter
            .process_request(RequestBody {
                request_id: generate_request_id(),
                node_id: "node-2".to_string(),
                app_id: "cluster".to_string(),
                request_type: RequestType::Heartbeat,
                channel: None,
                socket_id: None,
                user_id: None,
                user_info: None,
                timestamp: Some(current_timestamp()),
                dead_node_id: None,
                target_node_id: None,
                reply_to: None,
                trace_context: Default::default(),
                channels: None,
            })
            .await
            .expect("heartbeat must succeed");
        recover_adapter
            .register_pending_request_from_heartbeats("req-new".to_string(), "app", Instant::now())
            .await
    });

    sleep(Duration::from_millis(10)).await;
    assert!(
        !recover_task.is_finished(),
        "re-heartbeat must wait until old departure finishes settling"
    );

    drop(shard_guard);

    depart_task.await.unwrap();
    assert_eq!(recover_task.await.unwrap(), Some(1));

    let old_req = adapter
        .pending_requests
        .get("req-old")
        .expect("req-old still present until waiter removes it");
    assert_eq!(old_req.expected_remaining, 0);
    assert!(old_req.expected_peers.is_empty());

    let new_req = adapter
        .pending_requests
        .get("req-new")
        .expect("req-new must remain registered");
    assert_eq!(new_req.expected_remaining, 1);
    assert_eq!(new_req.expected_peers, vec!["node-2".to_string()]);
}

#[test]
fn test_is_fire_and_forget_true_for_all_eight() {
    assert!(RequestType::PresenceMemberJoined.is_fire_and_forget());
    assert!(RequestType::PresenceMemberLeft.is_fire_and_forget());
    assert!(RequestType::PresenceMemberUpdated.is_fire_and_forget());
    assert!(RequestType::Heartbeat.is_fire_and_forget());
    assert!(RequestType::NodeDead.is_fire_and_forget());
    assert!(RequestType::PresenceStateSync.is_fire_and_forget());
    assert!(RequestType::ChannelCountUpdate.is_fire_and_forget());
    assert!(RequestType::ChannelCountSync.is_fire_and_forget());
}

#[test]
fn test_is_fire_and_forget_false_for_all_query_types() {
    assert!(!RequestType::ChannelMembers.is_fire_and_forget());
    assert!(!RequestType::ChannelSockets.is_fire_and_forget());
    assert!(!RequestType::ChannelSocketsCount.is_fire_and_forget());
    assert!(!RequestType::SocketExistsInChannel.is_fire_and_forget());
    assert!(!RequestType::TerminateUserConnections.is_fire_and_forget());
    assert!(!RequestType::ChannelsWithSocketsCount.is_fire_and_forget());
    assert!(!RequestType::Sockets.is_fire_and_forget());
    assert!(!RequestType::Channels.is_fire_and_forget());
    assert!(!RequestType::SocketsCount.is_fire_and_forget());
    assert!(!RequestType::ChannelMembersCount.is_fire_and_forget());
    assert!(!RequestType::CountUserConnectionsInChannel.is_fire_and_forget());
    assert!(!RequestType::BatchChannelSocketsCount.is_fire_and_forget());
}
