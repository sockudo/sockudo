use super::horizontal_adapter_helpers::{MockConfig, MockNodeState, MockTransport};
use crate::mocks::connection_handler_mock::MockMetricsInterface;
use sockudo_adapter::ConnectionManager;
use sockudo_adapter::horizontal_adapter::RequestType;
use sockudo_adapter::horizontal_adapter_base::HorizontalAdapterBase;
use sockudo_adapter::horizontal_transport::{HorizontalTransport, TransportConfig};
use sockudo_core::error::Result;
use sockudo_core::namespace::Namespace;
use sockudo_core::websocket::{SocketId, WebSocket, WebSocketRef};
use sockudo_protocol::messages::{MessageData, PusherMessage};
use sockudo_ws::axum_integration;
use sockudo_ws::client::WebSocketClient;
use sockudo_ws::{Config as WsConfig, Http1, WebSocketStream};
use sonic_rs::prelude::*;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};

async fn create_test_writer() -> axum_integration::WebSocketWriter {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _ = sockudo_ws::handshake::server_handshake(&mut stream)
            .await
            .unwrap();
        let ws = axum_integration::WebSocket::from_tcp(stream, WsConfig::default());
        let (mut reader, writer) = ws.split();
        tokio::spawn(async move {
            while let Some(result) = reader.next().await {
                if result.is_err() {
                    break;
                }
            }
        });
        writer
    });

    let client_stream = TcpStream::connect(addr).await.unwrap();
    let client = WebSocketClient::<Http1>::new(WsConfig::default());
    let (_client_ws, _): (WebSocketStream<sockudo_ws::Stream<Http1>>, _) = client
        .connect(client_stream, &addr.to_string(), "/", None)
        .await
        .unwrap();

    server.await.unwrap()
}

#[tokio::test]
async fn test_horizontal_adapter_base_new() -> Result<()> {
    let config = MockConfig::default();
    let adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;

    // Should be able to create successfully
    assert_eq!(adapter.config.prefix(), "test");
    assert_eq!(adapter.config.request_timeout_ms(), 1000);

    Ok(())
}

#[tokio::test]
async fn test_horizontal_adapter_base_new_failure() -> Result<()> {
    let config = MockConfig {
        prefix: "fail_new".to_string(),
        simulate_failures: true,
        ..Default::default()
    };

    let result = HorizontalAdapterBase::<MockTransport>::new(config).await;
    assert!(result.is_err());

    Ok(())
}

#[tokio::test]
async fn test_realistic_socket_aggregation() -> Result<()> {
    // Use default config with realistic overlapping data:
    // node-1: ["socket-1", "socket-2", "socket-shared"]
    // node-2: ["socket-3", "socket-4", "socket-shared"]
    let config = MockConfig::default();
    let adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;
    adapter.start_listeners().await?;

    // Simulate discovered nodes for multi-node behavior
    let adapter = adapter
        .with_discovered_nodes(vec!["node-1", "node-2"])
        .await?;

    let response = adapter
        .send_request("test-app", RequestType::Sockets, None, None, None)
        .await?;

    // Should aggregate all unique sockets from both nodes
    assert_eq!(response.app_id, "test-app");
    assert!(!response.request_id.is_empty());

    // Expect summed count from both nodes: 3 + 3 = 6 total sockets
    assert_eq!(response.sockets_count, 6);

    // Verify specific socket aggregation (deduplicated)
    let expected_sockets: HashSet<String> = [
        "socket-1",
        "socket-2",
        "socket-3",
        "socket-4",
        "socket-shared",
    ]
    .iter()
    .map(|s| SocketId::from_string(s).unwrap().to_string())
    .collect();
    let actual_sockets: HashSet<String> = response.socket_ids.into_iter().collect();
    assert_eq!(actual_sockets, expected_sockets);

    Ok(())
}

#[tokio::test]
async fn test_conflicting_data_handling() -> Result<()> {
    // Test how adapter handles conflicting presence data across nodes
    let config = MockTransport::conflicting_data();
    let adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;
    adapter.start_listeners().await?;

    // Simulate discovered nodes for multi-node behavior
    let adapter = adapter
        .with_discovered_nodes(vec!["node-1", "node-2"])
        .await?;

    let response = adapter
        .send_request(
            "test-app",
            RequestType::ChannelMembers,
            Some("presence-channel"),
            None,
            None,
        )
        .await?;

    assert_eq!(response.app_id, "test-app");

    // Should have merged member data from both nodes
    // The adapter should handle conflicting user info (last writer wins or merge)
    assert!(response.members.contains_key("user-1"));

    // Verify that some user data is present (either from node-1 or node-2)
    let user_info = &response.members["user-1"];
    assert!(user_info.user_info.as_ref().unwrap().get("name").is_some());
    assert!(
        user_info
            .user_info
            .as_ref()
            .unwrap()
            .get("status")
            .is_some()
    );

    Ok(())
}

#[tokio::test]
async fn test_channel_socket_overlap_aggregation() -> Result<()> {
    // Test channel membership with overlapping sockets
    let adapter = MockConfig::create_multi_node_adapter().await?;
    adapter.start_listeners().await?;

    let response = adapter
        .send_request(
            "test-app",
            RequestType::ChannelSockets,
            Some("channel-1"),
            None,
            None,
        )
        .await?;

    assert_eq!(response.app_id, "test-app");

    // channel-1 on node-1: ["socket-1", "socket-shared"]
    // channel-1 on node-2: ["socket-3", "socket-shared"]
    // Expected: ["socket-1", "socket-3", "socket-shared"] = 3 unique sockets
    assert_eq!(response.sockets_count, 3);

    let expected_sockets: HashSet<String> = ["socket-1", "socket-3", "socket-shared"]
        .iter()
        .map(|s| SocketId::from_string(s).unwrap().to_string())
        .collect();
    let actual_sockets: HashSet<String> = response.socket_ids.into_iter().collect();
    assert_eq!(actual_sockets, expected_sockets);

    Ok(())
}

#[tokio::test]
async fn test_send_request_timeout_with_partial_responses() -> Result<()> {
    let config = MockTransport::partial_failures(); // 500ms timeout, node-3 responds in 2000ms
    let adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;
    adapter.start_listeners().await?;

    // Simulate discovered nodes for multi-node behavior
    let adapter = adapter
        .with_discovered_nodes(vec!["node-1", "node-2", "node-3"])
        .await?;

    let start = std::time::Instant::now();

    let response = adapter
        .send_request(
            "test-app",
            RequestType::ChannelSockets,
            Some("test-channel"),
            None,
            None,
        )
        .await?;

    let duration = start.elapsed();

    // Should timeout around 500ms (allowing 200ms tolerance for processing)
    assert!(duration >= Duration::from_millis(400));
    assert!(duration <= Duration::from_millis(700));

    // Should aggregate responses from nodes that responded in time
    assert_eq!(response.app_id, "test-app");

    // Only node-1 should respond in time: ["socket-1"] from test-channel
    // node-2 won't respond, node-3 responds too late
    assert_eq!(response.sockets_count, 1);
    assert_eq!(
        response.socket_ids,
        vec![SocketId::from_string("socket-1").unwrap().to_string()]
    );

    Ok(())
}

#[tokio::test]
async fn test_completed_empty_resolve_counts_as_resolved_promise() -> Result<()> {
    // channel-1 has sockets but no presence members: both nodes respond, answer empty
    let config = MockConfig::default();
    let adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;
    adapter.start_listeners().await?;
    let adapter = adapter
        .with_discovered_nodes(vec!["node-1", "node-2"])
        .await?;

    let metrics = Arc::new(MockMetricsInterface::new());
    adapter.set_metrics(metrics.clone()).await?;

    let response = adapter
        .send_request(
            "test-app",
            RequestType::ChannelMembersCount,
            Some("channel-1"),
            None,
            None,
        )
        .await?;

    assert_eq!(response.members_count, 0);

    // Empty-but-complete counts as resolved, not uncomplete
    assert_eq!(metrics.horizontal_resolved_promises(), 1);
    assert_eq!(metrics.horizontal_uncomplete_promises(), 0);

    Ok(())
}

#[tokio::test]
async fn test_timed_out_resolve_counts_as_uncomplete_promise() -> Result<()> {
    // node-2 never responds, node-3 responds after the 500ms timeout: partial answer
    let config = MockTransport::partial_failures();
    let adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;
    adapter.start_listeners().await?;
    let adapter = adapter
        .with_discovered_nodes(vec!["node-1", "node-2", "node-3"])
        .await?;

    let metrics = Arc::new(MockMetricsInterface::new());
    adapter.set_metrics(metrics.clone()).await?;

    let response = adapter
        .send_request(
            "test-app",
            RequestType::ChannelSockets,
            Some("test-channel"),
            None,
            None,
        )
        .await?;

    assert_eq!(response.sockets_count, 1);

    // Timeout counts as uncomplete even though partial data arrived
    assert_eq!(metrics.horizontal_uncomplete_promises(), 1);
    assert_eq!(metrics.horizontal_resolved_promises(), 0);

    Ok(())
}

#[tokio::test]
async fn test_corrupt_response_handling() -> Result<()> {
    let config = MockTransport::corrupt_responses();
    let adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;
    adapter.start_listeners().await?;

    let response = adapter
        .send_request("test-app", RequestType::Sockets, None, None, None)
        .await?;

    assert_eq!(response.app_id, "test-app");

    // Should handle corrupt data gracefully
    // node-1 returns corrupted data, node-2 returns clean data
    // The adapter should either:
    // 1. Filter out corrupted responses, or
    // 2. Include them but handle safely

    // At minimum, should not crash and should return valid response structure
    assert!(response.sockets_count > 0 || response.socket_ids.is_empty());

    Ok(())
}

#[tokio::test]
async fn test_multi_node_socket_aggregation() -> Result<()> {
    // Test socket aggregation across multiple nodes with overlapping sockets
    let adapter = MockConfig::create_multi_node_adapter().await?;
    adapter.start_listeners().await?;

    let response = adapter
        .send_request("test-app", RequestType::Sockets, None, None, None)
        .await?;

    assert_eq!(response.app_id, "test-app");

    // Default config: Node1[socket-1,socket-2,socket-shared] + Node2[socket-3,socket-4,socket-shared]
    // RequestType::Sockets returns unique socket IDs but raw total count across nodes
    assert_eq!(
        response.sockets_count, 6,
        "Should count all sockets including duplicates across nodes"
    );
    assert_eq!(
        response.socket_ids.len(),
        5,
        "Should return deduplicated socket IDs"
    );

    // Verify all expected unique sockets are present
    let unique_sockets: HashSet<String> = response.socket_ids.into_iter().collect();
    assert_eq!(
        unique_sockets.len(),
        5,
        "Should have exactly 5 unique sockets"
    );

    let expected_sockets: HashSet<String> = [
        "socket-1",
        "socket-2",
        "socket-3",
        "socket-4",
        "socket-shared",
    ]
    .iter()
    .map(|s| SocketId::from_string(s).unwrap().to_string())
    .collect();
    assert_eq!(
        unique_sockets, expected_sockets,
        "Should contain all expected sockets"
    );

    Ok(())
}

#[tokio::test]
async fn test_concurrent_request_isolation() -> Result<()> {
    let adapter = Arc::new(MockConfig::create_multi_node_adapter().await?);
    adapter.start_listeners().await?;

    // Send multiple concurrent requests of different types
    let mut handles = Vec::new();

    for i in 0..5 {
        let adapter = adapter.clone();
        let handle = tokio::spawn(async move {
            adapter
                .send_request(
                    &format!("test-app-{}", i),
                    if i % 2 == 0 {
                        RequestType::Sockets
                    } else {
                        RequestType::ChannelSockets
                    },
                    if i % 2 == 1 { Some("channel-1") } else { None },
                    None,
                    None,
                )
                .await
        });
        handles.push(handle);
    }

    // Wait for all requests to complete
    let mut responses = Vec::new();
    for handle in handles {
        let response = handle.await.unwrap()?;
        responses.push(response);
    }

    // All should succeed with correct responses
    assert_eq!(responses.len(), 5);

    // Verify each response matches its request type
    for (i, response) in responses.iter().enumerate() {
        assert_eq!(response.app_id, format!("test-app-{}", i));

        if i % 2 == 0 {
            // Sockets request: should return summed count (6 total: 3+3)
            assert_eq!(response.sockets_count, 6);
        } else {
            // ChannelSockets request for channel-1: should return deduplicated count (3 unique: socket-1, socket-3, socket-shared)
            assert_eq!(response.sockets_count, 3);
        }
    }

    // Each should have unique request IDs
    let mut request_ids = HashSet::new();
    for response in &responses {
        assert!(request_ids.insert(response.request_id.clone()));
    }

    Ok(())
}

#[tokio::test]
async fn test_transport_health_failure_propagation() -> Result<()> {
    let config = MockConfig::default();
    let adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;

    // Should be healthy initially
    adapter.transport.check_health().await?;

    // Make transport unhealthy
    adapter.transport.set_health_status(false).await;

    let result = adapter.transport.check_health().await;
    assert!(result.is_err());

    let error_msg = format!("{}", result.unwrap_err());
    assert!(error_msg.contains("unhealthy"));

    Ok(())
}

#[tokio::test]
async fn test_dynamic_node_count_handling() -> Result<()> {
    let config = MockConfig::default();
    let adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;

    // Initial node count should include the local node plus the two simulated remote nodes.
    let initial_count = adapter.transport.get_node_count().await?;
    assert_eq!(initial_count, 3);

    // Simulate node joining
    adapter.transport.add_node().await;
    let new_count = adapter.transport.get_node_count().await?;
    assert_eq!(new_count, 4);

    // Simulate node leaving
    adapter.transport.remove_node().await;
    let final_count = adapter.transport.get_node_count().await?;
    assert_eq!(final_count, 3);

    Ok(())
}

#[tokio::test]
async fn test_user_socket_aggregation() -> Result<()> {
    // Test user-specific socket aggregation across nodes
    let adapter = MockConfig::create_multi_node_adapter().await?;
    adapter.start_listeners().await?;

    // Query for shared-user who has sockets on both nodes
    let response = adapter
        .send_request(
            "test-app",
            RequestType::CountUserConnectionsInChannel,
            Some("channel-1"),
            None,
            Some("shared-user"),
        )
        .await?;

    assert_eq!(response.app_id, "test-app");

    // shared-user has socket-shared on both nodes, which is in channel-1 on both
    // Count is summed: 1 from node-1 + 1 from node-2 = 2
    assert_eq!(response.sockets_count, 2);

    Ok(())
}

#[tokio::test]
async fn test_broadcast_message_verification() -> Result<()> {
    let adapter = MockConfig::create_multi_node_adapter().await?;
    adapter.init().await;
    adapter.start_listeners().await?;

    let message = PusherMessage {
        channel: Some("test-channel".to_string()),
        name: None,
        event: Some("test-event".to_string()),
        data: Some(MessageData::String("test message content".to_string())),
        user_id: None,
        tags: None,
        sequence: None,
        conflation_key: None,
        message_id: None,
        stream_id: None,
        serial: None,
        idempotency_key: None,
        extras: None,
        delta_sequence: None,
        delta_conflation_key: None,
    };

    // Send broadcast
    adapter
        .send(
            "test-channel",
            message.clone(),
            None,
            "test-app",
            Some(123.45),
        )
        .await?;

    // Verify broadcast was published correctly
    let published_broadcasts = adapter.transport.get_published_broadcasts().await;
    assert_eq!(published_broadcasts.len(), 1);

    let broadcast = &published_broadcasts[0];
    assert_eq!(broadcast.app_id, "test-app");
    assert_eq!(broadcast.channel, "test-channel");
    assert!(broadcast.message.contains("test message content"));
    assert_eq!(broadcast.timestamp_ms, Some(123.45));

    Ok(())
}

#[tokio::test]
async fn test_request_id_uniqueness_under_load() -> Result<()> {
    let adapter = Arc::new(MockConfig::create_multi_node_adapter().await?);
    adapter.start_listeners().await?;

    // Generate many concurrent requests to test ID uniqueness
    let mut handles = Vec::new();

    for _i in 0..50 {
        let adapter = adapter.clone();
        let handle = tokio::spawn(async move {
            adapter
                .send_request("load-test-app", RequestType::Sockets, None, None, None)
                .await
        });
        handles.push(handle);
    }

    let mut responses = Vec::new();
    for handle in handles {
        let response = handle.await.unwrap()?;
        responses.push(response);
    }

    // All requests should succeed
    assert_eq!(responses.len(), 50);

    // All request IDs should be unique
    let mut request_ids = HashSet::new();
    for response in &responses {
        assert!(
            request_ids.insert(response.request_id.clone()),
            "Duplicate request ID found: {}",
            response.request_id
        );
    }

    // All should have consistent socket count (6 total from both nodes: 3+3)
    for response in &responses {
        assert_eq!(response.sockets_count, 6);
    }

    Ok(())
}

#[tokio::test]
async fn test_socket_existence_validation() -> Result<()> {
    let config = MockConfig::default();
    let adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;
    adapter.start_listeners().await?;

    // Simulate discovered nodes for multi-node behavior
    let adapter = adapter
        .with_discovered_nodes(vec!["node-1", "node-2"])
        .await?;

    // Test existing socket
    let response = adapter
        .send_request(
            "test-app",
            RequestType::SocketExistsInChannel,
            Some("channel-1"),
            Some(&SocketId::from_string("socket-shared").unwrap().to_string()),
            None,
        )
        .await?;

    assert_eq!(response.app_id, "test-app");
    assert!(response.exists); // socket-shared is in channel-1 on both nodes

    // Test non-existing socket
    let response = adapter
        .send_request(
            "test-app",
            RequestType::SocketExistsInChannel,
            Some("channel-1"),
            Some(
                &SocketId::from_string("non-existent-socket")
                    .unwrap()
                    .to_string(),
            ),
            None,
        )
        .await?;

    assert_eq!(response.app_id, "test-app");
    assert!(!response.exists); // non-existent-socket is not in any channel

    Ok(())
}

#[tokio::test]
async fn test_presence_member_data_integrity() -> Result<()> {
    let adapter = MockConfig::create_multi_node_adapter().await?;
    adapter.start_listeners().await?;

    let response = adapter
        .send_request(
            "test-app",
            RequestType::ChannelMembers,
            Some("presence-channel"),
            None,
            None,
        )
        .await?;

    assert_eq!(response.app_id, "test-app");
    assert_eq!(response.members_count, 2); // user-1 and user-2

    // Verify specific member data
    assert!(response.members.contains_key("user-1"));
    assert!(response.members.contains_key("user-2"));

    let user1_info = &response.members["user-1"];
    assert_eq!(
        user1_info.user_info.as_ref().unwrap().get("name").unwrap(),
        "Alice"
    );

    let user2_info = &response.members["user-2"];
    assert_eq!(
        user2_info.user_info.as_ref().unwrap().get("name").unwrap(),
        "Bob"
    );

    Ok(())
}

// Connection Manager tests with realistic validation
#[tokio::test]
async fn test_connection_manager_distributed_socket_count() -> Result<()> {
    let adapter = MockConfig::create_multi_node_adapter().await?;
    adapter.start_listeners().await?;

    let count = adapter.get_sockets_count("test-app").await?;

    // Should sum socket counts from all nodes: 3 + 3 = 6
    assert_eq!(count, 6); // Total socket count across both nodes

    Ok(())
}

#[tokio::test]
async fn test_incomplete_distributed_socket_count_records_quota_fallback() -> Result<()> {
    let responsive_peer = MockNodeState::new("responsive-peer")
        .with_sockets(vec!["remote-socket-1", "remote-socket-2"])
        .with_response_delay(0);

    for (responsive_peer, expected_count) in [(None, 1), (Some(responsive_peer), 3)] {
        let config = MockConfig {
            // Keep background cleanup from expiring the request before aggregation.
            request_timeout_ms: u64::MAX,
            node_states: [MockNodeState::new("silent-peer").will_not_respond()]
                .into_iter()
                .chain(responsive_peer)
                .collect(),
            ..Default::default()
        };
        let mut adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;
        adapter.cluster_health_enabled = false; // Use the mock transport's peer count.
        let metrics = Arc::new(MockMetricsInterface::new());
        adapter.set_metrics(metrics.clone()).await?;
        adapter.start_listeners().await?;
        // Replies with zero delay arrive during publish; expire the wait immediately.
        adapter
            .horizontal
            .requests_timeout
            .store(0, Ordering::Relaxed);

        let socket_id = SocketId::from_string("local-socket-1").unwrap();
        let writer = create_test_writer().await;
        let namespace = Arc::new(Namespace::new("test-app".to_string()));
        namespace.sockets.insert(
            socket_id,
            WebSocketRef::new(WebSocket::new(socket_id, writer)),
        );
        adapter
            .local_adapter
            .namespaces
            .insert("test-app".to_string(), namespace);

        assert_eq!(adapter.get_sockets_count("test-app").await?, expected_count);
        assert_eq!(metrics.horizontal_uncomplete_promises(), 1);
        assert_eq!(metrics.ws_quota_lookup_fallbacks(), 1);
    }

    Ok(())
}

#[tokio::test]
async fn test_disabled_socket_counting_returns_local_count_without_remote_request() -> Result<()> {
    let mut adapter = MockConfig::create_multi_node_adapter().await?;
    adapter.set_socket_counting(false);
    adapter.start_listeners().await?;

    let socket_id = SocketId::from_string("local-socket-1").unwrap();
    let writer = create_test_writer().await;
    let ws_ref = WebSocketRef::new(WebSocket::new(socket_id, writer));

    let namespace = adapter
        .local_adapter
        .namespaces
        .entry("test-app".to_string())
        .or_insert_with(|| Arc::new(Namespace::new("test-app".to_string())))
        .clone();
    namespace.sockets.insert(socket_id, ws_ref);

    let count = adapter.get_sockets_count("test-app").await?;

    assert_eq!(
        count, 1,
        "disabled socket counting must still report local sockets for quota checks"
    );

    let requests = adapter.transport.get_published_requests().await;
    let socket_count_requests: Vec<_> = requests
        .iter()
        .filter(|r| r.request_type == RequestType::SocketsCount)
        .collect();
    assert!(
        socket_count_requests.is_empty(),
        "disabled socket counting should skip distributed SocketsCount requests"
    );

    Ok(())
}

#[tokio::test]
async fn test_connection_manager_channel_specific_operations() -> Result<()> {
    let adapter = MockConfig::create_multi_node_adapter().await?;
    adapter.start_listeners().await?;

    // Test channel socket count
    let count = adapter
        .get_channel_socket_count("test-app", "channel-1")
        .await;
    assert_eq!(count, 4); // channel-1: 2 from node-1 + 2 from node-2 = 4

    // Test channel members for presence channel
    let members = adapter
        .get_channel_members("test-app", "presence-channel")
        .await?;
    assert_eq!(members.len(), 2); // user-1 and user-2
    assert!(members.contains_key("user-1"));
    assert!(members.contains_key("user-2"));

    // Test channel sockets
    let sockets = adapter.get_channel_sockets("test-app", "channel-1").await?;
    let expected_sockets: HashSet<String> = ["socket-1", "socket-3", "socket-shared"]
        .iter()
        .map(|s| SocketId::from_string(s).unwrap().to_string())
        .collect();
    let actual_sockets: HashSet<String> = sockets.into_iter().map(|s| s.to_string()).collect();
    assert_eq!(actual_sockets, expected_sockets);

    Ok(())
}

#[tokio::test]
async fn test_connection_manager_user_operations() -> Result<()> {
    let adapter = MockConfig::create_multi_node_adapter().await?;
    adapter.start_listeners().await?;

    // Test user sockets aggregation via horizontal communication
    let response = adapter
        .send_request(
            "test-app",
            RequestType::Sockets,
            None,
            None,
            Some("shared-user"),
        )
        .await?;
    assert_eq!(response.sockets_count, 6); // Total sockets from both nodes (user_id is ignored for Sockets request)
    assert!(!response.socket_ids.is_empty(), "Should have socket data");

    // Test user connection count in channel
    let count = adapter
        .count_user_connections_in_channel("shared-user", "test-app", "channel-1", None)
        .await?;
    assert_eq!(count, 2); // shared-user has socket-shared in channel-1 on both nodes (summed)

    Ok(())
}

#[tokio::test]
async fn test_connection_manager_socket_existence() -> Result<()> {
    let adapter = MockConfig::create_multi_node_adapter().await?;
    adapter.start_listeners().await?;

    let socket_id = SocketId::from_string("socket-shared").unwrap();

    // Test socket exists in channel
    let exists = adapter
        .is_in_channel("test-app", "channel-1", &socket_id)
        .await?;
    assert!(exists);

    // Test socket doesn't exist in non-existent channel
    let exists = adapter
        .is_in_channel("test-app", "non-existent-channel", &socket_id)
        .await?;
    assert!(!exists);

    Ok(())
}

#[tokio::test]
async fn test_connection_manager_error_propagation() -> Result<()> {
    let config = MockConfig::default();
    let adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;
    adapter.init().await;

    let socket_id = SocketId::from_string("test-socket").unwrap();
    let message = PusherMessage {
        channel: None,
        name: None,
        event: Some("test-event".to_string()),
        data: Some(MessageData::String("test message".to_string())),
        user_id: None,
        tags: None,
        sequence: None,
        conflation_key: None,
        message_id: None,
        stream_id: None,
        serial: None,
        idempotency_key: None,
        extras: None,
        delta_sequence: None,
        delta_conflation_key: None,
    };

    // These operations should complete without error (may succeed or fail gracefully)
    let _result1 = adapter
        .add_to_channel("test-app", "test-channel", &socket_id)
        .await;
    let _result2 = adapter
        .remove_from_channel("test-app", "test-channel", &socket_id)
        .await;
    let _result3 = adapter.send_message("test-app", &socket_id, message).await;
    let _result4 = adapter
        .terminate_user_connections("test-app", "test-user")
        .await;

    // Should not panic or cause undefined behavior
    adapter.remove_channel("test-app", "test-channel").await;

    Ok(())
}

async fn wait_for_pending_request_id(adapter: &HorizontalAdapterBase<MockTransport>) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    loop {
        if let Some(entry) = adapter.horizontal.pending_requests.iter().next() {
            return entry.key().clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for pending request registration"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn test_node_dead_settles_pending_request_without_timeout() -> Result<()> {
    let config = MockConfig {
        request_timeout_ms: 2_000,
        node_states: vec![
            MockNodeState::new("node-1")
                .with_channel("test-channel", vec!["socket-1"])
                .with_response_delay(10),
            MockNodeState::new("node-2")
                .with_channel("test-channel", vec!["socket-2"])
                .will_not_respond(),
        ],
        ..Default::default()
    };
    let adapter = Arc::new(
        HorizontalAdapterBase::<MockTransport>::new(config)
            .await?
            .with_discovered_nodes(vec!["node-1", "node-2"])
            .await?,
    );
    let metrics = Arc::new(MockMetricsInterface::new());
    adapter.set_metrics(metrics.clone()).await?;
    adapter.start_listeners().await?;

    let start = std::time::Instant::now();
    let req_adapter = Arc::clone(&adapter);
    let req_task = tokio::spawn(async move {
        req_adapter
            .send_request(
                "test-app",
                RequestType::ChannelSockets,
                Some("test-channel"),
                None,
                None,
            )
            .await
    });

    let _req_id = wait_for_pending_request_id(&adapter).await;
    adapter.horizontal.remove_dead_node("node-2").await;

    let response = req_task.await.unwrap()?;
    assert!(
        start.elapsed() < Duration::from_millis(1_000),
        "request should settle on departure before timeout"
    );
    assert!(response.complete);
    assert_eq!(response.expected_responses, 2);
    assert_eq!(response.responses_received, 1);
    assert_eq!(response.sockets_count, 1);
    assert_eq!(metrics.horizontal_resolved_promises(), 1);
    assert_eq!(metrics.horizontal_uncomplete_promises(), 0);
    Ok(())
}

#[tokio::test]
async fn test_late_joining_peer_departure_does_not_complete_request() -> Result<()> {
    let config = MockConfig {
        request_timeout_ms: 2_000,
        node_states: vec![
            MockNodeState::new("node-1")
                .with_channel("test-channel", vec!["socket-1"])
                .with_response_delay(150),
        ],
        ..Default::default()
    };
    let adapter = Arc::new(
        HorizontalAdapterBase::<MockTransport>::new(config)
            .await?
            .with_discovered_nodes(vec!["node-1"])
            .await?,
    );
    adapter.start_listeners().await?;

    let req_adapter = Arc::clone(&adapter);
    let req_task = tokio::spawn(async move {
        req_adapter
            .send_request(
                "test-app",
                RequestType::ChannelSockets,
                Some("test-channel"),
                None,
                None,
            )
            .await
    });

    let _req_id = wait_for_pending_request_id(&adapter).await;
    adapter
        .horizontal
        .add_discovered_node_for_test("node-late".to_string())
        .await;
    adapter.horizontal.remove_dead_node("node-late").await;

    let response = req_task.await.unwrap()?;
    assert!(response.complete);
    assert_eq!(response.expected_responses, 1);
    assert_eq!(response.sockets_count, 1);
    assert_eq!(
        response.socket_ids,
        vec![SocketId::from_string("socket-1").unwrap().to_string()]
    );
    Ok(())
}

#[tokio::test]
async fn test_departed_peer_late_reply_does_not_satisfy_live_peer_slot() -> Result<()> {
    let config = MockConfig {
        request_timeout_ms: 2_000,
        node_states: vec![
            MockNodeState::new("node-1")
                .with_channel("test-channel", vec!["socket-1"])
                .with_response_delay(180),
            MockNodeState::new("node-2")
                .with_channel("test-channel", vec!["socket-2"])
                .will_not_respond(),
        ],
        ..Default::default()
    };
    let adapter = Arc::new(
        HorizontalAdapterBase::<MockTransport>::new(config)
            .await?
            .with_discovered_nodes(vec!["node-1", "node-2"])
            .await?,
    );
    adapter.start_listeners().await?;

    let req_adapter = Arc::clone(&adapter);
    let req_task = tokio::spawn(async move {
        req_adapter
            .send_request(
                "test-app",
                RequestType::ChannelSockets,
                Some("test-channel"),
                None,
                None,
            )
            .await
    });

    let req_id = wait_for_pending_request_id(&adapter).await;
    adapter.horizontal.remove_dead_node("node-2").await;

    // Late reply from departed node-2 arrives before live node-1 answers.
    adapter
        .horizontal
        .process_response(sockudo_adapter::horizontal_adapter::ResponseBody {
            request_id: req_id,
            node_id: "node-2".to_string(),
            app_id: "test-app".to_string(),
            members: ahash::AHashMap::new(),
            channels_with_sockets_count: ahash::AHashMap::new(),
            socket_ids: vec![SocketId::from_string("socket-2").unwrap().to_string()],
            sockets_count: 1,
            exists: false,
            channels: HashSet::new(),
            members_count: 0,
            responses_received: 0,
            expected_responses: 0,
            complete: true,
        })
        .await?;

    let response = req_task.await.unwrap()?;
    assert!(response.complete);
    let expected_live = SocketId::from_string("socket-1").unwrap().to_string();
    assert!(
        response.socket_ids.contains(&expected_live),
        "request must wait for live node-1 rather than completing on departed node-2's late reply"
    );
    Ok(())
}

#[tokio::test]
async fn test_node_dead_handler_settles_pending_request() -> Result<()> {
    let config = MockConfig {
        request_timeout_ms: 2_000,
        node_states: vec![
            MockNodeState::new("node-1")
                .with_channel("test-channel", vec!["socket-1"])
                .with_response_delay(10),
            MockNodeState::new("node-2")
                .with_channel("test-channel", vec!["socket-2"])
                .will_not_respond(),
        ],
        ..Default::default()
    };
    let adapter = Arc::new(
        HorizontalAdapterBase::<MockTransport>::new(config)
            .await?
            .with_discovered_nodes(vec!["node-1", "node-2"])
            .await?,
    );
    let metrics = Arc::new(MockMetricsInterface::new());
    adapter.set_metrics(metrics.clone()).await?;
    adapter.start_listeners().await?;

    let start = std::time::Instant::now();
    let req_adapter = Arc::clone(&adapter);
    let req_task = tokio::spawn(async move {
        req_adapter
            .send_request(
                "test-app",
                RequestType::ChannelSockets,
                Some("test-channel"),
                None,
                None,
            )
            .await
    });

    let _req_id = wait_for_pending_request_id(&adapter).await;
    let node_dead = sockudo_adapter::horizontal_adapter::RequestBody {
        request_id: sockudo_adapter::horizontal_adapter::generate_request_id(),
        node_id: "node-2".to_string(),
        app_id: "cluster".to_string(),
        request_type: RequestType::NodeDead,
        channel: None,
        socket_id: None,
        user_id: None,
        user_info: None,
        timestamp: Some(sockudo_adapter::horizontal_adapter::current_timestamp()),
        dead_node_id: Some("node-2".to_string()),
        target_node_id: None,
        reply_to: None,
        trace_context: Default::default(),
        channels: None,
    };
    let delivery = adapter.transport.deliver_request(node_dead).await;
    assert!(matches!(
        delivery,
        Err(sockudo_core::error::Error::NoResponseNeeded)
    ));

    let response = req_task.await.unwrap()?;
    assert!(
        start.elapsed() < Duration::from_millis(1_000),
        "NodeDead handler should settle pending request before timeout"
    );
    assert!(response.complete);
    assert_eq!(response.sockets_count, 1);
    assert_eq!(metrics.horizontal_resolved_promises(), 1);
    assert_eq!(metrics.horizontal_uncomplete_promises(), 0);
    Ok(())
}

#[tokio::test]
async fn test_swept_pending_request_is_incomplete_and_records_uncomplete_promise() -> Result<()> {
    let config = MockConfig {
        request_timeout_ms: 100,
        node_states: vec![
            MockNodeState::new("node-1")
                .with_channel("test-channel", vec!["socket-1"])
                .will_not_respond(),
        ],
        ..Default::default()
    };
    let adapter = Arc::new(
        HorizontalAdapterBase::<MockTransport>::new(config)
            .await?
            .with_discovered_nodes(vec!["node-1"])
            .await?,
    );
    let metrics = Arc::new(MockMetricsInterface::new());
    adapter.set_metrics(metrics.clone()).await?;
    adapter.start_listeners().await?;

    let req_adapter = Arc::clone(&adapter);
    let req_task = tokio::spawn(async move {
        req_adapter
            .send_request(
                "test-app",
                RequestType::ChannelSockets,
                Some("test-channel"),
                None,
                None,
            )
            .await
    });

    let req_id = wait_for_pending_request_id(&adapter).await;
    assert!(
        adapter
            .horizontal
            .pending_requests
            .remove(&req_id)
            .is_some()
    );

    let response = req_task.await.unwrap()?;
    assert!(!response.complete, "swept request must fail closed");
    assert_eq!(response.expected_responses, 1);
    assert_eq!(metrics.horizontal_uncomplete_promises(), 1);
    assert_eq!(metrics.horizontal_resolved_promises(), 0);
    Ok(())
}

#[tokio::test]
async fn test_count_based_path_completes_when_cluster_health_disabled() -> Result<()> {
    let config = MockConfig {
        request_timeout_ms: 1_000,
        node_states: vec![
            MockNodeState::new("node-1")
                .with_channel("test-channel", vec!["socket-1"])
                .with_response_delay(10),
            MockNodeState::new("node-2")
                .with_channel("test-channel", vec!["socket-2"])
                .with_response_delay(10),
        ],
        ..Default::default()
    };
    let mut adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;
    adapter
        .set_cluster_health(&sockudo_core::options::ClusterHealthConfig {
            enabled: false,
            ..Default::default()
        })
        .await?;
    let metrics = Arc::new(MockMetricsInterface::new());
    adapter.set_metrics(metrics.clone()).await?;
    adapter.start_listeners().await?;

    let response = adapter
        .send_request(
            "test-app",
            RequestType::ChannelSockets,
            Some("test-channel"),
            None,
            None,
        )
        .await?;

    assert!(response.complete);
    assert_eq!(response.expected_responses, 2);
    assert_eq!(response.responses_received, 2);
    assert_eq!(response.sockets_count, 2);
    assert_eq!(metrics.horizontal_resolved_promises(), 1);
    assert_eq!(metrics.horizontal_uncomplete_promises(), 0);
    Ok(())
}

#[tokio::test]
async fn test_slow_publish_preserves_full_response_wait_budget() -> Result<()> {
    // Publish takes 300ms (simulating transport retries), which exceeds the 200ms
    // SocketsCount query timeout. Peer replies 50ms after publish completes.
    let config = MockConfig {
        request_timeout_ms: 200,
        node_states: vec![
            MockNodeState::new("node-1")
                .with_sockets(vec!["socket-1"])
                .with_response_delay(50),
        ],
        ..Default::default()
    };
    let adapter = HorizontalAdapterBase::<MockTransport>::new(config)
        .await?
        .with_discovered_nodes(vec!["node-1"])
        .await?;
    adapter.transport.set_publish_request_delay_ms(300);
    let metrics = Arc::new(MockMetricsInterface::new());
    adapter.set_metrics(metrics.clone()).await?;
    adapter.start_listeners().await?;

    let response = adapter
        .send_request("test-app", RequestType::SocketsCount, None, None, None)
        .await?;

    assert!(
        response.complete,
        "response deadline must start after publish completes"
    );
    assert_eq!(response.sockets_count, 1);
    assert_eq!(metrics.horizontal_resolved_promises(), 1);
    assert_eq!(metrics.horizontal_uncomplete_promises(), 0);
    Ok(())
}
