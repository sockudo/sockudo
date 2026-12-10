use ahash::AHashMap;
use async_trait::async_trait;
use sockudo_adapter::horizontal_adapter::{
    BroadcastMessage, RequestBody, RequestType, ResponseBody,
};
use sockudo_adapter::horizontal_adapter_base::HorizontalAdapterBase;
use sockudo_adapter::horizontal_transport::{
    HorizontalTransport, TransportConfig, TransportHandlers,
};
use sockudo_core::channel::PresenceMemberInfo;
use sockudo_core::error::{Error, Result};
use sockudo_core::websocket::SocketId;
use sonic_rs::{Value, json};
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::Mutex;

/// Realistic state for each simulated node
#[derive(Clone, Debug)]
pub struct MockNodeState {
    pub node_id: String,
    pub sockets: Vec<String>,
    pub channels: AHashMap<String, Vec<String>>, // channel -> socket_ids
    pub presence_members: AHashMap<String, AHashMap<String, Value>>, // channel -> user_id -> user_info
    pub user_sockets: AHashMap<String, Vec<String>>,                 // user_id -> socket_ids
    pub response_delay_ms: u64,
    pub will_respond: bool,
    pub corrupt_responses: bool,
}

impl MockNodeState {
    pub fn new(node_id: &str) -> Self {
        Self {
            node_id: node_id.to_string(),
            sockets: Vec::new(),
            channels: AHashMap::new(),
            presence_members: AHashMap::new(),
            user_sockets: AHashMap::new(),
            response_delay_ms: 10,
            will_respond: true,
            corrupt_responses: false,
        }
    }

    pub fn with_sockets(mut self, sockets: Vec<&str>) -> Self {
        self.sockets = sockets
            .into_iter()
            .map(|s| SocketId::from_string(s).unwrap().to_string())
            .collect();
        self
    }

    pub fn with_channel(mut self, channel: &str, sockets: Vec<&str>) -> Self {
        self.channels.insert(
            channel.to_string(),
            sockets
                .into_iter()
                .map(|s| SocketId::from_string(s).unwrap().to_string())
                .collect(),
        );
        self
    }

    pub fn with_presence_member(mut self, channel: &str, user_id: &str, user_info: Value) -> Self {
        self.presence_members
            .entry(channel.to_string())
            .or_default()
            .insert(user_id.to_string(), user_info);
        self
    }

    pub fn with_user_sockets(mut self, user_id: &str, sockets: Vec<&str>) -> Self {
        self.user_sockets.insert(
            user_id.to_string(),
            sockets
                .into_iter()
                .map(|s| SocketId::from_string(s).unwrap().to_string())
                .collect(),
        );
        self
    }

    pub fn with_response_delay(mut self, delay_ms: u64) -> Self {
        self.response_delay_ms = delay_ms;
        self
    }

    pub fn will_not_respond(mut self) -> Self {
        self.will_respond = false;
        self
    }

    pub fn with_corrupt_responses(mut self) -> Self {
        self.corrupt_responses = true;
        self
    }
}

/// Mock configuration for testing with realistic distributed state
#[derive(Clone)]
pub struct MockConfig {
    pub prefix: String,
    pub request_timeout_ms: u64,
    pub simulate_failures: bool,
    pub healthy: bool,
    /// Each node's simulated state - realistic distributed data
    pub node_states: Vec<MockNodeState>,
}

impl Default for MockConfig {
    fn default() -> Self {
        // Create realistic overlapping distributed state
        let node1 = MockNodeState::new("node-1")
            .with_sockets(vec!["socket-1", "socket-2", "socket-shared"])
            .with_channel("channel-1", vec!["socket-1", "socket-shared"])
            .with_channel("presence-channel", vec!["socket-1"])
            .with_presence_member("presence-channel", "user-1", json!({"name": "Alice"}))
            .with_user_sockets("user-1", vec!["socket-1"])
            .with_user_sockets("shared-user", vec!["socket-shared"]);

        let node2 = MockNodeState::new("node-2")
            .with_sockets(vec!["socket-3", "socket-4", "socket-shared"])
            .with_channel("channel-1", vec!["socket-3", "socket-shared"])
            .with_channel("channel-2", vec!["socket-4"])
            .with_channel("presence-channel", vec!["socket-3"])
            .with_presence_member("presence-channel", "user-2", json!({"name": "Bob"}))
            .with_user_sockets("user-2", vec!["socket-3"])
            .with_user_sockets("shared-user", vec!["socket-shared"]);

        Self {
            prefix: "test".to_string(),
            request_timeout_ms: 1000,
            simulate_failures: false,
            healthy: true,
            node_states: vec![node1, node2],
        }
    }
}

impl TransportConfig for MockConfig {
    fn request_timeout_ms(&self) -> u64 {
        self.request_timeout_ms
    }

    fn prefix(&self) -> &str {
        &self.prefix
    }
}

/// Mock transport for testing HorizontalAdapterBase with realistic distributed behavior
#[derive(Clone)]
pub struct MockTransport {
    config: MockConfig,
    handlers: Arc<Mutex<Option<TransportHandlers>>>,
    published_broadcasts: Arc<Mutex<Vec<BroadcastMessage>>>,
    published_requests: Arc<Mutex<Vec<RequestBody>>>,
    published_responses: Arc<Mutex<Vec<ResponseBody>>>,
    healthy: Arc<Mutex<bool>>,
    node_count: Arc<Mutex<usize>>,
    /// When set, a NodeDead publish never resolves. Reproduces the defect where an unbounded
    /// `.await` on that publish stalled the dead-node cleanup loop: the future stays PENDING,
    /// so no error path is taken and nothing is logged.
    ///
    /// A field on the transport rather than on MockConfig on purpose - MockConfig is built with
    /// explicit struct literals in several test files, so a new field there is a compile error in
    /// all of them for a flag only one test needs.
    hang_node_dead_publish: Arc<AtomicBool>,
    /// Optional delay before non-fire-and-forget request publishes complete (simulates retries).
    publish_request_delay_ms: Arc<AtomicU64>,
}

impl MockTransport {
    /// Make every subsequent NodeDead publish hang forever instead of completing.
    ///
    /// Reproduces the defect this guards: an unbounded `.await` on that publish stalled the
    /// dead-node cleanup loop, and because a pending future is not an error, nothing was logged.
    pub fn hang_node_dead_publish(&self) {
        self.hang_node_dead_publish.store(true, Ordering::SeqCst);
    }

    /// Delay non-fire-and-forget request publishes by `delay_ms` to simulate transport retries.
    pub fn set_publish_request_delay_ms(&self, delay_ms: u64) {
        self.publish_request_delay_ms
            .store(delay_ms, Ordering::Relaxed);
    }

    /// Create a new MockTransport with shared state for multi-node simulation
    pub fn new_with_shared_state(
        config: MockConfig,
        _shared_state: Arc<Mutex<AHashMap<String, MockNodeState>>>,
    ) -> Self {
        Self {
            config,
            handlers: Arc::new(Mutex::new(None)),
            published_broadcasts: Arc::new(Mutex::new(Vec::new())),
            published_requests: Arc::new(Mutex::new(Vec::new())),
            published_responses: Arc::new(Mutex::new(Vec::new())),
            healthy: Arc::new(Mutex::new(true)),
            node_count: Arc::new(Mutex::new(1)),
            hang_node_dead_publish: Arc::new(AtomicBool::new(false)),
            publish_request_delay_ms: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Set the health status of this transport (for simulating node failures)
    pub async fn set_health_status(&self, healthy: bool) {
        *self.healthy.lock().await = healthy;
    }

    /// Check if this transport is healthy
    #[allow(dead_code)]
    pub async fn is_healthy(&self) -> bool {
        *self.healthy.lock().await
    }

    /// Hand `request` to this node's request listener, as if a peer had published it.
    pub async fn deliver_request(
        &self,
        request: sockudo_adapter::horizontal_adapter::RequestBody,
    ) -> Result<ResponseBody> {
        let on_request = self
            .handlers
            .lock()
            .await
            .as_ref()
            .map(|handlers| handlers.on_request.clone())
            .ok_or_else(|| Error::Internal("listeners not started".to_string()))?;
        on_request(request).await
    }

    /// Hand `broadcast` to this node's broadcast listener and wait for it to finish, as if a
    /// peer had published it.
    pub async fn deliver_broadcast(&self, broadcast: BroadcastMessage) -> Result<()> {
        let on_broadcast = self
            .handlers
            .lock()
            .await
            .as_ref()
            .map(|handlers| handlers.on_broadcast.clone())
            .ok_or_else(|| Error::Internal("listeners not started".to_string()))?;
        on_broadcast(broadcast).await;
        Ok(())
    }

    /// Report a subscription state change to the adapter, as a transport listener would.
    pub async fn report_listener_state(
        &self,
        state: sockudo_adapter::horizontal_transport::ListenerState,
    ) -> Result<()> {
        let on_listener_state = self
            .handlers
            .lock()
            .await
            .as_ref()
            .map(|handlers| handlers.on_listener_state.clone())
            .ok_or_else(|| Error::Internal("listeners not started".to_string()))?;
        on_listener_state(state);
        Ok(())
    }

    /// Get access to published requests for testing
    pub async fn get_published_requests(
        &self,
    ) -> Vec<sockudo_adapter::horizontal_adapter::RequestBody> {
        self.published_requests.lock().await.clone()
    }

    /// Create test configurations for specific scenarios
    /// Configuration with conflicting data between nodes
    pub fn conflicting_data() -> MockConfig {
        let node1 = MockNodeState::new("node-1")
            .with_sockets(vec!["socket-1", "socket-shared"])
            .with_channel("test-channel", vec!["socket-1"])
            .with_presence_member(
                "presence-channel",
                "user-1",
                json!({"name": "Alice", "status": "online"}),
            );

        let node2 = MockNodeState::new("node-2")
            .with_sockets(vec!["socket-2", "socket-shared"])
            .with_channel("test-channel", vec!["socket-2", "socket-shared"]) // Different membership!
            .with_presence_member(
                "presence-channel",
                "user-1",
                json!({"name": "Alice Updated", "status": "busy"}),
            ); // Conflicting user info!

        MockConfig {
            prefix: "test".to_string(),
            request_timeout_ms: 1000,
            simulate_failures: false,
            healthy: true,
            node_states: vec![node1, node2],
        }
    }

    /// Configuration with partial node failures
    pub fn partial_failures() -> MockConfig {
        let node1 = MockNodeState::new("node-1")
            .with_sockets(vec!["socket-1", "socket-2"])
            .with_channel("test-channel", vec!["socket-1"]);

        let node2 = MockNodeState::new("node-2")
            .with_sockets(vec!["socket-3", "socket-4"])
            .with_channel("test-channel", vec!["socket-3"])
            .will_not_respond(); // This node will not respond

        let node3 = MockNodeState::new("node-3")
            .with_sockets(vec!["socket-5"])
            .with_channel("test-channel", vec!["socket-5"])
            .with_response_delay(2000); // This node will respond too late

        MockConfig {
            prefix: "test".to_string(),
            request_timeout_ms: 500,
            simulate_failures: false,
            healthy: true,
            node_states: vec![node1, node2, node3],
        }
    }

    /// Configuration with large scale data to test performance
    pub fn large_scale() -> MockConfig {
        let mut nodes = Vec::new();
        for i in 0..10 {
            let mut node = MockNodeState::new(&format!("node-{}", i));
            // Each node has 100 sockets
            node.sockets = (0..100).map(|s| format!("socket-{}-{}", i, s)).collect();
            // Each node has sockets in 20 channels
            for c in 0..20 {
                let channel_sockets: Vec<String> =
                    (0..5).map(|s| format!("socket-{}-{}", i, s)).collect();
                node.channels
                    .insert(format!("channel-{}", c), channel_sockets);
            }
            nodes.push(node);
        }

        MockConfig {
            prefix: "test".to_string(),
            request_timeout_ms: 1000,
            simulate_failures: false,
            healthy: true,
            node_states: nodes,
        }
    }

    /// Configuration with corrupt response data
    pub fn corrupt_responses() -> MockConfig {
        let node1 = MockNodeState::new("node-1")
            .with_sockets(vec!["socket-1"])
            .with_corrupt_responses();

        let node2 = MockNodeState::new("node-2").with_sockets(vec!["socket-2"]);

        MockConfig {
            prefix: "test".to_string(),
            request_timeout_ms: 1000,
            simulate_failures: false,
            healthy: true,
            node_states: vec![node1, node2],
        }
    }
}

impl MockConfig {
    /// Create a multi-node adapter with discovered nodes for testing
    /// This is a convenience method that creates the adapter and sets up multi-node behavior
    pub async fn create_multi_node_adapter() -> Result<HorizontalAdapterBase<MockTransport>> {
        let config = MockConfig::default();
        let node_ids: Vec<String> = config
            .node_states
            .iter()
            .map(|n| n.node_id.clone())
            .collect();
        let adapter = HorizontalAdapterBase::<MockTransport>::new(config).await?;
        let node_id_refs: Vec<&str> = node_ids.iter().map(|s| s.as_str()).collect();
        adapter.with_discovered_nodes(node_id_refs).await
    }
}

impl MockTransport {
    /// Get published broadcasts for verification
    pub async fn get_published_broadcasts(&self) -> Vec<BroadcastMessage> {
        self.published_broadcasts.lock().await.clone()
    }

    /// Simulate a node joining the cluster
    pub async fn add_node(&self) {
        let mut count = self.node_count.lock().await;
        *count += 1;
    }

    /// Simulate a node leaving the cluster
    pub async fn remove_node(&self) {
        let mut count = self.node_count.lock().await;
        if *count > 0 {
            *count -= 1;
        }
    }

    /// Simulate realistic response based on node state and request
    fn create_realistic_response(
        node_state: &MockNodeState,
        request: &RequestBody,
    ) -> ResponseBody {
        if node_state.corrupt_responses {
            // Return corrupted data to test error handling
            return ResponseBody {
                request_id: request.request_id.clone(),
                node_id: node_state.node_id.clone(),
                app_id: request.app_id.clone(),
                members: AHashMap::new(),
                socket_ids: vec!["CORRUPTED_DATA_💀".to_string()],
                sockets_count: 999_999_999, // Large but safe value to test corruption handling
                channels_with_sockets_count: AHashMap::new(),
                exists: true,
                channels: HashSet::new(),
                members_count: 999_999_999,
                responses_received: 0,
                expected_responses: 0,
                complete: true,
            };
        }

        let mut response = ResponseBody {
            request_id: request.request_id.clone(),
            node_id: node_state.node_id.clone(),
            app_id: request.app_id.clone(),
            members: AHashMap::new(),
            socket_ids: Vec::new(),
            sockets_count: 0,
            channels_with_sockets_count: AHashMap::new(),
            exists: false,
            channels: HashSet::new(),
            members_count: 0,
            responses_received: 0,
            expected_responses: 0,
            complete: true,
        };

        match request.request_type {
            RequestType::Sockets => {
                response.socket_ids = node_state.sockets.clone();
                response.sockets_count = node_state.sockets.len();
            }
            RequestType::ChannelMembers => {
                if let Some(channel) = &request.channel
                    && let Some(members) = node_state.presence_members.get(channel)
                {
                    // Convert Value members to PresenceMemberInfo
                    let presence_members: AHashMap<String, PresenceMemberInfo> = members
                        .iter()
                        .map(|(user_id, user_info)| {
                            let member_info = PresenceMemberInfo {
                                user_id: user_id.clone(),
                                user_info: Some(user_info.clone()),
                            };
                            (user_id.clone(), member_info)
                        })
                        .collect();
                    response.members = presence_members;
                    response.members_count = members.len();
                }
            }
            RequestType::ChannelSockets => {
                if let Some(channel) = &request.channel
                    && let Some(sockets) = node_state.channels.get(channel)
                {
                    response.socket_ids = sockets.clone();
                    response.sockets_count = sockets.len();
                }
            }
            RequestType::ChannelSocketsCount => {
                if let Some(channel) = &request.channel
                    && let Some(sockets) = node_state.channels.get(channel)
                {
                    response.sockets_count = sockets.len();
                }
            }
            RequestType::SocketExistsInChannel => {
                if let Some(channel) = &request.channel
                    && let Some(socket_id) = &request.socket_id
                    && let Some(sockets) = node_state.channels.get(channel)
                {
                    response.exists = sockets.contains(socket_id);
                }
            }
            RequestType::Channels => {
                response.channels = node_state.channels.keys().cloned().collect();
            }
            RequestType::SocketsCount => {
                response.sockets_count = node_state.sockets.len();
            }
            RequestType::ChannelMembersCount => {
                if let Some(channel) = &request.channel
                    && let Some(members) = node_state.presence_members.get(channel)
                {
                    response.members_count = members.len();
                }
            }
            RequestType::CountUserConnectionsInChannel => {
                if let Some(channel) = &request.channel
                    && let Some(user_id) = &request.user_id
                {
                    let count = node_state
                        .channels
                        .get(channel)
                        .map(|sockets| {
                            node_state
                                .user_sockets
                                .get(user_id)
                                .map(|user_sockets| {
                                    sockets.iter().filter(|s| user_sockets.contains(s)).count()
                                })
                                .unwrap_or(0)
                        })
                        .unwrap_or(0);
                    response.sockets_count = count;
                }
            }
            _ => {} // Handle other request types as needed
        }

        response
    }
}

#[async_trait]
impl HorizontalTransport for MockTransport {
    type Config = MockConfig;

    async fn new(config: Self::Config) -> Result<Self> {
        if config.simulate_failures && config.prefix == "fail_new" {
            return Err(Error::Internal("Simulated constructor failure".to_string()));
        }

        Ok(Self {
            healthy: Arc::new(Mutex::new(config.healthy)),
            // Match production semantics: node count includes the local node.
            node_count: Arc::new(Mutex::new(config.node_states.len() + 1)),
            hang_node_dead_publish: Arc::new(AtomicBool::new(false)),
            publish_request_delay_ms: Arc::new(AtomicU64::new(0)),
            config,
            handlers: Arc::new(Mutex::new(None)),
            published_broadcasts: Arc::new(Mutex::new(Vec::new())),
            published_requests: Arc::new(Mutex::new(Vec::new())),
            published_responses: Arc::new(Mutex::new(Vec::new())),
        })
    }

    async fn publish_broadcast(&self, message: &BroadcastMessage) -> Result<()> {
        if self.config.simulate_failures && message.message.contains("simulate_error") {
            return Err(Error::Internal("Simulated broadcast failure".to_string()));
        }

        self.published_broadcasts.lock().await.push(message.clone());

        // Simulate receiving our own broadcast with realistic handler behavior
        let handlers_guard = self.handlers.lock().await;
        if let Some(handlers) = handlers_guard.as_ref() {
            let on_broadcast = handlers.on_broadcast.clone();
            let message = message.clone();
            drop(handlers_guard);
            tokio::spawn(async move {
                // Simulate network delay
                if let Ok(delay) = std::env::var("MOCK_NETWORK_DELAY_MS")
                    && let Ok(delay_ms) = delay.parse::<u64>()
                {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                (on_broadcast)(message).await;
            });
        }

        Ok(())
    }

    async fn publish_request(&self, request: &RequestBody) -> Result<()> {
        if self.config.simulate_failures && request.app_id == "fail_request" {
            return Err(Error::Internal("Simulated request failure".to_string()));
        }

        // Never resolves. Reproduces a NodeDead broadcast that hangs rather than failing -
        // the shape that stalled dead-node cleanup, because a pending future is not an error.
        if request.request_type == RequestType::NodeDead
            && self.hang_node_dead_publish.load(Ordering::SeqCst)
        {
            std::future::pending::<()>().await;
        }

        let publish_delay_ms = self.publish_request_delay_ms.load(Ordering::Relaxed);
        if publish_delay_ms > 0 && !request.request_type.is_fire_and_forget() {
            tokio::time::sleep(Duration::from_millis(publish_delay_ms)).await;
        }

        self.published_requests.lock().await.push(request.clone());

        // Simulate realistic responses from configured node states
        let handlers_guard = self.handlers.lock().await;
        if let Some(handlers) = handlers_guard.as_ref() {
            let on_response = handlers.on_response.clone();

            drop(handlers_guard);

            // Simulate replies from the configured peers.
            for node_state in &self.config.node_states {
                if !node_state.will_respond || request.request_id.contains("no_response") {
                    continue;
                }

                let response = Self::create_realistic_response(node_state, request);
                if node_state.response_delay_ms == 0 {
                    // Deliver before publish returns, so zero-timeout tests can observe this reply.
                    (on_response)(response).await;
                } else {
                    let on_response = Arc::clone(&on_response);
                    let delay = Duration::from_millis(node_state.response_delay_ms);
                    tokio::spawn(async move {
                        tokio::time::sleep(delay).await;
                        (on_response)(response).await;
                    });
                }
            }
        }

        Ok(())
    }

    async fn publish_response(&self, response: &ResponseBody) -> Result<()> {
        self.published_responses.lock().await.push(response.clone());
        Ok(())
    }

    async fn start_listeners(&self, handlers: TransportHandlers) -> Result<()> {
        *self.handlers.lock().await = Some(handlers);
        Ok(())
    }

    async fn get_node_count(&self) -> Result<usize> {
        Ok(*self.node_count.lock().await)
    }

    async fn check_health(&self) -> Result<()> {
        if *self.healthy.lock().await {
            Ok(())
        } else {
            Err(Error::Internal("MockTransport is unhealthy".to_string()))
        }
    }
}
