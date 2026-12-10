use super::*;
use crate::ConnectionManager;
use sockudo_core::error::{Error, Result};
use sockudo_core::presence_registry::PresenceRecord;
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::time::sleep;
use tracing::{debug, info, trace, warn};

impl HorizontalAdapter {
    /// Create a new horizontal adapter
    pub fn new() -> Self {
        Self {
            node_id: Uuid::new_v4().to_string(),
            local_adapter: Arc::new(LocalAdapter::new()),
            pending_requests: Arc::new(fast_dashmap()),
            requests_timeout: AtomicU64::new(5000),
            metrics: OnceLock::new(),
            cluster_presence_registry: Arc::new(RwLock::new(AHashMap::new())),
            node_heartbeats: Arc::new(RwLock::new(AHashMap::new())),
            dead_nodes_awaiting_cleanup: Arc::new(RwLock::new(HashSet::new())),
            sequence_counter: Arc::new(AtomicU64::new(0)),
            cluster_channel_counts: Arc::new(fast_dashmap()),
            dirty_channel_counts: Arc::new(fast_dashmap()),
        }
    }

    pub fn set_metrics(&self, metrics: Arc<dyn MetricsInterface + Send + Sync>) {
        let _ = self.metrics.set(metrics);
    }

    /// Start the request cleanup task
    pub fn start_request_cleanup(&self) {
        let timeout = self.requests_timeout.load(Ordering::Relaxed);
        let pending_requests = Arc::clone(&self.pending_requests);

        // Spawn a background task to clean up stale requests
        tokio::spawn(async move {
            loop {
                sleep(Duration::from_millis(1000)).await;

                // Find and process expired requests
                let now = Instant::now();
                let mut expired_requests = Vec::new();

                // We can't modify pending_requests while iterating
                for entry in pending_requests.iter() {
                    let request_id = entry.key();
                    let request = entry.value();
                    if now.duration_since(request.start_time).as_millis() > timeout as u128 {
                        expired_requests.push(request_id.clone());
                    }
                }

                // Process expired requests
                for request_id in expired_requests {
                    warn!(request_id = %request_id, "request expired");
                    if let Some((_, request)) = pending_requests.remove(&request_id) {
                        request.notify.notify_waiters();
                    }
                }
            }
        });
    }

    /// Process a received request from another node
    pub async fn process_request(&self, request: RequestBody) -> Result<ResponseBody> {
        trace!(node_id = %request.node_id, request_type = ?request.request_type, "processing request");

        // Skip processing our own requests
        if request.node_id == self.node_id {
            return Err(Error::OwnRequestIgnored);
        }

        // Track metrics for received request
        if let Some(metrics) = self.metrics.get() {
            metrics.mark_horizontal_adapter_request_received(&request.app_id);
        }

        // Initialize empty response
        let mut response = ResponseBody {
            request_id: request.request_id.clone(),
            node_id: self.node_id.clone(),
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

        // Process based on request type
        match request.request_type {
            RequestType::ChannelMembers => {
                if let Some(channel) = &request.channel {
                    // Get channel members from local adapter
                    let members = self
                        .local_adapter
                        .get_channel_members(&request.app_id, channel)
                        .await?;
                    response.members = members;
                }
            }
            RequestType::ChannelSockets => {
                if let Some(channel) = &request.channel {
                    // Get channel sockets from local adapter (returns Vec now)
                    let channel_sockets = self
                        .local_adapter
                        .get_channel_sockets(&request.app_id, channel)
                        .await?;
                    response.socket_ids = channel_sockets
                        .into_iter()
                        .map(|socket_id| socket_id.to_string())
                        .collect();
                }
            }
            RequestType::ChannelSocketsCount => {
                if let Some(channel) = &request.channel {
                    // Get channel socket count from local adapter
                    response.sockets_count = self
                        .local_adapter
                        .get_channel_socket_count(&request.app_id, channel)
                        .await;
                }
            }
            RequestType::SocketExistsInChannel => {
                if let (Some(channel), Some(socket_id)) = (&request.channel, &request.socket_id) {
                    // Check if socket exists in channel
                    let socket_id =
                        SocketId::from_string(socket_id).map_err(Error::InvalidMessageFormat)?;
                    response.exists = self
                        .local_adapter
                        .is_in_channel(&request.app_id, channel, &socket_id)
                        .await?;
                }
            }
            RequestType::TerminateUserConnections => {
                if let Some(user_id) = &request.user_id {
                    // Terminate user connections locally
                    self.local_adapter
                        .terminate_user_connections(&request.app_id, user_id)
                        .await?;
                    response.exists = true;
                }
            }
            RequestType::ForceReconnect => {
                if let Some(user_id) = &request.user_id {
                    self.local_adapter
                        .force_reconnect_user(&request.app_id, user_id)
                        .await?;
                    response.exists = true;
                }
            }
            RequestType::TerminateChannelConnections => {
                if let Some(channel) = &request.channel {
                    response.sockets_count = self
                        .local_adapter
                        .terminate_channel_connections(&request.app_id, channel)
                        .await?;
                    response.exists = true;
                }
            }
            RequestType::ChannelsWithSocketsCount => {
                // Get channels with socket count from local adapter (returns HashMap now)
                let channels = self
                    .local_adapter
                    .get_channels_with_socket_count(&request.app_id)
                    .await?;
                response.channels_with_sockets_count = channels.into_iter().collect();
            }
            // New request types
            RequestType::Sockets => {
                // Get all connections for the app
                let connections = self
                    .local_adapter
                    .get_all_connections(&request.app_id)
                    .await;
                response.socket_ids = connections.iter().map(ToString::to_string).collect();
                response.sockets_count = connections.len();
            }
            RequestType::Channels => {
                // Get all channels for the app (returns HashMap now)
                let channels = self
                    .local_adapter
                    .get_channels_with_socket_count(&request.app_id)
                    .await?;
                response.channels = channels.into_keys().collect();
            }
            RequestType::SocketsCount => {
                // Get count of all sockets
                let connections = self
                    .local_adapter
                    .get_all_connections(&request.app_id)
                    .await;
                response.sockets_count = connections.len();
            }
            RequestType::ChannelMembersCount => {
                if let Some(channel) = &request.channel {
                    // Get count of members in a channel
                    let members = self
                        .local_adapter
                        .get_channel_members(&request.app_id, channel)
                        .await?;
                    response.members_count = members.len();
                }
            }
            RequestType::CountUserConnectionsInChannel => {
                if let (Some(user_id), Some(channel)) = (&request.user_id, &request.channel) {
                    // Count user's connections in the specific channel on this node
                    response.sockets_count = self
                        .local_adapter
                        .count_user_connections_in_channel(user_id, &request.app_id, channel, None)
                        .await?;
                }
            }
            // Presence replication handlers
            RequestType::PresenceMemberJoined => {
                if let (Some(channel), Some(user_id), Some(socket_id)) =
                    (&request.channel, &request.user_id, &request.socket_id)
                {
                    // Use the helper method to update cluster presence registry
                    self.add_presence_entry(
                        &request.node_id,
                        channel,
                        socket_id,
                        user_id,
                        &request.app_id,
                        request.user_info.clone(),
                    )
                    .await;
                }
            }
            RequestType::PresenceMemberLeft => {
                if let (Some(channel), Some(_user_id), Some(socket_id)) =
                    (&request.channel, &request.user_id, &request.socket_id)
                {
                    // Use the helper method to update cluster presence registry
                    self.remove_presence_entry(&request.node_id, channel, socket_id)
                        .await;
                }
            }
            RequestType::PresenceMemberUpdated => {
                if let (Some(channel), Some(user_id), Some(socket_id), Some(user_info)) = (
                    &request.channel,
                    &request.user_id,
                    &request.socket_id,
                    &request.user_info,
                ) {
                    self.update_presence_entry(
                        &request.node_id,
                        channel,
                        socket_id,
                        user_id,
                        &request.app_id,
                        user_info.clone(),
                    )
                    .await;
                }
            }
            RequestType::Heartbeat => {
                // Update heartbeat tracking (don't track our own heartbeat)
                if request.node_id != self.node_id {
                    let mut heartbeats = self.node_heartbeats.write().await;

                    // Atomically check and insert to avoid race conditions
                    let receive_time = Instant::now();
                    let is_new_node = match heartbeats.entry(request.node_id.clone()) {
                        Entry::Vacant(e) => {
                            e.insert(receive_time);
                            true
                        }
                        Entry::Occupied(mut e) => {
                            e.insert(receive_time);
                            false
                        }
                    };

                    drop(heartbeats);

                    if is_new_node {
                        // A node heard from again is alive; its presence is not orphaned.
                        self.dead_nodes_awaiting_cleanup
                            .write()
                            .await
                            .remove(&request.node_id);
                        info!(node_id = %request.node_id, "new node detected");
                        // Note: State sync will be handled by the caller
                        // Return a special response that indicates new node detected
                        response.exists = true; // Use this field to signal new node
                    }

                    debug!(
                        node_id = %request.node_id,
                        is_new = is_new_node,
                        "received heartbeat"
                    );
                }
            }
            RequestType::NodeDead => {
                if let Some(dead_node_id) = &request.dead_node_id {
                    debug!(node_id = %dead_node_id, "received dead node notification");

                    // This message is only for followers to clean registry
                    // Leader already did full cleanup before sending this message

                    // Remove from heartbeat tracking and settle pending requests
                    self.remove_dead_node(dead_node_id).await;
                    self.dead_nodes_awaiting_cleanup
                        .write()
                        .await
                        .remove(dead_node_id);

                    // Clean up local presence registry only
                    self.cleanup_local_presence_registry(dead_node_id).await;
                    // Tier 1A: drop the dead node's channel-count contributions.
                    self.purge_node_channel_counts(dead_node_id);
                }
            }
            RequestType::BatchChannelSocketsCount => {
                if let Some(channels) = &request.channels {
                    for channel in channels {
                        let count = self
                            .local_adapter
                            .get_channel_socket_count(&request.app_id, channel)
                            .await;
                        if count > 0 {
                            response
                                .channels_with_sockets_count
                                .insert(channel.clone(), count);
                        }
                    }
                }
            }
            RequestType::PresenceStateSync => {
                if let Some(presence_data) = request.user_info {
                    let deser_result = sonic_rs::to_vec(&presence_data).and_then(|bytes| {
                        sonic_rs::from_slice::<AHashMap<String, AHashMap<String, PresenceEntry>>>(
                            &bytes,
                        )
                    });
                    match deser_result {
                        Ok(incoming_node_data) => {
                            let mut registry = self.cluster_presence_registry.write().await;

                            // Get or create the sending node's entry
                            // Each node sends its own data, so different nodes update different keys
                            let node_registry = registry
                                .entry(request.node_id.clone())
                                .or_insert_with(AHashMap::new);

                            // Merge channel data
                            for (channel, incoming_sockets) in incoming_node_data {
                                let channel_registry = node_registry
                                    .entry(channel.clone())
                                    .or_insert_with(AHashMap::new);

                                // Merge socket entries, preferring newer data
                                for (socket_id, incoming_entry) in incoming_sockets {
                                    match channel_registry.get(&socket_id) {
                                        Some(existing)
                                            if existing.sequence_number
                                                > incoming_entry.sequence_number =>
                                        {
                                            // Keep existing (it's newer)
                                            debug!(socket_id = %socket_id, "keeping existing presence entry (newer)");
                                        }
                                        _ => {
                                            // Insert new or replace older
                                            channel_registry.insert(socket_id, incoming_entry);
                                        }
                                    }
                                }
                            }

                            info!(
                                node_id = %request.node_id,
                                channel_count = registry.get(&request.node_id).map(|d| d.len()).unwrap_or(0),
                                "merged presence state"
                            );
                        }
                        Err(e) => {
                            warn!(node_id = %request.node_id, error = %e, "failed to deserialize presence state");
                        }
                    }
                }
            }
            RequestType::ChannelCountUpdate | RequestType::ChannelCountSync => {
                // Tier 1A: peer reported absolute local counts (Update = changed
                // channels, Sync = full snapshot on join). Apply to the registry;
                // fire-and-forget, no response produced.
                if request.node_id != self.node_id
                    && let Some(payload) = request.user_info.as_ref()
                    && let Ok(counts) = sonic_rs::to_vec(payload)
                        .and_then(|b| sonic_rs::from_slice::<AHashMap<String, usize>>(&b))
                {
                    let full_snapshot = request.request_type == RequestType::ChannelCountSync;
                    self.apply_remote_channel_counts(
                        &request.app_id,
                        &request.node_id,
                        counts,
                        full_snapshot,
                    );
                }
            }
        }

        // Return the response
        Ok(response)
    }

    // ---- Tier 1A: cluster channel-count registry (gossiped aggregate) ----

    /// Apply a peer's reported absolute local counts. `full_snapshot` first drops
    /// the node's existing entries for this app (join-time `ChannelCountSync`); a
    /// per-channel count of 0 removes that node's contribution to the channel.
    pub fn apply_remote_channel_counts(
        &self,
        app_id: &str,
        node_id: &str,
        counts: AHashMap<String, usize>,
        full_snapshot: bool,
    ) {
        if node_id == self.node_id {
            return;
        }
        if full_snapshot {
            self.purge_node_channel_counts_for_app(app_id, node_id);
        }
        for (channel, count) in counts {
            let key = (app_id.to_string(), channel);
            if count == 0 {
                if let Some(mut entry) = self.cluster_channel_counts.get_mut(&key) {
                    entry.remove(node_id);
                    let empty = entry.is_empty();
                    drop(entry);
                    if empty {
                        self.cluster_channel_counts.remove(&key);
                    }
                }
            } else {
                self.cluster_channel_counts
                    .entry(key)
                    .or_default()
                    .insert(node_id.to_string(), count);
            }
        }
    }

    /// Sum of peer contributions to a channel (excludes this node's local count).
    pub fn remote_channel_count(&self, app_id: &str, channel: &str) -> usize {
        self.cluster_channel_counts
            .get(&(app_id.to_string(), channel.to_string()))
            .map(|entry| entry.values().sum())
            .unwrap_or(0)
    }

    /// All channels with peer contributions for an app, summed across peers.
    pub fn remote_channels_with_counts(&self, app_id: &str) -> AHashMap<String, usize> {
        let mut out = AHashMap::new();
        for entry in self.cluster_channel_counts.iter() {
            let (entry_app, channel) = entry.key();
            if entry_app == app_id {
                let sum: usize = entry.value().values().sum();
                if sum > 0 {
                    out.insert(channel.clone(), sum);
                }
            }
        }
        out
    }

    /// Count peer-owned presence sockets for a user from the replicated presence
    /// registry. Local sockets are intentionally excluded; callers add the local
    /// adapter's authoritative count separately.
    pub async fn remote_presence_user_connection_count(
        &self,
        app_id: &str,
        channel: &str,
        user_id: &str,
    ) -> usize {
        let registry = self.cluster_presence_registry.read().await;
        registry
            .iter()
            .filter(|(node_id, _)| *node_id != &self.node_id)
            .filter_map(|(_, node_data)| node_data.get(channel))
            .flat_map(|channel_sockets| channel_sockets.values())
            .filter(|entry| entry.app_id == app_id && entry.user_id == user_id)
            .count()
    }

    pub async fn remote_presence_user_has_connections(
        &self,
        app_id: &str,
        channel: &str,
        user_id: &str,
    ) -> bool {
        let registry = self.cluster_presence_registry.read().await;
        registry
            .iter()
            .filter(|(node_id, _)| *node_id != &self.node_id)
            .filter_map(|(_, node_data)| node_data.get(channel))
            .flat_map(|channel_sockets| channel_sockets.values())
            .any(|entry| entry.app_id == app_id && entry.user_id == user_id)
    }

    /// Remove a node's contributions for one app (snapshot replace).
    fn purge_node_channel_counts_for_app(&self, app_id: &str, node_id: &str) {
        self.cluster_channel_counts.retain(|key, entry| {
            if key.0 == app_id {
                entry.remove(node_id);
            }
            !entry.is_empty()
        });
    }

    /// Remove a dead node's contributions across all apps/channels.
    pub fn purge_node_channel_counts(&self, node_id: &str) {
        self.cluster_channel_counts.retain(|_key, entry| {
            entry.remove(node_id);
            !entry.is_empty()
        });
    }

    /// Mark (app, channel) as needing a gossip on the next flush tick.
    pub fn mark_channel_count_dirty(&self, app_id: &str, channel: &str) {
        self.dirty_channel_counts
            .insert((app_id.to_string(), channel.to_string()), ());
    }

    /// Drain the dirty set, returning the (app, channel) pairs to gossip.
    pub fn drain_dirty_channel_counts(&self) -> Vec<(String, String)> {
        let keys: Vec<(String, String)> = self
            .dirty_channel_counts
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        for key in &keys {
            self.dirty_channel_counts.remove(key);
        }
        keys
    }

    /// Register a pending request expecting every peer currently in `node_heartbeats`.
    /// Holds the `node_heartbeats` read lock across insertion so a concurrent departure
    /// cannot race between snapshotting peers and registering the request.
    ///
    /// Returns `Some(peer_count)` when heartbeats are non-empty, or `None` when the
    /// caller should fall back to count-based tracking.
    pub(crate) async fn register_pending_request_from_heartbeats(
        &self,
        request_id: String,
        app_id: &str,
        start: Instant,
    ) -> Option<usize> {
        let heartbeats = self.node_heartbeats.read().await;
        if heartbeats.is_empty() {
            return None;
        }
        let expected_peers: Vec<String> = heartbeats.keys().cloned().collect();
        let expected_total = expected_peers.len();
        self.pending_requests.insert(
            request_id,
            PendingRequest {
                start_time: start,
                app_id: app_id.to_string(),
                responses: Vec::with_capacity(expected_total),
                notify: Arc::new(Notify::new()),
                expected_peers,
                expected_remaining: expected_total,
                expected_total,
            },
        );
        Some(expected_total)
    }

    /// Register a count-based pending request (cluster health disabled or no heartbeats yet).
    pub(crate) fn register_pending_request_count_based(
        &self,
        request_id: String,
        app_id: &str,
        start: Instant,
        expected_total: usize,
    ) {
        self.pending_requests.insert(
            request_id,
            PendingRequest {
                start_time: start,
                app_id: app_id.to_string(),
                responses: Vec::with_capacity(expected_total),
                notify: Arc::new(Notify::new()),
                expected_peers: Vec::new(),
                expected_remaining: expected_total,
                expected_total,
            },
        );
    }

    /// Settle in-flight peer-tracked requests that were waiting on `departed_node_id`.
    /// Count-based requests (`expected_peers` empty) are left untouched.
    pub(crate) fn settle_pending_requests(&self, departed_node_id: &str) {
        for mut entry in self.pending_requests.iter_mut() {
            let request = entry.value_mut();
            if let Some(pos) = request
                .expected_peers
                .iter()
                .position(|peer| peer == departed_node_id)
            {
                request.expected_peers.swap_remove(pos);
                request.expected_remaining = request.expected_remaining.saturating_sub(1);
                request.notify.notify_one();
            }
        }
    }

    /// Process a response received from another node
    pub async fn process_response(&self, response: ResponseBody) -> Result<()> {
        // Track received response
        if let Some(metrics) = self.metrics.get() {
            metrics.mark_horizontal_adapter_response_received(&response.app_id);
        }

        // Get the pending request and notify waiters
        if let Some(mut request) = self.pending_requests.get_mut(&response.request_id) {
            let counted = if request.expected_peers.is_empty() {
                true
            } else if let Some(pos) = request
                .expected_peers
                .iter()
                .position(|peer| peer == &response.node_id)
            {
                request.expected_peers.swap_remove(pos);
                true
            } else {
                false
            };

            request.responses.push(response);
            if counted {
                request.expected_remaining = request.expected_remaining.saturating_sub(1);
            }
            request.notify.notify_one();
        }

        Ok(())
    }

    fn is_early_return(request_type: &RequestType, responses: &[ResponseBody]) -> bool {
        matches!(request_type, RequestType::SocketExistsInChannel)
            && responses.iter().any(|r| r.exists)
    }

    /// Wait for pending request responses until all expected peers settle, an
    /// early-return predicate is met, the request is swept, or the deadline expires.
    /// Moves responses out of `pending_requests` without cloning.
    pub(crate) async fn wait_for_request_responses(
        &self,
        request_id: &str,
        request_type: &RequestType,
        start: Instant,
        timeout_duration: Duration,
        expected_total: usize,
    ) -> RequestOutcome {
        let deadline = start + timeout_duration;

        // Fast path: already settled before waiting (avoids Notify clone and registration).
        let notify = match self.pending_requests.get_mut(request_id) {
            Some(mut pending) => {
                let early_return = Self::is_early_return(request_type, &pending.responses);
                if pending.expected_remaining == 0 || early_return {
                    drop(pending);
                    return match self.pending_requests.remove(request_id) {
                        Some((_, req)) => RequestOutcome {
                            responses: req.responses,
                            expected_total: req.expected_total,
                            expected_remaining: req.expected_remaining,
                            timed_out: false,
                        },
                        None => RequestOutcome::expired(expected_total),
                    };
                }
                // Refresh `start_time` so the cleanup sweeper also measures from post-publish.
                pending.start_time = start;
                Arc::clone(&pending.notify)
            }
            None => return RequestOutcome::expired(expected_total),
        };

        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            // Enable before inspecting `pending_requests` so a concurrent notification
            // from `process_response`, `settle_pending_requests`, or cleanup cannot be lost.
            notified.as_mut().enable();

            let ready = match self.pending_requests.get(request_id) {
                Some(pending) => {
                    let early_return = Self::is_early_return(request_type, &pending.responses);
                    if pending.expected_remaining == 0 || early_return {
                        Some((
                            early_return,
                            pending.responses.len(),
                            pending.expected_total,
                        ))
                    } else {
                        None
                    }
                }
                None => return RequestOutcome::expired(expected_total),
            };

            if let Some((early_return, response_count, expected)) = ready {
                if early_return {
                    debug!(
                        request_id = %request_id,
                        response_count = response_count,
                        expected = expected,
                        elapsed_ms = start.elapsed().as_millis(),
                        "request early return with positive result"
                    );
                } else {
                    debug!(
                        request_id = %request_id,
                        response_count = response_count,
                        expected = expected,
                        elapsed_ms = start.elapsed().as_millis(),
                        "request completed"
                    );
                }
                return match self.pending_requests.remove(request_id) {
                    Some((_, req)) => RequestOutcome {
                        responses: req.responses,
                        expected_total: req.expected_total,
                        expected_remaining: req.expected_remaining,
                        timed_out: false,
                    },
                    None => RequestOutcome::expired(expected_total),
                };
            }

            let now = Instant::now();
            if now >= deadline
                || tokio::time::timeout(deadline.saturating_duration_since(now), &mut notified)
                    .await
                    .is_err()
            {
                return match self.pending_requests.remove(request_id) {
                    Some((_, req)) => {
                        let timed_out = req.expected_remaining > 0;
                        if timed_out {
                            warn!(
                                request_id = %request_id,
                                request_type = ?request_type,
                                elapsed_ms = start.elapsed().as_millis(),
                                responses_received = req.responses.len(),
                                expected = req.expected_total,
                                expected_remaining = req.expected_remaining,
                                "request timed out"
                            );
                        } else {
                            debug!(
                                request_id = %request_id,
                                response_count = req.responses.len(),
                                expected = req.expected_total,
                                elapsed_ms = start.elapsed().as_millis(),
                                "request completed at deadline"
                            );
                        }
                        RequestOutcome {
                            responses: req.responses,
                            expected_total: req.expected_total,
                            expected_remaining: req.expected_remaining,
                            timed_out,
                        }
                    }
                    None => RequestOutcome::expired(expected_total),
                };
            }
        }
    }

    pub(crate) fn finish_request(
        &self,
        request_id: String,
        node_id: String,
        app_id: &str,
        request_type: &RequestType,
        start: Instant,
        outcome: RequestOutcome,
    ) -> ResponseBody {
        let responses_received = outcome.responses.len();
        let complete = !outcome.timed_out && outcome.expected_remaining == 0;
        let combined_response = self.aggregate_responses(
            request_id.clone(),
            node_id,
            app_id.to_string(),
            request_type,
            outcome.responses,
            AggregationStats {
                responses_received,
                expected_responses: outcome.expected_total,
                complete,
            },
        );

        if let Err(e) = self.validate_aggregated_response(&combined_response, request_type) {
            warn!(request_id = %request_id, error = %e, "response validation failed");
        }

        if let Some(metrics) = self.metrics.get() {
            let duration_ms = start.elapsed().as_micros() as f64 / 1000.0;
            metrics.track_horizontal_adapter_resolve_time(app_id, duration_ms);
            metrics.track_horizontal_adapter_resolved_promises(
                app_id,
                !outcome.timed_out,
                &format!("{:?}", request_type),
            );
        }

        combined_response
    }

    /// Send a request to other nodes and wait for responses
    pub async fn send_request(
        &mut self,
        app_id: &str,
        request_type: RequestType,
        channel: Option<&str>,
        socket_id: Option<&str>,
        user_id: Option<&str>,
        expected_node_count: usize,
    ) -> Result<ResponseBody> {
        let request_id = Uuid::new_v4().to_string();
        let start = Instant::now();
        let max_expected_responses = expected_node_count.saturating_sub(1);

        // Create the request
        let _request = RequestBody {
            request_id: request_id.clone(),
            node_id: self.node_id.clone(),
            app_id: app_id.to_string(),
            request_type: request_type.clone(),
            channel: channel.map(String::from),
            socket_id: socket_id.map(String::from),
            user_id: user_id.map(String::from),
            // Cluster presence fields (not used for regular requests)
            user_info: None,
            timestamp: None,
            dead_node_id: None,
            target_node_id: None,
            reply_to: None,
            trace_context: crate::telemetry::current_context(),
            channels: None,
        };

        // Add to pending requests with proper initialization
        self.register_pending_request_count_based(
            request_id.clone(),
            app_id,
            start,
            max_expected_responses,
        );

        // Track sent request in metrics
        if let Some(metrics) = self.metrics.get() {
            metrics.mark_horizontal_adapter_request_sent(app_id);
        }

        // ✅ IMPORTANT: Broadcasting is handled by the adapter implementation
        // For Redis: RedisAdapter publishes to request_channel in its listeners
        // For NATS: NatsAdapter would publish to NATS subjects
        // For HTTP: HttpAdapter would POST to other nodes
        debug!(
            request_id = %request_id,
            request_type = ?request_type,
            app_id = %app_id,
            "request created, broadcasting handled by adapter"
        );

        // Wait for responses with proper timeout handling
        let timeout_duration = Duration::from_millis(self.requests_timeout.load(Ordering::Relaxed));

        // If we don't expect any responses (single node), return immediately
        if max_expected_responses == 0 {
            debug!(request_id = %request_id, "single node deployment, no responses expected");
            self.pending_requests.remove(&request_id);
            return Ok(ResponseBody {
                request_id,
                node_id: self.node_id.clone(),
                app_id: app_id.to_string(),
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
            });
        }

        let outcome = self
            .wait_for_request_responses(
                &request_id,
                &request_type,
                start,
                timeout_duration,
                max_expected_responses,
            )
            .await;

        Ok(self.finish_request(
            request_id,
            self.node_id.clone(),
            app_id,
            &request_type,
            start,
            outcome,
        ))
    }

    pub fn aggregate_responses(
        &self,
        request_id: String,
        node_id: String,
        app_id: String,
        request_type: &RequestType,
        responses: Vec<ResponseBody>,
        stats: AggregationStats,
    ) -> ResponseBody {
        let mut combined_response = ResponseBody {
            request_id,
            node_id,
            app_id,
            members: AHashMap::new(),
            socket_ids: Vec::new(),
            sockets_count: 0,
            channels_with_sockets_count: AHashMap::new(),
            exists: false,
            channels: HashSet::new(),
            members_count: 0,
            responses_received: stats.responses_received,
            expected_responses: stats.expected_responses,
            complete: stats.complete,
        };

        if responses.is_empty() {
            return combined_response;
        }

        // Track unique socket IDs to avoid duplicates when aggregating
        let mut unique_socket_ids = HashSet::new();

        for response in responses {
            match request_type {
                RequestType::ChannelMembers => {
                    // Merge members - later responses can overwrite earlier ones with same user_id
                    // This handles the case where a user might be connected to multiple nodes
                    combined_response.members.extend(response.members);
                }

                RequestType::ChannelSockets => {
                    // Collect unique socket IDs across all nodes
                    for socket_id in response.socket_ids {
                        unique_socket_ids.insert(socket_id);
                    }
                }

                RequestType::ChannelSocketsCount => {
                    // Sum socket counts from all nodes
                    combined_response.sockets_count += response.sockets_count;
                }

                RequestType::SocketExistsInChannel => {
                    // If any node reports the socket exists, it exists
                    combined_response.exists = combined_response.exists || response.exists;
                }

                RequestType::TerminateUserConnections => {
                    // If any node successfully terminated connections, mark as success
                    combined_response.exists = combined_response.exists || response.exists;
                }

                RequestType::ForceReconnect => {
                    combined_response.exists = combined_response.exists || response.exists;
                }

                RequestType::TerminateChannelConnections => {
                    combined_response.exists = combined_response.exists || response.exists;
                    combined_response.sockets_count += response.sockets_count;
                }

                RequestType::ChannelsWithSocketsCount => {
                    // FIXED: Actually add the socket counts instead of just inserting 0
                    for (channel, socket_count) in response.channels_with_sockets_count {
                        *combined_response
                            .channels_with_sockets_count
                            .entry(channel)
                            .or_insert(0) += socket_count;
                    }
                }

                RequestType::Sockets => {
                    // Collect unique socket IDs and sum total count
                    for socket_id in response.socket_ids {
                        unique_socket_ids.insert(socket_id);
                    }
                    combined_response.sockets_count += response.sockets_count;
                }

                RequestType::Channels => {
                    // Union of all channels across nodes
                    combined_response.channels.extend(response.channels);
                }

                RequestType::SocketsCount => {
                    // Sum socket counts from all nodes
                    combined_response.sockets_count += response.sockets_count;
                }

                RequestType::ChannelMembersCount => {
                    // FIXED: Actually sum the members count
                    combined_response.members_count += response.members_count;
                }

                RequestType::CountUserConnectionsInChannel => {
                    // Sum connection counts from all nodes
                    combined_response.sockets_count += response.sockets_count;
                }
                RequestType::BatchChannelSocketsCount => {
                    for (channel, count) in response.channels_with_sockets_count {
                        *combined_response
                            .channels_with_sockets_count
                            .entry(channel)
                            .or_insert(0) += count;
                    }
                }

                // Presence replication - no response aggregation needed (broadcast-only)
                RequestType::PresenceMemberJoined => {
                    // These are broadcast-only requests, no response aggregation needed
                }
                RequestType::PresenceMemberLeft => {
                    // These are broadcast-only requests, no response aggregation needed
                }
                RequestType::PresenceMemberUpdated => {
                    // These are broadcast-only requests, no response aggregation needed
                }
                RequestType::Heartbeat => {
                    // These are broadcast-only requests, no response aggregation needed
                }
                RequestType::NodeDead => {
                    // These are broadcast-only requests, no response aggregation needed
                }
                RequestType::PresenceStateSync => {
                    // These are broadcast-only requests, no response aggregation needed
                }
                RequestType::ChannelCountUpdate | RequestType::ChannelCountSync => {
                    // Tier 1A: gossip-only, no response aggregation needed
                }
            }
        }

        // Convert unique socket IDs back to Vec for responses that need it
        if matches!(
            request_type,
            RequestType::ChannelSockets | RequestType::Sockets
        ) {
            combined_response.socket_ids = unique_socket_ids.into_iter().collect();
            // Update sockets_count to reflect unique count only for ChannelSockets
            // RequestType::Sockets keeps the raw sum to distinguish from unique socket IDs
            if matches!(request_type, RequestType::ChannelSockets) {
                combined_response.sockets_count = combined_response.socket_ids.len();
            }
        }

        // Update members_count to reflect actual merged member count
        if matches!(request_type, RequestType::ChannelMembers) {
            combined_response.members_count = combined_response.members.len();
        }

        combined_response
    }

    pub fn validate_aggregated_response(
        &self,
        response: &ResponseBody,
        request_type: &RequestType,
    ) -> Result<()> {
        match request_type {
            RequestType::ChannelSocketsCount | RequestType::SocketsCount
                if response.sockets_count == 0 && !response.socket_ids.is_empty() =>
            {
                warn!("Inconsistent response: sockets_count is 0 but socket_ids is not empty");
            }
            RequestType::ChannelMembersCount
                if response.members_count == 0 && !response.members.is_empty() =>
            {
                warn!("Inconsistent response: members_count is 0 but members map is not empty");
            }
            RequestType::ChannelsWithSocketsCount => {
                let total_from_channels: usize =
                    response.channels_with_sockets_count.values().sum();
                if total_from_channels == 0 && response.sockets_count > 0 {
                    warn!("Inconsistent response: channels show 0 sockets but sockets_count > 0");
                }
            }
            _ => {} // No specific validation needed for other types
        }

        Ok(())
    }

    /// Helper function to track broadcast latency metrics
    pub async fn track_broadcast_latency_if_successful(
        send_result: &Result<()>,
        timestamp_ms: Option<f64>,
        recipient_count: Option<usize>,
        app_id: &str,
        channel: &str,
        metrics_ref: Option<Arc<dyn MetricsInterface + Send + Sync>>,
    ) {
        if send_result.is_ok()
            && let Some(timestamp_ms) = timestamp_ms
        {
            // Only proceed if we have metrics
            if let Some(metrics) = metrics_ref {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos() as f64
                    / 1_000_000.0;
                let latency_ms = (now_ms - timestamp_ms).max(0.0); // Already in milliseconds with microsecond precision

                // Only track metrics if we have a valid recipient count
                if let Some(recipient_count) = recipient_count {
                    metrics.track_broadcast_latency(app_id, channel, recipient_count, latency_ms);
                }
            }
        }
    }

    /// Helper function to calculate local recipient count for broadcasting
    pub async fn get_local_recipient_count(
        &self,
        app_id: &str,
        channel: &str,
        except: Option<&SocketId>,
    ) -> usize {
        // Get recipient count before sending
        let recipient_count = self
            .local_adapter
            .get_channel_socket_count(app_id, channel)
            .await;

        // Adjust for excluded socket
        if except.is_some() && recipient_count > 0 {
            recipient_count - 1
        } else {
            recipient_count
        }
    }

    /// Get dead nodes by checking heartbeat timeouts
    pub async fn get_dead_nodes(&self, dead_node_timeout_ms: u64) -> Vec<String> {
        let now = Instant::now();
        let timeout_duration = Duration::from_millis(dead_node_timeout_ms);

        let heartbeats_guard = self.node_heartbeats.read().await;
        heartbeats_guard
            .iter()
            .filter_map(|(node, last_heartbeat_time)| {
                if now.duration_since(*last_heartbeat_time) > timeout_duration {
                    Some(node.clone())
                } else {
                    None
                }
            })
            .collect()
    }

    /// Remove a dead node from heartbeat tracking and settle pending requests expecting it.
    /// Holds the `node_heartbeats` write lock across settlement so a recovered peer cannot
    /// re-heartbeat and be snapshotted into a new request before this departure finishes.
    pub async fn remove_dead_node(&self, dead_node_id: &str) {
        let mut heartbeats = self.node_heartbeats.write().await;
        if heartbeats.remove(dead_node_id).is_some() {
            self.settle_pending_requests(dead_node_id);
        }
    }

    /// Adds the dead nodes still awaiting cleanup from earlier rounds to
    /// `expired`, the nodes that timed out this round.
    pub async fn with_dead_nodes_awaiting_cleanup(&self, mut expired: Vec<String>) -> Vec<String> {
        let awaiting = self.dead_nodes_awaiting_cleanup.read().await;
        for node in awaiting.iter() {
            if !expired.contains(node) {
                expired.push(node.clone());
            }
        }
        expired
    }

    /// Records the outcome of a cleanup round's election: the leader takes the
    /// round's dead nodes off the awaiting set, a follower keeps them there
    /// until the leader's NodeDead broadcast arrives.
    pub async fn record_dead_node_round(&self, dead_nodes: &[String], is_leader: bool) {
        let mut awaiting = self.dead_nodes_awaiting_cleanup.write().await;
        if is_leader {
            awaiting.retain(|node| !dead_nodes.contains(node));
        } else {
            awaiting.extend(dead_nodes.iter().cloned());
        }
    }

    /// Clean up local presence registry for a dead node (followers only)
    pub async fn cleanup_local_presence_registry(&self, dead_node_id: &str) {
        let mut registry = self.cluster_presence_registry.write().await;

        // O(1) removal of entire node's data
        if let Some(dead_node_data) = registry.remove(dead_node_id) {
            let total_members: usize = dead_node_data
                .values()
                .map(|channel_members| channel_members.len())
                .sum();

            debug!(total_members = total_members, node_id = %dead_node_id, "removed orphaned presence members from dead node");
        }
    }

    /// Determine if this node should be the cleanup leader
    /// Excludes dead nodes from the election pool
    pub async fn is_cleanup_leader(&self, dead_nodes: &[String]) -> bool {
        let heartbeats = self.node_heartbeats.read().await;
        let mut alive_nodes: Vec<String> = heartbeats.keys().cloned().collect();
        alive_nodes.push(self.node_id.clone()); // Include ourselves

        // Remove dead nodes from election pool
        alive_nodes.retain(|node| !dead_nodes.contains(node));

        alive_nodes.sort();
        alive_nodes.first() == Some(&self.node_id)
    }

    /// Handle cleanup for a dead node (called only by elected leader)
    /// Returns the list of orphaned presence members that need broadcast cleanup
    /// Format: Vec<(app_id, channel, user_id, user_info)>
    pub async fn handle_dead_node_cleanup(
        &self,
        dead_node_id: &str,
    ) -> Result<Vec<(String, String, String, Option<sonic_rs::Value>)>> {
        let removed_node_data = {
            let mut registry = self.cluster_presence_registry.write().await;
            registry.remove(dead_node_id)
        };

        // O(1) lookup and removal of entire node's data
        if let Some(dead_node_data) = removed_node_data {
            // Native presence emits one last-leave per user. Compatibility
            // presence additionally needs every connection identity so its
            // typed registry can remove all members owned by the dead node.
            let mut unique_members = ahash::AHashMap::<
                (String, String, String, Option<String>),
                Option<Arc<sonic_rs::Value>>,
            >::new();

            for (channel, sockets) in dead_node_data {
                for (_socket_id, entry) in sockets {
                    let compatibility_connection_id = entry
                        .user_info
                        .as_deref()
                        .and_then(|value| sonic_rs::to_vec(value).ok())
                        .and_then(|value| sonic_rs::from_slice::<PresenceRecord>(&value).ok())
                        .filter(|member| member.client_id == entry.user_id)
                        .map(|member| member.connection_id);
                    let key = (
                        entry.app_id.clone(),
                        channel.clone(),
                        entry.user_id.clone(),
                        compatibility_connection_id,
                    );
                    // Keep user_info from first socket (they should all be the same for same user)
                    unique_members.entry(key).or_insert(entry.user_info);
                }
            }

            // Convert to list format. Entries were just removed from the registry,
            // so the Arc is normally sole-owned and unwraps without a deep clone.
            let cleanup_tasks: Vec<(String, String, String, Option<sonic_rs::Value>)> =
                unique_members
                    .into_iter()
                    .map(|((app_id, channel, user_id, _), user_info)| {
                        let user_info = user_info
                            .map(|info| Arc::try_unwrap(info).unwrap_or_else(|arc| (*arc).clone()));
                        (app_id, channel, user_id, user_info)
                    })
                    .collect();

            debug!(member_count = cleanup_tasks.len(), node_id = %dead_node_id, "found unique presence members to clean up from dead node");

            // Return the list of members that need broadcast cleanup
            Ok(cleanup_tasks)
        } else {
            debug!(node_id = %dead_node_id, "no presence members found for dead node");
            Ok(Vec::new())
        }
    }
    /// Add a presence entry to the cluster registry
    pub async fn add_presence_entry(
        &self,
        node_id: &str,
        channel: &str,
        socket_id: &str,
        user_id: &str,
        app_id: &str,
        user_info: Option<sonic_rs::Value>,
    ) {
        let user_info = user_info.map(Arc::new);
        let mut registry = self.cluster_presence_registry.write().await;
        registry
            .entry(node_id.to_string())
            .or_insert_with(AHashMap::new)
            .entry(channel.to_string())
            .or_insert_with(AHashMap::new)
            .insert(
                socket_id.to_string(),
                PresenceEntry {
                    user_info,
                    node_id: node_id.to_string(),
                    app_id: app_id.to_string(),
                    user_id: user_id.to_string(),
                    socket_id: socket_id.to_string(),
                    sequence_number: self.sequence_counter.fetch_add(1, Ordering::SeqCst),
                },
            );

        debug!(
            user_id = %user_id,
            socket_id = %socket_id,
            channel = %channel,
            node_id = %node_id,
            "added presence entry"
        );
    }

    /// Remove a presence entry from the cluster registry
    pub async fn remove_presence_entry(&self, node_id: &str, channel: &str, socket_id: &str) {
        let mut registry = self.cluster_presence_registry.write().await;
        if let Some(node_data) = registry.get_mut(node_id) {
            if let Some(channel_sockets) = node_data.get_mut(channel) {
                channel_sockets.remove(socket_id);
                if channel_sockets.is_empty() {
                    node_data.remove(channel);
                }
            }
            if node_data.is_empty() {
                registry.remove(node_id);
            }
        }

        debug!(
            socket_id = %socket_id,
            channel = %channel,
            node_id = %node_id,
            "removed presence entry"
        );
    }

    /// Update presence member data in the cluster registry.
    pub async fn update_presence_entry(
        &self,
        node_id: &str,
        channel: &str,
        socket_id: &str,
        user_id: &str,
        app_id: &str,
        user_info: sonic_rs::Value,
    ) {
        let mut registry = self.cluster_presence_registry.write().await;
        let channel_entries = registry
            .entry(node_id.to_string())
            .or_insert_with(AHashMap::new)
            .entry(channel.to_string())
            .or_insert_with(AHashMap::new);

        match channel_entries.get_mut(socket_id) {
            Some(entry) => {
                entry.user_info = Some(Arc::new(user_info));
                entry.sequence_number = self.sequence_counter.fetch_add(1, Ordering::SeqCst);
            }
            None => {
                channel_entries.insert(
                    socket_id.to_string(),
                    PresenceEntry {
                        user_info: Some(Arc::new(user_info)),
                        node_id: node_id.to_string(),
                        app_id: app_id.to_string(),
                        user_id: user_id.to_string(),
                        socket_id: socket_id.to_string(),
                        sequence_number: self.sequence_counter.fetch_add(1, Ordering::SeqCst),
                    },
                );
            }
        }

        debug!(
            user_id = %user_id,
            socket_id = %socket_id,
            channel = %channel,
            node_id = %node_id,
            "updated presence entry"
        );
    }

    /// Get count of active nodes (including ourselves)
    pub async fn get_effective_node_count(&self) -> usize {
        let heartbeats = self.node_heartbeats.read().await;
        heartbeats.len() + 1 // +1 for ourselves
    }

    /// Add a discovered node for testing purposes
    /// This simulates that node discovery has already happened
    pub async fn add_discovered_node_for_test(&self, node_id: String) {
        use std::time::Instant;
        let mut heartbeats = self.node_heartbeats.write().await;
        heartbeats.insert(node_id, Instant::now());
    }
}
