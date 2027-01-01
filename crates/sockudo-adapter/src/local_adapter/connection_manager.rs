use super::helpers::*;
use super::{LocalAdapter, fast_dashmap};
use crate::ConnectionManager;
use ahash::AHashMap as HashMap;
use async_trait::async_trait;
use sockudo_core::app::AppManager;
use sockudo_core::channel::PresenceMemberInfo;
use sockudo_core::error::{Error, Result};
use sockudo_core::namespace::{ChannelSocketSnapshot, Namespace, SocketInitOptions};
use sockudo_core::websocket::{SocketId, WebSocketRef};
use sockudo_protocol::WireFormat;
use sockudo_protocol::messages::{PusherMessage, generate_message_id};
use sockudo_ws::axum_integration::WebSocketWriter;
use std::any::Any;
use std::sync::Arc;
use tracing::{debug, error, info, warn};

pub(super) fn partition_by_append_and_wire_format(
    sockets: Vec<WebSocketRef>,
) -> Vec<(
    (sockudo_protocol::AppendMode, WireFormat),
    Vec<WebSocketRef>,
)> {
    let mut groups: Vec<(
        (sockudo_protocol::AppendMode, WireFormat),
        Vec<WebSocketRef>,
    )> = Vec::new();
    for socket in sockets {
        let key = (socket.append_mode, socket.wire_format);
        match groups.iter_mut().find(|(existing, _)| *existing == key) {
            Some((_, bucket)) => bucket.push(socket),
            None => groups.push((key, vec![socket])),
        }
    }
    groups
}

/// V1 fanout targets: the channel's shared snapshot when it can be used
/// directly, otherwise references resolved for this publish.
pub(super) enum V1Targets {
    Shared(Arc<ChannelSocketSnapshot>),
    Owned(Vec<WebSocketRef>),
}

impl V1Targets {
    pub(super) fn sockets(&self) -> &[WebSocketRef] {
        match self {
            Self::Shared(snapshot) => &snapshot.v1,
            Self::Owned(sockets) => sockets,
        }
    }
}

/// Resolve the V1 and V2 targets of a publish. V1 targets from a shared
/// snapshot still contain `except`; the V1 send skips it. V2 targets are owned
/// because the V2 path filters them in place.
pub(super) async fn resolve_channel_targets(
    namespace: &Namespace,
    channel: &str,
    except: Option<&SocketId>,
) -> Result<(V1Targets, Vec<WebSocketRef>)> {
    if let Some(user_id) = sockudo_core::utils::server_to_user_channel_id(channel) {
        let mut v1 = Vec::new();
        let mut v2 = Vec::new();
        for socket in namespace.get_user_sockets(user_id)? {
            if except == Some(socket.get_socket_id_sync()) {
                continue;
            }
            if socket.get_authenticated_user_id().await.as_deref() != Some(user_id) {
                continue;
            }
            if socket.protocol_version == sockudo_protocol::ProtocolVersion::V1 {
                v1.push(socket);
            } else {
                v2.push(socket);
            }
        }
        return Ok((V1Targets::Owned(v1), v2));
    }
    let v1_allowed = !sockudo_core::utils::is_user_limited_channel(channel);
    if let Some(snapshot) = namespace.channel_socket_snapshot(channel) {
        let v2 = snapshot
            .v2
            .iter()
            .filter(|socket| except != Some(socket.get_socket_id_sync()))
            .cloned()
            .collect();
        let v1 = if v1_allowed {
            V1Targets::Shared(snapshot)
        } else {
            V1Targets::Owned(Vec::new())
        };
        return Ok((v1, v2));
    }
    let (v1, v2) = namespace.get_matching_channel_socket_refs_partitioned_except(channel, except);
    let v1 = if v1_allowed { v1 } else { Vec::new() };
    Ok((V1Targets::Owned(v1), v2))
}

async fn send_v2_append_mode_groups(
    adapter: &LocalAdapter,
    message: PusherMessage,
    sockets: Vec<WebSocketRef>,
) -> Result<()> {
    for ((append_mode, wire_format), sockets) in partition_by_append_and_wire_format(sockets) {
        let mode_message = crate::v2_broadcast::apply_append_mode(message.clone(), append_mode);
        let prepared = crate::v2_broadcast::prepare_v2_message(mode_message, wire_format)?;
        adapter.send_prepared(&sockets, None, &prepared.payload, prepared.wire_format);
    }
    Ok(())
}

#[cfg(feature = "delta")]
async fn send_v2_append_mode_groups_with_compression(
    adapter: &LocalAdapter,
    channel: &str,
    message: PusherMessage,
    sockets: Vec<WebSocketRef>,
    delta_compression: Arc<sockudo_delta::DeltaCompressionManager>,
    channel_settings: Option<&sockudo_delta::ChannelDeltaSettings>,
) -> Result<()> {
    for ((append_mode, wire_format), sockets) in partition_by_append_and_wire_format(sockets) {
        let mode_message = crate::v2_broadcast::apply_append_mode(message.clone(), append_mode);
        let prepared = crate::v2_broadcast::prepare_v2_message(mode_message, wire_format)?;
        let v2_event_name = prepared.message.event.as_deref().unwrap_or("").to_string();
        LocalAdapter::log_send_errors(
            adapter
                .send_messages_with_compression(
                    sockets,
                    prepared,
                    channel,
                    &v2_event_name,
                    crate::connection_manager::CompressionParams {
                        delta_compression: Arc::clone(&delta_compression),
                        channel_settings,
                        envelope: None,
                    },
                )
                .await,
        );
    }
    Ok(())
}

#[async_trait]
impl ConnectionManager for LocalAdapter {
    async fn init(&self) {
        info!("Initializing local adapter");
    }

    async fn get_namespace(&self, app_id: &str) -> Option<Arc<Namespace>> {
        self.existing_namespace(app_id)
    }

    async fn add_socket(
        &self,
        socket_id: SocketId,
        socket: WebSocketWriter,
        app_id: &str,
        app_manager: Arc<dyn AppManager + Send + Sync>,
        buffer_config: sockudo_core::websocket::WebSocketBufferConfig,
        protocol_version: sockudo_protocol::ProtocolVersion,
        wire_format: sockudo_protocol::WireFormat,
        echo_messages: bool,
        append_mode: sockudo_protocol::AppendMode,
    ) -> Result<()> {
        debug!(socket_id = %socket_id, app_id = %app_id, "local adapter add_socket adding socket");
        let namespace = self.get_or_create_namespace(app_id).await;
        let socket_id_clone = socket_id;
        namespace
            .add_socket(
                socket_id,
                socket,
                app_manager,
                SocketInitOptions {
                    buffer_config,
                    protocol_version,
                    wire_format,
                    echo_messages,
                    append_mode,
                },
            )
            .await?;
        debug!(socket_id = %socket_id_clone, app_id = %app_id, "local adapter add_socket added socket");
        Ok(())
    }

    // Updated to return WebSocketRef instead of Arc<Mutex<WebSocket>>
    async fn get_connection(&self, socket_id: &SocketId, app_id: &str) -> Option<WebSocketRef> {
        debug!(socket_id = %socket_id, app_id = %app_id, "local adapter get_connection looking for socket");
        let result = self
            .existing_namespace(app_id)
            .and_then(|namespace| namespace.get_connection(socket_id));
        debug!(socket_id = %socket_id, app_id = %app_id, found = result.is_some(), "local adapter get_connection result");
        result
    }

    async fn remove_connection(&self, socket_id: &SocketId, app_id: &str) -> Result<()> {
        if let Some(namespace) = self.namespaces.get(app_id) {
            namespace.remove_connection(socket_id);
            Ok(())
        } else {
            Err(Error::Connection("Namespace not found".to_string()))
        }
    }

    async fn send_message(
        &self,
        app_id: &str,
        socket_id: &SocketId,
        message: PusherMessage,
    ) -> Result<()> {
        let connection = self
            .get_connection(socket_id, app_id)
            .await
            .ok_or_else(|| Error::Connection("Connection not found".to_string()))?;

        match connection.protocol_version {
            sockudo_protocol::ProtocolVersion::V2 => {
                let mut rewritten =
                    crate::v2_broadcast::apply_append_mode(message, connection.append_mode);
                if Self::should_assign_v2_message_id(&rewritten) {
                    rewritten.message_id = Some(generate_message_id());
                }
                rewritten.rewrite_prefix(sockudo_protocol::ProtocolVersion::V2);
                connection.send_message(&rewritten)
            }
            sockudo_protocol::ProtocolVersion::V1 => match Self::v1_compatible_message(&message) {
                Some(v1_msg) => connection.send_message(&v1_msg),
                None => Ok(()),
            },
        }
    }

    async fn send(
        &self,
        channel: &str,
        message: PusherMessage,
        except: Option<&SocketId>,
        app_id: &str,
        _start_time_ms: Option<f64>,
    ) -> Result<()> {
        debug!(
            channel = %channel,
            event = message.event.as_deref(),
            has_data = message.data.is_some(),
            has_extras = message.extras.is_some(),
            has_idempotency_key = message.idempotency_key.is_some(),
            "Sending message to channel"
        );

        // Check if delta compression is available (lock-free read via OnceLock)
        #[cfg(feature = "delta")]
        {
            let delta_compression = self.delta_compression.get();
            let app_manager = self.app_manager.get();

            if let (Some(delta_compression), Some(app_manager)) = (delta_compression, app_manager) {
                // Get app config to check for channel-specific delta settings
                if let Ok(Some(app)) = app_manager.find_by_id(app_id).await {
                    // Get channel-specific delta compression settings
                    let channel_settings = app
                        .channel_delta_compression_ref()
                        .and_then(|map| map.get(channel))
                        .and_then(|config| {
                            use sockudo_delta::ChannelDeltaConfig;
                            match config {
                                ChannelDeltaConfig::Full(settings) => Some(settings.clone()),
                                _ => None,
                            }
                        });

                    // Use compression-aware sending if we have settings with conflation key
                    if channel_settings
                        .as_ref()
                        .and_then(|s| s.conflation_key.as_ref())
                        .is_some()
                    {
                        return self
                            .send_with_compression(
                                channel,
                                message,
                                except,
                                app_id,
                                _start_time_ms,
                                crate::connection_manager::CompressionParams {
                                    delta_compression: Arc::clone(delta_compression),
                                    channel_settings: channel_settings.as_ref(),
                                    envelope: None,
                                },
                            )
                            .await;
                    }
                }
            }
        }

        // Fall back to regular sending without delta compression
        let Some(namespace) = self.get_namespace(app_id).await else {
            return Ok(());
        };

        let (v1_targets, v2_target_sockets) =
            resolve_channel_targets(&namespace, channel, except).await?;

        if !is_v2_only_protocol_event(&message) {
            self.send_to_v1_sockets(v1_targets.sockets(), except, &message)?;
        }

        // Gated sockets are buffered before subscription predicates run: a
        // socket mid-subscribe has joined the channel but may not have its
        // subscription view yet, and the predicates would drop it. The gate
        // drain applies the predicates once the view is installed.
        let mut filtered_socket_refs = v2_target_sockets;
        self.split_rewind_gated_sockets_in_place(channel, &message, &mut filtered_socket_refs)
            .await;
        self.filter_v2_sockets_in_place(
            channel,
            &message,
            &mut filtered_socket_refs,
            except,
            &namespace,
        );

        send_v2_append_mode_groups(self, message, filtered_socket_refs).await?;

        Ok(())
    }

    #[cfg(feature = "delta")]
    async fn send_with_compression(
        &self,
        channel: &str,
        message: PusherMessage,
        except: Option<&SocketId>,
        app_id: &str,
        _start_time_ms: Option<f64>,
        compression: crate::connection_manager::CompressionParams<'_>,
    ) -> Result<()> {
        let delta_compression = compression.delta_compression;
        let channel_settings = compression.channel_settings;
        debug!(
            channel = %channel,
            event = message.event.as_deref(),
            has_data = message.data.is_some(),
            has_extras = message.extras.is_some(),
            has_idempotency_key = message.idempotency_key.is_some(),
            "Sending message to channel with compression support"
        );

        let Some(namespace) = self.get_namespace(app_id).await else {
            return Ok(());
        };

        let (v1_targets, v2_target_sockets) =
            resolve_channel_targets(&namespace, channel, except).await?;

        if !is_v2_annotation_protocol_event(&message) {
            self.send_to_v1_sockets(v1_targets.sockets(), except, &message)?;
        }

        // Buffer gated sockets before subscription predicates; see `send`.
        let mut filtered_socket_refs = v2_target_sockets;
        filtered_socket_refs
            .retain(|socket| socket.protocol_version == sockudo_protocol::ProtocolVersion::V2);
        self.split_rewind_gated_sockets_in_place(channel, &message, &mut filtered_socket_refs)
            .await;
        self.filter_v2_sockets_strict_in_place(
            channel,
            &message,
            &mut filtered_socket_refs,
            except,
            &namespace,
        );

        let message = self.maybe_strip_tags(message, channel_settings);

        send_v2_append_mode_groups_with_compression(
            self,
            channel,
            message,
            filtered_socket_refs,
            delta_compression,
            channel_settings,
        )
        .await?;

        Ok(())
    }

    async fn get_channel_members(
        &self,
        app_id: &str,
        channel: &str,
    ) -> Result<HashMap<String, PresenceMemberInfo>> {
        let mut members = match self.existing_namespace(app_id) {
            Some(namespace) => namespace.get_channel_members(channel),
            None => Ok(HashMap::new()),
        }?;

        let channel_key = pending_presence_channel_key(app_id, channel);
        if let Some(index) = self.pending_presence_by_channel.get(&channel_key) {
            for pending_key in index.iter() {
                let Some(pending) = self.pending_presence_members.get(pending_key.key()) else {
                    continue;
                };
                members
                    .entry(pending.member.user_id.clone())
                    .or_insert_with(|| pending.member.clone());
            }
        }

        Ok(members)
    }

    async fn get_channel_sockets(&self, app_id: &str, channel: &str) -> Result<Vec<SocketId>> {
        Ok(self
            .existing_namespace(app_id)
            .map(|namespace| namespace.get_channel_sockets(channel))
            .unwrap_or_default())
    }

    async fn remove_channel(&self, app_id: &str, channel: &str) {
        // MEMORY LEAK FIX: Clear filter index entries for this channel
        // This must happen before removing the channel from namespace
        #[cfg(feature = "tag-filtering")]
        self.filter_index.clear_channel(channel);

        let namespace = self.get_or_create_namespace(app_id).await;
        namespace.remove_channel(channel);

        if namespace.sockets.is_empty()
            && namespace.channels.is_empty()
            && namespace.users.is_empty()
        {
            self.namespaces.remove(app_id);
            debug!(app_id = %app_id, "removed empty namespace after channel removal");
        }
    }

    async fn is_in_channel(
        &self,
        app_id: &str,
        channel: &str,
        socket_id: &SocketId,
    ) -> Result<bool> {
        Ok(self
            .existing_namespace(app_id)
            .is_some_and(|namespace| namespace.is_in_channel(channel, socket_id)))
    }

    async fn get_user_sockets(&self, user_id: &str, app_id: &str) -> Result<Vec<WebSocketRef>> {
        match self.existing_namespace(app_id) {
            Some(namespace) => namespace.get_user_sockets(user_id),
            None => Ok(Vec::new()),
        }
    }

    async fn cleanup_connection(&self, app_id: &str, ws: WebSocketRef) {
        let namespace = self.get_or_create_namespace(app_id).await;
        namespace.cleanup_connection(ws).await;

        if namespace.sockets.is_empty()
            && namespace.channels.is_empty()
            && namespace.users.is_empty()
        {
            self.namespaces.remove(app_id);
            debug!(app_id = %app_id, "removed empty namespace");
        }
    }

    async fn terminate_connection(&self, app_id: &str, user_id: &str) -> Result<()> {
        let namespace = self.get_or_create_namespace(app_id).await;
        if let Err(e) = namespace.terminate_user_connections(user_id).await {
            error!(error = %e, "failed to terminate adapter");
        }
        Ok(())
    }

    async fn add_channel_to_sockets(&self, app_id: &str, channel: &str, socket_id: &SocketId) {
        let namespace = self.get_or_create_namespace(app_id).await;
        namespace.add_channel_to_socket(channel, socket_id);
    }

    async fn get_channel_socket_count_info(
        &self,
        app_id: &str,
        channel: &str,
    ) -> crate::connection_manager::ChannelSocketCount {
        crate::connection_manager::ChannelSocketCount {
            count: self.get_channel_socket_count(app_id, channel).await,
            complete: true,
        }
    }

    async fn get_channel_socket_count(&self, app_id: &str, channel: &str) -> usize {
        self.existing_namespace(app_id)
            .map(|namespace| namespace.get_channel_socket_count(channel))
            .unwrap_or(0)
    }

    async fn add_to_channel(
        &self,
        app_id: &str,
        channel: &str,
        socket_id: &SocketId,
    ) -> Result<(bool, bool)> {
        let t_start = std::time::Instant::now();
        let t_before_ns = t_start.elapsed().as_micros();
        let namespace = self.get_or_create_namespace(app_id).await;
        let t_after_ns = t_start.elapsed().as_micros();

        let t_before_add = t_start.elapsed().as_micros();
        let result = namespace.add_channel_to_socket(channel, socket_id);
        let t_after_add = t_start.elapsed().as_micros();

        debug!(
            channel = %channel,
            socket_id = %socket_id,
            total_us = t_after_add,
            get_ns_us = t_after_ns - t_before_ns,
            add_us = t_after_add - t_before_add,
            "perf local add_to_channel"
        );

        Ok(result)
    }

    async fn remove_from_channel(
        &self,
        app_id: &str,
        channel: &str,
        socket_id: &SocketId,
    ) -> Result<(bool, bool)> {
        let namespace = self.get_or_create_namespace(app_id).await;

        // Clean up the filter index even if the socket was already removed
        // from the namespace during disconnect cleanup.
        #[cfg(feature = "tag-filtering")]
        self.filter_index
            .remove_socket_all_filters(channel, *socket_id);

        #[cfg(feature = "tag-filtering")]
        if let Some(socket_ref) = namespace.sockets.get(socket_id) {
            socket_ref.channel_state.remove(channel);
        }

        Ok(namespace.remove_channel_from_socket(channel, socket_id))
    }

    async fn get_presence_member(
        &self,
        app_id: &str,
        channel: &str,
        socket_id: &SocketId,
    ) -> Option<PresenceMemberInfo> {
        let namespace = self.get_or_create_namespace(app_id).await;
        namespace.get_presence_member(channel, socket_id)
    }

    async fn update_presence_member(
        &self,
        app_id: &str,
        channel: &str,
        socket_id: &SocketId,
        user_info: sonic_rs::Value,
    ) -> Result<Option<PresenceMemberInfo>> {
        let namespace = self.get_or_create_namespace(app_id).await;
        Ok(namespace
            .update_presence_member(channel, socket_id, user_info)
            .await)
    }

    async fn mark_presence_member_pending(
        &self,
        app_id: &str,
        channel: &str,
        user_id: &str,
        socket_id: &str,
        user_info: Option<sonic_rs::Value>,
        generation: u64,
    ) -> Result<()> {
        let pending_key = pending_presence_key(app_id, channel, user_id);
        self.pending_presence_members.insert(
            pending_key.clone(),
            PendingPresenceMember {
                member: PresenceMemberInfo {
                    user_id: user_id.to_string(),
                    user_info,
                },
                socket_id: socket_id.to_string(),
                generation,
            },
        );
        self.pending_presence_by_channel
            .entry(pending_presence_channel_key(app_id, channel))
            .or_insert_with(|| Arc::new(fast_dashmap()))
            .insert(pending_key, ());
        Ok(())
    }

    async fn cancel_pending_presence_member(
        &self,
        app_id: &str,
        channel: &str,
        user_id: &str,
    ) -> Result<Option<String>> {
        let pending_key = pending_presence_key(app_id, channel, user_id);
        let removed = self
            .pending_presence_members
            .remove(&pending_key)
            .map(|(_, pending)| pending.socket_id);
        self.remove_pending_presence_index_entry(app_id, channel, &pending_key);
        Ok(removed)
    }

    async fn remove_pending_presence_member(
        &self,
        app_id: &str,
        channel: &str,
        user_id: &str,
        generation: u64,
    ) -> Result<Option<PresenceMemberInfo>> {
        let key = pending_presence_key(app_id, channel, user_id);
        let removed = self
            .pending_presence_members
            .remove_if(&key, |_, pending| pending.generation == generation)
            .map(|(_, pending)| pending.member);
        if removed.is_some() {
            self.remove_pending_presence_index_entry(app_id, channel, &key);
        }
        Ok(removed)
    }

    async fn terminate_user_connections(&self, app_id: &str, user_id: &str) -> Result<()> {
        let namespace = self.get_or_create_namespace(app_id).await;
        if let Err(e) = namespace.terminate_user_connections(user_id).await {
            error!(error = %e, "failed to terminate user connections");
        }
        Ok(())
    }

    async fn terminate_channel_connections(&self, app_id: &str, channel: &str) -> Result<usize> {
        Ok(match self.existing_namespace(app_id) {
            Some(namespace) => namespace.terminate_channel_connections(channel).await,
            None => 0,
        })
    }

    async fn force_reconnect_user(&self, app_id: &str, user_id: &str) -> Result<()> {
        let namespace = self.get_or_create_namespace(app_id).await;
        if let Err(e) = namespace.force_reconnect_user_connections(user_id).await {
            warn!(error = %e, "failed to force reconnect user connections");
        }
        Ok(())
    }

    // Updated to use WebSocketRef
    async fn add_user(&self, ws_ref: WebSocketRef) -> Result<()> {
        // Get app_id using WebSocketRef async method
        let app_id = {
            let ws_guard = ws_ref.inner.lock().await;
            ws_guard.state.get_app_id()
        };
        let namespace = self.get_or_create_namespace(&app_id).await;
        namespace.add_user(ws_ref).await
    }

    // Updated to use WebSocketRef
    async fn remove_user(&self, ws_ref: WebSocketRef) -> Result<()> {
        // Get app_id using WebSocketRef async method
        let app_id = {
            let ws_guard = ws_ref.inner.lock().await;
            ws_guard.state.get_app_id()
        };
        match self.existing_namespace(&app_id) {
            Some(namespace) => namespace.remove_user(ws_ref).await,
            None => Ok(()),
        }
    }

    async fn remove_user_socket(
        &self,
        user_id: &str,
        socket_id: &SocketId,
        app_id: &str,
    ) -> Result<()> {
        match self.existing_namespace(app_id) {
            Some(namespace) => namespace.remove_user_socket(user_id, socket_id),
            None => Ok(()),
        }
    }

    async fn count_user_connections_in_channel(
        &self,
        user_id: &str,
        app_id: &str,
        channel: &str,
        excluding_socket: Option<&SocketId>,
    ) -> Result<usize> {
        match self.existing_namespace(app_id) {
            Some(namespace) => {
                namespace.count_user_connections_in_channel(user_id, channel, excluding_socket)
            }
            None => Ok(0),
        }
    }

    async fn get_channels_with_socket_count(&self, app_id: &str) -> Result<HashMap<String, usize>> {
        match self.existing_namespace(app_id) {
            Some(namespace) => namespace.get_channels_with_socket_count().await,
            None => Ok(HashMap::new()),
        }
    }

    async fn get_sockets_count(&self, app_id: &str) -> Result<usize> {
        if let Some(namespace) = self.namespaces.get(app_id) {
            let count = namespace.sockets.len();
            Ok(count)
        } else {
            Ok(0) // No namespace means no sockets
        }
    }

    async fn get_all_connections(&self, app_id: &str) -> Result<Vec<SocketId>> {
        Ok(LocalAdapter::get_all_connections(self, app_id).await)
    }

    async fn get_namespaces(&self) -> Result<Vec<(String, Arc<Namespace>)>> {
        Ok(self
            .namespaces
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect())
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    async fn check_health(&self) -> Result<()> {
        // Local adapter is always healthy since it's in-memory
        Ok(())
    }

    fn get_node_id(&self) -> String {
        // Local adapter doesn't have a node ID concept (single node)
        "local".to_string()
    }

    fn as_horizontal_adapter(
        &self,
    ) -> Option<&dyn crate::connection_manager::HorizontalAdapterInterface> {
        // Local adapter doesn't support horizontal scaling
        None
    }
}

#[cfg(all(test, feature = "delta"))]
mod tests {
    use super::partition_by_append_and_wire_format;
    use crate::local_adapter::tests::socket_pair::{create_ws_pair, socket_ref};
    use sockudo_protocol::{AppendMode, WireFormat};
    use std::collections::HashSet;

    #[tokio::test]
    async fn partitions_by_append_mode_and_wire_format_without_loss() {
        let (json_full_writer, _json_full_client) = create_ws_pair().await;
        let (json_delta_writer, _json_delta_client) = create_ws_pair().await;
        let (msgpack_writer, _msgpack_client) = create_ws_pair().await;

        let json_full = socket_ref(json_full_writer, WireFormat::Json, AppendMode::Full);
        let json_delta = socket_ref(json_delta_writer, WireFormat::Json, AppendMode::Delta);
        let msgpack_full = socket_ref(msgpack_writer, WireFormat::MessagePack, AppendMode::Full);

        let expected: HashSet<_> = [
            json_full.socket_id,
            json_delta.socket_id,
            msgpack_full.socket_id,
        ]
        .into_iter()
        .collect();

        let groups = partition_by_append_and_wire_format(vec![
            json_full.clone(),
            json_delta.clone(),
            msgpack_full.clone(),
        ]);

        assert_eq!(groups.len(), 3, "one bucket per (append mode, wire format)");
        let mut seen = HashSet::new();
        for ((append_mode, wire_format), sockets) in groups {
            assert_eq!(sockets.len(), 1, "no socket may be duplicated or merged");
            assert_eq!(
                (append_mode, wire_format),
                (sockets[0].append_mode, sockets[0].wire_format),
                "bucket key must match its contents"
            );
            seen.insert(sockets[0].socket_id);
        }
        assert_eq!(seen, expected, "every socket must appear exactly once");
    }
}
