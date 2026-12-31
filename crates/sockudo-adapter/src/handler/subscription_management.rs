// src/adapter/handler/subscription_management.rs
use super::ConnectionHandler;
use super::annotations::clipped_contributor_count;
use super::types::*;
use crate::channel_manager::ChannelManager;
use crate::channel_manager::JoinResponse;
use sockudo_core::annotations::AnnotationProjectionsForChannelRequest;
use sockudo_core::app::App;
use sockudo_core::channel::{ChannelType, PresenceMemberInfo};
use sockudo_core::error::Result;
#[cfg(test)]
use sockudo_core::history::HistoryItem;
use sockudo_core::history::{HistoryDirection, HistoryReadRequest, now_ms};
#[cfg(feature = "delta")]
use sockudo_delta::DeltaCompressionManager;

use ahash::AHashMap;
use sockudo_core::utils::is_cache_channel;
use sockudo_core::websocket::SocketId;
use sockudo_protocol::ProtocolVersion;
use sockudo_protocol::messages::{
    AnnotationSummaryEnvelope, MESSAGE_SUMMARY_EVENT_NAME, MessageData, MessageExtras,
    MessageSummaryData, PresenceData, PusherMessage,
};
use sonic_rs::{JsonValueMutTrait, Value};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Instant;
use tracing::info;

#[derive(Debug, Clone)]
pub struct SubscriptionResult {
    pub success: bool,
    pub auth_error: Option<String>,
    pub member: Option<PresenceMember>,
    pub channel_connections: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct PresenceMember {
    pub user_id: String,
    pub user_info: Value,
}

impl ConnectionHandler {
    pub async fn execute_subscription(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        request: &SubscriptionRequest,
        is_authenticated: bool,
    ) -> Result<SubscriptionResult> {
        let t_start = std::time::Instant::now();

        let t_before_msg_create = t_start.elapsed().as_micros();
        let temp_message = PusherMessage {
            channel: Some(request.channel.clone()),
            event: Some("pusher:subscribe".to_string()),
            data: Some(MessageData::Json(sonic_rs::json!({
                "channel": request.channel,
                "auth": request.auth,
                "channel_data": request.channel_data
            }))),
            name: None,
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
        let t_after_msg_create = t_start.elapsed().as_micros();

        // Fast-path for LocalAdapter: lock-free subscription
        let subscription_result = if let Some(ref local_adapter) = self.local_adapter {
            // Only use fast-path for non-presence channels and when authenticated (or public channel)
            let t_before_channel_type = t_start.elapsed().as_micros();
            let channel_type = ChannelType::from_name(&request.channel);
            let t_after_channel_type = t_start.elapsed().as_micros();

            let requires_auth = channel_type.requires_authentication()
                || sockudo_core::utils::channel_requires_authentication(&request.channel)
                || sockudo_core::utils::is_server_to_user_channel(&request.channel);
            let can_use_fast_path =
                channel_type != ChannelType::Presence && (!requires_auth || is_authenticated);

            if can_use_fast_path {
                let t_before_fast = t_start.elapsed().as_micros();

                // Try fast path with multiple retries for race conditions
                // In burst scenarios, sockets may not be immediately visible in the namespace
                let mut fast_result =
                    local_adapter.join_channel_fast(&app_config.id, &request.channel, socket_id);

                // Retry up to 3 times with brief yields if socket not found
                let mut retry_count = 0;
                while fast_result.is_none() && retry_count < 3 {
                    tokio::task::yield_now().await;
                    fast_result = local_adapter.join_channel_fast(
                        &app_config.id,
                        &request.channel,
                        socket_id,
                    );
                    retry_count += 1;
                }

                match fast_result {
                    Some((channel_connections, _newly_subscribed, activated_locally)) => {
                        let t_after_fast = t_start.elapsed().as_micros();
                        tracing::debug!(
                            socket_id = %socket_id,
                            channel = %request.channel,
                            total_us = t_after_fast - t_before_fast,
                            channel_type_us = t_after_channel_type - t_before_channel_type,
                            "subscription fast path"
                        );
                        JoinResponse {
                            success: true,
                            channel_connections: Some(channel_connections),
                            activated_locally,
                            member: None,
                            auth_error: None,
                            error_message: None,
                            error_code: None,
                            _type: None,
                        }
                    }
                    None => {
                        // Fast-path failed (socket not found), fall back to normal path
                        let t_before_fallback = t_start.elapsed().as_micros();
                        tracing::debug!(
                            socket_id = %socket_id,
                            channel = %request.channel,
                            fallback_at_us = t_before_fallback,
                            "subscription fast path fallback"
                        );
                        let result = ChannelManager::subscribe_local(
                            &self.connection_manager,
                            &socket_id.to_string(),
                            &temp_message,
                            &request.channel,
                            is_authenticated,
                            &app_config.id,
                        )
                        .await?;
                        let t_after_fallback = t_start.elapsed().as_micros();
                        tracing::debug!(
                            socket_id = %socket_id,
                            channel = %request.channel,
                            fallback_time_us = t_after_fallback - t_before_fallback,
                            "subscription fallback path done"
                        );
                        result
                    }
                }
            } else {
                // Can't use fast-path for presence channels, use normal path
                let t_before_normal = t_start.elapsed().as_micros();
                let result = ChannelManager::subscribe_local(
                    &self.connection_manager,
                    &socket_id.to_string(),
                    &temp_message,
                    &request.channel,
                    is_authenticated,
                    &app_config.id,
                )
                .await?;
                let t_after_normal = t_start.elapsed().as_micros();
                tracing::debug!(
                    socket_id = %socket_id,
                    channel = %request.channel,
                    reason = "presence",
                    total_us = t_after_normal - t_before_normal,
                    "subscription normal path"
                );
                result
            }
        } else {
            // No LocalAdapter, use normal path (Redis, NATS, etc.)
            let t_before_redis = t_start.elapsed().as_micros();
            let result = ChannelManager::subscribe_local(
                &self.connection_manager,
                &socket_id.to_string(),
                &temp_message,
                &request.channel,
                is_authenticated,
                &app_config.id,
            )
            .await?;
            let t_after_redis = t_start.elapsed().as_micros();
            tracing::debug!(
                socket_id = %socket_id,
                channel = %request.channel,
                total_us = t_after_redis - t_before_redis,
                "subscription horizontal adapter path"
            );
            result
        };

        let t_after_channel_mgr = t_start.elapsed().as_micros();

        // Note: Filter storage is handled in update_connection_subscription_state() below
        // to avoid duplicate storage and expensive clones

        // Track subscription metrics if successful
        let t_before_metrics = t_start.elapsed().as_micros();
        if subscription_result.success
            && let Some(ref metrics) = self.metrics
        {
            let channel_type = ChannelType::from_name(&request.channel);
            let channel_type_str = channel_type.as_str();

            // Mark subscription metric
            {
                metrics.mark_channel_subscription(&app_config.id, channel_type_str);
            }

            // Per-pod gauge: count this channel only on the first local subscriber.
            if subscription_result.activated_locally {
                metrics.mark_channel_activated(&app_config.id, channel_type_str);
            }
        }
        let t_after_metrics = t_start.elapsed().as_micros();

        // Private/presence channel auth satisfies the user auth timeout requirement.
        if subscription_result.success
            && (ChannelType::from_name(&request.channel).requires_authentication()
                || sockudo_core::utils::channel_requires_authentication(&request.channel))
            && let Err(e) = self
                .clear_user_authentication_timeout(&app_config.id, socket_id)
                .await
        {
            tracing::warn!(
                socket_id = %socket_id,
                error = %e,
                "failed to clear user auth timeout"
            );
        }

        let total = t_start.elapsed().as_micros();
        tracing::debug!(
            socket_id = %socket_id,
            channel = %request.channel,
            total_us = total,
            msg_create_us = t_after_msg_create - t_before_msg_create,
            channel_mgr_us = t_after_channel_mgr - t_after_msg_create,
            metrics_us = t_after_metrics - t_before_metrics,
            "execute subscription perf"
        );

        // Convert the channel manager result to our result type
        Ok(SubscriptionResult {
            success: subscription_result.success,
            auth_error: subscription_result.auth_error,
            member: subscription_result.member.map(|m| PresenceMember {
                user_id: m.user_id.to_string(),
                user_info: m.user_info,
            }),
            channel_connections: subscription_result.channel_connections,
        })
    }

    pub async fn handle_post_subscription(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        request: &SubscriptionRequest,
        subscription_result: &SubscriptionResult,
        attach_serial: Option<u64>,
    ) -> Result<()> {
        let channel_type = ChannelType::from_name(&request.channel);
        if request.rewind.is_some() {
            self.update_connection_subscription_state(
                socket_id,
                app_config,
                request,
                subscription_result,
            )
            .await?;

            match channel_type {
                ChannelType::Presence => {
                    self.handle_presence_subscription_success(
                        socket_id,
                        app_config,
                        request,
                        subscription_result,
                        attach_serial,
                    )
                    .await?;
                }
                _ => {
                    self.send_subscription_succeeded(
                        socket_id,
                        app_config,
                        &request.channel,
                        None,
                        attach_serial,
                    )
                    .await?;
                }
            }

            self.rewind_subscription(socket_id, app_config, request)
                .await?;
        } else {
            // CRITICAL: Send subscription success to client FIRST (before any other work)
            // This ensures the client gets immediate feedback
            match channel_type {
                ChannelType::Presence => {
                    // For presence, we need member list first, so can't optimize this path easily
                    self.handle_presence_subscription_success(
                        socket_id,
                        app_config,
                        request,
                        subscription_result,
                        attach_serial,
                    )
                    .await?;
                }
                _ => {
                    // For non-presence channels, send success immediately
                    self.send_subscription_succeeded(
                        socket_id,
                        app_config,
                        &request.channel,
                        None,
                        attach_serial,
                    )
                    .await?;
                }
            }

            // Update connection state AFTER sending response (non-critical for client acknowledgment)
            self.update_connection_subscription_state(
                socket_id,
                app_config,
                request,
                subscription_result,
            )
            .await?;

            if attach_serial.is_some() && !self.recovery_owns_gate(socket_id, &request.channel) {
                self.drain_attach_gate(socket_id, app_config, &request.channel)
                    .await?;
            }
        }

        // Apply per-subscription delta settings if provided
        // This allows clients to negotiate delta compression on a per-channel basis
        #[cfg(feature = "delta")]
        {
            self.apply_subscription_delta_settings(
                socket_id,
                &app_config.id,
                &request.channel,
                &request.delta,
            )
            .await;

            // Send delta compression cache sync if enabled for this socket and channel
            tracing::debug!(
                socket_id = %socket_id,
                channel = %request.channel,
                "calling send_delta_cache_sync_if_needed"
            );
            self.send_delta_cache_sync_if_needed(socket_id, app_config, &request.channel)
                .await?;
            tracing::debug!(
                socket_id = %socket_id,
                channel = %request.channel,
                "send_delta_cache_sync_if_needed completed"
            );
        }

        if let Err(e) = self
            .send_subscription_count_notifications(app_config, &request.channel)
            .await
        {
            tracing::warn!(
                channel = %request.channel,
                error = %e,
                "failed to emit subscription count notifications"
            );
        }

        // Handle cache channels
        if !sockudo_core::utils::is_meta_channel(&request.channel)
            && is_cache_channel(&request.channel)
        {
            self.send_missed_cache_if_exists(&app_config.id, socket_id, &request.channel)
                .await?;
        }

        // signin user_id takes precedence; fall back to presence channel_data user_id
        let user_id = self
            .get_user_id_for_socket(socket_id, app_config)
            .await
            .ok()
            .flatten()
            .or_else(|| {
                subscription_result
                    .member
                    .as_ref()
                    .map(|m| m.user_id.clone())
            });

        info!(
            app_id = %app_config.id,
            socket_id = %socket_id,
            channel = %request.channel,
            channel_type = %channel_type.as_str(),
            user_id = user_id.as_deref().unwrap_or(""),
            channel_connections = subscription_result.channel_connections.unwrap_or(0),
            "socket subscribed"
        );

        Ok(())
    }

    async fn send_subscription_count_notifications(
        &self,
        app_config: &App,
        channel: &str,
    ) -> Result<()> {
        if sockudo_core::utils::is_meta_channel(channel) {
            return Ok(());
        }

        // Skip count reads entirely when this join cannot produce an observable
        // count-derived event.
        let wants_channel_occupied_webhook = self
            .subscription_count_webhook_configured_for_channel(
                app_config,
                "channel_occupied",
                channel,
            );
        let wants_subscription_count_webhook = self
            .subscription_count_webhook_configured_for_channel(
                app_config,
                "subscription_count",
                channel,
            );
        let wants_meta_channel = self
            .subscription_count_meta_channel_has_local_subscriber(app_config, channel)
            .await;

        if !wants_channel_occupied_webhook
            && !wants_subscription_count_webhook
            && !wants_meta_channel
        {
            return Ok(());
        }

        let current_count = self
            .connection_manager
            .get_channel_socket_count(&app_config.id, channel)
            .await;

        if current_count == 1
            && wants_channel_occupied_webhook
            && let Some(webhook_integration) = &self.webhook_integration
            && let Err(e) = webhook_integration
                .send_channel_occupied(app_config, channel)
                .await
        {
            tracing::warn!(
                channel = %channel,
                error = %e,
                "failed to send channel_occupied webhook"
            );
        }

        if wants_meta_channel {
            if current_count == 1 {
                self.broadcast_metachannel_event(
                    app_config,
                    channel,
                    "channel_occupied",
                    sonic_rs::json!({
                        "channel": channel,
                        "subscription_count": current_count,
                    }),
                )
                .await
                .ok();
            }

            self.broadcast_metachannel_event(
                app_config,
                channel,
                "subscription_count",
                sonic_rs::json!({
                    "channel": channel,
                    "subscription_count": current_count,
                }),
            )
            .await
            .ok();
        }

        if wants_subscription_count_webhook
            && !channel.starts_with("presence-")
            && let Some(webhook_integration) = &self.webhook_integration
        {
            webhook_integration
                .send_subscription_count_changed(app_config, channel, current_count)
                .await
                .ok();
        }

        Ok(())
    }

    async fn rewind_subscription(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        request: &SubscriptionRequest,
    ) -> Result<()> {
        let Some(rewind) = request.rewind.as_ref() else {
            return Ok(());
        };

        self.validate_server_to_user_channel_access(socket_id, app_config, &request.channel)
            .await?;

        let connection = self
            .connection_manager
            .get_connection(socket_id, &app_config.id)
            .await
            .ok_or(sockudo_core::error::Error::ConnectionNotFound)?;

        let history_policy =
            app_config.resolved_history(&request.channel, &self.server_options().history);
        if !history_policy.rewind_allowed() {
            return Err(sockudo_core::error::Error::Channel(format!(
                "Channel rewind is disabled by policy for channel '{}'",
                request.channel
            )));
        }

        let max_page_size = history_policy.max_page_size;
        let desired = rewind.limit().min(max_page_size);
        let scan_limit = max_page_size.saturating_mul(16).max(desired);
        let mut history_request = build_rewind_history_read_request(
            &app_config.id,
            &request.channel,
            rewind,
            max_page_size,
        );
        let mut selected = Vec::with_capacity(desired);
        let mut scanned = 0usize;
        let mut retained_newest = None;
        let mut truncated_by_retention = false;
        let source_has_more;

        loop {
            let page = self
                .history_store()
                .read_page(history_request.clone())
                .await?;
            retained_newest = retained_newest.or(page.retained.newest_serial);
            truncated_by_retention |= page.truncated_by_retention;
            let page_has_more = page.has_more;
            let next_cursor = page.next_cursor;

            let page_items = page.items;
            let projected_messages = self
                .history_items_to_realtime_messages(app_config, &request.channel, &page_items)
                .await?;
            for (item, message) in page_items.into_iter().zip(projected_messages) {
                scanned = scanned.saturating_add(1);
                if crate::v2_broadcast::socket_allows_message(
                    &connection,
                    &request.channel,
                    &message,
                    true,
                ) {
                    selected.push((item, message));
                    if selected.len() == desired {
                        break;
                    }
                }
                if scanned == scan_limit {
                    break;
                }
            }

            if selected.len() == desired || scanned == scan_limit || !page_has_more {
                source_has_more = page_has_more;
                break;
            }
            let Some(cursor) = next_cursor else {
                source_has_more = false;
                break;
            };
            history_request.cursor = Some(cursor);
        }

        if matches!(rewind, SubscriptionRewind::Count(_)) {
            selected.reverse();
        }
        let history_head_serial = retained_newest;
        let delivered_message_ids = selected
            .iter()
            .filter_map(|(item, _)| item.message_id.clone())
            .collect::<HashSet<_>>();

        for (_, message) in &selected {
            self.send_message_to_socket(&app_config.id, socket_id, message.clone())
                .await?;
        }

        let mut live_count = 0usize;
        loop {
            let Some(buffered) = connection.drain_rewind_gate_batch(&request.channel).await? else {
                break;
            };
            let mut live_messages = filter_buffered_rewind_messages(
                buffered,
                history_head_serial,
                &delivered_message_ids,
            );
            crate::v2_broadcast::retain_messages_allowed_by_subscription(
                &connection,
                &request.channel,
                &mut live_messages,
                self.tag_filtering_enabled(),
            );
            live_count = live_count.saturating_add(live_messages.len());
            for message in live_messages {
                self.send_message_to_socket(&app_config.id, socket_id, message)
                    .await?;
            }
        }

        let truncated_by_limit = rewind.limit() > max_page_size
            || (source_has_more && (selected.len() == desired || scanned == scan_limit));
        let rewind_complete = !truncated_by_retention && !truncated_by_limit;

        self.send_rewind_complete(
            socket_id,
            app_config,
            &request.channel,
            selected.len(),
            live_count,
            rewind_complete,
            truncated_by_retention,
            truncated_by_limit,
        )
        .await?;

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_rewind_complete(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        channel: &str,
        historical_count: usize,
        live_count: usize,
        complete: bool,
        truncated_by_retention: bool,
        truncated_by_limit: bool,
    ) -> Result<()> {
        let message = PusherMessage {
            event: Some("sockudo:rewind_complete".to_string()),
            channel: Some(channel.to_string()),
            data: Some(MessageData::Json(sonic_rs::json!({
                "historical_count": historical_count,
                "live_count": live_count,
                "complete": complete,
                "truncated_by_retention": truncated_by_retention,
                "truncated_by_limit": truncated_by_limit,
            }))),
            name: None,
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

        self.send_message_to_socket(&app_config.id, socket_id, message)
            .await
    }

    async fn update_connection_subscription_state(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        request: &SubscriptionRequest,
        subscription_result: &SubscriptionResult,
    ) -> Result<()> {
        let connection_manager = &self.connection_manager;
        if let Some(conn_arc) = connection_manager
            .get_connection(socket_id, &app_config.id)
            .await
        {
            // Use WebSocketRef's lock-free filter update (tag filter + event name filter)
            {
                #[cfg(feature = "tag-filtering")]
                let tag_filter = request.tags_filter.clone();
                #[cfg(not(feature = "tag-filtering"))]
                let tag_filter = None;
                #[cfg(feature = "tag-filtering")]
                let predicate = request.predicate.clone();
                #[cfg(not(feature = "tag-filtering"))]
                let predicate = None;

                conn_arc
                    .subscribe_to_channel_with_filters(
                        request.channel.clone(),
                        tag_filter,
                        request.event_name_filter.clone(),
                        predicate,
                        request.annotation_subscribe,
                    )
                    .await;
            }

            let mut conn_locked = conn_arc.inner.lock().await;

            if let Some(ref member) = subscription_result.member {
                // Only set connection user_id from presence if signin hasn't set it already
                if conn_locked.state.user_id.is_none() {
                    conn_locked.state.user_id = Some(member.user_id.clone());
                }

                let presence_info = PresenceMemberInfo {
                    user_id: member.user_id.clone(),
                    user_info: Some(member.user_info.clone()),
                };

                conn_locked.add_presence_info(request.channel.clone(), presence_info.clone());
                // Release the connection lock before the mirror write and add_user
                drop(conn_locked);

                self.set_namespace_presence(
                    &app_config.id,
                    socket_id,
                    &request.channel,
                    presence_info,
                );

                // Add user to the user-socket mapping so get_user_sockets() can find it
                self.connection_manager.add_user(conn_arc.clone()).await?;
            } else {
                drop(conn_locked);
            }
        }

        self.send_annotation_summary_snapshots(socket_id, app_config, &request.channel)
            .await?;

        Ok(())
    }

    async fn handle_presence_subscription_success(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        request: &SubscriptionRequest,
        subscription_result: &SubscriptionResult,
        attach_serial: Option<u64>,
    ) -> Result<()> {
        if let Some(ref presence_member) = subscription_result.member {
            let presence_history_policy = app_config.resolved_presence_history(
                &request.channel,
                &self.server_options().presence_history,
            );
            // Use centralized presence member addition logic (instance method for race safety)
            self.presence_manager
                .handle_member_added(
                    Arc::clone(&self.connection_manager),
                    Arc::clone(self.presence_history_store()),
                    presence_history_policy.enabled,
                    self.webhook_integration.as_ref(),
                    self.metrics.as_ref(),
                    app_config,
                    &request.channel,
                    &presence_member.user_id,
                    Some(&presence_member.user_info),
                    Some(socket_id),
                    Some(presence_history_policy.retention()),
                )
                .await?;

            // Get current members and send presence data to new member
            let mut members_map = self
                .connection_manager
                .get_local_channel_members(&app_config.id, &request.channel)
                .await?;

            // Ensure the subscribing member is included even if
            // update_connection_subscription_state hasn't run yet.
            if !members_map.contains_key(&presence_member.user_id) {
                members_map.insert(
                    presence_member.user_id.clone(),
                    PresenceMemberInfo {
                        user_id: presence_member.user_id.clone(),
                        user_info: Some(presence_member.user_info.clone()),
                    },
                );
            }

            let presence_data = PresenceData {
                ids: members_map.keys().cloned().collect::<Vec<String>>(),
                hash: members_map
                    .iter()
                    .map(|(k, v)| (k.clone(), v.user_info.clone()))
                    .collect::<AHashMap<String, Option<Value>>>(),
                count: members_map.len(),
            };

            self.send_subscription_succeeded(
                socket_id,
                app_config,
                &request.channel,
                Some(presence_data),
                attach_serial,
            )
            .await?;
        }

        Ok(())
    }

    async fn send_subscription_succeeded(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        channel: &str,
        data: Option<PresenceData>,
        attach_serial: Option<u64>,
    ) -> Result<()> {
        let response_msg =
            subscription_succeeded_with_attach_serial(channel.to_string(), data, attach_serial);
        #[cfg(feature = "recovery")]
        let response_msg = {
            let mut response_msg = response_msg;
            if self.connection_uses_v2(socket_id, &app_config.id).await
                && let Some(position) = self
                    .subscription_recovery_position(app_config, channel)
                    .await
            {
                response_msg.stream_id = Some(position.stream_id);
                response_msg.serial = Some(position.serial);
            }
            response_msg
        };

        // Fast path: if we have LocalAdapter, use it directly (lock-free)
        if let Some(ref local_adapter) = self.local_adapter {
            // Cast to ConnectionManager trait to call send_message
            let adapter_ref: &dyn crate::connection_manager::ConnectionManager =
                local_adapter.as_ref();
            return adapter_ref
                .send_message(&app_config.id, socket_id, response_msg)
                .await;
        }

        // Slow path: use connection_manager (lock-free now for all adapters)
        self.connection_manager
            .send_message(&app_config.id, socket_id, response_msg)
            .await
    }

    #[cfg(feature = "recovery")]
    async fn connection_uses_v2(&self, socket_id: &SocketId, app_id: &str) -> bool {
        self.connection_manager
            .get_connection(socket_id, app_id)
            .await
            .is_some_and(|connection| connection.protocol_version == ProtocolVersion::V2)
    }

    /// The version store's stream and newest delivered serial for `channel`. An empty
    /// channel's stream is materialized (without reserving a serial) so the position handed
    /// out at subscribe time matches the stream its first message will be delivered on.
    #[cfg(feature = "recovery")]
    async fn version_stream_position(&self, app_id: &str, channel: &str) -> Option<(String, u64)> {
        let version_store = self.version_store();
        let state = version_store.stream_state(app_id, channel).await.ok()?;
        let serial = state
            .newest_available_delivery_serial
            .or_else(|| {
                state
                    .next_delivery_serial
                    .map(|next| next.saturating_sub(1))
            })
            .unwrap_or(0);
        let stream_id = match state.stream_id {
            Some(stream_id) => stream_id,
            None => version_store.ensure_stream_id(app_id, channel).await.ok()?,
        };
        Some((stream_id, serial))
    }

    #[cfg(feature = "recovery")]
    async fn subscription_recovery_position(
        &self,
        app_config: &App,
        channel: &str,
    ) -> Option<crate::replay_buffer::ReplayPosition> {
        let recovery_policy =
            app_config.resolved_connection_recovery(&self.server_options().connection_recovery);
        if !recovery_policy.enabled {
            return None;
        }

        let replay_buffer = self.replay_buffer.as_ref()?;
        let history_policy = app_config.resolved_history(channel, &self.server_options().history);

        // Versioned channels (same gate as the publish path) deliver on the version store's
        // stream, and cold recovery checks resume positions against it. Seeding the hot buffer
        // from the history stream instead would make a later resume on this node fail as a
        // stream reset, including for channels that have no messages yet.
        if self.server_options().versioned_messages.enabled
            && history_policy.enabled
            && let Some((stream_id, serial)) =
                self.version_stream_position(&app_config.id, channel).await
        {
            return Some(replay_buffer.ensure_position(
                &app_config.id,
                channel,
                &stream_id,
                serial,
            ));
        }

        if history_policy.enabled
            && let Ok(inspection) = self
                .history_store()
                .stream_inspection(&app_config.id, channel)
                .await
            && inspection.state.recovery_allowed
            && let Some(stream_id) = inspection
                .stream_id
                .or_else(|| inspection.retained.stream_id.clone())
        {
            let serial = inspection
                .retained
                .newest_serial
                .or_else(|| inspection.next_serial.map(|next| next.saturating_sub(1)))
                .unwrap_or(0);
            return Some(replay_buffer.ensure_position(
                &app_config.id,
                channel,
                &stream_id,
                serial,
            ));
        }

        Some(replay_buffer.current_position(&app_config.id, channel))
    }

    /// A parked resume for this channel drains the gate after its replay instead.
    fn recovery_owns_gate(&self, socket_id: &SocketId, channel: &str) -> bool {
        #[cfg(feature = "recovery")]
        {
            self.has_pending_resume(socket_id, channel)
        }
        #[cfg(not(feature = "recovery"))]
        {
            let _ = (socket_id, channel);
            false
        }
    }

    async fn drain_attach_gate(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        channel: &str,
    ) -> Result<()> {
        let Some(connection) = self
            .connection_manager
            .get_connection(socket_id, &app_config.id)
            .await
        else {
            return Ok(());
        };

        loop {
            let Some(buffered) = connection.drain_rewind_gate_batch(channel).await? else {
                break;
            };
            let mut messages = filter_buffered_attach_messages(buffered);
            crate::v2_broadcast::retain_messages_allowed_by_subscription(
                &connection,
                channel,
                &mut messages,
                self.tag_filtering_enabled(),
            );
            for message in messages {
                self.send_message_to_socket(&app_config.id, socket_id, message)
                    .await?;
            }
        }
        Ok(())
    }

    async fn send_annotation_summary_snapshots(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        channel: &str,
    ) -> Result<()> {
        self.validate_server_to_user_channel_access(socket_id, app_config, channel)
            .await?;

        let Some(connection) = self
            .connection_manager
            .get_connection(socket_id, &app_config.id)
            .await
        else {
            return Ok(());
        };
        if connection.protocol_version != ProtocolVersion::V2 {
            return Ok(());
        }

        let rebuild_started = Instant::now();
        let (projections, rebuild_count) = self
            .annotation_store()
            .list_projections_for_channel_with_rebuild_count(
                AnnotationProjectionsForChannelRequest {
                    app_id: app_config.id.clone(),
                    channel_id: channel.to_string(),
                },
            )
            .await?;
        if rebuild_count > 0
            && let Some(metrics) = self.metrics()
        {
            for _ in 0..rebuild_count {
                metrics.mark_annotation_projection_rebuild(channel);
            }
            metrics.track_annotation_projection_rebuild_duration(
                channel,
                rebuild_started.elapsed().as_secs_f64(),
            );
        }

        for projection in projections {
            if let Some(contributor_count) = clipped_contributor_count(&projection.summary) {
                tracing::warn!(
                    channel = %channel,
                    message_serial = %projection.message_serial.as_str(),
                    annotation_type = %projection.annotation_type.as_str(),
                    contributor_count,
                    "annotation summary clipped"
                );
                if let Some(metrics) = self.metrics() {
                    metrics.mark_annotation_summary_clipped(
                        channel,
                        projection.annotation_type.as_str(),
                    );
                }
            }

            let mut summary_by_type = BTreeMap::new();
            summary_by_type.insert(
                projection.annotation_type.as_str().to_string(),
                sonic_rs::to_value(&projection.summary).map_err(|err| {
                    sockudo_core::error::Error::InvalidMessageFormat(format!(
                        "Failed to encode annotation summary: {err}"
                    ))
                })?,
            );
            let message = PusherMessage {
                event: Some(MESSAGE_SUMMARY_EVENT_NAME.to_string()),
                channel: Some(channel.to_string()),
                data: Some(MessageData::Json(
                    sonic_rs::to_value(&MessageSummaryData {
                        action: "message.summary".to_string(),
                        serial: projection.message_serial.as_str().to_string(),
                        annotations: AnnotationSummaryEnvelope {
                            summary: summary_by_type,
                        },
                    })
                    .map_err(|err| {
                        sockudo_core::error::Error::InvalidMessageFormat(format!(
                            "Failed to encode annotation summary message: {err}"
                        ))
                    })?,
                )),
                name: None,
                user_id: None,
                tags: None,
                sequence: None,
                conflation_key: None,
                message_id: None,
                stream_id: None,
                serial: None,
                idempotency_key: None,
                extras: Some(MessageExtras {
                    ephemeral: Some(true),
                    ..Default::default()
                }),
                delta_sequence: None,
                delta_conflation_key: None,
            };
            connection.send_message(&message)?;
            if let Some(metrics) = self.metrics() {
                metrics.mark_annotation_summary_delivery(channel);
            }
        }

        Ok(())
    }

    /// Apply per-subscription delta settings from the subscription request
    ///
    /// This implements per-subscription delta negotiation, allowing clients to:
    /// - Enable/disable delta compression for specific channels
    /// - Specify a preferred algorithm per channel
    ///
    /// Formats supported in subscription:
    /// - `"delta": "fossil"` - Enable with Fossil algorithm
    /// - `"delta": "xdelta3"` - Enable with Xdelta3 algorithm
    #[cfg(feature = "delta")]
    /// - `"delta": true` - Enable with server default algorithm
    /// - `"delta": false` - Disable delta compression for this channel
    /// - `"delta": { "enabled": true, "algorithm": "fossil" }` - Full object format
    async fn apply_subscription_delta_settings(
        &self,
        socket_id: &SocketId,
        app_id: &str,
        channel: &str,
        delta_settings: &Option<SubscriptionDeltaSettings>,
    ) {
        // Skip if no delta settings provided (use global/default behavior)
        let Some(settings) = delta_settings else {
            return;
        };

        // Delta bases are JSON bytes; refuse anything but an explicit opt-out
        // on binary wire formats.
        if settings.should_enable() != Some(false) {
            let binary = match self
                .connection_manager
                .get_connection(socket_id, app_id)
                .await
            {
                Some(connection) => connection.inner.lock().await.state.wire_format.is_binary(),
                None => false,
            };
            if binary {
                tracing::info!(
                    socket_id = %socket_id,
                    channel = %channel,
                    "refusing per-subscription delta on a binary wire format"
                );
                let notice =
                    Self::delta_compression_refused(Some(channel), Self::DELTA_REQUIRES_JSON);
                if let Err(e) = self.send_message_to_socket(app_id, socket_id, notice).await {
                    tracing::warn!(
                        socket_id = %socket_id,
                        channel = %channel,
                        error = %e,
                        "failed to send delta refusal"
                    );
                }
                return;
            }
        }

        // Skip encrypted channels - delta compression is useless for them
        if DeltaCompressionManager::is_encrypted_channel(channel) {
            tracing::debug!(
                channel = %channel,
                "ignoring per-subscription delta settings for encrypted channel"
            );
            return;
        }

        // Apply the per-channel settings
        self.delta_compression.set_channel_delta_settings(
            socket_id,
            channel,
            settings.should_enable(),
            settings.preferred_algorithm(),
        );

        tracing::info!(
            socket_id = %socket_id,
            channel = %channel,
            delta_enabled = settings.should_enable().unwrap_or(false),
            delta_algorithm = %format_args!("{:?}", settings.preferred_algorithm().unwrap_or_default()),
            "applied per-subscription delta settings"
        );

        // If enabling delta compression for this channel and socket doesn't have global delta enabled,
        // send a confirmation message so the client knows delta is active
        if settings.should_enable() == Some(true)
            && !self.delta_compression.is_enabled_for_socket(socket_id)
        {
            let algorithm = settings
                .preferred_algorithm()
                .unwrap_or(self.delta_compression.get_algorithm());
            let algorithm_str = match algorithm {
                sockudo_delta::DeltaAlgorithm::Fossil => "fossil",
                sockudo_delta::DeltaAlgorithm::Xdelta3 => "xdelta3",
            };

            // Send confirmation that delta compression is enabled for this channel
            let confirmation = PusherMessage {
                event: Some("pusher:delta_compression_enabled".to_string()),
                channel: Some(channel.to_string()),
                data: Some(sockudo_protocol::messages::MessageData::Json(
                    sonic_rs::json!({
                        "enabled": true,
                        "algorithm": algorithm_str,
                        "channel": channel
                    }),
                )),
                name: None,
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

            // Get app_id from connection manager
            if let Ok(apps) = self.app_manager.get_apps().await {
                for app in apps {
                    if self
                        .connection_manager
                        .get_connection(socket_id, &app.id)
                        .await
                        .is_some()
                    {
                        if let Err(e) = self
                            .send_message_to_socket(&app.id, socket_id, confirmation.clone())
                            .await
                        {
                            tracing::warn!(
                                socket_id = %socket_id,
                                channel = %channel,
                                error = %e,
                                "failed to send per-channel delta confirmation"
                            );
                        }
                        break;
                    }
                }
            }
        }
    }

    #[cfg(feature = "delta")]
    async fn send_delta_cache_sync_if_needed(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        channel: &str,
    ) -> Result<()> {
        tracing::debug!(
            socket_id = %socket_id,
            channel = %channel,
            "delta cache sync check start"
        );

        // Check if delta compression is enabled for this socket
        let is_enabled = self.delta_compression.is_enabled_for_socket(socket_id);
        tracing::debug!(
            socket_id = %socket_id,
            delta_enabled = is_enabled,
            "delta compression socket status"
        );

        if !is_enabled {
            tracing::debug!(socket_id = %socket_id, "delta cache sync skipped — not enabled");
            return Ok(());
        }

        // Get channel-specific delta compression settings from app config
        let channel_settings = app_config
            .channel_delta_compression_ref()
            .and_then(|map| map.get(channel))
            .and_then(|config| {
                // Convert ChannelDeltaConfig to ChannelDeltaSettings
                use sockudo_delta::ChannelDeltaConfig;
                match config {
                    ChannelDeltaConfig::Full(settings) => Some(settings.clone()),
                    _ => None,
                }
            });

        // Only send cache sync if channel has conflation key configured
        let conflation_key = channel_settings
            .as_ref()
            .and_then(|s| s.conflation_key.as_deref());

        tracing::debug!(
            socket_id = %socket_id,
            has_conflation_key = conflation_key.is_some(),
            "delta cache sync conflation key check"
        );

        if conflation_key.is_none() {
            // No conflation key configured, no cache sync needed
            tracing::debug!(socket_id = %socket_id, "delta cache sync skipped — no conflation key");
            return Ok(());
        }

        // IMPORTANT: Do NOT send cache sync after resubscribe when channel state was cleared.
        // After unsubscribe, clear_channel_state() removes all channel state for that socket.
        // If we send cache sync with messages from OTHER sockets (global cache), the sequence
        // numbers won't match what THIS socket expects, causing delta decode failures.
        //
        // The socket needs to build its cache from scratch starting at seq 0 with full messages.
        // Therefore, we skip cache sync entirely on resubscribe. Cache sync was designed for
        // initial subscription, but after testing it causes more problems than it solves due to
        // sequence number mismatches. Each socket must receive its own full messages to establish
        // proper base messages for delta compression.
        tracing::debug!(
            socket_id = %socket_id,
            "delta cache sync skipped — sequence mismatch risk on resubscribe"
        );
        Ok(())
    }
}

fn subscription_succeeded_with_attach_serial(
    channel: String,
    presence_data: Option<PresenceData>,
    attach_serial: Option<u64>,
) -> PusherMessage {
    if attach_serial.is_none() {
        return PusherMessage::subscription_succeeded(channel, presence_data);
    }

    let mut data_obj = if let Some(data) = presence_data {
        sonic_rs::json!({
            "presence": {
                "ids": data.ids,
                "hash": data.hash,
                "count": data.count
            }
        })
    } else {
        sonic_rs::json!({})
    };

    if let Some(serial) = attach_serial
        && let Some(object) = data_obj.as_object_mut()
    {
        object.insert("attach_serial", sonic_rs::json!(serial));
    }

    PusherMessage {
        event: Some("pusher_internal:subscription_succeeded".to_string()),
        channel: Some(channel),
        data: Some(MessageData::String(data_obj.to_string())),
        name: None,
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
    }
}

fn filter_buffered_rewind_messages(
    mut buffered: Vec<sockudo_core::websocket::BufferedRewindMessage>,
    history_head_serial: Option<u64>,
    delivered_message_ids: &HashSet<String>,
) -> Vec<PusherMessage> {
    buffered.sort_by_key(|message| message.serial.unwrap_or(u64::MAX));
    buffered
        .into_iter()
        .filter(|message| {
            let after_history_head = history_head_serial
                .is_none_or(|head| message.serial.is_none_or(|serial| serial > head));
            let not_duplicate = message
                .message_id
                .as_ref()
                .is_none_or(|message_id| !delivered_message_ids.contains(message_id));
            after_history_head && not_duplicate
        })
        .map(|message| Arc::unwrap_or_clone(message.message))
        .collect()
}

fn filter_buffered_attach_messages(
    mut buffered: Vec<sockudo_core::websocket::BufferedRewindMessage>,
) -> Vec<PusherMessage> {
    // A clean attach has not delivered history. Messages admitted after native
    // subscriber registration therefore remain live deliveries even when the
    // history head capture races ahead of them.
    buffered.sort_by_key(|message| message.serial.unwrap_or(u64::MAX));
    buffered
        .into_iter()
        .map(|message| Arc::unwrap_or_clone(message.message))
        .collect()
}

fn build_rewind_history_read_request(
    app_id: &str,
    channel: &str,
    rewind: &SubscriptionRewind,
    max_page_size: usize,
) -> HistoryReadRequest {
    HistoryReadRequest {
        app_id: app_id.to_string(),
        channel: channel.to_string(),
        direction: match rewind {
            SubscriptionRewind::Count(_) => HistoryDirection::NewestFirst,
            SubscriptionRewind::Seconds(_) => HistoryDirection::OldestFirst,
        },
        limit: rewind.limit().min(max_page_size),
        cursor: None,
        bounds: rewind.to_history_bounds(now_ms()),
    }
}

#[cfg(test)]
fn normalize_rewind_items_for_delivery(
    rewind: &SubscriptionRewind,
    mut items: Vec<HistoryItem>,
) -> Vec<HistoryItem> {
    if matches!(rewind, SubscriptionRewind::Count(_)) {
        items.reverse();
    }
    items
}

#[cfg(test)]
mod rewind_tests {
    use super::*;
    use bytes::Bytes;
    use sonic_rs::JsonValueTrait;

    fn test_message(event: &str) -> PusherMessage {
        PusherMessage {
            event: Some(event.to_string()),
            channel: None,
            data: None,
            name: None,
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
        }
    }

    #[test]
    fn subscription_success_includes_attach_serial_when_captured() {
        let message = subscription_succeeded_with_attach_serial("chat".to_string(), None, Some(42));
        let Some(MessageData::String(data)) = message.data else {
            panic!("subscription success data should be a JSON string");
        };
        let value: Value = sonic_rs::from_str(&data).unwrap();

        assert_eq!(value.get("attach_serial").and_then(Value::as_u64), Some(42));
    }

    #[test]
    fn buffered_rewind_messages_drop_duplicates_and_preserve_gap_free_order() {
        let delivered = HashSet::from(["msg-3".to_string()]);
        let buffered = vec![
            sockudo_core::websocket::BufferedRewindMessage {
                serial: Some(3),
                message_id: Some("msg-3".to_string()),
                message: Arc::new(test_message("three")),
            },
            sockudo_core::websocket::BufferedRewindMessage {
                serial: Some(4),
                message_id: Some("msg-4".to_string()),
                message: Arc::new(test_message("four")),
            },
            sockudo_core::websocket::BufferedRewindMessage {
                serial: Some(5),
                message_id: Some("msg-5".to_string()),
                message: Arc::new(test_message("five")),
            },
        ];

        let filtered = filter_buffered_rewind_messages(buffered, Some(3), &delivered);
        assert_eq!(filtered.len(), 2);
        assert_eq!(filtered[0].event.as_deref(), Some("four"));
        assert_eq!(filtered[1].event.as_deref(), Some("five"));
    }

    #[test]
    fn clean_attach_keeps_messages_buffered_at_or_before_high_watermark() {
        let buffered = vec![sockudo_core::websocket::BufferedRewindMessage {
            serial: Some(3),
            message_id: Some("msg-3".to_string()),
            message: Arc::new(test_message("three")),
        }];

        let filtered = filter_buffered_attach_messages(buffered);

        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].event.as_deref(), Some("three"));
    }

    #[test]
    fn rewind_count_builds_newest_first_request() {
        let request =
            build_rewind_history_read_request("app", "chat", &SubscriptionRewind::Count(10), 100);
        assert_eq!(request.direction, HistoryDirection::NewestFirst);
        assert_eq!(request.limit, 10);
        assert_eq!(request.bounds.start_time_ms, None);
    }

    #[test]
    fn rewind_duration_builds_time_bounded_request() {
        let request =
            build_rewind_history_read_request("app", "chat", &SubscriptionRewind::Seconds(30), 100);
        assert_eq!(request.direction, HistoryDirection::OldestFirst);
        assert_eq!(request.limit, 100);
        assert!(request.bounds.start_time_ms.is_some());
    }

    #[test]
    fn rewind_count_items_are_reordered_oldest_to_newest_for_delivery() {
        let items = vec![
            HistoryItem {
                stream_id: "stream".to_string(),
                serial: 5,
                published_at_ms: 5,
                message_id: None,
                event_name: None,
                operation_kind: "append".to_string(),
                payload_size_bytes: 0,
                payload_bytes: Bytes::new(),
            },
            HistoryItem {
                stream_id: "stream".to_string(),
                serial: 4,
                published_at_ms: 4,
                message_id: None,
                event_name: None,
                operation_kind: "append".to_string(),
                payload_size_bytes: 0,
                payload_bytes: Bytes::new(),
            },
        ];

        let reordered = normalize_rewind_items_for_delivery(&SubscriptionRewind::Count(2), items);
        assert_eq!(reordered[0].serial, 4);
        assert_eq!(reordered[1].serial, 5);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_presence_subscription_includes_self() {
        let mut members_map: AHashMap<String, PresenceMemberInfo> = AHashMap::new();

        let presence_member = PresenceMember {
            user_id: "user-123".to_string(),
            user_info: sonic_rs::json!({"name": "Alice"}),
        };

        if !members_map.contains_key(&presence_member.user_id) {
            members_map.insert(
                presence_member.user_id.clone(),
                PresenceMemberInfo {
                    user_id: presence_member.user_id.clone(),
                    user_info: Some(presence_member.user_info),
                },
            );
        }

        let presence_data = PresenceData {
            ids: members_map.keys().cloned().collect::<Vec<String>>(),
            hash: members_map
                .iter()
                .map(|(k, v)| (k.clone(), v.user_info.clone()))
                .collect::<AHashMap<String, Option<Value>>>(),
            count: members_map.len(),
        };

        assert_eq!(presence_data.count, 1);
        assert!(presence_data.ids.contains(&"user-123".to_string()));
        assert!(presence_data.hash.contains_key("user-123"));
    }

    #[test]
    fn test_presence_subscription_no_double_counting() {
        let mut members_map: AHashMap<String, PresenceMemberInfo> = AHashMap::new();
        members_map.insert(
            "user-123".to_string(),
            PresenceMemberInfo {
                user_id: "user-123".to_string(),
                user_info: Some(sonic_rs::json!({"name": "Alice"})),
            },
        );

        let presence_member = PresenceMember {
            user_id: "user-123".to_string(),
            user_info: sonic_rs::json!({"name": "Alice Updated"}),
        };

        if !members_map.contains_key(&presence_member.user_id) {
            members_map.insert(
                presence_member.user_id.clone(),
                PresenceMemberInfo {
                    user_id: presence_member.user_id.clone(),
                    user_info: Some(presence_member.user_info),
                },
            );
        }

        let presence_data = PresenceData {
            ids: members_map.keys().cloned().collect::<Vec<String>>(),
            hash: members_map
                .iter()
                .map(|(k, v)| (k.clone(), v.user_info.clone()))
                .collect::<AHashMap<String, Option<Value>>>(),
            count: members_map.len(),
        };

        assert_eq!(presence_data.count, 1);
        assert_eq!(presence_data.ids.len(), 1);
    }
}
