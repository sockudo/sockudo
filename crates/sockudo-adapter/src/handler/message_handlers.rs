// src/adapter/handler/message_handlers.rs
use super::ConnectionHandler;
use super::subscription_management::SubscriptionResult;
use super::types::*;
use crate::services::{MessageService, PublishContext};
use sockudo_core::app::App;
use sockudo_core::channel::ChannelType;
use sockudo_core::error::{Error, Result};
use sockudo_core::websocket::{SocketId, WebSocketRef};
#[cfg(feature = "delta")]
use sockudo_protocol::messages::MessageData;
use sockudo_protocol::messages::{
    AI_EVENT_CANCEL, AI_EVENT_INPUT, AI_HEADER_INPUT_CLIENT_ID, AI_HEADER_RUN_CLIENT_ID,
    ExtrasValue, MessageExtras, PusherMessage,
};
use sockudo_protocol::versioned_messages::is_reserved_runtime_header;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

impl ConnectionHandler {
    pub async fn handle_ping(&self, app_id: &str, socket_id: &SocketId) -> Result<()> {
        {
            let connection_manager = &self.connection_manager;
            if let Some(connection) = connection_manager.get_connection(socket_id, app_id).await {
                let mut conn_locked = connection.inner.lock().await;
                conn_locked.state.mark_alive();
            } else {
                tracing::warn!(socket_id = %socket_id, "ping received for unknown socket");
            }
        }

        let pong_message = PusherMessage::pong();
        self.send_message_to_socket(app_id, socket_id, pong_message)
            .await
    }

    pub async fn handle_pong(&self, app_id: &str, socket_id: &SocketId) -> Result<()> {
        tracing::debug!(socket_id = %socket_id, "received pong from socket");
        let connection_manager = &self.connection_manager;
        if let Some(connection) = connection_manager.get_connection(socket_id, app_id).await {
            let mut conn_locked = connection.inner.lock().await;
            // Note: activity timestamp is already updated by handle_message() for ALL messages
            conn_locked.state.mark_alive();
        } else {
            tracing::warn!(socket_id = %socket_id, "pong received for unknown socket");
        }
        Ok(())
    }

    /// Notice sent when delta compression is refused for a socket or channel.
    #[cfg(feature = "delta")]
    pub(crate) fn delta_compression_refused(channel: Option<&str>, reason: &str) -> PusherMessage {
        let mut data = sonic_rs::json!({ "enabled": false, "reason": reason });
        if let Some(channel) = channel {
            data["channel"] = sonic_rs::Value::from(channel);
        }
        PusherMessage {
            event: Some("pusher:delta_compression_enabled".to_string()),
            data: Some(sockudo_protocol::messages::MessageData::Json(data)),
            channel: channel.map(str::to_string),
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

    /// Delta bases are the server's JSON serialization of each message, which
    /// a MessagePack or Protobuf client never sees and cannot reproduce, so
    /// delta compression is only offered on the JSON wire format.
    #[cfg(feature = "delta")]
    pub(crate) const DELTA_REQUIRES_JSON: &'static str =
        "delta compression requires the JSON wire format";

    #[cfg(feature = "delta")]
    pub async fn handle_enable_delta_compression(&self, socket_id: &SocketId) -> Result<()> {
        // Update connection state to track that delta compression is enabled
        let connection_manager = &self.connection_manager;

        // Find the app_id for this socket by iterating through all apps
        // This is a bit inefficient but handle_enable_delta_compression is called rarely
        let apps = self.app_manager.get_apps().await?;

        for app in apps {
            if let Some(connection) = connection_manager.get_connection(socket_id, &app.id).await {
                let mut conn_locked = connection.inner.lock().await;
                if conn_locked.state.wire_format.is_binary() {
                    drop(conn_locked);
                    tracing::info!(
                        socket_id = %socket_id,
                        "refusing delta compression on a binary wire format"
                    );
                    self.send_message_to_socket(
                        &app.id,
                        socket_id,
                        Self::delta_compression_refused(None, Self::DELTA_REQUIRES_JSON),
                    )
                    .await?;
                    return Ok(());
                }
                tracing::info!(socket_id = %socket_id, "enabling delta compression");
                self.delta_compression.enable_for_socket(socket_id);
                conn_locked.state.delta_compression_enabled = true;

                let algorithm = self.delta_compression.get_algorithm();
                let algorithm_str = match algorithm {
                    sockudo_delta::DeltaAlgorithm::Fossil => "fossil",
                    sockudo_delta::DeltaAlgorithm::Xdelta3 => "xdelta3",
                };

                // Send confirmation message back to client
                let confirmation = PusherMessage {
                    event: Some("pusher:delta_compression_enabled".to_string()),
                    data: Some(sockudo_protocol::messages::MessageData::Json(
                        sonic_rs::json!({
                            "enabled": true,
                            "algorithm": algorithm_str
                        }),
                    )),
                    channel: None,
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

                drop(conn_locked);

                self.send_message_to_socket(&app.id, socket_id, confirmation)
                    .await?;

                tracing::info!(socket_id = %socket_id, "delta compression enabled");
                return Ok(());
            }
        }

        tracing::warn!(socket_id = %socket_id, "could not find connection to enable delta compression");
        Ok(())
    }

    #[cfg(feature = "delta")]
    /// Handle delta sync error from client - reset delta compression state for the channel
    pub async fn handle_delta_sync_error(
        &self,
        socket_id: &SocketId,
        message: &PusherMessage,
    ) -> Result<()> {
        let channel = message.data.as_ref().and_then(MessageData::channel_name);

        if let Some(channel_name) = channel {
            tracing::info!(
                socket_id = %socket_id,
                channel = %channel_name,
                "delta sync error — resetting channel state"
            );

            // Clear all delta compression state for this socket/channel combination
            self.delta_compression
                .clear_channel_state(socket_id, &channel_name);

            tracing::debug!(
                socket_id = %socket_id,
                channel = %channel_name,
                "delta compression state cleared"
            );
        } else {
            tracing::warn!(socket_id = %socket_id, "delta sync error — no channel specified in message");
        }

        Ok(())
    }

    pub async fn handle_subscribe_request(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        request: SubscriptionRequest,
    ) -> Result<()> {
        // Resume positions that arrived before this subscription are replayed only after it
        // succeeds, and dropped if it fails (GHSA-r5q6-rw3h-q24r).
        #[cfg(feature = "recovery")]
        if self.pending_resumes.contains_key(socket_id) {
            let channel = request.channel.clone();
            // Hold live traffic for every parked channel this subscribe satisfies (the exact
            // channel, or the public channels a wildcard matches) from before the socket
            // joins until the parked replay has been sent, so newer live messages never
            // overtake older replayed ones. Rewind subscriptions manage their own gate.
            let held_channels = if request.rewind.is_none() {
                self.pending_channels_for_subscription(socket_id, &channel)
            } else {
                Vec::new()
            };
            let held = if held_channels.is_empty() {
                None
            } else {
                self.connection_manager
                    .get_connection(socket_id, &app_config.id)
                    .await
            };
            if let Some(connection) = held.as_ref() {
                for held_channel in &held_channels {
                    connection.start_rewind_gate(held_channel.clone());
                }
            }

            let result = self.subscribe_request(socket_id, app_config, request).await;
            let flushed = self
                .resume_pending_after_subscribe(socket_id, app_config, &channel, result.is_ok())
                .await;

            // Release whatever the replay did not (failed, expired, or denied resume), or
            // discard it when the subscription itself failed.
            if let Some(connection) = held.as_ref() {
                for held_channel in &held_channels {
                    if !connection.has_rewind_gate(held_channel) {
                        continue;
                    }
                    if result.is_ok() {
                        self.drain_recovery_gate(
                            connection,
                            socket_id,
                            &app_config.id,
                            held_channel,
                            None,
                        )
                        .await?;
                    } else {
                        let _ = connection.finish_rewind_gate(held_channel).await;
                    }
                }
            }
            return result.and(flushed);
        }

        self.subscribe_request(socket_id, app_config, request).await
    }

    async fn subscribe_request(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        request: SubscriptionRequest,
    ) -> Result<()> {
        struct SubscribeTimings {
            validate_us: u128,
            auth_us: u128,
            presence_validate_us: u128,
            execute_us: u128,
        }

        let t_start = std::time::Instant::now();
        let mut rewind_gate_started = false;

        // Pre-join pipeline: failures up through `execute_subscription` reject the
        // subscription attempt and increment `sockudo_channel_subscription_errors_total`.
        let accepted: std::result::Result<
            (SubscriptionResult, Option<WebSocketRef>, SubscribeTimings),
            SubscriptionError,
        > = async {
            // Validate the request
            let t_before_validate = t_start.elapsed().as_micros();
            self.validate_subscription_request(socket_id, app_config, &request)
                .await?;
            let validate_us = t_start.elapsed().as_micros() - t_before_validate;

            // Check authentication if required
            let t_before_auth = t_start.elapsed().as_micros();
            let is_authenticated = self
                .verify_channel_authentication(app_config, socket_id, &request)
                .await?;
            let auth_us = t_start.elapsed().as_micros() - t_before_auth;

            // Validate presence channel specifics
            let t_before_presence_validate = t_start.elapsed().as_micros();
            if request.channel.starts_with("presence-") {
                self.validate_presence_subscription(app_config, &request)
                    .await?;
            }
            let presence_validate_us = t_start.elapsed().as_micros() - t_before_presence_validate;

            let connection = self
                .connection_manager
                .get_connection(socket_id, &app_config.id)
                .await
                .ok_or_else(|| SubscriptionError::subscription_failed(Error::ConnectionNotFound))?;
            let captures_attach_serial = connection.protocol_version
                == sockudo_protocol::ProtocolVersion::V2
                && app_config
                    .resolved_history(&request.channel, &self.server_options().history)
                    .enabled;
            rewind_gate_started = request.rewind.is_some() || captures_attach_serial;
            if rewind_gate_started {
                connection.start_rewind_gate(request.channel.clone());
            }

            // Perform the subscription (joins the channel and records subscription metrics)
            let t_before_execute = t_start.elapsed().as_micros();
            let subscription_result = self
                .execute_subscription(socket_id, app_config, &request, is_authenticated)
                .await
                .map_err(SubscriptionError::subscription_failed)?;
            let execute_us = t_start.elapsed().as_micros() - t_before_execute;

            let attach_connection = captures_attach_serial.then_some(connection);
            Ok((
                subscription_result,
                attach_connection,
                SubscribeTimings {
                    validate_us,
                    auth_us,
                    presence_validate_us,
                    execute_us,
                },
            ))
        }
        .await;

        let (subscription_result, attach_connection, timings) = match accepted {
            Ok(state) => state,
            Err(rejection) => {
                self.finish_rewind_gate_if_started(
                    socket_id,
                    &app_config.id,
                    &request.channel,
                    rewind_gate_started,
                )
                .await;
                self.record_channel_subscription_error(
                    &app_config.id,
                    Some(&request.channel),
                    rejection.error_type(),
                );
                return Err(rejection.into_error());
            }
        };

        // Post-join work: the socket has already joined the channel and been counted
        // in `sockudo_channel_subscriptions_total`; failures here are logged and
        // returned without incrementing `sockudo_channel_subscription_errors_total`.
        let attach_serial = if let Some(connection) = attach_connection {
            match self
                .history_store()
                .channel_head(&app_config.id, &request.channel)
                .await
            {
                Ok(head) => {
                    let attach_serial = head.newest_serial.unwrap_or(0);
                    connection.set_attach_serial(request.channel.clone(), attach_serial);
                    Some(attach_serial)
                }
                Err(err) => {
                    self.finish_rewind_gate_if_started(
                        socket_id,
                        &app_config.id,
                        &request.channel,
                        rewind_gate_started,
                    )
                    .await;
                    tracing::warn!(
                        app_id = %app_config.id,
                        socket_id = %socket_id,
                        channel = %request.channel,
                        channel_type = %ChannelType::from_name(&request.channel).as_str(),
                        error = %err,
                        "post-join history head lookup failed"
                    );
                    return Err(err);
                }
            }
        } else {
            None
        };

        // Post-join subscription work (sends client response first, then does background work)
        let t_before_post = t_start.elapsed().as_micros();
        if let Err(err) = self
            .handle_post_subscription(
                socket_id,
                app_config,
                &request,
                &subscription_result,
                attach_serial,
            )
            .await
        {
            self.finish_rewind_gate_if_started(
                socket_id,
                &app_config.id,
                &request.channel,
                rewind_gate_started,
            )
            .await;
            tracing::warn!(
                app_id = %app_config.id,
                socket_id = %socket_id,
                channel = %request.channel,
                channel_type = %ChannelType::from_name(&request.channel).as_str(),
                error = %err,
                "post-join subscription work failed"
            );
            return Err(err);
        }
        let post_us = t_start.elapsed().as_micros() - t_before_post;

        let total = t_start.elapsed().as_micros();
        tracing::debug!(
            socket_id = %socket_id,
            channel = %request.channel,
            total_us = total,
            validate_us = timings.validate_us,
            auth_us = timings.auth_us,
            presence_validate_us = timings.presence_validate_us,
            execute_us = timings.execute_us,
            post_us = post_us,
            "subscribe request perf"
        );

        Ok(())
    }

    async fn finish_rewind_gate_if_started(
        &self,
        socket_id: &SocketId,
        app_id: &str,
        channel: &str,
        rewind_gate_started: bool,
    ) {
        if rewind_gate_started
            && let Some(connection) = self
                .connection_manager
                .get_connection(socket_id, app_id)
                .await
        {
            let _ = connection.finish_rewind_gate(channel).await;
        }
    }

    pub(super) fn record_channel_subscription_error(
        &self,
        app_id: &str,
        channel: Option<&str>,
        error_type: &str,
    ) {
        if let Some(ref metrics) = self.metrics {
            let channel_type = channel
                .filter(|name| !name.is_empty())
                .map_or("unknown", |name| ChannelType::from_name(name).as_str());
            metrics.mark_channel_subscription_error(app_id, channel_type, error_type);
        }
    }

    pub async fn handle_signin_request(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        request: SignInRequest,
    ) -> Result<()> {
        // Validate signin is enabled
        if !app_config.user_authentication_enabled() {
            return Err(Error::Auth(
                "User authentication is disabled for this app".into(),
            ));
        }

        // Parse and validate user data
        let user_info = self.parse_and_validate_user_data(&request.user_data)?;

        // Verify authentication
        self.verify_signin_authentication(socket_id, app_config, &request)
            .await?;

        // Update connection state
        self.update_connection_with_user_info(socket_id, app_config, &user_info)
            .await?;

        // Handle watchlist functionality
        self.handle_signin_watchlist(socket_id, app_config, &user_info)
            .await?;

        // Send success response
        self.send_signin_success(socket_id, app_config, &request)
            .await?;

        tracing::info!(
            app_id = %app_config.id,
            socket_id = %socket_id,
            user_id = %user_info.id,
            "socket signed in"
        );

        Ok(())
    }

    pub async fn handle_client_event_request(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        request: ClientEventRequest,
    ) -> Result<()> {
        // Validate the client event
        self.validate_client_event(socket_id, app_config, &request)
            .await?;

        // Check if socket is subscribed to the channel
        self.verify_channel_subscription(socket_id, app_config, &request.channel)
            .await?;

        // Rate limit check is handled in the main message handler

        // Send the event
        let message = PusherMessage {
            channel: Some(request.channel.clone()),
            event: Some(request.event.clone()),
            data: Some(request.data.clone()),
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

        let is_ephemeral = message.is_ephemeral();

        // Echo control (V2 only): resolve whether the publisher should receive
        // their own message. V1 always hard-skips the publisher (Pusher behavior).
        // Pusher V1 semantics: a client event on a presence channel carries
        // the sender's presence member id as `user_id`, so receivers can
        // trust who sent it. Passed as the publish actor, which stamps it.
        let (exclude_socket, sender_user_id) = {
            let conn = self
                .connection_manager
                .get_connection(socket_id, &app_config.id)
                .await;
            let sender_user_id = match conn {
                Some(ref ws_ref) if request.channel.starts_with("presence-") => {
                    let conn_locked = ws_ref.inner.lock().await;
                    conn_locked
                        .state
                        .presence
                        .as_ref()
                        .and_then(|members| members.get(&request.channel))
                        .map(|member| member.user_id.clone())
                }
                _ => None,
            };
            let exclude = match conn {
                Some(ref ws_ref)
                    if ws_ref.protocol_version == sockudo_protocol::ProtocolVersion::V2 =>
                {
                    let should_echo = message.should_echo(ws_ref.echo_messages);
                    if should_echo { None } else { Some(socket_id) }
                }
                _ => Some(socket_id), // V1 or missing: always exclude publisher
            };
            (exclude, sender_user_id)
        };

        MessageService::new(Arc::new(self.clone()))
            .publish_message(
                app_config,
                &request.channel,
                message,
                PublishContext {
                    actor_client_id: sender_user_id,
                    publisher_socket_id: Some(*socket_id),
                    exclude_socket: exclude_socket.copied(),
                    ..PublishContext::default()
                },
            )
            .await?;

        // Send webhook asynchronously (non-blocking for client).
        // Ephemeral messages never generate webhooks — they are fire-and-forget.
        if !is_ephemeral && let Some(webhook_integration) = self.webhook_integration.clone() {
            let socket_id = *socket_id;
            let app_config = app_config.clone();
            let request = request.clone();
            tokio::spawn(async move {
                if let Err(e) = webhook_integration
                    .send_client_event(
                        &app_config,
                        &request.channel,
                        &request.event,
                        request.webhook_data(),
                        Some(&socket_id.to_string()),
                        None, // Skip user_id for async webhooks to avoid lock dependencies
                    )
                    .await
                {
                    tracing::error!(error = %e, "failed to send client event webhook");
                }
            });
        }

        Ok(())
    }

    pub async fn handle_ai_event_request(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        message: PusherMessage,
    ) -> Result<()> {
        self.validate_ai_event_publish(socket_id, app_config, &message)
            .await?;

        let channel = message
            .channel
            .ok_or_else(|| Error::ClientEvent("Channel required for AI event".into()))?;
        let event = message
            .event
            .ok_or_else(|| Error::ClientEvent("Event required for AI event".into()))?;

        self.verify_channel_subscription(socket_id, app_config, &channel)
            .await?;

        let connection = self
            .connection_manager
            .get_connection(socket_id, &app_config.id)
            .await
            .ok_or(Error::ConnectionNotFound)?;
        let verified_client_id = connection
            .get_authenticated_user_id()
            .await
            .ok_or_else(|| {
                Error::Auth("AI client events require an authenticated client_id".to_string())
            })?;

        let echo_control_enabled = self.server_options().echo_control.enabled;
        let sanitized_extras = sanitize_ai_event_extras(message.extras, echo_control_enabled);

        let mut sanitized = PusherMessage {
            channel: Some(channel.clone()),
            event: Some(event.clone()),
            data: message.data,
            name: None,
            user_id: None,
            tags: None,
            sequence: None,
            conflation_key: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: sanitized_extras,
            delta_sequence: None,
            delta_conflation_key: None,
        };

        stamp_verified_ai_identity(&mut sanitized, &event, &verified_client_id);

        let exclude_socket = if connection.protocol_version == sockudo_protocol::ProtocolVersion::V2
        {
            let should_echo = sanitized.should_echo(connection.echo_messages);
            if should_echo { None } else { Some(socket_id) }
        } else {
            Some(socket_id)
        };

        let publish_result = MessageService::new(Arc::new(self.clone()))
            .publish_message(
                app_config,
                &channel,
                sanitized,
                PublishContext {
                    actor_client_id: Some(verified_client_id),
                    publisher_socket_id: Some(*socket_id),
                    exclude_socket: exclude_socket.copied(),
                    ..PublishContext::default()
                },
            )
            .await?;

        if !publish_result.duplicate
            && let Some(webhook_integration) = self.webhook_integration.clone()
        {
            let socket_id = *socket_id;
            let app_config = app_config.clone();
            let channel = channel.clone();
            tokio::spawn(async move {
                if let Err(e) = webhook_integration
                    .send_client_event(
                        &app_config,
                        &channel,
                        "ai-event",
                        sonic_rs::Value::new_null(),
                        Some(&socket_id.to_string()),
                        None,
                    )
                    .await
                {
                    tracing::error!(error = %e, "failed to send ai event webhook");
                }
            });
        }

        Ok(())
    }
}

fn sanitize_ai_event_extras(
    extras: Option<MessageExtras>,
    echo_control_enabled: bool,
) -> Option<MessageExtras> {
    let extras = extras?;

    let headers = extras.headers.and_then(|headers| {
        let filtered: HashMap<String, ExtrasValue> = headers
            .into_iter()
            .filter(|(key, _)| !is_reserved_runtime_header(key))
            .collect();
        (!filtered.is_empty()).then_some(filtered)
    });

    let sanitized = MessageExtras {
        headers,
        ephemeral: None,
        idempotency_key: None,
        push: None,
        echo: echo_control_enabled.then_some(extras.echo).flatten(),
        ai: extras.ai,
        opaque: BTreeMap::new(),
    };

    let is_empty =
        sanitized.headers.is_none() && sanitized.echo.is_none() && sanitized.ai.is_none();

    (!is_empty).then_some(sanitized)
}

fn stamp_verified_ai_identity(message: &mut PusherMessage, event: &str, client_id: &str) {
    let key = match event {
        AI_EVENT_INPUT => AI_HEADER_INPUT_CLIENT_ID,
        AI_EVENT_CANCEL => AI_HEADER_RUN_CLIENT_ID,
        _ => return,
    };

    let extras = message.extras.get_or_insert_with(Default::default);
    let ai = extras.ai.get_or_insert_with(Default::default);
    let transport = ai.transport.get_or_insert_with(Default::default);
    transport
        .entry(key.to_string())
        .or_insert_with(|| client_id.to_string());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection_manager::ConnectionManager;
    use crate::local_adapter::LocalAdapter;
    use sockudo_app::memory_app_manager::MemoryAppManager;
    use sockudo_cache::MemoryCacheManager;
    use sockudo_core::app::{AppManager, AppPolicy};
    use sockudo_core::cache::CacheManager;
    use sockudo_core::options::ServerOptions;
    use std::error::Error as StdError;

    async fn test_handler(app: &App) -> ConnectionHandler {
        let app_manager = Arc::new(MemoryAppManager::new());
        app_manager.create_app(app.clone()).await.unwrap();
        let adapter = Arc::new(LocalAdapter::new());
        adapter.init().await;
        let cache = Arc::new(MemoryCacheManager::new(
            "unit-test".into(),
            Default::default(),
        ));
        ConnectionHandler::builder(
            app_manager as Arc<dyn AppManager + Send + Sync>,
            adapter.clone() as Arc<dyn ConnectionManager + Send + Sync>,
            cache as Arc<dyn CacheManager + Send + Sync>,
            ServerOptions::default(),
        )
        .local_adapter(adapter)
        .build()
    }

    fn sub_req(
        channel: &str,
        auth: Option<&str>,
        channel_data: Option<&str>,
    ) -> SubscriptionRequest {
        SubscriptionRequest {
            channel: channel.to_string(),
            auth: auth.map(str::to_string),
            channel_data: channel_data.map(str::to_string),
            #[cfg(feature = "tag-filtering")]
            tags_filter: None,
            #[cfg(feature = "tag-filtering")]
            predicate: None,
            #[cfg(feature = "delta")]
            delta: None,
            rewind: None,
            event_name_filter: None,
            annotation_subscribe: false,
        }
    }

    #[test]
    fn subscription_error_traits_and_labels_are_stable() {
        assert_eq!(
            SubscriptionErrorKind::AuthenticationRequired.as_str(),
            "authentication_required"
        );
        assert_eq!(
            SubscriptionErrorKind::AuthenticationFailed.as_str(),
            "authentication_failed"
        );
        assert_eq!(
            SubscriptionErrorKind::AuthorizationDenied.as_str(),
            "authorization_denied"
        );
        assert_eq!(
            SubscriptionErrorKind::ValidationFailed.as_str(),
            "validation_failed"
        );
        assert_eq!(
            SubscriptionErrorKind::SubscriptionFailed.as_str(),
            "subscription_failed"
        );

        let rejection = SubscriptionError::authorization_denied(Error::ApplicationDisabled);
        assert_eq!(rejection.kind(), SubscriptionErrorKind::AuthorizationDenied);
        assert_eq!(rejection.error_type(), "authorization_denied");
        assert_eq!(
            rejection.to_string(),
            Error::ApplicationDisabled.to_string()
        );
        assert!(rejection.source().is_some());
        assert!(matches!(Error::from(rejection), Error::ApplicationDisabled));
    }

    #[tokio::test]
    async fn subscription_errors_classify_every_category_structurally() {
        let app = App::from_policy(
            "unit-app".to_string(),
            "unit-key".to_string(),
            "unit-secret".to_string(),
            true,
            AppPolicy::default(),
        );
        let handler = test_handler(&app).await;
        let socket_id = SocketId::new();

        // Disabled app -> AuthorizationDenied (not ValidationFailed)
        let mut disabled_app = app.clone();
        disabled_app.enabled = false;
        let err = handler
            .validate_subscription_request(&socket_id, &disabled_app, &sub_req("news", None, None))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), SubscriptionErrorKind::AuthorizationDenied);
        assert_eq!(err.error_type(), "authorization_denied");
        assert!(matches!(err.into_error(), Error::ApplicationDisabled));

        // Missing auth during validation -> AuthenticationRequired
        let err = handler
            .validate_subscription_request(&socket_id, &app, &sub_req("private-room", None, None))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), SubscriptionErrorKind::AuthenticationRequired);
        assert_eq!(err.error_type(), "authentication_required");
        assert!(matches!(err.into_error(), Error::Auth(_)));

        // Missing auth directly in verify_channel_authentication -> AuthenticationRequired
        let err = handler
            .verify_channel_authentication(&app, &socket_id, &sub_req("private-room", None, None))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), SubscriptionErrorKind::AuthenticationRequired);
        assert_eq!(err.error_type(), "authentication_required");
        assert!(matches!(err.into_error(), Error::Auth(_)));

        // Invalid signature in verify_channel_authentication -> AuthenticationFailed
        let err = handler
            .verify_channel_authentication(
                &app,
                &socket_id,
                &sub_req("private-room", Some("unit-key:bad"), None),
            )
            .await
            .unwrap_err();
        assert_eq!(err.kind(), SubscriptionErrorKind::AuthenticationFailed);
        assert_eq!(err.error_type(), "authentication_failed");
        assert!(matches!(err.into_error(), Error::Auth(_)));

        // Invalid channel name -> ValidationFailed
        let err = handler
            .validate_subscription_request(
                &socket_id,
                &app,
                &sub_req("invalid channel!", None, None),
            )
            .await
            .unwrap_err();
        assert_eq!(err.kind(), SubscriptionErrorKind::ValidationFailed);
        assert_eq!(err.error_type(), "validation_failed");

        // Presence validation failure (missing or malformed channel_data) -> ValidationFailed
        let err = handler
            .validate_presence_subscription(&app, &sub_req("presence-room", None, None))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), SubscriptionErrorKind::ValidationFailed);
        assert_eq!(err.error_type(), "validation_failed");
        assert!(matches!(err.into_error(), Error::InvalidMessageFormat(_)));

        let err = handler
            .validate_presence_subscription(&app, &sub_req("presence-room", None, Some("not-json")))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), SubscriptionErrorKind::ValidationFailed);
        assert_eq!(err.error_type(), "validation_failed");
        assert!(matches!(err.into_error(), Error::InvalidMessageFormat(_)));

        // Missing socket state during subscription -> SubscriptionFailed
        let err = handler
            .validate_subscription_request(&socket_id, &app, &sub_req("[meta]news", None, None))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), SubscriptionErrorKind::SubscriptionFailed);
        assert_eq!(err.error_type(), "subscription_failed");
        assert!(matches!(err.into_error(), Error::ConnectionNotFound));

        let err = handler
            .subscribe_request(&socket_id, &app, sub_req("public-room", None, None))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::ConnectionNotFound));
    }
}
