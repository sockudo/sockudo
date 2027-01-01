// src/adapter/handler/validation.rs
use super::ConnectionHandler;
use super::types::*;
use sockudo_core::app::{App, ChannelNamespace};
use sockudo_core::channel::ChannelType;
use sockudo_core::error::{Error, Result};
use sockudo_core::options::HistoryConfig;
use sockudo_core::utils;
use sockudo_core::websocket::ConnectionCapabilities;
use sockudo_protocol::ProtocolVersion;
use sockudo_protocol::constants::*;
use sockudo_protocol::messages::{
    AI_ERROR_EVENT_NOT_PERMITTED, AI_ERROR_INVALID_TRANSPORT_HEADER, AI_ERROR_PAYLOAD_TOO_LARGE,
    AiHeaderValidationError, AiPublishTrust, MessageData, PusherMessage,
    is_ai_client_publish_event,
};
use sockudo_protocol::versioned_messages::is_reserved_runtime_header;
use sonic_rs::Value;
use sonic_rs::prelude::*;

fn record_ai_rejection(handler: &ConnectionHandler, app_id: &str, code: u32) {
    if let Some(metrics) = handler.metrics() {
        metrics.mark_ai_transport_rejected(app_id, code);
    }
}

fn validate_namespace_permission(
    namespace: &ChannelNamespace,
    channel: &str,
    action: &str,
) -> Result<()> {
    let effective_channel = utils::meta_channel_target(channel).unwrap_or(channel);

    if action == "subscribe" && namespace.allow_subscribe_for_client == Some(false) {
        return Err(Error::Auth(format!(
            "Namespace '{}' does not allow client subscriptions",
            namespace.name
        )));
    }

    if action == "publish" && namespace.allow_publish_for_client == Some(false) {
        return Err(Error::Auth(format!(
            "Namespace '{}' does not allow client publishes",
            namespace.name
        )));
    }

    if action == "subscribe"
        && effective_channel.starts_with("presence-")
        && namespace.allow_presence_for_client == Some(false)
    {
        return Err(Error::Auth(format!(
            "Namespace '{}' does not allow client presence subscriptions",
            namespace.name
        )));
    }

    Ok(())
}

fn validate_capability_permission(
    capabilities: &ConnectionCapabilities,
    channel: &str,
    action: &str,
) -> Result<()> {
    let allowed = match action {
        "annotation_subscribe" => {
            capabilities.allows_subscribe(channel)
                && capabilities.allows_annotation_subscribe(channel)
        }
        "channel_metadata" => capabilities.allows_channel_metadata(channel),
        "history" => capabilities.allows_history(channel),
        "presence" => capabilities
            .presence
            .as_deref()
            .is_none_or(|patterns| ConnectionCapabilities::matches_any(patterns, channel)),
        "publish" => capabilities.allows_publish(channel),
        _ => capabilities
            .subscribe
            .as_deref()
            .is_none_or(|patterns| ConnectionCapabilities::matches_any(patterns, channel)),
    };

    if allowed {
        Ok(())
    } else {
        Err(Error::Auth(format!(
            "Connection is not allowed to {} channel '{}'",
            action, channel
        )))
    }
}

fn validate_meta_capability_permission(
    capabilities: &ConnectionCapabilities,
    meta_channel: &str,
    target_channel: &str,
    action: &str,
) -> Result<()> {
    let allows = |check: &str| {
        validate_capability_permission(capabilities, target_channel, check).is_ok()
            || validate_capability_permission(capabilities, meta_channel, check).is_ok()
    };

    if !allows("channel_metadata") {
        return Err(Error::Auth(format!(
            "Connection is not allowed to access metadata for channel '{meta_channel}'"
        )));
    }

    if action == "channel_metadata" {
        return Ok(());
    }

    if target_channel.starts_with("presence-") && action != "presence" && !allows("presence") {
        return Err(Error::Auth(format!(
            "Connection is not allowed to presence channel '{meta_channel}'"
        )));
    }

    if allows(action) {
        Ok(())
    } else {
        Err(Error::Auth(format!(
            "Connection is not allowed to {action} channel '{meta_channel}'"
        )))
    }
}

fn validate_rewind_request(
    app_config: &App,
    channel: &str,
    is_v2: bool,
    global_history: &HistoryConfig,
) -> Result<()> {
    if !is_v2 {
        return Err(Error::Channel(
            "Channel rewind is only supported on protocol V2".into(),
        ));
    }

    if !app_config
        .resolved_history(channel, global_history)
        .rewind_allowed()
    {
        return Err(Error::Channel(format!(
            "Channel rewind is disabled by policy for channel '{}'",
            channel
        )));
    }

    Ok(())
}

impl ConnectionHandler {
    pub async fn validate_ai_event_publish(
        &self,
        socket_id: &sockudo_core::websocket::SocketId,
        app_config: &App,
        message: &PusherMessage,
    ) -> Result<()> {
        let channel = message.channel.as_deref().ok_or_else(|| {
            record_ai_rejection(self, &app_config.id, AI_ERROR_INVALID_TRANSPORT_HEADER);
            Error::AiTransport {
                code: AI_ERROR_INVALID_TRANSPORT_HEADER,
                name: "ai_invalid_transport_header",
                message: "channel required for AI event".to_string(),
            }
        })?;
        let event = message.event.as_deref().ok_or_else(|| {
            record_ai_rejection(self, &app_config.id, AI_ERROR_INVALID_TRANSPORT_HEADER);
            Error::AiTransport {
                code: AI_ERROR_INVALID_TRANSPORT_HEADER,
                name: "ai_invalid_transport_header",
                message: "event required for AI event".to_string(),
            }
        })?;

        if utils::is_wildcard_subscription_pattern(channel) {
            record_ai_rejection(self, &app_config.id, AI_ERROR_EVENT_NOT_PERMITTED);
            return Err(Error::ClientEvent(
                "AI events cannot target wildcard subscription channels".into(),
            ));
        }

        if utils::is_meta_channel(channel) {
            record_ai_rejection(self, &app_config.id, AI_ERROR_EVENT_NOT_PERMITTED);
            return Err(Error::ClientEvent(
                "AI events cannot target metachannels".into(),
            ));
        }

        if channel.starts_with('#') {
            record_ai_rejection(self, &app_config.id, AI_ERROR_EVENT_NOT_PERMITTED);
            return Err(Error::ClientEvent(
                "AI events cannot target internal server-to-user channels".into(),
            ));
        }

        let max_channel_len = utils::max_channel_name_length(app_config, channel);
        if channel.len() > max_channel_len {
            record_ai_rejection(self, &app_config.id, AI_ERROR_INVALID_TRANSPORT_HEADER);
            return Err(Error::InvalidChannelName(format!(
                "Channel name exceeds maximum length of {max_channel_len}"
            )));
        }

        if !self.server_options.ai_transport.matches_channel(channel) {
            record_ai_rejection(self, &app_config.id, AI_ERROR_EVENT_NOT_PERMITTED);
            return Err(Error::AiTransport {
                code: AI_ERROR_EVENT_NOT_PERMITTED,
                name: "ai_event_not_permitted",
                message: "AI Transport is not enabled for this channel".to_string(),
            });
        }

        let Some(connection) = self
            .connection_manager
            .get_connection(socket_id, &app_config.id)
            .await
        else {
            return Err(Error::ConnectionNotFound);
        };

        if connection.protocol_version != ProtocolVersion::V2 {
            record_ai_rejection(self, &app_config.id, AI_ERROR_EVENT_NOT_PERMITTED);
            return Err(Error::AiTransport {
                code: AI_ERROR_EVENT_NOT_PERMITTED,
                name: "ai_event_not_permitted",
                message: "AI events require protocol v2".to_string(),
            });
        }

        if !is_ai_client_publish_event(event) {
            record_ai_rejection(self, &app_config.id, AI_ERROR_EVENT_NOT_PERMITTED);
            return Err(Error::AiTransport {
                code: AI_ERROR_EVENT_NOT_PERMITTED,
                name: "ai_event_not_permitted",
                message: "agent AI events require trusted app-key publish".to_string(),
            });
        }

        if let Some(max_payload_kb) = app_config.event_payload_limit_kb() {
            let max_payload_bytes = (max_payload_kb as usize).saturating_mul(1024);
            let data_size = match message.data.as_ref() {
                Some(MessageData::Binary(bytes)) => bytes.len(),
                Some(data) => sonic_rs::to_vec(data)
                    .map_err(|e| {
                        Error::InvalidMessageFormat(format!(
                            "Failed to serialize AI event data: {e}"
                        ))
                    })?
                    .len(),
                None => 0,
            };
            let extras_size = match message.extras.as_ref() {
                Some(extras) => sonic_rs::to_vec(extras)
                    .map_err(|e| {
                        Error::InvalidMessageFormat(format!(
                            "Failed to serialize AI event extras: {e}"
                        ))
                    })?
                    .len(),
                None => 0,
            };
            let payload_size = data_size.saturating_add(extras_size);
            if payload_size > max_payload_bytes {
                record_ai_rejection(self, &app_config.id, AI_ERROR_PAYLOAD_TOO_LARGE);
                return Err(Error::AiTransport {
                    code: AI_ERROR_PAYLOAD_TOO_LARGE,
                    name: "payload_too_large",
                    message: format!(
                        "AI event payload size ({payload_size} bytes) exceeds limit ({max_payload_kb}KB)"
                    ),
                });
            }
        }

        let verified_client_id = connection
            .get_authenticated_user_id()
            .await
            .ok_or_else(|| {
                record_ai_rejection(self, &app_config.id, AI_ERROR_INVALID_TRANSPORT_HEADER);
                Error::Auth("AI client events require an authenticated client_id".to_string())
            })?;

        if let Some(headers) = message
            .extras
            .as_ref()
            .and_then(|extras| extras.headers.as_ref())
            && let Some(reserved_key) = headers
                .keys()
                .filter(|key| is_reserved_runtime_header(key))
                .min()
        {
            record_ai_rejection(self, &app_config.id, AI_ERROR_INVALID_TRANSPORT_HEADER);
            return Err(Error::AiTransport {
                code: AI_ERROR_INVALID_TRANSPORT_HEADER,
                name: "ai_invalid_transport_header",
                message: format!(
                    "extras.headers.{reserved_key} is reserved for server runtime metadata"
                ),
            });
        }

        message
            .validate_ai_headers_with(self.server_options().ai_transport.header_limits())
            .map_err(|error| {
                record_ai_rejection(self, &app_config.id, error.code);
                ai_header_error(error)
            })?;
        if message
            .ai_transport_headers()
            .and_then(|headers| headers.status())
            .is_some()
        {
            record_ai_rejection(self, &app_config.id, AI_ERROR_INVALID_TRANSPORT_HEADER);
            return Err(Error::AiTransport {
                code: AI_ERROR_INVALID_TRANSPORT_HEADER,
                name: "ai_invalid_transport_header",
                message: "extras.ai.transport.status is reserved for streaming agent publishes"
                    .to_string(),
            });
        }
        validate_ai_client_id_headers(
            message,
            Some(verified_client_id.as_str()),
            AiPublishTrust::Client,
        )
        .map_err(|error| {
            record_ai_rejection(self, &app_config.id, error.code);
            ai_header_error(error)
        })?;

        self.validate_v2_namespace_publish_permissions(app_config, channel)
            .await?;
        self.validate_v2_capability(socket_id, app_config, channel, "publish")
            .await?;
        self.validate_channel_access(socket_id, app_config, channel)
            .await?;

        if let Some(metrics) = self.metrics() {
            metrics.mark_ai_transport_validated(&app_config.id, event);
        }

        Ok(())
    }

    pub async fn validate_subscription_request(
        &self,
        socket_id: &sockudo_core::websocket::SocketId,
        app_config: &App,
        request: &SubscriptionRequest,
    ) -> std::result::Result<(), SubscriptionError> {
        if !app_config.enabled {
            // A disabled app administratively denies subscription access.
            return Err(SubscriptionError::authorization_denied(
                Error::ApplicationDisabled,
            ));
        }

        let connection = self
            .connection_manager
            .get_connection(socket_id, &app_config.id)
            .await;

        let is_v2 = connection
            .as_ref()
            .is_some_and(|connection| connection.protocol_version == ProtocolVersion::V2);

        let meta_target = utils::meta_channel_target(&request.channel);
        let target_channel = if let Some(target) = meta_target {
            let Some(connection) = connection.as_ref() else {
                return Err(SubscriptionError::subscription_failed(
                    Error::ConnectionNotFound,
                ));
            };

            if connection.protocol_version != ProtocolVersion::V2 {
                return Err(SubscriptionError::validation_failed(Error::Channel(
                    "Metachannel subscriptions are only supported on protocol V2".into(),
                )));
            }

            if utils::is_meta_channel(target) {
                return Err(SubscriptionError::validation_failed(Error::Channel(
                    "Nested metachannel subscriptions are not supported".into(),
                )));
            }

            if utils::is_wildcard_subscription_pattern(target) {
                return Err(SubscriptionError::validation_failed(Error::Channel(
                    "Metachannel subscriptions do not support wildcard patterns".into(),
                )));
            }

            if target.starts_with('#') {
                return Err(SubscriptionError::validation_failed(Error::Channel(
                    format!("Metachannel subscriptions are not supported for channel '{target}'"),
                )));
            }

            utils::validate_channel_name(app_config, target)
                .await
                .map_err(SubscriptionError::validation_failed)?;
            let max_channel_length = utils::max_channel_name_length(app_config, target);
            if request.channel.len() > max_channel_length {
                return Err(SubscriptionError::validation_failed(Error::Channel(
                    format!("Channel name too long. Max length is {max_channel_length}"),
                )));
            }

            target
        } else {
            let is_wildcard = utils::is_wildcard_subscription_pattern(&request.channel);
            if is_wildcard {
                let Some(connection) = connection.as_ref() else {
                    return Err(SubscriptionError::subscription_failed(
                        Error::ConnectionNotFound,
                    ));
                };

                if connection.protocol_version != ProtocolVersion::V2 {
                    return Err(SubscriptionError::validation_failed(Error::Channel(
                        "Wildcard subscriptions are only supported on protocol V2".into(),
                    )));
                }

                utils::validate_wildcard_subscription_pattern(&request.channel)
                    .map_err(SubscriptionError::validation_failed)?;
            } else {
                utils::validate_channel_name(app_config, &request.channel)
                    .await
                    .map_err(SubscriptionError::validation_failed)?;
            }

            request.channel.as_str()
        };

        if request.rewind.is_some() {
            validate_rewind_request(
                app_config,
                target_channel,
                is_v2,
                &self.server_options().history,
            )
            .map_err(SubscriptionError::validation_failed)?;
        }
        if request.annotation_subscribe {
            if !self.server_options().annotations.enabled {
                return Err(SubscriptionError::validation_failed(Error::Channel(
                    format!(
                        "Annotations are disabled globally for channel '{}'",
                        request.channel
                    ),
                )));
            }
            if !app_config.annotations_enabled_for_channel(target_channel) {
                return Err(SubscriptionError::validation_failed(Error::Channel(
                    format!(
                        "Annotations are disabled by channel policy for channel '{}'",
                        request.channel
                    ),
                )));
            }
        }

        // Check if authentication is required and provided
        let requires_auth = utils::channel_requires_authentication(&request.channel);

        if requires_auth && request.auth.is_none() {
            return Err(SubscriptionError::authentication_required(Error::Auth(
                "Authentication signature required for this channel".into(),
            )));
        }

        if is_v2 {
            self.validate_v2_namespace_permissions(app_config, target_channel)
                .await?;
            // For `[meta]<target>` channels, `validate_v2_capability` enforces
            // `channel_metadata` (and `presence` for `presence-*` targets) alongside `subscribe`.
            self.validate_v2_capability(socket_id, app_config, &request.channel, "subscribe")
                .await
                .map_err(SubscriptionError::authorization_denied)?;
            if meta_target.is_none() && target_channel.starts_with("presence-") {
                self.validate_v2_capability(socket_id, app_config, &request.channel, "presence")
                    .await
                    .map_err(SubscriptionError::authorization_denied)?;
            }
            if request.rewind.is_some() {
                self.validate_v2_capability(socket_id, app_config, &request.channel, "history")
                    .await
                    .map_err(SubscriptionError::authorization_denied)?;
            }
            if request.annotation_subscribe {
                self.validate_v2_capability(
                    socket_id,
                    app_config,
                    &request.channel,
                    "annotation_subscribe",
                )
                .await
                .map_err(SubscriptionError::authorization_denied)?;
            }
        }

        self.validate_channel_access(socket_id, app_config, target_channel)
            .await?;

        Ok(())
    }

    pub async fn validate_presence_subscription(
        &self,
        app_config: &App,
        request: &SubscriptionRequest,
    ) -> std::result::Result<(), SubscriptionError> {
        let channel_data = request.channel_data.as_ref().ok_or_else(|| {
            SubscriptionError::validation_failed(Error::InvalidMessageFormat(
                "Missing channel_data for presence channel".into(),
            ))
        })?;

        // Parse and validate user info size
        let user_info_payload: Value = sonic_rs::from_str(channel_data).map_err(|_| {
            SubscriptionError::validation_failed(Error::InvalidMessageFormat(
                "Invalid channel_data JSON for presence".into(),
            ))
        })?;

        let user_info = user_info_payload
            .get("user_info")
            .cloned()
            .unwrap_or_default();
        let user_info_size_kb = utils::data_to_bytes_flexible(vec![user_info]) / 1024;

        if let Some(max_size) = app_config.max_presence_member_size_limit_kb()
            && user_info_size_kb > max_size as usize
        {
            return Err(SubscriptionError::validation_failed(Error::Channel(
                format!(
                    "Presence member data size ({user_info_size_kb}KB) exceeds limit ({max_size}KB)"
                ),
            )));
        }

        // Check member count limit
        if let Some(max_members) = app_config.max_presence_members_limit() {
            let current_count = self
                .get_channel_member_count(app_config, &request.channel)
                .await
                .map_err(SubscriptionError::subscription_failed)?;
            if current_count >= max_members as usize {
                return Err(SubscriptionError::validation_failed(Error::OverCapacity));
            }
        }

        Ok(())
    }

    pub async fn validate_client_event(
        &self,
        socket_id: &sockudo_core::websocket::SocketId,
        app_config: &App,
        request: &ClientEventRequest,
    ) -> Result<()> {
        // Check if client events are enabled
        if !app_config.client_messages_enabled() {
            return Err(Error::ClientEvent(
                "Client events are not enabled for this app".into(),
            ));
        }

        // Check for reserved prefixes that clients cannot use
        if request.event.starts_with("pusher:")
            || request.event.starts_with("pusher_internal:")
            || request.event.starts_with("sockudo:")
            || request.event.starts_with("sockudo_internal:")
        {
            return Err(Error::InvalidEventName(
                "Client events cannot use reserved prefixes".into(),
            ));
        }

        // Validate event name
        if !request.event.starts_with(CLIENT_EVENT_PREFIX) {
            return Err(Error::InvalidEventName(
                "Client events must start with 'client-'".into(),
            ));
        }

        // Validate event name length
        let max_event_len = app_config
            .event_name_limit()
            .unwrap_or(DEFAULT_EVENT_NAME_MAX_LENGTH as u32);
        if request.event.len() > max_event_len as usize {
            return Err(Error::InvalidEventName(format!(
                "Event name exceeds maximum length of {max_event_len}"
            )));
        }

        // Validate channel name length
        let max_channel_len = app_config
            .max_channel_name_limit()
            .unwrap_or(DEFAULT_CHANNEL_NAME_MAX_LENGTH as u32);
        if request.channel.len() > max_channel_len as usize {
            return Err(Error::InvalidChannelName(format!(
                "Channel name exceeds maximum length of {max_channel_len}"
            )));
        }

        // Validate channel type
        let channel_type = ChannelType::from_name(&request.channel);
        if !matches!(channel_type, ChannelType::Private | ChannelType::Presence) {
            return Err(Error::ClientEvent(
                "Client events can only be sent to private or presence channels".into(),
            ));
        }

        if utils::is_wildcard_subscription_pattern(&request.channel) {
            return Err(Error::ClientEvent(
                "Client events cannot target wildcard subscription channels".into(),
            ));
        }

        if utils::is_meta_channel(&request.channel) {
            return Err(Error::ClientEvent(
                "Client events cannot target metachannels".into(),
            ));
        }

        // Validate payload size
        if let Some(max_payload_kb) = app_config.event_payload_limit_kb() {
            let payload_size = match &request.data {
                MessageData::Binary(bytes) => bytes.len(),
                data => sonic_rs::to_vec(data).map_or(0, |bytes| bytes.len()),
            };
            if payload_size > (max_payload_kb as usize * 1024) {
                return Err(Error::ClientEvent(format!(
                    "Event payload size ({payload_size} bytes) exceeds limit ({max_payload_kb}KB)"
                )));
            }
        }

        let connection = self
            .connection_manager
            .get_connection(socket_id, &app_config.id)
            .await;
        let is_v2 = connection
            .as_ref()
            .is_some_and(|connection| connection.protocol_version == ProtocolVersion::V2);

        if is_v2 {
            self.validate_v2_namespace_publish_permissions(app_config, &request.channel)
                .await?;
            self.validate_v2_capability(socket_id, app_config, &request.channel, "publish")
                .await?;
        }

        self.validate_channel_access(socket_id, app_config, &request.channel)
            .await?;

        Ok(())
    }

    /// Verifies that `socket_id` holds a genuinely authenticated user identity (established via
    /// `pusher:signin` / `sockudo:signin` or V2 capability token auth, excluding presence-derived
    /// `user_id` fallbacks) matching `<user_id>` whenever `channel` is a
    /// `#server-to-user-<user_id>` channel (on both Protocol V1 and V2).
    ///
    /// Fails closed when the connection cannot be found, has no authenticated user ID, or is
    /// authenticated as a different user.
    pub(crate) async fn validate_server_to_user_channel_access(
        &self,
        socket_id: &sockudo_core::websocket::SocketId,
        app_config: &App,
        channel: &str,
    ) -> std::result::Result<(), SubscriptionError> {
        let Some(target_user_id) = utils::server_to_user_channel_id(channel) else {
            return Ok(());
        };

        let Some(connection) = self
            .connection_manager
            .get_connection(socket_id, &app_config.id)
            .await
        else {
            return Err(SubscriptionError::authentication_required(Error::Auth(
                "Server-to-user channel requires an authenticated connection".into(),
            )));
        };

        let Some(authenticated_user_id) = connection.get_authenticated_user_id().await else {
            return Err(SubscriptionError::authentication_required(Error::Auth(
                "Server-to-user channel requires an authenticated user".into(),
            )));
        };

        if authenticated_user_id != target_user_id {
            return Err(SubscriptionError::authorization_denied(Error::Auth(
                format!(
                    "User '{}' is not allowed to access server-to-user channel '{}'",
                    authenticated_user_id, channel
                ),
            )));
        }

        Ok(())
    }

    pub(crate) async fn validate_channel_access(
        &self,
        socket_id: &sockudo_core::websocket::SocketId,
        app_config: &App,
        channel: &str,
    ) -> std::result::Result<(), SubscriptionError> {
        self.validate_server_to_user_channel_access(socket_id, app_config, channel)
            .await?;
        let Some(connection) = self
            .connection_manager
            .get_connection(socket_id, &app_config.id)
            .await
        else {
            // Client event validation is a preflight check. If the socket is already
            // gone by the time we validate, connection lifecycle handling will reject
            // the message on the real send path.
            return Ok(());
        };

        if connection.protocol_version != ProtocolVersion::V2 {
            return Ok(());
        }

        if utils::is_wildcard_subscription_pattern(channel) {
            return Ok(());
        }

        let Some(allowed_users) =
            utils::channel_user_limit_ids(channel).map_err(SubscriptionError::validation_failed)?
        else {
            return Ok(());
        };

        let namespace = utils::resolve_channel_namespace(app_config, channel)
            .map_err(SubscriptionError::validation_failed)?
            .ok_or_else(|| {
                SubscriptionError::validation_failed(Error::Channel(
                    "User-limited channels require a defined namespace".into(),
                ))
            })?;

        if !namespace.allow_user_limited_channels.unwrap_or(false) {
            return Err(SubscriptionError::authorization_denied(Error::Channel(
                format!(
                    "Namespace '{}' does not allow user-limited channels",
                    namespace.name
                ),
            )));
        }

        let Some(user_id) = connection.get_user_id().await else {
            return Err(SubscriptionError::authentication_required(Error::Auth(
                "User-limited channels require an authenticated V2 user".into(),
            )));
        };

        if allowed_users.iter().any(|allowed| *allowed == user_id) {
            return Ok(());
        }

        Err(SubscriptionError::authorization_denied(Error::Auth(
            format!(
                "User '{}' is not allowed to access channel '{}'",
                user_id, channel
            ),
        )))
    }

    async fn validate_v2_namespace_permissions(
        &self,
        app_config: &App,
        channel: &str,
    ) -> std::result::Result<(), SubscriptionError> {
        let Some(namespace) = utils::resolve_channel_namespace(app_config, channel)
            .map_err(SubscriptionError::validation_failed)?
        else {
            return Ok(());
        };

        validate_namespace_permission(namespace, channel, "subscribe")
            .map_err(SubscriptionError::authorization_denied)
    }

    pub(super) async fn validate_v2_namespace_publish_permissions(
        &self,
        app_config: &App,
        channel: &str,
    ) -> Result<()> {
        let Some(namespace) = utils::resolve_channel_namespace(app_config, channel)? else {
            return Ok(());
        };

        validate_namespace_permission(namespace, channel, "publish")
    }

    pub(crate) async fn validate_v2_capability(
        &self,
        socket_id: &sockudo_core::websocket::SocketId,
        app_config: &App,
        channel: &str,
        action: &str,
    ) -> Result<()> {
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

        let Some(capabilities) = connection.get_connection_capabilities().await else {
            if action == "annotation_subscribe" {
                return Err(Error::Auth(format!(
                    "Connection is not allowed to receive raw annotations for channel '{channel}'"
                )));
            }
            return Ok(());
        };

        if let Some(target) = utils::meta_channel_target(channel) {
            validate_meta_capability_permission(&capabilities, channel, target, action)
        } else {
            validate_capability_permission(&capabilities, channel, action)
        }
    }
}

pub fn ai_header_error(error: AiHeaderValidationError) -> Error {
    Error::AiTransport {
        code: error.code,
        name: error.name,
        message: error.message,
    }
}

pub fn validate_ai_client_id_headers(
    message: &PusherMessage,
    verified_client_id: Option<&str>,
    trust: AiPublishTrust,
) -> std::result::Result<(), AiHeaderValidationError> {
    if matches!(trust, AiPublishTrust::TrustedApp) {
        return Ok(());
    }

    let Some(headers) = message.ai_transport_headers() else {
        return Ok(());
    };

    for (key, value) in headers.iter() {
        if key.ends_with("-client-id") && Some(value) != verified_client_id {
            return Err(AiHeaderValidationError::client_id_spoof(format!(
                "extras.ai.transport.{key} does not match verified identity"
            )));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sockudo_core::app::{
        AppChannelsPolicy, AppHistoryConfig, AppPolicy, NamespaceHistoryConfig,
    };
    use sockudo_protocol::messages::{AiExtras, MessageExtras};
    use std::collections::HashMap;

    #[test]
    fn namespace_permissions_preserve_permissive_unset_defaults() {
        for allowed in [None, Some(true)] {
            let namespace = ChannelNamespace {
                name: "chat".to_string(),
                allow_subscribe_for_client: allowed,
                allow_publish_for_client: allowed,
                allow_presence_for_client: allowed,
                ..Default::default()
            };
            assert!(validate_namespace_permission(&namespace, "chat:room", "subscribe").is_ok());
            assert!(
                validate_namespace_permission(&namespace, "private-chat:room", "publish").is_ok()
            );
            assert!(
                validate_namespace_permission(&namespace, "presence-chat:room", "subscribe")
                    .is_ok()
            );
        }
    }

    #[test]
    fn namespace_presence_permission_only_denies_presence_subscriptions() {
        let namespace = ChannelNamespace {
            name: "chat".to_string(),
            allow_presence_for_client: Some(false),
            ..Default::default()
        };
        assert!(
            validate_namespace_permission(&namespace, "presence-chat:room", "subscribe").is_err()
        );
        assert!(
            validate_namespace_permission(&namespace, "[meta]presence-chat:room", "subscribe")
                .is_err()
        );
        assert!(
            validate_namespace_permission(&namespace, "private-chat:room", "subscribe").is_ok()
        );
        assert!(
            validate_namespace_permission(&namespace, "[meta]private-chat:room", "subscribe")
                .is_ok()
        );
        assert!(validate_namespace_permission(&namespace, "presence-chat:room", "publish").is_ok());
    }

    #[test]
    fn meta_capability_permission_requires_channel_metadata_and_action_grants() {
        let subscribe_only = ConnectionCapabilities {
            subscribe: Some(vec!["*".to_string()]),
            ..Default::default()
        };
        assert!(
            validate_meta_capability_permission(
                &subscribe_only,
                "[meta]chat:room",
                "chat:room",
                "subscribe",
            )
            .is_err(),
            "subscribe alone must not grant metachannel access"
        );

        let metadata_without_subscribe = ConnectionCapabilities {
            subscribe: Some(Vec::new()),
            channel_metadata: Some(vec!["chat:*".to_string()]),
            ..Default::default()
        };
        assert!(
            validate_meta_capability_permission(
                &metadata_without_subscribe,
                "[meta]chat:room",
                "chat:room",
                "subscribe",
            )
            .is_err(),
            "channel-metadata without subscribe must not satisfy subscribe"
        );

        let scoped_meta = ConnectionCapabilities {
            subscribe: Some(vec!["chat:*".to_string()]),
            channel_metadata: Some(vec!["chat:*".to_string()]),
            ..Default::default()
        };
        assert!(
            validate_meta_capability_permission(
                &scoped_meta,
                "[meta]chat:room",
                "chat:room",
                "subscribe",
            )
            .is_ok()
        );
        assert!(
            validate_meta_capability_permission(
                &scoped_meta,
                "[meta]news:room",
                "news:room",
                "subscribe",
            )
            .is_err()
        );

        let presence_without_presence_cap = ConnectionCapabilities {
            subscribe: Some(vec!["presence-chat:*".to_string()]),
            channel_metadata: Some(vec!["presence-chat:*".to_string()]),
            presence: Some(Vec::new()),
            ..Default::default()
        };
        assert!(
            validate_meta_capability_permission(
                &presence_without_presence_cap,
                "[meta]presence-chat:room",
                "presence-chat:room",
                "subscribe",
            )
            .is_err(),
            "presence metachannels must require presence capability"
        );

        let presence_with_all_caps = ConnectionCapabilities {
            subscribe: Some(vec!["presence-chat:*".to_string()]),
            channel_metadata: Some(vec!["presence-chat:*".to_string()]),
            presence: Some(vec!["presence-chat:*".to_string()]),
            ..Default::default()
        };
        assert!(
            validate_meta_capability_permission(
                &presence_with_all_caps,
                "[meta]presence-chat:room",
                "presence-chat:room",
                "subscribe",
            )
            .is_ok()
        );
    }

    #[test]
    fn namespace_permission_denies_subscribe_when_flag_disabled() {
        let namespace = ChannelNamespace {
            name: "chat".to_string(),
            channel_name_pattern: None,
            max_channel_name_length: None,
            annotations_enabled: None,
            allow_user_limited_channels: None,
            allow_subscribe_for_client: Some(false),
            allow_publish_for_client: None,
            allow_presence_for_client: None,
            history: None,
            presence_history: None,
        };

        let err =
            validate_namespace_permission(&namespace, "chat:room-1", "subscribe").unwrap_err();
        assert!(
            err.to_string()
                .contains("Namespace 'chat' does not allow client subscriptions")
        );
    }

    #[test]
    fn namespace_permission_denies_publish_when_flag_disabled() {
        let namespace = ChannelNamespace {
            name: "chat".to_string(),
            channel_name_pattern: None,
            max_channel_name_length: None,
            annotations_enabled: None,
            allow_user_limited_channels: None,
            allow_subscribe_for_client: None,
            allow_publish_for_client: Some(false),
            allow_presence_for_client: None,
            history: None,
            presence_history: None,
        };

        let err = validate_namespace_permission(&namespace, "private-chat:room-1", "publish")
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Namespace 'chat' does not allow client publishes")
        );
    }

    #[test]
    fn capability_permission_denies_subscribe_when_pattern_missing() {
        let capabilities = ConnectionCapabilities {
            subscribe: Some(vec!["news:*".to_string()]),
            publish: None,
            presence: None,
            ..Default::default()
        };

        let err =
            validate_capability_permission(&capabilities, "chat:room-1", "subscribe").unwrap_err();
        assert!(
            err.to_string()
                .contains("Connection is not allowed to subscribe channel 'chat:room-1'")
        );
    }

    #[test]
    fn capability_permission_denies_publish_when_pattern_missing() {
        let capabilities = ConnectionCapabilities {
            subscribe: None,
            publish: Some(vec!["private-news:*".to_string()]),
            presence: None,
            ..Default::default()
        };

        let err = validate_capability_permission(&capabilities, "private-chat:room-1", "publish")
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Connection is not allowed to publish channel 'private-chat:room-1'")
        );
    }

    #[test]
    fn capability_permission_allows_matching_presence_pattern() {
        let capabilities = ConnectionCapabilities {
            subscribe: None,
            publish: None,
            presence: Some(vec!["presence-chat:*".to_string()]),
            ..Default::default()
        };

        assert!(
            validate_capability_permission(&capabilities, "presence-chat:room-1", "subscribe")
                .is_ok()
        );
    }

    #[test]
    fn rewind_validation_rejects_disabled_policy() {
        let app = App::from_policy(
            "app".to_string(),
            "key".to_string(),
            "secret".to_string(),
            true,
            AppPolicy {
                history: Some(AppHistoryConfig {
                    enabled: Some(true),
                    rewind_enabled: Some(false),
                    retention_window_seconds: None,
                    max_messages_per_channel: None,
                    max_bytes_per_channel: None,
                }),
                ..Default::default()
            },
        );
        let global = HistoryConfig {
            enabled: true,
            ..HistoryConfig::default()
        };

        let err = validate_rewind_request(&app, "chat:room-1", true, &global).unwrap_err();
        assert!(
            err.to_string()
                .contains("Channel rewind is disabled by policy for channel 'chat:room-1'")
        );
    }

    #[test]
    fn rewind_validation_namespace_override_beats_app_default() {
        let app = App::from_policy(
            "app".to_string(),
            "key".to_string(),
            "secret".to_string(),
            true,
            AppPolicy {
                history: Some(AppHistoryConfig {
                    enabled: Some(true),
                    rewind_enabled: Some(false),
                    retention_window_seconds: None,
                    max_messages_per_channel: None,
                    max_bytes_per_channel: None,
                }),
                channels: AppChannelsPolicy {
                    channel_namespaces: Some(vec![ChannelNamespace {
                        name: "chat".to_string(),
                        channel_name_pattern: None,
                        max_channel_name_length: None,
                        annotations_enabled: None,
                        allow_user_limited_channels: None,
                        allow_subscribe_for_client: None,
                        allow_publish_for_client: None,
                        allow_presence_for_client: None,
                        history: Some(NamespaceHistoryConfig {
                            rewind_enabled: Some(true),
                            retention_window_seconds: None,
                            max_messages_per_channel: None,
                            max_bytes_per_channel: None,
                        }),
                        presence_history: None,
                    }]),
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        let global = HistoryConfig {
            enabled: true,
            ..HistoryConfig::default()
        };

        assert!(validate_rewind_request(&app, "chat:room-1", true, &global).is_ok());
    }

    #[test]
    fn presence_capability_does_not_satisfy_subscribe_gate() {
        let capabilities = ConnectionCapabilities {
            presence: Some(vec!["presence-room".to_string()]),
            ..Default::default()
        };

        assert!(
            validate_capability_permission(&capabilities, "presence-room", "subscribe").is_ok(),
            "legacy signin capabilities without an explicit subscribe list remain implicit"
        );

        let token_capabilities = ConnectionCapabilities {
            subscribe: Some(Vec::new()),
            presence: Some(vec!["presence-room".to_string()]),
            ..Default::default()
        };

        assert!(
            validate_capability_permission(&token_capabilities, "presence-room", "subscribe")
                .is_err()
        );
        assert!(
            validate_capability_permission(&token_capabilities, "presence-room", "presence")
                .is_ok()
        );
    }

    #[test]
    fn subscribe_capability_does_not_satisfy_presence_gate() {
        let capabilities = ConnectionCapabilities {
            subscribe: Some(vec!["presence-room".to_string()]),
            presence: Some(Vec::new()),
            ..Default::default()
        };

        assert!(
            validate_capability_permission(&capabilities, "presence-room", "subscribe").is_ok()
        );
        assert!(
            validate_capability_permission(&capabilities, "presence-room", "presence").is_err()
        );
    }

    #[test]
    fn ai_client_id_headers_reject_spoofed_client_identity() {
        let message = PusherMessage {
            event: Some("ai-input".to_string()),
            channel: Some("private-ai".to_string()),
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
            extras: Some(MessageExtras {
                ai: Some(AiExtras {
                    opaque: Default::default(),
                    transport: Some(HashMap::from([(
                        "input-client-id".to_string(),
                        "attacker".to_string(),
                    )])),
                    codec: None,
                }),
                ..Default::default()
            }),
            delta_sequence: None,
            delta_conflation_key: None,
        };

        let err = validate_ai_client_id_headers(&message, Some("user-1"), AiPublishTrust::Client)
            .unwrap_err();
        assert_eq!(
            err.code,
            sockudo_protocol::messages::AI_ERROR_CLIENT_ID_SPOOF
        );
    }

    #[test]
    fn ai_client_id_headers_allow_trusted_app_publish() {
        let message = PusherMessage {
            event: Some("ai-output".to_string()),
            channel: Some("private-ai".to_string()),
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
            extras: Some(MessageExtras {
                ai: Some(AiExtras {
                    opaque: Default::default(),
                    transport: Some(HashMap::from([(
                        "run-client-id".to_string(),
                        "server-agent".to_string(),
                    )])),
                    codec: None,
                }),
                ..Default::default()
            }),
            delta_sequence: None,
            delta_conflation_key: None,
        };

        validate_ai_client_id_headers(&message, None, AiPublishTrust::TrustedApp).unwrap();
    }

    #[test]
    fn ai_client_id_headers_reject_empty_unknown_owner_from_untrusted_clients() {
        for key in ["run-client-id", "input-client-id", "step-client-id"] {
            let message = PusherMessage {
                event: Some("ai-input".to_string()),
                channel: Some("private-ai".to_string()),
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
                extras: Some(MessageExtras {
                    ai: Some(AiExtras {
                        opaque: Default::default(),
                        transport: Some(HashMap::from([(key.to_string(), String::new())])),
                        codec: None,
                    }),
                    ..Default::default()
                }),
                delta_sequence: None,
                delta_conflation_key: None,
            };

            let error = validate_ai_client_id_headers(
                &message,
                Some("authenticated-client"),
                AiPublishTrust::Client,
            )
            .expect_err(key);
            assert_eq!(
                error.code,
                sockudo_protocol::messages::AI_ERROR_CLIENT_ID_SPOOF
            );
        }
    }

    #[test]
    fn ai_client_id_headers_allow_empty_native_unknown_owners_for_trusted_app() {
        for key in ["run-client-id", "step-client-id"] {
            let message = PusherMessage {
                event: Some("ai-step-start".to_string()),
                channel: Some("private-ai".to_string()),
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
                extras: Some(MessageExtras {
                    ai: Some(AiExtras {
                        opaque: Default::default(),
                        transport: Some(HashMap::from([(key.to_string(), String::new())])),
                        codec: None,
                    }),
                    ..Default::default()
                }),
                delta_sequence: None,
                delta_conflation_key: None,
            };

            validate_ai_client_id_headers(&message, None, AiPublishTrust::TrustedApp).unwrap();
        }
    }
}
