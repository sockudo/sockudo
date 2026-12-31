// src/adapter/handler/authentication.rs
use super::ConnectionHandler;
use super::types::*;
use crate::channel_manager::ChannelManager;
use sockudo_core::app::App;
use sockudo_core::auth::AuthValidator;
use sockudo_core::error::{Error, Result};
use sockudo_core::websocket::SocketId;

impl ConnectionHandler {
    /// Verifies channel authentication for a subscription request.
    ///
    /// Returns `Ok(true)` when the channel is public, when `#server-to-user-<user_id>` matches
    /// the connection's authenticated user ID, or when the per-channel HMAC signature matches;
    /// returns `Err(SubscriptionError)` wrapping `Error::Auth(_)` when authentication is required
    /// but missing (`error_type() == "authentication_required"`) or the signature is invalid
    /// (`error_type() == "authentication_failed"`).
    ///
    /// For `[meta]<target>` subscriptions whose target is `private-*` or `presence-*`, the HMAC
    /// binds to the exact `[meta]<target>` channel name (not `<target>`) so signatures cannot be
    /// replayed across data and metadata channels. For `[meta]presence-*`, `channel_data` is
    /// optional: omitting it signs `{socket_id}:[meta]presence-...`, while supplying it signs
    /// `{socket_id}:[meta]presence-...:{channel_data}`.
    pub async fn verify_channel_authentication(
        &self,
        app_config: &App,
        socket_id: &SocketId,
        request: &SubscriptionRequest,
    ) -> std::result::Result<bool, SubscriptionError> {
        if sockudo_core::utils::is_server_to_user_channel(&request.channel) {
            self.validate_server_to_user_channel_access(socket_id, app_config, &request.channel)
                .await?;
            return Ok(true);
        }
        // Public channels (including [meta] of public channels) don't need authentication
        if !sockudo_core::utils::channel_requires_authentication(&request.channel) {
            return Ok(true);
        }

        // Private/presence channels require authentication
        let signature = request.auth.as_ref().ok_or_else(|| {
            SubscriptionError::authentication_required(Error::Auth(
                "Authentication signature required for this channel".into(),
            ))
        })?;

        // Create a temporary PusherMessage for signature validation
        let temp_message = sockudo_protocol::messages::PusherMessage {
            channel: Some(request.channel.clone()),
            event: Some("pusher:subscribe".to_string()),
            data: Some(sockudo_protocol::messages::MessageData::Json(
                sonic_rs::json!({
                    "channel": request.channel,
                    "auth": signature,
                    "channel_data": request.channel_data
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

        if !ChannelManager::signature_is_valid(app_config, socket_id, signature, temp_message) {
            return Err(SubscriptionError::authentication_failed(Error::Auth(
                "Invalid authentication signature for this channel".into(),
            )));
        }

        Ok(true)
    }

    pub async fn verify_signin_authentication(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        request: &SignInRequest,
    ) -> Result<()> {
        let auth_validator = AuthValidator::new(self.app_manager.clone());

        // Extract the signature from the auth string (format: "app-key:signature")
        let signature = if let Some(colon_pos) = request.auth.find(':') {
            &request.auth[colon_pos + 1..]
        } else {
            &request.auth
        };

        let is_valid = auth_validator
            .validate_channel_auth(*socket_id, &app_config.key, &request.user_data, signature)
            .await?;

        if !is_valid {
            return Err(Error::Auth("Connection not authorized for signin.".into()));
        }

        Ok(())
    }
}
