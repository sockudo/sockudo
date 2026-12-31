#![allow(unused_variables)]
#![allow(unused_assignments)]
// src/adapter/handler/signin_management.rs
use super::ConnectionHandler;
use super::types::*;
use sockudo_core::app::App;
use sockudo_core::capability_token::TokenAuthContext;
use sockudo_core::error::{Error, Result};
use sockudo_core::websocket::{ConnectionCapabilities, SocketId, UserInfo};
use sockudo_protocol::messages::PusherMessage;
use sonic_rs::Value;
use sonic_rs::prelude::*;
use tracing::{info, warn};

impl ConnectionHandler {
    pub fn parse_and_validate_user_data(&self, user_data_str: &str) -> Result<UserInfo> {
        let user_info_val: Value = sonic_rs::from_str(user_data_str)
            .map_err(|e| Error::Auth(format!("Invalid user_data JSON: {e}")))?;

        let user_id = user_info_val
            .get("id")
            .and_then(|id| id.as_str())
            .ok_or_else(|| Error::Auth("Missing 'id' field in user_data".into()))?
            .to_string();

        let watchlist = user_info_val
            .get("watchlist")
            .and_then(|w| w.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(|s| s.to_string()))
                    .collect::<Vec<String>>()
            });

        let capabilities = user_info_val
            .get("capabilities")
            .cloned()
            .map(|value| sonic_rs::from_value::<ConnectionCapabilities>(&value))
            .transpose()
            .map_err(|e| Error::Auth(format!("Invalid capabilities in user_data: {e}")))?;

        let meta = user_info_val.get("meta").cloned();

        Ok(UserInfo {
            id: user_id,
            watchlist,
            info: Some(user_info_val),
            capabilities,
            meta,
        })
    }

    pub async fn update_connection_with_user_info(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        user_info: &UserInfo,
    ) -> Result<()> {
        let connection_arc = self
            .connection_manager
            .get_connection(socket_id, &app_config.id)
            .await
            .ok_or(Error::ConnectionNotFound)?;

        validate_signin_token_boundary(connection_arc.get_token_auth_context().await.as_ref())?;

        // Clear authentication timeout since user is now signed in
        self.clear_user_authentication_timeout(&app_config.id, socket_id)
            .await?;

        let previous_user_id = {
            let mut conn_locked = connection_arc.inner.lock().await;
            if conn_locked.state.disconnecting {
                return Err(Error::ConnectionClosed(
                    "connection is disconnecting".to_string(),
                ));
            }
            let previous = conn_locked.state.user_id.clone();
            conn_locked.set_user_info(user_info.clone());
            previous
        };

        if previous_user_id.as_deref() != Some(user_info.id.as_str())
            && let Some(ref prev_id) = previous_user_id
        {
            self.connection_manager
                .remove_user_socket(prev_id, socket_id, &app_config.id)
                .await?;
            let prev_channel = format!(
                "{}{}",
                sockudo_core::utils::SERVER_TO_USER_CHANNEL_PREFIX,
                prev_id
            );
            let in_prev_channel = if connection_arc
                .channel_state
                .contains_key(prev_channel.as_str())
            {
                true
            } else {
                match self
                    .connection_manager
                    .is_in_channel(&app_config.id, &prev_channel, socket_id)
                    .await
                {
                    Ok(in_channel) => in_channel,
                    Err(e) => {
                        warn!(
                            app_id = %app_config.id,
                            socket_id = %socket_id,
                            channel = %prev_channel,
                            error = %e,
                            "failed to check previous server-to-user channel membership during signin"
                        );
                        false
                    }
                }
            };
            if in_prev_channel {
                let unsubscribed = match crate::channel_manager::ChannelManager::unsubscribe_local(
                    &self.connection_manager,
                    &socket_id.to_string(),
                    &prev_channel,
                    &app_config.id,
                    Some(prev_id),
                )
                .await
                {
                    Ok(leave_response) => {
                        if let Some(metrics) = &self.metrics {
                            let channel_type =
                                sockudo_core::channel::ChannelType::from_name(&prev_channel)
                                    .as_str();
                            if leave_response.left {
                                metrics.mark_channel_unsubscription(&app_config.id, channel_type);
                            }
                            if leave_response.vacated_locally {
                                metrics.mark_channel_deactivated(&app_config.id, channel_type);
                            }
                        }
                        true
                    }
                    Err(e) => {
                        warn!(
                            app_id = %app_config.id,
                            socket_id = %socket_id,
                            channel = %prev_channel,
                            error = %e,
                            "failed to unsubscribe previous server-to-user channel during signin"
                        );
                        false
                    }
                };
                connection_arc.unsubscribe_from_channel(&prev_channel).await;
                if unsubscribed
                    && let Err(e) = self
                        .send_unsubscribe_count_notifications(app_config, &prev_channel)
                        .await
                {
                    warn!(
                        app_id = %app_config.id,
                        socket_id = %socket_id,
                        channel = %prev_channel,
                        error = %e,
                        "failed to emit unsubscribe count notifications during signin"
                    );
                }
            }
        }

        // Re-add user to adapter's tracking (this updates user associations)
        self.connection_manager
            .add_user(connection_arc.clone())
            .await?;

        Ok(())
    }

    pub async fn handle_signin_watchlist(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        user_info: &UserInfo,
    ) -> Result<Vec<PusherMessage>> {
        let mut watchlist_events = Vec::new();
        let mut watchers_to_notify = Vec::new();

        if app_config.watchlist_events_enabled()
            && let Some(watchlist) = user_info.watchlist.as_ref()
        {
            info!(
                user_id = %user_info.id,
                watched_count = watchlist.len(),
                "processing watchlist for user"
            );

            // Add user to watchlist manager and get initial status events
            let events = self
                .watchlist_manager
                .add_user_with_watchlist(
                    &app_config.id,
                    &user_info.id,
                    *socket_id,
                    user_info.watchlist.clone(),
                )
                .await?;

            watchlist_events = events;

            // Get watchers who should be notified that this user came online
            watchers_to_notify = self
                .get_watchers_for_user(&app_config.id, &user_info.id)
                .await?;

            info!(
                user_id = %user_info.id,
                watchlist_event_count = watchlist_events.len(),
                watcher_count = watchers_to_notify.len(),
                "user signed in with watchlist"
            );

            // Send watchlist events to the newly signed-in user
            for event in &watchlist_events {
                if let Err(e) = self
                    .connection_manager
                    .send_message(&app_config.id, socket_id, event.clone())
                    .await
                {
                    warn!(
                        user_id = %user_info.id,
                        error = %e,
                        "failed to send watchlist event to user"
                    );
                }
            }

            // Notify watchers that this user came online
            if !watchers_to_notify.is_empty() {
                let online_event =
                    PusherMessage::watchlist_online_event(vec![user_info.id.clone()]);

                for watcher_socket_id in watchers_to_notify {
                    if let Err(e) = self
                        .connection_manager
                        .send_message(&app_config.id, &watcher_socket_id, online_event.clone())
                        .await
                    {
                        warn!(
                            socket_id = %watcher_socket_id,
                            error = %e,
                            "failed to send online notification to watcher"
                        );
                    }
                }
            }
        }

        Ok(watchlist_events)
    }

    pub async fn send_signin_success(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        request: &SignInRequest,
    ) -> Result<()> {
        let success_message = PusherMessage::signin_success(request.user_data.clone());

        self.connection_manager
            .send_message(&app_config.id, socket_id, success_message)
            .await
    }

    pub(crate) async fn get_watchers_for_user(
        &self,
        app_id: &str,
        user_id: &str,
    ) -> Result<Vec<SocketId>> {
        let mut watcher_sockets = Vec::new();

        // Get all users who are watching this user
        let watchers = self
            .watchlist_manager
            .get_watchers_for_user(app_id, user_id)
            .await?;

        // For each watcher, get their active socket IDs
        let connection_manager = &self.connection_manager;
        for watcher_user_id in watchers {
            let user_sockets = connection_manager
                .get_user_sockets(&watcher_user_id, app_id)
                .await?;

            for socket_ref in user_sockets {
                let socket_guard = socket_ref.inner.lock().await;
                watcher_sockets.push(socket_guard.state.socket_id);
            }
        }

        Ok(watcher_sockets)
    }
}

fn validate_signin_token_boundary(token_context: Option<&TokenAuthContext>) -> Result<()> {
    if token_context.is_some() {
        return Err(Error::Auth(
            "signin is not allowed on capability-token authenticated connections".to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_authenticated_connections_cannot_sign_in_again() {
        let token_context = TokenAuthContext {
            client_id: "client-1".to_string(),
            capabilities: ConnectionCapabilities::default(),
            jti: "jti-1".to_string(),
            exp: 1,
        };

        let error = validate_signin_token_boundary(Some(&token_context)).unwrap_err();

        assert!(
            error
                .to_string()
                .contains("signin is not allowed on capability-token authenticated connections")
        );
    }

    #[test]
    fn non_token_connections_can_use_legacy_signin() {
        validate_signin_token_boundary(None).unwrap();
    }
}
