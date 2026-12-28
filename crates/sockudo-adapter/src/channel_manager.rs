use crate::ConnectionManager;
use ahash::AHashMap;
use moka::future::Cache;
use serde::{Deserialize, Serialize};
use sockudo_core::app::App;
use sockudo_core::channel::ChannelType;
use sockudo_core::channel::PresenceMemberInfo;
use sockudo_core::error::Error;
use sockudo_core::token::{Token, secure_compare};
use sockudo_core::websocket::SocketId;
use sockudo_protocol::messages::{MessageData, PusherMessage};
use sonic_rs::prelude::*;
use sonic_rs::{Value, json};

use std::sync::Arc;

struct ChannelLeave {
    channel_name: String,
    app_id: String,
    was_removed: bool,
    local_vacated: bool,
    local_remaining: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PresenceMember {
    pub(crate) user_id: Box<str>,
    pub(crate) user_info: Value,
    pub(crate) socket_id: Option<Box<str>>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JoinResponse {
    pub(crate) success: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channel_connections: Option<usize>,
    /// This subscribe took the channel from 0 to 1 on the local node. Drives the
    /// per-pod active-channels gauge.
    #[serde(default)]
    pub activated_locally: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub member: Option<PresenceMember>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub _type: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LeaveResponse {
    pub(crate) left: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remaining_connections: Option<usize>,
    /// Last local socket left the channel. Don't derive this from a count read.
    #[serde(default)]
    pub vacated_locally: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub member: Option<PresenceMember>,
}

pub struct ChannelManager;

// Static cache for channel types to avoid repeated parsing
// Using moka async cache for efficient concurrent access and proper LRU behavior
static CHANNEL_TYPE_CACHE: std::sync::LazyLock<Cache<String, ChannelType>> =
    std::sync::LazyLock::new(|| Cache::builder().max_capacity(1000).build());

impl ChannelManager {
    async fn get_channel_type(channel_name: &str) -> ChannelType {
        // Try to get from cache, with proper LRU position update
        if let Some(channel_type) = CHANNEL_TYPE_CACHE.get(channel_name).await {
            return channel_type;
        }

        // Not found in cache, compute and insert
        let channel_type = ChannelType::from_name(channel_name);
        CHANNEL_TYPE_CACHE
            .insert(channel_name.to_string(), channel_type)
            .await;

        channel_type
    }

    fn create_success_join_response(
        channel_connections: usize,
        activated_locally: bool,
        member: Option<PresenceMember>,
    ) -> JoinResponse {
        JoinResponse {
            success: true,
            channel_connections: Some(channel_connections),
            activated_locally,
            member,
            auth_error: None,
            error_message: None,
            error_code: None,
            _type: None,
        }
    }

    fn create_leave_response(
        left: bool,
        remaining_connections: usize,
        vacated_locally: bool,
        member: Option<PresenceMember>,
    ) -> LeaveResponse {
        LeaveResponse {
            left,
            remaining_connections: Some(remaining_connections),
            vacated_locally,
            member,
        }
    }

    pub async fn subscribe_local(
        connection_manager: &Arc<dyn ConnectionManager + Send + Sync>,
        socket_id: &str,
        data: &PusherMessage,
        channel_name: &str,
        is_authenticated: bool,
        app_id: &str,
    ) -> Result<JoinResponse, Error> {
        let t_start = std::time::Instant::now();

        // Use direct ChannelType::from_name instead of async cache lookup (optimization)
        let t_before_channel_type = t_start.elapsed().as_micros();
        let channel_type = ChannelType::from_name(channel_name);
        let t_after_channel_type = t_start.elapsed().as_micros();

        if (channel_type.requires_authentication()
            || sockudo_core::utils::channel_requires_authentication(channel_name))
            && !is_authenticated
        {
            return Err(Error::Auth("Channel requires authentication".into()));
        }

        let socket_id_owned = SocketId::from_string(socket_id).unwrap_or_else(|_| SocketId::new());

        // Parse presence data early to fail fast before any locking
        let t_before_parse = t_start.elapsed().as_micros();
        let member = if channel_type == ChannelType::Presence {
            Some(Self::parse_presence_data(&data.data)?)
        } else {
            None
        };
        let t_after_parse = t_start.elapsed().as_micros();

        // Local transition only. Cluster-wide counts are intentionally kept out
        // of the subscribe hot path; callers that need them can query after the
        // client acknowledgement has been sent.
        let t_before_lock = t_start.elapsed().as_micros();
        let (newly_subscribed, activated_locally, local_connections) = connection_manager
            .add_to_channel_and_count_local(app_id, channel_name, &socket_id_owned)
            .await?;
        let is_already_in_channel = !newly_subscribed;
        let t_after_lock = t_start.elapsed().as_micros();

        if is_already_in_channel {
            tracing::debug!(
                channel = %channel_name,
                local_count = local_connections,
                total_us = t_start.elapsed().as_micros(),
                local_update_us = t_after_lock - t_before_lock,
                "perf channel_manager already subscribed"
            );

            return Ok(JoinResponse {
                success: true,
                channel_connections: Some(local_connections),
                activated_locally,
                member: None,
                auth_error: None,
                error_message: None,
                error_code: None,
                _type: None,
            });
        }

        let total = t_start.elapsed().as_micros();
        tracing::debug!(
            channel = %channel_name,
            total_us = total,
            channel_type_us = t_after_channel_type - t_before_channel_type,
            parse_us = t_after_parse - t_before_parse,
            single_lock_us = t_after_lock - t_before_lock,
            "perf channel_manager subscribe"
        );

        Ok(Self::create_success_join_response(
            local_connections,
            activated_locally,
            member,
        ))
    }

    pub async fn subscribe(
        connection_manager: &Arc<dyn ConnectionManager + Send + Sync>,
        socket_id: &str,
        data: &PusherMessage,
        channel_name: &str,
        is_authenticated: bool,
        app_id: &str,
    ) -> Result<JoinResponse, Error> {
        let mut response = Self::subscribe_local(
            connection_manager,
            socket_id,
            data,
            channel_name,
            is_authenticated,
            app_id,
        )
        .await?;

        if response.success {
            response.channel_connections = Some(
                connection_manager
                    .get_channel_socket_count(app_id, channel_name)
                    .await,
            );
        }

        Ok(response)
    }

    pub async fn unsubscribe_local(
        connection_manager: &Arc<dyn ConnectionManager + Send + Sync>,
        socket_id: &str,
        channel_name: &str,
        app_id: &str,
        user_id: Option<&str>,
    ) -> Result<LeaveResponse, Error> {
        let socket_id_owned = SocketId::from_string(socket_id).unwrap_or_else(|_| SocketId::new());
        let channel_type = ChannelType::from_name(channel_name);

        let member = if channel_type == ChannelType::Presence {
            if let Some(user_id) = user_id {
                connection_manager
                    .get_presence_member(app_id, channel_name, &socket_id_owned)
                    .await
                    .map(|member| PresenceMember {
                        user_id: user_id.to_string().into_boxed_str(),
                        user_info: member.user_info.unwrap_or_default(),
                        socket_id: None,
                    })
            } else {
                None
            }
        } else {
            None
        };

        let (socket_removed, vacated, local_remaining) = connection_manager
            .remove_from_channel_and_count_local(app_id, channel_name, &socket_id_owned)
            .await?;

        // Clears the channel's filter index and prunes the empty namespace, which
        // remove_from_channel does not do.
        if local_remaining == 0 {
            connection_manager
                .remove_channel(app_id, channel_name)
                .await;
        }

        Ok(Self::create_leave_response(
            socket_removed,
            local_remaining,
            vacated,
            member,
        ))
    }

    pub async fn unsubscribe(
        connection_manager: &Arc<dyn ConnectionManager + Send + Sync>,
        socket_id: &str,
        channel_name: &str,
        app_id: &str,
        user_id: Option<&str>,
    ) -> Result<LeaveResponse, Error> {
        let socket_id_owned = SocketId::from_string(socket_id).unwrap_or_else(|_| SocketId::new());
        let channel_type = Self::get_channel_type(channel_name).await;

        // Get presence member info before removal if needed (separate lock scope)
        let member = if channel_type == ChannelType::Presence {
            if let Some(user_id) = user_id {
                let members = connection_manager
                    .get_channel_members(app_id, channel_name)
                    .await?;

                members.get(user_id).map(|member| PresenceMember {
                    user_id: member.user_id.clone().into_boxed_str(),
                    user_info: member.user_info.clone().unwrap_or_default(),
                    socket_id: None,
                })
            } else {
                None
            }
        } else {
            None
        };

        // Remove socket and handle cleanup atomically
        let (socket_removed, vacated, remaining_connections) = {
            let (socket_removed, vacated) = connection_manager
                .remove_from_channel(app_id, channel_name, &socket_id_owned)
                .await?;

            let remaining = connection_manager
                .get_channel_socket_count(app_id, channel_name)
                .await;

            // Clean up empty channels
            if remaining == 0 {
                connection_manager
                    .remove_channel(app_id, channel_name)
                    .await;
            }

            (socket_removed, vacated, remaining)
        };

        Ok(Self::create_leave_response(
            socket_removed,
            remaining_connections,
            vacated,
            member,
        ))
    }

    fn parse_presence_data(data: &Option<MessageData>) -> Result<PresenceMember, Error> {
        let channel_data = data
            .as_ref()
            .ok_or_else(|| Error::Channel("Missing presence data".into()))?;

        match channel_data {
            MessageData::Structured {
                channel_data,
                extra,
                ..
            } => {
                let channel_data_str = channel_data
                    .as_ref()
                    .ok_or_else(|| Error::Channel("Missing channel_data".into()))?;

                // Parse JSON directly into the fields we need, avoiding intermediate Value
                let parsed: sonic_rs::Value = sonic_rs::from_str(channel_data_str)
                    .map_err(|_| Error::Channel("Invalid JSON in channel_data".into()))?;

                Self::extract_presence_member(&parsed, extra)
            }
            MessageData::Json(data) => Self::extract_presence_member(data, &Default::default()),
            _ => Err(Error::Channel("Invalid presence data format".into())),
        }
    }

    fn extract_presence_member(
        data: &Value,
        extra: &AHashMap<String, Value>,
    ) -> Result<PresenceMember, Error> {
        // For structured data, channel_data is already parsed
        if let Some(channel_data_str) = data.get("channel_data").and_then(|v| v.as_str()) {
            // Parse the inner JSON
            let user_data: Value = sonic_rs::from_str(channel_data_str)
                .map_err(|_| Error::Channel("Invalid JSON in channel_data".into()))?;

            let user_id = user_data
                .get("user_id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| Error::Channel("Missing user_id in channel_data".into()))?;

            // Clone user_info only once
            let user_info = user_data
                .get("user_info")
                .cloned()
                .unwrap_or_else(|| json!({}));

            let socket_id = extra.get("socket_id").and_then(|v| v.as_str());

            Ok(PresenceMember {
                user_id: user_id.to_string().into_boxed_str(),
                user_info,
                socket_id: socket_id.map(|s| s.to_string().into_boxed_str()),
            })
        } else {
            // Direct JSON case - look for user_id and user_info directly
            let user_id = data
                .get("user_id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| Error::Channel("Missing user_id in presence data".into()))?;

            let user_info = data.get("user_info").cloned().unwrap_or_else(|| json!({}));

            let socket_id = extra.get("socket_id").and_then(|v| v.as_str());

            Ok(PresenceMember {
                user_id: user_id.to_string().into_boxed_str(),
                user_info,
                socket_id: socket_id.map(|s| s.to_string().into_boxed_str()),
            })
        }
    }

    pub fn signature_is_valid(
        app_config: &App,
        socket_id: &SocketId,
        signature: &str,
        message: PusherMessage,
    ) -> bool {
        let expected = Self::get_expected_signature(app_config, socket_id, message);
        secure_compare(signature, &expected)
    }

    pub fn get_expected_signature(
        app_config: &App,
        socket_id: &SocketId,
        message: PusherMessage,
    ) -> String {
        let token = Token::new(app_config.key.clone(), app_config.secret.clone());
        format!(
            "{}:{}",
            app_config.key,
            token.sign(&Self::get_data_to_sign_for_signature(socket_id, message))
        )
    }

    fn get_data_to_sign_for_signature(socket_id: &SocketId, message: PusherMessage) -> String {
        let message_data = message.data.unwrap();

        // Pre-calculate capacity for string building
        let socket_id_str = socket_id.to_string();
        let socket_id_len = socket_id_str.len();

        match message_data {
            MessageData::Structured {
                channel_data,
                channel,
                ..
            } => {
                let channel = channel.unwrap();
                let channel_data = channel_data.unwrap_or_default();
                let is_presence = sockudo_core::utils::meta_channel_target(&channel)
                    .unwrap_or(&channel)
                    .starts_with("presence-");

                if is_presence && !channel_data.is_empty() {
                    // Pre-allocate with known capacity: socket_id + ":" + channel + ":" + channel_data
                    let mut result = String::with_capacity(
                        socket_id_len + 2 + channel.len() + channel_data.len(),
                    );
                    result.push_str(&socket_id_str);
                    result.push(':');
                    result.push_str(&channel);
                    result.push(':');
                    result.push_str(&channel_data);
                    result
                } else {
                    // Pre-allocate with known capacity: socket_id + ":" + channel
                    let mut result = String::with_capacity(socket_id_len + 1 + channel.len());
                    result.push_str(&socket_id_str);
                    result.push(':');
                    result.push_str(&channel);
                    result
                }
            }
            MessageData::Json(data) => {
                let channel = data.get("channel").and_then(|v| v.as_str()).unwrap_or("");
                let channel_data = data
                    .get("channel_data")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let is_presence = sockudo_core::utils::meta_channel_target(channel)
                    .unwrap_or(channel)
                    .starts_with("presence-");

                if is_presence && !channel_data.is_empty() {
                    let mut result = String::with_capacity(
                        socket_id_len + 2 + channel.len() + channel_data.len(),
                    );
                    result.push_str(&socket_id_str);
                    result.push(':');
                    result.push_str(channel);
                    result.push(':');
                    result.push_str(channel_data);
                    result
                } else {
                    let mut result = String::with_capacity(socket_id_len + 1 + channel.len());
                    result.push_str(&socket_id_str);
                    result.push(':');
                    result.push_str(channel);
                    result
                }
            }
            MessageData::String(data) => {
                let parsed_data: Value = sonic_rs::from_str(&data).unwrap_or_default();
                let channel = parsed_data
                    .get("channel")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let channel_data = parsed_data
                    .get("channel_data")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let is_presence = sockudo_core::utils::meta_channel_target(channel)
                    .unwrap_or(channel)
                    .starts_with("presence-");

                if is_presence && !channel_data.is_empty() {
                    let mut result = String::with_capacity(
                        socket_id_len + 2 + channel.len() + channel_data.len(),
                    );
                    result.push_str(&socket_id_str);
                    result.push(':');
                    result.push_str(channel);
                    result.push(':');
                    result.push_str(channel_data);
                    result
                } else {
                    let mut result = String::with_capacity(socket_id_len + 1 + channel.len());
                    result.push_str(&socket_id_str);
                    result.push(':');
                    result.push_str(channel);
                    result
                }
            }
            MessageData::Binary(_) => socket_id_str,
        }
    }

    pub async fn get_channel_members(
        connection_manager: &Arc<dyn ConnectionManager + Send + Sync>,
        app_id: &str,
        channel: &str,
    ) -> Result<AHashMap<String, PresenceMemberInfo>, Error> {
        connection_manager
            .get_channel_members(app_id, channel)
            .await
    }

    /// Batch unsubscribe operation for multiple channels.
    /// Returns results with channel names for explicit correlation.
    /// Uses a single batched cross-node query instead of one per channel.
    ///
    /// Each result is `(was_removed, total_remaining, local_vacated)`.
    /// `total_remaining` is cluster-wide (for webhooks and subscription_count).
    /// `local_vacated` is true when the channel became empty on the local node.
    pub async fn batch_unsubscribe(
        connection_manager: &Arc<dyn ConnectionManager + Send + Sync>,
        operations: Vec<(String, String, String)>, // (socket_id, channel_name, app_id)
    ) -> Result<Vec<(String, Result<(bool, usize, bool), Error>)>, Error> {
        if operations.is_empty() {
            return Ok(Vec::new());
        }

        // Remove sockets locally and collect local counts (no cross-node traffic)
        let mut local_results: Vec<Result<ChannelLeave, (String, Error)>> =
            Vec::with_capacity(operations.len());

        for (socket_id, channel_name, app_id) in &operations {
            let socket_id_owned = match SocketId::from_string(socket_id) {
                Ok(sid) => sid,
                Err(e) => {
                    local_results.push(Err((
                        channel_name.clone(),
                        Error::Connection(format!("Invalid socket ID: {}", e)),
                    )));
                    continue;
                }
            };

            match connection_manager
                .remove_from_channel(app_id, channel_name, &socket_id_owned)
                .await
            {
                Ok((was_removed, local_vacated)) => {
                    let local_remaining = connection_manager
                        .get_local_channel_socket_count(app_id, channel_name)
                        .await;
                    local_results.push(Ok(ChannelLeave {
                        channel_name: channel_name.clone(),
                        app_id: app_id.clone(),
                        was_removed,
                        local_vacated,
                        local_remaining,
                    }));
                }
                Err(e) => {
                    local_results.push(Err((channel_name.clone(), e)));
                }
            }
        }

        // Batched remote query for all channels (deduplicated per app)
        let mut channels_by_app: AHashMap<String, Vec<String>> = AHashMap::new();
        for r in local_results.iter().flatten() {
            let (channel_name, app_id) = (&r.channel_name, &r.app_id);
            channels_by_app
                .entry(app_id.clone())
                .or_default()
                .push(channel_name.clone());
        }
        for channels in channels_by_app.values_mut() {
            channels.sort_unstable();
            channels.dedup();
        }

        let mut remote_counts: AHashMap<(String, String), usize> = AHashMap::new();
        for (app_id, channels) in &channels_by_app {
            let channel_refs: Vec<&str> = channels.iter().map(|s| s.as_str()).collect();
            match connection_manager
                .get_batch_channel_socket_counts(app_id, &channel_refs)
                .await
            {
                Ok(counts) => {
                    for (channel, count) in counts {
                        remote_counts.insert((app_id.clone(), channel), count);
                    }
                }
                Err(e) => {
                    tracing::error!(
                        app_id = %app_id,
                        error = %e,
                        "batch channel socket count failed, webhook counts will reflect local node only"
                    );
                }
            }
        }

        // Merge local and remote counts, clean up empty channels
        let mut results = Vec::with_capacity(local_results.len());
        let mut channels_to_cleanup: Vec<(String, String)> = Vec::new();

        for result in local_results {
            match result {
                Ok(ChannelLeave {
                    channel_name,
                    app_id,
                    was_removed,
                    local_vacated,
                    local_remaining,
                }) => {
                    let remote = remote_counts
                        .remove(&(app_id.clone(), channel_name.clone()))
                        .unwrap_or(0);
                    let total = local_remaining + remote;

                    if total == 0 {
                        channels_to_cleanup.push((app_id, channel_name.clone()));
                    }
                    results.push((channel_name, Ok((was_removed, total, local_vacated))));
                }
                Err((channel_name, e)) => {
                    results.push((channel_name, Err(e)));
                }
            }
        }

        // Clean up empty channels
        for (app_id, channel_name) in channels_to_cleanup {
            connection_manager
                .remove_channel(&app_id, &channel_name)
                .await;
        }

        Ok(results)
    }
}
