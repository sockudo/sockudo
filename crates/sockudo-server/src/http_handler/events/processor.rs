use futures_util::future::join_all;
use sockudo_adapter::{
    ConnectionHandler,
    services::{MessageService, PublishContext},
};
use sockudo_core::app::App;
use sockudo_core::utils::{self, validate_channel_name};
use sockudo_core::websocket::SocketId;
use sockudo_protocol::constants::EVENT_NAME_MAX_LENGTH as DEFAULT_EVENT_NAME_MAX_LENGTH;
use sockudo_protocol::messages::{
    ApiMessageData, InfoQueryParser, MessageData, PusherApiMessage, PusherMessage,
};
use sonic_rs::{Value, json};
use std::{collections::HashMap, sync::Arc};
use tracing::{debug, error, field, instrument, warn};

use super::super::AppError;
use super::super::ai::validate_ai_http_publish;
use super::super::json_response::serialized_json_len;

/// Helper to build cache payload string
fn build_cache_payload(
    event_name: &str,
    event_data: &Value,
    channel: &str,
) -> Result<String, sonic_rs::Error> {
    sonic_rs::to_string(&json!({
        "event": event_name,
        "channel": channel,
        "data": event_data,
    }))
}

/// Helper to process a single event and return channel info if requested
#[instrument(skip(handler, event_data, app, start_time_ms), fields(app_id = app.id, event_name = field::Empty))]
pub(super) async fn process_single_event_parallel(
    handler: &Arc<ConnectionHandler>,
    app: &App,
    event_data: PusherApiMessage,
    collect_info: bool,
    start_time_ms: Option<f64>,
    idempotency_key: Option<String>,
) -> Result<HashMap<String, Value>, AppError> {
    let PusherApiMessage {
        name,
        data: event_payload_data,
        channels,
        channel,
        socket_id: original_socket_id_str,
        info,
        tags,
        delta: delta_flag,
        idempotency_key: _,
        message_id,
        extras,
    } = event_data;

    let event_name_str = name
        .as_deref()
        .ok_or_else(|| AppError::InvalidInput("Event name is required".to_string()))?;
    tracing::Span::current().record("event_name", event_name_str);

    let max_event_name_len = app
        .event_name_limit()
        .unwrap_or(DEFAULT_EVENT_NAME_MAX_LENGTH as u32);
    if event_name_str.len() > max_event_name_len as usize {
        return Err(AppError::LimitExceeded(format!(
            "Event name '{event_name_str}' exceeds maximum length of {max_event_name_len}"
        )));
    }

    if let Some(max_payload_kb) = app.event_payload_limit_kb() {
        let payload_size_bytes = match &event_payload_data {
            Some(ApiMessageData::String(s)) => s.len(),
            Some(ApiMessageData::Json(j_val)) => serialized_json_len(j_val),
            None => "null".len(),
        };
        if payload_size_bytes > (max_payload_kb as usize * 1024) {
            return Err(AppError::PayloadTooLarge(format!(
                "Event payload size ({payload_size_bytes} bytes) for event '{event_name_str}' exceeds limit ({max_payload_kb}KB)"
            )));
        }
    }

    let mapped_socket_id: Option<SocketId> = original_socket_id_str
        .as_ref()
        .and_then(|s| SocketId::from_string(s).ok());

    let target_channels: Vec<String> = match channels {
        Some(ch_list) if !ch_list.is_empty() => {
            if let Some(max_ch_at_once) = app.event_channels_at_once_limit()
                && ch_list.len() > max_ch_at_once as usize
            {
                return Err(AppError::LimitExceeded(format!(
                    "Number of channels ({}) exceeds limit ({})",
                    ch_list.len(),
                    max_ch_at_once
                )));
            }
            ch_list
        }
        None => match channel {
            Some(ch_str) => vec![ch_str],
            None => {
                warn!("missing channels or channel in event");
                return Err(AppError::MissingChannelInfo);
            }
        },
        Some(_) => {
            warn!("empty channels list in event");
            return Err(AppError::MissingChannelInfo);
        }
    };

    let message_data = match event_payload_data {
        Some(ApiMessageData::String(s)) => MessageData::String(s),
        Some(ApiMessageData::Json(j_val)) => MessageData::String(j_val.to_string()),
        None => MessageData::String("null".to_string()),
    };
    let message_tags: Option<std::collections::BTreeMap<String, String>> =
        tags.map(|h| h.into_iter().collect());
    let force_full = matches!(delta_flag, Some(false));

    // Fast path for the 99% common single-channel publish: move payload fields
    // directly into `PusherMessage` with zero `Arc` wrappers or clones.
    if target_channels.len() == 1 {
        let target_channel_str = target_channels
            .into_iter()
            .next()
            .expect("single-channel fast path has one channel");
        let channel_info = publish_to_single_channel(
            handler,
            app,
            target_channel_str,
            name,
            message_data,
            message_tags,
            message_id,
            idempotency_key,
            extras,
            info.as_deref(),
            mapped_socket_id,
            collect_info,
            start_time_ms,
            force_full,
        )
        .await?;
        let mut final_channels_info_map = HashMap::new();
        if let Some((channel_name, info_value)) = channel_info {
            final_channels_info_map.insert(channel_name, info_value);
        }
        return Ok(final_channels_info_map);
    }

    let channel_processing_futures = target_channels.into_iter().map(|target_channel_str| {
        let name_ref = &name;
        let data_ref = &message_data;
        let tags_ref = &message_tags;
        let message_id_ref = &message_id;
        let idempotency_key_ref = &idempotency_key;
        let extras_ref = &extras;
        let info_ref = info.as_deref();

        async move {
            publish_to_single_channel(
                handler,
                app,
                target_channel_str,
                name_ref.clone(),
                data_ref.clone(),
                tags_ref.clone(),
                message_id_ref.clone(),
                idempotency_key_ref.clone(),
                extras_ref.clone(),
                info_ref,
                mapped_socket_id,
                collect_info,
                start_time_ms,
                force_full,
            )
            .await
        }
    });

    let results: Vec<Result<Option<(String, Value)>, AppError>> =
        join_all(channel_processing_futures).await;

    let mut final_channels_info_map = HashMap::new();
    for result in results {
        match result {
            Ok(Some((channel_name, info_value))) => {
                final_channels_info_map.insert(channel_name, info_value);
            }
            Ok(None) => {}
            Err(e) => {
                return Err(e);
            }
        }
    }

    Ok(final_channels_info_map)
}

#[allow(clippy::too_many_arguments)]
async fn publish_to_single_channel(
    handler: &Arc<ConnectionHandler>,
    app: &App,
    target_channel_str: String,
    event_name: Option<String>,
    message_data: MessageData,
    message_tags: Option<std::collections::BTreeMap<String, String>>,
    message_id: Option<String>,
    idempotency_key: Option<String>,
    extras: Option<sockudo_protocol::messages::MessageExtras>,
    info: Option<&str>,
    socket_id: Option<SocketId>,
    collect_info: bool,
    start_time_ms: Option<f64>,
    force_full: bool,
) -> Result<Option<(String, Value)>, AppError> {
    debug!(channel = %target_channel_str, "processing channel for event");

    let event_name_str = event_name.as_deref().unwrap_or_default();
    validate_channel_name(app, &target_channel_str).await?;
    validate_ai_http_publish(
        handler.as_ref(),
        app,
        &target_channel_str,
        event_name_str,
        message_id.as_deref(),
        extras.as_ref(),
    )
    .await?;

    let cache_payload_str = if utils::is_cache_channel(&target_channel_str) {
        let message_data_value =
            sonic_rs::to_value(&message_data).map_err(AppError::SerializationError)?;
        match build_cache_payload(event_name_str, &message_data_value, &target_channel_str) {
            Ok(serialized) => Some(serialized),
            Err(e) => {
                error!(channel = %target_channel_str, error = %e, "Failed to serialize event data for caching");
                None
            }
        }
    } else {
        None
    };

    let resolved_message_id = if handler.server_options().connection_recovery.enabled {
        message_id.or_else(|| Some(uuid::Uuid::new_v4().to_string()))
    } else {
        message_id
    };

    let message_to_send = PusherMessage {
        channel: Some(target_channel_str.clone()),
        name: None,
        event: event_name,
        data: Some(message_data),
        user_id: None,
        tags: message_tags,
        sequence: None,
        conflation_key: None,
        message_id: resolved_message_id,
        stream_id: None,
        serial: None,
        idempotency_key: idempotency_key.clone(),
        extras,
        delta_sequence: None,
        delta_conflation_key: None,
    };

    let publish_result = MessageService::new(Arc::clone(handler))
        .publish_message_with_timing(
            app,
            &target_channel_str,
            message_to_send,
            PublishContext {
                publisher_socket_id: socket_id,
                exclude_socket: socket_id,
                idempotency_key,
                ..PublishContext::default()
            },
            start_time_ms,
            force_full,
        )
        .await?;

    let mut collected_channel_specific_info: Option<(String, Value)> = None;
    if collect_info {
        let is_presence = target_channel_str.starts_with("presence-");
        let mut current_channel_info_map = sonic_rs::Object::new();

        let receipt = publish_result.receipt;
        current_channel_info_map.insert("acknowledgement_id", json!(receipt.acknowledgement_id));
        if let Some(message_serial) = receipt.message_serial {
            current_channel_info_map.insert("message_serial", json!(message_serial));
        }
        if let Some(history_serial) = receipt.history_serial {
            current_channel_info_map.insert("history_serial", json!(history_serial));
        }
        if let Some(delivery_serial) = receipt.delivery_serial {
            current_channel_info_map.insert("delivery_serial", json!(delivery_serial));
        }
        if let Some(version_serial) = receipt.version_serial {
            current_channel_info_map.insert("version_serial", json!(version_serial));
        }

        if is_presence && info.wants_user_count() {
            match handler
                .connection_manager()
                .get_local_channel_members(&app.id, &target_channel_str)
                .await
            {
                Ok(members_map) => {
                    current_channel_info_map.insert("user_count", json!(members_map.len()));
                }
                Err(e) => {
                    warn!(channel = %target_channel_str, error = %e, "failed to get user count for presence channel");
                }
            }
        }

        if info.wants_subscription_count() {
            let count = handler
                .connection_manager()
                .get_channel_socket_count(&app.id, &target_channel_str)
                .await;
            current_channel_info_map.insert("subscription_count", json!(count));
        }

        if !current_channel_info_map.is_empty() {
            collected_channel_specific_info = Some((
                target_channel_str.clone(),
                current_channel_info_map.into_value(),
            ));
        }
    }

    // Handle caching for cacheable channels.
    if let Some(cache_payload_str) = cache_payload_str {
        let cache_key_str = format!("app:{}:channel:{}:cache_miss", app.id, target_channel_str);
        match handler
            .cache_manager()
            .set(&cache_key_str, &cache_payload_str, 3600)
            .await
        {
            Ok(_) => {
                debug!(channel = %target_channel_str, cache_key = %cache_key_str, "Cached event for channel");
            }
            Err(e) => {
                error!(channel = %target_channel_str, cache_key = %cache_key_str, error = %e, "failed to cache event for channel");
            }
        }
    }

    Ok(collected_channel_specific_info)
}
