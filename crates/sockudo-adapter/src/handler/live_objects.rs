//! Native V2 object requests and ordered, opt-in snapshot delivery.
//!
//! The subscription lives exactly as long as its socket/channel entry. Object
//! serials are independent of pub/sub history, so a lagged receiver can resume
//! from an atomic snapshot without inserting a gap in ordinary message replay.

use super::ConnectionHandler;
use ahash::AHashMap;
use bytes::Bytes;
use serde_json::{Value, json};
use sockudo_core::{
    app::App,
    channel::ChannelType,
    error::{Error, Result},
    utils::{is_meta_channel, is_wildcard_subscription_pattern},
    websocket::{ConnectionCapabilities, SocketId, WebSocketRef},
};
use sockudo_live_objects::{Change, LiveError, LiveObjects};
use sockudo_protocol::{
    ProtocolVersion, WireFormat,
    constants::{EVENT_OBJECT, EVENT_OBJECT_ACK, EVENT_OBJECT_SYNC},
    messages::{MessageData, PusherMessage},
    wire::serialize_message,
};
use std::sync::Arc;
use tokio::sync::broadcast::{Receiver, error::RecvError};
use tokio_util::task::AbortOnDropHandle;
use tracing::warn;

pub(super) type Subscriptions = AHashMap<String, AbortOnDropHandle<()>>;

fn allows(capabilities: &ConnectionCapabilities, channel: &str, publish: bool) -> bool {
    capabilities
        .subscribe
        .as_deref()
        .is_none_or(|patterns| ConnectionCapabilities::matches_any(patterns, channel))
        && capabilities.allows_subscribe(channel)
        && if publish {
            capabilities.allows_object_publish(channel)
        } else {
            capabilities.allows_object_subscribe(channel)
        }
}

async fn permitted(socket: &WebSocketRef, channel: &str, publish: bool) -> bool {
    if !socket.channel_state.contains_key(channel) || socket.shutdown_token.is_cancelled() {
        return false;
    }
    // A token refresh may narrow the grant on an already subscribed socket.
    let ws = socket.inner.lock().await;
    ws.is_subscribed_to(channel)
        && ws
            .state
            .token_auth_context
            .as_ref()
            .is_none_or(|token| token.exp > sockudo_core::history::now_ms() / 1000)
        && ws
            .state
            .connection_capabilities
            .as_ref()
            .is_none_or(|caps| allows(caps, channel, publish))
}

fn frame(event: &str, channel: &str, data: &Value) -> Result<PusherMessage> {
    let value = sonic_rs::to_value(data)
        .map_err(|_| Error::Internal("object serialization failed".into()))?;
    Ok(PusherMessage::channel_event_data(
        event,
        channel,
        MessageData::Json(value),
    ))
}

fn reject(
    socket: &WebSocketRef,
    channel: &str,
    request_id: &str,
    code: u16,
    message: &str,
) -> Result<()> {
    warn!(socket_id = %socket.socket_id, channel, code, error = message, "live object request rejected");
    let data = json!({"requestId":request_id, "error":{"code":code, "message":message}});
    socket.send_message(&frame(EVENT_OBJECT_ACK, channel, &data)?)
}

fn reject_operation(
    socket: &WebSocketRef,
    channel: &str,
    request_id: &str,
    error: LiveError,
) -> Result<()> {
    reject(
        socket,
        channel,
        request_id,
        error.status(),
        &error.to_string(),
    )
}

impl ConnectionHandler {
    pub(super) async fn handle_object_request(
        &self,
        socket_id: &SocketId,
        app: &App,
        message: &PusherMessage,
    ) -> Result<()> {
        let socket = self
            .connection_manager
            .get_connection(socket_id, &app.id)
            .await
            .ok_or(Error::ConnectionNotFound)?;
        if socket.protocol_version != ProtocolVersion::V2 {
            return Err(Error::InvalidEventName(
                "LiveObjects requires protocol V2".into(),
            ));
        }
        let channel = message
            .channel
            .as_deref()
            .ok_or_else(|| Error::InvalidChannelName("Missing object channel".into()))?;
        let mut data = match message.data.as_ref() {
            Some(MessageData::String(s)) => serde_json::from_str(s),
            data => serde_json::to_value(data),
        }
        .map_err(|_| Error::InvalidMessageFormat("Invalid object request".into()))?;
        let Some(request_id) = data["requestId"]
            .as_str()
            .filter(|s| (1..=128).contains(&s.len()))
            .map(str::to_owned)
        else {
            return reject(&socket, channel, "", 400, "Invalid requestId");
        };
        let deny = |code, reason: &str| reject(&socket, channel, &request_id, code, reason);
        if !self.supports_live_objects() || !self.is_accepting() {
            return deny(
                503,
                "LiveObjects requires an active server with shared storage for clusters",
            );
        }
        let publish = message.event.as_deref() == Some(EVENT_OBJECT);
        if !app.enabled
            || channel.is_empty()
            || is_wildcard_subscription_pattern(channel)
            || is_meta_channel(channel)
            || channel.starts_with("private-encrypted-")
            || channel.starts_with("#server-to-user-")
            || !permitted(&socket, channel, publish).await
        {
            return deny(403, "Object operation not permitted");
        }
        if let Err(error) = self.validate_channel_access(socket_id, app, channel).await {
            warn!(%socket_id, channel, %error, "live object channel access denied");
            return deny(403, "Channel access denied");
        }
        if !publish {
            if let Err(error) = self.validate_namespace_subscribe_permissions(app, channel) {
                warn!(%socket_id, channel, %error, "live object namespace subscribe denied");
                return deny(403, "Channel access denied");
            }
            let mode = match data.get("delta") {
                Some(Value::Bool(true)) => Delivery::Incremental,
                None | Some(Value::Bool(false)) => Delivery::Snapshot,
                _ => return deny(400, "Invalid object delta option"),
            };
            let (mut snapshot, receiver) =
                match mode.subscribe(&self.live_objects, &app.id, channel).await {
                    Ok(subscription) => subscription,
                    Err(error) => return reject_operation(&socket, channel, &request_id, error),
                };
            snapshot["requestId"] = Value::String(request_id);
            socket.send_message(&frame(EVENT_OBJECT_SYNC, channel, &snapshot)?)?;
            let task = tokio::spawn(forward_changes(
                self.live_objects.clone(),
                app.id.clone(),
                channel.to_owned(),
                socket,
                receiver,
                mode,
            ));
            // Re-sync replaces the prior receiver rather than duplicating fanout.
            self.object_subscriptions
                .entry(*socket_id)
                .or_default()
                .insert(channel.to_owned(), AbortOnDropHandle::new(task));
            return Ok(());
        }
        if !app.client_messages_enabled()
            || !matches!(
                ChannelType::from_name(channel),
                ChannelType::Private | ChannelType::Presence
            )
        {
            return deny(
                403,
                "Object writes require client messages and a private or presence channel",
            );
        }
        if let Err(error) = self.validate_namespace_publish_permissions(app, channel) {
            warn!(%socket_id, channel, %error, "live object namespace publish denied");
            return deny(403, "Channel publish denied");
        }
        let Some(operations) = data.get_mut("operations") else {
            return deny(400, "Missing operations");
        };
        if let Some(max) = app.event_payload_limit_kb()
            && serde_json::to_vec(operations)
                .map_err(|_| Error::InvalidMessageFormat("Invalid operations".into()))?
                .len()
                > (max as usize).saturating_mul(1024)
        {
            return deny(413, "Object payload too large");
        }
        let count = operations.as_array().map_or(1, Vec::len);
        if app
            .event_batch_size_limit()
            .is_some_and(|max| count > max as usize)
        {
            return deny(413, "Too many object operations");
        }
        if let Err(error) = self
            .check_client_event_rate_limit_with_cost(
                socket_id,
                app,
                EVENT_OBJECT,
                u32::try_from(count.max(1)).unwrap_or(u32::MAX),
            )
            .await
        {
            if matches!(error, Error::ClientEventRateLimit) {
                return deny(429, "Client event rate limit exceeded");
            }
            return Err(error);
        }
        let user = socket.get_user_id().await;
        let mut result = match self
            .live_objects
            .publish_current(
                &app.id,
                channel,
                operations.take(),
                user.as_deref(),
                Some(&socket_id.to_string()),
            )
            .await
        {
            Ok(result) => result,
            Err(error) => return reject_operation(&socket, channel, &request_id, error),
        };
        result["requestId"] = Value::String(request_id);
        socket.send_message(&frame(EVENT_OBJECT_ACK, channel, &result)?)
    }
}

fn encode_update(channel: &str, data: &Value, format: WireFormat) -> Option<Bytes> {
    if format == WireFormat::Json {
        // Borrow the materialized value directly. Converting a complete map to
        // a second owned JSON tree would cost one allocation per nested entry.
        #[derive(serde::Serialize)]
        struct Update<'a> {
            event: &'static str,
            channel: &'a str,
            data: &'a Value,
        }
        return serde_json::to_vec(&Update {
            event: EVENT_OBJECT,
            channel,
            data,
        })
        .ok()
        .map(Bytes::from);
    }
    let message = frame(EVENT_OBJECT, channel, data).ok()?;
    serialize_message(&message, format).ok().map(Bytes::from)
}

fn shared_update(channel: &str, change: &Change, format: WireFormat) -> Option<Bytes> {
    let index = match format {
        WireFormat::Json => 0,
        WireFormat::MessagePack => 1,
        WireFormat::Protobuf => 2,
    };
    change.native_frames[index]
        .get_or_init(|| encode_update(channel, change.native.as_ref()?, format))
        .clone()
}

#[derive(Clone, Copy)]
enum Delivery {
    Snapshot,
    Incremental,
}

impl Delivery {
    async fn subscribe(
        self,
        store: &LiveObjects,
        app: &str,
        channel: &str,
    ) -> std::result::Result<sockudo_live_objects::Subscription, LiveError> {
        match self {
            Self::Snapshot => store.subscribe_current(app, channel, true).await,
            Self::Incremental => store.subscribe_incremental(app, channel).await,
        }
    }
}

async fn forward_changes(
    store: Arc<LiveObjects>,
    app_id: String,
    channel: String,
    mut socket: WebSocketRef,
    mut receiver: Receiver<Arc<Change>>,
    mode: Delivery,
) {
    // Silent drops could leave a replica stale forever after the final write.
    // Only the cloned handle used for this subscription changes its policy.
    socket.buffer_config.disconnect_on_full = true;
    loop {
        let received = tokio::select! {
            biased;
            _ = socket.shutdown_token.cancelled() => return,
            change = receiver.recv() => change,
        };
        if !permitted(&socket, &channel, false).await {
            return;
        }
        let payload = match received {
            Ok(change) => shared_update(&channel, &change, socket.wire_format),
            Err(RecvError::Lagged(count)) => {
                warn!(%app_id, %channel, skipped_count = count, "resynchronizing lagged live object subscriber");
                match mode.subscribe(&store, &app_id, &channel).await {
                    Ok((snapshot, fresh)) => {
                        receiver = fresh;
                        encode_update(&channel, &snapshot, socket.wire_format)
                    }
                    Err(error) => {
                        warn!(%app_id, %channel, %error, "live object resynchronization failed");
                        None
                    }
                }
            }
            Err(RecvError::Closed) => {
                warn!(%app_id, %channel, "live object stream closed unexpectedly");
                socket.shutdown_token.cancel();
                return;
            }
        };
        let Some(bytes) = payload else {
            warn!(%app_id, %channel, "unable to encode live object snapshot");
            socket.shutdown_token.cancel();
            return;
        };
        if let Err(error) = socket.send_broadcast_frame(bytes, socket.wire_format) {
            warn!(%app_id, %channel, socket_id = %socket.socket_id, %error, "live object delivery failed");
            socket.shutdown_token.cancel();
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local_adapter::{
        LocalAdapter,
        tests::socket_pair::{ClientWs, create_ws_pair, next_frame},
    };
    use sockudo_app::memory_app_manager::MemoryAppManager;
    use sockudo_cache::MemoryCacheManager;
    use sockudo_core::{app::AppManager, options::ServerOptions};
    use sockudo_protocol::wire::deserialize_message;
    use sockudo_ws::Message;

    const ROOM: &str = "private-room";

    async fn pair(protocol: ProtocolVersion) -> (ConnectionHandler, App, WebSocketRef, ClientWs) {
        let apps = Arc::new(MemoryAppManager::new());
        let mut app = App::from_policy(
            "app".into(),
            "key".into(),
            "secret".into(),
            true,
            Default::default(),
        );
        app.policy.features.enable_client_messages = true;
        apps.create_app(app.clone()).await.unwrap();
        let handler = ConnectionHandler::builder(
            apps.clone(),
            Arc::new(LocalAdapter::new()),
            Arc::new(MemoryCacheManager::new(
                "objects".into(),
                Default::default(),
            )),
            ServerOptions::default(),
        )
        .build();
        let socket_id = SocketId::new();
        let (writer, client) = create_ws_pair().await;
        handler
            .connection_manager
            .add_socket(
                socket_id,
                writer,
                &app.id,
                apps,
                Default::default(),
                protocol,
                WireFormat::Json,
                true,
                sockudo_protocol::AppendMode::Delta,
            )
            .await
            .unwrap();
        let socket = handler
            .connection_manager
            .get_connection(&socket_id, &app.id)
            .await
            .unwrap();
        (handler, app, socket, client)
    }

    async fn receive(client: &mut ClientWs) -> Value {
        let Message::Text(bytes) = next_frame(client).await else {
            panic!("expected text");
        };
        serde_json::from_slice(&bytes).unwrap()
    }

    fn set() -> Value {
        json!({"objectId":"root","mapSet":{"key":"active","value":{"boolean":true}}})
    }

    #[tokio::test]
    async fn sync_is_v2_only_and_requires_exact_channel_membership() {
        let sync = frame(EVENT_OBJECT_SYNC, ROOM, &json!({"requestId":"x"})).unwrap();
        let (handler, app, socket, _client) = pair(ProtocolVersion::V1).await;
        socket.subscribe_to_channel(ROOM.into()).await;
        assert!(matches!(
            handler
                .handle_object_request(&socket.socket_id, &app, &sync)
                .await,
            Err(Error::InvalidEventName(_))
        ));
        assert!(handler.object_subscriptions.is_empty());

        let (handler, app, socket, mut client) = pair(ProtocolVersion::V2).await;
        socket.subscribe_to_channel("*".into()).await;
        handler
            .handle_object_request(&socket.socket_id, &app, &sync)
            .await
            .unwrap();
        let error = receive(&mut client).await;
        assert_eq!(error["event"], EVENT_OBJECT_ACK);
        assert_eq!(error["data"]["requestId"], "x");
        assert_eq!(error["data"]["error"]["code"], 403);
        assert!(handler.object_subscriptions.is_empty());
    }

    #[tokio::test]
    async fn sync_then_publish_delivers_snapshot_and_ack_and_detaches_cleanly() {
        let (handler, app, socket, mut client) = pair(ProtocolVersion::V2).await;
        let id = socket.socket_id;
        socket.subscribe_to_channel(ROOM.into()).await;
        let sync = frame(EVENT_OBJECT_SYNC, ROOM, &json!({"requestId":"x"})).unwrap();
        for _ in 0..2 {
            handler
                .handle_object_request(&id, &app, &sync)
                .await
                .unwrap();
            let reply = receive(&mut client).await;
            assert_eq!(reply["event"], EVENT_OBJECT_SYNC);
            assert_eq!(reply["data"]["serial"], 0);
            assert_eq!(reply["data"]["value"]["objectId"], "root");
        }
        assert_eq!(handler.object_subscriptions.get(&id).unwrap().len(), 1);
        let write = frame(
            EVENT_OBJECT,
            ROOM,
            &json!({"requestId":"y","operations":[set()]}),
        )
        .unwrap();
        handler
            .handle_object_request(&id, &app, &write)
            .await
            .unwrap();
        let mut frames = [receive(&mut client).await, receive(&mut client).await];
        if frames[0]["event"] == EVENT_OBJECT {
            frames.swap(0, 1);
        }
        assert_eq!(frames[0]["event"], EVENT_OBJECT_ACK);
        assert_eq!(frames[0]["data"]["requestId"], "y");
        assert_eq!(frames[1]["event"], EVENT_OBJECT);
        assert_eq!(frames[1]["data"]["serial"], frames[0]["data"]["serial"]);
        assert_eq!(
            frames[1]["data"]["value"]["map"]["entries"]["active"]["data"]["boolean"],
            true
        );
        handler.remove_socket_limiters(&id);
        assert!(handler.object_subscriptions.is_empty());
    }

    #[tokio::test]
    async fn pubsub_grants_never_authorize_object_writes() {
        let (handler, app, socket, mut client) = pair(ProtocolVersion::V2).await;
        socket.subscribe_to_channel(ROOM.into()).await;
        socket.inner.lock().await.state.connection_capabilities = Some(ConnectionCapabilities {
            subscribe: Some(vec!["*".into()]),
            publish: Some(vec!["*".into()]),
            object_subscribe: Some(vec![ROOM.into()]),
            ..Default::default()
        });
        let write = frame(
            EVENT_OBJECT,
            ROOM,
            &json!({"requestId":"y","operations":[set()]}),
        )
        .unwrap();
        handler
            .handle_object_request(&socket.socket_id, &app, &write)
            .await
            .unwrap();
        assert_eq!(receive(&mut client).await["data"]["error"]["code"], 403);
        assert_eq!(
            handler
                .live_objects
                .get(&app.id, ROOM, None, None, true)
                .unwrap(),
            json!({})
        );
    }

    #[tokio::test]
    async fn lagged_subscription_restarts_at_latest_committed_snapshot() {
        let (handler, app, socket, mut client) = pair(ProtocolVersion::V2).await;
        socket.subscribe_to_channel(ROOM.into()).await;
        let (_, receiver) = handler.live_objects.subscribe(&app.id, ROOM, true).unwrap();
        for n in 0..40 {
            let op = json!({"objectId":"root","mapSet":{"key":"n","value":{"number":n}}});
            handler
                .live_objects
                .publish(&app.id, ROOM, op, None, None)
                .unwrap();
        }
        let task = tokio::spawn(forward_changes(
            handler.live_objects.clone(),
            app.id.clone(),
            ROOM.to_owned(),
            socket.clone(),
            receiver,
            Delivery::Snapshot,
        ));
        let snapshot = receive(&mut client).await;
        assert_eq!(
            snapshot["data"]["value"]["map"]["entries"]["n"]["data"]["number"],
            39
        );
        handler
            .live_objects
            .publish(&app.id, ROOM, set(), None, None)
            .unwrap();
        let update = receive(&mut client).await;
        assert_eq!(
            update["data"]["value"]["map"]["entries"]["active"]["data"]["boolean"],
            true
        );
        socket.shutdown_token.cancel();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn batch_rate_limit_is_atomic_and_public_channels_are_read_only() {
        let (handler, mut app, socket, mut client) = pair(ProtocolVersion::V2).await;
        app.policy.limits.max_client_events_per_second = 1;
        handler
            .setup_rate_limiting(&socket.socket_id, &app)
            .await
            .unwrap();
        for (channel, status) in [("public-room", 403), (ROOM, 429)] {
            socket.subscribe_to_channel(channel.into()).await;
            let write = frame(
                EVENT_OBJECT,
                channel,
                &json!({"requestId":"z","operations":[set(),set()]}),
            )
            .unwrap();
            handler
                .handle_object_request(&socket.socket_id, &app, &write)
                .await
                .unwrap();
            assert_eq!(receive(&mut client).await["data"]["error"]["code"], status);
            assert_eq!(
                handler
                    .live_objects
                    .get(&app.id, channel, None, None, true)
                    .unwrap(),
                json!({})
            );
        }
    }

    #[tokio::test]
    async fn clustered_handlers_require_and_use_shared_object_storage() {
        use sockudo_core::options::{AdapterDriver, CacheDriver, ServerRole};

        // An atomic in-memory cache stands in for Redis, shared by two independent handlers.
        let cache = Arc::new(MemoryCacheManager::new(
            "objects".into(),
            Default::default(),
        ));
        let node = |driver, role| {
            let mut options = ServerOptions::default();
            options.adapter.driver = AdapterDriver::Redis;
            options.cache.driver = driver;
            options.server_role = role;
            ConnectionHandler::builder(
                Arc::new(MemoryAppManager::new()),
                Arc::new(LocalAdapter::new()),
                cache.clone(),
                options,
            )
            .build()
        };
        assert!(!node(CacheDriver::Memory, ServerRole::Default).supports_live_objects());
        let writer = node(CacheDriver::Redis, ServerRole::Api);
        let reader = node(CacheDriver::RedisCluster, ServerRole::Default);
        assert!(writer.supports_live_objects());
        assert!(reader.supports_live_objects());
        writer
            .live_objects
            .publish_current("app", ROOM, set(), None, None)
            .await
            .unwrap();
        assert_eq!(
            reader
                .live_objects
                .read_current("app", ROOM, None, None, true)
                .await
                .unwrap(),
            json!({"active":true})
        );
    }

    #[tokio::test]
    async fn delta_requires_opt_in_and_is_serial_checked_on_all_wires() {
        let (handler, app, socket, mut client) = pair(ProtocolVersion::V2).await;
        socket.subscribe_to_channel(ROOM.into()).await;
        let store = &handler.live_objects;
        store
            .publish(
                &app.id,
                ROOM,
                json!({"mapSet":{"key":"text","value":{"string":"x".repeat(4096)}}}),
                None,
                None,
            )
            .unwrap();
        let sync = frame(
            EVENT_OBJECT_SYNC,
            ROOM,
            &json!({"requestId":"x","delta":true}),
        )
        .unwrap();
        handler
            .handle_object_request(&socket.socket_id, &app, &sync)
            .await
            .unwrap();
        let initial = receive(&mut client).await;
        let (_, mut receiver) = store.subscribe_incremental(&app.id, ROOM).await.unwrap();
        let result = store.publish(&app.id, ROOM, set(), None, None).unwrap();
        let update = receive(&mut client).await;
        assert_eq!(update["data"]["baseSerial"], initial["data"]["serial"]);
        assert_eq!(update["data"]["serial"], result["serial"]);
        assert_eq!(update["data"]["patch"][0]["path"], "/map/entries/active");
        assert!(update["data"].get("value").is_none());
        let change = receiver.recv().await.unwrap();
        for format in [
            WireFormat::Json,
            WireFormat::MessagePack,
            WireFormat::Protobuf,
        ] {
            let frame = shared_update(ROOM, &change, format).unwrap();
            let decoded = deserialize_message(&frame, format).unwrap();
            assert_eq!(serde_json::to_value(decoded.data).unwrap(), update["data"]);
        }
    }

    #[test]
    fn one_encoded_update_per_wire_format() {
        let store = LiveObjects::default();
        let (_, mut receiver) = store.subscribe("app", ROOM, true).unwrap();
        store.publish("app", ROOM, set(), None, None).unwrap();
        let change = receiver.try_recv().unwrap();
        for format in [
            WireFormat::Json,
            WireFormat::MessagePack,
            WireFormat::Protobuf,
        ] {
            let frame = shared_update(ROOM, &change, format).unwrap();
            assert_eq!(
                frame.as_ptr(),
                shared_update(ROOM, &change, format).unwrap().as_ptr()
            );
            let decoded = deserialize_message(&frame, format).unwrap();
            assert_eq!(decoded.event.as_deref(), Some(EVENT_OBJECT));
            assert_eq!(decoded.channel.as_deref(), Some(ROOM));
            assert_eq!(
                serde_json::to_value(decoded.data).unwrap(),
                *change.native.as_ref().unwrap()
            );
        }
    }
}
