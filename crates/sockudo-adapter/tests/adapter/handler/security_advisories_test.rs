//! Wire-level regression tests for the 5.2.0 security advisories:
//!
//! - GHSA-gg5j-wcw2-v78r: public wildcard subscriptions received private/presence traffic.
//! - GHSA-r5q6-rw3h-q24r: `resume` replayed private/presence history to unsubscribed sockets.
//! - GHSA-4795-c9wj-3q58: presence subscribe without `channel_data` panicked the socket task.
//!
//! Every test drives a real WebSocket through `ConnectionHandler::handle_socket`, so frames
//! go through the same parse/route/error path a production client hits.

use crate::mocks::connection_handler_mock::MockCacheManager;
use futures_util::{SinkExt, StreamExt};
use sockudo_adapter::ConnectionManager;
use sockudo_adapter::channel_manager::ChannelManager;
use sockudo_adapter::handler::ConnectionHandler;
use sockudo_adapter::local_adapter::LocalAdapter;
use sockudo_adapter::test_support::CapturingWebhookQueue;
use sockudo_app::memory_app_manager::MemoryAppManager;
use sockudo_core::app::{App, AppHistoryConfig, AppManager, AppPolicy, ChannelNamespace};
use sockudo_core::history::{HistoryStore, MemoryHistoryStore, MemoryHistoryStoreConfig};
use sockudo_core::options::ServerOptions;
use sockudo_core::version_store::{MemoryVersionStore, VersionStore};
use sockudo_core::webhook_types::{Webhook, WebhookFilter};
use sockudo_core::websocket::{ConnectionCapabilities, SocketId, UserInfo};
use sockudo_protocol::messages::{MessageData, PusherMessage};
use sockudo_protocol::{AppendMode, ProtocolVersion, WireFormat};
use sockudo_webhook::integration::{QueueManager, WebhookConfig, WebhookIntegration};
use sockudo_ws::axum_integration::WebSocket;
use sockudo_ws::client::WebSocketClient;
use sockudo_ws::{Config as WsConfig, Http1, Message, Stream as WsStream, WebSocketStream};
use sonic_rs::{JsonContainerTrait, JsonValueMutTrait, JsonValueTrait, Value, json};
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, timeout};

type TestClient = WebSocketStream<WsStream<Http1>>;

const QUIET: Duration = Duration::from_millis(300);

struct Harness {
    handler: ConnectionHandler,
    app: App,
    other_app: App,
}

fn test_app(id: &str) -> App {
    App::from_policy(
        id.to_string(),
        format!("{id}-key"),
        format!("{id}-secret"),
        true,
        AppPolicy::default(),
    )
}

async fn build_harness(options: ServerOptions) -> Harness {
    build_harness_with_history(
        options,
        Arc::new(MemoryHistoryStore::new(MemoryHistoryStoreConfig::default())),
    )
    .await
}

async fn build_harness_with_history(
    options: ServerOptions,
    history_store: Arc<dyn HistoryStore + Send + Sync>,
) -> Harness {
    build_harness_with_stores(options, history_store, None).await
}

async fn build_harness_with_stores(
    options: ServerOptions,
    history_store: Arc<dyn HistoryStore + Send + Sync>,
    version_store: Option<Arc<dyn VersionStore + Send + Sync>>,
) -> Harness {
    let app = test_app("app");
    let other_app = test_app("other-app");
    let app_manager = Arc::new(MemoryAppManager::new());
    app_manager.create_app(app.clone()).await.unwrap();
    app_manager.create_app(other_app.clone()).await.unwrap();

    let adapter = Arc::new(LocalAdapter::new());
    adapter.init().await;
    let builder = ConnectionHandler::builder(
        app_manager as Arc<dyn AppManager + Send + Sync>,
        adapter.clone() as Arc<dyn ConnectionManager + Send + Sync>,
        Arc::new(MockCacheManager::new()),
        options,
    )
    .local_adapter(adapter)
    .history_store(history_store);
    let handler = match version_store {
        Some(version_store) => builder.version_store(version_store).build(),
        None => builder.build(),
    };

    Harness {
        handler,
        app,
        other_app,
    }
}

fn recovery_options() -> ServerOptions {
    let mut options = ServerOptions::default();
    options.connection_recovery.enabled = true;
    options
}

struct Client {
    ws: TestClient,
    socket_id: String,
    prefix: &'static str,
}

fn prefix_for(version: ProtocolVersion) -> &'static str {
    match version {
        ProtocolVersion::V1 => "pusher",
        ProtocolVersion::V2 => "sockudo",
    }
}

async fn connect(handler: &ConnectionHandler, app: &App, version: ProtocolVersion) -> Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        sockudo_ws::handshake::server_handshake(&mut stream)
            .await
            .unwrap();
        WebSocket::from_tcp(stream, WsConfig::default())
    });
    let stream = TcpStream::connect(address).await.unwrap();
    let (ws, _): (TestClient, _) = WebSocketClient::<Http1>::new(WsConfig::default())
        .connect(stream, &address.to_string(), "/", None)
        .await
        .unwrap();
    let socket = server.await.unwrap();

    let handler = handler.clone();
    let app_key = app.key.clone();
    tokio::spawn(async move {
        let _ = handler
            .handle_socket(
                socket,
                app_key,
                None,
                version,
                WireFormat::Json,
                true,
                AppendMode::Full,
                None,
            )
            .await;
    });

    let mut client = Client {
        ws,
        socket_id: String::new(),
        prefix: prefix_for(version),
    };
    let established = client.recv().await.expect("connection_established");
    assert!(event_is(&established, "connection_established"));
    let data: Value = sonic_rs::from_str(established["data"].as_str().unwrap()).unwrap();
    client.socket_id = data["socket_id"].as_str().unwrap().to_string();
    client
}

fn event_name(frame: &Value) -> &str {
    frame["event"].as_str().unwrap_or_default()
}

/// Matches `pusher:x`, `sockudo:x`, `pusher_internal:x` and `sockudo_internal:x`.
fn event_is(frame: &Value, suffix: &str) -> bool {
    event_name(frame)
        .split_once(':')
        .is_some_and(|(_, name)| name == suffix)
}

fn frame_data(frame: &Value) -> Value {
    match frame.get("data") {
        Some(data) if data.is_str() => sonic_rs::from_str(data.as_str().unwrap()).unwrap(),
        Some(data) => data.clone(),
        None => Value::new_null(),
    }
}

impl Client {
    async fn send(&mut self, event: &str, data: Value) {
        let frame = json!({ "event": event, "data": data }).to_string();
        self.ws
            .send(Message::Text(bytes::Bytes::from(frame)))
            .await
            .unwrap();
    }

    async fn send_prefixed(&mut self, event: &str, data: Value) {
        let event = format!("{}:{event}", self.prefix);
        self.send(&event, data).await;
    }

    async fn recv_within(&mut self, wait: Duration) -> Option<Value> {
        loop {
            match timeout(wait, self.ws.next()).await {
                Err(_) | Ok(None) => return None,
                Ok(Some(Err(error))) => panic!("websocket receive failed: {error:?}"),
                Ok(Some(Ok(Message::Text(text)))) => {
                    return Some(sonic_rs::from_slice(text.as_ref()).unwrap());
                }
                Ok(Some(Ok(Message::Close(_)))) => panic!("server closed the connection"),
                Ok(Some(Ok(_))) => continue,
            }
        }
    }

    async fn recv(&mut self) -> Option<Value> {
        self.recv_within(Duration::from_secs(2)).await
    }

    async fn recv_until(&mut self, suffix: &str) -> Vec<Value> {
        let mut frames = Vec::new();
        loop {
            let frame = self
                .recv()
                .await
                .unwrap_or_else(|| panic!("timed out waiting for {suffix}; got {frames:?}"));
            let done = event_is(&frame, suffix);
            frames.push(frame);
            if done {
                return frames;
            }
        }
    }

    /// Collect everything that arrives until the socket stays quiet.
    async fn drain(&mut self) -> Vec<Value> {
        let mut frames = Vec::new();
        while let Some(frame) = self.recv_within(QUIET).await {
            frames.push(frame);
        }
        frames
    }

    fn auth_for(&self, app: &App, channel: &str, channel_data: Option<&str>) -> String {
        let socket_id = SocketId::from_string(&self.socket_id).unwrap();
        let mut message = PusherMessage::channel_event("pusher:subscribe", channel, json!({}));
        message.data = Some(MessageData::Json(match channel_data {
            Some(channel_data) => json!({ "channel": channel, "channel_data": channel_data }),
            None => json!({ "channel": channel }),
        }));
        ChannelManager::get_expected_signature(app, &socket_id, message)
    }

    async fn subscribe_public(&mut self, channel: &str) {
        self.send_prefixed("subscribe", json!({ "channel": channel }))
            .await;
        self.expect_subscribed(channel).await;
    }

    async fn send_private_subscribe(&mut self, app: &App, channel: &str) {
        let channel_data = channel
            .starts_with("presence-")
            .then(|| json!({ "user_id": format!("user-{}", self.socket_id) }).to_string());
        let auth = self.auth_for(app, channel, channel_data.as_deref());
        let mut data = json!({ "channel": channel, "auth": auth });
        if let Some(channel_data) = channel_data {
            data.as_object_mut()
                .unwrap()
                .insert("channel_data", json!(channel_data));
        }
        self.send_prefixed("subscribe", data).await;
    }

    async fn subscribe_private(&mut self, app: &App, channel: &str) {
        self.send_private_subscribe(app, channel).await;
        self.expect_subscribed(channel).await;
    }

    async fn expect_subscribed(&mut self, channel: &str) {
        let frame = self.recv().await.expect("subscription response");
        assert!(
            event_is(&frame, "subscription_succeeded"),
            "expected subscription_succeeded for {channel}, got {frame:?}"
        );
        assert_eq!(frame["channel"].as_str(), Some(channel));
    }

    /// Clients send resume data as a JSON string, like `pusher:subscribe` auth payloads.
    async fn send_resume(&mut self, positions: Value) {
        self.send_resume_raw(json!({ "channel_positions": positions }))
            .await;
    }

    async fn send_resume_raw(&mut self, data: Value) {
        let data = Value::from(data.to_string().as_str());
        self.send_prefixed("resume", data).await;
    }

    /// Prove the socket task is still alive by doing a ping round trip.
    async fn assert_alive(&mut self) {
        self.send_prefixed("ping", json!({})).await;
        let frames = self.recv_until("pong").await;
        assert!(event_is(frames.last().unwrap(), "pong"));
    }
}

fn live_message(channel: &str, event: &str, message_id: &str) -> PusherMessage {
    let mut message = PusherMessage::channel_event(event, channel, json!({ "event": event }));
    message.message_id = Some(message_id.to_string());
    message
}

async fn publish(harness: &Harness, app: &App, channel: &str, event: &str, message_id: &str) {
    harness
        .handler
        .broadcast_to_channel(app, channel, live_message(channel, event, message_id), None)
        .await
        .unwrap();
}

fn render(frames: &[Value]) -> String {
    frames
        .iter()
        .map(|frame| frame.to_string())
        .collect::<Vec<_>>()
        .join("\n")
}

// ---------------------------------------------------------------------------
// GHSA-gg5j-wcw2-v78r — wildcard subscriptions must never see restricted channels
// ---------------------------------------------------------------------------

const RESTRICTED_CHANNELS: &[&str] = &[
    "private-acme.orders.1",
    "presence-acme.orders.1",
    "private-encrypted-acme.orders.1",
    "private-cache-acme.orders.1",
    "presence-cache-acme.orders.1",
    "private-encrypted-cache-acme.orders.1",
];

#[tokio::test]
async fn wildcard_subscriber_never_receives_private_or_presence_channels() {
    let harness = build_harness(ServerOptions::default()).await;
    let patterns = [
        ("*", "pub.orders.1"),
        ("p*", "pub.orders.1"),
        ("pri*", "prices.orders.1"),
        ("pres*", "press.orders.1"),
        ("*.orders.1", "pub.orders.1"),
    ];

    for (pattern, public_match) in patterns {
        let mut wildcard = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
        wildcard.subscribe_public(pattern).await;

        for (index, channel) in RESTRICTED_CHANNELS.iter().enumerate() {
            publish(
                &harness,
                &harness.app,
                channel,
                "secret",
                &format!("{pattern}-secret-{index}"),
            )
            .await;
        }
        publish(
            &harness,
            &harness.app,
            public_match,
            "public",
            &format!("{pattern}-public"),
        )
        .await;

        let frames = wildcard.drain().await;
        assert!(
            frames
                .iter()
                .all(|frame| frame["event"].as_str() != Some("secret")),
            "wildcard pattern {pattern:?} leaked restricted traffic:\n{}",
            render(&frames)
        );
        assert_eq!(
            frames
                .iter()
                .filter(|frame| frame["event"].as_str() == Some("public"))
                .count(),
            1,
            "wildcard pattern {pattern:?} must still receive {public_match}:\n{}",
            render(&frames)
        );
    }
}

#[tokio::test]
async fn authenticated_private_subscriber_still_receives_while_wildcard_does_not() {
    let harness = build_harness(ServerOptions::default()).await;
    let mut wildcard = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    wildcard.subscribe_public("*").await;
    let mut member = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    member
        .subscribe_private(&harness.app, "private-acme.orders.1")
        .await;
    let mut presence = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    presence
        .subscribe_private(&harness.app, "presence-acme.orders.1")
        .await;
    // Presence join notifications are not part of this assertion.
    presence.drain().await;
    wildcard.drain().await;

    publish(
        &harness,
        &harness.app,
        "private-acme.orders.1",
        "private-event",
        "p-1",
    )
    .await;
    publish(
        &harness,
        &harness.app,
        "presence-acme.orders.1",
        "presence-event",
        "pr-1",
    )
    .await;

    let member_frames = member.drain().await;
    assert!(
        member_frames
            .iter()
            .any(|frame| frame["event"].as_str() == Some("private-event"))
    );
    let presence_frames = presence.drain().await;
    assert!(
        presence_frames
            .iter()
            .any(|frame| frame["event"].as_str() == Some("presence-event"))
    );
    let wildcard_frames = wildcard.drain().await;
    assert!(
        wildcard_frames.is_empty(),
        "wildcard leaked: {}",
        render(&wildcard_frames)
    );
}

#[tokio::test]
async fn wildcard_subscriber_of_another_app_receives_nothing() {
    let harness = build_harness(ServerOptions::default()).await;
    let mut foreign = connect(&harness.handler, &harness.other_app, ProtocolVersion::V2).await;
    foreign.subscribe_public("*").await;

    publish(
        &harness,
        &harness.app,
        "private-acme.orders.1",
        "secret",
        "x-1",
    )
    .await;
    publish(&harness, &harness.app, "pub.orders.1", "public", "x-2").await;

    let frames = foreign.drain().await;
    assert!(frames.is_empty(), "cross-app leak: {}", render(&frames));
}

// ---------------------------------------------------------------------------
// GHSA-r5q6-rw3h-q24r — resume must not replay channels the socket does not hold
// ---------------------------------------------------------------------------

/// Subscribe a legitimate member, publish three messages, and return the position of
/// the first one (so a resume would replay messages 2 and 3) plus the stream id.
async fn restricted_position(harness: &Harness, channel: &str) -> (Value, String) {
    let mut member = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    member.subscribe_private(&harness.app, channel).await;
    member.drain().await;
    for index in 1..=3 {
        publish(
            harness,
            &harness.app,
            channel,
            "secret-event",
            &format!("secret-msg-{index}"),
        )
        .await;
    }
    let frames = member.drain().await;
    let first = frames
        .iter()
        .find(|frame| frame["event"].as_str() == Some("secret-event"))
        .unwrap_or_else(|| panic!("member did not receive traffic: {}", render(&frames)))
        .clone();
    let stream_id = first["stream_id"]
        .as_str()
        .expect("V2 delivery carries stream_id")
        .to_string();
    let position = json!({
        "stream_id": stream_id,
        "serial": first["serial"].as_u64().expect("V2 delivery carries serial"),
        "last_message_id": first["message_id"],
    });
    (position, stream_id)
}

fn assert_no_leak(frames: &[Value], stream_id: &str) {
    let rendered = render(frames);
    assert!(
        !rendered.contains("secret-msg") && !rendered.contains("secret-event"),
        "resume replayed restricted history to an unsubscribed socket:\n{rendered}"
    );
    assert!(
        !rendered.contains(stream_id),
        "resume leaked stream metadata for an unsubscribed channel:\n{rendered}"
    );
    for frame in frames {
        if event_is(frame, "resume_failed") {
            let data = frame_data(frame);
            for key in [
                "current_stream_id",
                "oldest_available_serial",
                "newest_available_serial",
            ] {
                assert!(
                    data.get(key).is_none_or(|value| value.is_null()),
                    "resume_failed leaked {key}: {frame:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn resume_on_unsubscribed_restricted_channel_replays_nothing() {
    for version in [ProtocolVersion::V1, ProtocolVersion::V2] {
        for channel in ["private-secret", "presence-room"] {
            let harness = build_harness(recovery_options()).await;
            let (position, stream_id) = restricted_position(&harness, channel).await;

            let mut attacker = connect(&harness.handler, &harness.app, version).await;
            // Exact position, a position without stream_id, and a wrong stream_id (which
            // used to return the current stream id in resume_failed).
            let mut without_stream = position.clone();
            without_stream.as_object_mut().unwrap().remove(&"stream_id");
            let mut wrong_stream = position.clone();
            wrong_stream
                .as_object_mut()
                .unwrap()
                .insert("stream_id", json!("guessed-stream"));

            for attempt in [position.clone(), without_stream, wrong_stream] {
                attacker.send_resume(json!({ channel: attempt })).await;
                let frames = attacker.recv_until("resume_success").await;
                let mut frames = frames;
                frames.extend(attacker.drain().await);
                assert_no_leak(&frames, &stream_id);
            }

            // Legacy channel_serials form.
            attacker
                .send_resume_raw(json!({ "channel_serials": { channel: 0 } }))
                .await;
            let mut frames = attacker.recv_until("resume_success").await;
            frames.extend(attacker.drain().await);
            assert_no_leak(&frames, &stream_id);
            attacker.assert_alive().await;
        }
    }
}

#[tokio::test]
async fn reconnect_resume_sent_before_private_auth_completes_still_recovers() {
    for channel in ["private-secret", "presence-room"] {
        let harness = build_harness(recovery_options()).await;
        let (position, _) = restricted_position(&harness, channel).await;

        // Mirrors @sockudo/client: subscribeAll() fires the private subscribe only after
        // the auth endpoint answers, while `resume` goes out immediately.
        let mut client = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
        client.send_resume(json!({ channel: position })).await;
        let early = client.recv_until("resume_success").await;
        let early_rendered = render(&early);
        assert!(
            !early_rendered.contains("secret-msg"),
            "replay must wait for the subscription: {early_rendered}"
        );

        client.send_private_subscribe(&harness.app, channel).await;
        let frames = client.recv_until("resume_success").await;
        let subscribed_at = frames
            .iter()
            .position(|frame| event_is(frame, "subscription_succeeded"))
            .unwrap_or_else(|| panic!("no subscription_succeeded: {}", render(&frames)));
        let replayed: Vec<&str> = frames
            .iter()
            .filter(|frame| frame["event"].as_str() == Some("secret-event"))
            .filter_map(|frame| frame["message_id"].as_str())
            .collect();
        assert_eq!(replayed, vec!["secret-msg-2", "secret-msg-3"]);
        let first_replay = frames
            .iter()
            .position(|frame| frame["event"].as_str() == Some("secret-event"))
            .unwrap();
        assert!(
            subscribed_at < first_replay,
            "replay preceded authorization"
        );

        let summary = frame_data(frames.last().unwrap());
        let recovered = summary["recovered"].as_array().unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0]["channel"].as_str(), Some(channel));
        assert_eq!(recovered[0]["replayed"].as_u64(), Some(2));
    }
}

#[tokio::test]
async fn pending_resume_is_dropped_when_subscription_is_rejected() {
    let harness = build_harness(recovery_options()).await;
    let (position, stream_id) = restricted_position(&harness, "private-secret").await;

    let mut attacker = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    attacker
        .send_resume(json!({ "private-secret": position }))
        .await;
    attacker.recv_until("resume_success").await;
    attacker
        .send_prefixed(
            "subscribe",
            json!({ "channel": "private-secret", "auth": "app-key:forged" }),
        )
        .await;
    let frames = attacker.drain().await;
    assert!(
        frames
            .iter()
            .any(|frame| event_is(frame, "error") || event_is(frame, "subscription_error")),
        "rejected subscribe must answer with an error frame: {}",
        render(&frames)
    );
    assert_no_leak(&frames, &stream_id);
    attacker.assert_alive().await;
}

#[tokio::test]
async fn durable_history_resume_on_another_node_requires_subscription() {
    let mut options = recovery_options();
    options.history.enabled = true;
    options.history.max_page_size = 100;
    let history: Arc<dyn HistoryStore + Send + Sync> =
        Arc::new(MemoryHistoryStore::new(MemoryHistoryStoreConfig::default()));
    let node_a = build_harness_with_history(options.clone(), history.clone()).await;
    let node_b = build_harness_with_history(options, history).await;
    let (position, stream_id) = restricted_position(&node_a, "private-secret").await;

    // Node B has an empty hot buffer, so recovery must come from durable history.
    let mut attacker = connect(&node_b.handler, &node_b.app, ProtocolVersion::V2).await;
    attacker
        .send_resume(json!({ "private-secret": position.clone() }))
        .await;
    let mut frames = attacker.recv_until("resume_success").await;
    frames.extend(attacker.drain().await);
    assert_no_leak(&frames, &stream_id);

    let mut client = connect(&node_b.handler, &node_b.app, ProtocolVersion::V2).await;
    client
        .send_resume(json!({ "private-secret": position }))
        .await;
    client.recv_until("resume_success").await;
    client
        .send_private_subscribe(&node_b.app, "private-secret")
        .await;
    let frames = client.recv_until("resume_success").await;
    let replayed: Vec<&str> = frames
        .iter()
        .filter(|frame| frame["event"].as_str() == Some("secret-event"))
        .filter_map(|frame| frame["message_id"].as_str())
        .collect();
    assert_eq!(
        replayed,
        vec!["secret-msg-2", "secret-msg-3"],
        "{}",
        render(&frames)
    );
    let summary = frame_data(frames.last().unwrap());
    assert_eq!(
        summary["recovered"][0]["source"].as_str(),
        Some("cold"),
        "{summary:?}"
    );
}

// ---------------------------------------------------------------------------
// GHSA-4795-c9wj-3q58 — malformed subscribe frames must not kill the socket task
// ---------------------------------------------------------------------------

#[tokio::test]
async fn presence_subscribe_without_channel_data_returns_error_and_keeps_connection() {
    let harness = build_harness(ServerOptions::default()).await;
    for version in [ProtocolVersion::V1, ProtocolVersion::V2] {
        for event in ["pusher:subscribe", "sockudo:subscribe"] {
            let mut client = connect(&harness.handler, &harness.app, version).await;
            for data in [
                json!({ "channel": "presence-x" }),
                json!({ "channel": "presence-x", "auth": "app-key:sig" }),
            ] {
                client.send(event, data).await;
                let frame = client.recv().await.unwrap_or_else(|| {
                    panic!("{version:?} {event}: no error frame (socket task died?)")
                });
                assert!(
                    event_is(&frame, "error"),
                    "{version:?} {event}: expected error frame, got {frame:?}"
                );
            }
            client.assert_alive().await;
        }
    }
}

#[tokio::test]
async fn oversized_multibyte_event_filter_returns_error_and_keeps_connection() {
    let harness = build_harness(ServerOptions::default()).await;
    let mut client = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    // Byte 40 falls inside a two-byte 'é', which used to panic while formatting the error.
    let name = format!("a{}", "é".repeat(150));
    client
        .send_prefixed(
            "subscribe",
            json!({ "channel": "room", "filter": { "events": [name] } }),
        )
        .await;
    let frame = client.recv().await.expect("error frame");
    assert!(event_is(&frame, "error"), "got {frame:?}");
    client.assert_alive().await;
}

// ---------------------------------------------------------------------------
// Resume after re-subscribing on a node that has not seen the channel yet
// ---------------------------------------------------------------------------

/// With versioned messages enabled, live delivery uses the version store's stream. A socket
/// that re-subscribes on a fresh node (empty hot buffer) and then resumes must recover from
/// durable state instead of failing as a stream reset because the subscribe seeded the hot
/// buffer with a different (history) stream generation.
#[tokio::test]
async fn versioned_resume_after_subscribe_on_fresh_node_recovers_cold() {
    let mut options = recovery_options();
    options.history.enabled = true;
    options.versioned_messages.enabled = true;
    let history_store: Arc<dyn HistoryStore + Send + Sync> =
        Arc::new(MemoryHistoryStore::new(MemoryHistoryStoreConfig::default()));
    let version_store: Arc<dyn VersionStore + Send + Sync> = Arc::new(MemoryVersionStore::new());

    let origin = build_harness_with_stores(
        options.clone(),
        history_store.clone(),
        Some(version_store.clone()),
    )
    .await;
    let mut member = connect(&origin.handler, &origin.app, ProtocolVersion::V2).await;
    member.subscribe_public("chat").await;
    member.drain().await;
    for index in 1..=3 {
        publish(
            &origin,
            &origin.app,
            "chat",
            "chat-event",
            &format!("msg-{index}"),
        )
        .await;
    }
    let frames = member.drain().await;
    let first = frames
        .iter()
        .find(|frame| frame["message_id"].as_str() == Some("msg-1"))
        .unwrap_or_else(|| panic!("member did not receive traffic: {}", render(&frames)))
        .clone();
    let position = json!({
        "stream_id": first["stream_id"].as_str().expect("V2 delivery carries stream_id"),
        "serial": first["serial"].as_u64().expect("V2 delivery carries serial"),
        "last_message_id": "msg-1",
    });

    // Same durable stores, fresh node: nothing in its hot replay buffer.
    let fresh = build_harness_with_stores(options, history_store, Some(version_store)).await;
    let mut client = connect(&fresh.handler, &fresh.app, ProtocolVersion::V2).await;
    client.subscribe_public("chat").await;
    client.send_resume(json!({ "chat": position })).await;
    let frames = client.recv_until("resume_success").await;

    // Versioned channels deliver publishes as `message.create` carrying the original name.
    let replayed: Vec<&str> = frames
        .iter()
        .filter(|frame| frame["name"].as_str() == Some("chat-event"))
        .filter_map(|frame| frame["message_id"].as_str())
        .collect();
    assert_eq!(replayed, vec!["msg-2", "msg-3"], "{}", render(&frames));
    let summary = frame_data(frames.last().unwrap());
    assert!(
        summary["failed"].as_array().unwrap().is_empty(),
        "resume failed: {summary:?}"
    );
    let recovered = summary["recovered"].as_array().unwrap();
    assert_eq!(recovered.len(), 1, "{summary:?}");
    assert_eq!(recovered[0]["source"].as_str(), Some("cold"));
    assert_eq!(recovered[0]["replayed"].as_u64(), Some(2));
}

/// Parked positions are retained per socket until their subscription arrives, so the
/// client-supplied identifiers they carry are bounded. A `stream_id` no store could have
/// issued is refused up front, and a later subscribe replays nothing for it.
#[tokio::test]
async fn resume_positions_with_oversized_stream_ids_are_not_parked() {
    let harness = build_harness(recovery_options()).await;
    let (position, stream_id) = restricted_position(&harness, "private-secret").await;

    let mut client = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    let mut oversized = position.clone();
    oversized
        .as_object_mut()
        .unwrap()
        .insert("stream_id", json!("x".repeat(4096)));
    client
        .send_resume(json!({ "private-secret": oversized }))
        .await;
    let frames = client.recv_until("resume_success").await;
    let summary = frame_data(frames.last().unwrap());
    assert!(
        summary
            .get("pending")
            .is_none_or(|pending| pending.is_null()),
        "oversized stream_id must not be parked: {summary:?}"
    );
    let failed = summary["failed"].as_array().unwrap();
    assert_eq!(failed.len(), 1, "{summary:?}");
    assert_eq!(
        failed[0]["reason"].as_str(),
        Some("pending_resume_limit_exceeded")
    );
    assert_no_leak(&frames, &stream_id);

    client
        .subscribe_private(&harness.app, "private-secret")
        .await;
    let frames = client.drain().await;
    assert!(
        !frames.iter().any(|frame| event_is(frame, "resume_success")
            || frame["event"].as_str() == Some("secret-event")),
        "a refused position must not replay on subscribe: {}",
        render(&frames)
    );
    client.assert_alive().await;
}

/// The publish API can accept message ids longer than the parked-id bound, and clients send
/// the last one they saw as `last_message_id`. While private auth is still pending, such a
/// position must still be parked (without the oversized id) and replayed on subscribe.
#[tokio::test]
async fn long_last_message_id_still_recovers_after_pending_private_auth() {
    let harness = build_harness(recovery_options()).await;
    let (mut position, _) = restricted_position(&harness, "private-secret").await;
    position
        .as_object_mut()
        .unwrap()
        .insert("last_message_id", json!("m".repeat(4096)));

    let mut client = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    client
        .send_resume(json!({ "private-secret": position }))
        .await;
    let frames = client.recv_until("resume_success").await;
    let summary = frame_data(frames.last().unwrap());
    assert_eq!(
        summary["pending"].as_array().map(|pending| pending.len()),
        Some(1),
        "a long last_message_id must not block parking: {summary:?}"
    );
    assert!(
        summary["failed"].as_array().unwrap().is_empty(),
        "{summary:?}"
    );

    client
        .send_private_subscribe(&harness.app, "private-secret")
        .await;
    let frames = client.recv_until("resume_success").await;
    let replayed: Vec<&str> = frames
        .iter()
        .filter(|frame| frame["event"].as_str() == Some("secret-event"))
        .filter_map(|frame| frame["message_id"].as_str())
        .collect();
    assert_eq!(
        replayed,
        vec!["secret-msg-2", "secret-msg-3"],
        "{}",
        render(&frames)
    );
}

/// The position advertised in `subscription_succeeded` for a versioned channel that has no
/// messages yet must be on the stream its first message is delivered on. A client that
/// disconnects before any traffic and later resumes from that position (on a node that
/// never saw the traffic) must then recover everything published meanwhile.
#[tokio::test]
async fn versioned_empty_channel_subscribe_position_is_resumable_across_nodes() {
    let mut options = recovery_options();
    options.history.enabled = true;
    options.versioned_messages.enabled = true;
    let history_store: Arc<dyn HistoryStore + Send + Sync> =
        Arc::new(MemoryHistoryStore::new(MemoryHistoryStoreConfig::default()));
    let version_store: Arc<dyn VersionStore + Send + Sync> = Arc::new(MemoryVersionStore::new());
    let node_a = build_harness_with_stores(
        options.clone(),
        history_store.clone(),
        Some(version_store.clone()),
    )
    .await;
    let node_b = build_harness_with_stores(options, history_store, Some(version_store)).await;

    let mut early = connect(&node_a.handler, &node_a.app, ProtocolVersion::V2).await;
    early
        .send_prefixed("subscribe", json!({ "channel": "chat" }))
        .await;
    let subscribed = early.recv().await.expect("subscription response");
    assert!(
        event_is(&subscribed, "subscription_succeeded"),
        "{subscribed:?}"
    );
    let advertised_stream = subscribed["stream_id"]
        .as_str()
        .expect("V2 subscribe advertises a stream_id")
        .to_string();
    let advertised_serial = subscribed["serial"].as_u64().expect("and a serial");
    drop(early);

    let mut member = connect(&node_b.handler, &node_b.app, ProtocolVersion::V2).await;
    member.subscribe_public("chat").await;
    member.drain().await;
    for index in 1..=2 {
        publish(
            &node_b,
            &node_b.app,
            "chat",
            "chat-event",
            &format!("msg-{index}"),
        )
        .await;
    }
    let delivered = member.drain().await;
    let delivered_stream = delivered
        .iter()
        .find_map(|frame| frame["stream_id"].as_str())
        .unwrap_or_else(|| panic!("no delivery: {}", render(&delivered)));
    assert_eq!(
        delivered_stream, advertised_stream,
        "subscribe advertised a stream that live delivery does not use"
    );

    let mut client = connect(&node_a.handler, &node_a.app, ProtocolVersion::V2).await;
    client.subscribe_public("chat").await;
    client
        .send_resume(json!({ "chat": {
            "stream_id": advertised_stream,
            "serial": advertised_serial,
        }}))
        .await;
    let frames = client.recv_until("resume_success").await;
    let replayed: Vec<&str> = frames
        .iter()
        .filter(|frame| frame["name"].as_str() == Some("chat-event"))
        .filter_map(|frame| frame["message_id"].as_str())
        .collect();
    assert_eq!(replayed, vec!["msg-1", "msg-2"], "{}", render(&frames));
    let summary = frame_data(frames.last().unwrap());
    assert!(
        summary["failed"].as_array().unwrap().is_empty(),
        "resume failed: {summary:?}"
    );
}

/// A position parked for a channel the client never subscribes to gets an explicit
/// `resume_failed` once it expires, even if the socket sends nothing else.
#[tokio::test]
async fn expired_parked_resume_is_reported_without_further_traffic() {
    let harness = build_harness(recovery_options()).await;
    let (position, stream_id) = restricted_position(&harness, "private-secret").await;

    let mut client = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    client
        .send_resume(json!({ "private-secret": position }))
        .await;
    let frames = client.recv_until("resume_success").await;
    let summary = frame_data(frames.last().unwrap());
    assert_eq!(
        summary["pending"].as_array().map(|pending| pending.len()),
        Some(1),
        "{summary:?}"
    );

    // Nothing has expired yet: the sweep must leave the parked position alone.
    assert_eq!(harness.handler.evict_expired_pending_resumes().await, 0);
    assert!(client.drain().await.is_empty());

    // The periodic sweep with a zero age limit stands in for the TTL elapsing (the TTL
    // boundary itself is covered by the recovery unit tests).
    assert_eq!(
        harness
            .handler
            .evict_pending_resumes_older_than(Duration::ZERO)
            .await,
        1
    );

    let frames = client.drain().await;
    let failure = frames
        .iter()
        .find(|frame| event_is(frame, "resume_failed"))
        .unwrap_or_else(|| panic!("expiry produced no resume_failed: {}", render(&frames)));
    assert_eq!(failure["channel"].as_str(), Some("private-secret"));
    assert_eq!(
        frame_data(failure)["reason"].as_str(),
        Some("pending_resume_expired")
    );
    assert_no_leak(&frames, &stream_id);
    client.assert_alive().await;
}

// ---------------------------------------------------------------------------
// [meta] channel auth, capability, namespace, and wildcard isolation
// ---------------------------------------------------------------------------

async fn build_harness_with_app(options: ServerOptions, app: App) -> Harness {
    let other_app = test_app("other-app");
    let app_manager = Arc::new(MemoryAppManager::new());
    app_manager.create_app(app.clone()).await.unwrap();
    app_manager.create_app(other_app.clone()).await.unwrap();

    let adapter = Arc::new(LocalAdapter::new());
    adapter.init().await;
    let handler = ConnectionHandler::builder(
        app_manager as Arc<dyn AppManager + Send + Sync>,
        adapter.clone() as Arc<dyn ConnectionManager + Send + Sync>,
        Arc::new(MockCacheManager::new()),
        options,
    )
    .local_adapter(adapter)
    .history_store(Arc::new(MemoryHistoryStore::new(
        MemoryHistoryStoreConfig::default(),
    )))
    .build();

    Harness {
        handler,
        app,
        other_app,
    }
}

impl Client {
    async fn expect_error(&mut self, context: &str) -> Value {
        let frame = self
            .recv()
            .await
            .unwrap_or_else(|| panic!("expected error frame for {context}, got nothing"));
        assert!(
            event_is(&frame, "error"),
            "expected error frame for {context}, got {frame:?}"
        );
        frame
    }
}

async fn set_user_and_capabilities(
    harness: &Harness,
    client: &Client,
    user_id: &str,
    capabilities: Option<ConnectionCapabilities>,
) {
    let socket_id = SocketId::from_string(&client.socket_id).unwrap();
    harness
        .handler
        .update_connection_with_user_info(
            &socket_id,
            &harness.app,
            &UserInfo {
                id: user_id.to_string(),
                watchlist: None,
                info: Some(json!({ "id": user_id })),
                capabilities,
                meta: None,
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn wildcard_subscriber_never_receives_private_or_presence_meta_events() {
    let harness = build_harness(ServerOptions::default()).await;

    let mut wildcard_all = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    wildcard_all.subscribe_public("*").await;

    let mut wildcard_suffix = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    wildcard_suffix.subscribe_public("*room").await;

    let mut authorized_meta = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    authorized_meta
        .subscribe_private(&harness.app, "[meta]presence-room")
        .await;
    authorized_meta.drain().await;

    // Member joins presence-room, triggers member_added on [meta]presence-room, then updates
    // presence state and unsubscribes to trigger presence_update and member_removed.
    let mut member = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    member
        .subscribe_private(&harness.app, "presence-room")
        .await;
    member.drain().await;
    member
        .send_prefixed(
            "presence_update",
            json!({ "channel": "presence-room", "data": { "status": "typing" } }),
        )
        .await;
    member
        .send_prefixed("unsubscribe", json!({ "channel": "presence-room" }))
        .await;
    member.drain().await;

    // Private channel activity should also not leak metadata to wildcards.
    let mut authorized_private_meta =
        connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    authorized_private_meta
        .subscribe_private(&harness.app, "[meta]private-room")
        .await;
    let mut private_member = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    private_member
        .subscribe_private(&harness.app, "private-room")
        .await;

    // Public channel metadata must also not leak to `*`.
    let mut public_meta = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    public_meta.subscribe_public("[meta]public-room").await;
    let mut public_member = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    public_member.subscribe_public("public-room").await;

    // Authorized meta subscriber MUST receive member_added, presence_update, and member_removed.
    let meta_frames = authorized_meta.drain().await;
    for expected_event in ["member_added", "presence_update", "member_removed"] {
        assert!(
            meta_frames
                .iter()
                .any(|frame| event_is(frame, expected_event)
                    && frame["channel"].as_str() == Some("[meta]presence-room")),
            "authorized [meta]presence-room subscriber did not receive {expected_event}:\n{}",
            render(&meta_frames)
        );
    }

    // Authorized private meta subscriber MUST receive channel_occupied.
    let private_meta_frames = authorized_private_meta.drain().await;
    assert!(
        private_meta_frames
            .iter()
            .any(|frame| event_is(frame, "channel_occupied")
                && frame["channel"].as_str() == Some("[meta]private-room")),
        "authorized [meta]private-room subscriber did not receive channel_occupied:\n{}",
        render(&private_meta_frames)
    );

    // Neither wildcard subscriber may ever see ANY [meta] event.
    for (label, frames) in [
        ("*", wildcard_all.drain().await),
        ("*room", wildcard_suffix.drain().await),
    ] {
        assert!(
            frames.is_empty(),
            "wildcard {label:?} leaked metachannel traffic:\n{}",
            render(&frames)
        );
    }
}

#[tokio::test]
async fn meta_channel_rejects_unauthenticated_bogus_auth_and_invalid_targets() {
    let harness = build_harness(ServerOptions::default()).await;
    let mut attacker = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;

    // Unauthenticated restricted metachannels, wildcards, nested meta, internal user channels,
    // malformed names, undeclared namespaces, and oversized names must all be rejected.
    let oversized = format!("[meta]{}", "a".repeat(201));
    let rejected_no_auth = [
        "[meta]",
        "[meta]*",
        "[meta]news.*",
        "[meta][meta]news",
        "[meta]#server-to-user-victim",
        "[meta]#other",
        "[meta]private-secret",
        "[meta]presence-secret",
        "[meta]private-encrypted-secret",
        "[meta]private-cache-secret",
        "[meta]presence-cache-secret",
        "[meta]private-encrypted-cache-secret",
        "[meta]bad space",
        "[meta]unknown:room",
        oversized.as_str(),
    ];
    for channel in rejected_no_auth {
        attacker
            .send_prefixed("subscribe", json!({ "channel": channel }))
            .await;
        attacker.expect_error(channel).await;
    }

    // Bogus HMAC auth on private/presence/cache metachannels must be rejected.
    for channel in [
        "[meta]private-secret",
        "[meta]presence-secret",
        "[meta]private-cache-secret",
        "[meta]presence-cache-secret",
    ] {
        attacker
            .send_prefixed(
                "subscribe",
                json!({ "channel": channel, "auth": "app-key:deadbeef" }),
            )
            .await;
        attacker.expect_error(channel).await;
    }

    // HMAC minted for the underlying private channel must not authorize its metachannel.
    let target_auth = attacker.auth_for(&harness.app, "private-secret", None);
    attacker
        .send_prefixed(
            "subscribe",
            json!({ "channel": "[meta]private-secret", "auth": target_auth }),
        )
        .await;
    attacker.expect_error("cross-channel auth").await;

    // V1 clients must still be rejected from metachannels.
    let mut v1 = connect(&harness.handler, &harness.app, ProtocolVersion::V1).await;
    v1.send_prefixed("subscribe", json!({ "channel": "[meta]public" }))
        .await;
    v1.expect_error("v1 meta").await;

    // Presence activity must not leak to the rejected attacker.
    let mut member = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    member
        .subscribe_private(&harness.app, "presence-secret")
        .await;
    assert!(
        attacker.drain().await.is_empty(),
        "rejected attacker must never receive presence metadata"
    );
    attacker.assert_alive().await;
}

#[tokio::test]
async fn meta_channel_enforces_namespace_rewind_annotation_and_user_limit_policies() {
    let mut app = test_app("app");
    app.policy.channels.channel_namespaces = Some(vec![
        ChannelNamespace {
            name: "locked".to_string(),
            allow_subscribe_for_client: Some(false),
            ..Default::default()
        },
        ChannelNamespace {
            name: "nopres".to_string(),
            allow_presence_for_client: Some(false),
            ..Default::default()
        },
        ChannelNamespace {
            name: "strict".to_string(),
            channel_name_pattern: Some("^strict:[a-z]+$".to_string()),
            max_channel_name_length: Some(20),
            allow_user_limited_channels: Some(true),
            ..Default::default()
        },
    ]);
    app.policy.history = Some(AppHistoryConfig {
        enabled: Some(true),
        rewind_enabled: Some(false),
        retention_window_seconds: None,
        max_messages_per_channel: None,
        max_bytes_per_channel: None,
    });

    let mut options = ServerOptions::default();
    options.history.enabled = true;
    options.annotations.enabled = false;

    let harness = build_harness_with_app(options, app).await;
    let mut client = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;

    // Namespace disallows client subscribe.
    client
        .send_prefixed("subscribe", json!({ "channel": "[meta]locked:room" }))
        .await;
    client.expect_error("[meta]locked:room").await;

    // Namespace disallows client presence subscriptions (even with valid HMAC auth).
    client
        .send_private_subscribe(&harness.app, "[meta]presence-nopres:room")
        .await;
    client.expect_error("[meta]presence-nopres:room").await;

    // Namespace pattern and max length enforced.
    client
        .send_prefixed("subscribe", json!({ "channel": "[meta]strict:123" }))
        .await;
    client.expect_error("[meta]strict:123 pattern").await;

    client
        .send_prefixed(
            "subscribe",
            json!({ "channel": "[meta]strict:abcdefghijklmnop" }),
        )
        .await;
    client.expect_error("[meta]strict oversized").await;

    // Rewind policy enforced on metachannels.
    client
        .send_prefixed(
            "subscribe",
            json!({ "channel": "[meta]strict:abc", "rewind": 5 }),
        )
        .await;
    client.expect_error("[meta]strict:abc rewind").await;

    // Annotation policy enforced on metachannels.
    client
        .send_prefixed(
            "subscribe",
            json!({ "channel": "[meta]strict:abc", "modes": ["ANNOTATION_SUBSCRIBE"] }),
        )
        .await;
    client
        .expect_error("[meta]strict:abc annotation_subscribe")
        .await;

    // User-limited metachannel requires matching authenticated V2 user.
    client
        .send_prefixed("subscribe", json!({ "channel": "[meta]strict:a#alice" }))
        .await;
    client.expect_error("unauthenticated user-limited").await;

    set_user_and_capabilities(&harness, &client, "bob", None).await;
    client
        .send_prefixed("subscribe", json!({ "channel": "[meta]strict:a#alice" }))
        .await;
    client.expect_error("wrong user-limited").await;

    set_user_and_capabilities(&harness, &client, "alice", None).await;
    client.subscribe_public("[meta]strict:a#alice").await;
    client.assert_alive().await;
}

#[tokio::test]
async fn meta_channel_enforces_connection_capabilities() {
    let harness = build_harness(ServerOptions::default()).await;

    // Connection with subscribe: ["*"] but NO channel-metadata grant must be denied.
    let mut sub_only = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    set_user_and_capabilities(
        &harness,
        &sub_only,
        "user-sub-only",
        Some(ConnectionCapabilities {
            subscribe: Some(vec!["*".to_string()]),
            publish: Some(Vec::new()),
            history: Some(Vec::new()),
            presence: Some(vec!["*".to_string()]),
            ..Default::default()
        }),
    )
    .await;
    sub_only
        .send_prefixed("subscribe", json!({ "channel": "[meta]public-room" }))
        .await;
    sub_only.expect_error("missing channel-metadata").await;

    // Connection with channel-metadata + subscribe for presence-room, but NO presence grant,
    // must be denied on [meta]presence-room even with valid HMAC auth.
    let mut no_presence = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    set_user_and_capabilities(
        &harness,
        &no_presence,
        "user-no-presence",
        Some(ConnectionCapabilities {
            subscribe: Some(vec!["presence-room".to_string()]),
            channel_metadata: Some(vec!["presence-room".to_string()]),
            presence: Some(Vec::new()),
            ..Default::default()
        }),
    )
    .await;
    no_presence
        .send_private_subscribe(&harness.app, "[meta]presence-room")
        .await;
    no_presence
        .expect_error("missing presence capability")
        .await;

    // Connection with subscribe + channel-metadata + presence for presence-room succeeds on
    // [meta]presence-room (with valid HMAC auth), and is still denied on other channels.
    let mut granted = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    set_user_and_capabilities(
        &harness,
        &granted,
        "user-granted",
        Some(ConnectionCapabilities {
            subscribe: Some(vec!["presence-room".to_string(), "allowed-*".to_string()]),
            channel_metadata: Some(vec!["presence-room".to_string(), "allowed-*".to_string()]),
            presence: Some(vec!["presence-room".to_string()]),
            ..Default::default()
        }),
    )
    .await;
    granted.subscribe_public("[meta]allowed-room").await;
    granted
        .subscribe_private(&harness.app, "[meta]presence-room")
        .await;
    granted
        .send_prefixed("subscribe", json!({ "channel": "[meta]denied-room" }))
        .await;
    granted.expect_error("out-of-scope meta channel").await;
    granted.assert_alive().await;
}

// ---------------------------------------------------------------------------
// #server-to-user-* authorization across subscribe, rewind, history, resume,
// and annotation summary snapshots (V1 and V2)
// ---------------------------------------------------------------------------

async fn build_server_to_user_harness() -> (Harness, Arc<MemoryVersionStore>) {
    let (harness, version_store, _metrics) = build_server_to_user_harness_with_metrics().await;
    (harness, version_store)
}

async fn build_server_to_user_harness_with_metrics() -> (
    Harness,
    Arc<MemoryVersionStore>,
    Arc<crate::mocks::connection_handler_mock::MockMetricsInterface>,
) {
    let mut app = test_app("app");
    app.policy.features.enable_user_authentication = Some(true);
    app.policy.channels.annotations_enabled = Some(true);
    app.policy.history = Some(AppHistoryConfig {
        enabled: Some(true),
        rewind_enabled: Some(true),
        retention_window_seconds: None,
        max_messages_per_channel: None,
        max_bytes_per_channel: None,
    });

    let other_app = test_app("other-app");
    let app_manager = Arc::new(MemoryAppManager::new());
    app_manager.create_app(app.clone()).await.unwrap();
    app_manager.create_app(other_app.clone()).await.unwrap();

    let mut options = recovery_options();
    options.history.enabled = true;
    options.versioned_messages.enabled = true;
    options.annotations.enabled = true;

    let adapter = Arc::new(LocalAdapter::new());
    adapter.init().await;
    let history_store = Arc::new(MemoryHistoryStore::new(MemoryHistoryStoreConfig::default()));
    let version_store = Arc::new(MemoryVersionStore::new());
    let annotation_store = Arc::new(sockudo_core::annotations::MemoryAnnotationStore::new());
    let metrics = Arc::new(crate::mocks::connection_handler_mock::MockMetricsInterface::new());

    let handler = ConnectionHandler::builder(
        app_manager as Arc<dyn AppManager + Send + Sync>,
        adapter.clone() as Arc<dyn ConnectionManager + Send + Sync>,
        Arc::new(MockCacheManager::new()),
        options,
    )
    .local_adapter(adapter)
    .metrics(metrics.clone() as Arc<dyn sockudo_core::metrics::MetricsInterface + Send + Sync>)
    .history_store(history_store)
    .version_store(version_store.clone())
    .annotation_store(annotation_store)
    .build();

    (
        Harness {
            handler,
            app,
            other_app,
        },
        version_store,
        metrics,
    )
}

impl Client {
    async fn signin_as(&mut self, app: &App, user_id: &str) {
        let user_data = json!({ "id": user_id }).to_string();
        let token = sockudo_core::token::Token::new(app.key.clone(), app.secret.clone());
        let signature = token.sign(&format!("{}::user::{user_data}", self.socket_id));
        let auth = format!("{}:{signature}", app.key);
        self.send_prefixed("signin", json!({ "auth": auth, "user_data": user_data }))
            .await;
        let frame = self.recv().await.expect("signin_success response");
        assert!(
            event_is(&frame, "signin_success"),
            "expected signin_success for {user_id}, got {frame:?}"
        );
    }

    async fn send_channel_history(&mut self, channel: &str) {
        let data = json!({ "channel": channel }).to_string();
        self.send_prefixed("channel_history", Value::from(data.as_str()))
            .await;
    }

    async fn expect_auth_error(&mut self, context: &str) -> Value {
        let frame = self.expect_error(context).await;
        assert_eq!(
            frame_data(&frame)["code"].as_u64(),
            Some(4009),
            "expected auth error code 4009 for {context}, got {frame:?}"
        );
        frame
    }

    async fn expect_not_subscribed_error(&mut self, context: &str) -> Value {
        let frame = self.expect_error(context).await;
        assert_eq!(
            frame_data(&frame)["code"].as_u64(),
            Some(4301),
            "expected not-subscribed error code 4301 for {context}, got {frame:?}"
        );
        frame
    }

    async fn subscribe_presence_as(&mut self, app: &App, channel: &str, user_id: &str) {
        let channel_data = json!({ "user_id": user_id }).to_string();
        let auth = self.auth_for(app, channel, Some(&channel_data));
        self.send_prefixed(
            "subscribe",
            json!({
                "channel": channel,
                "auth": auth,
                "channel_data": channel_data,
            }),
        )
        .await;
        self.expect_subscribed(channel).await;
    }
}

async fn seed_server_to_user_channel_with_annotation(
    harness: &Harness,
    version_store: &MemoryVersionStore,
    channel: &str,
) -> String {
    publish(harness, &harness.app, channel, "private-alert", "stu-msg-1").await;

    let stream = version_store
        .stream_state(&harness.app.id, channel)
        .await
        .unwrap();
    let stream_id = stream
        .stream_id
        .expect("version store must materialize stream_id");

    let latest = version_store
        .latest_by_history(&harness.app.id, channel)
        .await
        .unwrap();
    let first = latest
        .first()
        .expect("published server-to-user message must be stored");

    harness
        .handler
        .publish_annotation_runtime(
            sockudo_adapter::handler::annotations::PublishAnnotationRuntimeRequest {
                app: harness.app.clone(),
                channel: channel.to_string(),
                message_serial: first.message_serial().clone(),
                annotation_type: sockudo_core::annotations::AnnotationType::new(
                    "reaction:distinct.v1",
                )
                .unwrap(),
                id: None,
                name: Some("secret-badge".to_string()),
                client_id: Some("system".to_string()),
                count: None,
                data: None,
                encoding: None,
            },
        )
        .await
        .unwrap();

    stream_id
}

#[tokio::test]
async fn server_to_user_channel_blocks_unauthenticated_and_wrong_user_on_v1_and_v2() {
    let (harness, version_store) = build_server_to_user_harness().await;
    let victim_channel = "#server-to-user-victim";
    let stream_id =
        seed_server_to_user_channel_with_annotation(&harness, &version_store, victim_channel).await;

    // 1. Unauthenticated V1 client cannot subscribe or resume victim's channel.
    let mut unauth_v1 = connect(&harness.handler, &harness.app, ProtocolVersion::V1).await;
    for channel in [
        victim_channel,
        "#server-to-user-",
        "#other",
        "private-#server-to-user-victim",
    ] {
        unauth_v1
            .send_prefixed("subscribe", json!({ "channel": channel }))
            .await;
        unauth_v1
            .expect_error(&format!("v1 unauth {channel}"))
            .await;
    }
    unauth_v1
        .send_resume(json!({ victim_channel: { "stream_id": stream_id, "serial": 0 } }))
        .await;
    let v1_unauth_resume = unauth_v1.recv_until("resume_success").await;
    assert_no_leak(&v1_unauth_resume, &stream_id);
    unauth_v1
        .send_prefixed("subscribe", json!({ "channel": victim_channel }))
        .await;
    unauth_v1
        .expect_error("v1 unauth post-resume subscribe")
        .await;
    assert!(
        unauth_v1.drain().await.is_empty(),
        "unauthenticated V1 client must receive no victim messages"
    );
    unauth_v1.assert_alive().await;

    // 2. V1 client signed in as a different user cannot subscribe or resume victim's channel.
    let mut wrong_v1 = connect(&harness.handler, &harness.app, ProtocolVersion::V1).await;
    wrong_v1.signin_as(&harness.app, "attacker").await;
    wrong_v1
        .send_prefixed("subscribe", json!({ "channel": victim_channel }))
        .await;
    wrong_v1.expect_error("v1 wrong user subscribe").await;
    wrong_v1
        .send_resume(json!({ victim_channel: { "stream_id": stream_id, "serial": 0 } }))
        .await;
    let v1_wrong_resume = wrong_v1.recv_until("resume_success").await;
    assert_no_leak(&v1_wrong_resume, &stream_id);
    assert!(wrong_v1.drain().await.is_empty());
    wrong_v1.assert_alive().await;

    // 3. Unauthenticated V2 client cannot subscribe, rewind, read channel_history, resume, or
    //    observe annotation summary snapshots on victim's channel.
    let mut unauth_v2 = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    for payload in [
        json!({ "channel": victim_channel }),
        json!({ "channel": victim_channel, "rewind": 10 }),
        json!({ "channel": victim_channel, "modes": ["ANNOTATION_SUBSCRIBE"] }),
        json!({ "channel": "#server-to-user-" }),
        json!({ "channel": "#other" }),
    ] {
        unauth_v2.send_prefixed("subscribe", payload).await;
        unauth_v2.expect_error("v2 unauth subscribe").await;
    }
    unauth_v2.send_channel_history(victim_channel).await;
    unauth_v2
        .expect_not_subscribed_error("v2 unauth channel_history")
        .await;
    unauth_v2
        .send_resume(json!({ victim_channel: { "stream_id": stream_id, "serial": 0 } }))
        .await;
    let v2_unauth_resume = unauth_v2.recv_until("resume_success").await;
    assert_no_leak(&v2_unauth_resume, &stream_id);
    let leftover = unauth_v2.drain().await;
    assert!(
        leftover.is_empty(),
        "unauthenticated V2 client leaked frames:\n{}",
        render(&leftover)
    );
    unauth_v2.assert_alive().await;

    // 4. V2 client signed in as a different user (even with wildcard capabilities) is blocked
    //    across subscribe, rewind, channel_history, resume, and annotation summaries.
    let mut wrong_v2 = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    set_user_and_capabilities(
        &harness,
        &wrong_v2,
        "attacker",
        Some(ConnectionCapabilities {
            subscribe: Some(vec!["*".to_string()]),
            history: Some(vec!["*".to_string()]),
            annotation_subscribe: Some(vec!["*".to_string()]),
            ..Default::default()
        }),
    )
    .await;
    wrong_v2
        .send_prefixed(
            "subscribe",
            json!({ "channel": victim_channel, "rewind": 10 }),
        )
        .await;
    wrong_v2
        .expect_error("v2 wrong user rewind subscribe")
        .await;
    wrong_v2.send_channel_history(victim_channel).await;
    wrong_v2
        .expect_not_subscribed_error("v2 wrong user channel_history")
        .await;
    wrong_v2
        .send_resume(json!({ victim_channel: { "stream_id": stream_id, "serial": 0 } }))
        .await;
    let v2_wrong_resume = wrong_v2.recv_until("resume_success").await;
    assert_no_leak(&v2_wrong_resume, &stream_id);
    let leftover = wrong_v2.drain().await;
    assert!(
        leftover.is_empty(),
        "wrong V2 user leaked frames:\n{}",
        render(&leftover)
    );
    wrong_v2.assert_alive().await;
}

#[tokio::test]
async fn server_to_user_channel_allows_matching_signed_in_user_on_v1_and_v2() {
    let (harness, version_store) = build_server_to_user_harness().await;
    let alice_channel = "#server-to-user-alice";
    let stream_id =
        seed_server_to_user_channel_with_annotation(&harness, &version_store, alice_channel).await;

    // 1. Legitimately signed-in V1 user subscribes without per-channel HMAC auth and receives
    //    live server-to-user publishes.
    let mut alice_v1 = connect(&harness.handler, &harness.app, ProtocolVersion::V1).await;
    alice_v1.signin_as(&harness.app, "alice").await;
    alice_v1.subscribe_public(alice_channel).await;

    // 2. Legitimately signed-in V2 user subscribes with rewind and receives annotation summary
    //    snapshots, rewound history, and channel_history responses.
    let mut alice_v2 = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    alice_v2.signin_as(&harness.app, "alice").await;
    alice_v2
        .send_prefixed(
            "subscribe",
            json!({ "channel": alice_channel, "rewind": 10 }),
        )
        .await;
    let rewind_frames = alice_v2.recv_until("rewind_complete").await;
    assert!(
        rewind_frames
            .iter()
            .any(|frame| event_is(frame, "subscription_succeeded")
                && frame["channel"].as_str() == Some(alice_channel)),
        "expected subscription_succeeded in:\n{}",
        render(&rewind_frames)
    );
    assert!(
        rewind_frames.iter().any(|frame| {
            frame["event"].as_str() == Some(sockudo_protocol::messages::MESSAGE_SUMMARY_EVENT_NAME)
                && frame["channel"].as_str() == Some(alice_channel)
                && frame_data(frame)["action"].as_str() == Some("message.summary")
                && frame_data(frame)["annotations"]["summary"]["reaction:distinct.v1"]
                    ["secret-badge"]["total"]
                    .as_u64()
                    == Some(1)
        }),
        "signed-in owner must receive annotation summary snapshot:\n{}",
        render(&rewind_frames)
    );
    assert!(
        rewind_frames
            .iter()
            .any(|frame| frame["channel"].as_str() == Some(alice_channel)
                && frame.to_string().contains("private-alert")),
        "signed-in owner must receive rewound message:\n{}",
        render(&rewind_frames)
    );

    // Direct channel_history works for the signed-in owner.
    alice_v2.send_channel_history(alice_channel).await;
    let history_frame = alice_v2.recv().await.expect("channel_history response");
    assert!(
        event_is(&history_frame, "channel_history"),
        "expected channel_history, got {history_frame:?}"
    );
    assert!(
        history_frame.to_string().contains("private-alert"),
        "owner channel_history must contain stored message: {history_frame:?}"
    );

    // Server-side publish reaches both V1 and V2 signed-in sockets.
    publish(
        &harness,
        &harness.app,
        alice_channel,
        "live-notice",
        "stu-msg-2",
    )
    .await;

    let v1_live = alice_v1.drain().await;
    assert!(
        v1_live
            .iter()
            .any(|frame| frame["event"].as_str() == Some("live-notice")
                && frame["channel"].as_str() == Some(alice_channel)),
        "V1 owner must receive live server-to-user event:\n{}",
        render(&v1_live)
    );
    let v2_live = alice_v2.drain().await;
    assert!(
        v2_live
            .iter()
            .any(|frame| frame["channel"].as_str() == Some(alice_channel)
                && frame.to_string().contains("live-notice")),
        "V2 owner must receive live server-to-user event:\n{}",
        render(&v2_live)
    );

    // Reconnecting owner can resume missed server-to-user messages on V2.
    let mut alice_reconnected = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    alice_reconnected.signin_as(&harness.app, "alice").await;
    alice_reconnected.subscribe_public(alice_channel).await;
    let _ = alice_reconnected.drain().await;
    alice_reconnected
        .send_resume(json!({ alice_channel: { "stream_id": stream_id, "serial": 0 } }))
        .await;
    let resumed = alice_reconnected.recv_until("resume_success").await;
    assert!(
        resumed
            .iter()
            .any(|frame| frame["channel"].as_str() == Some(alice_channel)
                && frame.to_string().contains("live-notice")),
        "signed-in owner must recover missed server-to-user messages:\n{}",
        render(&resumed)
    );
    alice_reconnected.assert_alive().await;
}

#[tokio::test]
async fn server_to_user_identity_change_and_stale_subscription_fail_closed() {
    let (harness, version_store) = build_server_to_user_harness().await;
    let alice_channel = "#server-to-user-alice";
    let stream_id =
        seed_server_to_user_channel_with_annotation(&harness, &version_store, alice_channel).await;

    // 1. Re-signing in as another user revokes prior #server-to-user-<old> access.
    let mut client = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    client.signin_as(&harness.app, "alice").await;
    client.subscribe_public(alice_channel).await;
    let _ = client.drain().await;

    client.signin_as(&harness.app, "bob").await;

    client.send_channel_history(alice_channel).await;
    client
        .expect_not_subscribed_error("channel_history after re-signin")
        .await;

    publish(
        &harness,
        &harness.app,
        alice_channel,
        "after-switch-secret",
        "stu-msg-after-switch",
    )
    .await;
    let after_switch = client.drain().await;
    assert!(
        after_switch.is_empty(),
        "re-signed-in socket must not receive old user's traffic:\n{}",
        render(&after_switch)
    );

    // Bob can now subscribe to his own channel.
    client.subscribe_public("#server-to-user-bob").await;

    // 2. Defense in depth: even if a connection still holds a stale subscription entry for
    //    #server-to-user-alice while its user_id no longer matches, both channel_history and
    //    resume must fail closed with zero leakage.
    let mut stale = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    stale.signin_as(&harness.app, "alice").await;
    stale.subscribe_public(alice_channel).await;
    let _ = stale.drain().await;

    let stale_socket_id = SocketId::from_string(&stale.socket_id).unwrap();
    let conn = harness
        .handler
        .connection_manager()
        .get_connection(&stale_socket_id, &harness.app.id)
        .await
        .unwrap();
    conn.inner.lock().await.state.user_id = Some("mallory".to_string());

    stale.send_channel_history(alice_channel).await;
    stale
        .expect_auth_error("stale subscription channel_history")
        .await;

    stale
        .send_resume(json!({ alice_channel: { "stream_id": stream_id, "serial": 0 } }))
        .await;
    let stale_resume = stale.recv_until("resume_success").await;
    assert_no_leak(&stale_resume, &stream_id);
    let failure = stale_resume
        .iter()
        .find(|frame| event_is(frame, "resume_failed"))
        .unwrap_or_else(|| {
            panic!(
                "stale subscription resume must fail closed:\n{}",
                render(&stale_resume)
            )
        });
    assert_eq!(failure["channel"].as_str(), Some(alice_channel));
    assert_eq!(
        frame_data(failure)["reason"].as_str(),
        Some("channel_access_denied")
    );
    stale.assert_alive().await;
}

#[tokio::test]
async fn server_to_user_rejects_presence_derived_user_id_until_signed_in() {
    let (harness, version_store) = build_server_to_user_harness().await;
    let victim_channel = "#server-to-user-victim";
    let stream_id =
        seed_server_to_user_channel_with_annotation(&harness, &version_store, victim_channel).await;

    // Join a signed presence channel as "victim" WITHOUT signin or token auth on both V1 and V2.
    let mut presence_v1 = connect(&harness.handler, &harness.app, ProtocolVersion::V1).await;
    presence_v1
        .subscribe_presence_as(&harness.app, "presence-lobby", "victim")
        .await;
    let _ = presence_v1.drain().await;

    let mut presence_v2 = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    presence_v2
        .subscribe_presence_as(&harness.app, "presence-lobby", "victim")
        .await;
    let _ = presence_v2.drain().await;

    // Confirm presence fallback populated `state.user_id`, while `get_authenticated_user_id()`
    // remains `None` on both sockets.
    for client in [&presence_v1, &presence_v2] {
        let sid = SocketId::from_string(&client.socket_id).unwrap();
        let conn = harness
            .handler
            .connection_manager()
            .get_connection(&sid, &harness.app.id)
            .await
            .unwrap();
        assert_eq!(conn.get_user_id().await.as_deref(), Some("victim"));
        assert_eq!(conn.get_authenticated_user_id().await, None);
    }

    // Presence-only V1 client cannot subscribe or resume #server-to-user-victim.
    presence_v1
        .send_prefixed("subscribe", json!({ "channel": victim_channel }))
        .await;
    presence_v1
        .expect_auth_error("v1 presence-only subscribe")
        .await;
    presence_v1
        .send_resume(json!({ victim_channel: { "stream_id": stream_id, "serial": 0 } }))
        .await;
    let v1_resume = presence_v1.recv_until("resume_success").await;
    assert_no_leak(&v1_resume, &stream_id);

    // Presence-only V2 client cannot subscribe, rewind, read history, or resume.
    for payload in [
        json!({ "channel": victim_channel }),
        json!({ "channel": victim_channel, "rewind": 10 }),
        json!({ "channel": victim_channel, "modes": ["ANNOTATION_SUBSCRIBE"] }),
    ] {
        presence_v2.send_prefixed("subscribe", payload).await;
        presence_v2
            .expect_auth_error("v2 presence-only subscribe")
            .await;
    }
    presence_v2.send_channel_history(victim_channel).await;
    presence_v2
        .expect_not_subscribed_error("v2 presence-only channel_history")
        .await;
    presence_v2
        .send_resume(json!({ victim_channel: { "stream_id": stream_id, "serial": 0 } }))
        .await;
    let v2_resume = presence_v2.recv_until("resume_success").await;
    assert_no_leak(&v2_resume, &stream_id);

    // Live server-to-user fanout must NOT be delivered to presence-only sockets.
    publish(
        &harness,
        &harness.app,
        victim_channel,
        "presence-only-must-not-see",
        "stu-msg-presence-blocked",
    )
    .await;
    assert!(
        presence_v1.drain().await.is_empty(),
        "presence-only V1 socket must not receive live #server-to-user-* fanout"
    );
    assert!(
        presence_v2.drain().await.is_empty(),
        "presence-only V2 socket must not receive live #server-to-user-* fanout"
    );

    // Once genuinely signed in as "victim", both V1 and V2 clients can access the channel and
    // receive live server-to-user traffic.
    presence_v1.signin_as(&harness.app, "victim").await;
    presence_v1.subscribe_public(victim_channel).await;
    presence_v2.signin_as(&harness.app, "victim").await;
    presence_v2.subscribe_public(victim_channel).await;
    let _ = presence_v1.drain().await;
    let _ = presence_v2.drain().await;

    presence_v2.send_channel_history(victim_channel).await;
    let history_frame = presence_v2.recv().await.expect("channel_history response");
    assert!(
        event_is(&history_frame, "channel_history"),
        "expected channel_history after signin, got {history_frame:?}"
    );
    assert!(
        history_frame.to_string().contains("private-alert"),
        "signed-in user channel_history must contain stored message: {history_frame:?}"
    );

    publish(
        &harness,
        &harness.app,
        victim_channel,
        "after-signin-notice",
        "stu-msg-after-signin",
    )
    .await;
    let v1_live = presence_v1.drain().await;
    assert!(
        v1_live.iter().any(
            |frame| frame["event"].as_str() == Some("after-signin-notice")
                && frame["channel"].as_str() == Some(victim_channel)
        ),
        "signed-in V1 socket must receive live #server-to-user-* event:\n{}",
        render(&v1_live)
    );
    let v2_live = presence_v2.drain().await;
    assert!(
        v2_live
            .iter()
            .any(|frame| frame["channel"].as_str() == Some(victim_channel)
                && frame.to_string().contains("after-signin-notice")),
        "signed-in V2 socket must receive live #server-to-user-* event:\n{}",
        render(&v2_live)
    );

    presence_v1.assert_alive().await;
    presence_v2.assert_alive().await;
}

#[tokio::test]
async fn server_to_user_signin_switch_updates_unsubscription_and_deactivation_metrics() {
    let (harness, _version_store, metrics) = build_server_to_user_harness_with_metrics().await;
    let alice_channel = "#server-to-user-alice";

    let mut client1 = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    client1.signin_as(&harness.app, "alice").await;
    client1.subscribe_public(alice_channel).await;

    let mut client2 = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    client2.signin_as(&harness.app, "alice").await;
    client2.subscribe_public(alice_channel).await;

    assert_eq!(metrics.channel_activations(), 1);
    assert_eq!(metrics.channel_unsubscriptions(), 0);
    assert_eq!(metrics.channel_deactivations(), 0);

    // Switching client1 leaves #server-to-user-alice while client2 remains subscribed.
    client1.signin_as(&harness.app, "bob").await;
    assert_eq!(metrics.channel_unsubscriptions(), 1);
    assert_eq!(metrics.channel_deactivations(), 0);

    // Switching client2 vacates #server-to-user-alice locally, decrementing active channels.
    client2.signin_as(&harness.app, "carol").await;
    assert_eq!(metrics.channel_unsubscriptions(), 2);
    assert_eq!(metrics.channel_deactivations(), 1);

    client1.assert_alive().await;
    client2.assert_alive().await;
}

async fn build_server_to_user_webhook_harness()
-> (Harness, tokio::sync::mpsc::UnboundedReceiver<Value>) {
    let mut app = test_app("app");
    app.policy.features.enable_user_authentication = Some(true);
    app.policy.webhooks = Some(vec![Webhook {
        event_types: vec!["subscription_count".to_string()],
        filter: Some(WebhookFilter {
            channel_prefix: Some("#server-to-user-".to_string()),
            ..Default::default()
        }),
        ..Webhook::default()
    }]);
    let other_app = test_app("other-app");
    let app_manager = Arc::new(MemoryAppManager::new());
    app_manager.create_app(app.clone()).await.unwrap();
    app_manager.create_app(other_app.clone()).await.unwrap();

    let adapter = Arc::new(LocalAdapter::new());
    adapter.init().await;
    let (webhook_sender, webhook_events) = tokio::sync::mpsc::unbounded_channel();
    let webhooks = WebhookIntegration::new(
        WebhookConfig::default(),
        app_manager.clone(),
        Some(Arc::new(QueueManager::new(Box::new(
            CapturingWebhookQueue(webhook_sender),
        )))),
    )
    .await
    .unwrap();

    let handler = ConnectionHandler::builder(
        app_manager as Arc<dyn AppManager + Send + Sync>,
        adapter.clone() as Arc<dyn ConnectionManager + Send + Sync>,
        Arc::new(MockCacheManager::new()),
        ServerOptions::default(),
    )
    .local_adapter(adapter)
    .webhook_integration(Arc::new(webhooks))
    .build();

    (
        Harness {
            handler,
            app,
            other_app,
        },
        webhook_events,
    )
}

#[tokio::test]
async fn server_to_user_signin_switch_emits_unsubscribe_count_webhook() {
    let (harness, mut webhook_events) = build_server_to_user_webhook_harness().await;
    let alice_channel = "#server-to-user-alice";

    let mut client = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    client.signin_as(&harness.app, "alice").await;
    client.subscribe_public(alice_channel).await;

    let join_event = timeout(QUIET * 5, webhook_events.recv())
        .await
        .expect("subscription_count webhook on subscribe")
        .expect("webhook event");
    assert_eq!(join_event["name"].as_str(), Some("subscription_count"));
    assert_eq!(join_event["channel"].as_str(), Some(alice_channel));
    assert_eq!(join_event["subscription_count"].as_u64(), Some(1));

    client.signin_as(&harness.app, "bob").await;

    let leave_event = timeout(QUIET * 5, webhook_events.recv())
        .await
        .expect("subscription_count webhook on signin switch")
        .expect("webhook event");
    assert_eq!(leave_event["name"].as_str(), Some("subscription_count"));
    assert_eq!(leave_event["channel"].as_str(), Some(alice_channel));
    assert_eq!(leave_event["subscription_count"].as_u64(), Some(0));

    client.assert_alive().await;
}

// ---------------------------------------------------------------------------
// Critical #4 — Protocol V1 must not bypass user-limited channels or namespace
// client policies (subscribe / presence / publish).
// ---------------------------------------------------------------------------

#[tokio::test]
async fn v1_rejects_user_limited_channels_while_v2_enforces_user_identity() {
    let mut app = test_app("app");
    app.policy.features.enable_client_messages = true;
    app.policy.channels.channel_namespaces = Some(vec![ChannelNamespace {
        name: "chat".to_string(),
        allow_user_limited_channels: Some(true),
        ..Default::default()
    }]);

    let harness = build_harness_with_app(ServerOptions::default(), app).await;

    // Unauthenticated V1 client is rejected from public, private, and presence user-limited channels.
    let mut v1_anon = connect(&harness.handler, &harness.app, ProtocolVersion::V1).await;
    v1_anon
        .send_prefixed("subscribe", json!({ "channel": "chat:room#alice" }))
        .await;
    let err = v1_anon.expect_error("v1 anon public user-limited").await;
    assert!(
        frame_data(&err)["message"]
            .as_str()
            .unwrap_or_default()
            .contains("protocol V2"),
        "unexpected error: {err:?}"
    );

    v1_anon
        .send_private_subscribe(&harness.app, "private-chat:room#alice")
        .await;
    v1_anon.expect_error("v1 anon private user-limited").await;

    v1_anon
        .send_private_subscribe(&harness.app, "presence-chat:room#alice")
        .await;
    v1_anon.expect_error("v1 anon presence user-limited").await;

    // Even a V1 connection authenticated as `alice` is rejected because user-limited channels are V2-only.
    let mut v1_alice = connect(&harness.handler, &harness.app, ProtocolVersion::V1).await;
    set_user_and_capabilities(&harness, &v1_alice, "alice", None).await;
    v1_alice
        .send_prefixed("subscribe", json!({ "channel": "chat:room#alice" }))
        .await;
    v1_alice
        .expect_error("v1 signed-in public user-limited")
        .await;

    v1_alice
        .send_private_subscribe(&harness.app, "private-chat:room#alice")
        .await;
    v1_alice
        .expect_error("v1 signed-in private user-limited")
        .await;

    // V1 client event targeting a user-limited channel is also rejected.
    let client_event = json!({
        "event": "client-ping",
        "channel": "private-chat:room#alice",
        "data": { "text": "hi" }
    })
    .to_string();
    v1_alice
        .ws
        .send(Message::Text(bytes::Bytes::from(client_event)))
        .await
        .unwrap();
    let err = v1_alice
        .expect_error("v1 client event on user-limited")
        .await;
    assert!(
        frame_data(&err)["message"]
            .as_str()
            .unwrap_or_default()
            .contains("protocol V2"),
        "unexpected client event error: {err:?}"
    );

    // V2 preserves existing user-limited behavior: unauthenticated and wrong user rejected,
    // matching authenticated user allowed.
    let mut v2_anon = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    v2_anon
        .send_prefixed("subscribe", json!({ "channel": "chat:room#alice" }))
        .await;
    v2_anon.expect_error("v2 anon user-limited").await;

    let mut v2_bob = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    set_user_and_capabilities(&harness, &v2_bob, "bob", None).await;
    v2_bob
        .send_prefixed("subscribe", json!({ "channel": "chat:room#alice" }))
        .await;
    v2_bob.expect_error("v2 bob user-limited").await;

    let mut v2_alice = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    set_user_and_capabilities(&harness, &v2_alice, "alice", None).await;
    v2_alice.subscribe_public("chat:room#alice").await;
    v2_alice
        .subscribe_private(&harness.app, "private-chat:room#alice")
        .await;

    publish(
        &harness,
        &harness.app,
        "chat:room#alice",
        "secret-dm",
        "dm-1",
    )
    .await;

    let alice_frames = v2_alice.drain().await;
    assert!(
        alice_frames
            .iter()
            .any(|frame| event_name(frame) == "secret-dm"
                && frame["channel"].as_str() == Some("chat:room#alice")),
        "V2 alice must receive user-limited message:\n{}",
        render(&alice_frames)
    );
    assert!(
        v1_anon.drain().await.is_empty(),
        "V1 anonymous must not receive user-limited traffic"
    );
    assert!(
        v1_alice.drain().await.is_empty(),
        "V1 signed-in alice must not receive user-limited traffic"
    );
    assert!(
        v2_bob.drain().await.is_empty(),
        "V2 bob must not receive alice's user-limited traffic"
    );

    v1_anon.assert_alive().await;
    v1_alice.assert_alive().await;
    v2_alice.assert_alive().await;
}

#[tokio::test]
async fn v1_resume_and_fanout_block_user_limited_channels_defense_in_depth() {
    let mut app = test_app("app");
    app.policy.channels.channel_namespaces = Some(vec![ChannelNamespace {
        name: "chat".to_string(),
        allow_user_limited_channels: Some(true),
        ..Default::default()
    }]);

    let harness = build_harness_with_app(recovery_options(), app).await;

    let mut v2_alice = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    set_user_and_capabilities(&harness, &v2_alice, "alice", None).await;
    v2_alice.subscribe_public("chat:room#alice").await;

    publish(
        &harness,
        &harness.app,
        "chat:room#alice",
        "secret-dm",
        "dm-1",
    )
    .await;
    let alice_first = v2_alice.drain().await;
    let stream_id = alice_first
        .iter()
        .find(|f| event_name(f) == "secret-dm")
        .and_then(|f| f["stream_id"].as_str())
        .unwrap_or_default()
        .to_string();

    // Even if a V1 socket somehow held channel membership directly in the adapter,
    // both resume access checks and fanout target resolution must block user-limited delivery.
    let mut v1 = connect(&harness.handler, &harness.app, ProtocolVersion::V1).await;
    let v1_socket_id = SocketId::from_string(&v1.socket_id).unwrap();
    harness
        .handler
        .connection_manager()
        .add_channel_to_sockets(&harness.app.id, "chat:room#alice", &v1_socket_id)
        .await;
    let v1_conn = harness
        .handler
        .connection_manager()
        .get_connection(&v1_socket_id, &harness.app.id)
        .await
        .unwrap();
    v1_conn
        .subscribe_to_channel("chat:room#alice".to_string())
        .await;

    v1.send_resume(json!({
        "chat:room#alice": { "stream_id": stream_id, "serial": 0 }
    }))
    .await;
    let resume_frames = v1.recv_until("resume_success").await;
    let failed = resume_frames
        .iter()
        .find(|frame| event_is(frame, "resume_failed"))
        .unwrap_or_else(|| {
            panic!(
                "expected resume_failed for V1 on user-limited channel, got:\n{}",
                render(&resume_frames)
            )
        });
    assert!(
        frame_data(failed)["reason"]
            .as_str()
            .is_some_and(|r| r.contains("channel_access_denied")),
        "expected V1 resume denial on user-limited channel, got {failed:?}"
    );
    assert!(
        !resume_frames
            .iter()
            .any(|frame| event_name(frame) == "secret-dm"),
        "V1 resume must not replay user-limited messages:\n{}",
        render(&resume_frames)
    );

    publish(
        &harness,
        &harness.app,
        "chat:room#alice",
        "secret-dm-2",
        "dm-2",
    )
    .await;
    let v1_after_publish = v1.drain().await;
    assert!(
        v1_after_publish.is_empty(),
        "V1 must never receive user-limited fanout, got:\n{}",
        render(&v1_after_publish)
    );
    let alice_second = v2_alice.drain().await;
    assert!(
        alice_second
            .iter()
            .any(|frame| event_name(frame) == "secret-dm-2"),
        "V2 alice must still receive user-limited fanout"
    );
}

#[tokio::test]
async fn v1_enforces_namespace_subscribe_presence_and_publish_policies() {
    let mut app = test_app("app");
    app.policy.features.enable_client_messages = true;
    app.policy.channels.channel_namespaces = Some(vec![
        ChannelNamespace {
            name: "locked".to_string(),
            allow_subscribe_for_client: Some(false),
            ..Default::default()
        },
        ChannelNamespace {
            name: "nopres".to_string(),
            allow_presence_for_client: Some(false),
            ..Default::default()
        },
        ChannelNamespace {
            name: "readonly".to_string(),
            allow_publish_for_client: Some(false),
            ..Default::default()
        },
        ChannelNamespace {
            name: "open".to_string(),
            ..Default::default()
        },
    ]);

    let harness = build_harness_with_app(ServerOptions::default(), app).await;
    let mut v1 = connect(&harness.handler, &harness.app, ProtocolVersion::V1).await;

    // allow_subscribe_for_client = false blocks public, private, and presence on V1.
    v1.send_prefixed("subscribe", json!({ "channel": "locked:room" }))
        .await;
    v1.expect_error("v1 locked public").await;

    v1.send_private_subscribe(&harness.app, "private-locked:room")
        .await;
    v1.expect_error("v1 locked private").await;

    v1.send_private_subscribe(&harness.app, "presence-locked:room")
        .await;
    v1.expect_error("v1 locked presence").await;

    // allow_presence_for_client = false blocks presence (including presence-cache) on V1,
    // while keeping public and private subscriptions in that namespace allowed.
    v1.send_private_subscribe(&harness.app, "presence-nopres:room")
        .await;
    v1.expect_error("v1 nopres presence").await;

    v1.send_private_subscribe(&harness.app, "presence-cache-nopres:room")
        .await;
    v1.expect_error("v1 nopres presence-cache").await;

    v1.subscribe_public("nopres:room").await;
    v1.subscribe_private(&harness.app, "private-nopres:room")
        .await;

    // allow_publish_for_client = false allows subscribing on V1, but rejects client events
    // on both private and presence channels while still allowing server publishes.
    let mut receiver = connect(&harness.handler, &harness.app, ProtocolVersion::V1).await;
    for channel in [
        "private-readonly:room",
        "presence-readonly:room",
        "private-open:room",
    ] {
        v1.subscribe_private(&harness.app, channel).await;
        receiver.subscribe_private(&harness.app, channel).await;
        v1.drain().await;
        receiver.drain().await;
    }

    for blocked_channel in ["private-readonly:room", "presence-readonly:room"] {
        let frame = json!({
            "event": "client-msg",
            "channel": blocked_channel,
            "data": { "text": "blocked" }
        })
        .to_string();
        v1.ws
            .send(Message::Text(bytes::Bytes::from(frame)))
            .await
            .unwrap();
        let err = v1.expect_error(blocked_channel).await;
        assert!(
            frame_data(&err)["message"]
                .as_str()
                .unwrap_or_default()
                .contains("does not allow client publishes"),
            "unexpected publish error on {blocked_channel}: {err:?}"
        );
    }
    assert!(
        receiver.drain().await.is_empty(),
        "blocked V1 client events must not be delivered to subscribers"
    );

    // Server-side publish to a client-readonly namespace must still succeed.
    publish(
        &harness,
        &harness.app,
        "private-readonly:room",
        "server-update",
        "srv-1",
    )
    .await;
    v1.drain().await;
    let srv_frames = receiver.drain().await;
    assert!(
        srv_frames
            .iter()
            .any(|frame| event_name(frame) == "server-update"
                && frame["channel"].as_str() == Some("private-readonly:room")),
        "server publish must still reach V1 subscriber:\n{}",
        render(&srv_frames)
    );

    // Default/unset namespace policies preserve Pusher V1 client-event behavior.
    let allowed_frame = json!({
        "event": "client-msg",
        "channel": "private-open:room",
        "data": { "text": "hello" }
    })
    .to_string();
    v1.ws
        .send(Message::Text(bytes::Bytes::from(allowed_frame)))
        .await
        .unwrap();
    let delivered = receiver.drain().await;
    assert!(
        delivered
            .iter()
            .any(|frame| event_name(frame) == "client-msg"
                && frame["channel"].as_str() == Some("private-open:room")),
        "allowed V1 client event must reach receiver:\n{}",
        render(&delivered)
    );

    // V2-only capability checks remain V2-only: restrictive capabilities must deny V2
    // without breaking V1 connections.
    let deny_all_caps = ConnectionCapabilities {
        subscribe: Some(Vec::new()),
        publish: Some(Vec::new()),
        presence: Some(Vec::new()),
        ..Default::default()
    };
    set_user_and_capabilities(&harness, &v1, "v1-user", Some(deny_all_caps.clone())).await;
    v1.subscribe_public("open:room-2").await;

    let mut v2 = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    set_user_and_capabilities(&harness, &v2, "v2-user", Some(deny_all_caps)).await;
    v2.send_prefixed("subscribe", json!({ "channel": "open:room-2" }))
        .await;
    v2.expect_error("v2 denied by capabilities").await;

    v1.assert_alive().await;
    receiver.assert_alive().await;
    v2.assert_alive().await;
}
