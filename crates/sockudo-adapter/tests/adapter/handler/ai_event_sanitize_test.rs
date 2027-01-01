use futures_util::{SinkExt, StreamExt};
use sockudo_adapter::ConnectionManager;
use sockudo_adapter::handler::ConnectionHandler;
use sockudo_adapter::local_adapter::LocalAdapter;
use sockudo_app::memory_app_manager::MemoryAppManager;
use sockudo_cache::MemoryCacheManager;
use sockudo_core::app::{
    App, AppChannelsPolicy, AppFeaturesPolicy, AppHistoryConfig, AppLimitsPolicy, AppManager,
    AppPolicy, ChannelNamespace,
};
use sockudo_core::cache::CacheManager;
use sockudo_core::history::{
    HistoryDirection, HistoryQueryBounds, HistoryReadRequest, HistoryStore, MemoryHistoryStore,
    MemoryHistoryStoreConfig,
};
use sockudo_core::message_envelope::decode_stored_message_payload;
use sockudo_core::options::{AiTransportChannelConfig, ServerOptions};
use sockudo_core::token::Token;
use sockudo_core::version_store::{MemoryVersionStore, VersionStore};
use sockudo_core::versioned_messages::MessageAction as CoreMessageAction;
use sockudo_protocol::{AppendMode, ProtocolVersion, WireFormat};
use sockudo_ws::axum_integration::WebSocket;
use sockudo_ws::client::WebSocketClient;
use sockudo_ws::{Config as WsConfig, Http1, Message, Stream as WsStream, WebSocketStream};
use sonic_rs::{JsonValueTrait, Value, json};
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, timeout};

type TestClient = WebSocketStream<WsStream<Http1>>;

struct Harness {
    handler: ConnectionHandler,
    history: Arc<MemoryHistoryStore>,
    versions: Arc<MemoryVersionStore>,
    app: App,
}

struct Client {
    ws: TestClient,
}

fn default_policy() -> AppPolicy {
    AppPolicy {
        limits: AppLimitsPolicy {
            max_connections: 100,
            max_client_events_per_second: 100,
            max_event_payload_in_kb: Some(10),
            ..Default::default()
        },
        features: AppFeaturesPolicy {
            enable_user_authentication: Some(true),
            ..Default::default()
        },
        history: Some(AppHistoryConfig {
            enabled: Some(true),
            rewind_enabled: Some(true),
            ..Default::default()
        }),
        channels: AppChannelsPolicy {
            channel_namespaces: Some(vec![ChannelNamespace {
                name: "ai".into(),
                ..Default::default()
            }]),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn durable_options() -> ServerOptions {
    let mut opts = ServerOptions::default();
    opts.history.enabled = true;
    opts.versioned_messages.enabled = true;
    opts.connection_recovery.enabled = true;
    opts.ephemeral.enabled = true;
    opts.echo_control.enabled = true;
    opts
}

async fn harness(policy: AppPolicy, mut opts: ServerOptions) -> Harness {
    let app = App::from_policy(
        "ai-app".into(),
        "ai-key".into(),
        "ai-sec".into(),
        true,
        policy,
    );
    let apps = Arc::new(MemoryAppManager::new());
    apps.create_app(app.clone()).await.unwrap();
    let adapter = Arc::new(LocalAdapter::new());
    adapter.init().await;
    let cache = Arc::new(MemoryCacheManager::new("ai-san".into(), Default::default()));
    let history = Arc::new(MemoryHistoryStore::new(MemoryHistoryStoreConfig::default()));
    let versions = Arc::new(MemoryVersionStore::default());

    opts.ai_transport.enabled = true;
    opts.ai_transport.channels = [
        "private-ai-",
        "presence-ai-",
        "ai:",
        "[meta]",
        "#server-to-user-",
    ]
    .into_iter()
    .map(|p| AiTransportChannelConfig { prefix: p.into() })
    .collect();

    let handler = ConnectionHandler::builder(
        apps as Arc<dyn AppManager + Send + Sync>,
        adapter.clone() as Arc<dyn ConnectionManager + Send + Sync>,
        cache as Arc<dyn CacheManager + Send + Sync>,
        opts,
    )
    .local_adapter(adapter)
    .history_store(history.clone() as Arc<dyn HistoryStore + Send + Sync>)
    .version_store(versions.clone() as Arc<dyn VersionStore + Send + Sync>)
    .build();

    Harness {
        handler,
        history,
        versions,
        app,
    }
}

fn sign(app: &App, payload: &str) -> String {
    let sig = Token::new(app.key.clone(), app.secret.clone()).sign(payload);
    format!("{}:{sig}", app.key)
}

fn data_json(frame: &Value) -> Value {
    match frame.get("data") {
        Some(d) => d
            .as_str()
            .and_then(|s| sonic_rs::from_str(s).ok())
            .unwrap_or_else(|| d.clone()),
        None => Value::new_null(),
    }
}

impl Harness {
    async fn connect_raw(&self, mode: AppendMode) -> (Client, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            sockudo_ws::handshake::server_handshake(&mut s)
                .await
                .unwrap();
            WebSocket::from_tcp(s, WsConfig::default())
        });
        let (ws, _): (TestClient, _) = WebSocketClient::<Http1>::new(WsConfig::default())
            .connect(
                TcpStream::connect(addr).await.unwrap(),
                &addr.to_string(),
                "/",
                None,
            )
            .await
            .unwrap();
        let socket = srv.await.unwrap();
        let (handler, key) = (self.handler.clone(), self.app.key.clone());
        tokio::spawn(async move {
            let _ = handler
                .handle_socket(
                    socket,
                    key,
                    None,
                    ProtocolVersion::V2,
                    WireFormat::Json,
                    false,
                    mode,
                    None,
                )
                .await;
        });

        let mut c = Client { ws };
        let sid = data_json(&c.recv().await.unwrap())["socket_id"]
            .as_str()
            .unwrap()
            .to_string();
        (c, sid)
    }

    async fn connect(&self, user: &str, channel: &str, mode: AppendMode) -> Client {
        let (mut c, sid) = self.connect_raw(mode).await;

        let ud = json!({ "id": user }).to_string();
        c.send(json!({ "event": "sockudo:signin", "data": { "user_data": ud, "auth": sign(&self.app, &format!("{sid}::user::{ud}")) } })).await;
        assert_eq!(
            c.recv().await.unwrap()["event"].as_str(),
            Some("sockudo:signin_success")
        );

        let mut sub = json!({ "channel": channel });
        if channel.starts_with("presence-") {
            let cd = json!({ "user_id": user }).to_string();
            let auth = sign(&self.app, &format!("{sid}:{channel}:{cd}"));
            sub["auth"] = Value::from(auth.as_str());
            sub["channel_data"] = Value::from(cd.as_str());
        } else if channel.starts_with("private-") {
            let auth = sign(&self.app, &format!("{sid}:{channel}"));
            sub["auth"] = Value::from(auth.as_str());
        }
        c.send(json!({ "event": "sockudo:subscribe", "data": sub }))
            .await;
        assert_eq!(
            c.recv().await.unwrap()["event"].as_str(),
            Some("sockudo_internal:subscription_succeeded")
        );
        c
    }

    async fn read_history(&self, channel: &str) -> Vec<sockudo_core::history::HistoryItem> {
        self.history
            .read_page(HistoryReadRequest {
                app_id: self.app.id.clone(),
                channel: channel.into(),
                direction: HistoryDirection::OldestFirst,
                limit: 10,
                cursor: None,
                bounds: HistoryQueryBounds::default(),
            })
            .await
            .unwrap()
            .items
    }
}

impl Client {
    async fn send(&mut self, frame: Value) {
        self.ws
            .send(Message::Text(bytes::Bytes::from(frame.to_string())))
            .await
            .unwrap();
    }

    async fn recv(&mut self) -> Option<Value> {
        loop {
            match timeout(Duration::from_secs(2), self.ws.next()).await {
                Err(_) | Ok(None) | Ok(Some(Ok(Message::Close(_)))) => return None,
                Ok(Some(Err(e))) => panic!("ws recv failed: {e:?}"),
                Ok(Some(Ok(Message::Text(t)))) => {
                    return Some(sonic_rs::from_slice(t.as_ref()).unwrap());
                }
                Ok(Some(Ok(_))) => {}
            }
        }
    }

    async fn expect_err(&mut self, code: u64, substr: &str) {
        let frame = self.recv().await.expect("expected sockudo:error");
        assert_eq!(frame["event"].as_str(), Some("sockudo:error"));
        let data = data_json(&frame);
        assert_eq!(data["code"].as_u64(), Some(code), "frame={frame:?}");
        if !substr.is_empty() {
            assert!(
                data["message"].as_str().is_some_and(|m| m.contains(substr)),
                "frame={frame:?}"
            );
        }
    }

    async fn expect_silent(&mut self) {
        if let Ok(Some(Ok(Message::Text(t)))) =
            timeout(Duration::from_millis(120), self.ws.next()).await
        {
            panic!(
                "unexpected frame: {:?}",
                sonic_rs::from_slice::<Value>(t.as_ref()).unwrap()
            );
        }
    }
}

#[tokio::test]
async fn ai_input_sanitizes_spoofed_fields_stamps_verified_actor_and_persists() {
    let h = harness(default_policy(), durable_options()).await;
    let ch = "private-ai-room";
    let mut alice = h.connect("alice", ch, AppendMode::Full).await;
    let mut bob = h.connect("bob", ch, AppendMode::Full).await;

    alice
        .send(json!({
            "event": "ai-input", "channel": ch, "name": "ai-output", "user_id": "victim",
            "stream_id": "spoofed-stream", "serial": u64::MAX, "tags": { "role": "admin" },
            "sequence": 42, "conflation_key": "spoofed", "message_id": "spoofed-id",
            "idempotency_key": "spoofed-idem", "__delta_seq": 99, "__conflation_key": "spoofed",
            "data": { "text": "hello" },
            "extras": {
                "headers": { "priority": "high" }, "ephemeral": true,
                "idempotencyKey": "spoofed-idem", "push": { "apns": {} }, "evil_opaque": true,
                "ai": { "transport": { "run-id": "run-1" }, "codec": { "type": "user-text" } }
            }
        }))
        .await;

    let msg = bob.recv().await.unwrap();
    assert_eq!(msg["event"].as_str(), Some("ai-input"));
    assert_eq!(msg["user_id"].as_str(), Some("alice"));
    assert_ne!(msg["stream_id"].as_str(), Some("spoofed-stream"));
    assert_eq!(msg["serial"].as_u64(), Some(1));
    assert_ne!(msg["message_id"].as_str(), Some("spoofed-id"));
    for k in [
        "name",
        "tags",
        "sequence",
        "conflation_key",
        "__delta_seq",
        "__conflation_key",
    ] {
        assert!(msg.get(k).is_none(), "{k} leaked");
    }
    let ex = &msg["extras"];
    for k in ["ephemeral", "idempotencyKey", "push", "evil_opaque"] {
        assert!(ex.get(k).is_none(), "extras.{k} leaked");
    }
    assert_eq!(ex["headers"]["priority"].as_str(), Some("high"));
    assert_eq!(
        ex["headers"]["sockudo_action"].as_str(),
        Some("message.create")
    );
    assert_eq!(ex["ai"]["transport"]["run-id"].as_str(), Some("run-1"));
    assert_eq!(
        ex["ai"]["transport"]["input-client-id"].as_str(),
        Some("alice")
    );
    assert_eq!(ex["ai"]["codec"]["type"].as_str(), Some("user-text"));

    let items = h.read_history(ch).await;
    assert_eq!(items.len(), 1);
    let env = decode_stored_message_payload(&items[0].payload_bytes)
        .unwrap()
        .envelope
        .unwrap();
    assert_eq!(env.publisher_client_id.as_deref(), Some("alice"));
    assert_eq!(env.name.as_deref(), Some("ai-input"));

    let vers = h.versions.latest_by_history(&h.app.id, ch).await.unwrap();
    assert_eq!(vers.len(), 1);
    assert_eq!(vers[0].message.action, CoreMessageAction::Create);
    assert_eq!(vers[0].original_client_id.as_deref(), Some("alice"));
    assert_eq!(vers[0].message.version.client_id.as_deref(), Some("alice"));

    alice
        .send(json!({
            "event": "ai-cancel", "channel": ch, "user_id": "victim", "data": { "runId": "run-1" },
            "extras": { "ai": { "transport": { "run-id": "run-1" } } }
        }))
        .await;
    let cancel = bob.recv().await.unwrap();
    assert_eq!(cancel["user_id"].as_str(), Some("alice"));
    assert_eq!(cancel["serial"].as_u64(), Some(2));
    assert_eq!(
        cancel["extras"]["ai"]["transport"]["run-client-id"].as_str(),
        Some("alice")
    );
}

#[tokio::test]
async fn ai_events_reject_reserved_headers_spoofed_identity_and_agent_controls() {
    let h = harness(default_policy(), durable_options()).await;
    let ch = "private-ai-headers";
    let mut alice = h.connect("alice", ch, AppendMode::Full).await;
    let mut bob = h.connect("bob", ch, AppendMode::Full).await;
    let mut carol = h.connect("carol", ch, AppendMode::Delta).await;

    for (k, v) in [
        ("sockudo_action", json!("message.update")),
        ("sockudo_message_serial", json!("victim-serial")),
        ("sockudo_version_serial", json!("v99")),
        ("sockudo_history_serial", json!(999)),
        ("sockudo_version_timestamp_ms", json!(1_700_000_000_000i64)),
        ("sockudo_append_fragment", json!("evil-delta")),
        ("sockudo_future_reserved", json!("nope")),
    ] {
        alice
            .send(json!({
                "event": "ai-input", "channel": ch, "data": { "t": 1 },
                "extras": { "headers": { k: v, "priority": "normal" }, "ai": { "transport": { "run-id": "r1" } } }
            }))
            .await;
        alice
            .expect_err(4000, "reserved for server runtime metadata")
            .await;
    }

    for (ev, k) in [
        ("ai-input", "input-client-id"),
        ("ai-cancel", "run-client-id"),
    ] {
        alice
            .send(json!({
                "event": ev, "channel": ch, "data": {},
                "extras": { "ai": { "transport": { "run-id": "r1", k: "victim" } } }
            }))
            .await;
        alice
            .expect_err(4000, "does not match verified identity")
            .await;
    }

    for status in ["streaming", "complete", "cancelled"] {
        alice
            .send(json!({
                "event": "ai-input", "channel": ch, "data": {},
                "extras": { "ai": { "transport": { "run-id": "r1", "status": status } } }
            }))
            .await;
        alice
            .expect_err(4000, "extras.ai.transport.status is reserved")
            .await;
    }

    for ev in ["ai-output", "ai-run-start", "ai-turn-start"] {
        alice
            .send(json!({
                "event": ev, "channel": ch, "data": {},
                "extras": { "ai": { "transport": { "run-id": "r1" } } }
            }))
            .await;
        alice
            .expect_err(4000, "agent AI events require trusted app-key publish")
            .await;
    }

    bob.expect_silent().await;
    carol.expect_silent().await;
    assert!(h.read_history(ch).await.is_empty());
    assert!(
        h.versions
            .latest_by_history(&h.app.id, ch)
            .await
            .unwrap()
            .is_empty()
    );
}

#[cfg(feature = "recovery")]
#[tokio::test]
async fn ai_input_cannot_poison_replay_buffer_in_recovery_only_mode() {
    let mut policy = default_policy();
    policy.history = None;
    let mut opts = ServerOptions::default();
    opts.connection_recovery.enabled = true;
    let h = harness(policy, opts).await;
    let ch = "private-ai-replay";
    let mut alice = h.connect("alice", ch, AppendMode::Full).await;
    let mut bob = h.connect("bob", ch, AppendMode::Full).await;

    alice
        .send(json!({
            "event": "ai-input", "channel": ch, "stream_id": "attacker-stream", "serial": u64::MAX,
            "data": { "n": 1 }, "extras": { "ai": { "transport": { "run-id": "r1" } } }
        }))
        .await;
    let first = bob.recv().await.unwrap();
    assert_ne!(first["stream_id"].as_str(), Some("attacker-stream"));
    assert_eq!(first["serial"].as_u64(), Some(1));

    alice
        .send(json!({
            "event": "ai-input", "channel": ch, "data": { "n": 2 },
            "extras": { "ai": { "transport": { "run-id": "r2" } } }
        }))
        .await;
    let second = bob.recv().await.unwrap();
    assert_eq!(second["stream_id"].as_str(), first["stream_id"].as_str());
    assert_eq!(second["serial"].as_u64(), Some(2));
}

#[tokio::test]
async fn ai_events_reject_wildcard_meta_and_internal_channels() {
    let h = harness(default_policy(), durable_options()).await;
    let mut alice = h.connect("alice", "ai:*", AppendMode::Full).await;
    let mut bob = h.connect("bob", "ai:room-1", AppendMode::Full).await;

    for target in ["ai:*", "[meta]private-ai-room", "#server-to-user-bob"] {
        alice
            .send(json!({
                "event": "ai-input", "channel": target, "data": {},
                "extras": { "ai": { "transport": { "run-id": "r1" } } }
            }))
            .await;
        alice.expect_err(4301, "").await;
    }
    bob.expect_silent().await;
}

#[tokio::test]
async fn ai_events_enforce_event_payload_limit_kb() {
    let mut policy = default_policy();
    policy.limits.max_event_payload_in_kb = Some(1);
    let h = harness(policy, durable_options()).await;
    let ch = "private-ai-limit";
    let mut alice = h.connect("alice", ch, AppendMode::Full).await;
    let mut bob = h.connect("bob", ch, AppendMode::Full).await;

    alice
        .send(json!({
            "event": "ai-input", "channel": ch, "data": "x".repeat(1500),
            "extras": { "ai": { "transport": { "run-id": "r1" } } }
        }))
        .await;
    alice.expect_err(4000, "exceeds limit").await;

    alice
        .send(json!({
            "event": "ai-input", "channel": ch, "data": "ok",
            "extras": { "ai": { "transport": { "run-id": "r1" }, "codec": { "providerMetadata": "m".repeat(1500) } } }
        }))
        .await;
    alice.expect_err(4000, "exceeds limit").await;
    bob.expect_silent().await;

    alice
        .send(json!({
            "event": "ai-input", "channel": ch, "data": "ok",
            "extras": { "ai": { "transport": { "run-id": "r1" } } }
        }))
        .await;
    assert_eq!(
        bob.recv().await.unwrap()["event"].as_str(),
        Some("ai-input")
    );
}

#[tokio::test]
async fn ai_events_enforce_client_event_rate_limit() {
    let mut policy = default_policy();
    policy.limits.max_client_events_per_second = 2;
    policy.limits.decay_seconds = Some(60);
    let h = harness(policy, durable_options()).await;
    let ch = "private-ai-rate";
    let mut alice = h.connect("alice", ch, AppendMode::Full).await;
    let mut bob = h.connect("bob", ch, AppendMode::Full).await;

    for n in 1..=2 {
        alice
            .send(json!({
                "event": "ai-input", "channel": ch, "data": { "n": n },
                "extras": { "ai": { "transport": { "run-id": format!("r{n}") } } }
            }))
            .await;
        assert_eq!(
            bob.recv().await.unwrap()["event"].as_str(),
            Some("ai-input")
        );
    }

    alice
        .send(json!({
            "event": "ai-cancel", "channel": ch, "data": { "runId": "r2" },
            "extras": { "ai": { "transport": { "run-id": "r2" } } }
        }))
        .await;
    alice.expect_err(4301, "").await;
    bob.expect_silent().await;
}

#[tokio::test]
async fn ai_events_reject_presence_only_identity_without_signin() {
    let h = harness(default_policy(), durable_options()).await;
    let ch = "presence-ai-room";
    let mut bob = h.connect("bob", ch, AppendMode::Full).await;

    let (mut presence_only, sid) = h.connect_raw(AppendMode::Full).await;
    let cd = json!({ "user_id": "presence-user" }).to_string();
    let auth = sign(&h.app, &format!("{sid}:{ch}:{cd}"));
    presence_only
        .send(json!({
            "event": "sockudo:subscribe",
            "data": { "channel": ch, "auth": auth, "channel_data": cd }
        }))
        .await;
    assert_eq!(
        presence_only.recv().await.unwrap()["event"].as_str(),
        Some("sockudo_internal:subscription_succeeded")
    );
    let _ = bob.recv().await;

    presence_only
        .send(json!({
            "event": "ai-input",
            "channel": ch,
            "data": { "text": "unauthenticated" },
            "extras": { "ai": { "transport": { "run-id": "r1" } } }
        }))
        .await;
    presence_only
        .expect_err(4009, "AI client events require an authenticated client_id")
        .await;
    bob.expect_silent().await;
    assert!(h.read_history(ch).await.is_empty());
}
