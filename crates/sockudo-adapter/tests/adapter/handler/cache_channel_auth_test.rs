//! End-to-end WebSocket regression tests for `*cache-*` channel authentication,
//! presence lifecycle, client events, LiveObjects writes, user auth timeout
//! clearing, and non-cache channels containing `cache-` mid-name.

use futures_util::{SinkExt, StreamExt};
use sockudo_adapter::ConnectionManager;
use sockudo_adapter::channel_manager::ChannelManager;
use sockudo_adapter::handler::ConnectionHandler;
use sockudo_adapter::local_adapter::LocalAdapter;
use sockudo_app::memory_app_manager::MemoryAppManager;
use sockudo_cache::MemoryCacheManager;
use sockudo_core::app::{App, AppFeaturesPolicy, AppManager, AppPolicy};
use sockudo_core::cache::CacheManager;
use sockudo_core::error::Error;
use sockudo_core::options::ServerOptions;
use sockudo_core::token::Token;
use sockudo_core::websocket::SocketId;
use sockudo_protocol::messages::{MessageData, PusherMessage};
use sockudo_protocol::{AppendMode, ProtocolVersion, WireFormat};
use sockudo_ws::axum_integration::WebSocket;
use sockudo_ws::client::WebSocketClient;
use sockudo_ws::{Config as WsConfig, Http1, Message, Stream as WsStream, WebSocketStream};
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, json};
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, timeout};

type TestClient = WebSocketStream<WsStream<Http1>>;

struct Harness {
    handler: ConnectionHandler,
    adapter: Arc<LocalAdapter>,
    cache: Arc<MemoryCacheManager>,
    app: App,
}

async fn build_harness(policy: AppPolicy) -> Harness {
    let app = App::from_policy(
        "cache-test-app".to_string(),
        "cache-test-key".to_string(),
        "cache-test-secret".to_string(),
        true,
        policy,
    );
    let app_manager = Arc::new(MemoryAppManager::new());
    app_manager.create_app(app.clone()).await.unwrap();

    let adapter = Arc::new(LocalAdapter::new());
    adapter.init().await;
    let cache = Arc::new(MemoryCacheManager::new(
        "cache-test".into(),
        Default::default(),
    ));
    let handler = ConnectionHandler::builder(
        app_manager as Arc<dyn AppManager + Send + Sync>,
        adapter.clone() as Arc<dyn ConnectionManager + Send + Sync>,
        cache.clone() as Arc<dyn CacheManager + Send + Sync>,
        ServerOptions::default(),
    )
    .local_adapter(adapter.clone())
    .build();

    Harness {
        handler,
        adapter,
        cache,
        app,
    }
}

struct Client {
    ws: TestClient,
    prefix: &'static str,
    socket_id: String,
}

fn prefix_for(version: ProtocolVersion) -> &'static str {
    match version {
        ProtocolVersion::V1 => "pusher",
        ProtocolVersion::V2 => "sockudo",
    }
}

fn sign_channel_auth(
    app: &App,
    socket_id: &str,
    channel: &str,
    channel_data: Option<&str>,
) -> String {
    let token = Token::new(app.key.clone(), app.secret.clone());
    let payload = match channel_data {
        Some(data) if channel.starts_with("presence-") && !data.is_empty() => {
            format!("{socket_id}:{channel}:{data}")
        }
        _ => format!("{socket_id}:{channel}"),
    };
    format!("{}:{}", app.key, token.sign(&payload))
}

fn parse_data_json(frame: &Value) -> Value {
    let Some(data) = frame.get("data") else {
        return Value::new_null();
    };
    if let Some(raw) = data.as_str() {
        sonic_rs::from_str(raw).unwrap_or_else(|_| data.clone())
    } else {
        data.clone()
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
        prefix: prefix_for(version),
        socket_id: String::new(),
    };
    let established = client.recv().await.expect("connection_established");
    assert_eq!(
        established["event"].as_str(),
        Some(format!("{}:connection_established", client.prefix).as_str()),
        "expected connection_established, got {established:?}"
    );
    let data = parse_data_json(&established);
    client.socket_id = data["socket_id"]
        .as_str()
        .expect("socket_id in connection_established")
        .to_string();
    client
}

impl Client {
    async fn send_frame(&mut self, frame: Value) {
        self.ws
            .send(Message::Text(bytes::Bytes::from(frame.to_string())))
            .await
            .unwrap();
    }

    async fn send_prefixed(&mut self, event: &str, data: Value) {
        self.send_frame(json!({
            "event": format!("{}:{event}", self.prefix),
            "data": data,
        }))
        .await;
    }

    async fn recv(&mut self) -> Option<Value> {
        loop {
            match timeout(Duration::from_secs(2), self.ws.next()).await {
                Err(_) | Ok(None) => return None,
                Ok(Some(Err(error))) => panic!("websocket receive failed: {error:?}"),
                Ok(Some(Ok(Message::Text(text)))) => {
                    return Some(sonic_rs::from_slice(text.as_ref()).unwrap());
                }
                Ok(Some(Ok(Message::Close(close)))) => {
                    panic!("server closed connection unexpectedly: {close:?}");
                }
                Ok(Some(Ok(_))) => {}
            }
        }
    }

    async fn recv_matching(&mut self, predicate: impl Fn(&Value) -> bool) -> Value {
        for _ in 0..8 {
            let frame = self
                .recv()
                .await
                .expect("timed out waiting for expected frame");
            if predicate(&frame) {
                return frame;
            }
        }
        panic!("did not observe matching frame within 8 frames");
    }

    async fn assert_alive(&mut self) {
        let expected_pong = format!("{}:pong", self.prefix);
        self.send_prefixed("ping", json!({})).await;
        let frame = self
            .recv_matching(|f| f["event"].as_str() == Some(expected_pong.as_str()))
            .await;
        assert_eq!(frame["event"].as_str(), Some(expected_pong.as_str()));
    }
}

async fn seed_cached_event(cache: &MemoryCacheManager, app_id: &str, channel: &str, secret: &str) {
    let key = format!("app:{app_id}:channel:{channel}:cache_miss");
    let cached =
        PusherMessage::channel_event("secret-update", channel, json!({ "secret": secret }));
    let payload = sonic_rs::to_string(&cached).unwrap();
    cache.set(&key, &payload, 300).await.unwrap();
}

#[tokio::test]
async fn forged_auth_cannot_subscribe_or_read_cache_on_authenticated_cache_channels() {
    let harness = build_harness(AppPolicy::default()).await;

    let protected_channels = [
        ("private-cache-secret", None),
        ("private-encrypted-cache-secret", None),
        ("private-user-cache-1", None),
        (
            "presence-cache-lobby",
            Some(r#"{"user_id":"attacker","user_info":{"role":"guest"}}"#),
        ),
        (
            "presence-user-cache-1",
            Some(r#"{"user_id":"attacker","user_info":{"role":"guest"}}"#),
        ),
    ];

    for (channel, _) in &protected_channels {
        seed_cached_event(&harness.cache, &harness.app.id, channel, "top-secret").await;
    }

    for version in [ProtocolVersion::V1, ProtocolVersion::V2] {
        let expected_error_event = format!("{}:error", prefix_for(version));
        let mut client = connect(&harness.handler, &harness.app, version).await;

        for (channel, channel_data) in &protected_channels {
            let mut payload = json!({
                "channel": channel,
                "auth": format!("{}:00000000000000000000000000000000", harness.app.key),
            });
            if let Some(data) = channel_data {
                payload["channel_data"] = Value::from(*data);
            }

            client.send_prefixed("subscribe", payload).await;
            let frame = client
                .recv()
                .await
                .unwrap_or_else(|| panic!("{version:?} {channel}: expected 4009 error frame"));

            assert_eq!(
                frame["event"].as_str(),
                Some(expected_error_event.as_str()),
                "{version:?} {channel}: expected error frame, got {frame:?}"
            );
            assert_eq!(
                frame["channel"].as_str(),
                Some(*channel),
                "{version:?} {channel}: got {frame:?}"
            );
            assert_eq!(
                parse_data_json(&frame)["code"].as_u64(),
                Some(4009),
                "{version:?} {channel}: expected 4009, got {frame:?}"
            );

            assert_eq!(
                harness
                    .adapter
                    .get_channel_socket_count(&harness.app.id, channel)
                    .await,
                0,
                "{version:?} {channel}: unauthenticated socket must not join channel"
            );
        }

        // Send a ping and confirm no cached payload was leaked onto the socket.
        client.send_prefixed("ping", json!({})).await;
        let pong = client.recv().await.expect("pong");
        assert_eq!(
            pong["event"].as_str(),
            Some(format!("{}:pong", client.prefix).as_str()),
            "unexpected frame (possible leaked cache payload): {pong:?}"
        );
    }
}

#[tokio::test]
async fn channel_manager_subscribe_local_rejects_unauthenticated_cache_channels() {
    let harness = build_harness(AppPolicy::default()).await;
    let cm: Arc<dyn ConnectionManager + Send + Sync> = harness.adapter.clone();
    let socket_id = SocketId::new().to_string();

    for channel in [
        "private-cache-secret",
        "private-encrypted-cache-secret",
        "presence-cache-lobby",
        "private-user-cache-1",
        "presence-user-cache-1",
    ] {
        let msg = PusherMessage::channel_event_data(
            "pusher:subscribe",
            channel,
            MessageData::Json(json!({ "channel": channel })),
        );
        let result =
            ChannelManager::subscribe_local(&cm, &socket_id, &msg, channel, false, &harness.app.id)
                .await;
        assert!(
            matches!(result, Err(Error::Auth(_))),
            "expected Err(Error::Auth) from subscribe_local for {channel}, got {result:?}"
        );
    }
}

#[tokio::test]
async fn presence_cache_channel_supports_presence_cache_client_events_and_presence_update() {
    let policy = AppPolicy {
        features: AppFeaturesPolicy {
            enable_client_messages: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let harness = build_harness(policy).await;
    let channel = "presence-cache-lobby";
    seed_cached_event(&harness.cache, &harness.app.id, channel, "cached-greeting").await;

    let mut alice = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    let alice_data = json!({
        "user_id": "alice",
        "user_info": { "name": "Alice" }
    })
    .to_string();
    let alice_auth = sign_channel_auth(&harness.app, &alice.socket_id, channel, Some(&alice_data));

    alice
        .send_prefixed(
            "subscribe",
            json!({
                "channel": channel,
                "auth": alice_auth,
                "channel_data": alice_data,
            }),
        )
        .await;

    let sub_ok = alice.recv().await.expect("subscription_succeeded");
    assert_eq!(
        sub_ok["event"].as_str(),
        Some("sockudo_internal:subscription_succeeded"),
        "got {sub_ok:?}"
    );
    assert_eq!(sub_ok["channel"].as_str(), Some(channel));
    let sub_data = parse_data_json(&sub_ok);
    assert_eq!(
        sub_data["presence"]["count"].as_u64(),
        Some(1),
        "presence-cache-* must include presence payload on subscribe: {sub_data:?}"
    );
    assert_eq!(
        sub_data["presence"]["ids"]
            .as_array()
            .and_then(|ids| ids.first())
            .and_then(Value::as_str),
        Some("alice")
    );

    // Cached payload must still be delivered to authenticated subscribers.
    let cached = alice.recv().await.expect("cached event");
    assert_eq!(cached["event"].as_str(), Some("secret-update"));
    assert_eq!(cached["channel"].as_str(), Some(channel));
    assert_eq!(
        parse_data_json(&cached)["secret"].as_str(),
        Some("cached-greeting")
    );

    // Second member joins -> alice sees member_added, bob sees both members.
    let mut bob = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    let bob_data = json!({
        "user_id": "bob",
        "user_info": { "name": "Bob" }
    })
    .to_string();
    let bob_auth = sign_channel_auth(&harness.app, &bob.socket_id, channel, Some(&bob_data));
    bob.send_prefixed(
        "subscribe",
        json!({
            "channel": channel,
            "auth": bob_auth,
            "channel_data": bob_data,
        }),
    )
    .await;

    let bob_sub_ok = bob.recv().await.expect("bob subscription_succeeded");
    assert_eq!(
        parse_data_json(&bob_sub_ok)["presence"]["count"].as_u64(),
        Some(2),
        "bob should see 2 presence members: {bob_sub_ok:?}"
    );
    let _bob_cached = bob.recv().await.expect("bob cached event");

    let member_added = alice
        .recv_matching(|f| f["event"].as_str() == Some("sockudo_internal:member_added"))
        .await;
    assert_eq!(member_added["channel"].as_str(), Some(channel));
    assert_eq!(
        parse_data_json(&member_added)["user_id"].as_str(),
        Some("bob")
    );

    // V2 presence_update must work on presence-cache-*.
    alice
        .send_prefixed(
            "presence_update",
            json!({
                "channel": channel,
                "data": { "status": "typing" }
            }),
        )
        .await;
    let presence_update = bob
        .recv_matching(|f| f["event"].as_str() == Some("sockudo_internal:presence_update"))
        .await;
    assert_eq!(presence_update["channel"].as_str(), Some(channel));
    assert_eq!(
        parse_data_json(&presence_update)["user_id"].as_str(),
        Some("alice")
    );

    // Client events must work on presence-cache-*.
    alice
        .send_frame(json!({
            "event": "client-ping",
            "channel": channel,
            "data": { "hello": "bob" },
        }))
        .await;
    let client_event = bob
        .recv_matching(|f| f["event"].as_str() == Some("client-ping"))
        .await;
    assert_eq!(client_event["channel"].as_str(), Some(channel));
    assert_eq!(client_event["user_id"].as_str(), Some("alice"));

    // Unsubscribe from presence-cache-* must emit member_removed.
    bob.send_prefixed("unsubscribe", json!({ "channel": channel }))
        .await;
    let member_removed = alice
        .recv_matching(|f| f["event"].as_str() == Some("sockudo_internal:member_removed"))
        .await;
    assert_eq!(member_removed["channel"].as_str(), Some(channel));
    assert_eq!(
        parse_data_json(&member_removed)["user_id"].as_str(),
        Some("bob")
    );
}

#[tokio::test]
async fn private_cache_clears_auth_timeout_delivers_cache_and_allows_client_events() {
    let policy = AppPolicy {
        features: AppFeaturesPolicy {
            enable_client_messages: true,
            enable_user_authentication: Some(true),
            ..Default::default()
        },
        ..Default::default()
    };
    let harness = build_harness(policy).await;
    let channel = "private-cache-secret";
    seed_cached_event(&harness.cache, &harness.app.id, channel, "private-payload").await;

    let mut alice = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    let alice_sid = SocketId::from_string(&alice.socket_id).unwrap();

    // Before subscribing, user authentication timeout handle is active.
    {
        let conn = harness
            .adapter
            .get_connection(&alice_sid, &harness.app.id)
            .await
            .expect("alice connection");
        let ws = conn.inner.lock().await;
        assert!(
            ws.state.timeouts.auth_timeout_handle.is_some(),
            "expected auth timeout to be armed before auth"
        );
    }

    let alice_auth = sign_channel_auth(&harness.app, &alice.socket_id, channel, None);
    alice
        .send_prefixed(
            "subscribe",
            json!({
                "channel": channel,
                "auth": alice_auth,
            }),
        )
        .await;

    let sub_ok = alice.recv().await.expect("subscription_succeeded");
    assert_eq!(
        sub_ok["event"].as_str(),
        Some("sockudo_internal:subscription_succeeded")
    );
    let cached = alice.recv().await.expect("cached payload");
    assert_eq!(cached["event"].as_str(), Some("secret-update"));
    assert_eq!(
        parse_data_json(&cached)["secret"].as_str(),
        Some("private-payload")
    );

    // Subscribing to private-cache-* must clear the user auth timeout.
    {
        let conn = harness
            .adapter
            .get_connection(&alice_sid, &harness.app.id)
            .await
            .expect("alice connection");
        let ws = conn.inner.lock().await;
        assert!(
            ws.state.timeouts.auth_timeout_handle.is_none(),
            "subscribing to private-cache-* must clear user auth timeout"
        );
    }

    // Client events on private-cache-* must be delivered to peers.
    let mut bob = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    let bob_auth = sign_channel_auth(&harness.app, &bob.socket_id, channel, None);
    bob.send_prefixed(
        "subscribe",
        json!({
            "channel": channel,
            "auth": bob_auth,
        }),
    )
    .await;
    let _bob_sub = bob.recv().await.expect("bob subscription_succeeded");
    let _bob_cache = bob.recv().await.expect("bob cached payload");

    alice
        .send_frame(json!({
            "event": "client-note",
            "channel": channel,
            "data": { "text": "hello" },
        }))
        .await;
    let received = bob
        .recv_matching(|f| f["event"].as_str() == Some("client-note"))
        .await;
    assert_eq!(received["channel"].as_str(), Some(channel));
}

#[tokio::test]
async fn non_cache_channels_with_mid_name_cache_do_not_trigger_cache_delivery() {
    let harness = build_harness(AppPolicy::default()).await;

    // Seed cache keys under non-cache channel names to prove the subscribe path
    // never queries or emits cache_miss for channels that merely contain "cache-".
    seed_cached_event(
        &harness.cache,
        &harness.app.id,
        "my-cache-1",
        "should-not-send",
    )
    .await;
    seed_cached_event(
        &harness.cache,
        &harness.app.id,
        "private-user-cache-1",
        "should-not-send",
    )
    .await;

    let mut client = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;

    client
        .send_prefixed("subscribe", json!({ "channel": "my-cache-1" }))
        .await;
    let sub_public = client.recv().await.expect("public subscription_succeeded");
    assert_eq!(
        sub_public["event"].as_str(),
        Some("sockudo_internal:subscription_succeeded")
    );
    assert_eq!(sub_public["channel"].as_str(), Some("my-cache-1"));

    let private_auth = sign_channel_auth(
        &harness.app,
        &client.socket_id,
        "private-user-cache-1",
        None,
    );
    client
        .send_prefixed(
            "subscribe",
            json!({
                "channel": "private-user-cache-1",
                "auth": private_auth,
            }),
        )
        .await;
    let sub_private = client.recv().await.expect("private subscription_succeeded");
    assert_eq!(
        sub_private["event"].as_str(),
        Some("sockudo_internal:subscription_succeeded")
    );
    assert_eq!(
        sub_private["channel"].as_str(),
        Some("private-user-cache-1")
    );

    // Next frame after ping must be pong — no secret-update and no cache_miss.
    client.send_prefixed("ping", json!({})).await;
    let next = client.recv().await.expect("pong");
    assert_eq!(
        next["event"].as_str(),
        Some("sockudo:pong"),
        "non-cache channel with mid-name 'cache-' must not emit cache event, got {next:?}"
    );
    client.assert_alive().await;
}

#[cfg(feature = "live-objects")]
#[tokio::test]
async fn live_objects_ws_writes_allowed_on_private_and_presence_cache_channels_only() {
    let policy = AppPolicy {
        features: AppFeaturesPolicy {
            enable_client_messages: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let harness = build_harness(policy).await;
    let mut client = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;

    // Allowed channels: private-cache-* and presence-cache-*
    for (idx, (channel, channel_data)) in [
        ("private-cache-obj", None),
        (
            "presence-cache-obj",
            Some(r#"{"user_id":"alice","user_info":{"name":"Alice"}}"#),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let auth = sign_channel_auth(&harness.app, &client.socket_id, channel, channel_data);
        let mut sub_payload = json!({
            "channel": channel,
            "auth": auth,
        });
        if let Some(data) = channel_data {
            sub_payload["channel_data"] = Value::from(data);
        }
        client.send_prefixed("subscribe", sub_payload).await;
        let _sub = client
            .recv_matching(|f| {
                f["event"].as_str() == Some("sockudo_internal:subscription_succeeded")
            })
            .await;
        let _miss = client
            .recv_matching(|f| f["event"].as_str() == Some("sockudo:cache_miss"))
            .await;

        let req_id = format!("req-allow-{idx}");
        client
            .send_frame(json!({
                "event": sockudo_protocol::constants::EVENT_OBJECT,
                "channel": channel,
                "data": {
                    "requestId": req_id,
                    "operations": [{ "path": "score", "counterCreate": { "count": 1 } }]
                }
            }))
            .await;

        let ack = client
            .recv_matching(|f| {
                f["event"].as_str() == Some(sockudo_protocol::constants::EVENT_OBJECT_ACK)
            })
            .await;
        let ack_data = parse_data_json(&ack);
        assert!(
            ack_data.get("error").is_none(),
            "expected LiveObjects write to succeed on {channel}, got {ack:?}"
        );
    }

    // Rejected channels: public cache-* and private-encrypted-cache-*
    for (idx, (channel, needs_auth)) in
        [("cache-obj", false), ("private-encrypted-cache-obj", true)]
            .into_iter()
            .enumerate()
    {
        let mut sub_payload = json!({ "channel": channel });
        if needs_auth {
            let auth = sign_channel_auth(&harness.app, &client.socket_id, channel, None);
            sub_payload["auth"] = Value::from(auth.as_str());
        }
        client.send_prefixed("subscribe", sub_payload).await;
        let _sub = client
            .recv_matching(|f| {
                f["event"].as_str() == Some("sockudo_internal:subscription_succeeded")
            })
            .await;
        let _miss = client
            .recv_matching(|f| f["event"].as_str() == Some("sockudo:cache_miss"))
            .await;

        let req_id = format!("req-deny-{idx}");
        client
            .send_frame(json!({
                "event": sockudo_protocol::constants::EVENT_OBJECT,
                "channel": channel,
                "data": {
                    "requestId": req_id,
                    "operations": [{ "path": "score", "counterCreate": { "count": 1 } }]
                }
            }))
            .await;

        let ack = client
            .recv_matching(|f| {
                f["event"].as_str() == Some(sockudo_protocol::constants::EVENT_OBJECT_ACK)
            })
            .await;
        let ack_data = parse_data_json(&ack);
        assert_eq!(
            ack_data["error"]["code"].as_u64(),
            Some(403),
            "expected 403 LiveObjects rejection on {channel}, got {ack:?}"
        );
    }
}
