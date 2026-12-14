//! Wire-level tests for channel-scoped subscribe error frames and connection-level fatal errors.
//!
//! Every test drives a real WebSocket through [`ConnectionHandler::handle_socket`] so frames pass
//! through `run_message_loop`, `handle_message`, `send_error`, and V1/V2 wire adaptation.

use crate::mocks::connection_handler_mock::MockCacheManager;
use futures_util::{SinkExt, StreamExt};
use sockudo_adapter::ConnectionManager;
use sockudo_adapter::handler::ConnectionHandler;
use sockudo_adapter::local_adapter::LocalAdapter;
use sockudo_app::memory_app_manager::MemoryAppManager;
use sockudo_core::app::{App, AppManager, AppPolicy};
use sockudo_core::options::ServerOptions;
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
    app: App,
}

fn test_app(id: &str, policy: AppPolicy) -> App {
    App::from_policy(
        id.to_string(),
        format!("{id}-key"),
        format!("{id}-secret"),
        true,
        policy,
    )
}

async fn build_harness(policy: AppPolicy) -> Harness {
    let app = test_app("app", policy);
    let app_manager = Arc::new(MemoryAppManager::new());
    app_manager.create_app(app.clone()).await.unwrap();

    let adapter = Arc::new(LocalAdapter::new());
    adapter.init().await;
    let handler = ConnectionHandler::builder(
        app_manager as Arc<dyn AppManager + Send + Sync>,
        adapter.clone() as Arc<dyn ConnectionManager + Send + Sync>,
        Arc::new(MockCacheManager::new()),
        ServerOptions::default(),
    )
    .local_adapter(adapter)
    .build();

    Harness { handler, app }
}

struct Client {
    ws: TestClient,
    prefix: &'static str,
}

fn prefix_for(version: ProtocolVersion) -> &'static str {
    match version {
        ProtocolVersion::V1 => "pusher",
        ProtocolVersion::V2 => "sockudo",
    }
}

async fn open_socket(
    handler: &ConnectionHandler,
    app: &App,
    version: ProtocolVersion,
    origin: Option<String>,
) -> TestClient {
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
                origin,
                version,
                WireFormat::Json,
                true,
                AppendMode::Full,
                None,
            )
            .await;
    });

    ws
}

async fn connect(handler: &ConnectionHandler, app: &App, version: ProtocolVersion) -> Client {
    let ws = open_socket(handler, app, version, None).await;
    let mut client = Client {
        ws,
        prefix: prefix_for(version),
    };
    let established = client.recv().await.expect("connection_established");
    assert_eq!(
        established["event"].as_str(),
        Some(format!("{}:connection_established", client.prefix).as_str()),
        "expected connection_established, got {established:?}"
    );
    client
}

fn error_code(frame: &Value) -> Option<u64> {
    let data = frame.get("data")?;
    if let Some(raw) = data.as_str() {
        let parsed: Value = sonic_rs::from_str(raw).ok()?;
        return parsed.get("code").and_then(Value::as_u64);
    }
    data.get("code").and_then(Value::as_u64)
}

impl Client {
    async fn send_prefixed(&mut self, event: &str, data: Value) {
        let frame = json!({
            "event": format!("{}:{event}", self.prefix),
            "data": data,
        })
        .to_string();
        self.ws
            .send(Message::Text(bytes::Bytes::from(frame)))
            .await
            .unwrap();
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

    async fn assert_alive(&mut self) {
        self.send_prefixed("ping", json!({})).await;
        let frame = self.recv().await.expect("pong after ping");
        assert_eq!(
            frame["event"].as_str(),
            Some(format!("{}:pong", self.prefix).as_str()),
            "expected pong, got {frame:?}"
        );
    }
}

#[tokio::test]
async fn rejected_private_and_presence_subscribe_includes_channel_and_keeps_connection_open() {
    let harness = build_harness(AppPolicy::default()).await;

    for version in [ProtocolVersion::V1, ProtocolVersion::V2] {
        let expected_event = format!("{}:error", prefix_for(version));
        let mut client = connect(&harness.handler, &harness.app, version).await;

        let cases = [
            (
                "private-phone-user-42",
                json!({ "channel": "private-phone-user-42" }),
            ),
            (
                "private-phone-user-42",
                json!({ "channel": "private-phone-user-42", "auth": "app-key:deadbeef" }),
            ),
            (
                "presence-room-1",
                json!({
                    "channel": "presence-room-1",
                    "auth": "app-key:deadbeef",
                    "channel_data": "{\"user_id\":\"u1\"}"
                }),
            ),
        ];

        for (channel, data) in cases {
            client.send_prefixed("subscribe", data).await;
            let frame = client
                .recv()
                .await
                .unwrap_or_else(|| panic!("{version:?} {channel}: expected error frame"));

            assert_eq!(
                frame["event"].as_str(),
                Some(expected_event.as_str()),
                "{version:?} {channel}: got {frame:?}"
            );
            assert_eq!(
                frame["channel"].as_str(),
                Some(channel),
                "{version:?} {channel}: expected channel on error frame, got {frame:?}"
            );
            assert_eq!(
                error_code(&frame),
                Some(4009),
                "{version:?} {channel}: expected code 4009, got {frame:?}"
            );
        }

        client.assert_alive().await;
    }
}

#[tokio::test]
async fn subscribe_parse_error_after_channel_extraction_includes_channel() {
    let harness = build_harness(AppPolicy::default()).await;

    for version in [ProtocolVersion::V1, ProtocolVersion::V2] {
        let expected_event = format!("{}:error", prefix_for(version));
        let mut client = connect(&harness.handler, &harness.app, version).await;

        let channel = "private-phone-user-42";
        let object_payload = json!({
            "channel": channel,
            "rewind": "not-a-valid-rewind",
        });
        let string_payload = Value::from(object_payload.to_string().as_str());

        for payload in [object_payload, string_payload] {
            client.send_prefixed("subscribe", payload).await;
            let frame = client
                .recv()
                .await
                .unwrap_or_else(|| panic!("{version:?}: expected error frame"));

            assert_eq!(
                frame["event"].as_str(),
                Some(expected_event.as_str()),
                "{version:?}: got {frame:?}"
            );
            assert_eq!(
                frame["channel"].as_str(),
                Some(channel),
                "{version:?}: expected channel on subscribe parse error, got {frame:?}"
            );
            assert_eq!(
                error_code(&frame),
                Some(4000),
                "{version:?}: expected code 4000, got {frame:?}"
            );
        }

        client.assert_alive().await;
    }
}

#[tokio::test]
async fn subscribe_error_omits_empty_and_oversized_channel_names() {
    let harness = build_harness(AppPolicy::default()).await;
    let oversized_channel = "a".repeat(250);

    for version in [ProtocolVersion::V1, ProtocolVersion::V2] {
        let expected_event = format!("{}:error", prefix_for(version));
        let mut client = connect(&harness.handler, &harness.app, version).await;

        let cases = [
            (
                json!({ "channel": "", "rewind": "not-a-valid-rewind" }),
                4000_u64,
            ),
            (json!({ "channel": oversized_channel }), 4300_u64),
        ];

        for (payload, expected_code) in cases {
            client.send_prefixed("subscribe", payload).await;
            let frame = client
                .recv()
                .await
                .unwrap_or_else(|| panic!("{version:?}: expected error frame"));

            assert_eq!(
                frame["event"].as_str(),
                Some(expected_event.as_str()),
                "{version:?}: got {frame:?}"
            );
            assert!(
                frame.get("channel").is_none(),
                "{version:?}: empty/oversized channel must be omitted, got {frame:?}"
            );
            assert_eq!(
                error_code(&frame),
                Some(expected_code),
                "{version:?}: got {frame:?}"
            );
        }

        client.assert_alive().await;
    }
}

#[tokio::test]
async fn fatal_connection_4009_omits_channel_and_closes_socket() {
    let mut policy = AppPolicy::default();
    policy.channels.allowed_origins = Some(vec!["https://allowed.example".to_string()]);
    let harness = build_harness(policy).await;

    for version in [ProtocolVersion::V1, ProtocolVersion::V2] {
        let mut ws = open_socket(
            &harness.handler,
            &harness.app,
            version,
            Some("https://evil.example".to_string()),
        )
        .await;

        let mut saw_error = false;
        let mut close_code = None;

        for _ in 0..4 {
            match timeout(Duration::from_secs(2), ws.next()).await {
                Ok(Some(Ok(Message::Text(text)))) => {
                    let frame: Value = sonic_rs::from_slice(text.as_ref()).unwrap();
                    assert!(
                        frame.get("channel").is_none(),
                        "{version:?}: fatal connection 4009 must omit channel, got {frame:?}"
                    );
                    assert_eq!(
                        error_code(&frame),
                        Some(4009),
                        "{version:?}: expected code 4009, got {frame:?}"
                    );
                    saw_error = true;
                }
                Ok(Some(Ok(Message::Close(Some(close))))) => {
                    close_code = Some(close.code);
                    break;
                }
                Ok(Some(Ok(Message::Close(None))) | None) => break,
                Ok(Some(Ok(_))) => {}
                Ok(Some(Err(error))) => panic!("{version:?}: receive error: {error:?}"),
                Err(error) => {
                    panic!("{version:?}: timed out waiting for fatal 4009 close: {error:?}")
                }
            }
        }

        assert!(saw_error, "{version:?}: expected error frame before close");
        assert_eq!(
            close_code,
            Some(4009),
            "{version:?}: expected WebSocket close code 4009"
        );
    }
}
