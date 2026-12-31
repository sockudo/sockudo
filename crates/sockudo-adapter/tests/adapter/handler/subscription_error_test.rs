//! Wire-level tests for channel-scoped subscribe error frames and connection-level fatal errors.
//!
//! Every test drives a real WebSocket through [`ConnectionHandler::handle_socket`] so frames pass
//! through `run_message_loop`, `handle_message`, `send_error`, and V1/V2 wire adaptation.

use crate::mocks::connection_handler_mock::{MockCacheManager, MockMetricsInterface};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use sockudo_adapter::ConnectionManager;
use sockudo_adapter::handler::ConnectionHandler;
use sockudo_adapter::local_adapter::LocalAdapter;
use sockudo_app::memory_app_manager::MemoryAppManager;
use sockudo_core::app::{App, AppHistoryConfig, AppManager, AppPolicy, ChannelNamespace};
use sockudo_core::cache::CacheManager;
use sockudo_core::error::{Error, Result};
use sockudo_core::history::{
    HistoryAppendRecord, HistoryPage, HistoryReadRequest, HistoryRetentionStats, HistoryStore,
    HistoryWriteReservation,
};
use sockudo_core::metrics::MetricsInterface;
use sockudo_core::options::ServerOptions;
use sockudo_core::token::Token;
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
    adapter: Arc<LocalAdapter>,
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
    build_harness_with_metrics(policy, None).await
}

async fn build_harness_with_metrics(
    policy: AppPolicy,
    metrics: Option<Arc<dyn MetricsInterface + Send + Sync>>,
) -> Harness {
    build_harness_with_deps(policy, Arc::new(MockCacheManager::new()), None, metrics).await
}

async fn build_harness_with_deps(
    policy: AppPolicy,
    cache: Arc<dyn CacheManager + Send + Sync>,
    history_store: Option<Arc<dyn HistoryStore + Send + Sync>>,
    metrics: Option<Arc<dyn MetricsInterface + Send + Sync>>,
) -> Harness {
    let app = test_app("app", policy);
    let app_manager = Arc::new(MemoryAppManager::new());
    app_manager.create_app(app.clone()).await.unwrap();

    let adapter = Arc::new(LocalAdapter::new());
    adapter.init().await;
    let mut builder = ConnectionHandler::builder(
        app_manager as Arc<dyn AppManager + Send + Sync>,
        adapter.clone() as Arc<dyn ConnectionManager + Send + Sync>,
        cache,
        ServerOptions::default(),
    )
    .local_adapter(adapter.clone());
    if let Some(history_store) = history_store {
        builder = builder.history_store(history_store);
    }
    if let Some(metrics) = metrics {
        builder = builder.metrics(metrics);
    }

    Harness {
        handler: builder.build(),
        adapter,
        app,
    }
}

struct FailingCacheManager;

#[async_trait]
impl CacheManager for FailingCacheManager {
    async fn has(&self, _key: &str) -> Result<bool> {
        Ok(false)
    }
    async fn get(&self, _key: &str) -> Result<Option<String>> {
        Err(Error::Cache("simulated cache outage".into()))
    }
    async fn set(&self, _key: &str, _value: &str, _ttl_seconds: u64) -> Result<()> {
        Ok(())
    }
    async fn remove(&self, _key: &str) -> Result<()> {
        Ok(())
    }
    async fn disconnect(&self) -> Result<()> {
        Ok(())
    }
    async fn ttl(&self, _key: &str) -> Result<Option<std::time::Duration>> {
        Ok(None)
    }
    async fn check_health(&self) -> Result<()> {
        Ok(())
    }
}

struct FailingHistoryStore;

#[async_trait]
impl HistoryStore for FailingHistoryStore {
    async fn reserve_publish_position(
        &self,
        _app_id: &str,
        _channel: &str,
    ) -> Result<HistoryWriteReservation> {
        Err(Error::Internal("simulated history outage".into()))
    }
    async fn append(&self, _record: HistoryAppendRecord) -> Result<()> {
        Err(Error::Internal("simulated history outage".into()))
    }
    async fn read_page(&self, _request: HistoryReadRequest) -> Result<HistoryPage> {
        Err(Error::Internal("simulated history outage".into()))
    }
    async fn channel_head(&self, _app_id: &str, _channel: &str) -> Result<HistoryRetentionStats> {
        Err(Error::Internal("simulated history outage".into()))
    }
}

struct Client {
    ws: TestClient,
    prefix: &'static str,
    socket_id: String,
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
        socket_id: String::new(),
    };
    let established = client.recv().await.expect("connection_established");
    assert_eq!(
        established["event"].as_str(),
        Some(format!("{}:connection_established", client.prefix).as_str()),
        "expected connection_established, got {established:?}"
    );
    client.socket_id = parse_data_json(&established)["socket_id"]
        .as_str()
        .expect("socket_id in connection_established")
        .to_string();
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
    async fn expect_subscribe_error(&mut self, data: Value, expected_code: u64, context: &str) {
        self.send_prefixed("subscribe", data).await;
        let frame = self
            .recv()
            .await
            .unwrap_or_else(|| panic!("{context}: expected error frame"));
        assert_eq!(
            error_code(&frame),
            Some(expected_code),
            "{context}: unexpected error frame {frame:?}"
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
    let metrics = Arc::new(MockMetricsInterface::new());
    let harness = build_harness_with_metrics(
        AppPolicy::default(),
        Some(metrics.clone() as Arc<dyn MetricsInterface + Send + Sync>),
    )
    .await;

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

        client
            .expect_subscribe_error(json!({}), 4000, "missing channel field")
            .await;

        client.assert_alive().await;
    }

    assert!(
        metrics.connection_errors().is_empty(),
        "subscribe parse errors must not increment connection_errors_total"
    );
    assert_eq!(
        metrics.channel_subscription_errors(),
        vec![
            (
                "app".to_string(),
                "private".to_string(),
                "validation_failed".to_string(),
            ),
            (
                "app".to_string(),
                "private".to_string(),
                "validation_failed".to_string(),
            ),
            (
                "app".to_string(),
                "unknown".to_string(),
                "validation_failed".to_string(),
            ),
            (
                "app".to_string(),
                "private".to_string(),
                "validation_failed".to_string(),
            ),
            (
                "app".to_string(),
                "private".to_string(),
                "validation_failed".to_string(),
            ),
            (
                "app".to_string(),
                "unknown".to_string(),
                "validation_failed".to_string(),
            ),
        ]
    );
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

#[tokio::test]
async fn rejected_subscriptions_record_channel_subscription_error_metric() {
    let metrics = Arc::new(MockMetricsInterface::new());
    let mut policy = AppPolicy::default();
    policy.channels.channel_namespaces = Some(vec![ChannelNamespace {
        name: "restricted".to_string(),
        allow_subscribe_for_client: Some(false),
        ..ChannelNamespace::default()
    }]);
    let harness = build_harness_with_metrics(
        policy,
        Some(metrics.clone() as Arc<dyn MetricsInterface + Send + Sync>),
    )
    .await;

    let mut v1_client = connect(&harness.handler, &harness.app, ProtocolVersion::V1).await;
    let bad_presence_auth = sign_channel_auth(
        &harness.app,
        &v1_client.socket_id,
        "presence-room",
        Some("not-json"),
    );
    let missing_user_id_auth = sign_channel_auth(
        &harness.app,
        &v1_client.socket_id,
        "presence-room",
        Some("{}"),
    );

    let v1_cases = [
        (
            "missing auth",
            json!({ "channel": "private-room" }),
            4009_u64,
        ),
        (
            "invalid signature",
            json!({ "channel": "private-room", "auth": "app-key:deadbeef" }),
            4009_u64,
        ),
        (
            "presence validation",
            json!({
                "channel": "presence-room",
                "auth": bad_presence_auth,
                "channel_data": "not-json"
            }),
            4000_u64,
        ),
        (
            "execute_subscription failure",
            json!({
                "channel": "presence-room",
                "auth": missing_user_id_auth,
                "channel_data": "{}"
            }),
            4300_u64,
        ),
    ];

    for (context, payload, expected_code) in v1_cases {
        v1_client
            .expect_subscribe_error(payload, expected_code, context)
            .await;
    }

    let mut v2_client = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    v2_client
        .expect_subscribe_error(
            json!({ "channel": "restricted:room" }),
            4009,
            "v2 namespace denial",
        )
        .await;

    assert!(
        metrics.channel_subscriptions().is_empty(),
        "rejected subscriptions must not increment channel_subscriptions_total"
    );
    assert!(
        metrics.connection_errors().is_empty(),
        "subscription rejections must not increment connection_errors_total"
    );
    assert_eq!(
        metrics.channel_subscription_errors(),
        vec![
            (
                "app".to_string(),
                "private".to_string(),
                "authentication_required".to_string(),
            ),
            (
                "app".to_string(),
                "private".to_string(),
                "authentication_failed".to_string(),
            ),
            (
                "app".to_string(),
                "presence".to_string(),
                "validation_failed".to_string(),
            ),
            (
                "app".to_string(),
                "presence".to_string(),
                "subscription_failed".to_string(),
            ),
            (
                "app".to_string(),
                "public".to_string(),
                "authorization_denied".to_string(),
            ),
        ]
    );
}

#[tokio::test]
async fn post_subscription_cache_failure_does_not_count_as_rejected_subscription() {
    let metrics = Arc::new(MockMetricsInterface::new());
    let harness = build_harness_with_deps(
        AppPolicy::default(),
        Arc::new(FailingCacheManager),
        None,
        Some(metrics.clone() as Arc<dyn MetricsInterface + Send + Sync>),
    )
    .await;

    let mut client = connect(&harness.handler, &harness.app, ProtocolVersion::V1).await;
    client
        .send_prefixed("subscribe", json!({ "channel": "cache-prices" }))
        .await;

    let succeeded = client
        .recv()
        .await
        .expect("expected subscription_succeeded");
    assert_eq!(
        succeeded["event"].as_str(),
        Some("pusher_internal:subscription_succeeded")
    );
    assert_eq!(succeeded["channel"].as_str(), Some("cache-prices"));

    let cache_miss = client.recv().await.expect("expected cache_miss fallback");
    assert_eq!(cache_miss["event"].as_str(), Some("pusher:cache_miss"));
    assert_eq!(cache_miss["channel"].as_str(), Some("cache-prices"));

    let err_frame = client.recv().await.expect("expected post-ack error frame");
    assert_eq!(err_frame["event"].as_str(), Some("pusher:error"));
    assert_eq!(err_frame["channel"].as_str(), Some("cache-prices"));
    assert_eq!(error_code(&err_frame), Some(4000));

    assert_eq!(
        harness
            .adapter
            .get_channel_socket_count("app", "cache-prices")
            .await,
        1
    );
    assert_eq!(
        metrics.channel_subscriptions(),
        vec![("app".to_string(), "cache".to_string())]
    );
    assert!(
        metrics.channel_subscription_errors().is_empty(),
        "post-acceptance cache failures must not increment channel_subscription_errors_total"
    );
    assert!(metrics.connection_errors().is_empty());
}

#[tokio::test]
async fn post_join_history_head_failure_does_not_count_as_rejected_subscription() {
    let metrics = Arc::new(MockMetricsInterface::new());
    let policy = AppPolicy {
        history: Some(AppHistoryConfig {
            enabled: Some(true),
            ..Default::default()
        }),
        ..Default::default()
    };
    let harness = build_harness_with_deps(
        policy,
        Arc::new(MockCacheManager::new()),
        Some(Arc::new(FailingHistoryStore)),
        Some(metrics.clone() as Arc<dyn MetricsInterface + Send + Sync>),
    )
    .await;

    let mut client = connect(&harness.handler, &harness.app, ProtocolVersion::V2).await;
    client
        .expect_subscribe_error(
            json!({ "channel": "news" }),
            4000,
            "history channel_head failure after join",
        )
        .await;

    assert_eq!(
        metrics.channel_subscriptions(),
        vec![("app".to_string(), "public".to_string())]
    );
    assert!(
        metrics.channel_subscription_errors().is_empty(),
        "post-join history head failure must not increment channel_subscription_errors_total"
    );
    assert!(metrics.connection_errors().is_empty());
}
