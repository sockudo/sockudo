use crate::mocks::connection_handler_mock::create_test_connection_handler;
use sockudo_adapter::handler::types::{SubscriptionError, SubscriptionRequest};
use sockudo_core::app::App;
use sockudo_core::error::Error;
use sockudo_core::token::Token;
use sockudo_core::websocket::SocketId;
use sockudo_protocol::messages::{MessageData, PusherMessage};
use sonic_rs::json;

fn sign_channel_auth(
    app_config: &App,
    socket_id: &SocketId,
    channel: &str,
    channel_data: Option<&str>,
) -> String {
    let token = Token::new(app_config.key.clone(), app_config.secret.clone());
    let data = match channel_data {
        Some(data) if channel.starts_with("presence-") && !data.is_empty() => {
            format!("{socket_id}:{channel}:{data}")
        }
        _ => format!("{socket_id}:{channel}"),
    };
    format!("{}:{}", app_config.key, token.sign(&data))
}

fn make_request(
    channel: &str,
    auth: Option<String>,
    channel_data: Option<String>,
) -> SubscriptionRequest {
    SubscriptionRequest {
        channel: channel.to_string(),
        auth,
        channel_data,
        #[cfg(feature = "tag-filtering")]
        tags_filter: None,
        #[cfg(feature = "tag-filtering")]
        predicate: None,
        #[cfg(feature = "delta")]
        delta: None,
        rewind: None,
        event_name_filter: None,
        annotation_subscribe: false,
    }
}

#[tokio::test]
async fn test_verify_channel_authentication_public_channel() {
    let (handler, _app_manager) = create_test_connection_handler();
    let app_config = App::default();
    let socket_id = SocketId::new();

    for channel in ["public-channel", "cache-prices", "my-cache-1"] {
        let request = make_request(channel, None, None);
        let result = handler
            .verify_channel_authentication(&app_config, &socket_id, &request)
            .await;
        assert!(
            matches!(result, Ok(true)),
            "expected Ok(true) for {channel}, got {result:?}"
        );
    }
}

#[tokio::test]
async fn test_verify_channel_authentication_private_channel_no_auth() {
    let (handler, _app_manager) = create_test_connection_handler();
    let app_config = App::default();
    let socket_id = SocketId::new();

    for channel in [
        "private-channel",
        "private-cache-secret",
        "private-user-cache-1",
        "private-encrypted-secret",
        "private-encrypted-cache-secret",
        "presence-channel",
        "presence-cache-lobby",
        "presence-user-cache-1",
    ] {
        let request = make_request(channel, None, None);
        let result = handler
            .verify_channel_authentication(&app_config, &socket_id, &request)
            .await;
        let err = result.expect_err(&format!("expected missing-auth error for {channel}"));
        assert_eq!(err.error_type(), "authentication_required");
        assert!(
            matches!(err.into_error(), Error::Auth(_)),
            "expected Err(Error::Auth) for missing auth on {channel}"
        );
    }
}

#[tokio::test]
async fn test_verify_channel_authentication_rejects_invalid_signature_immediately() {
    let (handler, _app_manager) = create_test_connection_handler();
    let app_config = App::default();
    let socket_id = SocketId::new();
    let channel_data = json!({
        "user_id": "123",
        "user_info": { "name": "Test User" }
    })
    .to_string();

    for (channel, data) in [
        ("private-channel", None),
        ("private-cache-secret", None),
        ("private-user-cache-1", None),
        ("private-encrypted-secret", None),
        ("private-encrypted-cache-secret", None),
        ("presence-channel", Some(channel_data.clone())),
        ("presence-cache-lobby", Some(channel_data.clone())),
        ("presence-user-cache-1", Some(channel_data)),
    ] {
        let request = make_request(channel, Some("test-signature".to_string()), data);
        let result = handler
            .verify_channel_authentication(&app_config, &socket_id, &request)
            .await;
        let err = result.expect_err(&format!("expected invalid-signature error for {channel}"));
        assert_eq!(err.error_type(), "authentication_failed");
        assert!(
            matches!(err.into_error(), Error::Auth(_)),
            "expected Err(Error::Auth) for invalid signature on {channel}"
        );
    }
}

#[tokio::test]
async fn test_verify_channel_authentication_private_channel_with_auth() {
    let (handler, _app_manager) = create_test_connection_handler();
    let app_config = App::default();
    let socket_id = SocketId::new();

    for channel in [
        "private-channel",
        "private-cache-secret",
        "private-user-cache-1",
        "private-encrypted-secret",
        "private-encrypted-cache-secret",
    ] {
        let auth = sign_channel_auth(&app_config, &socket_id, channel, None);
        let request = make_request(channel, Some(auth), None);
        let result = handler
            .verify_channel_authentication(&app_config, &socket_id, &request)
            .await;
        assert!(
            matches!(result, Ok(true)),
            "expected Ok(true) for valid signature on {channel}, got {result:?}"
        );
    }
}

#[tokio::test]
async fn test_verify_channel_authentication_presence_channel() {
    let (handler, _app_manager) = create_test_connection_handler();
    let app_config = App::default();
    let socket_id = SocketId::new();
    let channel_data = json!({
        "user_id": "123",
        "user_info": {
            "name": "Test User"
        }
    })
    .to_string();

    for channel in [
        "presence-channel",
        "presence-cache-lobby",
        "presence-user-cache-1",
    ] {
        let auth = sign_channel_auth(&app_config, &socket_id, channel, Some(&channel_data));
        let request = make_request(channel, Some(auth), Some(channel_data.clone()));
        let result = handler
            .verify_channel_authentication(&app_config, &socket_id, &request)
            .await;
        assert!(
            matches!(result, Ok(true)),
            "expected Ok(true) for valid signature on {channel}, got {result:?}"
        );
    }
}

fn meta_sub_request(
    channel: &str,
    auth: Option<String>,
    channel_data: Option<String>,
) -> SubscriptionRequest {
    SubscriptionRequest {
        channel: channel.to_string(),
        auth,
        channel_data,
        #[cfg(feature = "tag-filtering")]
        tags_filter: None,
        #[cfg(feature = "tag-filtering")]
        predicate: None,
        #[cfg(feature = "delta")]
        delta: None,
        rewind: None,
        event_name_filter: None,
        annotation_subscribe: false,
    }
}

fn expected_auth(
    app_config: &App,
    socket_id: &SocketId,
    channel: &str,
    channel_data: Option<&str>,
) -> String {
    let message = PusherMessage {
        channel: Some(channel.to_string()),
        event: Some("pusher:subscribe".to_string()),
        data: Some(MessageData::Json(json!({
            "channel": channel,
            "channel_data": channel_data,
        }))),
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
    sockudo_adapter::channel_manager::ChannelManager::get_expected_signature(
        app_config, socket_id, message,
    )
}

#[tokio::test]
async fn test_verify_channel_authentication_meta_channels_enforce_underlying_auth() {
    let (handler, _app_manager) = create_test_connection_handler();
    let app_config = App::default();
    let socket_id = SocketId::new();

    // Public metachannel requires no HMAC auth.
    let public_meta = meta_sub_request("[meta]public-channel", None, None);
    assert!(
        handler
            .verify_channel_authentication(&app_config, &socket_id, &public_meta)
            .await
            .unwrap()
    );

    // Restricted metachannels without auth must fail with Error::Auth.
    for channel in [
        "[meta]private-room",
        "[meta]presence-room",
        "[meta]private-encrypted-room",
        "[meta]private-cache-room",
        "[meta]presence-cache-room",
    ] {
        let missing_auth = meta_sub_request(channel, None, None);
        let missing_err = handler
            .verify_channel_authentication(&app_config, &socket_id, &missing_auth)
            .await
            .expect_err(&format!("missing auth must be rejected for {channel}"));
        assert_eq!(missing_err.error_type(), "authentication_required");
        assert!(matches!(missing_err.into_error(), Error::Auth(_)));

        let bogus_auth = meta_sub_request(channel, Some("app-key:bogus".to_string()), None);
        let bogus_err = handler
            .verify_channel_authentication(&app_config, &socket_id, &bogus_auth)
            .await
            .expect_err(&format!("bogus auth must be rejected for {channel}"));
        assert_eq!(bogus_err.error_type(), "authentication_failed");
        assert!(matches!(bogus_err.into_error(), Error::Auth(_)));

        let valid_auth = expected_auth(&app_config, &socket_id, channel, None);
        let valid_request = meta_sub_request(channel, Some(valid_auth), None);
        assert!(
            handler
                .verify_channel_authentication(&app_config, &socket_id, &valid_request)
                .await
                .unwrap(),
            "valid auth must verify for {channel}"
        );
    }

    // A signature minted for the raw target channel must not authorize the metachannel.
    let target_only_auth = expected_auth(&app_config, &socket_id, "private-room", None);
    let cross_channel_request =
        meta_sub_request("[meta]private-room", Some(target_only_auth), None);
    assert!(matches!(
        handler
            .verify_channel_authentication(&app_config, &socket_id, &cross_channel_request)
            .await
            .map_err(SubscriptionError::into_error),
        Err(Error::Auth(_))
    ));

    // Presence metachannel also verifies when signed with channel_data.
    let channel_data = json!({ "user_id": "u1" }).to_string();
    let presence_meta_auth = expected_auth(
        &app_config,
        &socket_id,
        "[meta]presence-room",
        Some(&channel_data),
    );
    let presence_meta_req = meta_sub_request(
        "[meta]presence-room",
        Some(presence_meta_auth),
        Some(channel_data),
    );
    assert!(
        handler
            .verify_channel_authentication(&app_config, &socket_id, &presence_meta_req)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn test_verify_channel_authentication_server_to_user_requires_matching_identity() {
    use sockudo_adapter::ConnectionManager;
    use sockudo_adapter::channel_manager::ChannelManager;
    use sockudo_adapter::handler::ConnectionHandler;
    use sockudo_adapter::local_adapter::LocalAdapter;
    use sockudo_app::memory_app_manager::MemoryAppManager;
    use sockudo_core::app::AppManager;
    use sockudo_core::options::ServerOptions;
    use sockudo_core::websocket::{UserInfo, WebSocketBufferConfig};
    use sockudo_protocol::{AppendMode, ProtocolVersion, WireFormat};
    use sockudo_ws::client::WebSocketClient;
    use sockudo_ws::{Config as WsConfig, Http1, WebSocketStream, axum_integration};
    use std::sync::Arc;
    use tokio::net::{TcpListener, TcpStream};

    let (mock_handler, _) = create_test_connection_handler();
    let app_config = App::default();
    let unregistered_socket = SocketId::new();
    let request = make_request("#server-to-user-victim", None, None);
    assert!(
        matches!(
            mock_handler
                .verify_channel_authentication(&app_config, &unregistered_socket, &request)
                .await,
            Err(err) if err.error_type() == "authentication_required"
        ),
        "unregistered socket must be denied on #server-to-user-*"
    );

    let app_manager = Arc::new(MemoryAppManager::new());
    app_manager.create_app(app_config.clone()).await.unwrap();
    let adapter = Arc::new(LocalAdapter::new());
    adapter.init().await;
    let handler = ConnectionHandler::builder(
        app_manager.clone() as Arc<dyn AppManager + Send + Sync>,
        adapter.clone() as Arc<dyn ConnectionManager + Send + Sync>,
        Arc::new(crate::mocks::connection_handler_mock::MockCacheManager::new()),
        ServerOptions::default(),
    )
    .local_adapter(adapter.clone())
    .build();

    for version in [ProtocolVersion::V1, ProtocolVersion::V2] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            sockudo_ws::handshake::server_handshake(&mut stream)
                .await
                .unwrap();
            let ws = axum_integration::WebSocket::from_tcp(stream, WsConfig::default());
            let (mut reader, writer) = ws.split();
            tokio::spawn(async move {
                while let Some(res) = reader.next().await {
                    if res.is_err() {
                        break;
                    }
                }
            });
            writer
        });
        let client_stream = TcpStream::connect(addr).await.unwrap();
        let (_client_ws, _): (WebSocketStream<sockudo_ws::Stream<Http1>>, _) =
            WebSocketClient::<Http1>::new(WsConfig::default())
                .connect(client_stream, &addr.to_string(), "/", None)
                .await
                .unwrap();
        let writer = server.await.unwrap();

        let socket_id = SocketId::new();
        adapter
            .add_socket(
                socket_id,
                writer,
                &app_config.id,
                app_manager.clone() as Arc<dyn AppManager + Send + Sync>,
                WebSocketBufferConfig::default(),
                version,
                WireFormat::Json,
                true,
                AppendMode::Full,
            )
            .await
            .unwrap();

        // Unauthenticated socket must fail closed on both V1 and V2.
        assert!(matches!(
            handler
                .verify_channel_authentication(&app_config, &socket_id, &request)
                .await,
            Err(err) if err.error_type() == "authentication_required"
        ));

        // Direct ChannelManager::subscribe_local with is_authenticated=false must also fail.
        let sub_msg =
            PusherMessage::channel_event("pusher:subscribe", "#server-to-user-victim", json!({}));
        let cm: Arc<dyn ConnectionManager + Send + Sync> = adapter.clone();
        assert!(matches!(
            ChannelManager::subscribe_local(
                &cm,
                &socket_id.to_string(),
                &sub_msg,
                "#server-to-user-victim",
                false,
                &app_config.id,
            )
            .await,
            Err(Error::Auth(_))
        ));

        // Presence-derived user_id fallback without signin/token auth must fail closed.
        let conn = adapter
            .get_connection(&socket_id, &app_config.id)
            .await
            .unwrap();
        conn.inner.lock().await.state.user_id = Some("victim".to_string());
        assert!(matches!(
            handler
                .verify_channel_authentication(&app_config, &socket_id, &request)
                .await,
            Err(err) if err.error_type() == "authentication_required"
        ));

        // Wrong authenticated user must fail closed.
        handler
            .update_connection_with_user_info(
                &socket_id,
                &app_config,
                &UserInfo {
                    id: "attacker".to_string(),
                    watchlist: None,
                    info: Some(json!({ "id": "attacker" })),
                    capabilities: None,
                    meta: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            handler
                .verify_channel_authentication(&app_config, &socket_id, &request)
                .await,
            Err(err) if err.error_type() == "authorization_denied"
        ));

        // Matching authenticated user succeeds without a per-channel HMAC auth signature.
        handler
            .update_connection_with_user_info(
                &socket_id,
                &app_config,
                &UserInfo {
                    id: "victim".to_string(),
                    watchlist: None,
                    info: Some(json!({ "id": "victim" })),
                    capabilities: None,
                    meta: None,
                },
            )
            .await
            .unwrap();
        assert!(
            handler
                .verify_channel_authentication(&app_config, &socket_id, &request)
                .await
                .unwrap()
        );
    }
}
