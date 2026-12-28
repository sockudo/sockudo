use crate::mocks::connection_handler_mock::create_test_connection_handler;
use sockudo_adapter::handler::types::SubscriptionRequest;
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
        assert!(
            matches!(result, Err(Error::Auth(_))),
            "expected Err(Error::Auth) for missing auth on {channel}, got {result:?}"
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
        assert!(
            matches!(result, Err(Error::Auth(_))),
            "expected Err(Error::Auth) for invalid signature on {channel}, got {result:?}"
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
        assert!(
            matches!(
                handler
                    .verify_channel_authentication(&app_config, &socket_id, &missing_auth)
                    .await,
                Err(Error::Auth(_))
            ),
            "missing auth must be rejected for {channel}"
        );

        let bogus_auth = meta_sub_request(channel, Some("app-key:bogus".to_string()), None);
        assert!(
            matches!(
                handler
                    .verify_channel_authentication(&app_config, &socket_id, &bogus_auth)
                    .await,
                Err(Error::Auth(_))
            ),
            "bogus auth must be rejected for {channel}"
        );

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
            .await,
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
