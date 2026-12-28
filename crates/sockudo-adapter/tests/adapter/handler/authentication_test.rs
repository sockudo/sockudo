use crate::mocks::connection_handler_mock::create_test_connection_handler;
use sockudo_adapter::handler::types::SubscriptionRequest;
use sockudo_core::app::App;
use sockudo_core::error::Error;
use sockudo_core::token::Token;
use sockudo_core::websocket::SocketId;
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
