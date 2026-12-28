use crate::mocks::connection_handler_mock::create_test_connection_handler;
use sockudo_adapter::handler::types::SubscriptionRequest;
use sockudo_core::app::App;
use sockudo_core::error::Error;
use sockudo_core::websocket::SocketId;
use sockudo_protocol::messages::{MessageData, PusherMessage};
use sonic_rs::json;

#[tokio::test]
async fn test_verify_channel_authentication_public_channel() {
    let (handler, _app_manager) = create_test_connection_handler();
    let app_config = App::default();
    let socket_id = SocketId::new();

    let request = SubscriptionRequest {
        channel: "public-channel".to_string(),
        auth: None,
        channel_data: None,
        #[cfg(feature = "tag-filtering")]
        tags_filter: None,
        #[cfg(feature = "tag-filtering")]
        predicate: None,
        #[cfg(feature = "delta")]
        delta: None,
        rewind: None,
        event_name_filter: None,
        annotation_subscribe: false,
    };

    let result = handler
        .verify_channel_authentication(&app_config, &socket_id, &request)
        .await;
    assert!(result.is_ok());
    assert!(result.unwrap());
}

#[tokio::test]
async fn test_verify_channel_authentication_private_channel_no_auth() {
    let (handler, _app_manager) = create_test_connection_handler();
    let app_config = App::default();
    let socket_id = SocketId::new();

    let request = SubscriptionRequest {
        channel: "private-channel".to_string(),
        auth: None,
        channel_data: None,
        #[cfg(feature = "tag-filtering")]
        tags_filter: None,
        #[cfg(feature = "tag-filtering")]
        predicate: None,
        #[cfg(feature = "delta")]
        delta: None,
        rewind: None,
        event_name_filter: None,
        annotation_subscribe: false,
    };

    let result = handler
        .verify_channel_authentication(&app_config, &socket_id, &request)
        .await;
    assert!(result.is_err());
    match result {
        Err(Error::Auth(_)) => (),
        _ => panic!("Expected AuthError"),
    }
}

#[tokio::test]
async fn test_verify_channel_authentication_private_channel_with_auth() {
    let (handler, _app_manager) = create_test_connection_handler();
    let app_config = App::default();
    let socket_id = SocketId::new();
    let channel = "private-channel".to_string();
    let auth = "test-signature".to_string();

    let _expected_message = PusherMessage {
        channel: Some(channel.clone()),
        event: Some("pusher:subscribe".to_string()),
        data: Some(MessageData::Json(json!({
            "channel": channel,
            "auth": auth.clone(),
            "channel_data": null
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

    let request = SubscriptionRequest {
        channel,
        auth: Some(auth),
        channel_data: None,
        #[cfg(feature = "tag-filtering")]
        tags_filter: None,
        #[cfg(feature = "tag-filtering")]
        predicate: None,
        #[cfg(feature = "delta")]
        delta: None,
        rewind: None,
        event_name_filter: None,
        annotation_subscribe: false,
    };

    let result = handler
        .verify_channel_authentication(&app_config, &socket_id, &request)
        .await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_verify_channel_authentication_presence_channel() {
    let (handler, _app_manager) = create_test_connection_handler();
    let app_config = App::default();
    let socket_id = SocketId::new();
    let channel = "presence-channel".to_string();
    let auth = "test-signature".to_string();
    let channel_data = json!({
        "user_id": "123",
        "user_info": {
            "name": "Test User"
        }
    })
    .to_string();

    let _expected_message = PusherMessage {
        channel: Some(channel.clone()),
        event: Some("pusher:subscribe".to_string()),
        data: Some(MessageData::Json(json!({
            "channel": channel,
            "auth": auth.clone(),
            "channel_data": channel_data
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

    let request = SubscriptionRequest {
        channel,
        auth: Some(auth),
        channel_data: Some(channel_data),
        #[cfg(feature = "tag-filtering")]
        tags_filter: None,
        #[cfg(feature = "tag-filtering")]
        predicate: None,
        #[cfg(feature = "delta")]
        delta: None,
        rewind: None,
        event_name_filter: None,
        annotation_subscribe: false,
    };

    let result = handler
        .verify_channel_authentication(&app_config, &socket_id, &request)
        .await;
    assert!(result.is_ok());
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
            !handler
                .verify_channel_authentication(&app_config, &socket_id, &bogus_auth)
                .await
                .unwrap(),
            "bogus auth must not verify for {channel}"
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
    assert!(
        !handler
            .verify_channel_authentication(&app_config, &socket_id, &cross_channel_request)
            .await
            .unwrap()
    );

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
