#[cfg(test)]
mod client_event_validation_tests {
    use crate::mocks::connection_handler_mock::create_test_connection_handler;
    use sockudo_adapter::handler::types::ClientEventRequest;
    use sockudo_core::app::{App, AppFeaturesPolicy, AppLimitsPolicy, AppPolicy};
    use sockudo_core::websocket::SocketId;
    use sockudo_protocol::messages::MessageData;
    use sonic_rs::json;

    fn setup_test_app() -> App {
        App::from_policy(
            "test-app".to_string(),
            "test-key".to_string(),
            "test-secret".to_string(),
            true,
            AppPolicy {
                limits: AppLimitsPolicy {
                    max_event_name_length: Some(200),
                    max_channel_name_length: Some(200),
                    max_event_payload_in_kb: Some(10),
                    ..Default::default()
                },
                features: AppFeaturesPolicy {
                    enable_client_messages: true,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
    }

    async fn validate(
        handler: &sockudo_adapter::handler::ConnectionHandler,
        app: &App,
        request: &ClientEventRequest,
    ) -> sockudo_core::error::Result<()> {
        let socket_id = SocketId::new();
        handler
            .validate_client_event(&socket_id, app, request)
            .await
    }

    #[tokio::test]
    async fn test_client_event_must_start_with_client_prefix() {
        let (handler, _app_manager) = create_test_connection_handler();
        let app = setup_test_app();

        let request = ClientEventRequest {
            event: "my-event".to_string(), // Missing 'client-' prefix
            channel: "private-channel".to_string(),
            data: json!({"message": "test"}).into(),
        };

        let result = validate(&handler, &app, &request).await;
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(
            err.to_string()
                .contains("Client events must start with 'client-'")
        );
    }

    #[tokio::test]
    async fn test_client_event_cannot_use_pusher_prefix() {
        let (handler, _app_manager) = create_test_connection_handler();
        let app = setup_test_app();

        let request = ClientEventRequest {
            event: "pusher:fake-event".to_string(), // Reserved prefix
            channel: "private-channel".to_string(),
            data: json!({"message": "test"}).into(),
        };

        let result = validate(&handler, &app, &request).await;
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(
            err.to_string()
                .contains("Client events cannot use reserved prefixes")
        );
    }

    #[tokio::test]
    async fn test_client_event_cannot_use_pusher_internal_prefix() {
        let (handler, _app_manager) = create_test_connection_handler();
        let app = setup_test_app();

        let request = ClientEventRequest {
            event: "pusher_internal:fake-event".to_string(), // Reserved prefix
            channel: "private-channel".to_string(),
            data: json!({"message": "test"}).into(),
        };

        let result = validate(&handler, &app, &request).await;
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(
            err.to_string()
                .contains("Client events cannot use reserved prefixes")
        );
    }

    #[tokio::test]
    async fn test_valid_client_event_passes_validation() {
        let (handler, _app_manager) = create_test_connection_handler();
        let app = setup_test_app();

        let request = ClientEventRequest {
            event: "client-typing".to_string(), // Valid client event
            channel: "private-channel".to_string(),
            data: json!({"user": "alice", "status": "typing"}).into(),
        };

        let result = validate(&handler, &app, &request).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_client_events_disabled_for_app() {
        let (handler, _app_manager) = create_test_connection_handler();
        let mut app = setup_test_app();
        app.policy.features.enable_client_messages = false;

        let request = ClientEventRequest {
            event: "client-typing".to_string(),
            channel: "private-channel".to_string(),
            data: json!({"message": "test"}).into(),
        };

        let result = validate(&handler, &app, &request).await;
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(err.to_string().contains("Client events are not enabled"));
    }

    #[tokio::test]
    async fn test_client_event_rejected_on_public_channel() {
        let (handler, _app_manager) = create_test_connection_handler();
        let app = setup_test_app();

        let request = ClientEventRequest {
            event: "client-typing".to_string(),
            channel: "public-channel".to_string(),
            data: json!({"message": "test"}).into(),
        };

        let result = validate(&handler, &app, &request).await;
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(
            err.to_string()
                .contains("Client events can only be sent to private or presence channels")
        );
    }

    #[tokio::test]
    async fn test_client_event_allowed_on_private_channel() {
        let (handler, _app_manager) = create_test_connection_handler();
        let app = setup_test_app();

        let request = ClientEventRequest {
            event: "client-typing".to_string(),
            channel: "private-channel".to_string(),
            data: json!({"message": "test"}).into(),
        };

        let result = validate(&handler, &app, &request).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_client_event_allowed_on_presence_channel() {
        let (handler, _app_manager) = create_test_connection_handler();
        let app = setup_test_app();

        let request = ClientEventRequest {
            event: "client-typing".to_string(),
            channel: "presence-channel".to_string(),
            data: json!({"message": "test"}).into(),
        };

        let result = validate(&handler, &app, &request).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_client_event_channel_type_rules_for_cache_and_encrypted_channels() {
        let (handler, _app_manager) = create_test_connection_handler();
        let app = setup_test_app();

        for allowed_channel in [
            "private-cache-room",
            "presence-cache-lobby",
            "private-user-cache-1",
            "presence-user-cache-1",
        ] {
            let request = ClientEventRequest {
                event: "client-typing".to_string(),
                channel: allowed_channel.to_string(),
                data: json!({"message": "test"}).into(),
            };
            assert!(
                validate(&handler, &app, &request).await.is_ok(),
                "expected client event allowed on {allowed_channel}"
            );
        }

        for rejected_channel in [
            "cache-prices",
            "my-cache-1",
            "private-encrypted-chat",
            "private-encrypted-cache-secret",
        ] {
            let request = ClientEventRequest {
                event: "client-typing".to_string(),
                channel: rejected_channel.to_string(),
                data: json!({"message": "test"}).into(),
            };
            assert!(
                validate(&handler, &app, &request).await.is_err(),
                "expected client event rejected on {rejected_channel}"
            );
        }
    }

    #[tokio::test]
    async fn test_client_event_name_length_limit() {
        let (handler, _app_manager) = create_test_connection_handler();
        let mut app = setup_test_app();
        app.policy.limits.max_event_name_length = Some(20);

        let request = ClientEventRequest {
            event: "client-this-is-a-very-long-event-name-that-exceeds-limit".to_string(),
            channel: "private-channel".to_string(),
            data: json!({"message": "test"}).into(),
        };

        let result = validate(&handler, &app, &request).await;
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(err.to_string().contains("exceeds maximum length"));
    }

    #[tokio::test]
    async fn test_client_event_payload_size_limit() {
        let (handler, _app_manager) = create_test_connection_handler();
        let mut app = setup_test_app();
        app.policy.limits.max_event_payload_in_kb = Some(1); // 1KB limit

        // Create a large payload over 1KB
        let large_data = "x".repeat(2000); // 2000 bytes > 1KB
        let request = ClientEventRequest {
            event: "client-typing".to_string(),
            channel: "private-channel".to_string(),
            data: json!({"message": large_data}).into(),
        };

        let result = validate(&handler, &app, &request).await;
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(err.to_string().contains("exceeds limit"));
    }

    #[tokio::test]
    async fn test_binary_client_event_payload_size_limit_uses_raw_bytes() {
        let (handler, _app_manager) = create_test_connection_handler();
        let mut app = setup_test_app();
        app.policy.limits.max_event_payload_in_kb = Some(1);
        let request = ClientEventRequest {
            event: "client-binary".to_string(),
            channel: "private-channel".to_string(),
            data: MessageData::Binary(vec![0; 1025]),
        };

        let error = validate(&handler, &app, &request).await.unwrap_err();
        assert!(error.to_string().contains("1025 bytes"));
    }

    #[tokio::test]
    async fn test_client_event_channel_name_length_limit() {
        let (handler, _app_manager) = create_test_connection_handler();
        let mut app = setup_test_app();
        app.policy.limits.max_channel_name_length = Some(20);

        let request = ClientEventRequest {
            event: "client-typing".to_string(),
            channel: "private-this-is-a-very-long-channel-name-that-exceeds-limit".to_string(),
            data: json!({"message": "test"}).into(),
        };

        let result = validate(&handler, &app, &request).await;
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(err.to_string().contains("exceeds maximum length"));
    }

    #[tokio::test]
    async fn test_client_event_with_special_prefixes_variations() {
        let (handler, _app_manager) = create_test_connection_handler();
        let app = setup_test_app();

        // Test variations of reserved prefixes that should be blocked
        let reserved_prefixes = vec![
            "pusher:",
            "pusher:ping",
            "pusher:pong",
            "pusher:error",
            "pusher:connection_established",
            "pusher:subscribe",
            "pusher:unsubscribe",
            "pusher:cache_miss",
            "pusher:signin_success",
            "pusher_internal:",
            "pusher_internal:subscription_succeeded",
            "pusher_internal:member_added",
            "pusher_internal:member_removed",
            "pusher_internal:subscription_count",
        ];

        for event_name in reserved_prefixes {
            let request = ClientEventRequest {
                event: event_name.to_string(),
                channel: "private-channel".to_string(),
                data: json!({"message": "test"}).into(),
            };

            let result = validate(&handler, &app, &request).await;
            assert!(
                result.is_err(),
                "Event '{}' should have been rejected but wasn't",
                event_name
            );

            let err = result.unwrap_err();
            assert!(
                err.to_string().contains("reserved prefix"),
                "Error message for '{}' should mention reserved prefix",
                event_name
            );
        }
    }

    #[tokio::test]
    async fn test_client_event_validation_edge_cases() {
        let (handler, _app_manager) = create_test_connection_handler();
        let app = setup_test_app();

        // Test event that starts with 'client-pusher:' (should pass after prefix check)
        let request = ClientEventRequest {
            event: "client-pusher:custom".to_string(),
            channel: "private-channel".to_string(),
            data: json!({"message": "test"}).into(),
        };
        assert!(validate(&handler, &app, &request).await.is_ok());

        // Test event that starts with 'client-pusher_internal:' (should pass after prefix check)
        let request = ClientEventRequest {
            event: "client-pusher_internal:custom".to_string(),
            channel: "private-channel".to_string(),
            data: json!({"message": "test"}).into(),
        };
        assert!(validate(&handler, &app, &request).await.is_ok());

        // Test empty event name
        let request = ClientEventRequest {
            event: "".to_string(),
            channel: "private-channel".to_string(),
            data: json!({"message": "test"}).into(),
        };
        assert!(validate(&handler, &app, &request).await.is_err());

        // Test with only 'client-' prefix (should pass)
        let request = ClientEventRequest {
            event: "client-".to_string(),
            channel: "private-channel".to_string(),
            data: json!({"message": "test"}).into(),
        };
        assert!(validate(&handler, &app, &request).await.is_ok());
    }

    #[tokio::test]
    async fn test_client_event_enforces_namespace_publish_policy() {
        use sockudo_core::app::ChannelNamespace;

        let (handler, _app_manager) = create_test_connection_handler();
        let mut app = setup_test_app();
        app.policy.channels.channel_namespaces = Some(vec![ChannelNamespace {
            name: "readonly".to_string(),
            allow_publish_for_client: Some(false),
            ..Default::default()
        }]);

        let blocked = ClientEventRequest {
            event: "client-msg".to_string(),
            channel: "private-readonly:room".to_string(),
            data: json!({"message": "test"}).into(),
        };
        let err = validate(&handler, &app, &blocked).await.unwrap_err();
        assert!(
            err.to_string().contains("does not allow client publishes"),
            "unexpected error: {err}"
        );
    }
}
