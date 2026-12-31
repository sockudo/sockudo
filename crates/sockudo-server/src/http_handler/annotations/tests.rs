use super::*;
use crate::http_handler::test_support::*;
use sockudo_core::annotations::{
    AnnotationId, AnnotationProjectionRequest, AnnotationSummary, StoredAnnotationEvent,
    TotalAnnotationSummary,
};
use sockudo_core::version_store::{MemoryVersionStore, VersionStore};
use sockudo_core::versioned_messages::MessageSerial;
use sockudo_core::websocket::ConnectionCapabilities;
use sonic_rs::{JsonValueTrait, json};

#[tokio::test]
async fn annotation_publish_requires_feature_flag() {
    let store = Arc::new(MemoryVersionStore::new());
    let (handler, _adapter, _app_manager) =
        test_versioned_handler_harness_with_annotations(100, store.clone(), false);
    let app = test_app();

    store
        .append_version(test_versioned_record(
            "msg:1",
            "00000000000000000001:test:00000000000000000001",
            10,
            1,
            "hello",
        ))
        .await
        .unwrap();

    let response = match publish_annotation(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: "versioned-room".to_string(),
            message_serial: "msg:1".to_string(),
        }),
        Extension(app),
        State(handler),
        Json(PublishAnnotationRequest {
            annotation_type: "reactions:total.v1".to_string(),
            name: None,
            client_id: None,
            socket_id: None,
            count: None,
            data: None,
            encoding: None,
        }),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected annotations feature-disabled error"),
    };

    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn annotation_publish_requires_channel_policy_flag() {
    let store = Arc::new(MemoryVersionStore::new());
    let handler = test_versioned_handler_with_store(100, store.clone());
    let app = test_app();

    store
        .append_version(test_versioned_record(
            "msg:1",
            "00000000000000000001:test:00000000000000000001",
            10,
            1,
            "hello",
        ))
        .await
        .unwrap();

    let response = match publish_annotation(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: "versioned-room".to_string(),
            message_serial: "msg:1".to_string(),
        }),
        Extension(app),
        State(handler),
        Json(PublishAnnotationRequest {
            annotation_type: "reactions:total.v1".to_string(),
            name: None,
            client_id: None,
            socket_id: None,
            count: None,
            data: None,
            encoding: None,
        }),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected annotation channel policy denial"),
    };

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: Value = sonic_rs::from_slice(&body).unwrap();
    assert!(
        json["error"]
            .as_str()
            .unwrap()
            .contains("Annotations are disabled by channel policy")
    );
}

#[tokio::test]
async fn annotation_publish_denies_socket_without_annotation_publish_capability() {
    let store = Arc::new(MemoryVersionStore::new());
    let (handler, _adapter, app_manager) = test_versioned_handler_harness(100, store.clone());
    let app = test_annotation_app();

    store
        .append_version(test_versioned_record(
            "msg:1",
            "00000000000000000001:test:00000000000000000001",
            10,
            1,
            "hello",
        ))
        .await
        .unwrap();

    let socket_id = SocketId::from_string("21.21").unwrap();
    attach_signed_in_mutation_actor(
        &handler,
        app_manager,
        &app,
        socket_id,
        "user-1",
        ConnectionCapabilities {
            publish: Some(vec!["versioned-room".to_string()]),
            ..Default::default()
        },
    )
    .await;

    let response = match publish_annotation(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: "versioned-room".to_string(),
            message_serial: "msg:1".to_string(),
        }),
        Extension(app),
        State(handler),
        Json(PublishAnnotationRequest {
            annotation_type: "reactions:distinct.v1".to_string(),
            name: Some("thumbsup".to_string()),
            client_id: Some("user-1".to_string()),
            socket_id: Some(socket_id.to_string()),
            count: None,
            data: None,
            encoding: None,
        }),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected annotation-publish capability denial"),
    };

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn annotation_publish_rejects_unidentified_ownership_summarizer() {
    let store = Arc::new(MemoryVersionStore::new());
    let handler = test_versioned_handler_with_store(100, store.clone());
    let app = test_annotation_app();

    store
        .append_version(test_versioned_record(
            "msg:1",
            "00000000000000000001:test:00000000000000000001",
            10,
            1,
            "hello",
        ))
        .await
        .unwrap();

    let response = match publish_annotation(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: "versioned-room".to_string(),
            message_serial: "msg:1".to_string(),
        }),
        Extension(app),
        State(handler),
        Json(PublishAnnotationRequest {
            annotation_type: "reactions:flag.v1".to_string(),
            name: None,
            client_id: None,
            socket_id: None,
            count: None,
            data: None,
            encoding: None,
        }),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected missing client_id validation"),
    };

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn annotation_publish_and_delete_update_summary_projection() {
    let store = Arc::new(MemoryVersionStore::new());
    let handler = test_versioned_handler_with_store(100, store.clone());
    let app = test_annotation_app();

    store
        .append_version(test_versioned_record(
            "msg:1",
            "00000000000000000001:test:00000000000000000001",
            10,
            1,
            "hello",
        ))
        .await
        .unwrap();

    let publish_response = publish_annotation(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: "versioned-room".to_string(),
            message_serial: "msg:1".to_string(),
        }),
        Extension(app.clone()),
        State(handler.clone()),
        Json(PublishAnnotationRequest {
            annotation_type: "reactions:total.v1".to_string(),
            name: None,
            client_id: None,
            socket_id: None,
            count: None,
            data: Some(json!({"emoji": "thumbsup"})),
            encoding: None,
        }),
    )
    .await
    .unwrap()
    .into_response();

    assert_eq!(publish_response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(publish_response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: Value = sonic_rs::from_slice(&body).unwrap();
    let annotation_serial = json["annotationSerial"].as_str().unwrap().to_string();

    let projection_request = AnnotationProjectionRequest {
        app_id: "app-1".to_string(),
        channel_id: "versioned-room".to_string(),
        message_serial: MessageSerial::new("msg:1").unwrap(),
        annotation_type: AnnotationType::new("reactions:total.v1").unwrap(),
    };
    let projection = handler
        .annotation_store()
        .get_projection(projection_request.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        projection.summary,
        AnnotationSummary::Total(TotalAnnotationSummary { total: 1 })
    );

    let delete_response = delete_annotation(
        Path(AnnotationMutationPath {
            app_id: "app-1".to_string(),
            channel_name: "versioned-room".to_string(),
            message_serial: "msg:1".to_string(),
            annotation_serial,
        }),
        Query(HashMap::new()),
        Extension(app),
        State(handler.clone()),
    )
    .await
    .unwrap()
    .into_response();

    assert_eq!(delete_response.status(), StatusCode::OK);
    let projection = handler
        .annotation_store()
        .get_projection(projection_request)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        projection.summary,
        AnnotationSummary::Total(TotalAnnotationSummary { total: 0 })
    );
}

#[tokio::test]
async fn annotation_delete_missing_annotation_returns_404() {
    let store = Arc::new(MemoryVersionStore::new());
    let handler = test_versioned_handler_with_store(100, store);
    let app = test_annotation_app();

    let response = match delete_annotation(
        Path(AnnotationMutationPath {
            app_id: "app-1".to_string(),
            channel_name: "versioned-room".to_string(),
            message_serial: "msg:1".to_string(),
            annotation_serial: "ann:missing".to_string(),
        }),
        Query(HashMap::new()),
        Extension(app),
        State(handler),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected missing annotation 404"),
    };

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn annotation_delete_own_denies_identity_mismatch() {
    let store = Arc::new(MemoryVersionStore::new());
    let (handler, _adapter, app_manager) = test_versioned_handler_harness(100, store);
    let app = test_annotation_app();

    handler
        .annotation_store()
        .append_event(StoredAnnotationEvent {
            app_id: "app-1".to_string(),
            channel_id: "versioned-room".to_string(),
            stored_at_ms: sockudo_core::history::now_ms(),
            annotation: Annotation {
                id: AnnotationId::new("ann-1").unwrap(),
                action: AnnotationAction::Create,
                serial: AnnotationSerial::new("ann:1").unwrap(),
                message_serial: MessageSerial::new("msg:1").unwrap(),
                annotation_type: AnnotationType::new("reactions:distinct.v1").unwrap(),
                name: Some("thumbsup".to_string()),
                client_id: Some("user-1".to_string()),
                count: None,
                data: None,
                encoding: None,
                timestamp: sockudo_core::history::now_ms(),
            },
        })
        .await
        .unwrap();

    let socket_id = SocketId::from_string("22.22").unwrap();
    attach_signed_in_mutation_actor(
        &handler,
        app_manager,
        &app,
        socket_id,
        "user-2",
        ConnectionCapabilities {
            annotation_delete_own: Some(vec!["versioned-room".to_string()]),
            ..Default::default()
        },
    )
    .await;

    let response = match delete_annotation(
        Path(AnnotationMutationPath {
            app_id: "app-1".to_string(),
            channel_name: "versioned-room".to_string(),
            message_serial: "msg:1".to_string(),
            annotation_serial: "ann:1".to_string(),
        }),
        Query(HashMap::from([(
            "socket_id".to_string(),
            socket_id.to_string(),
        )])),
        Extension(app),
        State(handler),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected annotation-delete-own identity mismatch"),
    };

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn annotation_delete_own_allows_annotation_owner() {
    let store = Arc::new(MemoryVersionStore::new());
    let (handler, _adapter, app_manager) = test_versioned_handler_harness(100, store);
    let app = test_annotation_app();

    handler
        .annotation_store()
        .append_event(StoredAnnotationEvent {
            app_id: "app-1".to_string(),
            channel_id: "versioned-room".to_string(),
            stored_at_ms: sockudo_core::history::now_ms(),
            annotation: Annotation {
                id: AnnotationId::new("ann-own").unwrap(),
                action: AnnotationAction::Create,
                serial: AnnotationSerial::new("ann:own").unwrap(),
                message_serial: MessageSerial::new("msg:1").unwrap(),
                annotation_type: AnnotationType::new("reactions:distinct.v1").unwrap(),
                name: Some("thumbsup".to_string()),
                client_id: Some("user-1".to_string()),
                count: None,
                data: None,
                encoding: None,
                timestamp: sockudo_core::history::now_ms(),
            },
        })
        .await
        .unwrap();

    let socket_id = SocketId::from_string("23.23").unwrap();
    attach_signed_in_mutation_actor(
        &handler,
        app_manager,
        &app,
        socket_id,
        "user-1",
        ConnectionCapabilities {
            annotation_delete_own: Some(vec!["versioned-room".to_string()]),
            ..Default::default()
        },
    )
    .await;

    let response = delete_annotation(
        Path(AnnotationMutationPath {
            app_id: "app-1".to_string(),
            channel_name: "versioned-room".to_string(),
            message_serial: "msg:1".to_string(),
            annotation_serial: "ann:own".to_string(),
        }),
        Query(HashMap::from([(
            "socket_id".to_string(),
            socket_id.to_string(),
        )])),
        Extension(app),
        State(handler),
    )
    .await
    .unwrap()
    .into_response();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn annotation_delete_any_allows_moderator() {
    let store = Arc::new(MemoryVersionStore::new());
    let (handler, _adapter, app_manager) = test_versioned_handler_harness(100, store);
    let app = test_annotation_app();

    handler
        .annotation_store()
        .append_event(StoredAnnotationEvent {
            app_id: "app-1".to_string(),
            channel_id: "versioned-room".to_string(),
            stored_at_ms: sockudo_core::history::now_ms(),
            annotation: Annotation {
                id: AnnotationId::new("ann-any").unwrap(),
                action: AnnotationAction::Create,
                serial: AnnotationSerial::new("ann:any").unwrap(),
                message_serial: MessageSerial::new("msg:1").unwrap(),
                annotation_type: AnnotationType::new("reactions:distinct.v1").unwrap(),
                name: Some("thumbsup".to_string()),
                client_id: Some("user-1".to_string()),
                count: None,
                data: None,
                encoding: None,
                timestamp: sockudo_core::history::now_ms(),
            },
        })
        .await
        .unwrap();

    let socket_id = SocketId::from_string("24.24").unwrap();
    attach_signed_in_mutation_actor(
        &handler,
        app_manager,
        &app,
        socket_id,
        "moderator",
        ConnectionCapabilities {
            annotation_delete_any: Some(vec!["versioned-room".to_string()]),
            ..Default::default()
        },
    )
    .await;

    let response = delete_annotation(
        Path(AnnotationMutationPath {
            app_id: "app-1".to_string(),
            channel_name: "versioned-room".to_string(),
            message_serial: "msg:1".to_string(),
            annotation_serial: "ann:any".to_string(),
        }),
        Query(HashMap::from([(
            "socket_id".to_string(),
            socket_id.to_string(),
        )])),
        Extension(app),
        State(handler),
    )
    .await
    .unwrap()
    .into_response();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn annotation_publish_rejects_socket_id_in_api_role() {
    let store = Arc::new(MemoryVersionStore::new());
    let handler = test_api_role_handler_with_store(100, store.clone());
    let app = test_annotation_app();

    store
        .append_version(test_versioned_record(
            "msg:1",
            "00000000000000000001:test:00000000000000000001",
            10,
            1,
            "hello",
        ))
        .await
        .unwrap();

    let response = match publish_annotation(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: "versioned-room".to_string(),
            message_serial: "msg:1".to_string(),
        }),
        Extension(app),
        State(handler),
        Json(PublishAnnotationRequest {
            annotation_type: "reactions:total.v1".to_string(),
            name: None,
            client_id: None,
            socket_id: Some("socket-123".to_string()),
            count: None,
            data: None,
            encoding: None,
        }),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected socket_id rejection in api role"),
    };

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(text.contains("omit socket_id"));
}

#[tokio::test]
async fn annotation_delete_rejects_socket_id_in_api_role() {
    let store = Arc::new(MemoryVersionStore::new());
    let handler = test_api_role_handler_with_store(100, store.clone());
    let app = test_annotation_app();

    store
        .append_version(test_versioned_record(
            "msg:1",
            "00000000000000000001:test:00000000000000000001",
            10,
            1,
            "hello",
        ))
        .await
        .unwrap();

    let response = match delete_annotation(
        Path(AnnotationMutationPath {
            app_id: "app-1".to_string(),
            channel_name: "versioned-room".to_string(),
            message_serial: "msg:1".to_string(),
            annotation_serial: "ann:1".to_string(),
        }),
        Query(HashMap::from([(
            "socket_id".to_string(),
            "socket-123".to_string(),
        )])),
        Extension(app),
        State(handler),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected socket_id rejection in api role"),
    };

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(text.contains("omit socket_id"));
}

#[tokio::test]
async fn annotation_subscribe_rejects_socket_id_in_api_role() {
    let store = Arc::new(MemoryVersionStore::new());
    let handler = test_api_role_handler_with_store(100, store.clone());
    let app = test_annotation_app();

    store
        .append_version(test_versioned_record(
            "msg:1",
            "00000000000000000001:test:00000000000000000001",
            10,
            1,
            "hello",
        ))
        .await
        .unwrap();

    let response = match channel_message_annotations(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: "versioned-room".to_string(),
            message_serial: "msg:1".to_string(),
        }),
        Query(AnnotationEventsQuery {
            annotation_type: None,
            limit: None,
            from_serial: None,
            socket_id: Some("socket-123".to_string()),
        }),
        Extension(app),
        State(handler),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected socket_id rejection in api role"),
    };

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(text.contains("omit socket_id"));
}

#[tokio::test]
async fn annotation_publish_enforces_server_to_user_channel_actor_auth() {
    let store = Arc::new(MemoryVersionStore::new());
    let (handler, _adapter, app_manager) = test_versioned_handler_harness(100, store.clone());
    let app = test_annotation_app();
    let channel = "#server-to-user-alice";

    store
        .append_version(test_versioned_record_on_channel(
            channel,
            "alice",
            "msg:stu-1",
            "00000000000000000001:test:00000000000000000001",
            10,
            1,
            "hello alice",
        ))
        .await
        .unwrap();

    let publish_caps = ConnectionCapabilities {
        publish: Some(vec![channel.to_string()]),
        annotation_publish: Some(vec![channel.to_string()]),
        ..Default::default()
    };

    // Wrong signed-in user must be rejected even with publish + annotation-publish capabilities.
    let wrong_user_socket = SocketId::from_string("31.31").unwrap();
    attach_signed_in_mutation_actor(
        &handler,
        app_manager.clone(),
        &app,
        wrong_user_socket,
        "bob",
        publish_caps.clone(),
    )
    .await;

    let wrong_user_response = match publish_annotation(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: channel.to_string(),
            message_serial: "msg:stu-1".to_string(),
        }),
        Extension(app.clone()),
        State(handler.clone()),
        Json(PublishAnnotationRequest {
            annotation_type: "reactions:distinct.v1".to_string(),
            name: Some("thumbsup".to_string()),
            client_id: Some("bob".to_string()),
            socket_id: Some(wrong_user_socket.to_string()),
            count: None,
            data: None,
            encoding: None,
        }),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected wrong-user socket to be rejected on server-to-user channel"),
    };
    assert_eq!(wrong_user_response.status(), StatusCode::UNAUTHORIZED);
    let wrong_user_body = String::from_utf8(
        axum::body::to_bytes(wrong_user_response.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        wrong_user_body.contains("not authorized for server-to-user channel"),
        "unexpected body: {wrong_user_body}"
    );

    // Presence-only socket carrying fallback user_id = "alice" must be rejected.
    let presence_socket = SocketId::from_string("32.32").unwrap();
    attach_presence_only_actor(
        &handler,
        app_manager.clone(),
        &app,
        presence_socket,
        "alice",
        publish_caps.clone(),
    )
    .await;

    let presence_response = match publish_annotation(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: channel.to_string(),
            message_serial: "msg:stu-1".to_string(),
        }),
        Extension(app.clone()),
        State(handler.clone()),
        Json(PublishAnnotationRequest {
            annotation_type: "reactions:distinct.v1".to_string(),
            name: Some("thumbsup".to_string()),
            client_id: Some("alice".to_string()),
            socket_id: Some(presence_socket.to_string()),
            count: None,
            data: None,
            encoding: None,
        }),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected presence-only socket to be rejected on server-to-user channel"),
    };
    assert_eq!(presence_response.status(), StatusCode::UNAUTHORIZED);
    let presence_body = String::from_utf8(
        axum::body::to_bytes(presence_response.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        presence_body.contains("not authorized for server-to-user channel"),
        "unexpected body: {presence_body}"
    );

    // Matching signed-in owner succeeds.
    let owner_socket = SocketId::from_string("33.33").unwrap();
    attach_signed_in_mutation_actor(
        &handler,
        app_manager,
        &app,
        owner_socket,
        "alice",
        publish_caps,
    )
    .await;

    let owner_response = publish_annotation(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: channel.to_string(),
            message_serial: "msg:stu-1".to_string(),
        }),
        Extension(app.clone()),
        State(handler.clone()),
        Json(PublishAnnotationRequest {
            annotation_type: "reactions:distinct.v1".to_string(),
            name: Some("thumbsup".to_string()),
            client_id: Some("alice".to_string()),
            socket_id: Some(owner_socket.to_string()),
            count: None,
            data: None,
            encoding: None,
        }),
    )
    .await
    .unwrap()
    .into_response();
    assert_eq!(owner_response.status(), StatusCode::OK);

    // Trusted server request without socket_id still succeeds.
    let trusted_response = publish_annotation(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: channel.to_string(),
            message_serial: "msg:stu-1".to_string(),
        }),
        Extension(app),
        State(handler),
        Json(PublishAnnotationRequest {
            annotation_type: "reactions:total.v1".to_string(),
            name: None,
            client_id: None,
            socket_id: None,
            count: None,
            data: None,
            encoding: None,
        }),
    )
    .await
    .unwrap()
    .into_response();
    assert_eq!(trusted_response.status(), StatusCode::OK);
}

#[tokio::test]
async fn annotation_delete_enforces_server_to_user_channel_actor_auth() {
    let store = Arc::new(MemoryVersionStore::new());
    let (handler, _adapter, app_manager) = test_versioned_handler_harness(100, store);
    let app = test_annotation_app();
    let channel = "#server-to-user-alice";

    for (id, serial) in [("ann-stu-1", "ann:stu-1"), ("ann-stu-2", "ann:stu-2")] {
        handler
            .annotation_store()
            .append_event(StoredAnnotationEvent {
                app_id: "app-1".to_string(),
                channel_id: channel.to_string(),
                stored_at_ms: sockudo_core::history::now_ms(),
                annotation: Annotation {
                    id: AnnotationId::new(id).unwrap(),
                    action: AnnotationAction::Create,
                    serial: AnnotationSerial::new(serial).unwrap(),
                    message_serial: MessageSerial::new("msg:stu-1").unwrap(),
                    annotation_type: AnnotationType::new("reactions:distinct.v1").unwrap(),
                    name: Some("thumbsup".to_string()),
                    client_id: Some("alice".to_string()),
                    count: None,
                    data: None,
                    encoding: None,
                    timestamp: sockudo_core::history::now_ms(),
                },
            })
            .await
            .unwrap();
    }

    // Wrong signed-in user must be rejected even with annotation-delete-any capability.
    let wrong_user_socket = SocketId::from_string("34.34").unwrap();
    attach_signed_in_mutation_actor(
        &handler,
        app_manager.clone(),
        &app,
        wrong_user_socket,
        "bob",
        ConnectionCapabilities {
            annotation_delete_any: Some(vec![channel.to_string()]),
            ..Default::default()
        },
    )
    .await;

    let wrong_user_response = match delete_annotation(
        Path(AnnotationMutationPath {
            app_id: "app-1".to_string(),
            channel_name: channel.to_string(),
            message_serial: "msg:stu-1".to_string(),
            annotation_serial: "ann:stu-1".to_string(),
        }),
        Query(HashMap::from([(
            "socket_id".to_string(),
            wrong_user_socket.to_string(),
        )])),
        Extension(app.clone()),
        State(handler.clone()),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected wrong-user socket to be rejected on server-to-user channel"),
    };
    assert_eq!(wrong_user_response.status(), StatusCode::UNAUTHORIZED);
    let wrong_user_body = String::from_utf8(
        axum::body::to_bytes(wrong_user_response.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        wrong_user_body.contains("not authorized for server-to-user channel"),
        "unexpected body: {wrong_user_body}"
    );

    // Presence-only socket carrying fallback user_id = "alice" must be rejected.
    let presence_socket = SocketId::from_string("35.35").unwrap();
    attach_presence_only_actor(
        &handler,
        app_manager.clone(),
        &app,
        presence_socket,
        "alice",
        ConnectionCapabilities {
            annotation_delete_own: Some(vec![channel.to_string()]),
            annotation_delete_any: Some(vec![channel.to_string()]),
            ..Default::default()
        },
    )
    .await;

    let presence_response = match delete_annotation(
        Path(AnnotationMutationPath {
            app_id: "app-1".to_string(),
            channel_name: channel.to_string(),
            message_serial: "msg:stu-1".to_string(),
            annotation_serial: "ann:stu-1".to_string(),
        }),
        Query(HashMap::from([(
            "socket_id".to_string(),
            presence_socket.to_string(),
        )])),
        Extension(app.clone()),
        State(handler.clone()),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected presence-only socket to be rejected on server-to-user channel"),
    };
    assert_eq!(presence_response.status(), StatusCode::UNAUTHORIZED);
    let presence_body = String::from_utf8(
        axum::body::to_bytes(presence_response.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        presence_body.contains("not authorized for server-to-user channel"),
        "unexpected body: {presence_body}"
    );

    // Matching signed-in owner succeeds.
    let owner_socket = SocketId::from_string("36.36").unwrap();
    attach_signed_in_mutation_actor(
        &handler,
        app_manager,
        &app,
        owner_socket,
        "alice",
        ConnectionCapabilities {
            annotation_delete_own: Some(vec![channel.to_string()]),
            ..Default::default()
        },
    )
    .await;

    let owner_response = delete_annotation(
        Path(AnnotationMutationPath {
            app_id: "app-1".to_string(),
            channel_name: channel.to_string(),
            message_serial: "msg:stu-1".to_string(),
            annotation_serial: "ann:stu-1".to_string(),
        }),
        Query(HashMap::from([(
            "socket_id".to_string(),
            owner_socket.to_string(),
        )])),
        Extension(app.clone()),
        State(handler.clone()),
    )
    .await
    .unwrap()
    .into_response();
    assert_eq!(owner_response.status(), StatusCode::OK);

    // Trusted server request without socket_id still succeeds.
    let trusted_response = delete_annotation(
        Path(AnnotationMutationPath {
            app_id: "app-1".to_string(),
            channel_name: channel.to_string(),
            message_serial: "msg:stu-1".to_string(),
            annotation_serial: "ann:stu-2".to_string(),
        }),
        Query(HashMap::new()),
        Extension(app),
        State(handler),
    )
    .await
    .unwrap()
    .into_response();
    assert_eq!(trusted_response.status(), StatusCode::OK);
}

#[tokio::test]
async fn annotation_subscribe_enforces_server_to_user_channel_actor_auth() {
    let store = Arc::new(MemoryVersionStore::new());
    let (handler, _adapter, app_manager) = test_versioned_handler_harness(100, store.clone());
    let app = test_annotation_app();
    let channel = "#server-to-user-alice";

    store
        .append_version(test_versioned_record_on_channel(
            channel,
            "alice",
            "msg:stu-1",
            "00000000000000000001:test:00000000000000000001",
            10,
            1,
            "hello alice",
        ))
        .await
        .unwrap();

    let subscribe_caps = ConnectionCapabilities {
        subscribe: Some(vec![channel.to_string()]),
        annotation_subscribe: Some(vec![channel.to_string()]),
        ..Default::default()
    };
    let query = |socket_id: Option<String>| AnnotationEventsQuery {
        annotation_type: None,
        limit: None,
        from_serial: None,
        socket_id,
    };

    // Wrong signed-in user must be rejected even with subscribe + annotation-subscribe capabilities.
    let wrong_user_socket = SocketId::from_string("41.41").unwrap();
    attach_signed_in_mutation_actor(
        &handler,
        app_manager.clone(),
        &app,
        wrong_user_socket,
        "bob",
        subscribe_caps.clone(),
    )
    .await;

    let wrong_user_response = match channel_message_annotations(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: channel.to_string(),
            message_serial: "msg:stu-1".to_string(),
        }),
        Query(query(Some(wrong_user_socket.to_string()))),
        Extension(app.clone()),
        State(handler.clone()),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected wrong-user socket to be rejected on server-to-user channel"),
    };
    assert_eq!(wrong_user_response.status(), StatusCode::UNAUTHORIZED);
    let body = axum::body::to_bytes(wrong_user_response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        text.contains("not authorized for server-to-user channel"),
        "unexpected body: {text}"
    );

    // Presence-only socket carrying fallback user_id = "alice" must be rejected.
    let presence_socket = SocketId::from_string("42.42").unwrap();
    attach_presence_only_actor(
        &handler,
        app_manager.clone(),
        &app,
        presence_socket,
        "alice",
        subscribe_caps.clone(),
    )
    .await;

    let presence_response = match channel_message_annotations(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: channel.to_string(),
            message_serial: "msg:stu-1".to_string(),
        }),
        Query(query(Some(presence_socket.to_string()))),
        Extension(app.clone()),
        State(handler.clone()),
    )
    .await
    {
        Err(err) => err.into_response(),
        Ok(_) => panic!("expected presence-only socket to be rejected on server-to-user channel"),
    };
    assert_eq!(presence_response.status(), StatusCode::UNAUTHORIZED);

    // Matching signed-in owner succeeds.
    let owner_socket = SocketId::from_string("43.43").unwrap();
    attach_signed_in_mutation_actor(
        &handler,
        app_manager,
        &app,
        owner_socket,
        "alice",
        subscribe_caps,
    )
    .await;

    let owner_response = channel_message_annotations(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: channel.to_string(),
            message_serial: "msg:stu-1".to_string(),
        }),
        Query(query(Some(owner_socket.to_string()))),
        Extension(app.clone()),
        State(handler.clone()),
    )
    .await
    .unwrap()
    .into_response();
    assert_eq!(owner_response.status(), StatusCode::OK);

    // Trusted server request without socket_id still succeeds.
    let trusted_response = channel_message_annotations(
        Path(VersionMutationPath {
            app_id: "app-1".to_string(),
            channel_name: channel.to_string(),
            message_serial: "msg:stu-1".to_string(),
        }),
        Query(query(None)),
        Extension(app),
        State(handler),
    )
    .await
    .unwrap()
    .into_response();
    assert_eq!(trusted_response.status(), StatusCode::OK);
}
