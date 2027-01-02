use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::Mutex;

use crate::domain::{
    ApnsChannelStoragePolicy, ApnsLiveActivityEvent, ApnsLiveActivityPayload,
    ApnsLiveActivityPriority, DeliveryJob, ProviderOverridePayload, PushPayload, PushRecipient,
    SecretString,
};
use crate::pipeline::{MemoryPushQueue, PushQueue, PushQueuePayload, PushQueueStage, QueueMessage};
use crate::transform::render_provider_payload;

use super::apns::classify_apns_response;
use super::fcm::classify_fcm_response;
use super::webpush::classify_webpush_response;
use super::*;

#[derive(Default)]
struct MockHttpClient {
    requests: Mutex<Vec<ProviderHttpRequest>>,
    responses: Mutex<VecDeque<ProviderHttpResponse>>,
}

impl MockHttpClient {
    fn with_responses(responses: Vec<ProviderHttpResponse>) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            responses: Mutex::new(responses.into()),
        })
    }

    async fn requests(&self) -> Vec<ProviderHttpRequest> {
        self.requests.lock().await.clone()
    }
}

#[async_trait]
impl ProviderHttpClient for MockHttpClient {
    async fn send(&self, request: ProviderHttpRequest) -> Result<ProviderHttpResponse, String> {
        self.requests.lock().await.push(request);
        Ok(self
            .responses
            .lock()
            .await
            .pop_front()
            .unwrap_or_else(|| response(202, json!({}))))
    }
}

struct CountingTokenSource {
    count: AtomicUsize,
    first_expiry: u64,
}

#[async_trait]
impl ProviderTokenSource for CountingTokenSource {
    async fn fetch_token(&self, _now_ms: u64) -> Result<ProviderAccessToken, ProviderAuthError> {
        let count = self.count.fetch_add(1, Ordering::SeqCst);
        Ok(ProviderAccessToken {
            token: SecretString::new(format!("token-{count}")).unwrap(),
            expires_at_ms: self.first_expiry,
        })
    }
}

#[derive(Default)]
struct RecordingDispatcher {
    batches: Mutex<Vec<DeliveryBatch>>,
}

impl RecordingDispatcher {
    async fn batches(&self) -> Vec<DeliveryBatch> {
        self.batches.lock().await.clone()
    }
}

#[async_trait]
impl PushDispatcher for RecordingDispatcher {
    fn provider(&self) -> PushProviderKind {
        PushProviderKind::Fcm
    }

    async fn dispatch(&self, batch: DeliveryBatch) -> Vec<DeliveryResult> {
        self.batches.lock().await.push(batch.clone());
        batch
            .jobs
            .into_iter()
            .map(|job| DeliveryResult {
                app_id: job.app_id,
                publish_id: job.publish_id,
                provider: job.provider,
                batch_id: job.batch_id,
                device_id: job.device_id,
                outcome: DeliveryOutcome::Accepted,
                provider_message_id: Some("recorded".to_owned()),
                error: None,
                attempt: job.attempt,
            })
            .collect()
    }

    async fn health_check(&self) -> HealthStatus {
        HealthStatus {
            provider: PushProviderKind::Fcm,
            healthy: true,
            details: "recording dispatcher".to_owned(),
        }
    }
}

#[tokio::test]
async fn provider_dispatchers_build_expected_headers_and_payloads() {
    let http = MockHttpClient::with_responses(vec![
        response(200, json!({"name": "fcm-message"})),
        response(200, json!({})),
        response(201, json!({})),
        response(200, json!({"code": "80000000", "requestId": "hms-id"})),
        response(201, json!({})),
    ]);
    let token = cached_static_token("access-token", now_ms() + 600_000);

    let dispatchers: Vec<Box<dyn PushDispatcher + Send + Sync>> = vec![
        Box::new(
            FcmDispatcher::new("project-1", token.clone(), http.clone())
                .with_base_url("https://fcm.test"),
        ),
        Box::new(
            ApnsDispatcher::new("com.example.app", token.clone(), http.clone())
                .with_base_url("https://apns.test"),
        ),
        Box::new(WebPushDispatcher::new(
            "https://updates.push.services.mozilla.com",
            token.clone(),
            Arc::new(PassthroughWebPushCrypto),
            http.clone(),
        )),
        Box::new(
            HmsDispatcher::new("hms-app", token.clone(), http.clone())
                .with_base_url("https://hms.test"),
        ),
        Box::new(WnsDispatcher::new(token, http.clone())),
    ];
    let providers = [
        PushProviderKind::Fcm,
        PushProviderKind::Apns,
        PushProviderKind::WebPush,
        PushProviderKind::Hms,
        PushProviderKind::Wns,
    ];
    for (dispatcher, provider) in dispatchers.into_iter().zip(providers) {
        let results = dispatcher.dispatch(batch(provider)).await;
        assert_eq!(results[0].outcome, DeliveryOutcome::Accepted);
    }

    let requests = http.requests().await;
    assert_eq!(requests.len(), 5);
    assert!(
        requests[0]
            .url
            .contains("/v1/projects/project-1/messages:send")
    );
    assert!(String::from_utf8_lossy(&requests[0].body).contains("\"token\""));
    assert_eq!(requests[1].headers["apns-topic"], "com.example.app");
    assert_eq!(requests[2].headers["content-encoding"], "aes128gcm");
    assert!(requests[3].url.contains("/v1/hms-app/messages:send"));
    assert_eq!(requests[4].headers["x-wns-type"], "wns/toast");
    for request in requests {
        assert_eq!(
            request
                .authorization
                .as_ref()
                .map(SecretString::expose_secret),
            Some("Bearer access-token")
        );
    }
}

#[tokio::test]
async fn cached_preview_payload_is_provider_dispatch_input() {
    let http = MockHttpClient::with_responses(vec![
        response(200, json!({"name": "fcm-message"})),
        response(200, json!({})),
        response(201, json!({})),
        response(200, json!({"code": "80000000", "requestId": "hms-id"})),
        response(201, json!({})),
    ]);
    let token = cached_static_token("access-token", now_ms() + 600_000);
    let dispatchers: Vec<Box<dyn PushDispatcher + Send + Sync>> = vec![
        Box::new(
            FcmDispatcher::new("project-1", token.clone(), http.clone())
                .with_base_url("https://fcm.test"),
        ),
        Box::new(
            ApnsDispatcher::new("com.example.app", token.clone(), http.clone())
                .with_base_url("https://apns.test"),
        ),
        Box::new(WebPushDispatcher::new(
            "https://updates.push.services.mozilla.com",
            token.clone(),
            Arc::new(PassthroughWebPushCrypto),
            http.clone(),
        )),
        Box::new(
            HmsDispatcher::new("hms-app", token.clone(), http.clone())
                .with_base_url("https://hms.test"),
        ),
        Box::new(WnsDispatcher::new(token, http.clone())),
    ];
    let overrides = parity_overrides();

    for (dispatcher, provider) in dispatchers.into_iter().zip([
        PushProviderKind::Fcm,
        PushProviderKind::Apns,
        PushProviderKind::WebPush,
        PushProviderKind::Hms,
        PushProviderKind::Wns,
    ]) {
        let preview = render_provider_payload(provider, &parity_payload(), &overrides).unwrap();
        let mut batch = batch(provider);
        batch.jobs[0].rendered_payload = Some(Arc::new(preview));
        let results = dispatcher.dispatch(batch).await;
        assert_eq!(
            results[0].outcome,
            DeliveryOutcome::Accepted,
            "{provider:?}"
        );
    }

    let requests = http.requests().await;
    assert_eq!(requests.len(), 5);
    let fcm: Value = sonic_rs::from_slice(&requests[0].body).unwrap();
    assert_eq!(fcm["message"]["data"]["marker"], "fcm-preview");
    assert_eq!(fcm["message"]["android"]["priority"], "HIGH");
    assert!(fcm["message"]["token"].is_str());

    let apns: Value = sonic_rs::from_slice(&requests[1].body).unwrap();
    assert_eq!(requests[1].headers["apns-priority"], "5");
    assert_eq!(requests[1].headers["apns-collapse-id"], "apns-collapse");
    assert_eq!(apns["aps"]["alert"], "apns-preview");
    assert_eq!(apns["data"]["marker"], "apns-preview");

    let web: Value = sonic_rs::from_slice(&requests[2].body).unwrap();
    assert_eq!(requests[2].headers["ttl"], "30");
    assert_eq!(requests[2].headers["urgency"], "high");
    assert_eq!(requests[2].headers["topic"], "web-topic");
    assert_eq!(web["notification"]["title"], "web-preview");
    assert_eq!(web["data"]["marker"], "web-preview");

    let hms: Value = sonic_rs::from_slice(&requests[3].body).unwrap();
    assert_eq!(hms["message"]["data"]["marker"], "hms-preview");
    assert!(hms["message"]["token"].is_array());

    let wns: Value = sonic_rs::from_slice(&requests[4].body).unwrap();
    assert_eq!(requests[4].headers["x-wns-type"], "wns/toast");
    assert_eq!(wns["toast"]["visual"]["binding"]["text"][0], "wns-preview");
    assert_eq!(wns["data"]["marker"], "wns-preview");
}

#[tokio::test]
async fn apns_live_activity_direct_and_broadcast_requests_follow_activitykit_contract() {
    let http = MockHttpClient::with_responses(vec![]);
    let dispatcher = ApnsDispatcher::new(
        "com.example.app",
        cached_static_token("access-token", now_ms() + 600_000),
        http,
    )
    .with_base_url("https://api.push.test")
    .with_live_activities(ApnsLiveActivityDispatchConfig {
        enabled: true,
        broadcast_enabled: true,
        topic: "com.example.app.push-type.liveactivity".to_owned(),
        bundle_id: "com.example.app".to_owned(),
        broadcast_base_url: "https://api-broadcast.push.test".to_owned(),
        default_expiration_secs: 3_600,
    });
    let live_activity = ApnsLiveActivityPayload {
        event: ApnsLiveActivityEvent::Update,
        timestamp: 1_725_000_000,
        content_state: json!({"driver": "nearby", "eta": 4}),
        attributes_type: None,
        attributes: None,
        alert: None,
        stale_date: Some(1_725_000_300),
        dismissal_date: None,
        relevance_score: Some(0.9),
        input_push_token: false,
        input_push_channel: None,
        priority: ApnsLiveActivityPriority::Immediate,
    };
    let override_payload = live_activity.provider_override();

    let mut direct = batch(PushProviderKind::Apns).jobs.remove(0);
    direct.recipient = PushRecipient::ApnsLiveActivity {
        activity_token: SecretString::new("aabbcc001122").unwrap(),
    };
    direct.rendered_payload = Some(Arc::new(
        render_provider_payload(
            PushProviderKind::Apns,
            &direct.payload,
            std::slice::from_ref(&override_payload),
        )
        .unwrap(),
    ));
    let request = dispatcher.build_request(&direct).await.unwrap();
    assert!(request.url.ends_with("/3/device/aabbcc001122"));
    assert_eq!(
        request.headers["apns-topic"],
        "com.example.app.push-type.liveactivity"
    );
    assert_eq!(request.headers["apns-push-type"], "liveactivity");
    assert_eq!(request.headers["apns-priority"], "10");
    assert_eq!(request.headers["apns-id"].len(), 36);
    let body: Value = sonic_rs::from_slice(&request.body).unwrap();
    assert_eq!(body["aps"]["event"].as_str(), Some("update"));
    assert!(body.get("data").is_none());

    let broadcast_override = ApnsLiveActivityPayload {
        priority: ApnsLiveActivityPriority::LowPower,
        ..live_activity
    }
    .provider_override();
    let mut broadcast = batch(PushProviderKind::Apns).jobs.remove(0);
    broadcast.recipient = PushRecipient::ApnsLiveActivityBroadcast {
        channel_id: SecretString::new("channel_123").unwrap(),
        storage_policy: ApnsChannelStoragePolicy::NoStorage,
    };
    broadcast.rendered_payload = Some(Arc::new(
        render_provider_payload(
            PushProviderKind::Apns,
            &broadcast.payload,
            &[broadcast_override],
        )
        .unwrap(),
    ));
    let request = dispatcher.build_request(&broadcast).await.unwrap();
    assert_eq!(
        request.url,
        "https://api-broadcast.push.test/4/broadcasts/apps/com.example.app"
    );
    assert_eq!(request.headers["apns-channel-id"], "channel_123");
    assert_eq!(request.headers["apns-expiration"], "0");
    assert_eq!(request.headers["apns-priority"], "1");
    assert_eq!(request.headers["apns-request-id"].len(), 36);
    assert!(!request.headers.contains_key("apns-id"));
    assert!(!request.headers.contains_key("apns-topic"));
}

#[test]
fn apns_live_activity_broadcast_recipient_uses_camel_case_storage_policy_on_the_wire() {
    let recipient: PushRecipient = sonic_rs::from_str(
        r#"{"transportType":"apnsLiveActivityBroadcast","channelId":"channel_123","storagePolicy":"mostRecent"}"#,
    )
    .unwrap();
    assert_eq!(
        recipient,
        PushRecipient::ApnsLiveActivityBroadcast {
            channel_id: SecretString::new("channel_123").unwrap(),
            storage_policy: ApnsChannelStoragePolicy::MostRecent,
        }
    );
    let serialized: Value = sonic_rs::to_value(&recipient).unwrap();
    assert_eq!(serialized["storagePolicy"].as_str(), Some("mostRecent"));
    assert!(serialized.get("storage_policy").is_none());

    let defaulted: PushRecipient = sonic_rs::from_str(
        r#"{"transportType":"apnsLiveActivityBroadcast","channelId":"channel_123"}"#,
    )
    .unwrap();
    assert!(matches!(
        defaulted,
        PushRecipient::ApnsLiveActivityBroadcast {
            storage_policy: ApnsChannelStoragePolicy::NoStorage,
            ..
        }
    ));
}

#[tokio::test]
async fn apns_live_activity_request_ids_are_stable_across_deferred_retry_batches() {
    let dispatcher = ApnsDispatcher::new(
        "com.example.app",
        cached_static_token("access-token", now_ms() + 600_000),
        MockHttpClient::with_responses(vec![]),
    )
    .with_live_activities(ApnsLiveActivityDispatchConfig {
        enabled: true,
        broadcast_enabled: true,
        topic: "com.example.app.push-type.liveactivity".to_owned(),
        bundle_id: "com.example.app".to_owned(),
        broadcast_base_url: "https://api-broadcast.push.test".to_owned(),
        default_expiration_secs: 3_600,
    });
    let override_payload = ApnsLiveActivityPayload {
        event: ApnsLiveActivityEvent::Update,
        timestamp: 1_725_000_000,
        content_state: json!({"eta": 4}),
        attributes_type: None,
        attributes: None,
        alert: None,
        stale_date: None,
        dismissal_date: None,
        relevance_score: None,
        input_push_token: false,
        input_push_channel: None,
        priority: ApnsLiveActivityPriority::ConservePower,
    }
    .provider_override();
    let job_for = |publish_id: &str, batch_id: &str, recipient: PushRecipient| {
        let mut job = batch(PushProviderKind::Apns).jobs.remove(0);
        job.publish_id = publish_id.to_owned();
        job.batch_id = batch_id.to_owned();
        job.recipient = recipient;
        job.rendered_payload = Some(Arc::new(
            render_provider_payload(
                PushProviderKind::Apns,
                &job.payload,
                std::slice::from_ref(&override_payload),
            )
            .unwrap(),
        ));
        job
    };
    let direct = || PushRecipient::ApnsLiveActivity {
        activity_token: SecretString::new("aabbcc001122").unwrap(),
    };
    let broadcast = || PushRecipient::ApnsLiveActivityBroadcast {
        channel_id: SecretString::new("channel_123").unwrap(),
        storage_policy: ApnsChannelStoragePolicy::NoStorage,
    };

    let first = dispatcher
        .build_request(&job_for("publish-1", "fast-batch-apns-1", direct()))
        .await
        .unwrap();
    let retried = dispatcher
        .build_request(&job_for(
            "publish-1",
            "fast-batch-apns-1-deferred-1725000900000",
            direct(),
        ))
        .await
        .unwrap();
    let other_publish = dispatcher
        .build_request(&job_for("publish-2", "fast-batch-apns-1", direct()))
        .await
        .unwrap();
    assert_eq!(first.headers["apns-id"], retried.headers["apns-id"]);
    assert_ne!(first.headers["apns-id"], other_publish.headers["apns-id"]);

    let first_broadcast = dispatcher
        .build_request(&job_for("publish-1", "fast-batch-apns-1", broadcast()))
        .await
        .unwrap();
    let retried_broadcast = dispatcher
        .build_request(&job_for(
            "publish-1",
            "fast-batch-apns-1-deferred-1725000900000",
            broadcast(),
        ))
        .await
        .unwrap();
    assert_eq!(
        first_broadcast.headers["apns-request-id"],
        retried_broadcast.headers["apns-request-id"]
    );
    assert_ne!(
        first.headers["apns-id"],
        first_broadcast.headers["apns-request-id"]
    );
}

#[tokio::test]
async fn apns_channel_manager_supports_create_read_list_and_delete() {
    let http = MockHttpClient::with_responses(vec![
        ProviderHttpResponse {
            status: 201,
            headers: BTreeMap::from([("apns-channel-id".to_owned(), "channel_123".to_owned())]),
            body: vec![],
        },
        ProviderHttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: sonic_rs::to_vec(&json!({"message-storage-policy": 1})).unwrap(),
        },
        ProviderHttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: sonic_rs::to_vec(&json!({"channels": ["channel_123", "YWJjZA=="]})).unwrap(),
        },
        response(200, json!({})),
    ]);
    let manager = ApnsChannelManager::new(
        "com.example.app",
        cached_static_token("access-token", now_ms() + 600_000),
        http.clone(),
    )
    .unwrap()
    .with_base_url("https://manage.push.test:2195");

    let created = manager
        .create(ApnsChannelStoragePolicy::MostRecent)
        .await
        .unwrap();
    assert_eq!(created.channel_id.expose_secret(), "channel_123");
    let found = manager
        .get(SecretString::new("channel_123").unwrap())
        .await
        .unwrap();
    assert_eq!(found.storage_policy, ApnsChannelStoragePolicy::MostRecent);
    let channels = manager.list().await.unwrap();
    assert_eq!(channels.channels.len(), 2);
    assert_eq!(channels.channels[1].expose_secret(), "YWJjZA==");
    manager
        .delete(SecretString::new("channel_123").unwrap())
        .await
        .unwrap();

    let requests = http.requests().await;
    assert_eq!(requests[0].method, ProviderHttpMethod::Post);
    assert_eq!(requests[1].method, ProviderHttpMethod::Get);
    assert_eq!(requests[2].method, ProviderHttpMethod::Get);
    assert!(requests[2].url.ends_with("/all-channels"));
    assert_eq!(requests[3].method, ProviderHttpMethod::Delete);
    assert_eq!(requests[1].headers["apns-channel-id"], "channel_123");
    assert!(
        requests
            .iter()
            .all(|request| request.headers["apns-request-id"].len() == 36)
    );
}

#[tokio::test]
async fn auth_cache_refreshes_only_inside_five_minute_window() {
    let source = Arc::new(CountingTokenSource {
        count: AtomicUsize::new(0),
        first_expiry: now_ms() + 600_000,
    });
    let provider = CachedTokenProvider::new(source.clone());

    let first = provider.access_token(now_ms()).await.unwrap();
    let second = provider.access_token(now_ms()).await.unwrap();

    assert_eq!(first.expose_secret(), "token-0");
    assert_eq!(second.expose_secret(), "token-0");
    assert_eq!(source.count.load(Ordering::SeqCst), 1);
}

#[test]
fn classifies_provider_error_classes_and_retry_after() {
    let retry_at = classify_fcm_response(&ProviderHttpResponse {
        status: 429,
        headers: BTreeMap::from([("retry-after".to_owned(), "7".to_owned())]),
        body: br#"{"error":{"status":"RESOURCE_EXHAUSTED"}}"#.to_vec(),
    })
    .1
    .unwrap()
    .retry_after_ms
    .unwrap();
    assert!(retry_at > now_ms());
    assert_eq!(
        classify_fcm_response(&ProviderHttpResponse {
            status: 429,
            headers: BTreeMap::from([("retry-after".to_owned(), "7".to_owned())]),
            body: br#"{"error":{"status":"RESOURCE_EXHAUSTED"}}"#.to_vec(),
        })
        .1
        .unwrap()
        .resolved_failure_class(),
        ProviderFailureClass::ProviderQuota
    );

    for (provider, status, class) in [
        (PushProviderKind::Fcm, 400, "invalid_payload"),
        (PushProviderKind::Apns, 410, "invalid_token"),
        (PushProviderKind::WebPush, 413, "invalid_payload"),
        (PushProviderKind::Hms, 401, "auth_failure"),
        (PushProviderKind::Wns, 410, "invalid_token"),
    ] {
        let error = match provider {
            PushProviderKind::Fcm => classify_fcm_response(&response(status, json!({}))).1,
            PushProviderKind::Apns => classify_apns_response(&response(status, json!({}))).1,
            PushProviderKind::WebPush => classify_webpush_response(&response(status, json!({}))).1,
            PushProviderKind::Hms => classify_hms_response(&response(status, json!({}))).1,
            PushProviderKind::Wns => classify_wns_response(&response(status, json!({}))).1,
            PushProviderKind::Realtime => {
                unreachable!("realtime delivery does not use an HTTP provider response")
            }
        }
        .unwrap();
        assert_eq!(error.class, class);
    }
}

#[test]
fn fcm_failure_classification_preserves_devices_for_project_auth_quota_and_payload_errors() {
    let unregistered = classify_fcm_response(&ProviderHttpResponse {
        status: 404,
        headers: BTreeMap::new(),
        body: br#"{"error":{"status":"NOT_FOUND","details":[{"errorCode":"UNREGISTERED"}]}}"#
            .to_vec(),
    });
    assert_eq!(unregistered.0, DeliveryOutcome::Rejected);
    assert_eq!(
        unregistered.1.unwrap().resolved_failure_class(),
        ProviderFailureClass::DeviceTerminal
    );

    let invalid_token_argument = classify_fcm_response(&ProviderHttpResponse {
        status: 400,
        headers: BTreeMap::new(),
        body: br#"{"error":{"status":"INVALID_ARGUMENT","message":"The registration token is not a valid FCM registration token"}}"#.to_vec(),
    });
    assert_eq!(
        invalid_token_argument.1.unwrap().resolved_failure_class(),
        ProviderFailureClass::DeviceTerminal
    );

    for (status, body, failure_class) in [
        (
            403,
            json!({"error":{"status":"PERMISSION_DENIED","details":[{"errorCode":"SENDER_ID_MISMATCH"}]}}),
            ProviderFailureClass::CredentialAuth,
        ),
        (
            401,
            json!({"error":{"status":"UNAUTHENTICATED"}}),
            ProviderFailureClass::CredentialAuth,
        ),
        (
            400,
            json!({"error":{"status":"INVALID_ARGUMENT","message":"invalid payload field"}}),
            ProviderFailureClass::CallerPayload,
        ),
    ] {
        let classification = classify_fcm_response(&response(status, body));
        assert_eq!(classification.0, DeliveryOutcome::Rejected);
        assert_eq!(
            classification.1.unwrap().resolved_failure_class(),
            failure_class
        );
    }

    for (status, failure_class) in [
        (429, ProviderFailureClass::ProviderQuota),
        (503, ProviderFailureClass::ProviderTransient),
    ] {
        let classification = classify_fcm_response(&response(status, json!({})));
        assert_eq!(classification.0, DeliveryOutcome::Retryable);
        assert_eq!(
            classification.1.unwrap().resolved_failure_class(),
            failure_class
        );
    }
}

#[test]
fn apns_failure_classification_keeps_topic_auth_and_quota_off_device_health() {
    for reason in ["BadDeviceToken", "Unregistered"] {
        let status = if reason == "Unregistered" { 410 } else { 400 };
        let classification = classify_apns_response(&response(status, json!({"reason": reason})));
        assert_eq!(classification.0, DeliveryOutcome::Rejected);
        assert_eq!(
            classification.1.unwrap().resolved_failure_class(),
            ProviderFailureClass::DeviceTerminal,
            "{reason}"
        );
    }

    for reason in ["BadTopic", "DeviceTokenNotForTopic"] {
        let classification = classify_apns_response(&response(400, json!({"reason": reason})));
        assert_eq!(
            classification.1.unwrap().resolved_failure_class(),
            ProviderFailureClass::CredentialAuth,
            "{reason}"
        );
    }

    let expired_provider_token =
        classify_apns_response(&response(403, json!({"reason": "ExpiredProviderToken"})));
    assert_eq!(expired_provider_token.0, DeliveryOutcome::Retryable);
    assert_eq!(
        expired_provider_token.1.unwrap().resolved_failure_class(),
        ProviderFailureClass::CredentialAuth
    );

    let provider_token_updates = classify_apns_response(&response(
        429,
        json!({"reason": "TooManyProviderTokenUpdates"}),
    ));
    assert_eq!(provider_token_updates.0, DeliveryOutcome::Retryable);
    assert_eq!(
        provider_token_updates.1.unwrap().resolved_failure_class(),
        ProviderFailureClass::CredentialAuth
    );

    let payload_too_large =
        classify_apns_response(&response(413, json!({"reason": "PayloadTooLarge"})));
    assert_eq!(payload_too_large.0, DeliveryOutcome::Rejected);
    assert_eq!(
        payload_too_large.1.unwrap().resolved_failure_class(),
        ProviderFailureClass::CallerPayload
    );

    for (status, failure_class) in [
        (429, ProviderFailureClass::ProviderQuota),
        (500, ProviderFailureClass::ProviderTransient),
    ] {
        let classification = classify_apns_response(&response(status, json!({})));
        assert_eq!(classification.0, DeliveryOutcome::Retryable);
        assert_eq!(
            classification.1.unwrap().resolved_failure_class(),
            failure_class
        );
    }

    let before = now_ms().saturating_add(15 * 60 * 1_000);
    let unavailable =
        classify_apns_response(&response(503, json!({"reason": "ServiceUnavailable"})));
    let retry_after_ms = unavailable.1.unwrap().retry_after_ms.unwrap();
    assert!(retry_after_ms >= before);
    assert!(retry_after_ms <= before.saturating_add(1_000));
}

#[test]
fn webpush_failure_classification_separates_subscription_auth_quota_and_provider_errors() {
    for status in [404, 410] {
        let classification = classify_webpush_response(&response(status, json!({})));
        assert_eq!(classification.0, DeliveryOutcome::Rejected);
        assert_eq!(
            classification.1.unwrap().resolved_failure_class(),
            ProviderFailureClass::DeviceTerminal,
            "{status}"
        );
    }

    for (status, outcome, failure_class) in [
        (
            401,
            DeliveryOutcome::Rejected,
            ProviderFailureClass::CredentialAuth,
        ),
        (
            403,
            DeliveryOutcome::Rejected,
            ProviderFailureClass::CredentialAuth,
        ),
        (
            429,
            DeliveryOutcome::Retryable,
            ProviderFailureClass::ProviderQuota,
        ),
        (
            503,
            DeliveryOutcome::Retryable,
            ProviderFailureClass::ProviderTransient,
        ),
    ] {
        let classification = classify_webpush_response(&response(status, json!({})));
        assert_eq!(classification.0, outcome);
        assert_eq!(
            classification.1.unwrap().resolved_failure_class(),
            failure_class,
            "{status}"
        );
    }
}

#[test]
fn provider_outage_responses_are_retryable() {
    let fcm = classify_fcm_response(&ProviderHttpResponse {
        status: 429,
        headers: BTreeMap::from([("retry-after".to_owned(), "3".to_owned())]),
        body: br#"{"error":{"status":"RESOURCE_EXHAUSTED"}}"#.to_vec(),
    });
    assert_eq!(fcm.0, DeliveryOutcome::Retryable);
    assert_eq!(fcm.1.as_ref().unwrap().class, "quota");
    assert!(fcm.1.as_ref().unwrap().retry_after_ms.is_some());

    for status in [429, 500] {
        let apns = classify_apns_response(&response(status, json!({"reason": "TooManyRequests"})));
        assert_eq!(apns.0, DeliveryOutcome::Retryable, "apns {status}");
    }
    for status in [429, 503] {
        let webpush = classify_webpush_response(&response(status, json!({})));
        assert_eq!(webpush.0, DeliveryOutcome::Retryable, "webpush {status}");
    }

    let mut batch = batch(PushProviderKind::Fcm);
    let job = batch.jobs.remove(0);
    let timeout = classify_http_result(
        job,
        Err("transport timeout".to_owned()),
        classify_fcm_response,
    );
    assert_eq!(timeout.outcome, DeliveryOutcome::Retryable);
    let error = timeout.error.unwrap();
    assert_eq!(error.class, "network_transport");
    assert_eq!(
        error.resolved_failure_class(),
        ProviderFailureClass::NetworkTransport
    );
}

#[test]
fn adaptive_rate_limiter_shrinks_and_grows_slowly() {
    let mut limiter = AdaptiveRateLimiter::default();
    assert_eq!(limiter.limit("app-1", PushProviderKind::Fcm), 100);
    limiter.record_throttle("app-1", PushProviderKind::Fcm, 1_000);
    assert_eq!(limiter.limit("app-1", PushProviderKind::Fcm), 50);
    limiter.record_success_window("app-1", PushProviderKind::Fcm, 30_000);
    assert_eq!(limiter.limit("app-1", PushProviderKind::Fcm), 50);
    limiter.record_success_window("app-1", PushProviderKind::Fcm, 62_000);
    assert_eq!(limiter.limit("app-1", PushProviderKind::Fcm), 51);
}

#[test]
fn circuit_breaker_opens_half_opens_and_closes() {
    let mut breaker = ProviderCircuitBreaker::default();
    for _ in 0..4 {
        assert!(!breaker.record_failure(1_000));
    }
    assert!(breaker.record_failure(1_000));
    assert!(breaker.is_open(2_000));
    assert!(!breaker.is_open(31_000));
    breaker.record_success();
    assert!(!breaker.is_open(31_001));
}

#[test]
fn weighted_scheduler_downgrades_over_quota_tenants_and_caps_each_lane() {
    let mut scheduler = WeightedFairScheduler::default()
        .with_over_quota_tenants(["noisy".to_owned()])
        .with_tenant_inflight_cap(3);
    for index in 0..12 {
        scheduler.push(queue_message("noisy", index));
    }
    for index in 0..4 {
        scheduler.push(queue_message("quiet-a", index));
        scheduler.push(queue_message("quiet-b", index));
    }

    let mut order = Vec::new();
    while let Some(message) = scheduler.pop_next() {
        if let PushQueuePayload::DeliveryBatch(batch) = message.payload {
            order.push(batch.app_id);
        }
    }

    assert_eq!(
        order
            .iter()
            .filter(|app_id| app_id.as_str() == "noisy")
            .count(),
        3
    );
    assert_eq!(
        order
            .iter()
            .filter(|app_id| app_id.as_str() == "quiet-a")
            .count(),
        3
    );
    assert_eq!(
        order
            .iter()
            .filter(|app_id| app_id.as_str() == "quiet-b")
            .count(),
        3
    );
    assert_ne!(order.first().map(String::as_str), Some("noisy"));
}

/// Fails the first dispatched batch with the supplied error, then accepts everything.
struct FailOnceDispatcher {
    inner: RecordingDispatcher,
    error: ProviderError,
    failed: AtomicUsize,
}

#[async_trait]
impl PushDispatcher for FailOnceDispatcher {
    fn provider(&self) -> PushProviderKind {
        PushProviderKind::Fcm
    }

    async fn dispatch(&self, batch: DeliveryBatch) -> Vec<DeliveryResult> {
        let results = self.inner.dispatch(batch).await;
        if self.failed.fetch_add(1, Ordering::SeqCst) > 0 {
            return results;
        }
        results
            .into_iter()
            .map(|mut result| {
                result.outcome = DeliveryOutcome::Retryable;
                result.provider_message_id = None;
                result.error = Some(self.error.clone());
                result
            })
            .collect()
    }

    async fn health_check(&self) -> HealthStatus {
        self.inner.health_check().await
    }
}

async fn run_two_publishes_with_first_failing(error: ProviderError) -> Vec<String> {
    let queue = Arc::new(MemoryPushQueue::new());
    let dispatcher = Arc::new(FailOnceDispatcher {
        inner: RecordingDispatcher::default(),
        error,
        failed: AtomicUsize::new(0),
    });
    for publish_id in ["publish-1", "publish-2"] {
        let mut batch = batch(PushProviderKind::Fcm);
        batch.publish_id = publish_id.to_owned();
        batch.jobs[0].publish_id = publish_id.to_owned();
        queue
            .produce(
                PushQueueStage::DeliveryJobs(PushProviderKind::Fcm),
                batch.queue_key(),
                PushQueuePayload::DeliveryBatch(Box::new(batch)),
            )
            .await
            .unwrap();
    }
    let mut worker =
        ProviderDispatchWorker::new(PushProviderKind::Fcm, queue.clone(), dispatcher.clone());
    worker.run_once("fcm").await.unwrap();
    worker.run_once("fcm").await.unwrap();
    dispatcher
        .inner
        .batches()
        .await
        .into_iter()
        .map(|batch| batch.publish_id)
        .collect()
}

#[tokio::test]
async fn per_payload_retry_hold_does_not_open_the_provider_circuit() {
    // Apple: "After 15 minutes, you can retry JSON payloads that receive 5XX." The hold
    // belongs to that payload; other publishes must keep flowing.
    let dispatched = run_two_publishes_with_first_failing(ProviderError {
        class: "unavailable".to_owned(),
        failure_class: ProviderFailureClass::ProviderTransient,
        reason: Some("InternalServerError".to_owned()),
        retry_after_ms: Some(now_ms() + 15 * 60 * 1_000),
    })
    .await;
    assert_eq!(
        dispatched,
        vec!["publish-1".to_owned(), "publish-2".to_owned()]
    );
}

#[tokio::test]
async fn provider_throttle_retry_after_still_opens_the_circuit() {
    let dispatched = run_two_publishes_with_first_failing(ProviderError {
        class: "quota".to_owned(),
        failure_class: ProviderFailureClass::ProviderQuota,
        reason: Some("TooManyRequests".to_owned()),
        retry_after_ms: Some(now_ms() + 60_000),
    })
    .await;
    assert_eq!(dispatched, vec!["publish-1".to_owned()]);
}

#[tokio::test]
async fn provider_worker_defers_future_batch_without_dispatching() {
    let queue = Arc::new(MemoryPushQueue::new());
    let dispatcher = Arc::new(RecordingDispatcher::default());
    let mut batch = batch(PushProviderKind::Fcm);
    let not_before_ms = now_ms().saturating_add(60_000);
    batch.jobs[0].not_before_ms = Some(not_before_ms);
    queue
        .produce(
            PushQueueStage::DeliveryJobs(PushProviderKind::Fcm),
            batch.queue_key(),
            PushQueuePayload::DeliveryBatch(Box::new(batch)),
        )
        .await
        .unwrap();

    let mut worker =
        ProviderDispatchWorker::new(PushProviderKind::Fcm, queue.clone(), dispatcher.clone());
    assert_eq!(worker.run_once("fcm").await.unwrap(), 1);

    assert!(dispatcher.batches().await.is_empty());
    let lag = queue
        .lag(PushQueueStage::DeliveryJobs(PushProviderKind::Fcm))
        .await
        .unwrap();
    assert_eq!(lag.ready_depth, 0);
    assert_eq!(lag.delayed_depth, 1);
    assert_eq!(
        queue
            .lag(PushQueueStage::DeliveryResults)
            .await
            .unwrap()
            .ready_depth,
        0
    );
}

#[tokio::test]
async fn provider_worker_expires_batch_without_dispatching() {
    let queue = Arc::new(MemoryPushQueue::new());
    let dispatcher = Arc::new(RecordingDispatcher::default());
    let mut batch = batch(PushProviderKind::Fcm);
    batch.jobs[0].expires_at_ms = Some(now_ms().saturating_sub(1));
    queue
        .produce(
            PushQueueStage::DeliveryJobs(PushProviderKind::Fcm),
            batch.queue_key(),
            PushQueuePayload::DeliveryBatch(Box::new(batch)),
        )
        .await
        .unwrap();

    let mut worker =
        ProviderDispatchWorker::new(PushProviderKind::Fcm, queue.clone(), dispatcher.clone());
    assert_eq!(worker.run_once("fcm").await.unwrap(), 1);

    assert!(dispatcher.batches().await.is_empty());
    let message = queue
        .consume(PushQueueStage::DeliveryResults, "feedback", 1, 30_000)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let PushQueuePayload::DeliveryFeedback(feedback) = message.payload else {
        panic!("expected delivery feedback");
    };
    assert_eq!(feedback.result.outcome, DeliveryOutcome::Expired);
}

#[tokio::test]
async fn provider_worker_dispatches_due_jobs_and_requeues_future_jobs() {
    let queue = Arc::new(MemoryPushQueue::new());
    let dispatcher = Arc::new(RecordingDispatcher::default());
    let mut batch = batch(PushProviderKind::Fcm);
    let mut future = batch.jobs[0].clone();
    future.device_id = Some("device-2".to_owned());
    future.not_before_ms = Some(now_ms().saturating_add(60_000));
    batch.jobs.push(future);
    queue
        .produce(
            PushQueueStage::DeliveryJobs(PushProviderKind::Fcm),
            batch.queue_key(),
            PushQueuePayload::DeliveryBatch(Box::new(batch)),
        )
        .await
        .unwrap();

    let mut worker =
        ProviderDispatchWorker::new(PushProviderKind::Fcm, queue.clone(), dispatcher.clone());
    assert_eq!(worker.run_once("fcm").await.unwrap(), 1);

    let batches = dispatcher.batches().await;
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].jobs.len(), 1);
    assert_eq!(batches[0].jobs[0].device_id.as_deref(), Some("device-1"));
    let delivery_lag = queue
        .lag(PushQueueStage::DeliveryJobs(PushProviderKind::Fcm))
        .await
        .unwrap();
    assert_eq!(delivery_lag.ready_depth, 0);
    assert_eq!(delivery_lag.delayed_depth, 1);
    assert_eq!(
        queue
            .lag(PushQueueStage::DeliveryResults)
            .await
            .unwrap()
            .ready_depth,
        1
    );
}

#[tokio::test]
async fn provider_worker_bounds_outbound_dispatch_batch_size() {
    let queue = Arc::new(MemoryPushQueue::new());
    let dispatcher = Arc::new(RecordingDispatcher::default());
    let mut batch = batch(PushProviderKind::Fcm);
    let template = batch.jobs[0].clone();
    batch.jobs = (0..5)
        .map(|index| {
            let mut job = template.clone();
            job.device_id = Some(format!("device-{index}"));
            job.recipient = PushRecipient::Fcm {
                registration_token: SecretString::new(format!("fcm-token-{index}")).unwrap(),
            };
            job
        })
        .collect();
    let original_keys = batch
        .jobs
        .iter()
        .map(DeliveryJob::idempotency_key)
        .collect::<Vec<_>>();
    queue
        .produce(
            PushQueueStage::DeliveryJobs(PushProviderKind::Fcm),
            batch.queue_key(),
            PushQueuePayload::DeliveryBatch(Box::new(batch)),
        )
        .await
        .unwrap();

    let mut worker =
        ProviderDispatchWorker::new(PushProviderKind::Fcm, queue.clone(), dispatcher.clone())
            .with_max_outbound_requests(2);
    assert_eq!(worker.run_once("fcm").await.unwrap(), 1);

    let batches = dispatcher.batches().await;
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.jobs.len())
            .collect::<Vec<_>>(),
        vec![2, 2, 1]
    );
    let redelivered_keys = batches
        .iter()
        .flat_map(|batch| batch.jobs.iter().map(DeliveryJob::idempotency_key))
        .collect::<Vec<_>>();
    assert_eq!(redelivered_keys, original_keys);
    assert_eq!(
        queue
            .lag(PushQueueStage::DeliveryResults)
            .await
            .unwrap()
            .ready_depth,
        5
    );
}

#[tokio::test]
async fn provider_dispatch_worker_releases_rate_limiter_permit_on_produce_error() {
    struct FailResultsProduceQueue {
        inner: Arc<MemoryPushQueue>,
        fail_results: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl PushQueue for FailResultsProduceQueue {
        fn backend(&self) -> crate::pipeline::PushQueueBackendKind {
            self.inner.backend()
        }

        async fn produce(
            &self,
            stage: PushQueueStage,
            key: String,
            payload: PushQueuePayload,
        ) -> crate::pipeline::PushQueueResult<String> {
            if stage == PushQueueStage::DeliveryResults
                && self.fail_results.load(std::sync::atomic::Ordering::Relaxed)
            {
                return Err(crate::pipeline::PushQueueError::Backend(
                    "injected delivery results produce failure".to_owned(),
                ));
            }
            self.inner.produce(stage, key, payload).await
        }

        async fn retry_at(
            &self,
            stage: PushQueueStage,
            key: String,
            payload: PushQueuePayload,
            not_before_ms: u64,
        ) -> crate::pipeline::PushQueueResult<String> {
            self.inner
                .retry_at(stage, key, payload, not_before_ms)
                .await
        }

        async fn consume(
            &self,
            stage: PushQueueStage,
            consumer_group: &str,
            max_messages: usize,
            lease_timeout_ms: u64,
        ) -> crate::pipeline::PushQueueResult<Vec<QueueMessage>> {
            self.inner
                .consume(stage, consumer_group, max_messages, lease_timeout_ms)
                .await
        }

        async fn ack(
            &self,
            token: crate::pipeline::QueueAckToken,
        ) -> crate::pipeline::PushQueueResult<()> {
            self.inner.ack(token).await
        }

        async fn nack(
            &self,
            token: crate::pipeline::QueueAckToken,
            retry_at_ms: Option<u64>,
        ) -> crate::pipeline::PushQueueResult<()> {
            self.inner.nack(token, retry_at_ms).await
        }

        async fn dead_letter(
            &self,
            token: crate::pipeline::QueueAckToken,
            reason: String,
        ) -> crate::pipeline::PushQueueResult<()> {
            self.inner.dead_letter(token, reason).await
        }

        async fn health(&self) -> crate::pipeline::PushQueueResult<crate::pipeline::QueueHealth> {
            self.inner.health().await
        }

        async fn lag(
            &self,
            stage: PushQueueStage,
        ) -> crate::pipeline::PushQueueResult<crate::pipeline::QueueLagMetrics> {
            self.inner.lag(stage).await
        }
    }

    let inner_queue = Arc::new(MemoryPushQueue::new());
    let fail_results = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let queue: crate::pipeline::DynPushQueue = Arc::new(FailResultsProduceQueue {
        inner: Arc::clone(&inner_queue),
        fail_results: Arc::clone(&fail_results),
    });
    let dispatcher = Arc::new(RecordingDispatcher::default());

    let mut worker = ProviderDispatchWorker::new(PushProviderKind::Fcm, queue.clone(), dispatcher);

    // Default AdaptiveRateLimiter limit is 100. Fail 105 times; without the RAII
    // permit guard, the lane wedges permanently after 100 errors.
    for index in 0..105 {
        let mut failing_batch = batch(PushProviderKind::Fcm);
        failing_batch.batch_id = format!("fail-batch-{index}");
        inner_queue
            .produce(
                PushQueueStage::DeliveryJobs(PushProviderKind::Fcm),
                failing_batch.queue_key(),
                PushQueuePayload::DeliveryBatch(Box::new(failing_batch)),
            )
            .await
            .unwrap();
        let err = worker.run_once("fcm").await.unwrap_err();
        assert!(err.to_string().contains("injected delivery results"));
    }

    fail_results.store(false, std::sync::atomic::Ordering::Relaxed);
    let mut recovery_batch = batch(PushProviderKind::Fcm);
    recovery_batch.batch_id = "recovery-batch".to_owned();
    inner_queue
        .produce(
            PushQueueStage::DeliveryJobs(PushProviderKind::Fcm),
            recovery_batch.queue_key(),
            PushQueuePayload::DeliveryBatch(Box::new(recovery_batch)),
        )
        .await
        .unwrap();

    assert_eq!(worker.run_once("fcm").await.unwrap(), 1);
    assert_eq!(
        inner_queue
            .lag(PushQueueStage::DeliveryResults)
            .await
            .unwrap()
            .ready_depth,
        1
    );
}

#[test]
fn provider_request_debug_redacts_credentials_and_tokens() {
    let request = ProviderHttpRequest {
        method: ProviderHttpMethod::Post,
        url: "https://push.example/send?token=secret-token".to_owned(),
        headers: BTreeMap::from([
            ("authorization".to_owned(), "Bearer secret".to_owned()),
            (
                "apns-channel-id".to_owned(),
                "sensitive-broadcast-channel".to_owned(),
            ),
            ("x-test".to_owned(), "visible".to_owned()),
        ]),
        authorization: SecretString::new("Bearer stored-secret").ok(),
        body: br#"{"token":"secret-token"}"#.to_vec(),
    };
    let debug = format!("{request:?}");
    assert!(!debug.contains("secret-token"));
    assert!(!debug.contains("Bearer secret"));
    assert!(!debug.contains("sensitive-broadcast-channel"));
    assert!(!debug.contains("stored-secret"));
    assert!(debug.contains("[REDACTED]"));
}

#[cfg(feature = "push-webpush")]
#[tokio::test]
async fn native_web_push_crypto_encrypts_and_signs_request() {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use p256::elliptic_curve::{Generate, sec1::ToSec1Point};

    let ua_secret = p256::SecretKey::generate();
    let ua_public = ua_secret.public_key();
    let auth_bytes = [7u8; 16];
    let p256dh =
        SecretString::new(URL_SAFE_NO_PAD.encode(ua_public.to_sec1_point(false).as_bytes()))
            .unwrap();
    let auth = SecretString::new(URL_SAFE_NO_PAD.encode(auth_bytes)).unwrap();
    let vapid_private = SecretString::new(URL_SAFE_NO_PAD.encode([1u8; 32])).unwrap();
    let crypto = NativeWebPushCrypto::new(
        vapid_private.expose_secret(),
        "mailto:push-admin@example.com",
    );
    let payload = br#"{"title":"Hello","body":"Body"}"#;

    let prepared = crypto
        .prepare_request(
            "https://push.example/subscription",
            &p256dh,
            &auth,
            payload,
            SecretString::new("unused-bearer").unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(prepared.headers["content-encoding"], "aes128gcm");
    assert_eq!(prepared.headers["content-type"], "application/octet-stream");
    let authorization = prepared.authorization.as_ref().unwrap();
    assert!(authorization.expose_secret().starts_with("vapid t="));
    assert!(!String::from_utf8_lossy(&prepared.body).contains("Hello"));

    let auth: [u8; 16] = auth_bytes;
    let decrypted =
        super::webpush::decrypt_webpush_payload(prepared.body, &ua_secret, &auth).unwrap();
    assert_eq!(decrypted, payload);
}

#[test]
fn invalid_token_classes_are_cleanup_signals() {
    let (_, error, _) = classify_webpush_response(&response(410, json!({})));
    let error = error.unwrap();
    assert_eq!(error.class, "invalid_token");
    assert_eq!(
        error.resolved_failure_class(),
        ProviderFailureClass::DeviceTerminal
    );
    let (_, error, _) = classify_apns_response(&response(410, json!({})));
    let error = error.unwrap();
    assert_eq!(error.class, "invalid_token");
    assert_eq!(
        error.resolved_failure_class(),
        ProviderFailureClass::DeviceTerminal
    );
}

fn cached_static_token(raw: &str, expires_at_ms: u64) -> CachedTokenProvider {
    CachedTokenProvider::new(Arc::new(StaticTokenSource::new(
        SecretString::new(raw).unwrap(),
        expires_at_ms,
    )))
}

fn batch(provider: PushProviderKind) -> DeliveryBatch {
    DeliveryBatch {
        app_id: "app-1".to_owned(),
        publish_id: "publish-1".to_owned(),
        provider,
        batch_id: "batch-1".to_owned(),
        jobs: vec![DeliveryJob {
            app_id: "app-1".to_owned(),
            publish_id: "publish-1".to_owned(),
            provider,
            batch_id: "batch-1".to_owned(),
            device_id: Some("device-1".to_owned()),
            recipient: recipient(provider),
            payload: Arc::new(PushPayload {
                template_id: None,
                template_data: json!({"k": "v"}),
                title: Some("Hello".to_owned()),
                body: Some("Body".to_owned()),
                icon: None,
                sound: None,
                collapse_key: Some("collapse".to_owned()),
                ..Default::default()
            }),
            rendered_payload: None,
            attempt: 1,
            first_attempt_at_ms: None,
            not_before_ms: None,
            expires_at_ms: None,
        }],
    }
}

fn parity_payload() -> PushPayload {
    PushPayload {
        template_id: None,
        template_data: json!({"marker": "generic"}),
        title: Some("Generic".to_owned()),
        body: Some("Body".to_owned()),
        icon: None,
        sound: None,
        collapse_key: Some("generic-collapse".to_owned()),
        ..Default::default()
    }
}

fn parity_overrides() -> Vec<ProviderOverridePayload> {
    vec![
        ProviderOverridePayload {
            provider: PushProviderKind::Fcm,
            payload: json!({
                "message": {
                    "notification": {"title": "fcm-preview", "body": "body"},
                    "data": {"marker": "fcm-preview"},
                    "android": {"priority": "HIGH"}
                }
            }),
        },
        ProviderOverridePayload {
            provider: PushProviderKind::Apns,
            payload: json!({
                "headers": {
                    "apns-push-type": "alert",
                    "apns-priority": "5",
                    "apns-collapse-id": "apns-collapse"
                },
                "aps": {"alert": "apns-preview"},
                "data": {"marker": "apns-preview"}
            }),
        },
        ProviderOverridePayload {
            provider: PushProviderKind::WebPush,
            payload: json!({
                "headers": {"ttl": 30, "urgency": "high", "topic": "web-topic"},
                "notification": {"title": "web-preview", "body": "body"},
                "data": {"marker": "web-preview"}
            }),
        },
        ProviderOverridePayload {
            provider: PushProviderKind::Hms,
            payload: json!({
                "message": {
                    "notification": {"title": "hms-preview", "body": "body"},
                    "data": {"marker": "hms-preview"}
                }
            }),
        },
        ProviderOverridePayload {
            provider: PushProviderKind::Wns,
            payload: json!({
                "type": "toast",
                "toast": {
                    "visual": {
                        "binding": {
                            "template": "ToastGeneric",
                            "text": ["wns-preview", "body"]
                        }
                    }
                },
                "data": {"marker": "wns-preview"}
            }),
        },
    ]
}

fn recipient(provider: PushProviderKind) -> PushRecipient {
    match provider {
        PushProviderKind::Fcm => PushRecipient::Fcm {
            registration_token: SecretString::new("fcm-token").unwrap(),
        },
        PushProviderKind::Apns => PushRecipient::Apns {
            device_token: SecretString::new("apns-token").unwrap(),
        },
        PushProviderKind::WebPush => PushRecipient::Web {
            endpoint: SecretString::new("https://push.example/subscription").unwrap(),
            p256dh: SecretString::new("p256dh").unwrap(),
            auth: SecretString::new("auth").unwrap(),
        },
        PushProviderKind::Hms => PushRecipient::Hms {
            registration_token: SecretString::new("hms-token").unwrap(),
        },
        PushProviderKind::Wns => PushRecipient::Wns {
            channel_uri: SecretString::new("https://wns.example/channel").unwrap(),
        },
        PushProviderKind::Realtime => PushRecipient::Realtime {
            channel: "push:device-1".to_owned(),
        },
    }
}

fn queue_message(app_id: &str, index: usize) -> QueueMessage {
    let mut batch = batch(PushProviderKind::Fcm);
    batch.app_id = app_id.to_owned();
    batch.batch_id = format!("batch-{index}");
    for job in &mut batch.jobs {
        job.app_id = app_id.to_owned();
        job.batch_id = batch.batch_id.clone();
    }
    QueueMessage {
        message_id: format!("{app_id}-{index}"),
        stage: PushQueueStage::DeliveryJobs(PushProviderKind::Fcm),
        key: batch.queue_key(),
        partition_key: app_id.to_owned(),
        partition: 0,
        payload: PushQueuePayload::DeliveryBatch(Box::new(batch)),
        attempt: 1,
        enqueued_at_ms: crate::pipeline::now_ms(),
        not_before_ms: None,
        lease_deadline_ms: 0,
        ack: crate::pipeline::QueueAckToken {
            stage: PushQueueStage::DeliveryJobs(PushProviderKind::Fcm),
            message_id: format!("{app_id}-{index}"),
        },
    }
}

fn response(status: u16, body: Value) -> ProviderHttpResponse {
    ProviderHttpResponse {
        status,
        headers: BTreeMap::new(),
        body: sonic_rs::to_vec(&body).unwrap(),
    }
}

fn apns_device_request_for(override_payload: Value, expires_at_ms: Option<u64>) -> DeliveryJob {
    let mut job = batch(PushProviderKind::Apns).jobs.remove(0);
    job.expires_at_ms = expires_at_ms;
    job.rendered_payload = Some(Arc::new(
        render_provider_payload(
            PushProviderKind::Apns,
            &job.payload,
            &[ProviderOverridePayload {
                provider: PushProviderKind::Apns,
                payload: override_payload,
            }],
        )
        .unwrap(),
    ));
    job
}

#[tokio::test]
async fn apns_device_requests_use_push_type_topics_ids_and_expiry() {
    let dispatcher = ApnsDispatcher::new(
        "com.example.app",
        cached_static_token("access-token", now_ms() + 600_000),
        MockHttpClient::with_responses(vec![]),
    );

    let generic = batch(PushProviderKind::Apns).jobs.remove(0);
    let request = dispatcher.build_request(&generic).await.unwrap();
    assert_eq!(request.headers["apns-topic"], "com.example.app");
    assert_eq!(request.headers["apns-push-type"], "alert");
    assert_eq!(
        request.headers["apns-id"].len(),
        36,
        "retries reuse a stable apns-id"
    );

    let voip = apns_device_request_for(
        json!({"headers": {"apns-push-type": "voip"}, "aps": {}, "callId": "c-1"}),
        Some(1_900_000_000_000),
    );
    let request = dispatcher.build_request(&voip).await.unwrap();
    assert_eq!(request.headers["apns-topic"], "com.example.app.voip");
    assert_eq!(request.headers["apns-expiration"], "1900000000");
    let body: Value = sonic_rs::from_slice(&request.body).unwrap();
    assert_eq!(body["callId"], "c-1", "custom keys stay next to aps");
    assert!(body.get("headers").is_none());

    for (push_type, topic) in [
        ("location", "com.example.app.location-query"),
        ("pushtotalk", "com.example.app.voip-ptt"),
        ("widgets", "com.example.app.push-type.widgets"),
        ("controls", "com.example.app.push-type.controls"),
        ("accessory", "com.example.app.push-type.accessory"),
        ("complication", "com.example.app.complication"),
        ("fileprovider", "com.example.app.pushkit.fileprovider"),
    ] {
        let job = apns_device_request_for(
            json!({"headers": {"apns-push-type": push_type, "apns-priority": "5"}, "aps": {}}),
            None,
        );
        let request = dispatcher.build_request(&job).await.unwrap();
        assert_eq!(request.headers["apns-topic"], topic, "{push_type}");
    }

    let low_power = apns_device_request_for(
        json!({
            "headers": {
                "apns-push-type": "background",
                "apns-priority": "1",
                "apns-id": "123e4567-e89b-12d3-a456-426614174000"
            },
            "aps": {"content-available": 1}
        }),
        None,
    );
    let request = dispatcher.build_request(&low_power).await.unwrap();
    assert_eq!(request.headers["apns-priority"], "1");
    assert_eq!(
        request.headers["apns-id"],
        "123e4567-e89b-12d3-a456-426614174000"
    );

    let urgent_background = apns_device_request_for(
        json!({"headers": {"apns-push-type": "background", "apns-priority": "10"}, "aps": {}}),
        None,
    );
    assert!(dispatcher.build_request(&urgent_background).await.is_err());

    let foreign_topic = apns_device_request_for(
        json!({"headers": {"apns-topic": "com.other.app"}, "aps": {}}),
        None,
    );
    assert!(dispatcher.build_request(&foreign_topic).await.is_err());

    let mdm_without_topic = apns_device_request_for(
        json!({"headers": {"apns-push-type": "mdm"}, "aps": {}}),
        None,
    );
    assert!(dispatcher.build_request(&mdm_without_topic).await.is_err());
}

#[tokio::test]
async fn apns_exact_topic_rejects_other_bundle_ids() {
    let shared = ApnsDispatcher::new(
        "com.example",
        cached_static_token("access-token", now_ms() + 600_000),
        MockHttpClient::with_responses(vec![]),
    );
    let exact = shared.clone().with_exact_topic();
    let job = |push_type: &str, topic: &str| {
        apns_device_request_for(
            json!({
                "headers": {
                    "apns-push-type": push_type,
                    "apns-topic": topic,
                    "apns-priority": "5"
                },
                "aps": {}
            }),
            None,
        )
    };

    for (push_type, topic) in [
        ("alert", "com.example.other"),
        ("alert", "com.example.voip"),
        ("voip", "com.example.other.voip"),
        ("mdm", "com.apple.mgmt.External.other"),
        ("mdm", "com.example"),
    ] {
        let job = job(push_type, topic);
        assert!(shared.build_request(&job).await.is_ok(), "{topic}");
        let error = exact.build_request(&job).await.unwrap_err();
        assert_eq!(
            error.failure_class,
            ProviderFailureClass::CallerPayload,
            "{push_type} {topic}"
        );
    }

    for (push_type, topic) in [
        ("alert", "com.example"),
        ("background", "com.example"),
        ("voip", "com.example.voip"),
        ("widgets", "com.example.push-type.widgets"),
    ] {
        let request = exact.build_request(&job(push_type, topic)).await.unwrap();
        assert_eq!(request.headers["apns-topic"], topic);
    }

    let derived = apns_device_request_for(
        json!({"headers": {"apns-push-type": "voip"}, "aps": {}}),
        None,
    );
    let request = exact.build_request(&derived).await.unwrap();
    assert_eq!(request.headers["apns-topic"], "com.example.voip");
}

#[tokio::test]
async fn web_push_requests_keep_headers_out_of_the_message_and_hash_long_topics() {
    let dispatcher = WebPushDispatcher::new(
        "https://updates.push.services.mozilla.com",
        cached_static_token("access-token", now_ms() + 600_000),
        Arc::new(PassthroughWebPushCrypto),
        MockHttpClient::with_responses(vec![]),
    );
    let mut job = batch(PushProviderKind::WebPush).jobs.remove(0);
    let mut payload = (*job.payload).clone();
    payload.collapse_key = Some("messages:conversation-42".to_owned());
    job.payload = Arc::new(payload);
    job.expires_at_ms = Some(now_ms() + 3_600_000);

    let request = dispatcher.build_request(&job).await.unwrap();
    let topic = &request.headers["topic"];
    assert_eq!(topic.len(), 32);
    assert!(topic.bytes().all(|byte| byte.is_ascii_alphanumeric()));
    let ttl: u64 = request.headers["ttl"].parse().unwrap();
    assert!((3_590..=3_600).contains(&ttl), "ttl follows expiresAt");
    let body: Value = sonic_rs::from_slice(&request.body).unwrap();
    assert!(body.get("headers").is_none());
    assert_eq!(body["notification"]["tag"], "messages:conversation-42");
}

#[tokio::test]
async fn fcm_requests_carry_expiry_as_android_ttl() {
    let dispatcher = FcmDispatcher::new(
        "project-1",
        cached_static_token("access-token", now_ms() + 600_000),
        MockHttpClient::with_responses(vec![]),
    );
    let mut job = batch(PushProviderKind::Fcm).jobs.remove(0);
    job.expires_at_ms = Some(now_ms() + 86_400_000);
    let request = dispatcher.build_request(&job).await.unwrap();
    let body: Value = sonic_rs::from_slice(&request.body).unwrap();
    let ttl = body["message"]["android"]["ttl"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(ttl.ends_with('s'));
    let seconds: u64 = ttl.trim_end_matches('s').parse().unwrap();
    assert!((86_390..=86_400).contains(&seconds));

    job.expires_at_ms = Some(now_ms() + 30 * 86_400_000);
    let request = dispatcher.build_request(&job).await.unwrap();
    let body: Value = sonic_rs::from_slice(&request.body).unwrap();
    assert_eq!(
        body["message"]["android"]["ttl"], "2419200s",
        "FCM rejects a ttl above 28 days, so it is capped"
    );
}
