use super::*;
use crate::error::Result;
use crate::versioned_messages::{
    FieldPatch, MessageAction, MessageAppend, MessageFieldDelta, MessageSerial, VersionMetadata,
    VersionSerial, VersionedMessage,
};
use async_trait::async_trait;
use sockudo_protocol::messages::{AiExtras, MessageData, MessageExtras};
use sonic_rs::JsonValueTrait;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Barrier;

mod append_storage;

fn version(serial: &str, timestamp_ms: i64) -> VersionMetadata {
    VersionMetadata {
        serial: VersionSerial::new(serial).unwrap(),
        client_id: Some("user-1".to_string()),
        timestamp_ms,
        description: None,
        metadata: None,
    }
}

fn base_record(
    message_serial: &str,
    history_serial: u64,
    delivery_serial: u64,
) -> StoredVersionRecord {
    StoredVersionRecord {
        app_id: "app".to_string(),
        channel: "chat".to_string(),
        original_client_id: Some("user-1".to_string()),
        envelope: None,
        message: VersionedMessage::new_create(
            MessageSerial::new(message_serial).unwrap(),
            version("ver:1", 1),
            history_serial,
            delivery_serial,
            Some("chat.message".to_string()),
            Some(MessageData::String("hello".to_string())),
            Some(MessageExtras {
                headers: None,
                ephemeral: Some(false),
                idempotency_key: None,
                push: None,
                echo: None,
                ai: None,
                opaque: Default::default(),
            }),
        ),
    }
}

fn ai_record(message_serial: &str, delivery_serial: u64, status: &str) -> StoredVersionRecord {
    let mut record = base_record(message_serial, delivery_serial, delivery_serial);
    record.message.extras = Some(MessageExtras {
        ai: Some(AiExtras {
            opaque: Default::default(),
            transport: Some(HashMap::from([("status".to_string(), status.to_string())])),
            codec: None,
        }),
        ..Default::default()
    });
    record
}

struct CountingBlockVersionStore {
    inner: MemoryVersionStore,
    single_calls: AtomicU64,
    block_calls: AtomicU64,
    latest_row_calls: AtomicU64,
    latest_history_calls: AtomicU64,
}

impl CountingBlockVersionStore {
    fn new() -> Self {
        Self {
            inner: MemoryVersionStore::new(),
            single_calls: AtomicU64::new(0),
            block_calls: AtomicU64::new(0),
            latest_row_calls: AtomicU64::new(0),
            latest_history_calls: AtomicU64::new(0),
        }
    }
}

#[async_trait]
impl VersionStore for CountingBlockVersionStore {
    async fn ensure_stream_id(&self, app_id: &str, channel: &str) -> Result<String> {
        self.inner.ensure_stream_id(app_id, channel).await
    }

    async fn reserve_delivery_position(
        &self,
        app_id: &str,
        channel: &str,
    ) -> Result<VersionWriteReservation> {
        self.single_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.reserve_delivery_position(app_id, channel).await
    }

    async fn reserve_delivery_positions(
        &self,
        app_id: &str,
        channel: &str,
        block_size: u64,
    ) -> Result<VersionWriteReservationBlock> {
        self.block_calls.fetch_add(1, Ordering::Relaxed);
        self.inner
            .reserve_delivery_positions(app_id, channel, block_size)
            .await
    }

    async fn append_version(&self, record: StoredVersionRecord) -> Result<()> {
        self.inner.append_version(record).await
    }

    async fn get_latest(
        &self,
        app_id: &str,
        channel: &str,
        message_serial: &MessageSerial,
    ) -> Result<Option<StoredVersionRecord>> {
        self.latest_row_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.get_latest(app_id, channel, message_serial).await
    }

    async fn get_versions(&self, request: VersionStoreReadRequest) -> Result<VersionStorePage> {
        self.inner.get_versions(request).await
    }

    async fn replay_after(
        &self,
        request: VersionReplayRequest,
    ) -> Result<Vec<StoredVersionRecord>> {
        self.inner.replay_after(request).await
    }

    async fn latest_by_history(
        &self,
        app_id: &str,
        channel: &str,
    ) -> Result<Vec<StoredVersionRecord>> {
        self.latest_history_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.latest_by_history(app_id, channel).await
    }

    async fn stream_state(&self, app_id: &str, channel: &str) -> Result<VersionStreamState> {
        self.inner.stream_state(app_id, channel).await
    }
}

#[tokio::test]
async fn default_batch_projection_uses_one_history_read_and_zero_row_reads() {
    let store = CountingBlockVersionStore::new();
    store
        .append_version(base_record("msg:1", 10, 1))
        .await
        .unwrap();
    store
        .append_version(base_record("msg:2", 20, 2))
        .await
        .unwrap();

    let requested = vec![
        MessageSerial::new("msg:2").unwrap(),
        MessageSerial::new("missing").unwrap(),
        MessageSerial::new("msg:1").unwrap(),
    ];
    let projected = store
        .get_latest_batch("app", "chat", &requested)
        .await
        .unwrap();

    assert_eq!(projected.len(), 2);
    assert_eq!(projected[&requested[0]].history_serial(), 20);
    assert_eq!(projected[&requested[2]].history_serial(), 10);
    assert_eq!(store.latest_history_calls.load(Ordering::Relaxed), 1);
    assert_eq!(store.latest_row_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn memory_batch_projection_returns_latest_records_for_requested_serials() {
    let store = MemoryVersionStore::new();
    let create = base_record("msg:1", 10, 1);
    store.append_version(create.clone()).await.unwrap();
    store
        .append_version(StoredVersionRecord {
            message: create
                .message
                .apply_mutation(
                    MessageAction::Update,
                    version("ver:2", 2),
                    2,
                    MessageFieldDelta::default(),
                )
                .unwrap(),
            ..create
        })
        .await
        .unwrap();

    let serial = MessageSerial::new("msg:1").unwrap();
    let missing = MessageSerial::new("msg:missing").unwrap();
    let projected = store
        .get_latest_batch("app", "chat", &[serial.clone(), missing.clone()])
        .await
        .unwrap();

    assert_eq!(projected[&serial].version_serial().as_str(), "ver:2");
    assert!(!projected.contains_key(&missing));
}

#[tokio::test]
async fn memory_store_returns_latest_visible_by_version_serial() {
    let store = MemoryVersionStore::new();
    let create = base_record("msg:1", 10, 1);
    store.append_version(create.clone()).await.unwrap();

    let update = StoredVersionRecord {
        message: create
            .message
            .apply_mutation(
                MessageAction::Update,
                version("ver:9", 2),
                2,
                MessageFieldDelta {
                    data: FieldPatch::Replace(MessageData::String("patched".to_string())),
                    ..Default::default()
                },
            )
            .unwrap(),
        ..create.clone()
    };
    store.append_version(update.clone()).await.unwrap();

    let latest = store
        .get_latest("app", "chat", &MessageSerial::new("msg:1").unwrap())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(latest.version_serial().as_str(), "ver:9");
    assert_eq!(
        latest.message.data.unwrap().into_string().as_deref(),
        Some("patched")
    );
}

#[tokio::test]
async fn memory_store_pages_version_history() {
    let store = MemoryVersionStore::new();
    let create = base_record("msg:1", 10, 1);
    store.append_version(create.clone()).await.unwrap();

    let update_1 = StoredVersionRecord {
        message: create
            .message
            .apply_mutation(
                MessageAction::Update,
                version("ver:2", 2),
                2,
                MessageFieldDelta::default(),
            )
            .unwrap(),
        ..create.clone()
    };
    let update_2 = StoredVersionRecord {
        message: update_1
            .message
            .apply_mutation(
                MessageAction::Delete,
                version("ver:3", 3),
                3,
                MessageFieldDelta::default(),
            )
            .unwrap(),
        ..create.clone()
    };

    store.append_version(update_1).await.unwrap();
    store.append_version(update_2).await.unwrap();

    let page = store
        .get_versions(VersionStoreReadRequest {
            app_id: "app".to_string(),
            channel: "chat".to_string(),
            message_serial: MessageSerial::new("msg:1").unwrap(),
            direction: VersionStoreDirection::NewestFirst,
            limit: 2,
            cursor: None,
        })
        .await
        .unwrap();

    assert_eq!(page.items.len(), 2);
    assert!(page.has_more);
    assert_eq!(page.items[0].version_serial().as_str(), "ver:3");
    assert_eq!(page.items[1].version_serial().as_str(), "ver:2");
    assert!(page.next_cursor.is_some());
}

#[tokio::test]
async fn memory_store_projects_latest_by_history_order() {
    let store = MemoryVersionStore::new();
    let first = base_record("msg:1", 10, 1);
    let second = base_record("msg:2", 20, 2);
    store.append_version(second.clone()).await.unwrap();
    store.append_version(first.clone()).await.unwrap();

    let latest = store.latest_by_history("app", "chat").await.unwrap();
    assert_eq!(latest.len(), 2);
    assert_eq!(latest[0].message_serial().as_str(), "msg:1");
    assert_eq!(latest[1].message_serial().as_str(), "msg:2");
}

#[tokio::test]
async fn memory_store_replays_in_delivery_order() {
    let store = MemoryVersionStore::new();
    let first = base_record("msg:1", 10, 1);
    let second = base_record("msg:2", 20, 2);
    store.append_version(first).await.unwrap();
    store.append_version(second).await.unwrap();

    let replay = store
        .replay_after(VersionReplayRequest {
            app_id: "app".to_string(),
            channel: "chat".to_string(),
            after_delivery_serial: 0,
            limit: 10,
        })
        .await
        .unwrap();

    assert_eq!(replay.len(), 2);
    assert_eq!(replay[0].delivery_serial(), 1);
    assert_eq!(replay[1].delivery_serial(), 2);
}

#[tokio::test]
async fn memory_store_reserves_delivery_positions_with_stable_stream_id() {
    let store = MemoryVersionStore::new();
    let first = store
        .reserve_delivery_position("app", "chat")
        .await
        .unwrap();
    let second = store
        .reserve_delivery_position("app", "chat")
        .await
        .unwrap();

    assert_eq!(first.stream_id, second.stream_id);
    assert_eq!(first.delivery_serial, 1);
    assert_eq!(second.delivery_serial, 2);
}

#[tokio::test]
async fn leased_store_reserves_gapless_serials_with_amortized_backend_calls() {
    let inner = Arc::new(CountingBlockVersionStore::new());
    let store = Arc::new(LeasedVersionStore::new(inner.clone(), 128));
    let handles = (0..1_000)
        .map(|_| {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .reserve_delivery_position("app", "chat")
                    .await
                    .unwrap()
                    .delivery_serial
            })
        })
        .collect::<Vec<_>>();

    let mut serials = Vec::with_capacity(handles.len());
    for handle in handles {
        serials.push(handle.await.unwrap());
    }
    serials.sort_unstable();

    assert_eq!(serials.len(), 1_000);
    for (index, serial) in serials.into_iter().enumerate() {
        assert_eq!(serial, index as u64 + 1);
    }
    assert_eq!(inner.single_calls.load(Ordering::Relaxed), 0);
    assert_eq!(inner.block_calls.load(Ordering::Relaxed), 8);
}

#[tokio::test]
async fn leased_store_discards_stale_local_range_when_reserving_after_latest() {
    let inner = Arc::new(CountingBlockVersionStore::new());
    let node_a = LeasedVersionStore::new(inner.clone(), 128);
    let node_b = LeasedVersionStore::new(inner.clone(), 128);

    let first = node_a
        .reserve_delivery_position("app", "chat")
        .await
        .unwrap();
    let advanced = node_b
        .reserve_delivery_position_after("app", "chat", first.delivery_serial)
        .await
        .unwrap();
    let after_advanced = node_a
        .reserve_delivery_position_after("app", "chat", advanced.delivery_serial)
        .await
        .unwrap();

    assert_eq!(first.delivery_serial, 1);
    assert_eq!(advanced.delivery_serial, 129);
    assert!(after_advanced.delivery_serial > advanced.delivery_serial);
    assert_eq!(inner.single_calls.load(Ordering::Relaxed), 0);
    assert_eq!(inner.block_calls.load(Ordering::Relaxed), 3);
}

struct GateOnceBlockVersionStore {
    inner: MemoryVersionStore,
    calls: std::sync::atomic::AtomicUsize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl GateOnceBlockVersionStore {
    fn new() -> Self {
        Self {
            inner: MemoryVersionStore::new(),
            calls: std::sync::atomic::AtomicUsize::new(0),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }
    }
}

#[async_trait::async_trait]
impl VersionStore for GateOnceBlockVersionStore {
    async fn ensure_stream_id(&self, app_id: &str, channel: &str) -> Result<String> {
        self.inner.ensure_stream_id(app_id, channel).await
    }

    async fn reserve_delivery_position(
        &self,
        app_id: &str,
        channel: &str,
    ) -> Result<VersionWriteReservation> {
        self.inner.reserve_delivery_position(app_id, channel).await
    }

    async fn reserve_delivery_positions(
        &self,
        app_id: &str,
        channel: &str,
        block_size: u64,
    ) -> Result<VersionWriteReservationBlock> {
        if self.calls.fetch_add(1, Ordering::Relaxed) == 0 {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner
            .reserve_delivery_positions(app_id, channel, block_size)
            .await
    }

    async fn append_version(&self, record: StoredVersionRecord) -> Result<()> {
        self.inner.append_version(record).await
    }

    async fn commit_create(&self, request: VersionCreateRequest) -> Result<VersionCreateResult> {
        self.inner.commit_create(request).await
    }

    async fn compare_and_apply(
        &self,
        request: VersionMutationRequest,
    ) -> Result<VersionMutationResult> {
        self.inner.compare_and_apply(request).await
    }

    async fn get_latest(
        &self,
        app_id: &str,
        channel: &str,
        message_serial: &MessageSerial,
    ) -> Result<Option<StoredVersionRecord>> {
        self.inner.get_latest(app_id, channel, message_serial).await
    }

    async fn get_latest_batch(
        &self,
        app_id: &str,
        channel: &str,
        message_serials: &[MessageSerial],
    ) -> Result<std::collections::BTreeMap<MessageSerial, StoredVersionRecord>> {
        self.inner
            .get_latest_batch(app_id, channel, message_serials)
            .await
    }

    async fn get_versions(&self, request: VersionStoreReadRequest) -> Result<VersionStorePage> {
        self.inner.get_versions(request).await
    }

    async fn replay_after(
        &self,
        request: VersionReplayRequest,
    ) -> Result<Vec<StoredVersionRecord>> {
        self.inner.replay_after(request).await
    }

    async fn latest_by_history(
        &self,
        app_id: &str,
        channel: &str,
    ) -> Result<Vec<StoredVersionRecord>> {
        self.inner.latest_by_history(app_id, channel).await
    }

    async fn stream_state(&self, app_id: &str, channel: &str) -> Result<VersionStreamState> {
        self.inner.stream_state(app_id, channel).await
    }

    async fn purge_before(&self, before_ms: i64, batch_size: usize) -> Result<(u64, bool)> {
        self.inner.purge_before(before_ms, batch_size).await
    }
}

#[tokio::test]
async fn leased_store_releases_in_flight_waiters_when_leader_is_cancelled() {
    let inner = Arc::new(GateOnceBlockVersionStore::new());
    let store = Arc::new(LeasedVersionStore::new(inner.clone(), 8));

    let leader_store = Arc::clone(&store);
    let leader =
        tokio::spawn(async move { leader_store.reserve_delivery_position("app", "chat").await });

    inner.entered.notified().await;

    let waiter_store = Arc::clone(&store);
    let waiter = tokio::spawn(async move {
        waiter_store
            .reserve_delivery_position("app", "chat")
            .await
            .unwrap()
    });

    // Yield briefly so the waiter joins the in-flight single-flight list.
    tokio::task::yield_now().await;

    // Abort the leader mid-await: its RAII guard must clear `in_flight` and wake waiters.
    leader.abort();
    let _ = leader.await;

    let reservation = tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
        .await
        .expect("waiter hung permanently after cancelled leader reservation")
        .unwrap();
    assert_eq!(reservation.delivery_serial, 1);
}

#[tokio::test]
async fn memory_store_rejects_duplicate_channel_delivery_serial() {
    let store = MemoryVersionStore::new();
    let first = base_record("msg:1", 10, 1);
    let second = base_record("msg:2", 20, 1);
    store.append_version(first).await.unwrap();

    let error = store.append_version(second).await.unwrap_err();
    assert!(
        error.to_string().contains("duplicate delivery_serial"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn memory_store_rejects_invalid_append_without_corrupting_chain() {
    let store = MemoryVersionStore::new();
    let create = base_record("msg:1", 10, 1);
    store.append_version(create.clone()).await.unwrap();

    let mut invalid = StoredVersionRecord {
        message: create
            .message
            .apply_mutation(
                MessageAction::Update,
                version("ver:2", 2),
                2,
                MessageFieldDelta::default(),
            )
            .unwrap(),
        ..create.clone()
    };
    invalid.message.identity.history_serial = 99;

    let error = store.append_version(invalid).await.unwrap_err();
    assert!(
        error.to_string().contains("mixed history_serial"),
        "unexpected error: {error}"
    );

    let latest = store
        .get_latest("app", "chat", &MessageSerial::new("msg:1").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.version_serial().as_str(), "ver:1");
    assert_eq!(latest.history_serial(), 10);

    let replay = store
        .replay_after(VersionReplayRequest {
            app_id: "app".to_string(),
            channel: "chat".to_string(),
            after_delivery_serial: 0,
            limit: 10,
        })
        .await
        .unwrap();
    assert_eq!(replay.len(), 1);
    assert_eq!(replay[0].version_serial().as_str(), "ver:1");
}

#[tokio::test]
async fn memory_store_aggregates_many_appends_for_latest_and_history_reads() {
    let store = MemoryVersionStore::new();
    let mut current = base_record("msg:1", 10, 1);
    current.message.data = Some(MessageData::String("start".to_string()));
    current.message.version.serial = VersionSerial::new("ver:00000000000000000001").unwrap();
    store.append_version(current.clone()).await.unwrap();

    for index in 0..128 {
        let next = StoredVersionRecord {
            message: current
                .message
                .apply_append(
                    version(&format!("ver:{:020}", index + 2), index + 2),
                    index as u64 + 2,
                    MessageAppend {
                        data_fragment: format!(":{index}"),
                        extras: None,
                    },
                )
                .unwrap(),
            ..current.clone()
        };
        store.append_version(next.clone()).await.unwrap();
        current = next;
    }

    let latest = store
        .get_latest("app", "chat", &MessageSerial::new("msg:1").unwrap())
        .await
        .unwrap()
        .unwrap();
    let projected = store.latest_by_history("app", "chat").await.unwrap();

    assert_eq!(projected.len(), 1);
    assert_eq!(latest.version_serial(), projected[0].version_serial());
    assert_eq!(
        latest.message.data.unwrap().into_string(),
        projected[0].message.data.clone().unwrap().into_string()
    );
    assert_eq!(
        projected[0]
            .message
            .data
            .clone()
            .unwrap()
            .into_string()
            .unwrap(),
        (0..128).fold("start".to_string(), |mut acc, index| {
            acc.push_str(&format!(":{index}"));
            acc
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn atomic_compare_and_apply_preserves_one_hundred_concurrent_append_fragments() {
    const APPEND_COUNT: usize = 100;

    let store = Arc::new(MemoryVersionStore::new());
    let version_counter = Arc::new(AtomicU64::new(2));
    let mut create = base_record("msg:concurrent", 10, 1);
    create.message.data = Some(MessageData::String("start".to_string()));
    create.message.version.serial = VersionSerial::new("ver:00000000000000000001").unwrap();
    store.append_version(create).await.unwrap();

    let barrier = Arc::new(Barrier::new(APPEND_COUNT + 1));
    let mut tasks = Vec::with_capacity(APPEND_COUNT);
    for index in 0..APPEND_COUNT {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        let version_counter = Arc::clone(&version_counter);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            let fragment = format!("|{index:03}");
            loop {
                let current = store
                    .get_latest(
                        "app",
                        "chat",
                        &MessageSerial::new("msg:concurrent").unwrap(),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                let serial = version_counter.fetch_add(1, Ordering::Relaxed);
                let result = store
                    .compare_and_apply(VersionMutationRequest {
                        app_id: "app".to_string(),
                        channel: "chat".to_string(),
                        message_serial: MessageSerial::new("msg:concurrent").unwrap(),
                        expected: VersionPrecondition::from_record(&current),
                        version: version(&format!("ver:{serial:020}"), serial as i64),
                        mutation: VersionMutation::Append(MessageAppend {
                            data_fragment: fragment.clone(),
                            extras: None,
                        }),
                        idempotency: None,
                        limits: VersionMutationLimits::default(),
                    })
                    .await
                    .unwrap();
                match result {
                    VersionMutationResult::Applied { .. } => break,
                    VersionMutationResult::Conflict { .. } => continue,
                    other => panic!("unexpected atomic append outcome: {other:?}"),
                }
            }
        }));
    }

    barrier.wait().await;
    for task in tasks {
        task.await.unwrap();
    }

    let latest = store
        .get_latest(
            "app",
            "chat",
            &MessageSerial::new("msg:concurrent").unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    let data = latest
        .message
        .data
        .and_then(MessageData::into_string)
        .unwrap();
    assert_eq!(data.len(), "start".len() + APPEND_COUNT * "|000".len());
    for index in 0..APPEND_COUNT {
        assert_eq!(data.matches(&format!("|{index:03}")).count(), 1);
    }
}

#[tokio::test]
async fn atomic_create_abort_before_commit_does_not_expose_recovery_gap() {
    let store = MemoryVersionStore::new();
    let rejected = store
        .commit_create(VersionCreateRequest {
            record: base_record("msg:rejected", 10, 0),
            limits: VersionCreateLimits {
                max_accumulated_message_bytes: Some(1),
                max_open_streaming_messages_per_channel: None,
            },
        })
        .await
        .unwrap();
    assert!(matches!(
        rejected,
        VersionCreateResult::Rejected(VersionCreateRejection::AccumulatedMessageBytes { limit: 1 })
    ));

    let committed = store
        .commit_create(VersionCreateRequest {
            record: base_record("msg:committed", 11, 0),
            limits: VersionCreateLimits::default(),
        })
        .await
        .unwrap();
    let VersionCreateResult::Applied { record, .. } = committed else {
        panic!("expected create to commit after the rejected transaction");
    };
    assert_eq!(record.delivery_serial(), 1);

    let replay = store
        .replay_after(VersionReplayRequest {
            app_id: "app".to_string(),
            channel: "chat".to_string(),
            after_delivery_serial: 0,
            limit: 10,
        })
        .await
        .expect("an aborted atomic create must not advance replay continuity");
    assert_eq!(replay.len(), 1);
    assert_eq!(replay[0].delivery_serial(), 1);
}

#[tokio::test]
async fn atomic_mutation_id_replay_returns_original_receipt_and_rejects_payload_change() {
    let store = MemoryVersionStore::new();
    let create = base_record("msg:idempotent", 10, 1);
    store.append_version(create.clone()).await.unwrap();
    let request = VersionMutationRequest {
        app_id: "app".to_string(),
        channel: "chat".to_string(),
        message_serial: create.message_serial().clone(),
        expected: VersionPrecondition::from_record(&create),
        version: VersionMetadata {
            serial: VersionSerial::new("ver:2").unwrap(),
            client_id: Some("operation-client".to_string()),
            timestamp_ms: 777,
            description: Some("operation description".to_string()),
            metadata: Some(sonic_rs::json!({"source": "compatibility"})),
        },
        mutation: VersionMutation::Append(MessageAppend {
            data_fragment: " world".to_string(),
            extras: None,
        }),
        idempotency: Some(crate::message_envelope::PublishIdempotencyMetadata {
            cache_key: "operation-key".to_string(),
            payload_fingerprint: "fingerprint-a".to_string(),
        }),
        limits: VersionMutationLimits::default(),
    };

    let first = store.compare_and_apply(request.clone()).await.unwrap();
    let VersionMutationResult::Applied {
        record: applied, ..
    } = first
    else {
        panic!("first operation must apply");
    };
    assert_eq!(applied.message.version.serial.as_str(), "ver:2");
    assert_eq!(applied.message.version.timestamp_ms, 777);
    assert_eq!(
        applied.message.version.client_id.as_deref(),
        Some("operation-client")
    );
    assert_eq!(
        applied.message.version.description.as_deref(),
        Some("operation description")
    );
    assert_eq!(
        applied
            .message
            .version
            .metadata
            .as_ref()
            .and_then(|value| value.get("source"))
            .and_then(sonic_rs::Value::as_str),
        Some("compatibility")
    );
    let envelope_version = applied
        .envelope
        .as_ref()
        .and_then(|envelope| envelope.version.as_ref())
        .expect("operation metadata must be retained in the commit envelope");
    assert_eq!(envelope_version.serial.as_str(), "ver:2");
    assert_eq!(envelope_version.timestamp_ms, 777);
    assert_eq!(
        envelope_version.client_id.as_deref(),
        Some("operation-client")
    );
    assert_eq!(
        envelope_version.description.as_deref(),
        Some("operation description")
    );
    let duplicate = store.compare_and_apply(request.clone()).await.unwrap();
    let VersionMutationResult::Duplicate { record, .. } = duplicate else {
        panic!("same operation must return its committed receipt");
    };
    assert_eq!(record.version_serial(), applied.version_serial());
    assert_eq!(record.delivery_serial(), applied.delivery_serial());

    let mut changed = request;
    changed.idempotency.as_mut().unwrap().payload_fingerprint = "fingerprint-b".to_string();
    assert!(matches!(
        store.compare_and_apply(changed).await,
        Err(crate::error::Error::IdempotencyConflict)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn atomic_terminal_race_applies_one_terminal_append_and_rejects_the_other() {
    let store = Arc::new(MemoryVersionStore::new());
    let create = ai_record("msg:terminal", 1, "streaming");
    store.append_version(create.clone()).await.unwrap();
    let barrier = Arc::new(Barrier::new(3));
    let tasks = ["complete", "cancelled"].map(|status| {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        let create = create.clone();
        tokio::spawn(async move {
            barrier.wait().await;
            store
                .compare_and_apply(VersionMutationRequest {
                    app_id: "app".to_string(),
                    channel: "chat".to_string(),
                    message_serial: create.message_serial().clone(),
                    expected: VersionPrecondition::from_record(&create),
                    version: version(&format!("ver:{status}"), 2),
                    mutation: VersionMutation::Append(MessageAppend {
                        data_fragment: String::new(),
                        extras: ai_record("ignored", 0, status).message.extras,
                    }),
                    idempotency: None,
                    limits: VersionMutationLimits {
                        reject_append_after_terminal: true,
                        ..Default::default()
                    },
                })
                .await
                .unwrap()
        })
    });
    barrier.wait().await;
    let [first, second] = tasks;
    let outcomes = [first.await.unwrap(), second.await.unwrap()];
    assert_eq!(
        outcomes
            .iter()
            .filter(|result| matches!(result, VersionMutationResult::Applied { .. }))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|result| {
                matches!(
                    result,
                    VersionMutationResult::Conflict { .. }
                        | VersionMutationResult::Rejected(
                            VersionMutationRejection::TerminalMessage
                        )
                )
            })
            .count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_store_two_node_create_admission_enforces_open_stream_limit_atomically() {
    let durable_store = Arc::new(MemoryVersionStore::new());
    let node_a = Arc::clone(&durable_store);
    let node_b = Arc::clone(&durable_store);
    let barrier = Arc::new(Barrier::new(3));
    let handles = [(node_a, "msg:a"), (node_b, "msg:b")].map(|(store, serial)| {
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            barrier.wait().await;
            store
                .commit_create(VersionCreateRequest {
                    record: ai_record(serial, 0, "streaming"),
                    limits: VersionCreateLimits {
                        max_accumulated_message_bytes: None,
                        max_open_streaming_messages_per_channel: Some(1),
                    },
                })
                .await
                .unwrap()
        })
    });
    barrier.wait().await;
    let [first, second] = handles;
    let outcomes = [first.await.unwrap(), second.await.unwrap()];
    assert_eq!(
        outcomes
            .iter()
            .filter(|result| matches!(result, VersionCreateResult::Applied { .. }))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|result| {
                matches!(
                    result,
                    VersionCreateResult::Rejected(VersionCreateRejection::OpenStreamingMessages {
                        limit: 1
                    })
                )
            })
            .count(),
        1
    );
}

#[tokio::test]
async fn memory_store_preserves_channel_delivery_order_under_concurrent_appends() {
    let store = MemoryVersionStore::new();
    for index in 0..100 {
        let reservation = store
            .reserve_delivery_position("app", "chat")
            .await
            .unwrap();
        let mut create = base_record(
            &format!("msg:{index}"),
            index as u64 + 1,
            reservation.delivery_serial,
        );
        create.message.version.serial = VersionSerial::new(format!("ver:{index}:0")).unwrap();
        store.append_version(create).await.unwrap();
    }

    let handles = (0..100)
        .map(|index| {
            let store = store.clone();
            tokio::spawn(async move {
                for append_index in 0..3 {
                    let serial = MessageSerial::new(format!("msg:{index}")).unwrap();
                    let current = store
                        .get_latest("app", "chat", &serial)
                        .await
                        .unwrap()
                        .unwrap();
                    let reservation = store
                        .reserve_delivery_position("app", "chat")
                        .await
                        .unwrap();
                    let next = StoredVersionRecord {
                        message: current
                            .message
                            .apply_append(
                                version(
                                    &format!("ver:{index}:{}", append_index + 1),
                                    append_index + 1,
                                ),
                                reservation.delivery_serial,
                                MessageAppend {
                                    data_fragment: format!(":{append_index}"),
                                    extras: None,
                                },
                            )
                            .unwrap(),
                        ..current
                    };
                    store.append_version(next).await.unwrap();
                }
            })
        })
        .collect::<Vec<_>>();

    for handle in handles {
        handle.await.unwrap();
    }

    let replay = store
        .replay_after(VersionReplayRequest {
            app_id: "app".to_string(),
            channel: "chat".to_string(),
            after_delivery_serial: 0,
            limit: 1000,
        })
        .await
        .unwrap();
    assert_eq!(replay.len(), 400);
    for pair in replay.windows(2) {
        assert!(pair[0].delivery_serial() < pair[1].delivery_serial());
    }
}

#[tokio::test]
async fn memory_store_replay_log_rebuilds_identical_aggregates() {
    let source = MemoryVersionStore::new();
    let first = base_record("msg:1", 10, 1);
    let second = base_record("msg:2", 20, 2);
    source.append_version(first.clone()).await.unwrap();
    source.append_version(second.clone()).await.unwrap();

    let first_append = StoredVersionRecord {
        message: first
            .message
            .apply_append(
                version("ver:2", 2),
                3,
                MessageAppend {
                    data_fragment: " world".to_string(),
                    extras: None,
                },
            )
            .unwrap(),
        ..first
    };
    let second_update = StoredVersionRecord {
        message: second
            .message
            .apply_mutation(
                MessageAction::Update,
                version("ver:2", 2),
                4,
                MessageFieldDelta {
                    data: FieldPatch::Replace(MessageData::String("patched".to_string())),
                    ..Default::default()
                },
            )
            .unwrap(),
        ..second
    };
    source.append_version(first_append).await.unwrap();
    source.append_version(second_update).await.unwrap();

    let log = source
        .replay_after(VersionReplayRequest {
            app_id: "app".to_string(),
            channel: "chat".to_string(),
            after_delivery_serial: 0,
            limit: 100,
        })
        .await
        .unwrap();
    let rebuilt = MemoryVersionStore::new();
    for record in log {
        rebuilt.append_version(record).await.unwrap();
    }

    let source_latest = source.latest_by_history("app", "chat").await.unwrap();
    let rebuilt_latest = rebuilt.latest_by_history("app", "chat").await.unwrap();
    assert_eq!(source_latest.len(), rebuilt_latest.len());
    for (left, right) in source_latest.iter().zip(rebuilt_latest.iter()) {
        assert_eq!(left.message_serial(), right.message_serial());
        assert_eq!(left.version_serial(), right.version_serial());
        assert_eq!(
            left.message.data.clone().unwrap().into_string(),
            right.message.data.clone().unwrap().into_string()
        );
    }
}

#[tokio::test]
async fn out_of_order_imports_preserve_latest_caps_and_reclaimed_identities() {
    let store = MemoryVersionStore::new();
    let mut newest = base_record("msg:index", 10, 3);
    newest.message.version = version("ver:9", 3);
    newest.message.action = MessageAction::Delete;
    let mut oldest = newest.clone();
    oldest.message.version = version("ver:1", 1);
    oldest.message.replay_position.delivery_serial = 1;
    oldest.message.action = MessageAction::Create;
    let mut middle = oldest.clone();
    middle.message.version = version("ver:5", 2);
    middle.message.replay_position.delivery_serial = 2;
    middle.message.action = MessageAction::Append;
    middle.message.append_fragment = Some("hello".into());
    for record in [&newest, &oldest, &middle] {
        store.append_version(record.clone()).await.unwrap();
    }
    let latest = store
        .get_latest("app", "chat", newest.message_serial())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.version_serial(), newest.version_serial());
    assert_eq!(latest.message.action, MessageAction::Delete);
    let mut duplicate = middle.clone();
    duplicate.message.replay_position.delivery_serial = 4;
    assert!(store.append_version(duplicate).await.is_err());
    let mut wrong_history = middle.clone();
    wrong_history.message.version = version("ver:6", 4);
    wrong_history.message.replay_position.delivery_serial = 4;
    wrong_history.message.identity.history_serial = 11;
    assert!(store.append_version(wrong_history).await.is_err());
    let request = VersionMutationRequest {
        app_id: "app".into(),
        channel: "chat".into(),
        message_serial: newest.message_serial().clone(),
        expected: VersionPrecondition::from_record(&newest),
        version: version("ver:z", 4),
        mutation: VersionMutation::Append(MessageAppend {
            data_fragment: "!".into(),
            extras: None,
        }),
        idempotency: None,
        limits: VersionMutationLimits {
            max_appends_per_message: Some(1),
            ..Default::default()
        },
    };
    assert!(matches!(
        store.compare_and_apply(request.clone()).await.unwrap(),
        VersionMutationResult::Rejected(VersionMutationRejection::AppendCount { limit: 1 })
    ));
    assert_eq!(
        store
            .stream_state("app", "chat")
            .await
            .unwrap()
            .next_delivery_serial,
        Some(4)
    );
    let replay = store
        .replay_after(VersionReplayRequest {
            app_id: "app".into(),
            channel: "chat".into(),
            after_delivery_serial: 0,
            limit: 10,
        })
        .await
        .unwrap();
    assert_eq!(
        replay
            .iter()
            .map(StoredVersionRecord::delivery_serial)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    // Purge removes delivery 1 then 2 although insertion order was 3,1,2.
    let cutoff = crate::history::now_ms() + 1000;
    assert_eq!(store.purge_before(cutoff, 1).await.unwrap().0, 1);
    assert_eq!(store.purge_before(cutoff, 1).await.unwrap().0, 1);
    assert!(matches!(
        store.compare_and_apply(request).await.unwrap(),
        VersionMutationResult::Applied { .. }
    ));
    while store.purge_before(cutoff, 10).await.unwrap().1 {}
    assert!(
        store
            .get_latest("app", "chat", newest.message_serial())
            .await
            .unwrap()
            .is_none()
    );
    store.append_version(middle.clone()).await.unwrap();
    assert_eq!(
        store
            .get_latest("app", "chat", middle.message_serial())
            .await
            .unwrap()
            .unwrap()
            .version_serial(),
        middle.version_serial()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_channels_preserve_each_channels_cas_and_replay() {
    let store = MemoryVersionStore::new();
    let mut tasks = tokio::task::JoinSet::new();
    for channel in 0..8 {
        let store = store.clone();
        tasks.spawn(async move {
            let mut current = base_record("msg:shared", 1, 1);
            current.channel = format!("channel-{channel}");
            store.append_version(current.clone()).await.unwrap();
            for n in 2..=32 {
                let request = VersionMutationRequest {
                    app_id: current.app_id.clone(),
                    channel: current.channel.clone(),
                    message_serial: current.message_serial().clone(),
                    expected: VersionPrecondition::from_record(&current),
                    version: version(&format!("ver:z{n:04}"), n),
                    mutation: VersionMutation::Update(MessageFieldDelta::default()),
                    idempotency: None,
                    limits: Default::default(),
                };
                let VersionMutationResult::Applied { record, .. } =
                    store.compare_and_apply(request.clone()).await.unwrap()
                else {
                    panic!("expected applied mutation")
                };
                assert!(matches!(
                    store.compare_and_apply(request).await.unwrap(),
                    VersionMutationResult::Conflict { .. }
                ));
                current = record;
            }
            let replay = store
                .replay_after(VersionReplayRequest {
                    app_id: current.app_id.clone(),
                    channel: current.channel.clone(),
                    after_delivery_serial: 0,
                    limit: 100,
                })
                .await
                .unwrap();
            assert_eq!(replay.len(), 32);
            assert_eq!(replay.last().unwrap().delivery_serial(), 32);
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
}

#[tokio::test]
async fn imported_receipt_index_preserves_first_inserted_winner_after_partial_purge() {
    use crate::message_envelope::{MessageEnvelope, PublishIdempotencyMetadata};
    let store = MemoryVersionStore::new();
    let operation = PublishIdempotencyMetadata {
        cache_key: "imported-operation".into(),
        payload_fingerprint: "same".into(),
    };
    let mut first = base_record("msg:receipt", 1, 1);
    first.message.version = version("ver:9", 1);
    first.envelope = Some(MessageEnvelope {
        idempotency: Some(operation.clone()),
        ..Default::default()
    });
    let mut second = first.clone();
    second.message.version = version("ver:1", 2);
    second.message.replay_position.delivery_serial = 2;
    store.append_version(first.clone()).await.unwrap();
    store.append_version(second.clone()).await.unwrap();
    let request = VersionMutationRequest {
        app_id: "app".into(),
        channel: "chat".into(),
        message_serial: first.message_serial().clone(),
        expected: VersionPrecondition::from_record(&first),
        version: version("ver:z", 3),
        mutation: VersionMutation::Update(Default::default()),
        idempotency: Some(operation),
        limits: Default::default(),
    };
    let VersionMutationResult::Duplicate { record, .. } =
        store.compare_and_apply(request.clone()).await.unwrap()
    else {
        panic!("expected duplicate")
    };
    assert_eq!(record.version_serial(), first.version_serial());
    store
        .purge_before(crate::history::now_ms() + 1000, 1)
        .await
        .unwrap();
    let latest = store
        .get_latest("app", "chat", first.message_serial())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.version_serial(), second.version_serial());
    let VersionMutationResult::Duplicate { record, .. } =
        store.compare_and_apply(request).await.unwrap()
    else {
        panic!("expected surviving duplicate")
    };
    assert_eq!(record.version_serial(), second.version_serial());
}

#[tokio::test]
async fn purge_of_out_of_order_terminal_winner_restores_open_stream_cap() {
    let store = MemoryVersionStore::new();
    let mut terminal = ai_record("msg:open-index", 1, "complete");
    terminal.message.version = version("ver:9", 1);
    let mut open = ai_record("msg:open-index", 2, "streaming");
    open.message.identity.history_serial = terminal.history_serial();
    open.message.version = version("ver:1", 2);
    store.append_version(terminal.clone()).await.unwrap();
    store.append_version(open.clone()).await.unwrap();
    store
        .purge_before(crate::history::now_ms() + 1000, 1)
        .await
        .unwrap();
    let result = store
        .commit_create(VersionCreateRequest {
            record: ai_record("msg:another", 3, "streaming"),
            limits: VersionCreateLimits {
                max_open_streaming_messages_per_channel: Some(1),
                ..Default::default()
            },
        })
        .await
        .unwrap();
    assert!(matches!(
        result,
        VersionCreateResult::Rejected(VersionCreateRejection::OpenStreamingMessages { limit: 1 })
    ));
}

#[test]
fn sequenced_patches_are_atomic_and_replays_do_not_advance_the_message() {
    let mut base = base_record("msg:patch", 10, 1);
    base.message.data = Some(MessageData::Json(
        sonic_rs::json!({"a/b":{"x~":["hi", "old"]}}),
    ));
    let patches = serde_json::from_value(serde_json::json!({"data":[
        {"op":"append","path":"/a~1b/x~0/0","data":"!"},
        {"op":"remove","path":"/a~1b/x~0/1"},
        {"op":"set","path":"/result","encoding":"json","data":"{\"ok\":true}"}
    ]}))
    .unwrap();
    let mut request = VersionMutationRequest {
        app_id: base.app_id.clone(),
        channel: base.channel.clone(),
        message_serial: base.message_serial().clone(),
        expected: VersionPrecondition::for_write(&base, Some(1))
            .unwrap()
            .unwrap(),
        version: version("ver:2", 2),
        mutation: VersionMutation::Patch(patches),
        limits: VersionMutationLimits::default(),
        idempotency: None,
    };
    let VersionMutationResult::Applied { record, .. } =
        request.apply_to(&base, "stream", 2, 0).unwrap()
    else {
        panic!("patch rejected")
    };
    assert_eq!(
        record.message.data,
        Some(MessageData::Json(
            sonic_rs::json!({"a/b":{"x~":["hi!"]},"result":{"ok":true}})
        ))
    );
    assert_eq!(record.message.action, MessageAction::Update);
    assert_eq!(record.stream_sequence(), 1);
    assert_eq!(record.history_serial(), 10);
    assert_eq!(record.delivery_serial(), 2);
    let restored: StoredVersionRecord =
        sonic_rs::from_slice(&sonic_rs::to_vec(&record).unwrap()).unwrap();
    assert!(restored.envelope.as_ref().unwrap().patches.is_some());
    assert!(
        VersionPrecondition::for_write(&restored, Some(1))
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        VersionPrecondition::for_write(&restored, Some(3)),
        Err(crate::error::Error::MessageSequenceGap(1))
    ));
    assert!(matches!(
        request.apply_to(&restored, "stream", 3, 0).unwrap(),
        VersionMutationResult::Conflict { .. }
    ));
    request.expected = VersionPrecondition::for_write(&restored, Some(2))
        .unwrap()
        .unwrap();
    request.version = version("ver:3", 3);
    request.mutation = VersionMutation::Update(MessageFieldDelta::default());
    let updated = restored.apply_mutation(&request, "stream", 3).unwrap();
    assert!(updated.envelope.as_ref().unwrap().patches.is_none());
    assert_eq!(updated.stream_sequence(), 2);
}

#[test]
fn invalid_patch_batches_leave_the_predecessor_unchanged() {
    let base = MessageData::Json(sonic_rs::json!({"text":"hi","number":1,"items":["x"]}));
    for path in [
        "/missing",
        "/number",
        "/items/00",
        "/items/1",
        "/x~2",
        "invalid",
    ] {
        let changes: MessagePatches = serde_json::from_value(serde_json::json!({"data":[
            {"op":"append","path":"/text","data":"!"},
            {"op":"append","path":path,"data":"!"}
        ]}))
        .unwrap();
        assert!(changes.apply(Some(&base)).is_err());
    }
    assert_eq!(
        base,
        MessageData::Json(sonic_rs::json!({"text":"hi","number":1,"items":["x"]}))
    );
}
