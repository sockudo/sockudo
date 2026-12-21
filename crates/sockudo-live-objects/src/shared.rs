//! Shared authority for durable stores and Redis. One conditional head write
//! commits the graph version, bounded operation tail and retry receipts.
//! Active subscribers share one observer per channel per process.
use super::*;
use serde_json::value::{RawValue, to_raw_value};
use sha2::{Digest, Sha256};
use sockudo_core::{
    cache::CacheManager,
    live_object_store::{CacheObjectStore, LiveObjectStore},
};
use std::time::Duration;

pub(super) type Authority = Arc<dyn LiveObjectStore>;
pub(super) type Notifier = Arc<dyn Fn(&str, &str) + Send + Sync>;
const RECONCILE: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(100);
enum Stream {
    Native,
    Incremental,
    Ably,
}
const MAX_TAIL: usize = 32;
const MAX_TAIL_BYTES: usize = 256 * 1024;

#[derive(serde::Serialize, serde::Deserialize)]
struct Record {
    before: u64,
    after: u64,
    // Keep historical operations encoded through CAS. Only observers that
    // actually need to replay this record pay to decode the message tree.
    state: Box<RawValue>,
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Document {
    #[serde(skip)]
    checkpoint: Option<(storage::Checkpoint, String)>,
    graph: Graph,
    retries: VecDeque<(String, Vec<String>, Vec<String>)>,
    tail: VecDeque<Record>,
}

fn key(app: &str, channel: &str) -> Result<String> {
    if channel.is_empty() || channel.len() > 2048 {
        return Err(LiveError::Invalid);
    }
    let digest = Sha256::new()
        .chain_update((app.len() as u64).to_be_bytes())
        .chain_update(app)
        .chain_update(channel)
        .finalize();
    Ok(hex::encode(digest))
}

async fn load(
    authority: &Authority,
    key: &str,
    policy: Policy,
) -> Result<(Option<String>, Document)> {
    // Garbage collection races with ordinary writes under the same CAS.
    // Retry from the winning document so a concurrently reattached object survives.
    for _ in 0..16 {
        let (raw, mut doc) = storage::read(authority, key).await?;
        let now = now_ms();
        if !doc.graph.needs_gc(now, policy) {
            return Ok((raw, doc));
        }
        let before = doc.graph.serial;
        let state = doc.graph.collect(now, policy)?;
        doc.record(before, &state)?;
        let remaining = doc
            .graph
            .expiry(policy)
            .saturating_sub(now)
            .div_ceil(1000)
            .max(1);
        if let Some(next) = storage::save(authority, key, raw.as_deref(), &doc, remaining).await?
            && !doc.graph.needs_gc(now, policy)
        {
            return Ok((Some(next), doc));
        }
    }
    Err(LiveError::Unavailable)
}

mod storage;

impl Document {
    fn apply(
        &mut self,
        channel: &str,
        ops: &[Value],
        client: Option<&str>,
        connection: Option<&str>,
        policy: Policy,
    ) -> Result<Value> {
        let message = uuid::Uuid::new_v4().simple().to_string();
        let before = self.graph.serial;
        let mut batch =
            operation::Batch::new(&mut self.graph, &message, client, connection, policy);
        for op in ops {
            batch.apply(op.clone(), &self.retries)?;
        }
        let (serial, ids, serials, state) = batch.commit(&mut self.retries)?;
        self.record(before, &state)?;
        Ok(
            json!({"messageId":message,"channel":channel,"objectIds":ids,"serials":serials,"serial":serial}),
        )
    }

    fn record(&mut self, before: u64, state: &[Value]) -> Result<()> {
        let serial = self.graph.serial;
        if !state.is_empty() {
            let state = to_raw_value(&state).map_err(|_| LiveError::Invalid)?;
            self.tail.push_back(Record {
                before,
                after: serial,
                state,
            });
            let mut total = self.tail.iter().map(|r| r.state.get().len()).sum::<usize>();
            while self.tail.len() > MAX_TAIL || total > MAX_TAIL_BYTES {
                if let Some(record) = self.tail.pop_front() {
                    total -= record.state.get().len();
                }
            }
        }
        Ok(())
    }

    fn install(self, room: &mut Room) -> Result<()> {
        // Reads and CAS replies can complete out of order across tasks.
        let local = room.graph.serial;
        if self.graph.serial <= local {
            return Ok(());
        }
        if room.native.receiver_count() > 0 {
            let _ = room.native.send(Arc::new(Change {
                native: Some(self.graph.snapshot()?),
                state: Value::Null,
                reset: false,
                native_frames: Default::default(),
                ably_frames: Default::default(),
                connection_id: None,
            }));
        }
        let incremental = room.replica.active();
        if room.ably.receiver_count() > 0 || incremental {
            let mut cursor = local;
            let mut messages = Vec::new();
            for record in self.tail {
                if record.before == cursor {
                    let state: Vec<Value> = serde_json::from_str(record.state.get())
                        .map_err(|_| LiveError::Unavailable)?;
                    if incremental {
                        messages.extend(state.iter().map(replica::summary));
                    }
                    if room.ably.receiver_count() > 0 {
                        let _ = room.ably.send(Arc::new(Change {
                            native: None,
                            state: Value::Array(state),
                            reset: false,
                            native_frames: Default::default(),
                            ably_frames: Default::default(),
                            connection_id: None,
                        }));
                    }
                    cursor = record.after;
                }
            }
            let reset = cursor != self.graph.serial;
            if incremental {
                if reset {
                    // A replay gap loses operation metadata. The two complete
                    // graphs still prove which previously known IDs disappeared.
                    messages.extend(
                        room.graph
                            .nodes
                            .keys()
                            .filter(|id| !self.graph.nodes.contains_key(*id))
                            .map(|id| json!({"action":5,"objectId":id})),
                    );
                }
                room.replica.publish(&self.graph, messages, reset)?;
            }
            if reset && room.ably.receiver_count() > 0 {
                let _ = room.ably.send(Arc::new(Change {
                    native: None,
                    state: self.graph.sync(),
                    reset: true,
                    native_frames: Default::default(),
                    ably_frames: Default::default(),
                    connection_id: None,
                }));
            }
        }
        if self.graph.next_gc.is_some() && self.graph.next_gc != room.graph.next_gc {
            // Reschedule if the first orphan appeared while this process was asleep.
            room.wake.notify_one();
        }
        room.graph = self.graph;
        Ok(())
    }
}

impl LiveObjects {
    /// Apply validated server limits before admitting any subscriptions.
    #[must_use]
    pub fn configured(mut self, config: sockudo_core::options::LiveObjectsConfig) -> Self {
        self.policy = Policy {
            retention: config.retention_seconds.clamp(86_400, 90 * 86_400),
            grace_ms: config.orphan_grace_seconds.clamp(1, 90 * 86_400) * 1000,
            max_objects: if config.max_objects_per_channel == 0 {
                usize::MAX
            } else {
                config.max_objects_per_channel
            },
            max_bytes: config.max_bytes_per_channel.clamp(128, 64 * 1024 * 1024),
        };
        self
    }

    /// Register the adapter's bounded, non-blocking publisher at startup.
    pub fn set_notifier(&self, notifier: Notifier) {
        if self.notifier.set(notifier).is_err() {
            tracing::warn!("live object notifier already installed");
        }
    }

    /// A broker hint carries no state. Fetch the committed record once per
    /// active local channel, coalescing any number of duplicate notifications.
    pub fn notify(&self, app: &str, channel: &str) {
        if let Some(room) = self.rooms.read().apps.get(app).and_then(|a| a.get(channel)) {
            room.lock().wake.notify_one();
        }
    }

    /// Use a distributed cache with atomic insert and compare-and-swap. Never
    /// pass a manager that falls back to local memory on errors.
    pub fn shared(cache: Arc<dyn CacheManager + Send + Sync>) -> Self {
        Self::with_store(Arc::new(CacheObjectStore(cache)))
    }

    /// Share the object graph across nodes using a transactional store.
    pub fn with_store(authority: Authority) -> Self {
        Self {
            authority: Some(authority),
            ..Self::default()
        }
    }

    /// Read directly from the authority, independent of observer progress.
    pub async fn read_current(
        &self,
        app: &str,
        channel: &str,
        id: Option<&str>,
        path: Option<&str>,
        compact: bool,
    ) -> Result<Value> {
        let Some(authority) = &self.authority else {
            return self.get(app, channel, id, path, compact);
        };
        let (_, doc) = load(authority, &key(app, channel)?, self.policy).await?;
        doc.graph
            .read(id.unwrap_or("root"), path.unwrap_or_default(), compact)
    }

    /// Return the native snapshot and its commit position.
    pub async fn snapshot_current(&self, app: &str, channel: &str) -> Result<Value> {
        let Some(authority) = &self.authority else {
            return self.snapshot(app, channel);
        };
        load(authority, &key(app, channel)?, self.policy)
            .await?
            .1
            .graph
            .snapshot()
    }

    /// Register the receiver atomically with respect to the local observer.
    pub async fn subscribe_current(
        &self,
        app: &str,
        channel: &str,
        native: bool,
    ) -> Result<Subscription> {
        self.observe_channel(
            app,
            channel,
            if native { Stream::Native } else { Stream::Ably },
        )
        .await
    }

    /// Return a complete initial view and subsequent serial-checked patches.
    pub async fn subscribe_incremental(&self, app: &str, channel: &str) -> Result<Subscription> {
        self.observe_channel(app, channel, Stream::Incremental)
            .await
    }

    async fn observe_channel(
        &self,
        app: &str,
        channel: &str,
        stream: Stream,
    ) -> Result<Subscription> {
        let room = self.room(app, channel)?;
        let key = key(app, channel)?;
        let observed = room.lock().graph.serial;
        let loaded = match &self.authority {
            Some(authority) => Some(load(authority, &key, self.policy).await?),
            None => None,
        };
        let mut current = room.lock();
        if let Some((raw, doc)) = loaded {
            // A new subscriber must not inherit a stale graph after expiry.
            // A local write that committed while the read was in flight wins.
            if raw.is_none() && observed != 0 && current.graph.serial == observed {
                *current = Room::default();
            }
            if !current.watching {
                current.graph = Graph::default();
            }
            doc.install(&mut current)?;
        } else {
            current.maintain(self.policy, now_ms())?;
        }
        let sub = match stream {
            Stream::Native => (current.graph.snapshot()?, current.native.subscribe()),
            Stream::Ably => (current.graph.sync(), current.ably.subscribe()),
            Stream::Incremental => current.incremental()?,
        };
        if !current.watching {
            current.watching = true;
            let interval = if self.notifier.get().is_some() || !self.is_shared() {
                RECONCILE
            } else {
                POLL
            };
            tokio::spawn(observe(
                self.authority.clone(),
                key,
                Arc::clone(&room),
                current.wake.clone(),
                self.policy,
                interval,
            ));
        }
        Ok(sub)
    }

    /// Re-evaluate the entire batch after a concurrent winner. No local
    /// observation or acknowledgement is possible before successful CAS.
    pub async fn publish_current(
        &self,
        app: &str,
        channel: &str,
        operations: Value,
        client: Option<&str>,
        connection: Option<&str>,
    ) -> Result<Value> {
        let Some(authority) = &self.authority else {
            return self.publish(app, channel, operations, client, connection);
        };
        let ops = match &operations {
            Value::Array(ops) => ops.as_slice(),
            op => std::slice::from_ref(op),
        };
        if ops.is_empty() || ops.len() > MAX_BATCH {
            return Err(LiveError::Invalid);
        }
        let key = key(app, channel)?;
        // Stripe admission by channel. A local burst need not race itself for
        // the remote CAS, and the number of admission queues stays bounded.
        let stripe = usize::from_str_radix(&key[..2], 16).map_err(|_| LiveError::Invalid)?;
        let _admission = self
            .admission
            .get_or_init(|| Box::new(std::array::from_fn(|_| tokio::sync::Semaphore::new(1))))
            [stripe]
            .acquire()
            .await
            .map_err(|_| LiveError::Unavailable)?;
        for attempt in 0..32 {
            let (raw, mut doc) = load(authority, &key, self.policy).await?;
            let before = doc.graph.serial;
            let response = doc.apply(channel, ops, client, connection, self.policy)?;
            if before != doc.graph.serial {
                if storage::save(authority, &key, raw.as_deref(), &doc, self.policy.retention)
                    .await?
                    .is_none()
                {
                    tokio::time::sleep(Duration::from_micros(100 << attempt.min(6))).await;
                    continue;
                }
                if let Some(send) = self.notifier.get() {
                    send(app, channel);
                }
            }
            if let Some(room) = self
                .rooms
                .read()
                .apps
                .get(app)
                .and_then(|a| a.get(channel))
                .cloned()
            {
                let mut local = room.lock();
                if local.watching
                    && let Err(error) = doc.install(&mut local)
                {
                    // The commit is durable. Close subscribers for a fresh sync
                    // without signalling a publish failure to the writer.
                    tracing::warn!(%error, "live object snapshot failed after commit");
                    *local = Room::default();
                }
            }
            return Ok(response);
        }
        Err(LiveError::Unavailable)
    }
}

async fn observe(
    authority: Option<Authority>,
    key: String,
    room: Arc<Mutex<Room>>,
    wake: Arc<tokio::sync::Notify>,
    policy: Policy,
    interval: Duration,
) {
    loop {
        let wait = {
            let local = room.lock();
            let now = now_ms();
            let deadline = local
                .graph
                .next_gc
                .map(|t| t.saturating_add(policy.grace_ms))
                .unwrap_or(u64::MAX)
                .min(if authority.is_some() || local.graph.serial == 0 {
                    u64::MAX
                } else {
                    local.graph.expiry(policy)
                });
            interval.min(Duration::from_millis(deadline.saturating_sub(now).max(10)))
        };
        tokio::select! {
            _ = wake.notified() => {}
            _ = tokio::time::sleep(wait) => {}
        }
        let observed = {
            let mut local = room.lock();
            if !Arc::ptr_eq(&wake, &local.wake) {
                return;
            }
            if local.idle() {
                if authority.is_some() {
                    *local = Room::default();
                } else {
                    local.watching = false;
                    local.replica = Default::default();
                }
                return;
            }
            local.graph.serial
        };
        let result = if let Some(authority) = &authority {
            load(authority, &key, policy).await.and_then(|(raw, doc)| {
                let mut local = room.lock();
                if !Arc::ptr_eq(&wake, &local.wake) {
                    return Ok(());
                }
                if raw.is_none() && observed != 0 && local.graph.serial == observed {
                    return Err(LiveError::Unavailable);
                }
                doc.install(&mut local)
            })
        } else {
            room.lock().maintain(policy, now_ms())
        };
        if let Err(error) = result {
            tracing::warn!(%error, "live object authority lost, closing subscriptions");
            let mut local = room.lock();
            if Arc::ptr_eq(&wake, &local.wake) {
                *local = Room::default();
            }
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_uses_only_contiguous_batches_and_resets_after_a_gap() {
        let mut writer = Document::default();
        let mut room = Room::default();
        let mut receiver = room.ably.subscribe();
        let op = json!({"mapSet":{"key":"team","value":{"string":"Blue"}}});
        let read = |doc: &Document| {
            serde_json::from_str::<Document>(&serde_json::to_string(doc).unwrap()).unwrap()
        };
        for _ in 0..2 {
            writer
                .apply(
                    "room",
                    std::slice::from_ref(&op),
                    None,
                    None,
                    Policy::default(),
                )
                .unwrap();
        }
        read(&writer).install(&mut room).unwrap();
        for _ in 0..2 {
            let frame = receiver.try_recv().unwrap();
            assert!(!frame.reset);
            assert_eq!(frame.state[0]["operation"]["mapSet"]["key"], "team");
        }
        for _ in 0..=MAX_TAIL {
            writer
                .apply(
                    "room",
                    std::slice::from_ref(&op),
                    None,
                    None,
                    Policy::default(),
                )
                .unwrap();
        }
        read(&writer).install(&mut room).unwrap();
        let reset = receiver.try_recv().unwrap();
        assert!(reset.reset);
        assert_eq!(reset.state[0]["object"]["objectId"], "root");
        assert!(receiver.is_empty());
    }
}
