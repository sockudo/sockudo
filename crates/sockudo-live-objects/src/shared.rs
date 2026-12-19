//! Shared authority for durable stores and Redis. One key per app/channel keeps
//! the graph, bounded operation tail and retry receipts in the same atomic CAS.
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
const TTL: u64 = 90 * 86_400;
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

/// Read-only requests never inspect the operation tail or retry ledger.
#[derive(Default, serde::Deserialize)]
struct View {
    graph: Graph,
}

async fn load<T: serde::de::DeserializeOwned + Default>(
    authority: &Authority,
    key: &str,
) -> Result<(Option<String>, T)> {
    let raw = authority
        .read(key)
        .await
        .map_err(|_| LiveError::Unavailable)?;
    let document = match raw.as_deref() {
        Some(record) => serde_json::from_str(record).map_err(|_| LiveError::Unavailable)?,
        None => T::default(),
    };
    Ok((raw, document))
}

impl Document {
    fn apply(
        &mut self,
        channel: &str,
        ops: &[Value],
        client: Option<&str>,
        connection: Option<&str>,
    ) -> Result<Value> {
        let message = uuid::Uuid::new_v4().simple().to_string();
        let before = self.graph.serial;
        let mut batch = operation::Batch::new(&mut self.graph, &message, client, connection);
        for op in ops {
            batch.apply(op.clone(), &self.retries)?;
        }
        let (serial, ids, serials, state) = batch.commit(&mut self.retries);
        if !state.is_empty() {
            let state = to_raw_value(&state).map_err(|_| LiveError::Invalid)?;
            self.tail.push_back(Record {
                before,
                after: serial,
                state,
            });
            let mut total = self.tail.iter().map(|r| r.state.get().len()).sum::<usize>();
            while self.tail.len() > 1 && (self.tail.len() > MAX_TAIL || total > MAX_TAIL_BYTES) {
                if let Some(record) = self.tail.pop_front() {
                    total -= record.state.get().len();
                }
            }
        }
        Ok(
            json!({"messageId":message,"channel":channel,"objectIds":ids,"serials":serials,"serial":serial}),
        )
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
        if room.ably.receiver_count() > 0 {
            let mut cursor = local;
            for record in self.tail {
                if record.before == cursor {
                    let _ = room.ably.send(Arc::new(Change {
                        native: None,
                        state: serde_json::from_str(record.state.get())
                            .map_err(|_| LiveError::Unavailable)?,
                        reset: false,
                        native_frames: Default::default(),
                        ably_frames: Default::default(),
                        connection_id: None,
                    }));
                    cursor = record.after;
                }
            }
            if cursor != self.graph.serial {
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
        room.graph = self.graph;
        Ok(())
    }
}

impl LiveObjects {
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
        let (_, doc) = load::<View>(authority, &key(app, channel)?).await?;
        doc.graph
            .read(id.unwrap_or("root"), path.unwrap_or_default(), compact)
    }

    /// Return the native snapshot and its commit position.
    pub async fn snapshot_current(&self, app: &str, channel: &str) -> Result<Value> {
        let Some(authority) = &self.authority else {
            return self.snapshot(app, channel);
        };
        load::<View>(authority, &key(app, channel)?)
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
        let Some(authority) = &self.authority else {
            return self.subscribe(app, channel, native);
        };
        let key = key(app, channel)?;
        let room = self.room(app, channel)?;
        let (_, doc) = load::<Document>(authority, &key).await?;
        let mut current = room.lock();
        if !current.watching {
            current.graph = Graph::default();
        }
        doc.install(&mut current)?;
        let sub = if native {
            (current.graph.snapshot()?, current.native.subscribe())
        } else {
            (current.graph.sync(), current.ably.subscribe())
        };
        if !current.watching {
            current.watching = true;
            tokio::spawn(observe(authority.clone(), key, Arc::clone(&room)));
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
        for attempt in 0..16 {
            let (raw, mut doc) = load::<Document>(authority, &key).await?;
            let before = doc.graph.serial;
            let response = doc.apply(channel, ops, client, connection)?;
            if before != doc.graph.serial {
                let next = serde_json::to_string(&doc).map_err(|_| LiveError::Invalid)?;
                if next.len() > authority.max_document_bytes() {
                    return Err(LiveError::Limit);
                }
                let won = authority
                    .compare_exchange(&key, raw.as_deref(), &next, TTL)
                    .await
                    .map_err(|_| LiveError::Unavailable)?;
                if !won {
                    tokio::time::sleep(Duration::from_micros(100 << attempt.min(6))).await;
                    continue;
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

async fn observe(authority: Authority, key: String, room: Arc<Mutex<Room>>) {
    // Retain a fixed-size fingerprint instead of an extra copy of a potentially
    // multi-megabyte graph. Quiet channels skip deserialization and allocation.
    let mut previous = None;
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let observed = {
            let mut local = room.lock();
            if !local.watching || local.ably.receiver_count() + local.native.receiver_count() == 0 {
                *local = Room::default();
                return;
            }
            local.graph.serial
        };
        let result = authority
            .read(&key)
            .await
            .map_err(|_| LiveError::Unavailable)
            .and_then(|raw| {
                let Some(raw) = raw else {
                    // A concurrent first write may have completed while read was pending.
                    return if observed == 0 || room.lock().graph.serial != observed {
                        Ok(())
                    } else {
                        Err(LiveError::Unavailable)
                    };
                };
                let fingerprint = Sha256::digest(raw.as_bytes());
                if previous.as_ref() == Some(&fingerprint) {
                    return Ok(());
                }
                let doc: Document =
                    serde_json::from_str(&raw).map_err(|_| LiveError::Unavailable)?;
                previous = Some(fingerprint);
                doc.install(&mut room.lock())
            });
        if let Err(error) = result {
            tracing::warn!(%error,"live object authority lost, closing subscriptions");
            // Discard the cached snapshot so a later subscription cannot
            // inherit a stale graph after expiry or an authority reset.
            *room.lock() = Room::default();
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
                .apply("room", std::slice::from_ref(&op), None, None)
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
                .apply("room", std::slice::from_ref(&op), None, None)
                .unwrap();
        }
        read(&writer).install(&mut room).unwrap();
        let reset = receiver.try_recv().unwrap();
        assert!(reset.reset);
        assert_eq!(reset.state[0]["object"]["objectId"], "root");
        assert!(receiver.is_empty());
    }
}
