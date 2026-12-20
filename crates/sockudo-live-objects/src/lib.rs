//! Single-authority LiveObjects state shared by Sockudo V2 and the Ably facade.
//! A channel lock linearizes snapshot + subscribe, mutation and queue insertion.
//! No I/O or subscriber callbacks run under that lock.

mod graph;
mod lifecycle;
mod operation;
mod replica;
#[cfg(feature = "shared")]
mod shared;

use bytes::Bytes;
use graph::Graph;
use lifecycle::{Policy, now_ms};
use parking_lot::{Mutex, RwLock};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, OnceLock},
};
use tokio::sync::broadcast;

const MAX_CHANNELS: usize = 4096;
const MAX_BATCH: usize = 256;
const MAX_DEPTH: usize = 32;
const MAX_RETRIES: usize = 1024;
/// Site identifier shared by connection details, sync and operation messages.
pub const SITE: &str = "sockudo";

/// Safe to report to callers. Never embeds the request or stored data.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum LiveError {
    #[error("live object authority unavailable")]
    Unavailable,
    #[error("invalid live object operation")]
    Invalid,
    #[error("object or path not found")]
    Missing,
    #[error("live object limit exceeded")]
    Limit,
    #[error("object type mismatch")]
    Type,
    #[error("object id does not match initial value")]
    Identity,
}

impl LiveError {
    /// HTTP status for this error.
    pub fn status(&self) -> u16 {
        match self {
            Self::Unavailable => 503,
            Self::Missing => 404,
            Self::Limit => 413,
            _ => 400,
        }
    }
}

type Result<T> = std::result::Result<T, LiveError>;

/// Immutable committed batch. Frames are encoded once per wire representation.
#[derive(Debug)]
pub struct Change {
    pub native: Option<Value>,
    pub native_frames: [OnceLock<Option<Bytes>>; 3],
    pub ably_frames: [OnceLock<Option<Arc<Bytes>>>; 2],
    pub reset: bool,
    pub state: Value,
    pub connection_id: Option<String>,
}

impl Change {
    fn snapshot(value: Value) -> Self {
        Self {
            native: Some(value),
            native_frames: Default::default(),
            ably_frames: Default::default(),
            reset: false,
            state: Value::Null,
            connection_id: None,
        }
    }
}

/// The snapshot and receiver are from the same commit boundary.
pub type Subscription = (Value, broadcast::Receiver<Arc<Change>>);

struct Room {
    #[cfg(feature = "shared")]
    watching: bool,
    #[cfg(feature = "shared")]
    wake: Arc<tokio::sync::Notify>,
    replica: replica::Replica,
    graph: Graph,
    native: broadcast::Sender<Arc<Change>>,
    ably: broadcast::Sender<Arc<Change>>,
    retries: VecDeque<(String, Vec<String>, Vec<String>)>,
}

impl Default for Room {
    fn default() -> Self {
        Self {
            #[cfg(feature = "shared")]
            watching: false,
            #[cfg(feature = "shared")]
            wake: Arc::default(),
            replica: Default::default(),
            graph: Graph::default(),
            native: broadcast::channel(16).0,
            ably: broadcast::channel(64).0,
            retries: VecDeque::new(),
        }
    }
}

#[derive(Default)]
struct Registry {
    apps: HashMap<String, HashMap<String, Arc<Mutex<Room>>>>,
    count: usize,
}

/// Server-owned registry. Application IDs and channel names are separate keys.
#[derive(Default)]
pub struct LiveObjects {
    rooms: RwLock<Registry>,
    policy: Policy,
    #[cfg(feature = "shared")]
    notifier: OnceLock<shared::Notifier>,
    #[cfg(feature = "shared")]
    admission: OnceLock<Box<[tokio::sync::Semaphore; 256]>>,
    #[cfg(feature = "shared")]
    authority: Option<shared::Authority>,
}

impl LiveObjects {
    /// Effective time an unreachable object remains available for relinking.
    pub fn orphan_grace_ms(&self) -> u64 {
        self.policy.grace_ms
    }

    pub fn is_shared(&self) -> bool {
        #[cfg(feature = "shared")]
        {
            self.authority.is_some()
        }
        #[cfg(not(feature = "shared"))]
        {
            false
        }
    }

    fn room(&self, app: &str, channel: &str) -> Result<Arc<Mutex<Room>>> {
        if channel.is_empty() || channel.len() > 2048 {
            return Err(LiveError::Invalid);
        }
        if let Some(room) = self.rooms.read().apps.get(app).and_then(|a| a.get(channel)) {
            return Ok(Arc::clone(room));
        }
        let mut registry = self.rooms.write();
        if registry.count >= MAX_CHANNELS {
            // Evict only empty rooms or authoritative copies with no readers.
            let mut freed = 0;
            registry.apps.retain(|_, channels| {
                channels.retain(|_, room| {
                    if Arc::strong_count(room) == 1 {
                        let room = room.lock();
                        if (room.graph.serial == 0
                            || self.is_shared()
                            || room.graph.expiry(self.policy) <= now_ms())
                            && room.idle()
                        {
                            freed += 1;
                            return false;
                        }
                    }
                    true
                });
                !channels.is_empty()
            });
            registry.count -= freed;
            if registry.count >= MAX_CHANNELS {
                return Err(LiveError::Limit);
            }
        }
        let Registry { apps, count } = &mut *registry;
        let room = apps
            .entry(app.to_owned())
            .or_default()
            .entry(channel.to_owned())
            .or_insert_with(|| {
                *count += 1;
                Arc::default()
            });
        Ok(Arc::clone(room))
    }

    /// Resolve a path relative to the root or a particular object instance.
    pub fn get(
        &self,
        app: &str,
        channel: &str,
        id: Option<&str>,
        path: Option<&str>,
        compact: bool,
    ) -> Result<Value> {
        if self.is_shared() {
            return Err(LiveError::Unavailable);
        }
        let room = self
            .rooms
            .read()
            .apps
            .get(app)
            .and_then(|a| a.get(channel))
            .cloned();
        let Some(room) = room else {
            return Graph::default().read(id.unwrap_or("root"), path.unwrap_or_default(), compact);
        };
        let mut room = room.lock();
        room.maintain(self.policy, now_ms())?;
        room.graph
            .read(id.unwrap_or("root"), path.unwrap_or_default(), compact)
    }

    /// Get a versioned, full native snapshot.
    pub fn snapshot(&self, app: &str, channel: &str) -> Result<Value> {
        if self.is_shared() {
            return Err(LiveError::Unavailable);
        }
        let room = self.room(app, channel)?;
        let mut room = room.lock();
        room.maintain(self.policy, now_ms())?;
        room.graph.snapshot()
    }

    /// Subscribe to native snapshots or Ably object operations.
    pub fn subscribe(&self, app: &str, channel: &str, native: bool) -> Result<Subscription> {
        if self.is_shared() {
            return Err(LiveError::Unavailable);
        }
        let room = self.room(app, channel)?;
        let mut room = room.lock();
        room.maintain(self.policy, now_ms())?;
        if native {
            Ok((room.graph.snapshot()?, room.native.subscribe()))
        } else {
            Ok((room.graph.sync(), room.ably.subscribe()))
        }
    }

    /// Subscribe to serial-checked patches on a standalone in-memory channel.
    /// Use the async API to observe shared storage and idle expiry.
    pub fn subscribe_patches(&self, app: &str, channel: &str) -> Result<Subscription> {
        if self.is_shared() {
            return Err(LiveError::Unavailable);
        }
        let room = self.room(app, channel)?;
        let mut room = room.lock();
        room.maintain(self.policy, now_ms())?;
        room.incremental()
    }

    /// Apply one operation or a batch atomically, recording the authenticated origin.
    pub fn publish(
        &self,
        app: &str,
        channel: &str,
        operations: Value,
        client_id: Option<&str>,
        connection_id: Option<&str>,
    ) -> Result<Value> {
        let ops = match operations {
            Value::Array(ops) => ops,
            op => vec![op],
        };
        if ops.is_empty() || ops.len() > MAX_BATCH {
            return Err(LiveError::Invalid);
        }
        if self.is_shared() {
            return Err(LiveError::Unavailable);
        }
        let room = self.room(app, channel)?;
        let mut room = room.lock();
        room.maintain(self.policy, now_ms())?;
        let Room {
            graph,
            native,
            replica,
            retries,
            ..
        } = &mut *room;
        let message = uuid::Uuid::new_v4().simple().to_string();
        let mut batch =
            operation::Batch::new(graph, &message, client_id, connection_id, self.policy);
        for op in ops {
            batch.apply(op, retries)?;
        }
        let snapshot =
            if native.receiver_count() > 0 || (replica.active() && !batch.only_counters()) {
                Some(batch.snapshot()?)
            } else {
                None
            };
        let (serial, ids, serials, state) = batch.commit(retries);
        if !state.is_empty() {
            room.deliver(state, connection_id, snapshot)?;
        }
        Ok(
            json!({"messageId":message,"channel":channel,"objectIds":ids,"serials":serials,"serial":serial}),
        )
    }
}

impl Room {
    fn deliver(
        &mut self,
        state: Vec<Value>,
        connection_id: Option<&str>,
        snapshot: Option<Value>,
    ) -> Result<()> {
        // The commit is final. A view over budget must close its stream and
        // force resync, never cause the writer to retry a successful mutation.
        if self.replica.active()
            && let Err(error) = self.replica.publish(
                &self.graph,
                state.iter().map(replica::summary).collect(),
                false,
            )
        {
            tracing::warn!(%error, "live object replica exceeded render budget");
            self.replica = Default::default();
        }
        #[cfg(feature = "shared")]
        if self.watching && self.graph.next_gc.is_some() {
            self.wake.notify_one();
        }
        let native = self.native.receiver_count() > 0;
        if !native && self.ably.receiver_count() == 0 {
            return Ok(());
        }
        let change = Arc::new(Change {
            native: if native {
                Some(match snapshot {
                    Some(data) => data,
                    None => self.graph.snapshot()?,
                })
            } else {
                None
            },
            native_frames: Default::default(),
            ably_frames: Default::default(),
            reset: false,
            state: Value::Array(state),
            connection_id: connection_id.map(str::to_owned),
        });
        if native {
            let _ = self.native.send(Arc::clone(&change));
        }
        if self.ably.receiver_count() > 0 {
            let _ = self.ably.send(change);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
