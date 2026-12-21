//! Native Protocol V2 LiveObjects, using one latest-value snapshot per subscribed channel.
use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use ahash::AHashMap;
use parking_lot::Mutex;
use serde::Serialize;
use sonic_rs::{JsonContainerTrait, JsonValueMutTrait, JsonValueTrait, Value, json};
use tokio::sync::{broadcast, oneshot, watch};

use crate::{Channel, ChannelKind, Error, Result, codec};

type Snapshot = Option<(u64, Arc<Value>)>;

/// Synchronization lifecycle of a channel's LiveObjects graph.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SyncState {
    /// No snapshot has been requested yet.
    Initialized,
    /// Waiting for an authoritative snapshot.
    Syncing,
    /// The latest snapshot or incremental change was applied.
    Synced,
    /// Channel disconnected or sync failed.
    Disconnected,
}

fn pointer_key(key: &str) -> Option<Cow<'_, str>> {
    if !key.contains('~') {
        return Some(Cow::Borrowed(key));
    }
    if key.split('~').skip(1).any(|s| !s.starts_with(['0', '1'])) {
        return None;
    }
    Some(Cow::Owned(key.replace("~1", "/").replace("~0", "~")))
}

fn apply_patch(root: &Value, patch: &Value) -> Option<Value> {
    // sonic-rs shares unmodified containers. Publish only after every edit succeeds.
    let mut next = root.clone();
    for edit in patch.as_array()? {
        let path = edit.get("path")?.as_str()?.strip_prefix('/')?;
        let mut keys = path.split('/');
        let key = pointer_key(keys.next_back()?)?;
        let mut parent = &mut next;
        for segment in keys {
            parent = parent.as_object_mut()?.get_mut(&pointer_key(segment)?)?;
        }
        let map = parent.as_object_mut()?;
        match edit.get("op")?.as_str()? {
            "remove" => {
                map.remove(&key)?;
            }
            "replace" => *map.get_mut(&key)? = edit.get("value")?.clone(),
            "add" => {
                map.insert(&key, edit.get("value")?.clone());
            }
            _ => return None,
        }
    }
    next.get("map")?.get("entries")?.as_object()?;
    Some(next)
}

pub(crate) struct State {
    reset: watch::Sender<()>,
    status: watch::Sender<SyncState>,
    deleted: broadcast::Sender<String>,
    snapshot: watch::Sender<Snapshot>,
    pending: Mutex<AHashMap<String, oneshot::Sender<Value>>>,
}

impl State {
    fn new() -> Self {
        Self {
            reset: watch::channel(()).0,
            status: watch::channel(SyncState::Initialized).0,
            deleted: broadcast::channel(256).0,
            snapshot: watch::channel(None).0,
            pending: Mutex::default(),
        }
    }

    pub(crate) fn reset(&self) {
        self.snapshot.send_replace(None);
        self.status.send_replace(SyncState::Disconnected);
        self.reset.send_replace(());
        self.pending.lock().clear();
    }

    pub(crate) fn resume_sync(&self) -> bool {
        // A first get waiting for attachment sends its own correlated sync.
        if *self.status.borrow() == SyncState::Initialized {
            return false;
        }
        self.begin_sync()
    }

    fn begin_sync(&self) -> bool {
        self.status.send_if_modified(|state| {
            if *state == SyncState::Syncing {
                return false;
            }
            *state = SyncState::Syncing;
            true
        })
    }

    /// Returns true if the connection must request a fresh snapshot.
    pub(crate) fn receive(&self, mut frame: Value) -> bool {
        if let Some(serial) = frame.get("serial").and_then(crate::event::value_to_u64) {
            let previous = self.snapshot.borrow().clone();
            let stale = previous.as_ref().is_some_and(|(last, _)| *last >= serial);
            let next = if stale {
                None
            } else if let Some(patch) = frame.get("patch") {
                let base = frame.get("baseSerial").and_then(crate::event::value_to_u64);
                let Some(value) = previous
                    .as_ref()
                    .filter(|(last, _)| Some(*last) == base)
                    .and_then(|(_, root)| apply_patch(root, patch))
                else {
                    return self.begin_sync();
                };
                Some(value)
            } else if frame
                .get("value")
                .is_some_and(|node| node.get("map").is_some())
            {
                Some(std::mem::take(&mut frame["value"]))
            } else {
                None
            };
            if let Some(value) = next {
                self.snapshot.send_replace(Some((serial, Arc::new(value))));
                if self.deleted.receiver_count() > 0
                    && let Some(ids) = frame.get("deleted").and_then(|v| v.as_array())
                {
                    for id in ids
                        .iter()
                        .filter_map(|v| v.as_str())
                        .filter(|id| *id != "root")
                    {
                        // A subscriber may have dropped between the check and delivery.
                        let _ = self.deleted.send(id.to_owned());
                    }
                }
            }
            if frame.get("value").is_some()
                && self.snapshot.borrow().is_some()
                && *self.status.borrow() != SyncState::Synced
            {
                self.status.send_replace(SyncState::Synced);
            }
        }
        if frame.get("error").is_some()
            && frame.get("requestId").and_then(|v| v.as_str()) == Some("resync")
        {
            self.status.send_replace(SyncState::Disconnected);
        }
        if let Some(id) = frame.get("requestId").and_then(|v| v.as_str()) {
            let tx = self.pending.lock().remove(id);
            if let Some(tx) = tx {
                // A cancelled request no longer needs its response.
                let _ = tx.send(frame);
            }
        }
        false
    }
}

// Release the request slot on timeout, early return or task cancellation.
struct Pending<'a>(&'a State, &'a str);
impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.0.pending.lock().remove(self.1);
    }
}

/// A channel's shared LiveObjects graph.
#[derive(Clone, Debug)]
pub struct RealtimeObject(Channel);

impl Channel {
    /// Access the channel's LiveObjects. Call [RealtimeObject::get] to sync.
    pub fn object(&self) -> RealtimeObject {
        RealtimeObject(self.clone())
    }
}

impl RealtimeObject {
    fn state(&self) -> &State {
        self.0.inner().objects.get_or_init(State::new)
    }

    /// Observe the latest synchronization state, including recovery from a missed patch.
    pub fn sync_state(&self) -> watch::Receiver<SyncState> {
        self.state().status.subscribe()
    }

    /// Subscribe to deleted object IDs. A slow reader receives a lag error after 256 missed IDs.
    pub fn deletions(&self) -> broadcast::Receiver<String> {
        self.state().deleted.subscribe()
    }

    /// Wait for channel attachment and synchronize the root map.
    pub async fn get(&self) -> Result<PathObject> {
        self.request(None).await?;
        Ok(PathObject {
            object: self.clone(),
            keys: Vec::new(),
        })
    }

    /// Publish raw typed HTTP object operations as one batch.
    pub async fn publish(&self, operations: &[Value]) -> Result<Value> {
        self.request(Some(operations)).await
    }

    async fn request(&self, operations: Option<&[Value]>) -> Result<Value> {
        let channel = &self.0;
        let shared = channel.shared()?;
        if !shared.config.protocol.is_v2() || channel.kind() == ChannelKind::PrivateEncrypted {
            return Err(Error::unsupported(
                "LiveObjects requires an unencrypted Protocol V2 channel",
            ));
        }
        let state = self.state();
        // Cover pre-attach and post-ack waits as well as requests in the pending
        // table. A fast reconnect cannot undo a notification on this receiver.
        let mut reset = state.reset.subscribe();
        let request = async {
            if !channel.is_subscribed() {
                let mut attached = channel.stream_event("sockudo:subscription_succeeded", 1);
                if !shared
                    .channel(channel.name())
                    .is_some_and(|c| Arc::ptr_eq(&c, channel.inner()))
                    || matches!(
                        channel.inner().state.lock().sub,
                        crate::channel::SubState::Pending {
                            cancelled: true,
                            ..
                        }
                    )
                {
                    return Err(Error::NotConnected);
                }
                if !channel.is_subscribed() {
                    attached.recv().await.ok_or(Error::Closed)?;
                }
            }
            if operations.is_none() {
                if *state.status.borrow() == SyncState::Synced && state.snapshot.borrow().is_some()
                {
                    return Ok(Value::new_null());
                }
                state.begin_sync();
            }
            let mut updates = state.snapshot.subscribe();
            let id = fastrand::u128(..).to_string();
            let (tx, rx) = oneshot::channel();
            {
                let mut pending = state.pending.lock();
                if pending.len() >= 256 {
                    return Err(Error::Backpressure);
                }
                pending.insert(id.clone(), tx);
            }
            let _slot = Pending(state, &id);
            let epoch = shared.connected_epoch().ok_or(Error::NotConnected)?;
            let (name, body) = match operations {
                Some(ops) => ("sockudo:object", json!({"requestId":id,"operations":ops})),
                None => ("sockudo:object_sync", json!({"requestId":id,"delta":true})),
            };
            let message = shared.encode(name, Some(channel.name()), &codec::to_json(&body)?)?;
            shared.send_frames(epoch, vec![message]).await?;
            let frame = rx.await.map_err(|_| Error::NotConnected)?;
            if let Some(error) = frame.get("error") {
                return Err(Error::Server {
                    code: error.get("code").and_then(|v| v.as_i64()),
                    message: error
                        .get("message")
                        .and_then(|v| v.as_str())
                        .unwrap_or("object request failed")
                        .to_owned(),
                });
            }
            if let Some(serial) = frame.get("serial").and_then(crate::event::value_to_u64)
                && state.snapshot.borrow().is_some()
            {
                updates
                    .wait_for(|v| v.as_ref().is_some_and(|(n, _)| *n >= serial))
                    .await
                    .map_err(|_| Error::Closed)?;
            }
            Ok(frame)
        };
        let result = tokio::select! {
            biased;
            _ = reset.changed() => return Err(Error::NotConnected),
            result = tokio::time::timeout(Duration::from_secs(15), request) => result.unwrap_or(Err(Error::Timeout)),
        };
        if operations.is_none() && result.is_err() {
            state.status.send_replace(SyncState::Disconnected);
        }
        result
    }
}

fn target(keys: &[String]) -> Value {
    if keys.is_empty() {
        json!({"objectId":"root"})
    } else {
        json!({"path":keys.iter().map(|k|k.replace('\\',r"\\").replace('.',r"\.").replace('*',r"\*")).collect::<Vec<_>>().join(".")})
    }
}

/// A stable reference to a path in the latest channel snapshot.
#[derive(Clone, Debug)]
pub struct PathObject {
    object: RealtimeObject,
    keys: Vec<String>,
}

impl PathObject {
    /// Follow a map key. Dots in the key are literal.
    pub fn get(&self, key: impl Into<String>) -> Self {
        let mut path = self.clone();
        path.keys.push(key.into());
        path
    }

    fn resolve<'a>(&self, mut node: &'a Value) -> Option<&'a Value> {
        for key in &self.keys {
            node = node
                .get("map")?
                .get("entries")?
                .get(key.as_str())?
                .get("data")?;
        }
        Some(node)
    }

    /// Get this path's leaf or counter value, or None for maps and missing paths.
    pub fn value(&self) -> Option<Value> {
        let snapshot = self.object.state().snapshot.borrow();
        let node = self.resolve(&snapshot.as_ref()?.1)?;
        if node.get("map").is_some() {
            None
        } else {
            Some(compact(node))
        }
    }

    /// Get a JSON projection of this subtree, with bytes in base64.
    pub fn compact(&self) -> Option<Value> {
        let root = Arc::clone(&self.object.state().snapshot.borrow().as_ref()?.1);
        self.resolve(&root).map(compact)
    }

    /// Receive coalesced channel changes. Re-read the path after changed() returns.
    pub fn subscribe(&self) -> watch::Receiver<Option<(u64, Arc<Value>)>> {
        self.object.state().snapshot.subscribe()
    }

    /// Queue writes relative to this path.
    pub fn batch(&self) -> BatchContext {
        BatchContext {
            path: self.clone(),
            operations: Vec::new(),
        }
    }

    /// Set a scalar or JSON value.
    pub async fn set(&self, key: &str, value: impl Serialize) -> Result<Value> {
        self.batch().set(key, value)?.commit().await
    }

    /// Create a nested map.
    pub async fn create_map(&self, key: &str) -> Result<Value> {
        self.batch().create_map(key).commit().await
    }

    /// Create a nested counter.
    pub async fn create_counter(&self, key: &str, count: f64) -> Result<Value> {
        self.batch().create_counter(key, count).commit().await
    }

    /// Increment this counter.
    pub async fn increment(&self, amount: f64) -> Result<Value> {
        self.batch().increment(amount).commit().await
    }

    /// Decrement this counter.
    pub async fn decrement(&self, amount: f64) -> Result<Value> {
        self.increment(-amount).await
    }

    /// Remove a map entry.
    pub async fn remove(&self, key: &str) -> Result<Value> {
        self.batch().remove(key).commit().await
    }
}

fn compact(node: &Value) -> Value {
    if let Some(entries) = node
        .get("map")
        .and_then(|m| m.get("entries"))
        .and_then(|e| e.as_object())
    {
        let mut map = sonic_rs::Object::new();
        for (key, entry) in entries {
            if let Some(data) = entry.get("data") {
                map.insert(key, compact(data));
            }
        }
        return Value::from(map);
    }
    if let Some(text) = node.get("json").and_then(|v| v.as_str()) {
        return sonic_rs::from_str(text).unwrap_or_default();
    }
    if let Some(n) = node
        .get("counter")
        .and_then(|c| c.get("data"))
        .and_then(|d| d.get("number"))
    {
        return n.clone();
    }
    ["number", "boolean", "string", "bytes"]
        .iter()
        .find_map(|k| node.get(*k).cloned())
        .unwrap_or_default()
}

/// A builder for batched, ordered path writes.
#[derive(Debug)]
pub struct BatchContext {
    path: PathObject,
    operations: Vec<Value>,
}

impl BatchContext {
    fn add(mut self, mut op: Value, kind: &str, data: Value) -> Self {
        op[kind] = data;
        self.operations.push(op);
        self
    }

    /// Queue a map write.
    pub fn set(self, key: &str, value: impl Serialize) -> Result<Self> {
        let value = sonic_rs::to_value(&value).map_err(|e| Error::Encode(e.to_string()))?;
        let leaf = if value.is_str() {
            json!({"string":value})
        } else if value.is_boolean() {
            json!({"boolean":value})
        } else if value.is_number() {
            json!({"number":value})
        } else {
            json!({"json":value.to_string()})
        };
        let op = target(&self.path.keys);
        Ok(self.add(op, "mapSet", json!({"key":key,"value":leaf})))
    }
    /// Queue a map removal.
    pub fn remove(self, key: &str) -> Self {
        let op = target(&self.path.keys);
        self.add(op, "mapRemove", json!({"key":key}))
    }
    /// Queue a counter increment.
    pub fn increment(self, amount: f64) -> Self {
        let op = target(&self.path.keys);
        self.add(op, "counterInc", json!({"number":amount}))
    }
    /// Queue a new map.
    pub fn create_map(self, key: &str) -> Self {
        let op = target(&self.path.get(key).keys);
        self.add(op, "mapCreate", json!({"semantics":0}))
    }
    /// Queue a new counter.
    pub fn create_counter(self, key: &str, count: f64) -> Self {
        let op = target(&self.path.get(key).keys);
        self.add(op, "counterCreate", json!({"count":count}))
    }
    /// Send the batch once.
    pub async fn commit(self) -> Result<Value> {
        self.path.object.publish(&self.operations).await
    }
}
