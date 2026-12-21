//! Opt-in native replication. Patches target the expanded view, so aliases,
//! escaped keys and cycles resolve identically to a full sync.
use crate::{Change, Graph, Result, Room, Subscription};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::broadcast;

const MAX_PATCH_OPS: usize = 256;

#[derive(Default)]
pub(super) struct Replica {
    stream: Option<broadcast::Sender<Arc<Change>>>,
    previous: Value,
    // Counter updates preserve topology. Cache just the last hot counter,
    // including all of its aliases, until a structural change.
    counter: Option<(String, Vec<String>, usize)>,
}

impl Graph {
    fn replica_view(&self) -> Result<Value> {
        let mut snapshot = self.snapshot()?;
        let mut detached = serde_json::Map::new();
        let mut budget = crate::graph::MAX_VIEW_BYTES;
        for id in self.detached.keys() {
            let value = self.render::<true>(id, false, &mut Vec::new(), &mut budget)?;
            detached.insert(id.clone(), value);
        }
        snapshot["detached"] = Value::Object(detached);
        Ok(snapshot)
    }
}

/// Native subscribers need only the action and the target. Leave any
/// operation data and authenticated origin on the Ably stream.
pub(super) fn summary(message: &Value) -> Value {
    let op = &message["operation"];
    json!({"action": op["action"], "objectId": op["objectId"]})
}

impl Replica {
    pub fn active(&self) -> bool {
        self.stream
            .as_ref()
            .is_some_and(|tx| tx.receiver_count() > 0)
    }

    fn increment(&mut self, graph: &Graph, id: &str, op: &Value) -> Option<Value> {
        if self.previous["detached"]
            .as_object()
            .is_some_and(|d| !d.is_empty())
        {
            return None;
        }
        let crate::graph::Node::Counter(number) = graph.nodes.get(id)? else {
            return None;
        };
        let root = &mut self.previous["value"];
        if self.counter.as_ref().is_none_or(|(last, _, _)| last != id) {
            let mut paths = Vec::new();
            counter_paths(root, id, "", &mut paths);
            self.counter = Some((id.into(), paths, encoded_len(root)));
        }
        let (_, paths, size) = self.counter.as_ref()?;
        if paths.is_empty() || paths.len() > MAX_PATCH_OPS {
            return None;
        }
        let patch: Vec<_> = paths
            .iter()
            .map(|path| json!({"op":"replace","path":path,"value":number}))
            .collect();
        if encoded_len(&patch).saturating_add(48) >= *size {
            return None;
        }
        for path in paths {
            *root.pointer_mut(path)? = json!(number);
        }
        let base = self.previous["serial"].take();
        self.previous["serial"] = json!(graph.serial);
        Some(
            json!({"baseSerial":base, "serial":graph.serial, "patch":patch,
                    "operations":[op]}),
        )
    }

    pub fn publish(&mut self, graph: &Graph, operations: Vec<Value>, reset: bool) -> Result<()> {
        if !self.active() {
            self.previous = Value::Null;
            return Ok(());
        }
        if !reset
            && let [op] = operations.as_slice()
            && op["action"] == 4
            && let Some(id) = op["objectId"].as_str()
            && let Some(frame) = self.increment(graph, id, op)
        {
            if let Some(tx) = &self.stream {
                let _ = tx.send(Arc::new(Change::snapshot(frame)));
            }
            return Ok(());
        }
        self.counter = None;
        let current = graph.replica_view()?;
        let mut frame = Value::Object(Default::default());
        let deleted: Vec<_> = operations
            .iter()
            .filter(|op| op["action"] == 5)
            .map(|op| op["objectId"].clone())
            .collect();
        if !deleted.is_empty() {
            frame["deleted"] = Value::Array(deleted);
        }
        if !operations.is_empty() {
            frame["operations"] = Value::Array(operations);
        }
        frame["serial"] = current["serial"].clone();
        let mut patch = Vec::new();
        if !reset {
            diff(&self.previous["value"], &current["value"], "", &mut patch);
        }
        // A full snapshot also resets detached objects. Patches carry the
        // detached dictionary only if a pinned instance changed.
        let use_patch = !reset
            && patch.len() <= MAX_PATCH_OPS
            && encoded_len(&patch).saturating_add(48) < encoded_len(&current["value"]);
        if use_patch {
            frame["baseSerial"] = self.previous["serial"].clone();
            frame["patch"] = Value::Array(patch);
            if self.previous["detached"] != current["detached"] {
                frame["detached"] = current
                    .get("detached")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
            }
        } else {
            frame["value"] = current["value"].clone();
            if let Some(detached) = current.get("detached") {
                frame["detached"] = detached.clone();
            }
        }
        self.previous = current;
        if let Some(tx) = &self.stream {
            let _ = tx.send(Arc::new(Change::snapshot(frame)));
        }
        Ok(())
    }
}

impl Room {
    pub fn incremental(&mut self) -> Result<Subscription> {
        let initial = self.graph.replica_view()?;
        let replica = &mut self.replica;
        if !replica.active() {
            replica.previous = initial.clone();
            replica.counter = None;
        }
        let stream = replica
            .stream
            .get_or_insert_with(|| broadcast::channel(16).0);
        Ok((initial, stream.subscribe()))
    }

    pub fn idle(&self) -> bool {
        self.native.receiver_count() == 0
            && self.ably.receiver_count() == 0
            && !self.replica.active()
    }
}

// Compare encoded sizes without allocating two serialized copies.
fn encoded_len<T: serde::Serialize>(value: &T) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(buf.len());
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    match serde_json::to_writer(&mut count, value) {
        Ok(()) => count.0,
        Err(_) => usize::MAX,
    }
}

fn counter_paths(node: &Value, id: &str, path: &str, paths: &mut Vec<String>) {
    if node["objectId"] == id && node.get("counter").is_some() {
        paths.push(format!("{path}/counter/data/number"));
    } else if let Some(entries) = node["map"]["entries"].as_object() {
        for (key, entry) in entries {
            if paths.len() > MAX_PATCH_OPS {
                return;
            }
            let key = key.replace('~', "~0").replace('/', "~1");
            counter_paths(
                &entry["data"],
                id,
                &format!("{path}/map/entries/{key}/data"),
                paths,
            );
        }
    }
}

fn diff(before: &Value, after: &Value, path: &str, changes: &mut Vec<Value>) {
    if changes.len() > MAX_PATCH_OPS || before == after {
        return;
    }
    let (Some(left), Some(right)) = (before.as_object(), after.as_object()) else {
        changes.push(json!({"op":"replace","path":path,"value":after}));
        return;
    };
    let child = |key: &str| format!("{path}/{}", key.replace('~', "~0").replace('/', "~1"));
    for key in left.keys() {
        if changes.len() > MAX_PATCH_OPS {
            return;
        }
        if !right.contains_key(key) {
            changes.push(json!({"op":"remove","path":child(key)}));
        }
    }
    for (key, value) in right {
        if changes.len() > MAX_PATCH_OPS {
            return;
        }
        match left.get(key) {
            None => changes.push(json!({"op":"add","path":child(key),"value":value})),
            Some(old) if old != value => diff(old, value, &child(key), changes),
            Some(_) => {}
        }
    }
}
