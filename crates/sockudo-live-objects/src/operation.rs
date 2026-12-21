use super::*;
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use graph::{Entry, Node, segments};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const ACTIONS: [&str; 7] = [
    "mapCreate",
    "mapSet",
    "mapRemove",
    "counterCreate",
    "counterInc",
    "objectDelete",
    "mapClear",
];
type Committed = (u64, Vec<String>, Vec<String>, Vec<Value>);
type Retry = (String, Vec<String>, Vec<String>);

enum Undo {
    Node(String, Option<Node>),
    Key(String, String, Option<Entry>),
}

/// A journal proportional to the touched entries. A failed operation restores
/// the graph in reverse order, including overwritten and cleared maps.
pub(super) struct Batch<'a> {
    graph: &'a mut Graph,
    bytes: usize,
    undo: Vec<Undo>,
    state: Vec<Value>,
    ids: Vec<String>,
    serials: Vec<String>,
    pending: Vec<Retry>,
    message: &'a str,
    client: Option<&'a str>,
    connection: Option<&'a str>,
    time: u64,
    encoded: usize,
    topology_changed: bool,
    entry_grew: bool,
    policy: Policy,
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        for undo in self.undo.drain(..).rev() {
            match undo {
                Undo::Node(id, Some(node)) => {
                    self.graph.nodes.insert(id, node);
                }
                Undo::Node(id, None) => {
                    self.graph.nodes.remove(&id);
                }
                Undo::Key(id, key, old) => {
                    if let Some(Node::Map(map)) = self.graph.nodes.get_mut(&id) {
                        if let Some(entry) = old {
                            map.insert(key, entry);
                        } else {
                            map.remove(&key);
                        }
                    }
                }
            }
        }
        self.graph.bytes = self.bytes;
    }
}

impl<'a> Batch<'a> {
    pub fn new(
        graph: &'a mut Graph,
        message: &'a str,
        client: Option<&'a str>,
        connection: Option<&'a str>,
        policy: Policy,
    ) -> Self {
        let now = now_ms();
        let time = now.max(graph.serial / 1000);
        Self {
            bytes: graph.bytes,
            graph,
            undo: Vec::new(),
            state: Vec::new(),
            ids: Vec::new(),
            serials: Vec::new(),
            pending: Vec::new(),
            message,
            client,
            connection,
            time,
            encoded: 0,
            topology_changed: false,
            entry_grew: false,
            policy,
        }
    }

    pub fn snapshot(&self) -> Result<Value> {
        let mut value = self.graph.snapshot()?;
        value["serial"] = json!(self.serial());
        Ok(value)
    }

    fn serial(&self) -> u64 {
        if self.state.is_empty() {
            self.graph.serial
        } else {
            self.graph.serial.max(self.time * 1000) + self.state.len() as u64
        }
    }

    pub fn commit(self, retries: &mut VecDeque<Retry>) -> Result<Committed> {
        self.finish(retries, true)
    }

    fn finish(mut self, retries: &mut VecDeque<Retry>, validate: bool) -> Result<Committed> {
        // Increments and non-growing scalar edits preserve the view budgets.
        // Leave the undo journal intact until both native views are readable.
        if self.topology_changed {
            self.graph.mark_detached(self.time, validate)?;
        } else if validate && self.entry_grew {
            self.graph.validate_views(self.graph.detached.keys())?;
        }
        self.graph.serial = self.serial();
        if let Some(last) = self.state.last() {
            self.graph.updated = self.time;
            self.graph.last = last["serial"].as_str().unwrap_or_default().to_owned();
        }
        self.undo.clear();
        self.bytes = self.graph.bytes;
        retries.extend(self.pending.drain(..));
        while retries.len() > MAX_RETRIES {
            retries.pop_front();
        }
        Ok((
            self.graph.serial,
            std::mem::take(&mut self.ids),
            std::mem::take(&mut self.serials),
            std::mem::take(&mut self.state),
        ))
    }

    pub fn apply(&mut self, mut op: Value, retries: &VecDeque<Retry>) -> Result<()> {
        let retry = op.get("id").map(string).transpose()?.map(str::to_owned);
        if let Some(key) = &retry {
            if key.is_empty() || key.len() > 256 {
                return Err(LiveError::Invalid);
            }
            if let Some((_, ids, serials)) =
                self.pending.iter().chain(retries).find(|r| r.0 == *key)
            {
                if self.ids.len() + ids.len() > MAX_BATCH {
                    return Err(LiveError::Limit);
                }
                self.ids.extend_from_slice(ids);
                self.serials.extend_from_slice(serials);
                return Ok(());
            }
        }
        let start = self.ids.len();
        let id = op
            .get("objectId")
            .map(string)
            .transpose()?
            .map(str::to_owned);
        let path = op
            .get("path")
            .map(string)
            .transpose()?
            .map(segments)
            .transpose()?;
        if id.is_some() && path.is_some() {
            return Err(LiveError::Invalid);
        }
        let mut actions = ACTIONS
            .iter()
            .enumerate()
            .chain([
                (0, &"mapCreateWithObjectId"),
                (3, &"counterCreateWithObjectId"),
            ])
            .filter(|(_, key)| op.get(**key).is_some());
        let (action, &name) = actions.next().ok_or(LiveError::Invalid)?;
        if actions.next().is_some()
            || op
                .get("action")
                .is_some_and(|v| v.as_u64() != Some(action as u64))
        {
            return Err(LiveError::Invalid);
        }
        let mut data = op[name].take();
        if !data.is_object() {
            return Err(LiveError::Invalid);
        }
        let parent = op.get("parentId").map(string).transpose()?;
        if parent.is_some() && path.is_none() {
            return Err(LiveError::Invalid);
        }
        if action == 0 || action == 3 {
            let kind = if action == 0 { "map" } else { "counter" };
            let object_id = if name.ends_with("WithObjectId") {
                let supplied = id.ok_or(LiveError::Identity)?;
                let initial = string(&data["initialValue"])?;
                let nonce = string(&data["nonce"])?;
                let timestamp = supplied
                    .split_once('@')
                    .and_then(|(_, ms)| ms.parse::<u64>().ok())
                    .ok_or(LiveError::Identity)?;
                if nonce.len() < 16 || supplied != object_id_for(kind, initial, nonce, timestamp) {
                    return Err(LiveError::Identity);
                }
                data = serde_json::from_str(initial).map_err(|_| LiveError::Invalid)?;
                if !data.is_object() {
                    return Err(LiveError::Invalid);
                }
                supplied
            } else {
                if id.is_some() {
                    return Err(LiveError::Identity);
                }
                object_id_for(
                    kind,
                    &data.to_string(),
                    &uuid::Uuid::new_v4().simple().to_string(),
                    self.time,
                )
            };
            if action == 0 {
                if data
                    .get("semantics")
                    .is_some_and(|v| v != 0 && v != "LWW" && v != "lww")
                {
                    return Err(LiveError::Type);
                }
                data["semantics"] = json!(0);
            }
            self.write(&object_id, action, data)?;
            if let Some(mut parts) = path {
                let (key, wildcard) = parts.pop().ok_or(LiveError::Invalid)?;
                if wildcard {
                    return Err(LiveError::Invalid);
                }
                for parent in self.graph.targets(parent.unwrap_or("root"), &parts)? {
                    self.write(
                        &parent,
                        1,
                        json!({"key":key,"value":{"objectId":object_id}}),
                    )?;
                }
            }
        } else if let Some(id) = id {
            self.write(&id, action, data)?;
        } else {
            let targets = self.graph.targets(
                parent.unwrap_or("root"),
                path.as_deref().unwrap_or_default(),
            )?;
            for target in targets {
                self.write(&target, action, data.clone())?;
            }
        }
        if let Some(key) = retry {
            self.pending.push((
                key,
                self.ids[start..].to_vec(),
                self.serials[start..].to_vec(),
            ));
        }
        Ok(())
    }

    pub fn delete(&mut self, id: &str) -> Result<()> {
        self.write(id, 5, json!({}))
    }

    fn write(&mut self, id: &str, action: usize, data: Value) -> Result<()> {
        if self.ids.len() >= MAX_BATCH {
            return Err(LiveError::Limit);
        }
        self.encoded += data.to_string().len();
        if self.encoded > 1024 * 1024 {
            return Err(LiveError::Limit);
        }
        let n = self.graph.serial.max(self.time * 1000) + self.state.len() as u64 + 1;
        let serial = format!("{:014}-{:03}@{SITE}", n / 1000, n % 1000);
        self.topology_changed |= matches!(action, 0 | 3 | 5 | 6);
        match action {
            0 | 3 => {
                if self.graph.nodes.contains_key(id) {
                    return Err(LiveError::Identity);
                }
                if self.graph.nodes.len() >= self.policy.max_objects {
                    return Err(LiveError::Limit);
                }
                let node = if action == 0 {
                    let mut entries = BTreeMap::new();
                    if let Some(values) = data.get("entries") {
                        for (key, value) in values.as_object().ok_or(LiveError::Invalid)? {
                            let entry = self.entry(key, &value["data"], &serial)?;
                            entries.insert(key.to_owned(), entry);
                        }
                    }
                    Node::Map(entries)
                } else {
                    Node::Counter(
                        data.get("count")
                            .map(number)
                            .transpose()?
                            .unwrap_or_default(),
                    )
                };
                self.graph.bytes += node.size();
                self.graph.nodes.insert(id.to_owned(), node);
                self.undo.push(Undo::Node(id.to_owned(), None));
            }
            1 | 2 => {
                let key = string(&data["key"])?;
                let new = if action == 1 {
                    Some(self.entry(key, &data["value"], &serial)?)
                } else {
                    None
                };
                let Node::Map(map) = self.graph.nodes.get_mut(id).ok_or(LiveError::Missing)? else {
                    return Err(LiveError::Type);
                };
                self.topology_changed |= new
                    .as_ref()
                    .is_some_and(|entry| entry.data.get("objectId").is_some());
                let before = self.graph.bytes;
                let old = if let Some(entry) = new {
                    self.graph.bytes += key.len() + entry.size();
                    map.insert(key.to_owned(), entry)
                } else {
                    map.remove(key)
                };
                if let Some(entry) = &old {
                    self.topology_changed |= entry.data.get("objectId").is_some();
                    self.graph.bytes -= key.len() + entry.size();
                }
                self.entry_grew |= self.graph.bytes > before;
                self.undo
                    .push(Undo::Key(id.to_owned(), key.to_owned(), old));
            }
            4 => {
                let Node::Counter(count) =
                    self.graph.nodes.get_mut(id).ok_or(LiveError::Missing)?
                else {
                    return Err(LiveError::Type);
                };
                let next = *count + number(&data["number"])?;
                if !next.is_finite() {
                    return Err(LiveError::Invalid);
                }
                self.undo
                    .push(Undo::Node(id.to_owned(), Some(Node::Counter(*count))));
                *count = next;
            }
            5 | 6 => {
                if action == 5 && id == "root" {
                    return Err(LiveError::Invalid);
                }
                if action == 6 {
                    self.graph.node(id)?.map()?;
                }
                let old = self.graph.nodes.remove(id).ok_or(LiveError::Missing)?;
                self.graph.bytes -= old.size();
                if action == 6 {
                    self.graph
                        .nodes
                        .insert(id.to_owned(), Node::Map(BTreeMap::new()));
                    self.graph.bytes += 128;
                }
                self.undo.push(Undo::Node(id.to_owned(), Some(old)));
            }
            _ => return Err(LiveError::Invalid),
        }
        if self.graph.bytes > self.policy.max_bytes {
            return Err(LiveError::Limit);
        }
        let mut msg = json!({"id":format!("{}:{}",self.message,self.state.len()),"serial":serial,"timestamp":n/1000,"serialTimestamp":n/1000,"siteCode":SITE,
            "operation":{"action":action,"objectId":id,(ACTIONS[action]):data}});
        if let Some(client) = self.client {
            msg["clientId"] = json!(client);
        }
        if let Some(connection) = self.connection {
            msg["connectionId"] = json!(connection);
        }
        self.ids.push(id.to_owned());
        self.serials.push(serial);
        self.state.push(msg);
        Ok(())
    }

    fn entry(&self, key: &str, data: &Value, serial: &str) -> Result<Entry> {
        let obj = data
            .as_object()
            .filter(|o| o.len() == 1)
            .ok_or(LiveError::Invalid)?;
        let (kind, value) = obj.iter().next().ok_or(LiveError::Invalid)?;
        if key.is_empty() || key.len() > 1024 {
            return Err(LiveError::Invalid);
        }
        match kind.as_str() {
            "objectId" => {
                self.graph.node(string(value)?)?;
            }
            "boolean" if value.is_boolean() => {}
            "number" if value.is_number() => {}
            "string" if value.is_string() => {}
            "bytes" => {
                STANDARD
                    .decode(string(value)?)
                    .map_err(|_| LiveError::Invalid)?;
            }
            "json" => {
                let decoded: Value =
                    serde_json::from_str(string(value)?).map_err(|_| LiveError::Invalid)?;
                if !decoded.is_object() && !decoded.is_array() {
                    return Err(LiveError::Invalid);
                }
            }
            _ => return Err(LiveError::Invalid),
        }
        Ok(Entry {
            data: data.clone(),
            serial: serial.to_owned(),
        })
    }
}

fn string(value: &Value) -> Result<&str> {
    value.as_str().ok_or(LiveError::Invalid)
}
fn number(value: &Value) -> Result<f64> {
    value.as_f64().ok_or(LiveError::Invalid)
}

fn object_id_for(kind: &str, initial: &str, nonce: &str, time: u64) -> String {
    let digest = Sha256::new()
        .chain_update(initial)
        .chain_update(":")
        .chain_update(nonce)
        .finalize();
    format!("{kind}:{}@{time}", URL_SAFE_NO_PAD.encode(digest))
}

/// Reapply committed, expanded operations without resolving wildcards, creating
/// fresh IDs or acquiring new retry receipts. A discontinuity fails closed.
#[cfg(feature = "shared")]
pub(super) fn replay(graph: &mut Graph, messages: Vec<Value>, after: u64) -> Result<()> {
    let before = after
        .checked_sub(messages.len() as u64)
        .ok_or(LiveError::Unavailable)?;
    if messages.is_empty() || before < graph.serial {
        return Err(LiveError::Unavailable);
    }
    let policy = Policy {
        max_bytes: usize::MAX,
        ..Default::default()
    };
    let mut batch = Batch::new(graph, "", None, None, policy);
    batch.time = before / 1000;
    for mut message in messages {
        let op = &mut message["operation"];
        let action = op["action"].as_u64().ok_or(LiveError::Unavailable)? as usize;
        let kind = *ACTIONS.get(action).ok_or(LiveError::Unavailable)?;
        let data = op[kind].take();
        let id = op["objectId"].as_str().ok_or(LiveError::Unavailable)?;
        batch
            .write(id, action, data)
            .map_err(|_| LiveError::Unavailable)?;
        if batch
            .state
            .last()
            .is_none_or(|m| m["serial"] != message["serial"])
        {
            return Err(LiveError::Unavailable);
        }
    }
    if batch.serial() != after {
        return Err(LiveError::Unavailable);
    }
    // Journal records have already passed validation at commit.
    batch.finish(&mut VecDeque::new(), false)?;
    Ok(())
}
