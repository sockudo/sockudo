use super::*;
use std::collections::{BTreeMap, HashSet};

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct Entry {
    pub data: Value,
    pub serial: String,
}

impl Entry {
    pub fn size(&self) -> usize {
        128 + self
            .data
            .as_object()
            .and_then(|o| o.values().next())
            .and_then(Value::as_str)
            .map_or(0, str::len)
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) enum Node {
    Map(BTreeMap<String, Entry>),
    Counter(f64),
}

impl Node {
    pub fn map(&self) -> Result<&BTreeMap<String, Entry>> {
        match self {
            Self::Map(m) => Ok(m),
            _ => Err(LiveError::Type),
        }
    }
    pub fn size(&self) -> usize {
        128 + match self {
            Self::Map(m) => m.iter().map(|(k, v)| k.len() + v.size()).sum(),
            Self::Counter(_) => 0,
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct Graph {
    pub nodes: HashMap<String, Node>,
    #[serde(default)]
    pub updated: u64,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub detached: HashMap<String, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_gc: Option<u64>,
    pub serial: u64,
    pub last: String,
    pub bytes: usize,
}

impl Default for Graph {
    fn default() -> Self {
        Self {
            nodes: HashMap::from([("root".into(), Node::Map(BTreeMap::new()))]),
            updated: 0,
            detached: HashMap::new(),
            next_gc: None,
            serial: 0,
            last: String::new(),
            bytes: 128,
        }
    }
}

/// Backslash quotes the following path character. Only bare stars expand.
pub(super) fn segments(path: &str) -> Result<Vec<(String, bool)>> {
    if path.len() > 4096 {
        return Err(LiveError::Limit);
    }
    if path.is_empty() {
        return Ok(Vec::new());
    }
    let mut result = Vec::new();
    let mut key = String::new();
    let mut chars = path.chars();
    let mut escaped = false;
    loop {
        let c = chars.next();
        match c {
            Some('\\') => {
                key.push(chars.next().ok_or(LiveError::Invalid)?);
                escaped = true;
            }
            Some('.') | None => {
                if key.is_empty() || result.len() >= MAX_DEPTH {
                    return Err(LiveError::Invalid);
                }
                let wildcard = !escaped && key == "*";
                result.push((std::mem::take(&mut key), wildcard));
                if c.is_none() {
                    break;
                }
                escaped = false;
            }
            Some(c) => key.push(c),
        }
    }
    Ok(result)
}

impl Graph {
    pub fn node(&self, id: &str) -> Result<&Node> {
        self.nodes.get(id).ok_or(LiveError::Missing)
    }

    pub fn targets(&self, root: &str, parts: &[(String, bool)]) -> Result<Vec<String>> {
        let mut current = vec![root.to_owned()];
        for (key, wildcard) in parts {
            let mut next = Vec::new();
            let mut seen = HashSet::new();
            for id in current {
                let Node::Map(entries) = self.node(&id)? else {
                    continue;
                };
                let mut push = |entry: &Entry| {
                    if let Some(id) = entry.data["objectId"].as_str()
                        && seen.insert(id.to_owned())
                    {
                        next.push(id.to_owned());
                    }
                };
                if *wildcard {
                    entries.values().for_each(push);
                } else if let Some(entry) = entries.get(key) {
                    push(entry);
                }
                if next.len() > MAX_BATCH {
                    return Err(LiveError::Limit);
                }
            }
            if next.is_empty() {
                return Err(LiveError::Missing);
            }
            current = next;
        }
        Ok(current)
    }

    pub fn snapshot(&self) -> Result<Value> {
        let mut result = json!({"serial":self.serial});
        result["value"] = self.read("root", "", false)?;
        Ok(result)
    }

    pub fn read<'a>(&'a self, mut id: &'a str, path: &str, compact: bool) -> Result<Value> {
        let parts = segments(path)?;
        for (i, (key, _)) in parts.iter().enumerate() {
            let entry = self.node(id)?.map()?.get(key).ok_or(LiveError::Missing)?;
            if let Some(child) = entry.data["objectId"].as_str() {
                id = child;
            } else if i + 1 == parts.len() {
                return Ok(leaf(&entry.data, compact));
            } else {
                return Err(LiveError::Missing);
            }
        }
        self.render::<true>(id, compact, &mut Vec::new(), &mut { MAX_VIEW_BYTES })
    }

    /// Walk the same paths and charge the same budgets as replica_view, without
    /// cloning keys or materializing JSON. Aliases count once per expansion.
    pub fn validate_views<'a>(&'a self, detached: impl Iterator<Item = &'a String>) -> Result<()> {
        // A root-only graph can add at most one 128-byte cycle stub per
        // entry, already bounded by the entry's own minimum charge.
        if self.nodes.len() == 1 && self.bytes <= MAX_VIEW_BYTES / 2 {
            return Ok(());
        }
        let mut stack = Vec::with_capacity(MAX_DEPTH);
        self.render::<false>("root", false, &mut stack, &mut { MAX_VIEW_BYTES })?;
        let mut remaining = MAX_VIEW_BYTES;
        for id in detached {
            self.render::<false>(id, false, &mut stack, &mut remaining)?;
        }
        Ok(())
    }

    pub(super) fn render<'a, const EMIT: bool>(
        &'a self,
        id: &'a str,
        compact: bool,
        stack: &mut Vec<&'a str>,
        remaining: &mut usize,
    ) -> Result<Value> {
        if stack.len() >= MAX_DEPTH {
            return Err(LiveError::Limit);
        }
        *remaining = remaining.checked_sub(128).ok_or(LiveError::Limit)?;
        if stack.contains(&id) {
            return Ok(if !EMIT || compact {
                Value::Null
            } else {
                json!({"objectId":id})
            });
        }
        match self.node(id)? {
            Node::Counter(_) if !EMIT => Ok(Value::Null),
            Node::Counter(n) => Ok(if compact {
                json!(n)
            } else {
                json!({"objectId":id,"counter":{"data":{"number":n}}})
            }),
            Node::Map(entries) => {
                stack.push(id);
                let mut map = serde_json::Map::new();
                for (key, entry) in entries {
                    *remaining = remaining
                        .checked_sub(key.len() + entry.size())
                        .ok_or(LiveError::Limit)?;
                    let value = match entry.data["objectId"].as_str() {
                        Some(child) if !self.nodes.contains_key(child) => continue,
                        Some(child) => self.render::<EMIT>(child, compact, stack, remaining)?,
                        None if !EMIT => continue,
                        None => leaf(&entry.data, compact),
                    };
                    if !EMIT {
                        continue;
                    }
                    map.insert(
                        key.clone(),
                        if compact {
                            value
                        } else {
                            Value::Object(serde_json::Map::from_iter([("data".into(), value)]))
                        },
                    );
                }
                stack.pop();
                if !EMIT {
                    Ok(Value::Null)
                } else if compact {
                    Ok(Value::Object(map))
                } else {
                    let mut out = json!({"objectId":id,"map":{"semantics":"LWW"}});
                    out["map"]["entries"] = Value::Object(map);
                    Ok(out)
                }
            }
        }
    }

    /// Materialized state already includes initial values. Do not also transmit
    /// createOp or clients will add the initial counter twice.
    pub fn sync(&self) -> Value {
        let mut states = Vec::with_capacity(self.nodes.len());
        for (id, node) in &self.nodes {
            let mut object = json!({"objectId":id,"siteTimeserials":{},"tombstone":false});
            if !self.last.is_empty() {
                object["siteTimeserials"][SITE] = json!(&self.last);
            }
            match node {
                Node::Counter(n) => object["counter"] = json!({"count":n}),
                Node::Map(entries) => {
                    let mut size = 0;
                    let mut chunk = serde_json::Map::new();
                    for (key, entry) in entries {
                        if !chunk.is_empty() && size + key.len() + entry.size() > 60 * 1024 {
                            object["map"] = json!({"semantics":0,"entries":chunk});
                            states.push(json!({"object":object}));
                            chunk.clear();
                            size = 0;
                        }
                        size += key.len() + entry.size();
                        chunk.insert(
                            key.clone(),
                            json!({"data":entry.data,"timeserial":entry.serial}),
                        );
                    }
                    object["map"] = json!({"semantics":0,"entries":chunk});
                }
            }
            states.push(json!({"object":object}));
        }
        Value::Array(states)
    }
}

pub(super) const MAX_VIEW_BYTES: usize = 2 * 6_500_000;

fn leaf(data: &Value, compact: bool) -> Value {
    if !compact {
        return data.clone();
    }
    data.as_object()
        .and_then(|obj| obj.values().next())
        .cloned()
        .unwrap_or_default()
}
