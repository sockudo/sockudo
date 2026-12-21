//! Apply a batch to the predecessor selected by the version store. The batch
//! is also the wire delta for subscribers that already have that predecessor.
use crate::error::{Error, Result};
use crate::versioned_messages::{FieldPatch, MessageFieldDelta};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sockudo_protocol::messages::MessageData;
use std::borrow::Cow;

const MAX_OPERATIONS: usize = 256;
const MAX_DEPTH: usize = 64;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct MessagePatches {
    data: Vec<DataOperation>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "op", rename_all = "lowercase", deny_unknown_fields)]
enum DataOperation {
    Set {
        #[serde(default, skip_serializing_if = "String::is_empty")]
        path: String,
        data: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        encoding: Option<String>,
    },
    Append {
        #[serde(default, skip_serializing_if = "String::is_empty")]
        path: String,
        data: String,
    },
    Remove {
        path: String,
    },
}

fn invalid() -> Error {
    Error::InvalidMessageFormat("invalid message data patch or target".into())
}

fn key(token: &str) -> Result<Cow<'_, str>> {
    if !token.contains('~') {
        return Ok(Cow::Borrowed(token));
    }
    let mut chars = token.chars();
    let mut key = String::new();
    while let Some(c) = chars.next() {
        key.push(match c {
            '~' => match chars.next() {
                Some('0') => '~',
                Some('1') => '/',
                _ => return Err(invalid()),
            },
            other => other,
        });
    }
    Ok(Cow::Owned(key))
}

fn index(token: &str, len: usize) -> Result<usize> {
    if token.starts_with('+') || (token.starts_with('0') && token.len() > 1) {
        return Err(invalid());
    }
    token
        .parse::<usize>()
        .ok()
        .filter(|i| *i < len)
        .ok_or_else(invalid)
}

// Individually valid JSON values must not be nestable without bound across writes.
fn fits_depth(value: &Value, depth: usize) -> bool {
    if depth > MAX_DEPTH {
        return false;
    }
    match value {
        Value::Array(values) => values.iter().all(|v| fits_depth(v, depth + 1)),
        Value::Object(map) => map.values().all(|v| fits_depth(v, depth + 1)),
        _ => true,
    }
}

impl DataOperation {
    fn apply(&self, root: &mut Value) -> Result<()> {
        let path = match self {
            Self::Set { path, .. } | Self::Append { path, .. } | Self::Remove { path } => path,
        };
        let mut current = root;
        let mut depth = 0;
        if !path.is_empty() {
            let mut parts = path
                .strip_prefix('/')
                .ok_or_else(invalid)?
                .split('/')
                .peekable();
            while let Some(token) = parts.next() {
                depth += 1;
                if depth > MAX_DEPTH {
                    return Err(invalid());
                }
                let last = parts.peek().is_none();
                current = match current {
                    Value::Object(map) => {
                        let key = key(token)?;
                        if last && matches!(self, Self::Remove { .. }) {
                            return map.remove(key.as_ref()).map(|_| ()).ok_or_else(invalid);
                        }
                        if last && matches!(self, Self::Set { .. }) {
                            map.entry(key.into_owned()).or_insert(Value::Null)
                        } else {
                            map.get_mut(key.as_ref()).ok_or_else(invalid)?
                        }
                    }
                    Value::Array(values) => {
                        let i = index(token, values.len())?;
                        if last && matches!(self, Self::Remove { .. }) {
                            values.remove(i);
                            return Ok(());
                        }
                        &mut values[i]
                    }
                    _ => return Err(invalid()),
                }
            }
        }
        match self {
            Self::Set { data, encoding, .. } => {
                *current = match encoding.as_deref() {
                    None => Value::String(data.clone()),
                    Some("json") => {
                        let decoded = serde_json::from_str(data).map_err(|_| invalid())?;
                        if !fits_depth(&decoded, depth) {
                            return Err(invalid());
                        }
                        decoded
                    }
                    _ => return Err(invalid()),
                };
            }
            Self::Append { data, .. } => {
                let Value::String(text) = current else {
                    return Err(invalid());
                };
                text.push_str(data);
            }
            Self::Remove { .. } => return Err(invalid()),
        }
        Ok(())
    }
}

impl MessagePatches {
    pub(super) fn apply(&self, data: Option<&MessageData>) -> Result<MessageFieldDelta> {
        if self.data.is_empty() || self.data.len() > MAX_OPERATIONS {
            return Err(invalid());
        }
        let mut value = match data {
            Some(MessageData::Binary(_)) | None => return Err(invalid()),
            Some(data) => serde_json::to_value(data).map_err(|_| invalid())?,
        };
        for op in &self.data {
            op.apply(&mut value)?;
        }
        let updated = match value {
            Value::String(text) => MessageData::String(text),
            value => MessageData::Json(sonic_rs::to_value(&value).map_err(|_| invalid())?),
        };
        Ok(MessageFieldDelta {
            data: FieldPatch::Replace(updated),
            ..Default::default()
        })
    }
}
