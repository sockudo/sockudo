//! Track reachability at commit boundaries. A link removed and re-added in
//! the same batch must never start a deletion timer.
use crate::{Graph, LiveError, Result, Room, graph::Node, operation::Batch};
use serde_json::Value;
use std::collections::HashSet;
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Clone, Copy)]
pub(super) struct Policy {
    pub retention: u64,
    pub grace_ms: u64,
    pub max_objects: usize,
    pub max_bytes: usize,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            retention: 90 * 86_400,
            grace_ms: 86_400_000,
            max_objects: usize::MAX,
            max_bytes: 6_500_000,
        }
    }
}

impl Graph {
    pub fn mark_detached(&mut self, now: u64, validate: bool) -> Result<()> {
        let mut seen = HashSet::with_capacity(self.nodes.len());
        let mut pending = vec!["root"];
        while let Some(id) = pending.pop() {
            if seen.insert(id)
                && let Some(Node::Map(map)) = self.nodes.get(id)
            {
                pending.extend(
                    map.values()
                        .filter_map(|entry| entry.data["objectId"].as_str()),
                );
            }
        }
        // Validate the proposed detached set before changing any GC timers.
        if validate {
            self.validate_views(self.nodes.keys().filter(|id| !seen.contains(id.as_str())))?;
        }
        self.detached
            .retain(|id, _| self.nodes.contains_key(id) && !seen.contains(id.as_str()));
        for id in self.nodes.keys() {
            if !seen.contains(id.as_str()) && !self.detached.contains_key(id) {
                self.detached.insert(id.clone(), now);
            }
        }
        self.next_gc = self.detached.values().min().copied();
        Ok(())
    }

    pub fn expiry(&self, policy: Policy) -> u64 {
        let last = if self.updated == 0 {
            self.serial / 1000
        } else {
            self.updated
        };
        last.saturating_add(policy.retention * 1000)
    }

    pub fn needs_gc(&self, now: u64, policy: Policy) -> bool {
        self.next_gc
            .is_some_and(|start| start.saturating_add(policy.grace_ms) <= now)
    }

    /// Emit ordinary OBJECT_DELETE operations so expiry is ordered with writes.
    /// The caller commits each bounded batch before publishing its events.
    pub fn collect(&mut self, now: u64, policy: Policy) -> Result<Vec<Value>> {
        let expired: Vec<_> = self
            .detached
            .iter()
            .filter(|&(_, start)| start.saturating_add(policy.grace_ms) <= now)
            .take(crate::MAX_BATCH)
            .map(|(id, _)| id.clone())
            .collect();
        if expired.is_empty() {
            return Err(LiveError::Unavailable);
        }
        let updated = if self.updated == 0 {
            self.serial / 1000
        } else {
            self.updated
        };
        let message = uuid::Uuid::new_v4().simple().to_string();
        let mut batch = Batch::new(self, &message, None, None, policy);
        for id in expired {
            batch.delete(&id)?;
        }
        let (_, _, _, state) = batch.commit(&mut Default::default())?;
        // Internal maintenance never extends a channel's retention window.
        self.updated = updated;
        Ok(state)
    }
}

impl Room {
    pub fn maintain(&mut self, policy: Policy, now: u64) -> Result<()> {
        if self.graph.serial != 0 && self.graph.expiry(policy) <= now {
            // Closing the old streams forces a fresh sync even when a client
            // previously saw a serial larger than the new, empty root's zero.
            *self = Self::default();
        }
        while self.graph.needs_gc(now, policy) {
            let state = self.graph.collect(now, policy)?;
            self.deliver(state, None, None)?;
        }
        Ok(())
    }
}
