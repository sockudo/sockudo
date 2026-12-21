//! Small channels use the original single-record CAS. For larger channels the
//! CAS publishes a pointer to an immutable checkpoint plus a bounded suffix of
//! normalised operations. Only the head is authoritative. A failed CAS cannot
//! expose staged data, and a missing checkpoint never means an empty graph.
use super::{Authority, Document, Graph, LiveError, Record, Result, now_ms, operation};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;

const INLINE_BYTES: usize = 64 * 1024;
const REFRESH_MS: u64 = 3_600_000;

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Checkpoint {
    key: String,
    serial: u64,
    renew_at: u64,
    ttl: u64,
}

#[derive(Deserialize)]
struct Stored {
    checkpoint: Checkpoint,
    serial: u64,
    updated: u64,
    retries: VecDeque<(String, Vec<String>, Vec<String>)>,
    tail: VecDeque<Record>,
}

#[derive(Serialize)]
struct Head<'a> {
    checkpoint: &'a Checkpoint,
    serial: u64,
    updated: u64,
    retries: &'a VecDeque<(String, Vec<String>, Vec<String>)>,
    tail: Vec<&'a Record>,
}

impl Checkpoint {
    fn new(channel: &str, serial: u64, ttl: u64) -> Self {
        let key = hex::encode(
            Sha256::new()
                .chain_update(channel)
                .chain_update(uuid::Uuid::new_v4().as_bytes())
                .finalize(),
        );
        Self {
            key,
            serial,
            renew_at: now_ms() + REFRESH_MS,
            ttl,
        }
    }

    fn covers(&self, doc: &Document, ttl: u64) -> bool {
        ttl <= self.ttl
            && now_ms() < self.renew_at
            && doc
                .tail
                .front()
                .is_some_and(|first| first.before <= self.serial)
    }
}

async fn fetch(authority: &Authority, key: &str) -> Result<Option<String>> {
    authority
        .read(key)
        .await
        .map_err(|_| LiveError::Unavailable)
}

fn decode<T: serde::de::DeserializeOwned>(raw: &str) -> Result<T> {
    serde_json::from_str(raw).map_err(|_| LiveError::Unavailable)
}

pub(super) async fn read(authority: &Authority, key: &str) -> Result<(Option<String>, Document)> {
    for _ in 0..4 {
        let Some(raw) = fetch(authority, key).await? else {
            return Ok((None, Document::default()));
        };
        if !raw.starts_with("{\"checkpoint\":") {
            let mut doc: Document = decode(&raw)?;
            // Records written before reachability tracking had no updated timestamp.
            if doc.graph.updated == 0 && doc.graph.serial > 0 {
                doc.graph.updated = doc.graph.serial / 1000;
                doc.graph.mark_detached(doc.graph.updated, false)?;
            }
            return Ok((Some(raw), doc));
        }
        let stored: Stored = decode(&raw)?;
        let base = &stored.checkpoint;
        if base.key.len() != 64
            || !base.key.bytes().all(|b| b.is_ascii_hexdigit())
            || base.key == key
        {
            return Err(LiveError::Unavailable);
        }
        let Some(snapshot) = fetch(authority, &base.key).await?.filter(|s| !s.is_empty()) else {
            // A concurrent compaction may have already retired this checkpoint.
            if fetch(authority, key).await?.as_ref() != Some(&raw) {
                continue;
            }
            return Err(LiveError::Unavailable);
        };
        let mut graph: Graph = decode(&snapshot)?;
        if graph.serial != base.serial {
            return Err(LiveError::Unavailable);
        }
        for record in stored.tail.iter().filter(|r| r.after > base.serial) {
            if graph.serial != record.before {
                return Err(LiveError::Unavailable);
            }
            let messages: Vec<serde_json::Value> = decode(record.state.get())?;
            operation::replay(&mut graph, messages, record.after)?;
        }
        if graph.serial != stored.serial {
            return Err(LiveError::Unavailable);
        }
        graph.updated = stored.updated;
        let doc = Document {
            graph,
            retries: stored.retries,
            tail: stored.tail,
            checkpoint: Some((stored.checkpoint, snapshot)),
        };
        return Ok((Some(raw), doc));
    }
    Err(LiveError::Unavailable)
}

fn encode<T: Serialize>(authority: &Authority, data: &T) -> Result<String> {
    let next = serde_json::to_string(data).map_err(|_| LiveError::Invalid)?;
    if next.len() > authority.max_document_bytes() {
        return Err(LiveError::Limit);
    }
    Ok(next)
}

async fn retire(authority: &Authority, (base, snapshot): &(Checkpoint, String)) {
    // A superseded or uncommitted checkpoint can never be published again.
    // The short-lived marker also protects readers racing this cleanup.
    if let Err(_error) = authority
        .compare_exchange(&base.key, Some(snapshot), "", 1)
        .await
    {
        // The driver diagnostic may contain the stored document.
        tracing::warn!("live object checkpoint cleanup deferred to expiry");
    }
}

pub(super) async fn save(
    authority: &Authority,
    key: &str,
    raw: Option<&str>,
    doc: &Document,
    ttl: u64,
) -> Result<Option<String>> {
    let previous = doc.checkpoint.as_ref();
    let reusable = previous.filter(|(base, _)| base.covers(doc, ttl));
    let mut staged = None;
    let next = if doc.graph.bytes < INLINE_BYTES {
        encode(authority, doc)?
    } else {
        let base = match reusable {
            Some((base, _)) => base,
            None => {
                let snapshot = encode(authority, &doc.graph)?;
                let base = Checkpoint::new(key, doc.graph.serial, ttl);
                let (base, _) = staged.insert((base, snapshot));
                base
            }
        };
        encode(
            authority,
            &Head {
                checkpoint: base,
                serial: doc.graph.serial,
                updated: doc.graph.updated,
                retries: &doc.retries,
                // Large records already represented by a fresh checkpoint
                // would otherwise be rewritten on every following increment.
                // A peer behind this boundary gets a full resynchronization.
                tail: doc
                    .tail
                    .iter()
                    .skip(
                        doc.tail
                            .iter()
                            .rposition(|r| {
                                r.after <= base.serial && r.state.get().len() >= INLINE_BYTES / 4
                            })
                            .map_or(0, |i| i + 1),
                    )
                    .collect(),
            },
        )?
    };
    if let Some((base, snapshot)) = &staged {
        // A refresh interval and a safety margin cover all head renewals that
        // can reference this immutable record. The head owns logical expiry.
        if !authority
            .compare_exchange(&base.key, None, snapshot, ttl + REFRESH_MS / 1000 + 300)
            .await
            .map_err(|_| LiveError::Unavailable)?
        {
            return Err(LiveError::Unavailable);
        }
    }
    // An ambiguous error may indicate success, so never retire the staged
    // checkpoint on error. Its own expiry bounds storage after a crash.
    let won = authority
        .compare_exchange(key, raw, &next, ttl)
        .await
        .map_err(|_| LiveError::Unavailable)?;
    if !won {
        if let Some(orphan) = &staged {
            retire(authority, orphan).await;
        }
        return Ok(None);
    }
    if let Some(old) = previous
        && (staged.is_some() || doc.graph.bytes < INLINE_BYTES)
    {
        retire(authority, old).await;
    }
    Ok(Some(next))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{LiveObjects, Policy};
    use parking_lot::Mutex;
    use serde_json::{Value, json};
    use sockudo_core::live_object_store::LiveObjectStore;
    use std::{collections::HashMap, sync::Arc};

    #[derive(Default)]
    struct Store(Mutex<HashMap<String, (String, u64)>>);

    #[async_trait::async_trait]
    impl LiveObjectStore for Store {
        async fn read(&self, key: &str) -> sockudo_core::error::Result<Option<String>> {
            Ok(self.0.lock().get(key).map(|row| row.0.clone()))
        }
        async fn compare_exchange(
            &self,
            key: &str,
            old: Option<&str>,
            next: &str,
            ttl: u64,
        ) -> sockudo_core::error::Result<bool> {
            let mut rows = self.0.lock();
            if rows.get(key).map(|row| row.0.as_str()) != old {
                return Ok(false);
            }
            rows.insert(key.to_owned(), (next.to_owned(), ttl));
            Ok(true)
        }
    }

    #[tokio::test]
    async fn unrenderable_batch_never_reaches_shared_storage() {
        let db = Arc::new(Store::default());
        let writer = LiveObjects::with_store(db.clone());
        let reader = LiveObjects::with_store(db.clone());
        let publish = |op| writer.publish_current("a", "c", op, None, None);
        publish(json!({"path":"score","counterCreate":{"count":5}}))
            .await
            .unwrap();
        let before = db.0.lock().clone();
        let (snapshot, mut events) = writer.subscribe_incremental("a", "c").await.unwrap();
        let inc = json!({"path":"score","id":"retry","counterInc":{"number":2}});
        let mut batch = vec![inc.clone()];
        batch.extend(
            (1..=crate::MAX_DEPTH)
                .map(|depth| json!({"path":vec!["x";depth].join("."),"mapCreate":{}})),
        );
        assert_eq!(publish(Value::Array(batch)).await, Err(LiveError::Limit));
        assert_eq!(*db.0.lock(), before);
        assert!(matches!(
            events.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        assert_eq!(
            reader.snapshot_current("a", "c").await.unwrap()["serial"],
            snapshot["serial"]
        );
        publish(inc).await.unwrap();
        let event = events.try_recv().unwrap();
        assert_eq!(
            event.native.as_ref().unwrap()["baseSerial"],
            snapshot["serial"]
        );
        assert_eq!(
            reader
                .read_current("a", "c", None, Some("score"), true)
                .await
                .unwrap(),
            7.0
        );
    }

    #[tokio::test]
    async fn compact_writes_replay_rotate_and_fail_closed_when_checkpoint_is_missing() {
        let db = Arc::new(Store::default());
        let engine = LiveObjects::with_store(db.clone());
        let key = super::super::key("a", "c").unwrap();
        let publish = |op| engine.publish_current("a", "c", op, None, None);
        publish(
            json!([{"mapSet":{"key":"large","value":{"string":"z".repeat(102400)}}},
                      {"path":"score","counterCreate":{}}]),
        )
        .await
        .unwrap();
        let first = db.read(&key).await.unwrap().unwrap();
        assert!(first.len() < 1024);
        let base = decode::<Stored>(&first).unwrap().checkpoint.key;
        for i in 1..=42 {
            publish(json!({"path":"score","counterInc":{"number":1}}))
                .await
                .unwrap();
            let head = db.read(&key).await.unwrap().unwrap();
            assert!(head.len() < 16 * 1024);
            let fresh = LiveObjects::with_store(db.clone());
            assert_eq!(
                fresh
                    .read_current("a", "c", None, Some("score"), true)
                    .await
                    .unwrap(),
                json!(i as f64)
            );
        }
        let current = decode::<Stored>(&db.read(&key).await.unwrap().unwrap())
            .unwrap()
            .checkpoint
            .key;
        assert_ne!(base, current);
        assert_eq!(db.0.lock()[&base].1, 1);
        let saved = db.0.lock().remove(&current).unwrap();
        assert_eq!(
            engine.snapshot_current("a", "c").await,
            Err(LiveError::Unavailable)
        );
        assert_eq!(
            publish(json!({"mapClear":{}})).await,
            Err(LiveError::Unavailable)
        );
        db.0.lock().insert(current, saved);
        publish(json!({"mapRemove":{"key":"large"}})).await.unwrap();
        let inline = db.read(&key).await.unwrap().unwrap();
        assert!(decode::<Document>(&inline).is_ok());
        assert_eq!(
            engine
                .read_current("a", "c", None, None, true)
                .await
                .unwrap(),
            json!({"score":42.0})
        );
    }

    #[tokio::test]
    async fn expired_store_never_serves_a_stale_local_snapshot() {
        let db = Arc::new(Store::default());
        let engine = LiveObjects::with_store(db.clone());
        engine
            .publish_current(
                "a",
                "c",
                json!({"path":"score","counterCreate":{}}),
                None,
                None,
            )
            .await
            .unwrap();
        let (_, mut receiver) = engine.subscribe_incremental("a", "c").await.unwrap();
        db.0.lock().clear();
        let (snapshot, _) = engine.subscribe_incremental("a", "c").await.unwrap();
        assert_eq!(snapshot["serial"], 0);
        assert_eq!(snapshot["detached"], json!({}));
        assert_eq!(snapshot["value"]["map"]["entries"], json!({}));
        assert!(receiver.recv().await.is_err());
    }

    #[tokio::test]
    async fn concurrent_compaction_cannot_replace_the_winning_snapshot() {
        let db = Arc::new(Store::default());
        let authority: Authority = db.clone();
        let mut doc = Document::default();
        doc.apply(
            "c",
            &[json!({"mapSet":{"key":"k","value":{"string":"z".repeat(88000)}}})],
            None,
            None,
            Policy::default(),
        )
        .unwrap();
        let first = save(&authority, "key", None, &doc, 86400)
            .await
            .unwrap()
            .unwrap();
        let loser = save(&authority, "key", None, &doc, 86400).await.unwrap();
        assert!(loser.is_none());
        let (raw, accepted) = read(&authority, "key").await.unwrap();
        assert_eq!(raw.as_deref(), Some(first.as_str()));
        assert_eq!(
            accepted.graph.snapshot().unwrap(),
            doc.graph.snapshot().unwrap()
        );
        assert_eq!(db.0.lock().values().filter(|row| row.1 == 1).count(), 1);
    }

    #[tokio::test]
    async fn shared_expiry_collects_detached_objects_without_extending_channel_ttl() {
        let db = Arc::new(Store::default());
        let mut engine = LiveObjects::with_store(db.clone());
        engine.policy = Policy {
            retention: 86400,
            grace_ms: 1,
            ..Default::default()
        };
        let result = engine
            .publish_current("a", "c", json!({"counterCreate":{}}), None, None)
            .await
            .unwrap();
        let id = result["objectIds"][0].as_str().unwrap();
        let key = super::super::key("a", "c").unwrap();
        let mut doc: Document = decode(&db.0.lock()[&key].0).unwrap();
        let last = doc.graph.updated - 60_000;
        doc.graph.updated = last;
        doc.graph.next_gc = Some(last);
        doc.graph.detached.insert(id.to_owned(), last);
        db.0.lock().get_mut(&key).unwrap().0 = serde_json::to_string(&doc).unwrap();
        assert_eq!(
            engine.read_current("a", "c", Some(id), None, true).await,
            Err(LiveError::Missing)
        );
        let (raw, ttl) = db.0.lock()[&key].clone();
        assert!(ttl <= 86340);
        let next: Document = decode(&raw).unwrap();
        let changes: Value = decode(next.tail.back().unwrap().state.get()).unwrap();
        assert_eq!(changes[0]["operation"]["action"], 5);
        assert_eq!(next.graph.updated, last);
    }
}
