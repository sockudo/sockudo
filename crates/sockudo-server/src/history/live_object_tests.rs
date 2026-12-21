//! Exercise the same conditional writes and synchronization contract on every authority.
use sockudo_core::live_object_store::LiveObjectStore;
use std::sync::Arc;
use std::time::Duration;

pub(super) async fn conformance(storage: Arc<dyn LiveObjectStore>) {
    let key = "a".repeat(64);
    assert_eq!(storage.read(&key).await.unwrap(), None);
    assert!(
        !storage
            .compare_exchange(&key, Some("missing"), "bad", 60)
            .await
            .unwrap()
    );
    let create = |value| storage.compare_exchange(&key, None, value, 60);
    let (one, two) = tokio::join!(create("A"), create("B"));
    assert_ne!(one.unwrap(), two.unwrap());
    let current = storage.read(&key).await.unwrap().unwrap();
    for mismatch in [current.to_lowercase(), format!("{current} ")] {
        assert!(
            !storage
                .compare_exchange(&key, Some(&mismatch), "stale", 60)
                .await
                .unwrap()
        );
    }
    let replace = |value| storage.compare_exchange(&key, Some(&current), value, 60);
    let (one, two) = tokio::join!(replace("世界"), replace("café"));
    assert_ne!(one.unwrap(), two.unwrap());
    let latest = storage.read(&key).await.unwrap().unwrap();
    assert!(matches!(latest.as_str(), "世界" | "café"));
    assert!(
        storage
            .compare_exchange(&key, Some(&latest), "expired", 2)
            .await
            .unwrap()
    );
    tokio::time::sleep(Duration::from_millis(2200)).await;
    assert_eq!(storage.read(&key).await.unwrap(), None);
    assert!(
        !storage
            .compare_exchange(&key, Some("expired"), "stale", 60)
            .await
            .unwrap()
    );
    assert!(create("renewed").await.unwrap());
    assert_eq!(
        storage.read(&key).await.unwrap().as_deref(),
        Some("renewed")
    );
    #[cfg(feature = "live-objects")]
    exercise_nodes(storage).await;
}

#[cfg(feature = "live-objects")]
async fn exercise_nodes(store: Arc<dyn LiveObjectStore>) {
    use serde_json::json;
    use sockudo_live_objects::LiveObjects;
    let reader = LiveObjects::with_store(store.clone());
    let writer = LiveObjects::with_store(store.clone());
    let (_, mut changes) = reader.subscribe_current("app", "game", true).await.unwrap();
    writer
        .publish_current(
            "app",
            "game",
            json!({"path":"score","counterCreate":{"count":5}}),
            None,
            None,
        )
        .await
        .unwrap();
    let change = tokio::time::timeout(Duration::from_secs(5), changes.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        change.native.as_ref().unwrap()["value"]["map"]["entries"]["score"]["data"]["counter"]
            ["data"]["number"]
            .as_f64(),
        Some(5.0)
    );
    let increment = json!({"id":"goal-1","path":"score","counterInc":{"number":1}});
    let (a, b) = tokio::join!(
        writer.publish_current("app", "game", increment.clone(), None, None),
        reader.publish_current("app", "game", increment, None, None)
    );
    assert_eq!(a.unwrap()["serial"], b.unwrap()["serial"]);
    let more = json!({"path":"score","counterInc":{"number":1}});
    let (a, b) = tokio::join!(
        writer.publish_current("app", "game", more.clone(), None, None),
        reader.publish_current("app", "game", more, None, None)
    );
    assert_ne!(a.unwrap()["serial"], b.unwrap()["serial"]);
    let recovered = LiveObjects::with_store(store);
    assert_eq!(
        recovered
            .read_current("app", "game", None, Some("score"), true)
            .await
            .unwrap()
            .as_f64(),
        Some(8.0)
    );

    // Force immutable checkpoint creation, replay on a different node, then
    // retire it by shrinking back below the inline threshold.
    let pad = "x".repeat(72 * 1024);
    writer
        .publish_current(
            "app",
            "game",
            json!({"mapSet":{"key":"pad","value":{"string":pad}}}),
            None,
            None,
        )
        .await
        .unwrap();
    recovered
        .publish_current(
            "app",
            "game",
            json!({"path":"score","counterInc":{"number":1}}),
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        reader
            .read_current("app", "game", None, None, true)
            .await
            .unwrap(),
        json!({"score":9.0, "pad":pad})
    );
    writer
        .publish_current(
            "app",
            "game",
            json!({"mapRemove":{"key":"pad"}}),
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        recovered
            .read_current("app", "game", None, None, true)
            .await
            .unwrap(),
        json!({"score":9.0})
    );
}
