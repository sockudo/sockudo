use super::*;

fn write(store: &LiveObjects, body: Value) -> Result<Value> {
    store.publish("app", "board", body, Some("player"), Some("conn"))
}

fn read(store: &LiveObjects) -> Value {
    store.get("app", "board", None, None, true).unwrap()
}

#[test]
fn rollback_restores_keys_counters_links_serial_and_receipts() {
    let store = LiveObjects::default();
    write(
        &store,
        json!([
            {"path":"game","mapCreate":{}},
            {"path":"game.score","counterCreate":{"count":5}},
            {"path":"game","mapSet":{"key":"team","value":{"string":"blue"}}}
        ]),
    )
    .unwrap();
    let (before, mut events) = store.subscribe("app", "board", true).unwrap();
    let inc = json!({"path":"game.score","id":"p1","counterInc":{"number":2}});
    assert_eq!(
        write(
            &store,
            json!([
                inc, {"path":"game","mapRemove":{"key":"team"}},
                {"path":"game","mapClear":{}}, {"path":"game","objectDelete":{}},
                {"path":"other","mapCreate":{}}, {"counterInc":{"number":2}}
            ])
        ),
        Err(LiveError::Type)
    );
    assert_eq!(before, store.snapshot("app", "board").unwrap());
    assert!(events.is_empty());
    let first = write(&store, inc.clone()).unwrap();
    let retry = write(&store, inc).unwrap();
    assert_eq!(first["serials"], retry["serials"]);
    assert_eq!(
        events.try_recv().unwrap().native.as_ref().unwrap()["serial"],
        first["serial"]
    );
    assert!(events.is_empty());
    assert_eq!(read(&store), json!({"game":{"score":7.0,"team":"blue"}}));
}

#[test]
fn wildcard_deduplicates_references_and_honors_escaped_keys() {
    let store = LiveObjects::default();
    let counter = write(&store, json!({"path":r"team\.a","counterCreate":{}})).unwrap();
    write(
        &store,
        json!([
            {"mapSet":{"key":"also","value":{"objectId":counter["objectIds"][0]}}},
            {"path":r"\*","counterCreate":{}},
            {"path":"*","counterInc":{"number":2}},
            {"path":r"\*","counterInc":{"number":1}}
        ]),
    )
    .unwrap();
    assert_eq!(read(&store), json!({"team.a":2.0,"also":2.0,"*":3.0}));
    assert_eq!(
        store
            .get("app", "board", None, Some(r"team\.a"), true)
            .unwrap(),
        2.0
    );
    assert_eq!(
        store.get("other", "board", None, None, true).unwrap(),
        json!({})
    );
    assert_eq!(
        store.get("app", "other", None, None, true).unwrap(),
        json!({})
    );
}

#[test]
fn cyclic_view_is_finite_and_sync_preserves_identity() {
    let store = LiveObjects::default();
    let (_, mut reader) = store.subscribe("app", "board", false).unwrap();
    let op = json!({"mapSet":{"key":"cycle","value":{"objectId":"root"}}});
    write(&store, op).unwrap();
    assert_eq!(read(&store), json!({"cycle":null}));
    let event = reader.try_recv().unwrap();
    assert_eq!(event.state[0]["connectionId"], "conn");
    assert_eq!(event.state[0]["clientId"], "player");
    let (sync, _) = store.subscribe("app", "board", false).unwrap();
    assert_eq!(
        sync[0]["object"]["siteTimeserials"][SITE],
        event.state[0]["serial"]
    );
    assert_eq!(
        sync[0]["object"]["map"]["entries"]["cycle"]["data"]["objectId"],
        "root"
    );
}

#[test]
fn invalid_or_oversized_input_fails_without_partial_writes() {
    let store = LiveObjects::default();
    for op in [
        json!({"mapSet":{"key":"bad","value":{"bytes":"?"}}}),
        json!({"mapSet":{"key":"x","value":{"boolean":true,"string":"yes"}}}),
        json!({"mapSet":{"key":"x","value":{"objectId":"unknown"}}}),
        json!({"objectId":"counter:wrong@1234","counterCreateWithObjectId":{"nonce":"0123456789abcdef","initialValue":"{}"}}),
        json!({"mapCreate":{},"counterCreate":{}}),
        json!({"objectDelete":{}}),
        json!({"path":"x..y","mapCreate":{}}),
        json!({"mapSet":{"key":"large","value":{"string":"x".repeat(1024*1024)}}}),
        json!(vec![json!({"mapClear":{}}); MAX_BATCH + 1]),
    ] {
        assert!(write(&store, op).is_err());
    }
    assert_eq!(store.snapshot("app", "board").unwrap()["serial"], 0);
}

#[test]
fn concurrent_increments_have_one_total_order() {
    let store = LiveObjects::default();
    write(&store, json!({"path":"score","counterCreate":{}})).unwrap();
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                let mut last = 0;
                for _ in 0..100 {
                    let result =
                        write(&store, json!({"path":"score","counterInc":{"number":1}})).unwrap();
                    let serial = result["serial"].as_u64().unwrap();
                    assert!(serial > last);
                    last = serial;
                }
            });
        }
    });
    assert_eq!(read(&store)["score"], 800.0);
}
