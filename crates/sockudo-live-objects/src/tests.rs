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

#[test]
fn orphan_grace_tracks_aliases_cycles_and_reparenting_at_commit() {
    let store = LiveObjects::default();
    let map = write(&store, json!({"path":"child","mapCreate":{}})).unwrap();
    let id = &map["objectIds"][0];
    write(
        &store,
        json!([
            {"mapSet":{"key":"other","value":{"objectId":id}}},
            {"objectId":id,"mapSet":{"key":"self","value":{"objectId":id}}},
            {"parentId":id,"path":"points","counterCreate":{}},
            {"parentId":id,"path":"points","counterInc":{"number":4}},
            {"mapRemove":{"key":"child"}}
        ]),
    )
    .unwrap();
    let room = store.room("app", "board").unwrap();
    assert!(room.lock().graph.detached.is_empty());
    assert_eq!(read(&store)["other"]["points"], 4.0);
    write(&store, json!({"mapRemove":{"key":"other"}})).unwrap();
    assert_eq!(room.lock().graph.detached.len(), 2);
    write(
        &store,
        json!({"mapSet":{"key":"rescued","value":{"objectId":id}}}),
    )
    .unwrap();
    assert!(room.lock().graph.detached.is_empty());
    let (_, mut native) = store.subscribe_patches("app", "board").unwrap();
    let (_, mut ably) = store.subscribe("app", "board", false).unwrap();
    write(&store, json!({"mapRemove":{"key":"rescued"}})).unwrap();
    assert_eq!(
        native.try_recv().unwrap().native.as_ref().unwrap()["detached"][id.as_str().unwrap()]["objectId"],
        *id
    );
    ably.try_recv().unwrap();
    let mut guard = room.lock();
    let before = guard.graph.updated;
    let deadline = guard.graph.next_gc.unwrap() + store.policy.grace_ms;
    guard.maintain(store.policy, deadline - 1).unwrap();
    assert!(ably.is_empty());
    guard.maintain(store.policy, deadline).unwrap();
    assert_eq!(guard.graph.nodes.len(), 1);
    assert_eq!(guard.graph.updated, before);
    assert!(guard.graph.detached.is_empty());
    assert_eq!(guard.graph.bytes, 128);
    let frame = ably.try_recv().unwrap();
    assert!(
        frame
            .state
            .as_array()
            .unwrap()
            .iter()
            .all(|m| m["operation"]["action"] == 5)
    );
    let frame = native.try_recv().unwrap();
    let deleted = frame.native.as_ref().unwrap()["deleted"]
        .as_array()
        .unwrap();
    assert_eq!(deleted.len(), 2);
    assert!(deleted.contains(id));
}

#[test]
fn expiry_resets_receipts_and_streams_and_limits_roll_back() {
    let store = LiveObjects {
        policy: Policy {
            max_objects: 2,
            max_bytes: 512,
            ..Default::default()
        },
        ..Default::default()
    };
    let create = json!({"id":"once","path":"c","counterCreate":{}});
    let first = write(&store, create.clone()).unwrap();
    assert_eq!(
        write(&store, json!({"path":"d","counterCreate":{}})),
        Err(LiveError::Limit)
    );
    assert_eq!(
        write(
            &store,
            json!({"mapSet":{"key":"x","value":{"string":"x".repeat(513)}}})
        ),
        Err(LiveError::Limit)
    );
    let (_, mut events) = store.subscribe("app", "board", true).unwrap();
    let room = store.room("app", "board").unwrap();
    let expiry = room.lock().graph.expiry(store.policy);
    room.lock().maintain(store.policy, expiry).unwrap();
    assert!(matches!(
        events.try_recv(),
        Err(broadcast::error::TryRecvError::Closed)
    ));
    assert_eq!(read(&store), json!({}));
    assert_ne!(
        first["objectIds"],
        write(&store, create).unwrap()["objectIds"]
    );
}

#[test]
fn patches_update_every_alias_escape_keys_and_invalidate_old_paths() {
    let store = LiveObjects::default();
    let create = write(&store, json!({"path":"a~/b","counterCreate":{}})).unwrap();
    let id = &create["objectIds"][0];
    write(
        &store,
        json!({"mapSet":{"key":"alias","value":{"objectId":id}}}),
    )
    .unwrap();
    let (mut current, mut changes) = store.subscribe_patches("app", "board").unwrap();
    for _ in 0..3 {
        write(&store, json!({"objectId":id,"counterInc":{"number":1}})).unwrap();
        let event = changes.try_recv().unwrap();
        let frame = event.native.as_ref().unwrap();
        assert_eq!(frame["baseSerial"], current["serial"]);
        let patch = frame["patch"].as_array().unwrap();
        assert_eq!(patch.len(), 2);
        assert!(
            patch
                .iter()
                .any(|op| op["path"] == "/map/entries/a~0~1b/data/counter/data/number")
        );
        for op in patch {
            *current["value"]
                .pointer_mut(op["path"].as_str().unwrap())
                .unwrap() = op["value"].clone();
        }
        current["serial"] = frame["serial"].clone();
        assert_eq!(
            current["value"],
            store.snapshot("app", "board").unwrap()["value"]
        );
    }
    write(&store, json!({"mapRemove":{"key":"alias"}})).unwrap();
    changes.try_recv().unwrap();
    write(&store, json!({"objectId":id,"counterInc":{"number":2}})).unwrap();
    let event = changes.try_recv().unwrap();
    let frame = event.native.as_ref().unwrap();
    assert_eq!(frame["patch"].as_array().unwrap().len(), 1);
    assert_eq!(frame["patch"][0]["value"], 5.0);
}

#[test]
fn publish_without_readers_preserves_a_renderable_root_and_retry_receipts() {
    let store = LiveObjects::default();
    let ops: Vec<_> = (1..=MAX_DEPTH)
        .map(
            |depth| json!({"path":vec!["x";depth].join("."),"mapCreate":{},"id":depth.to_string()}),
        )
        .collect();
    let before = store.snapshot("app", "board").unwrap();
    assert_eq!(write(&store, json!(ops)), Err(LiveError::Limit));
    assert_eq!(store.snapshot("app", "board").unwrap(), before);
    write(&store, json!(&ops[..MAX_DEPTH - 1])).unwrap();
    assert!(read(&store)["x"].is_object());
    assert_eq!(
        write(&store, ops[MAX_DEPTH - 1].clone()),
        Err(LiveError::Limit)
    );
    assert!(store.subscribe("app", "board", true).is_ok());
}

#[test]
fn aliases_cannot_overflow_the_root_or_detached_view() {
    let store = LiveObjects::default();
    let result = write(&store, json!({"path":"child","mapCreate":{}})).unwrap();
    let id = &result["objectIds"][0];
    let refs: Vec<_> = (0..20)
        .map(|i| json!({"mapSet":{"key":i.to_string(),"value":{"objectId":id}}}))
        .collect();
    write(&store, json!(refs)).unwrap();
    let big = json!({"objectId":id,"mapSet":{"key":"text","value":{"string":"x".repeat(700_000)}}});
    let before = store.snapshot("app", "board").unwrap();
    assert_eq!(write(&store, big.clone()), Err(LiveError::Limit));
    assert_eq!(store.snapshot("app", "board").unwrap(), before);
    write(&store, json!({"mapClear":{}})).unwrap();
    write(&store, big).unwrap();
    let detached = json!({"mapCreate":{"entries":(0..20).map(|i|(i.to_string(),json!({"data":{"objectId":id}}))).collect::<serde_json::Map<_,_>>()}});
    assert_eq!(write(&store, detached), Err(LiveError::Limit));
    assert_eq!(read(&store), json!({}));
}
