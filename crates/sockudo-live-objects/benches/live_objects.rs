use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use serde_json::json;
use sockudo_live_objects::LiveObjects;
use std::hint::black_box;

fn live_objects(c: &mut Criterion) {
    let store = LiveObjects::default();
    let result = store
        .publish(
            "app",
            "room",
            json!({"path":"votes","counterCreate":{}}),
            None,
            None,
        )
        .unwrap();
    let inc = json!({"objectId":result["objectIds"][0],"counterInc":{"number":1}});
    let set = json!({"objectId":"root","mapSet":{"key":"active","value":{"boolean":true}}});
    for (name, op) in [
        ("increment", inc.clone()),
        ("set", set.clone()),
        ("batch_16", json!(vec![inc.clone(); 16])),
    ] {
        c.bench_function(name, |b| {
            b.iter_batched(
                || op.clone(),
                |op| {
                    store
                        .publish("app", "room", black_box(op), None, None)
                        .unwrap()
                },
                BatchSize::SmallInput,
            )
        });
    }
    for i in 0..100 {
        let mut op = set.clone();
        op["mapSet"]["key"] = json!(format!("k{i}"));
        store.publish("app", "room", op, None, None).unwrap();
    }
    c.bench_function("compact_102", |b| {
        b.iter(|| store.get("app", "room", None, None, true).unwrap())
    });
    c.bench_function("read_path_102", |b| {
        b.iter(|| {
            store
                .get("app", "room", None, Some(black_box("votes")), true)
                .unwrap()
        })
    });
    for incremental in [false, true] {
        let (name, (_, mut updates)) = if incremental {
            (
                "increment_patch_102",
                store.subscribe_patches("app", "room").unwrap(),
            )
        } else {
            (
                "increment_snapshot_102",
                store.subscribe("app", "room", true).unwrap(),
            )
        };
        c.bench_function(name, |b| {
            b.iter_batched(
                || inc.clone(),
                |op| {
                    store.publish("app", "room", op, None, None).unwrap();
                    let change = updates.try_recv().unwrap();
                    serde_json::to_vec(change.native.as_ref().unwrap()).unwrap()
                },
                BatchSize::SmallInput,
            )
        });
    }
    let (_, mut receiver) = store.subscribe("app", "room", false).unwrap();
    c.bench_function("increment_ably_receiver", |b| {
        b.iter_batched(
            || inc.clone(),
            |op| {
                store.publish("app", "room", op, None, None).unwrap();
                receiver.try_recv().unwrap()
            },
            BatchSize::SmallInput,
        )
    });
    let (_, mut native) = store.subscribe("app", "room", true).unwrap();
    c.bench_function("increment_both_102", |b| {
        b.iter_batched(
            || inc.clone(),
            |op| {
                store.publish("app", "room", op, None, None).unwrap();
                receiver.try_recv().unwrap();
                native.try_recv().unwrap()
            },
            BatchSize::SmallInput,
        )
    });
}
criterion_group!(benches, live_objects);
criterion_main!(benches);
