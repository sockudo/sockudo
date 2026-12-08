//! A/B benchmark for the PR's claimed serde hot-path wins.
//!
//! Same file runs against `master` and the PR branch so the numbers are
//! comparable: it only uses public APIs that exist in both.

use criterion::{Criterion, criterion_group, criterion_main};
use sockudo_protocol::messages::{MessageData, MessageExtras, PusherApiMessage, PusherMessage};
use std::hint::black_box;

/// Eight extreme floats — exactly the shape the removed
/// `stabilize_serde_sonic_floats` loop walked, one full parse/format cycle each.
const DATA_8_FLOATS: &str = r#"{"a":0.1,"b":5e-324,"c":1.7976931348623157e308,"d":-0.0,"e":1e-308,"f":2.2250738585072014e-308,"g":9007199254740993.0,"h":1.2345678901234567e-100}"#;

/// `MessageData::Structured`: typed keys split out, everything else into `extra`.
const DATA_STRUCTURED: &str =
    r#"{"channel":"presence-1","channel_data":"{\"x\":1}","extra":123,"more":{"a":1.5}}"#;

/// A full `PusherMessage` carrying extras + AI extras (the `#[serde(flatten)]`
/// paths on `master`).
const MESSAGE_WITH_EXTRAS: &str = r#"{"event":"ai-turn","channel":"public-room","data":{"text":"hello","n":1},"extras":{"headers":{"tier":"pro","score":1.5,"ok":true},"ephemeral":true,"idempotencyKey":"idem-1","echo":false,"ai":{"transport":{"run-id":"r1","status":"streaming"},"codec":"vercel-ai-sdk-ui-message","type":"text-delta","fields":{"nested":[1,2,3]}},"ref":{"timeserial":"ts-1"}}}"#;

/// Just the extras object, to isolate the flatten replacement.
const EXTRAS_ONLY: &str = r#"{"headers":{"tier":"pro","score":1.5,"ok":true},"ephemeral":true,"idempotencyKey":"idem-1","echo":false,"ai":{"transport":{"run-id":"r1","status":"streaming"},"codec":"vercel-ai-sdk-ui-message","type":"text-delta","fields":{"nested":[1,2,3]}},"ref":{"timeserial":"ts-1"}}"#;

/// HTTP publish body (`ApiMessageData` + `PusherApiMessage`), parsed with
/// `serde_json` on the HTTP path.
const API_PUBLISH: &str = r#"{"name":"my-event","channel":"public-room","data":{"text":"hello","items":[1,2,3],"nested":{"a":1.5,"b":true}},"extras":{"headers":{"tier":"pro"},"idempotencyKey":"idem-1"}}"#;

fn bench_deserialize(c: &mut Criterion) {
    let mut group = c.benchmark_group("deserialize");

    group.bench_function("message_data_8_extreme_floats", |b| {
        b.iter(|| sonic_rs::from_str::<MessageData>(black_box(DATA_8_FLOATS)).unwrap())
    });
    group.bench_function("message_data_structured", |b| {
        b.iter(|| sonic_rs::from_str::<MessageData>(black_box(DATA_STRUCTURED)).unwrap())
    });
    group.bench_function("message_extras_only", |b| {
        b.iter(|| sonic_rs::from_str::<MessageExtras>(black_box(EXTRAS_ONLY)).unwrap())
    });
    group.bench_function("pusher_message_extras_ai", |b| {
        b.iter(|| sonic_rs::from_str::<PusherMessage>(black_box(MESSAGE_WITH_EXTRAS)).unwrap())
    });
    group.bench_function("pusher_api_message_serde_json", |b| {
        b.iter(|| serde_json::from_str::<PusherApiMessage>(black_box(API_PUBLISH)).unwrap())
    });

    group.finish();
}

/// HTTP response encoding. `master` serialized the payload twice per response:
/// `sonic_rs::to_vec` for the metrics length, then `axum::Json` (`serde_json`)
/// for the body. `SonicJsonResponse` serializes once and reuses the bytes.
fn bench_http_response(c: &mut Criterion) {
    let payload = serde_json::json!({
        "channels": {
            "public-room": { "user_count": 3, "subscription_count": 5 },
            "presence-lobby": { "user_count": 12, "subscription_count": 12 },
            "private-chat": { "user_count": 2, "subscription_count": 9 },
        }
    });

    let mut group = c.benchmark_group("http_response_encode");

    group.bench_function("sonic_once", |b| {
        b.iter(|| sonic_rs::to_vec(black_box(&payload)).unwrap())
    });
    group.bench_function("serde_json_once", |b| {
        b.iter(|| serde_json::to_vec(black_box(&payload)).unwrap())
    });
    group.bench_function("master_double_serialize", |b| {
        b.iter(|| {
            let len = sonic_rs::to_vec(black_box(&payload)).unwrap().len();
            let body = serde_json::to_vec(black_box(&payload)).unwrap();
            black_box((len, body))
        })
    });

    group.finish();
}

criterion_group!(benches, bench_deserialize, bench_http_response);
criterion_main!(benches);
