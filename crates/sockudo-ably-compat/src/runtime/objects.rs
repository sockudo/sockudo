//! LiveObjects REST and realtime translation. Only authenticated identities
//! reach the state engine. Both wire formats use the same operation journal.
use super::*;
use crate::codec::WireValue as Wire;
use base64::engine::general_purpose::STANDARD;
use serde_json::Value as Json;
use sockudo_core::rate_limiter::{AppApiLimit, AppApiRateLimiter};
use sockudo_live_objects::Subscription;

pub(super) const FLAG_HAS_OBJECTS: u64 = 1 << 7;

#[derive(Deserialize)]
pub(super) struct ObjectQuery {
    key: Option<String>,
    #[serde(alias = "accessToken")]
    access_token: Option<String>,
    #[serde(alias = "clientId")]
    client_id: Option<String>,
    format: Option<String>,
    compact: Option<bool>,
    path: Option<String>,
}

// MessagePack bin is distinct from a string, even when its bytes are UTF-8.
fn from_wire(value: Wire) -> Json {
    match value {
        Wire::Null => Json::Null,
        Wire::String(s) => Json::String(s),
        Wire::Binary(b) => Json::String(STANDARD.encode(b)),
        Wire::Bool(b) => b.into(),
        Wire::U64(n) => n.into(),
        Wire::I64(n) => n.into(),
        Wire::F64(n) => n.into(),
        Wire::Array(a) => Json::Array(a.into_iter().map(from_wire).collect()),
        Wire::Map(m) => Json::Object(m.into_iter().map(|(k, v)| (k, from_wire(v))).collect()),
    }
}

fn to_wire(value: &Json, binary: bool) -> Wire {
    match value {
        Json::Null => Wire::Null,
        Json::Bool(b) => Wire::Bool(*b),
        Json::Number(n) => {
            if let Some(n) = n.as_u64() {
                Wire::U64(n)
            } else if let Some(n) = n.as_i64() {
                Wire::I64(n)
            } else {
                Wire::F64(n.as_f64().unwrap_or_default())
            }
        }
        Json::String(s) => Wire::String(s.clone()),
        Json::Array(a) => Wire::Array(a.iter().map(|v| to_wire(v, binary)).collect()),
        Json::Object(m) => {
            if binary
                && m.len() == 1
                && let Some(s) = m.get("bytes").and_then(Json::as_str)
                && let Ok(bytes) = STANDARD.decode(s)
            {
                return Wire::Map(BTreeMap::from([("bytes".into(), Wire::Binary(bytes))]));
            }
            Wire::Map(
                m.iter()
                    .map(|(k, v)| (k.clone(), to_wire(v, binary)))
                    .collect(),
            )
        }
    }
}

// Compact MessagePack needs type information until the final encoding step:
// a string containing valid base64 is still a string.
fn compact_binary(node: &Json) -> Wire {
    if let Some(entries) = node["map"]["entries"].as_object() {
        return Wire::Map(
            entries
                .iter()
                .map(|(key, entry)| (key.clone(), compact_binary(&entry["data"])))
                .collect(),
        );
    }
    if let Some(counter) = node.get("counter") {
        return to_wire(&counter["data"]["number"], false);
    }
    if let Some(bytes) = node["bytes"].as_str()
        && let Ok(decoded) = STANDARD.decode(bytes)
    {
        return Wire::Binary(decoded);
    }
    if node.get("objectId").is_some() {
        return Wire::Null;
    }
    node.as_object()
        .and_then(|o| o.values().next())
        .map_or(Wire::Null, |v| to_wire(v, false))
}

fn object_payload_limit(app: &App) -> Option<usize> {
    app.event_payload_limit_kb()
        .map(|kb| (kb as usize).saturating_mul(1024))
}

// The envelope (channel, action, msgSerial) is not part of the object body.
// Only measure state when the complete frame exceeds the app limit. Stream
// into a byte budget to avoid allocating a second copy of oversized input.
pub(super) fn object_payload_too_large(
    app: &App,
    inbound: &AblyProtocolMessage,
    format: AblyFormat,
    frame_bytes: usize,
) -> bool {
    let Some(limit) = object_payload_limit(app).filter(|limit| frame_bytes > *limit) else {
        return false;
    };
    let Some(state) = &inbound.state else {
        return false;
    };
    struct Budget(usize);
    impl std::io::Write for Budget {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_sub(bytes.len())
                .ok_or(std::io::ErrorKind::WriteZero)?;
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut budget = Budget(limit);
    let result = match format {
        AblyFormat::Json => serde_json::to_writer(&mut budget, state).map_err(|_| ()),
        AblyFormat::MsgPack => rmp_serde::encode::write(&mut budget, state).map_err(|_| ()),
    };
    if let Err(()) = result {
        debug!(app_id = %app.id, frame_bytes, "object payload exceeds app limit");
        return true;
    }
    false
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn ably_objects(
    Path(params): Path<HashMap<String, String>>,
    Query(query): Query<ObjectQuery>,
    method: http::Method,
    headers: HeaderMap,
    Extension(runtime): Extension<Arc<AblyCompatRuntime>>,
    State(handler): State<Arc<ConnectionHandler>>,
    limiter: Option<Extension<AppApiRateLimiter>>,
    body: Bytes,
) -> Response {
    let request = ably_rest_request_format(&headers);
    let format = ably_rest_response_format(&headers, query.format.as_deref(), request);
    let auth = match resolve_ably_auth(
        &runtime.hub,
        &handler,
        &headers,
        query.key.as_deref(),
        query.access_token.as_deref(),
        query.client_id.as_deref(),
    )
    .await
    {
        Ok(auth) => auth,
        Err(e) => return ably_error_response_format(e.status, e.code, e.message, format),
    };
    let channel = match parse_ably_channel_name(params["channelName"].clone()) {
        Ok(channel) => channel,
        Err(e) => return ably_app_error_response_format(e, format),
    };
    let publish = method == http::Method::POST;
    let check = if publish {
        AblyCapabilityCheck::ObjectPublish
    } else {
        AblyCapabilityCheck::ObjectSubscribe
    };
    if let Err(e) = ensure_ably_channel_capability(auth.capabilities.as_ref(), &channel, check) {
        return ably_error_response_format(e.status, e.code, e.message, format);
    }
    if !handler.supports_live_objects() || !handler.is_accepting() {
        return ably_error_response_format(
            StatusCode::SERVICE_UNAVAILABLE,
            50300,
            "LiveObjects requires local operation or shared storage",
            format,
        );
    }
    let store = &handler.live_objects;
    let compact = query.compact.unwrap_or(true);
    let operations = if publish {
        if object_payload_limit(&auth.app).is_some_and(|max| body.len() > max) {
            return ably_error_response_format(
                StatusCode::PAYLOAD_TOO_LARGE,
                40009,
                "Object payload too large",
                format,
            );
        }
        let ops = match decode_value::<Wire>(&body, request) {
            Ok(ops) => from_wire(ops),
            Err(_) => {
                return ably_error_response_format(
                    StatusCode::BAD_REQUEST,
                    40000,
                    "Malformed object operation",
                    format,
                );
            }
        };
        if auth.app.event_batch_size_limit().is_some_and(|max| {
            ops.as_array()
                .is_some_and(|batch| batch.len() > max as usize)
        }) {
            return ably_error_response_format(
                StatusCode::BAD_REQUEST,
                40000,
                "Too many object operations",
                format,
            );
        }
        Some(ops)
    } else {
        None
    };
    if let Some(Extension(limiter)) = limiter {
        let limit = match &operations {
            Some(ops) => AppApiLimit::events(&auth.app, || ops.as_array().map_or(1, Vec::len)),
            None => AppApiLimit::read(&auth.app),
        };
        if let Some(limit) = limit
            && let Some(seconds) = limiter
                .retry_after(&auth.app.id, &limit, handler.metrics().as_deref())
                .await
        {
            let mut response = ably_error_response_format(
                StatusCode::TOO_MANY_REQUESTS,
                42900,
                limit.message(),
                format,
            );
            response
                .headers_mut()
                .insert(http::header::RETRY_AFTER, seconds.into());
            return response;
        }
    }
    let result = if let Some(ops) = operations {
        store
            .publish_current(
                &auth.app.id,
                channel.base(),
                ops,
                auth.client_id.as_deref(),
                None,
            )
            .await
    } else {
        store
            .read_current(
                &auth.app.id,
                channel.base(),
                params.get("objectId").map(String::as_str),
                query.path.as_deref(),
                compact && format == AblyFormat::Json,
            )
            .await
    };
    match result {
        Ok(value) if !publish && compact && format == AblyFormat::MsgPack => {
            encode_ably_rest_response(StatusCode::OK, format, &compact_binary(&value))
                .unwrap_or_else(ably_app_error_response)
        }
        Ok(value) => encode_ably_rest_response(
            StatusCode::OK,
            format,
            &to_wire(&value, !compact && format == AblyFormat::MsgPack),
        )
        .unwrap_or_else(ably_app_error_response),
        Err(e) => {
            let status = StatusCode::from_u16(e.status()).unwrap_or(StatusCode::BAD_REQUEST);
            ably_error_response_format(status, u32::from(e.status()) * 100, e.to_string(), format)
        }
    }
}

pub(super) async fn handle_object_publish(
    handler: &ConnectionHandler,
    app: &App,
    connection_id: &str,
    auth: &ConnectionAuthorization,
    sender: &AblySender,
    attached: &HashMap<String, AblyConnectionAttachment>,
    mut inbound: AblyProtocolMessage,
) {
    let Some(attachment) = inbound.channel.as_ref().and_then(|c| attached.get(c)) else {
        return send_publish_nack(
            sender,
            &inbound,
            40160,
            "OBJECT requires channel attachment",
        );
    };
    if attachment.mode_flags & ABLY_MODE_OBJECT_PUBLISH == 0
        || ensure_ably_channel_capability(
            auth.capabilities.as_ref(),
            &attachment.channel,
            AblyCapabilityCheck::ObjectPublish,
        )
        .is_err()
    {
        return send_publish_nack(
            sender,
            &inbound,
            40160,
            "Channel does not permit object publish",
        );
    }
    if !handler.supports_live_objects() || !handler.is_accepting() {
        return send_publish_nack(
            sender,
            &inbound,
            50300,
            "LiveObjects requires local operation or shared storage",
        );
    }
    let (Some(Wire::Array(state)), Some(serial)) = (inbound.state.take(), inbound.msg_serial)
    else {
        return send_publish_nack(
            sender,
            &inbound,
            40000,
            "OBJECT requires state and msgSerial",
        );
    };
    if app
        .event_batch_size_limit()
        .is_some_and(|max| state.len() > max as usize)
    {
        return send_publish_nack(sender, &inbound, 40000, "Too many object operations");
    }
    let mut ops = Vec::with_capacity(state.len());
    for (i, msg) in state.into_iter().enumerate() {
        let Some(mut op) = from_wire(msg).get_mut("operation").map(Json::take) else {
            return send_publish_nack(sender, &inbound, 40000, "Malformed object operation");
        };
        if !op.is_object() || !op["action"].is_u64() || !op["objectId"].is_string() {
            return send_publish_nack(sender, &inbound, 40000, "Malformed object operation");
        }
        op["id"] = ably_realtime_message_id(connection_id, serial, i).into();
        ops.push(op);
    }
    match handler
        .live_objects
        .publish_current(
            &app.id,
            attachment.channel.base(),
            Json::Array(ops),
            auth.client_id.as_deref(),
            Some(connection_id),
        )
        .await
    {
        Ok(result) => {
            // Order the echo and ACK on the same outbound queue. A successful
            // write is visible locally when the publisher's promise resolves.
            if let Some(stream) = &attachment.object_stream
                && let Some(target) = result["serials"]
                    .as_array()
                    .and_then(|a| a.last())
                    .and_then(Json::as_str)
                && let Err(error) = stream
                    .queued
                    .clone()
                    .wait_for(|last| last.as_str() >= target)
                    .await
            {
                debug!(error=%error,"object subscription closed before echo");
            }
            let ack = AblyProtocolMessage {
                msg_serial: Some(serial),
                count: Some(publish_ack_count(&inbound)),
                res: Some(json!([{"serials":result["serials"]}])),
                ..empty_protocol_message(ACTION_ACK)
            };
            if let Err(error) = sender.send_protocol(&ack, OutboundPriority::Data) {
                debug!(error=%error,"object acknowledgement queue unavailable");
            }
        }
        Err(e) => send_publish_nack(sender, &inbound, u32::from(e.status()) * 100, e.to_string()),
    }
}

pub(super) async fn object_subscription(
    handler: &ConnectionHandler,
    app: &str,
    channel: &AblyChannelName,
    sender: &AblySender,
) -> Option<Subscription> {
    if !handler.supports_live_objects() || !handler.is_accepting() {
        send_channel_error(
            sender,
            channel.requested(),
            StatusCode::SERVICE_UNAVAILABLE,
            50300,
            "LiveObjects requires local operation or shared storage",
        );
        return None;
    }
    match handler
        .live_objects
        .subscribe_current(app, channel.base(), false)
        .await
    {
        Ok(sub) => Some(sub),
        Err(e) => {
            send_channel_error(
                sender,
                channel.requested(),
                StatusCode::SERVICE_UNAVAILABLE,
                50300,
                e.to_string(),
            );
            None
        }
    }
}

/// Owned by the socket's attachment. Detach, AUTH downgrade and disconnect
/// all drop this guard, including when a socket is replaced on resume.
pub(super) struct ObjectStream {
    task: tokio::task::JoinHandle<()>,
    queued: tokio::sync::watch::Receiver<String>,
}
impl Drop for ObjectStream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) fn start_objects(
    sender: &AblySender,
    channel: &AblyChannelName,
    (snapshot, mut updates): Subscription,
) -> Arc<ObjectStream> {
    let sender = sender.clone();
    let shared = channel.base() == channel.requested();
    let channel = channel.requested().to_owned();
    let binary = sender.format() == AblyFormat::MsgPack;
    let last = snapshot[0]["object"]["siteTimeserials"][sockudo_live_objects::SITE]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let (progress, queued) = tokio::sync::watch::channel(last);
    let task = tokio::spawn(async move {
        let sync = |snapshot: &Json| {
            let Some(states) = snapshot.as_array() else {
                return false;
            };
            let count = states.len();
            let sync = Uuid::new_v4().simple();
            for (i, state) in states.iter().enumerate() {
                let cursor = if i + 1 == count {
                    format!("{sync}:")
                } else {
                    format!("{sync}:{i}")
                };
                let msg = AblyProtocolMessage {
                    channel: Some(channel.clone()),
                    channel_serial: Some(cursor),
                    state: Some(Wire::Array(vec![to_wire(state, binary)])),
                    ..empty_protocol_message(ACTION_OBJECT_SYNC)
                };
                if let Err(error) = sender.send_protocol(&msg, OutboundPriority::Data) {
                    debug!(%error,channel,"object sync queue unavailable");
                    return false;
                }
            }
            true
        };
        if !sync(&snapshot) {
            return;
        }
        drop(snapshot);
        loop {
            let change = match updates.recv().await {
                Ok(change) => change,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(count)) => {
                    warn!(channel, skipped_count = count, "object subscription lagged");
                    send_channel_error(
                        &sender,
                        &channel,
                        StatusCode::SERVICE_UNAVAILABLE,
                        90003,
                        "Object sync required",
                    );
                    return;
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    send_channel_error(
                        &sender,
                        &channel,
                        StatusCode::SERVICE_UNAVAILABLE,
                        90003,
                        "Object authority unavailable",
                    );
                    return;
                }
            };
            let last = if change.reset {
                if !sync(&change.state) {
                    return;
                }
                change.state[0]["object"]["siteTimeserials"][sockudo_live_objects::SITE].as_str()
            } else {
                let encode = || {
                    let msg = AblyProtocolMessage {
                        channel: Some(channel.clone()),
                        state: Some(to_wire(&change.state, binary)),
                        ..empty_protocol_message(ACTION_OBJECT)
                    };
                    encode_protocol_bytes(&msg, sender.format())
                        .ok()
                        .map(Arc::new)
                };
                // Qualified channels have different requested names. Never
                // reuse the base channel's frame for a qualified subscription.
                let frame = if shared {
                    change.ably_frames[usize::from(binary)]
                        .get_or_init(encode)
                        .clone()
                } else {
                    encode()
                };
                let Some(frame) = frame else {
                    send_channel_error(
                        &sender,
                        &channel,
                        StatusCode::INTERNAL_SERVER_ERROR,
                        50000,
                        "Object encoding failed",
                    );
                    return;
                };
                if let Err(error) = sender.send_data(frame) {
                    debug!(%error,channel,"object delivery queue unavailable");
                    return;
                }
                change
                    .state
                    .as_array()
                    .and_then(|a| a.last())
                    .and_then(|v| v["serial"].as_str())
            };
            if let Some(serial) = last {
                progress.send_modify(|current| {
                    current.clear();
                    current.push_str(serial);
                });
            }
        }
    });
    Arc::new(ObjectStream { task, queued })
}

/// Metadata uses the normal MESSAGE envelope and has its own capability.
pub(super) fn inband_allowed(
    attachment: &AblyConnectionAttachment,
    caps: Option<&ConnectionCapabilities>,
) -> bool {
    attachment.params.contains_key("objects")
        && attachment.mode_flags & ABLY_MODE_SUBSCRIBE != 0
        && ensure_ably_channel_capability(
            caps,
            &attachment.channel,
            AblyCapabilityCheck::ChannelMetadata,
        )
        .is_ok()
}

pub(super) struct InbandStream(tokio::task::JoinHandle<()>);
impl Drop for InbandStream {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn metadata(channel: &str, data: Value) -> AblyProtocolMessage {
    AblyProtocolMessage {
        timestamp: Some(now_ms()),
        channel: Some(channel.to_owned()),
        messages: Some(vec![AblyMessage {
            name: Some("[meta]objects".into()),
            data: Some(data),
            ..Default::default()
        }]),
        ..empty_protocol_message(ACTION_MESSAGE)
    }
}

/// Validate the complete sequence before sending any of it. Object sync can
/// split large maps across frames, while metadata needs one frame per object.
fn inband_frames(channel: &str, snapshot: &Json, format: AblyFormat) -> Option<Vec<Bytes>> {
    let states = snapshot.as_array()?;
    let sync = Uuid::new_v4().simple().to_string();
    let mut frames = Vec::with_capacity(states.len());
    for (i, state) in states.iter().enumerate() {
        let mut data = json!({"syncId":sync,"object":state["object"]});
        if let Some(next) = states.get(i + 1) {
            let id = next["object"]["objectId"].as_str()?;
            if state["object"]["objectId"] == id {
                return None;
            }
            data.insert("nextCursor", json!(id));
        }
        let bytes = encode_protocol_bytes(&metadata(channel, data), format).ok()?;
        if bytes.len() > 64 * 1024 {
            return None;
        }
        frames.push(bytes);
    }
    Some(frames)
}

pub(super) fn start_inband(
    attachment: &mut AblyConnectionAttachment,
    handler: &ConnectionHandler,
    app: &str,
    sender: &AblySender,
    (mut snapshot, mut updates): Subscription,
) {
    use tokio::sync::broadcast::error::RecvError;
    let store = handler.live_objects.clone();
    let channel = attachment.channel.requested().to_owned();
    let base = attachment.channel.base().to_owned();
    let app = app.to_owned();
    let notify = attachment.params["objects"] == "notification";
    let sender = sender.clone();
    let task = tokio::spawn(async move {
        let notification = metadata(
            &channel,
            json!({"link":format!("/channels/{}/object",urlencoding::encode(&channel))}),
        );
        loop {
            if !notify {
                let Some(frames) = inband_frames(&channel, &snapshot, sender.format()) else {
                    send_channel_error(
                        &sender,
                        &channel,
                        StatusCode::PAYLOAD_TOO_LARGE,
                        40009,
                        "Object too large for inband sync",
                    );
                    return;
                };
                for bytes in frames {
                    if let Err(error) = sender.send_data(Arc::new(bytes)) {
                        debug!(%error,channel,"inband object sync queue unavailable");
                        return;
                    }
                }
            }
            drop(snapshot.take());
            match updates.recv().await {
                Err(RecvError::Closed) => break,
                Ok(_) | Err(RecvError::Lagged(_)) => {}
            }
            if notify {
                // Capture a new position before sending, preserving changes
                // made during the throttle interval for the next notification.
                updates = updates.resubscribe();
                if let Err(error) = sender.send_protocol(&notification, OutboundPriority::Data) {
                    debug!(%error,channel,"inband object notification queue unavailable");
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            if !notify {
                match store.subscribe_current(&app, &base, false).await {
                    Ok(sub) => (snapshot, updates) = sub,
                    Err(error) => {
                        warn!(%error,channel,"inband object refresh failed");
                        break;
                    }
                }
            }
        }
        send_channel_error(
            &sender,
            &channel,
            StatusCode::SERVICE_UNAVAILABLE,
            90003,
            "Object authority unavailable",
        );
    });
    attachment.inband = Some(Arc::new(InbandStream(task)));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_payload_budget_excludes_envelope_and_counts_whole_batch() {
        let mut app = App::default();
        let mut inbound = empty_protocol_message(ACTION_OBJECT);
        for format in [AblyFormat::Json, AblyFormat::MsgPack] {
            let size = |len| match format {
                AblyFormat::Json => Wire::String("x".repeat(len)),
                AblyFormat::MsgPack => Wire::Binary(vec![0xff; len]),
            };
            // JSON array delimiters, comma and two quoted strings take 7
            // bytes. MessagePack uses fixarray and two bin16 headers.
            for (bytes, rejected) in [(1016, false), (1017, false), (1018, true)] {
                inbound.state = Some(Wire::Array(vec![size(500), size(bytes - 500)]));
                app.policy.limits.max_event_payload_in_kb = None;
                assert!(!object_payload_too_large(&app, &inbound, format, 1200));
                app.policy.limits.max_event_payload_in_kb = Some(1);
                assert_eq!(
                    object_payload_too_large(&app, &inbound, format, 1200),
                    rejected
                );
            }
        }
    }

    #[test]
    fn connected_advertises_the_engines_effective_orphan_grace_in_milliseconds() {
        let store = sockudo_live_objects::LiveObjects::default().configured(
            sockudo_core::options::LiveObjectsConfig {
                orphan_grace_seconds: 37,
                ..Default::default()
            },
        );
        let message = connected_message(&store, "conn", "key", None, None);
        for format in [AblyFormat::Json, AblyFormat::MsgPack] {
            let bytes = crate::codec::encode_protocol_bytes(&message, format).unwrap();
            let wire = decode_value::<Wire>(&bytes, format).unwrap();
            assert_eq!(
                from_wire(wire)["connectionDetails"]["objectsGCGracePeriod"],
                37_000
            );
        }
    }
    #[test]
    fn inband_metadata_is_complete_and_bounded() {
        let data =
            serde_json::json!([{"object":{"objectId":"first"}},{"object":{"objectId":"root"}}]);
        let frames = inband_frames("game", &data, AblyFormat::Json).unwrap();
        let decode =
            |i: usize| serde_json::from_slice::<Json>(&frames[i]).unwrap()["messages"][0].clone();
        let first = decode(0);
        let last = decode(1);
        assert_eq!(first["name"], "[meta]objects");
        assert_eq!(first["data"]["syncId"], last["data"]["syncId"]);
        assert_eq!(first["data"]["nextCursor"], "root");
        assert!(last["data"].get("nextCursor").is_none());
        let oversized =
            serde_json::json!([{"object":{"objectId":"root","test":"a".repeat(65536)}}]);
        assert!(inband_frames("game", &oversized, AblyFormat::MsgPack).is_none());
    }
}
