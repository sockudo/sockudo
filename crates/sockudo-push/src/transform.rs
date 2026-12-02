use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sonic_rs::prelude::*;
use sonic_rs::{Object, Value, json};
use thiserror::Error;

use crate::domain::{
    MAX_APNS_BROADCAST_PAYLOAD_BYTES, MAX_FCM_PAYLOAD_BYTES, MAX_HMS_PAYLOAD_BYTES,
    MAX_REALTIME_PAYLOAD_BYTES, MAX_RENDERED_TEMPLATE_BYTES, MAX_WEB_PUSH_PAYLOAD_BYTES,
    MAX_WNS_PAYLOAD_BYTES, NotificationTemplate, ProviderOverridePayload, PushPayload,
    PushPriority, PushProviderKind, RenderedProviderPayload, validate_web_push_endpoint,
};

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PayloadTransformError {
    #[error("invalid {provider} override: {reason}")]
    InvalidOverride {
        provider: &'static str,
        reason: &'static str,
    },
    #[error("invalid template substitution: {reason}")]
    InvalidTemplate { reason: &'static str },
    #[error("{provider} payload exceeds {max_bytes} bytes")]
    PayloadTooLarge {
        provider: &'static str,
        max_bytes: usize,
    },
    #[error("{provider} payload serialization failed")]
    PayloadSerialization { provider: &'static str },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectivePushPayload {
    pub payload: PushPayload,
    pub provider_overrides: Vec<ProviderOverridePayload>,
}

pub const PUSH_PROVIDER_RENDER_ORDER: [PushProviderKind; 6] = [
    PushProviderKind::Fcm,
    PushProviderKind::Apns,
    PushProviderKind::WebPush,
    PushProviderKind::Hms,
    PushProviderKind::Wns,
    PushProviderKind::Realtime,
];

pub fn render_all_provider_payloads(
    payload: &PushPayload,
    overrides: &[ProviderOverridePayload],
) -> Result<Vec<RenderedProviderPayload>, PayloadTransformError> {
    PUSH_PROVIDER_RENDER_ORDER
        .into_iter()
        .map(|provider| render_provider_payload(provider, payload, overrides))
        .collect()
}

pub fn render_provider_payload(
    provider: PushProviderKind,
    payload: &PushPayload,
    overrides: &[ProviderOverridePayload],
) -> Result<RenderedProviderPayload, PayloadTransformError> {
    if let Some(provider_override) = overrides
        .iter()
        .find(|candidate| candidate.provider == provider)
    {
        validate_provider_override(provider, &provider_override.payload)?;
        return rendered_provider_payload(provider, provider_override.payload.clone(), true);
    }

    let payload = render_template_fields(payload)?;

    let rendered = match provider {
        PushProviderKind::Fcm => render_fcm(&payload),
        PushProviderKind::Apns => render_apns(&payload),
        PushProviderKind::WebPush => render_web_push(&payload),
        PushProviderKind::Hms => render_hms(&payload),
        PushProviderKind::Wns => json!({
            "type": "toast",
            "toast": {
                "visual": {
                    "binding": {
                        "template": "ToastGeneric",
                        "text": [payload.title, payload.body],
                        "image": payload.icon
                    }
                },
                "audio": { "src": payload.sound }
            },
            "data": payload.template_data
        }),
        PushProviderKind::Realtime => json!({
            "notification": notification_object(&payload),
            "data": payload.template_data
        }),
    };

    rendered_provider_payload(provider, rendered, false)
}

pub fn resolve_template_payload(
    template: &NotificationTemplate,
    payload: &PushPayload,
    request_overrides: &[ProviderOverridePayload],
) -> Result<EffectivePushPayload, PayloadTransformError> {
    let content = template
        .resolve_locale(requested_template_locale(payload))
        .ok_or(PayloadTransformError::InvalidTemplate {
            reason: "template locale is missing",
        })?;
    let payload = PushPayload {
        title: payload
            .title
            .clone()
            .or_else(|| Some(content.title.clone())),
        body: payload.body.clone().or_else(|| Some(content.body.clone())),
        icon: payload.icon.clone().or_else(|| content.icon.clone()),
        sound: payload.sound.clone().or_else(|| content.sound.clone()),
        collapse_key: payload
            .collapse_key
            .clone()
            .or_else(|| content.collapse_key.clone()),
        ..payload.clone()
    };
    Ok(EffectivePushPayload {
        payload,
        provider_overrides: merge_template_overrides(template, request_overrides)?,
    })
}

pub fn requested_template_locale(payload: &PushPayload) -> Option<&str> {
    payload
        .template_data
        .get("locale")
        .and_then(Value::as_str)
        .filter(|locale| !locale.trim().is_empty())
}

fn merge_template_overrides(
    template: &NotificationTemplate,
    request_overrides: &[ProviderOverridePayload],
) -> Result<Vec<ProviderOverridePayload>, PayloadTransformError> {
    let mut by_provider = BTreeMap::new();
    for (provider, override_payload) in &template.provider_overrides {
        if override_payload.provider != *provider {
            return Err(PayloadTransformError::InvalidTemplate {
                reason: "template provider override key mismatch",
            });
        }
        by_provider.insert(*provider, override_payload.clone());
    }
    for override_payload in request_overrides {
        by_provider.insert(override_payload.provider, override_payload.clone());
    }
    let overrides = by_provider.into_values().collect::<Vec<_>>();
    for override_payload in &overrides {
        validate_provider_override(override_payload.provider, &override_payload.payload)?;
    }
    Ok(overrides)
}

fn rendered_provider_payload(
    provider: PushProviderKind,
    payload: Value,
    used_override: bool,
) -> Result<RenderedProviderPayload, PayloadTransformError> {
    validate_rendered_payload_size(provider, &payload)?;
    Ok(RenderedProviderPayload {
        provider,
        payload,
        used_override,
    })
}

fn notification_object(payload: &PushPayload) -> Value {
    json!({
        "title": payload.title,
        "body": payload.body,
        "image": large_image(payload)
    })
}

/// `image`, falling back to `icon` as earlier releases did for FCM.
fn large_image(payload: &PushPayload) -> Option<&str> {
    payload.image.as_deref().or(payload.icon.as_deref())
}

/// `tag` replaces a notification that is already showing; default it to the collapse key so
/// one conversation keeps one notification on Android and the web, as `apns-collapse-id` does on iOS.
fn display_tag(payload: &PushPayload) -> Option<&str> {
    payload.tag.as_deref().or(payload.collapse_key.as_deref())
}

fn render_fcm(payload: &PushPayload) -> Value {
    let silent = payload.is_silent();
    let mut android = json!({
        "collapse_key": payload.collapse_key,
        "priority": payload.priority.map(|priority| match priority {
            PushPriority::High => "HIGH",
            PushPriority::Normal => "NORMAL",
        }),
    });
    let mut message = json!({ "data": string_map_data(payload) });
    if !silent {
        android["notification"] = json!({
            "sound": payload.sound,
            "channel_id": payload.channel_id,
            "tag": display_tag(payload),
            "click_action": payload.category,
            "notification_count": payload.badge,
        });
        message["notification"] = notification_object(payload);
    }
    message["android"] = android;
    prune_nulls(json!({ "message": message }))
}

fn render_apns(payload: &PushPayload) -> Value {
    let silent = payload.is_silent();
    let image = large_image(payload);
    let mutable = payload.mutable_content == Some(true) || image.is_some();
    let alert = (!silent
        && (payload.title.is_some() || payload.subtitle.is_some() || payload.body.is_some()))
    .then(|| {
        json!({
            "title": payload.title,
            "subtitle": payload.subtitle,
            "body": payload.body,
        })
    });
    let priority = if silent {
        "5"
    } else {
        match payload.priority {
            Some(PushPriority::Normal) => "5",
            Some(PushPriority::High) | None => "10",
        }
    };
    let mut rendered = json!({
        "headers": {
            "apns-push-type": if silent { "background" } else { "alert" },
            "apns-priority": priority,
            "apns-collapse-id": payload.collapse_key,
        },
        "aps": {
            "alert": alert,
            "badge": payload.badge,
            "sound": payload.sound,
            "thread-id": payload.thread_id,
            "category": payload.category,
            "content-available": (payload.content_available == Some(true)).then_some(1),
            "mutable-content": mutable.then_some(1),
            "interruption-level": payload.interruption_level.map(|level| level.as_str()),
        },
        "data": payload.template_data,
    });
    // Custom keys sit next to `aps`; a Notification Service Extension reads `image`.
    if let Some(image) = image {
        rendered["image"] = image.into();
    }
    if let Some(url) = &payload.url {
        rendered["url"] = url.as_str().into();
    }
    prune_nulls(rendered)
}

fn render_web_push(payload: &PushPayload) -> Value {
    let mut rendered = json!({
        "headers": {
            "urgency": match payload.priority {
                Some(PushPriority::High) => "high",
                Some(PushPriority::Normal) | None => "normal",
            },
            "topic": payload.collapse_key,
        },
        "notification": {
            "title": payload.title,
            "body": payload.body,
            "icon": payload.icon,
            "image": payload.image,
            "tag": display_tag(payload),
            "silent": payload.is_silent().then_some(true),
            "navigate": payload.url,
            "app_badge": payload.badge,
        },
        "data": payload.template_data,
    });
    // Declarative Web Push (Safari) needs the 8030 marker, a title and a navigate URL.
    if payload.url.is_some() && payload.title.is_some() {
        rendered["web_push"] = 8030.into();
    }
    prune_nulls(rendered)
}

fn render_hms(payload: &PushPayload) -> Value {
    let silent = payload.is_silent();
    let mut android = json!({
        "collapse_key": payload.collapse_key,
        "urgency": payload.priority.map(|priority| match priority {
            PushPriority::High => "HIGH",
            PushPriority::Normal => "NORMAL",
        }),
    });
    let mut message = json!({
        // HMS takes `data` as a string, not an object.
        "data": sonic_rs::to_string(&payload.template_data).unwrap_or_default(),
    });
    if !silent {
        android["notification"] = json!({
            "click_action": { "type": 3 },
            "sound": payload.sound,
        });
        message["notification"] = notification_object(payload);
    }
    message["android"] = android;
    prune_nulls(json!({ "message": message }))
}

/// FCM `data` is `map<string, string>`: non-string values are sent as JSON text, and `url`
/// is added unless the caller already set it.
fn string_map_data(payload: &PushPayload) -> Value {
    let mut data = Object::new();
    if let Some(object) = payload.template_data.as_object() {
        for (key, value) in object.iter() {
            let text = match value.as_str() {
                Some(text) => text.to_owned(),
                None if value.is_null() => continue,
                None => value.to_string(),
            };
            data.insert(key, text.as_str());
        }
    }
    if let Some(url) = &payload.url
        && data.get(&"url").is_none()
    {
        data.insert("url", url.as_str());
    }
    data.into_value()
}

/// Drops `null` members so optional fields are omitted rather than sent as null, and removes
/// objects left empty by that.
fn prune_nulls(mut value: Value) -> Value {
    if let Some(object) = value.as_object_mut() {
        let keys: Vec<String> = object.iter().map(|(key, _)| key.to_owned()).collect();
        for key in keys {
            let Some(child) = object.remove(&key) else {
                continue;
            };
            if child.is_null() {
                continue;
            }
            let pruned = prune_nulls(child);
            if pruned.as_object().is_some_and(|object| object.is_empty()) {
                continue;
            }
            object.insert(&key, pruned);
        }
    }
    value
}

fn render_template_fields(payload: &PushPayload) -> Result<PushPayload, PayloadTransformError> {
    let data = &payload.template_data;
    let rendered = PushPayload {
        title: render_optional_template(&payload.title, data)?,
        subtitle: render_optional_template(&payload.subtitle, data)?,
        body: render_optional_template(&payload.body, data)?,
        icon: render_optional_template(&payload.icon, data)?,
        image: render_optional_template(&payload.image, data)?,
        sound: render_optional_template(&payload.sound, data)?,
        collapse_key: render_optional_template(&payload.collapse_key, data)?,
        tag: render_optional_template(&payload.tag, data)?,
        thread_id: render_optional_template(&payload.thread_id, data)?,
        url: render_optional_template(&payload.url, data)?,
        ..payload.clone()
    };
    rendered
        .validate_templated_fields()
        .map_err(|_| PayloadTransformError::InvalidTemplate {
            reason: "expanded url, image, tag or threadId is invalid",
        })?;
    Ok(rendered)
}

fn render_optional_template(
    value: &Option<String>,
    data: &Value,
) -> Result<Option<String>, PayloadTransformError> {
    value
        .as_deref()
        .map(|raw| render_template_string(raw, data))
        .transpose()
}

fn render_template_string(raw: &str, data: &Value) -> Result<String, PayloadTransformError> {
    let mut output = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(start) = rest.find("{{") {
        let (prefix, after_start) = rest.split_at(start);
        output.push_str(prefix);
        let after_start = &after_start[2..];
        let Some(end) = after_start.find("}}") else {
            return Err(PayloadTransformError::InvalidTemplate {
                reason: "unterminated placeholder",
            });
        };
        let (key, after_key) = after_start.split_at(end);
        let replacement = lookup_template_value(data, key.trim())?;
        output.push_str(&replacement);
        if output.len() > MAX_RENDERED_TEMPLATE_BYTES {
            return Err(PayloadTransformError::InvalidTemplate {
                reason: "rendered output is too large",
            });
        }
        rest = &after_key[2..];
    }
    output.push_str(rest);
    if output.len() > MAX_RENDERED_TEMPLATE_BYTES {
        return Err(PayloadTransformError::InvalidTemplate {
            reason: "rendered output is too large",
        });
    }
    Ok(output)
}

fn lookup_template_value(data: &Value, key: &str) -> Result<String, PayloadTransformError> {
    if !key.starts_with("data.")
        || key == "data."
        || key.matches('.').count() > 4
        || !key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.'))
    {
        return Err(PayloadTransformError::InvalidTemplate {
            reason: "placeholder key must use a bounded data.* path",
        });
    }

    let key = &key["data.".len()..];
    if key.is_empty()
        || !key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.'))
    {
        return Err(PayloadTransformError::InvalidTemplate {
            reason: "placeholder key is not allowed",
        });
    }

    let mut current = data;
    for segment in key.split('.') {
        current = current
            .get(segment)
            .ok_or(PayloadTransformError::InvalidTemplate {
                reason: "placeholder key is missing",
            })?;
    }

    if let Some(value) = current.as_str() {
        Ok(value.to_owned())
    } else if current.is_number() {
        Ok(current.to_string())
    } else if let Some(value) = current.as_bool() {
        Ok(value.to_string())
    } else if current.is_null() {
        Ok(String::new())
    } else {
        Err(PayloadTransformError::InvalidTemplate {
            reason: "placeholder value must be scalar",
        })
    }
}

fn validate_provider_override(
    provider: PushProviderKind,
    payload: &Value,
) -> Result<(), PayloadTransformError> {
    match provider {
        PushProviderKind::Fcm | PushProviderKind::Hms => Ok(()),
        PushProviderKind::Apns => validate_apns_fields(payload),
        PushProviderKind::WebPush => validate_web_push_fields(payload),
        PushProviderKind::Wns => validate_wns_fields(payload),
        PushProviderKind::Realtime => Ok(()),
    }
}

fn validate_rendered_payload_size(
    provider: PushProviderKind,
    payload: &Value,
) -> Result<(), PayloadTransformError> {
    let provider_name = provider_label(provider);
    let max_bytes = provider_payload_limit(provider);
    let apns_body;
    let sized_payload = if provider == PushProviderKind::Apns {
        apns_body = apns_request_payload(payload);
        &apns_body
    } else {
        payload
    };
    let bytes = sonic_rs::to_vec(sized_payload).map_err(|_| {
        PayloadTransformError::PayloadSerialization {
            provider: provider_name,
        }
    })?;
    if bytes.len() > max_bytes {
        return Err(PayloadTransformError::PayloadTooLarge {
            provider: provider_name,
            max_bytes,
        });
    }
    Ok(())
}

fn provider_payload_limit(provider: PushProviderKind) -> usize {
    match provider {
        PushProviderKind::Fcm => MAX_FCM_PAYLOAD_BYTES,
        // Broadcast Live Activity pushes permit 5 KB. The APNs dispatcher
        // enforces the stricter 4 KB limit for device-token destinations.
        PushProviderKind::Apns => MAX_APNS_BROADCAST_PAYLOAD_BYTES,
        PushProviderKind::WebPush => MAX_WEB_PUSH_PAYLOAD_BYTES,
        PushProviderKind::Hms => MAX_HMS_PAYLOAD_BYTES,
        PushProviderKind::Wns => MAX_WNS_PAYLOAD_BYTES,
        PushProviderKind::Realtime => MAX_REALTIME_PAYLOAD_BYTES,
    }
}

/// The APNs request body: everything except the `headers` Sockudo sends as HTTP headers.
/// Custom keys stay next to `aps`, where Apple expects them.
pub(crate) fn apns_request_payload(payload: &Value) -> Value {
    let Some(object) = payload.as_object() else {
        return payload.clone();
    };
    let mut body = object.clone();
    body.remove(&"headers");
    body.into_value()
}

/// APNs push types and the suffix Apple requires on the bundle-ID topic for each.
/// `mdm` has no derivable topic: its topic comes from the MDM certificate, so callers must
/// send `apns-topic` themselves.
pub const APNS_PUSH_TYPES: [(&str, &str); 12] = [
    ("alert", ""),
    ("background", ""),
    ("voip", ".voip"),
    ("complication", ".complication"),
    ("fileprovider", ".pushkit.fileprovider"),
    ("mdm", ""),
    ("liveactivity", ".push-type.liveactivity"),
    ("location", ".location-query"),
    ("pushtotalk", ".voip-ptt"),
    ("widgets", ".push-type.widgets"),
    ("controls", ".push-type.controls"),
    ("accessory", ".push-type.accessory"),
];

pub fn apns_topic_suffix(push_type: &str) -> Option<&'static str> {
    APNS_PUSH_TYPES
        .iter()
        .find(|(name, _)| *name == push_type)
        .map(|(_, suffix)| *suffix)
}

fn provider_label(provider: PushProviderKind) -> &'static str {
    match provider {
        PushProviderKind::Fcm => "fcm",
        PushProviderKind::Apns => "apns",
        PushProviderKind::WebPush => "webPush",
        PushProviderKind::Hms => "hms",
        PushProviderKind::Wns => "wns",
        PushProviderKind::Realtime => "realtime",
    }
}

fn validate_apns_fields(payload: &Value) -> Result<(), PayloadTransformError> {
    let Some(headers) = payload.get("headers").and_then(Value::as_object) else {
        return Ok(());
    };
    if let Some(push_type) = headers.get(&"apns-push-type").and_then(Value::as_str)
        && apns_topic_suffix(push_type).is_none()
    {
        return Err(PayloadTransformError::InvalidOverride {
            provider: "apns",
            reason: "invalid apns-push-type",
        });
    }
    if let Some(priority) = headers.get(&"apns-priority").and_then(Value::as_str)
        && !matches!(priority, "1" | "5" | "10")
    {
        return Err(PayloadTransformError::InvalidOverride {
            provider: "apns",
            reason: "invalid apns-priority",
        });
    }
    if let Some(expiration) = headers.get(&"apns-expiration")
        && !(expiration.is_str() || expiration.is_number())
    {
        return Err(PayloadTransformError::InvalidOverride {
            provider: "apns",
            reason: "invalid apns-expiration",
        });
    }
    if let Some(topic) = headers.get(&"apns-topic")
        && !topic.is_str()
    {
        return Err(PayloadTransformError::InvalidOverride {
            provider: "apns",
            reason: "invalid apns-topic",
        });
    }
    if let Some(collapse_id) = headers.get(&"apns-collapse-id")
        && !collapse_id.is_str()
    {
        return Err(PayloadTransformError::InvalidOverride {
            provider: "apns",
            reason: "invalid apns-collapse-id",
        });
    }
    Ok(())
}

fn validate_web_push_fields(payload: &Value) -> Result<(), PayloadTransformError> {
    let Some(headers) = payload.get("headers").and_then(Value::as_object) else {
        return Ok(());
    };
    if let Some(ttl) = headers.get(&"ttl")
        && !(ttl.as_u64().is_some()
            || ttl
                .as_str()
                .and_then(|raw| raw.parse::<u64>().ok())
                .is_some())
    {
        return Err(PayloadTransformError::InvalidOverride {
            provider: "webPush",
            reason: "invalid ttl",
        });
    }
    if let Some(urgency) = headers.get(&"urgency").and_then(Value::as_str)
        && !matches!(urgency, "very-low" | "low" | "normal" | "high")
    {
        return Err(PayloadTransformError::InvalidOverride {
            provider: "webPush",
            reason: "invalid urgency",
        });
    }
    if let Some(topic) = headers.get(&"topic")
        && !topic.is_str()
    {
        return Err(PayloadTransformError::InvalidOverride {
            provider: "webPush",
            reason: "invalid topic",
        });
    }
    if let Some(audience) = headers.get(&"vapidAudience").and_then(Value::as_str) {
        validate_web_push_endpoint(audience).map_err(|_| {
            PayloadTransformError::InvalidOverride {
                provider: "webPush",
                reason: "invalid vapidAudience",
            }
        })?;
    }
    Ok(())
}

fn validate_wns_fields(payload: &Value) -> Result<(), PayloadTransformError> {
    if let Some(kind) = payload.get("type").and_then(Value::as_str)
        && !matches!(kind, "toast" | "tile" | "raw")
    {
        return Err(PayloadTransformError::InvalidOverride {
            provider: "wns",
            reason: "invalid type",
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::domain::{NotificationTemplate, TemplateContent};

    fn payload() -> PushPayload {
        PushPayload {
            template_id: Some("welcome".to_owned()),
            template_data: json!({"k": "v"}),
            title: Some("Hello".to_owned()),
            body: Some("Body".to_owned()),
            icon: Some("https://example.com/icon.png".to_owned()),
            sound: Some("default".to_owned()),
            collapse_key: Some("welcome".to_owned()),
            ..Default::default()
        }
    }

    #[test]
    fn generic_payload_maps_to_provider_shapes() {
        assert!(
            render_provider_payload(PushProviderKind::Fcm, &payload(), &[])
                .unwrap()
                .payload
                .get("message")
                .is_some()
        );
        assert!(
            render_provider_payload(PushProviderKind::Apns, &payload(), &[])
                .unwrap()
                .payload
                .get("aps")
                .is_some()
        );
        assert!(
            render_provider_payload(PushProviderKind::WebPush, &payload(), &[])
                .unwrap()
                .payload
                .get("headers")
                .is_some()
        );
        assert!(
            render_provider_payload(PushProviderKind::Wns, &payload(), &[])
                .unwrap()
                .payload
                .get("toast")
                .is_some()
        );
    }

    #[test]
    fn provider_overrides_take_precedence_and_are_validated() {
        let overrides = vec![ProviderOverridePayload {
            provider: PushProviderKind::Apns,
            payload: json!({
                "headers": {
                    "apns-push-type": "alert",
                    "apns-priority": "10",
                    "apns-topic": "com.example.app",
                    "apns-collapse-id": "welcome"
                },
                "aps": {"alert": "override"}
            }),
        }];
        let rendered =
            render_provider_payload(PushProviderKind::Apns, &payload(), &overrides).unwrap();
        assert!(rendered.used_override);
        assert_eq!(rendered.payload["aps"]["alert"], "override");

        let invalid = vec![ProviderOverridePayload {
            provider: PushProviderKind::WebPush,
            payload: json!({"headers": {"urgency": "now"}}),
        }];
        assert!(render_provider_payload(PushProviderKind::WebPush, &payload(), &invalid).is_err());
    }

    #[test]
    fn provider_overrides_apply_to_all_supported_providers() {
        let overrides = vec![
            ProviderOverridePayload {
                provider: PushProviderKind::Fcm,
                payload: json!({"message": {"data": {"provider": "fcm"}}}),
            },
            ProviderOverridePayload {
                provider: PushProviderKind::Apns,
                payload: json!({
                    "headers": {"apns-priority": "5"},
                    "aps": {"alert": "apns"}
                }),
            },
            ProviderOverridePayload {
                provider: PushProviderKind::WebPush,
                payload: json!({
                    "headers": {"ttl": 60, "urgency": "high", "topic": "topic-1"},
                    "notification": {"title": "web"}
                }),
            },
            ProviderOverridePayload {
                provider: PushProviderKind::Hms,
                payload: json!({"message": {"data": {"provider": "hms"}}}),
            },
            ProviderOverridePayload {
                provider: PushProviderKind::Wns,
                payload: json!({"type": "toast", "toast": {"visual": {}}}),
            },
            ProviderOverridePayload {
                provider: PushProviderKind::Realtime,
                payload: json!({"notification": {"title": "realtime"}}),
            },
        ];

        for provider in PUSH_PROVIDER_RENDER_ORDER {
            let rendered = render_provider_payload(provider, &payload(), &overrides).unwrap();
            assert!(rendered.used_override, "{provider:?}");
        }
        assert_eq!(
            render_provider_payload(PushProviderKind::Fcm, &payload(), &overrides)
                .unwrap()
                .payload["message"]["data"]["provider"],
            "fcm"
        );
        assert_eq!(
            render_provider_payload(PushProviderKind::WebPush, &payload(), &overrides)
                .unwrap()
                .payload["headers"]["urgency"],
            "high"
        );
        assert_eq!(
            render_provider_payload(PushProviderKind::Wns, &payload(), &overrides)
                .unwrap()
                .payload["type"],
            "toast"
        );
    }

    #[test]
    fn notification_template_resolves_locale_fallback_and_merges_overrides() {
        let template = NotificationTemplate {
            app_id: "app-1".to_owned(),
            template_id: "welcome".to_owned(),
            default_locale: "en".to_owned(),
            locales: BTreeMap::from([
                (
                    "en".to_owned(),
                    TemplateContent {
                        title: "Hello {{ data.name }}".to_owned(),
                        body: "Body".to_owned(),
                        icon: None,
                        sound: None,
                        collapse_key: Some("welcome".to_owned()),
                    },
                ),
                (
                    "fr".to_owned(),
                    TemplateContent {
                        title: "Bonjour {{ data.name }}".to_owned(),
                        body: "Corps".to_owned(),
                        icon: None,
                        sound: Some("default".to_owned()),
                        collapse_key: Some("bienvenue".to_owned()),
                    },
                ),
            ]),
            provider_overrides: BTreeMap::from([(
                PushProviderKind::Fcm,
                ProviderOverridePayload {
                    provider: PushProviderKind::Fcm,
                    payload: json!({"message": {"data": {"source": "template"}}}),
                },
            )]),
        };
        let mut input = payload();
        input.template_data = json!({"locale": "fr-CA", "name": "Ada"});
        input.title = None;
        input.body = None;
        input.sound = None;
        input.collapse_key = None;
        let request_override = ProviderOverridePayload {
            provider: PushProviderKind::Fcm,
            payload: json!({"message": {"data": {"source": "request"}}}),
        };

        let effective = resolve_template_payload(&template, &input, &[request_override]).unwrap();
        assert_eq!(
            effective.payload.title.as_deref(),
            Some("Bonjour {{ data.name }}")
        );
        assert_eq!(effective.payload.body.as_deref(), Some("Corps"));
        assert_eq!(effective.payload.sound.as_deref(), Some("default"));
        assert_eq!(effective.payload.collapse_key.as_deref(), Some("bienvenue"));

        let apns =
            render_provider_payload(PushProviderKind::Apns, &effective.payload, &[]).unwrap();
        assert_eq!(apns.payload["aps"]["alert"]["title"], "Bonjour Ada");

        let fcm = render_provider_payload(
            PushProviderKind::Fcm,
            &effective.payload,
            &effective.provider_overrides,
        )
        .unwrap();
        assert!(fcm.used_override);
        assert_eq!(fcm.payload["message"]["data"]["source"], "request");
    }

    #[test]
    fn missing_template_variable_and_oversized_payload_fail_before_dispatch() {
        let mut missing_variable = payload();
        missing_variable.title = Some("Hello {{ data.missing }}".to_owned());
        missing_variable.template_data = json!({"name": "Ada"});
        assert_eq!(
            render_provider_payload(PushProviderKind::Fcm, &missing_variable, &[]).unwrap_err(),
            PayloadTransformError::InvalidTemplate {
                reason: "placeholder key is missing"
            }
        );

        let mut oversized = payload();
        oversized.template_data = json!({"blob": "x".repeat(MAX_FCM_PAYLOAD_BYTES)});
        assert!(matches!(
            render_provider_payload(PushProviderKind::Fcm, &oversized, &[]),
            Err(PayloadTransformError::PayloadTooLarge {
                provider: "fcm",
                max_bytes: MAX_FCM_PAYLOAD_BYTES
            })
        ));
    }

    #[test]
    fn template_substitution_is_sandboxed_and_output_bounded() {
        let mut payload = payload();
        payload.title = Some("Hello {{ data.user.name }}".to_owned());
        payload.template_data = json!({"user": {"name": "Ada"}});

        let rendered = render_provider_payload(PushProviderKind::Fcm, &payload, &[]).unwrap();
        assert_eq!(
            rendered.payload["message"]["notification"]["title"],
            "Hello Ada"
        );

        payload.title = Some("{{ data.user }}".to_owned());
        payload.template_data = json!({"user": {"name": "Ada"}});
        assert_eq!(
            render_provider_payload(PushProviderKind::Fcm, &payload, &[]).unwrap_err(),
            PayloadTransformError::InvalidTemplate {
                reason: "placeholder value must be scalar"
            }
        );

        payload.title = Some(format!(
            "{{{{ data.name }}}}{}",
            "x".repeat(MAX_RENDERED_TEMPLATE_BYTES)
        ));
        payload.template_data = json!({"name": "Ada"});
        assert!(matches!(
            render_provider_payload(PushProviderKind::Fcm, &payload, &[]),
            Err(PayloadTransformError::InvalidTemplate {
                reason: "rendered output is too large"
            })
        ));
    }

    #[test]
    fn notification_fields_map_to_each_provider() {
        let mut input = payload();
        input.template_data =
            json!({"conversation_id": 42, "type": "message_received", "nested": {"a": 1}});
        input.subtitle = Some("From Ada".to_owned());
        input.image = Some("https://example.com/avatar.png".to_owned());
        input.badge = Some(3);
        input.thread_id = Some("conversation:42".to_owned());
        input.category = Some("MESSAGE".to_owned());
        input.channel_id = Some("messages".to_owned());
        input.url = Some("https://app.example.com/chat/42".to_owned());
        input.priority = Some(PushPriority::High);
        input.interruption_level = Some(crate::domain::PushInterruptionLevel::TimeSensitive);

        let fcm = render_provider_payload(PushProviderKind::Fcm, &input, &[])
            .unwrap()
            .payload;
        let message = &fcm["message"];
        assert_eq!(
            message["notification"]["image"],
            "https://example.com/avatar.png"
        );
        assert_eq!(message["android"]["priority"], "HIGH");
        assert_eq!(message["android"]["notification"]["tag"], "welcome");
        assert_eq!(message["android"]["notification"]["channel_id"], "messages");
        assert_eq!(
            message["android"]["notification"]["click_action"],
            "MESSAGE"
        );
        assert_eq!(message["android"]["notification"]["notification_count"], 3);
        assert!(message["android"]["notification"].get("icon").is_none());
        assert_eq!(message["data"]["conversation_id"], "42");
        assert_eq!(message["data"]["nested"], r#"{"a":1}"#);
        assert_eq!(message["data"]["url"], "https://app.example.com/chat/42");

        let apns = render_provider_payload(PushProviderKind::Apns, &input, &[])
            .unwrap()
            .payload;
        assert_eq!(apns["headers"]["apns-push-type"], "alert");
        assert_eq!(apns["headers"]["apns-priority"], "10");
        assert_eq!(apns["aps"]["alert"]["subtitle"], "From Ada");
        assert_eq!(apns["aps"]["badge"], 3);
        assert_eq!(apns["aps"]["thread-id"], "conversation:42");
        assert_eq!(apns["aps"]["category"], "MESSAGE");
        assert_eq!(apns["aps"]["mutable-content"], 1);
        assert_eq!(apns["aps"]["interruption-level"], "time-sensitive");
        assert_eq!(apns["image"], "https://example.com/avatar.png");
        assert_eq!(apns["url"], "https://app.example.com/chat/42");
        assert_eq!(apns["data"]["conversation_id"], 42);

        let web = render_provider_payload(PushProviderKind::WebPush, &input, &[])
            .unwrap()
            .payload;
        assert_eq!(web["web_push"], 8030);
        assert_eq!(web["headers"]["urgency"], "high");
        assert_eq!(
            web["notification"]["navigate"],
            "https://app.example.com/chat/42"
        );
        assert_eq!(web["notification"]["app_badge"], 3);
        assert_eq!(web["notification"]["tag"], "welcome");
        assert!(
            web["headers"].get("ttl").is_none(),
            "the dispatcher owns the default ttl"
        );

        let hms = render_provider_payload(PushProviderKind::Hms, &input, &[])
            .unwrap()
            .payload;
        assert!(hms["message"]["data"].is_str(), "HMS data is a JSON string");
        assert_eq!(hms["message"]["android"]["urgency"], "HIGH");
    }

    #[test]
    fn silent_updates_render_as_background_pushes() {
        let silent = PushPayload {
            template_data: json!({"type": "unread_sync"}),
            content_available: Some(true),
            ..Default::default()
        };
        let apns = render_provider_payload(PushProviderKind::Apns, &silent, &[])
            .unwrap()
            .payload;
        assert_eq!(apns["headers"]["apns-push-type"], "background");
        assert_eq!(apns["headers"]["apns-priority"], "5");
        assert_eq!(apns["aps"]["content-available"], 1);
        assert!(apns["aps"].get("alert").is_none());

        let fcm = render_provider_payload(PushProviderKind::Fcm, &silent, &[])
            .unwrap()
            .payload;
        assert!(fcm["message"].get("notification").is_none());
        assert!(fcm["message"]["android"].get("notification").is_none());

        let badge_only = PushPayload {
            badge: Some(0),
            ..silent
        };
        let apns = render_provider_payload(PushProviderKind::Apns, &badge_only, &[])
            .unwrap()
            .payload;
        assert_eq!(
            apns["headers"]["apns-push-type"], "alert",
            "a badge change is shown, so it is not a background push"
        );
        assert_eq!(apns["aps"]["badge"], 0);
    }

    #[test]
    fn templates_keep_request_notification_fields() {
        let template = NotificationTemplate {
            app_id: "app-1".to_owned(),
            template_id: "welcome".to_owned(),
            default_locale: "en".to_owned(),
            locales: BTreeMap::from([(
                "en".to_owned(),
                TemplateContent {
                    title: "Hello".to_owned(),
                    body: "Body".to_owned(),
                    icon: None,
                    sound: None,
                    collapse_key: None,
                },
            )]),
            provider_overrides: BTreeMap::new(),
        };
        let mut input = payload();
        input.badge = Some(7);
        input.channel_id = Some("messages".to_owned());
        let effective = resolve_template_payload(&template, &input, &[]).unwrap();
        assert_eq!(effective.payload.badge, Some(7));
        assert_eq!(effective.payload.channel_id.as_deref(), Some("messages"));
    }

    #[test]
    fn expanded_template_fields_are_checked_again() {
        let mut long_tag = payload();
        long_tag.tag = Some("{{ data.tag }}".to_owned());
        long_tag.template_data = json!({"tag": "t".repeat(crate::domain::MAX_PUSH_KEY_BYTES + 1)});
        assert!(matches!(
            render_provider_payload(PushProviderKind::Fcm, &long_tag, &[]),
            Err(PayloadTransformError::InvalidTemplate { .. })
        ));

        let mut spaced_url = payload();
        spaced_url.url = Some("https://example.com/{{ data.path }}".to_owned());
        spaced_url.template_data = json!({"path": "a b"});
        assert!(matches!(
            render_provider_payload(PushProviderKind::WebPush, &spaced_url, &[]),
            Err(PayloadTransformError::InvalidTemplate { .. })
        ));

        let mut valid = payload();
        valid.url = Some("https://example.com/chat/{{ data.id }}".to_owned());
        valid.template_data = json!({"id": 42});
        let web = render_provider_payload(PushProviderKind::WebPush, &valid, &[])
            .unwrap()
            .payload;
        assert_eq!(
            web["notification"]["navigate"],
            "https://example.com/chat/42"
        );
    }
}
