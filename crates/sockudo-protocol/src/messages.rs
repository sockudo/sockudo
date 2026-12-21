use ahash::AHashMap;
use serde::de::Error as _;
use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::ser::{SerializeMap, SerializeSeq};
use serde::{Deserialize, Serialize};
use sonic_rs::prelude::*;
use sonic_rs::{Value, json};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use crate::protocol_version::ProtocolVersion;

pub const AI_EVENT_INPUT: &str = "ai-input";
pub const AI_EVENT_OUTPUT: &str = "ai-output";
pub const AI_EVENT_RUN_START: &str = "ai-run-start";
pub const AI_EVENT_RUN_SUSPEND: &str = "ai-run-suspend";
pub const AI_EVENT_RUN_RESUME: &str = "ai-run-resume";
pub const AI_EVENT_RUN_END: &str = "ai-run-end";
pub const AI_EVENT_CANCEL: &str = "ai-cancel";
pub const AI_EVENT_STEP_START: &str = "ai-step-start";
pub const AI_EVENT_STEP_END: &str = "ai-step-end";
pub const AI_EVENT_LEGACY_TURN_START: &str = "ai-turn-start";
pub const AI_EVENT_LEGACY_TURN_END: &str = "ai-turn-end";

pub const AI_EVENT_TURN_START: &str = AI_EVENT_LEGACY_TURN_START;
pub const AI_EVENT_TURN_END: &str = AI_EVENT_LEGACY_TURN_END;

pub const AI_HEADER_RUN_ID: &str = "run-id";
pub const AI_HEADER_RUN_CLIENT_ID: &str = "run-client-id";
pub const AI_HEADER_RUN_REASON: &str = "run-reason";
pub const AI_HEADER_INPUT_CLIENT_ID: &str = "input-client-id";
pub const AI_HEADER_INPUT_CODEC_MESSAGE_ID: &str = "input-codec-message-id";
pub const AI_HEADER_CODEC_MESSAGE_ID: &str = "codec-message-id";
pub const AI_HEADER_INVOCATION_ID: &str = "invocation-id";
pub const AI_HEADER_EVENT_ID: &str = "event-id";
pub const AI_HEADER_STEP_ID: &str = "step-id";
pub const AI_HEADER_STEP_START_SERIAL: &str = "step-start-serial";
/// JSON-stringified array of steer codec-message-ids the agent's loop had
/// drained when the stamping step attempt opened. Carried on a step attempt's
/// assistant outputs; omitted when empty. Clients accumulate the union per run
/// and resolve steer outcomes by membership at the run's terminal event.
///
/// NOTE: subject to `AI_TRANSPORT_VALUE_MAX_BYTES` like every transport value,
/// which bounds how many ids one stamp can carry. See the wire-protocol spec.
pub const AI_HEADER_STEER_CODEC_MESSAGE_IDS: &str = "steer-codec-message-ids";
pub const AI_HEADER_STEP_REASON: &str = "step-reason";
pub const AI_HEADER_STEP_CLIENT_ID: &str = "step-client-id";
pub const AI_HEADER_MSG_REGENERATE: &str = "msg-regenerate";
/// Run id of the suspended reply that a client tool-result fork replaces.
///
/// Unlike `fork-of` and `msg-regenerate`, which keep both branches navigable,
/// `supersedes` lets clients hide the dead suspended trunk from branch
/// selection after its tool result continues in a new run.
pub const AI_HEADER_SUPERSEDES: &str = "supersedes";
pub const AI_HEADER_LEGACY_TURN_ID: &str = "turn-id";
pub const AI_HEADER_LEGACY_TURN_CLIENT_ID: &str = "turn-client-id";
pub const AI_HEADER_LEGACY_TURN_REASON: &str = "turn-reason";
pub const AI_HEADER_LEGACY_TURN_CONTINUE: &str = "turn-continue";
/// Marks a client input as re-entering an existing run rather than opening a
/// new one. Distinct from the `ai-run-resume` event name, which covers the
/// lifecycle path: because the Sockudo client mints the run id for every send,
/// `run-id` is always present and cannot itself discriminate a continuation.
pub const AI_HEADER_RUN_CONTINUE: &str = "run-continue";

pub const AI_ERROR_INVALID_TRANSPORT_HEADER: u32 = 104000;
pub const AI_ERROR_HEADER_TOO_LARGE: u32 = 104001;
pub const AI_ERROR_CLIENT_ID_SPOOF: u32 = 104002;
pub const AI_ERROR_EVENT_NOT_PERMITTED: u32 = 104003;
pub const AI_ERROR_PAYLOAD_TOO_LARGE: u32 = 40009;
pub const AI_ERROR_MUTABLE_NOT_PERMITTED: u32 = 93002;

pub const AI_TRANSPORT_TIER_LIMIT: usize = 32;
pub const AI_TRANSPORT_KEY_MAX_BYTES: usize = 64;
pub const AI_TRANSPORT_VALUE_MAX_BYTES: usize = 256;
/// Ceiling for `steer-codec-message-ids`, which is a JSON array rather than a
/// scalar. 2 KiB holds roughly 48 UUID-shaped codec-message-ids — far beyond a
/// realistic number of steers drained in one step attempt, while staying an
/// order of magnitude below the codec tier's 8 KiB `provider-metadata` budget.
pub const AI_HEADER_STEER_CODEC_MESSAGE_IDS_MAX_BYTES: usize = 2 * 1024;
pub const AI_CODEC_PROVIDER_METADATA_MAX_BYTES: usize = 8 * 1024;
pub const AI_MESSAGE_ID_MAX_BYTES: usize = 64;

/// Operator-tunable ceilings for AI header validation.
///
/// Lives in this crate rather than `sockudo-core` so the protocol layer keeps no
/// dependency on configuration; `sockudo-core` converts its `[ai_transport]`
/// config into this struct and callers pass it down. `Copy` and allocation-free
/// because validation is on the per-message hot path.
///
/// Defaults intentionally reproduce the compiled-in ceilings exactly: a config
/// that *lowers* a limit starts rejecting traffic that previously passed, so the
/// default must never be more restrictive than the previous release.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AiHeaderLimits {
    /// Ceiling for a single transport value.
    pub transport_value_max_bytes: usize,
    /// Ceiling for `steer-codec-message-ids`, a JSON array rather than a scalar.
    pub steer_codec_message_ids_max_bytes: usize,
}

impl Default for AiHeaderLimits {
    fn default() -> Self {
        Self {
            transport_value_max_bytes: AI_TRANSPORT_VALUE_MAX_BYTES,
            steer_codec_message_ids_max_bytes: AI_HEADER_STEER_CODEC_MESSAGE_IDS_MAX_BYTES,
        }
    }
}

impl AiHeaderLimits {
    /// Ceiling that applies to one transport key.
    #[inline]
    pub fn value_limit_for(&self, key: &str) -> usize {
        if key == AI_HEADER_STEER_CODEC_MESSAGE_IDS {
            self.steer_codec_message_ids_max_bytes
        } else {
            self.transport_value_max_bytes
        }
    }
}

#[inline]
pub fn is_ai_event(event: &str) -> bool {
    matches!(
        event,
        AI_EVENT_INPUT
            | AI_EVENT_OUTPUT
            | AI_EVENT_RUN_START
            | AI_EVENT_RUN_SUSPEND
            | AI_EVENT_RUN_RESUME
            | AI_EVENT_RUN_END
            | AI_EVENT_CANCEL
            | AI_EVENT_STEP_START
            | AI_EVENT_STEP_END
            | AI_EVENT_LEGACY_TURN_START
            | AI_EVENT_LEGACY_TURN_END
    )
}

#[inline]
pub fn is_ai_client_publish_event(event: &str) -> bool {
    matches!(event, AI_EVENT_INPUT | AI_EVENT_CANCEL)
}

#[inline]
pub fn is_ai_agent_publish_event(event: &str) -> bool {
    matches!(
        event,
        AI_EVENT_OUTPUT
            | AI_EVENT_RUN_START
            | AI_EVENT_RUN_SUSPEND
            | AI_EVENT_RUN_RESUME
            | AI_EVENT_RUN_END
            | AI_EVENT_STEP_START
            | AI_EVENT_STEP_END
            | AI_EVENT_LEGACY_TURN_START
            | AI_EVENT_LEGACY_TURN_END
    )
}

/// Allowed value types for extras.headers.
/// Flat only — no Object or Array variant so nesting is structurally impossible.
/// A null header value. Ably admits `null` under `extras.headers` alongside
/// strings, numbers and booleans.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(untagged)]
pub enum ExtrasValue {
    String(String),
    Number(f64),
    Bool(bool),
    Null,
}

impl<'de> Deserialize<'de> for ExtrasValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_any(ExtrasValueVisitor)
    }
}

struct ExtrasValueVisitor;

impl<'de> Visitor<'de> for ExtrasValueVisitor {
    type Value = ExtrasValue;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a scalar JSON value (string, number, boolean, or null)")
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(ExtrasValue::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(ExtrasValue::String(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(ExtrasValue::Number(value as f64))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(ExtrasValue::Number(value as f64))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(ExtrasValue::Number(value))
    }

    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(ExtrasValue::Bool(value))
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(ExtrasValue::Null)
    }

    fn visit_none<E>(self) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(ExtrasValue::Null)
    }
}

/// Structured metadata envelope for V2-specific message features.
///
/// Present on the wire for V2 connections only. V1 connections receive messages
/// with extras stripped entirely. Pusher SDKs ignore unknown fields so the
/// field is safe to carry through internal pipelines even when the publisher
/// is V1.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MessageExtras {
    /// Flat metadata for server-side event name filtering.
    /// Must be a flat object — no nested objects, no arrays.
    pub headers: Option<HashMap<String, ExtrasValue>>,

    /// If true: skip connection recovery buffer and webhook forwarding.
    /// Deliver to currently connected V2 subscribers only.
    pub ephemeral: Option<bool>,

    /// Server-side deduplication key. If the same key arrives again within
    /// the app's idempotency TTL window, the message is silently dropped.
    pub idempotency_key: Option<String>,

    /// V2-only push payload. HTTP publish with `extras.push` creates an
    /// asynchronous channel push event for push subscribers and is stripped from
    /// V1/Pusher-compatible WebSocket deliveries with the rest of `extras`.
    pub push: Option<Value>,

    /// Per-message echo control. Overrides the connection-level echo setting
    /// when explicitly set.
    pub echo: Option<bool>,

    /// AI Transport metadata convention over the existing V2 extras envelope.
    pub ai: Option<AiExtras>,

    /// Supported compatibility extensions which are not native Sockudo
    /// semantics. Reserved native fields remain typed above and cannot be
    /// shadowed through this map.
    pub opaque: BTreeMap<String, serde_json::Value>,
}

impl Serialize for MessageExtras {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let len = usize::from(self.headers.is_some())
            + usize::from(self.ephemeral.is_some())
            + usize::from(self.idempotency_key.is_some())
            + usize::from(self.push.is_some())
            + usize::from(self.echo.is_some())
            + usize::from(self.ai.is_some())
            + self.opaque.len();
        let mut map = serializer.serialize_map(Some(len))?;
        if let Some(ref headers) = self.headers {
            map.serialize_entry("headers", headers)?;
        }
        if let Some(ephemeral) = self.ephemeral {
            map.serialize_entry("ephemeral", &ephemeral)?;
        }
        if let Some(ref idempotency_key) = self.idempotency_key {
            map.serialize_entry("idempotencyKey", idempotency_key)?;
        }
        if let Some(ref push) = self.push {
            map.serialize_entry("push", push)?;
        }
        if let Some(echo) = self.echo {
            map.serialize_entry("echo", &echo)?;
        }
        if let Some(ref ai) = self.ai {
            map.serialize_entry("ai", ai)?;
        }
        for (key, value) in &self.opaque {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

enum MessageExtrasKey {
    Headers,
    Ephemeral,
    IdempotencyKey,
    Push,
    Echo,
    Ai,
    Other(String),
}

impl<'de> Deserialize<'de> for MessageExtrasKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct KeyVisitor;

        impl<'de> Visitor<'de> for KeyVisitor {
            type Value = MessageExtrasKey;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a message extras field name")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(match value {
                    "headers" => MessageExtrasKey::Headers,
                    "ephemeral" => MessageExtrasKey::Ephemeral,
                    "idempotencyKey" => MessageExtrasKey::IdempotencyKey,
                    "push" => MessageExtrasKey::Push,
                    "echo" => MessageExtrasKey::Echo,
                    "ai" => MessageExtrasKey::Ai,
                    other => MessageExtrasKey::Other(other.to_owned()),
                })
            }
        }

        deserializer.deserialize_identifier(KeyVisitor)
    }
}

impl<'de> Deserialize<'de> for MessageExtras {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct MessageExtrasVisitor;

        impl<'de> Visitor<'de> for MessageExtrasVisitor {
            type Value = MessageExtras;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a MessageExtras object")
            }

            fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
            where
                M: MapAccess<'de>,
            {
                let mut extras = MessageExtras::default();
                let mut seen_headers = false;
                let mut seen_ephemeral = false;
                let mut seen_idempotency_key = false;
                let mut seen_push = false;
                let mut seen_echo = false;
                let mut seen_ai = false;

                while let Some(key) = map.next_key::<MessageExtrasKey>()? {
                    match key {
                        MessageExtrasKey::Headers => {
                            if seen_headers {
                                return Err(M::Error::duplicate_field("headers"));
                            }
                            seen_headers = true;
                            extras.headers = map.next_value()?;
                        }
                        MessageExtrasKey::Ephemeral => {
                            if seen_ephemeral {
                                return Err(M::Error::duplicate_field("ephemeral"));
                            }
                            seen_ephemeral = true;
                            extras.ephemeral = map.next_value()?;
                        }
                        MessageExtrasKey::IdempotencyKey => {
                            if seen_idempotency_key {
                                return Err(M::Error::duplicate_field("idempotencyKey"));
                            }
                            seen_idempotency_key = true;
                            extras.idempotency_key = map.next_value()?;
                        }
                        MessageExtrasKey::Push => {
                            if seen_push {
                                return Err(M::Error::duplicate_field("push"));
                            }
                            seen_push = true;
                            extras.push = map.next_value_seed(OptionSonicValueSeed)?;
                        }
                        MessageExtrasKey::Echo => {
                            if seen_echo {
                                return Err(M::Error::duplicate_field("echo"));
                            }
                            seen_echo = true;
                            extras.echo = map.next_value()?;
                        }
                        MessageExtrasKey::Ai => {
                            if seen_ai {
                                return Err(M::Error::duplicate_field("ai"));
                            }
                            seen_ai = true;
                            extras.ai = map.next_value()?;
                        }
                        MessageExtrasKey::Other(key) => {
                            extras.opaque.insert(key, map.next_value()?);
                        }
                    }
                }

                Ok(extras)
            }
        }

        deserializer.deserialize_map(MessageExtrasVisitor)
    }
}

/// The value of `extras.ai.codec`, which two conventions share.
///
/// Sockudo AI Transport writes a tier of codec headers as a string-to-string
/// map (`providerMetadata`, `finishReason`, ...). Ably AI Transport
/// (AITRFC-032) writes the id of the codec that encoded the message as a
/// string (`"vercel-ai-sdk-ui-message"`); an Ably decoder skips any message
/// whose id differs. The server accepts either shape and re-emits the shape
/// it received.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum AiCodec {
    /// Ably AI Transport: the id of the codec that encoded the message.
    Id(String),
    /// Sockudo AI Transport: the codec header tier.
    Headers(HashMap<String, String>),
}

/// A malformed value reports the key and the two accepted shapes, rather than
/// a variant-matching failure that names neither.
impl<'de> Deserialize<'de> for AiCodec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_any(AiCodecVisitor)
    }
}

struct AiCodecVisitor;

impl<'de> Visitor<'de> for AiCodecVisitor {
    type Value = AiCodec;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a codec id string or a string-to-string map")
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(AiCodec::Id(value.to_string()))
    }

    fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(AiCodec::Id(value))
    }

    fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
    where
        M: MapAccess<'de>,
    {
        let mut headers = HashMap::with_capacity(map.size_hint().unwrap_or(0));
        while let Some(key) = map.next_key::<String>()? {
            let value = map.next_value::<String>().map_err(|_| {
                serde::de::Error::custom(format!("extras.ai.codec header '{key}' must be a string"))
            })?;
            headers.insert(key, value);
        }
        Ok(AiCodec::Headers(headers))
    }
}

impl AiCodec {
    #[inline]
    pub fn id(&self) -> Option<&str> {
        match self {
            Self::Id(id) => Some(id),
            Self::Headers(_) => None,
        }
    }

    #[inline]
    pub fn headers(&self) -> Option<&HashMap<String, String>> {
        match self {
            Self::Headers(headers) => Some(headers),
            Self::Id(_) => None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct AiExtras {
    pub transport: Option<HashMap<String, String>>,
    pub codec: Option<AiCodec>,

    /// Opaque codec metadata, including Ably AI Transport's `type`, nested
    /// `fields`, `stream`, and `ends`. Native transport/codec headers remain
    /// typed and validated separately.
    pub opaque: BTreeMap<String, serde_json::Value>,
}

impl Serialize for AiExtras {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let len = usize::from(self.transport.is_some())
            + usize::from(self.codec.is_some())
            + self.opaque.len();
        let mut map = serializer.serialize_map(Some(len))?;
        if let Some(ref transport) = self.transport {
            map.serialize_entry("transport", transport)?;
        }
        if let Some(ref codec) = self.codec {
            map.serialize_entry("codec", codec)?;
        }
        for (key, value) in &self.opaque {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

enum AiExtrasKey {
    Transport,
    Codec,
    Other(String),
}

impl<'de> Deserialize<'de> for AiExtrasKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct KeyVisitor;

        impl<'de> Visitor<'de> for KeyVisitor {
            type Value = AiExtrasKey;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an AI extras field name")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(match value {
                    "transport" => AiExtrasKey::Transport,
                    "codec" => AiExtrasKey::Codec,
                    other => AiExtrasKey::Other(other.to_owned()),
                })
            }
        }

        deserializer.deserialize_identifier(KeyVisitor)
    }
}

impl<'de> Deserialize<'de> for AiExtras {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct AiExtrasVisitor;

        impl<'de> Visitor<'de> for AiExtrasVisitor {
            type Value = AiExtras;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an AiExtras object")
            }

            fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
            where
                M: MapAccess<'de>,
            {
                let mut extras = AiExtras::default();
                let mut seen_transport = false;
                let mut seen_codec = false;

                while let Some(key) = map.next_key::<AiExtrasKey>()? {
                    match key {
                        AiExtrasKey::Transport => {
                            if seen_transport {
                                return Err(M::Error::duplicate_field("transport"));
                            }
                            seen_transport = true;
                            extras.transport = map.next_value()?;
                        }
                        AiExtrasKey::Codec => {
                            if seen_codec {
                                return Err(M::Error::duplicate_field("codec"));
                            }
                            seen_codec = true;
                            extras.codec = map.next_value()?;
                        }
                        AiExtrasKey::Other(key) => {
                            extras.opaque.insert(key, map.next_value()?);
                        }
                    }
                }

                Ok(extras)
            }
        }

        deserializer.deserialize_map(AiExtrasVisitor)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AiPublishTrust {
    Client,
    TrustedApp,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AiHeaderValidationError {
    pub code: u32,
    pub name: &'static str,
    pub message: String,
}

impl AiHeaderValidationError {
    fn invalid_transport(message: impl Into<String>) -> Self {
        Self {
            code: AI_ERROR_INVALID_TRANSPORT_HEADER,
            name: "ai_invalid_transport_header",
            message: message.into(),
        }
    }

    fn too_large(message: impl Into<String>) -> Self {
        Self {
            code: AI_ERROR_HEADER_TOO_LARGE,
            name: "ai_header_too_large",
            message: message.into(),
        }
    }

    pub fn client_id_spoof(message: impl Into<String>) -> Self {
        Self {
            code: AI_ERROR_CLIENT_ID_SPOOF,
            name: "ai_client_id_spoof",
            message: message.into(),
        }
    }

    pub fn event_not_permitted(message: impl Into<String>) -> Self {
        Self {
            code: AI_ERROR_EVENT_NOT_PERMITTED,
            name: "ai_event_not_permitted",
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct AiTransportHeaders<'a> {
    inner: &'a HashMap<String, String>,
}

impl<'a> AiTransportHeaders<'a> {
    #[inline]
    pub fn new(inner: &'a HashMap<String, String>) -> Self {
        Self { inner }
    }

    #[inline]
    pub fn get(&self, key: &str) -> Option<&'a str> {
        self.inner.get(key).map(String::as_str)
    }

    #[inline]
    pub fn run_id(&self) -> Option<&'a str> {
        self.get(AI_HEADER_RUN_ID)
            .or_else(|| self.get(AI_HEADER_LEGACY_TURN_ID))
    }

    #[inline]
    pub fn turn_id(&self) -> Option<&'a str> {
        self.run_id()
    }

    #[inline]
    pub fn run_client_id(&self) -> Option<&'a str> {
        self.get(AI_HEADER_RUN_CLIENT_ID)
            .or_else(|| self.get(AI_HEADER_LEGACY_TURN_CLIENT_ID))
    }

    /// Returns the run owner for derived identity use.
    ///
    /// The native `run-client-id` header may be present as an empty wire
    /// sentinel when the triggering input has no identified publisher. That
    /// sentinel remains available through [`Self::run_client_id`] but must not
    /// become an identity in metrics, webhooks, or projections.
    #[inline]
    pub fn run_client_identity(&self) -> Option<&'a str> {
        self.run_client_id().filter(|value| !value.is_empty())
    }

    #[inline]
    pub fn turn_client_id(&self) -> Option<&'a str> {
        self.run_client_id()
    }

    #[inline]
    pub fn run_reason(&self) -> Option<&'a str> {
        self.get(AI_HEADER_RUN_REASON)
            .or_else(|| self.get(AI_HEADER_LEGACY_TURN_REASON))
    }

    #[inline]
    pub fn turn_reason(&self) -> Option<&'a str> {
        self.run_reason()
    }

    #[inline]
    pub fn codec_message_id(&self) -> Option<&'a str> {
        self.get(AI_HEADER_CODEC_MESSAGE_ID)
    }

    #[inline]
    pub fn input_codec_message_id(&self) -> Option<&'a str> {
        self.get(AI_HEADER_INPUT_CODEC_MESSAGE_ID)
    }

    #[inline]
    pub fn parent(&self) -> Option<&'a str> {
        self.get("parent")
    }

    #[inline]
    pub fn fork_of(&self) -> Option<&'a str> {
        self.get("fork-of")
    }

    #[inline]
    pub fn msg_regenerate(&self) -> Option<&'a str> {
        self.get(AI_HEADER_MSG_REGENERATE)
    }

    #[inline]
    pub fn supersedes(&self) -> Option<&'a str> {
        self.get(AI_HEADER_SUPERSEDES)
    }

    #[inline]
    pub fn stream(&self) -> Option<&'a str> {
        self.get("stream")
    }

    #[inline]
    pub fn stream_id(&self) -> Option<&'a str> {
        self.get("stream-id")
    }

    #[inline]
    pub fn status(&self) -> Option<&'a str> {
        self.get("status")
    }

    #[inline]
    pub fn discrete(&self) -> Option<&'a str> {
        self.get("discrete")
    }

    #[inline]
    pub fn invocation_id(&self) -> Option<&'a str> {
        self.get(AI_HEADER_INVOCATION_ID)
    }

    #[inline]
    pub fn event_id(&self) -> Option<&'a str> {
        self.get(AI_HEADER_EVENT_ID)
    }

    #[inline]
    pub fn input_client_id(&self) -> Option<&'a str> {
        self.get(AI_HEADER_INPUT_CLIENT_ID)
    }

    #[inline]
    pub fn step_id(&self) -> Option<&'a str> {
        self.get(AI_HEADER_STEP_ID)
    }

    #[inline]
    pub fn step_start_serial(&self) -> Option<&'a str> {
        self.get(AI_HEADER_STEP_START_SERIAL)
    }

    #[inline]
    pub fn step_reason(&self) -> Option<&'a str> {
        self.get(AI_HEADER_STEP_REASON)
    }

    #[inline]
    pub fn step_client_id(&self) -> Option<&'a str> {
        self.get(AI_HEADER_STEP_CLIENT_ID)
    }

    /// Returns the step participant for derived identity use.
    ///
    /// The native `step-client-id` header may be present as an empty wire
    /// sentinel when no participant identity is known. The sentinel remains
    /// available through [`Self::step_client_id`] but must not become an
    /// identity in projections or other derived data.
    #[inline]
    pub fn step_client_identity(&self) -> Option<&'a str> {
        self.step_client_id().filter(|value| !value.is_empty())
    }

    #[inline]
    pub fn role(&self) -> Option<&'a str> {
        self.get("role")
    }

    #[inline]
    pub fn turn_continue(&self) -> Option<&'a str> {
        self.get(AI_HEADER_LEGACY_TURN_CONTINUE)
    }

    #[inline]
    pub fn error_code(&self) -> Option<&'a str> {
        self.get("error-code")
    }

    #[inline]
    pub fn error_message(&self) -> Option<&'a str> {
        self.get("error-message")
    }

    /// Opaque model identifier set by the publishing worker/agent.
    /// Not interpreted by Sockudo beyond non-empty validation.
    #[inline]
    pub fn model(&self) -> Option<&'a str> {
        self.get("model")
    }

    #[inline]
    pub fn iter(&self) -> impl Iterator<Item = (&'a str, &'a str)> {
        self.inner
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }
}

impl MessageExtras {
    const RESERVED_EXTENSION_KEYS: [&'static str; 6] = [
        "headers",
        "ephemeral",
        "idempotencyKey",
        "push",
        "echo",
        "ai",
    ];

    /// Add an explicitly supported opaque extension such as Ably's `ref`.
    pub fn insert_opaque(
        &mut self,
        key: impl Into<String>,
        value: serde_json::Value,
    ) -> Result<(), String> {
        let key = key.into();
        if key != "ref" {
            return Err(format!("unsupported message extras extension '{key}'"));
        }
        if Self::RESERVED_EXTENSION_KEYS.contains(&key.as_str()) {
            return Err(format!("message extras extension '{key}' is reserved"));
        }
        self.opaque.insert(key, value);
        Ok(())
    }

    pub fn opaque_value(&self, key: &str) -> Option<&serde_json::Value> {
        self.opaque.get(key)
    }

    pub fn validate_opaque(&self) -> Result<(), String> {
        for key in self.opaque.keys() {
            if key != "ref" || Self::RESERVED_EXTENSION_KEYS.contains(&key.as_str()) {
                return Err(format!("unsupported message extras extension '{key}'"));
            }
        }
        Ok(())
    }

    /// Validate that headers (if present) contain only flat scalar values.
    /// This is structurally guaranteed by `ExtrasValue` having no Object/Array
    /// variants, but this method provides an explicit check with a clear error
    /// when validating raw JSON before deserialization.
    pub fn validate_headers_from_json(raw: &Value) -> Result<(), String> {
        if let Some(extras) = raw.get("extras")
            && let Some(headers) = extras.get("headers")
            && let Some(obj) = headers.as_object()
        {
            for (key, val) in obj.iter() {
                if val.is_object() || val.is_array() {
                    return Err(format!(
                        "extras.headers must be a flat object — nested objects and arrays are not allowed (key: '{key}')"
                    ));
                }
            }
        }
        Ok(())
    }

    #[inline]
    pub fn ai_transport_headers(&self) -> Option<AiTransportHeaders<'_>> {
        self.ai
            .as_ref()
            .and_then(|ai| ai.transport.as_ref())
            .map(AiTransportHeaders::new)
    }

    /// Returns the Sockudo codec header tier; `None` for an Ably codec id.
    #[inline]
    pub fn ai_codec_headers(&self) -> Option<&HashMap<String, String>> {
        self.ai
            .as_ref()
            .and_then(|ai| ai.codec.as_ref())
            .and_then(AiCodec::headers)
    }

    pub fn validate_ai_headers(&self) -> Result<(), AiHeaderValidationError> {
        self.validate_ai_headers_with(AiHeaderLimits::default())
    }

    /// Validates AI headers against operator-configured ceilings.
    pub fn validate_ai_headers_with(
        &self,
        limits: AiHeaderLimits,
    ) -> Result<(), AiHeaderValidationError> {
        let Some(ai) = self.ai.as_ref() else {
            return Ok(());
        };

        if ai
            .opaque
            .keys()
            .any(|key| matches!(key.as_str(), "transport" | "codec"))
        {
            return Err(AiHeaderValidationError::invalid_transport(
                "opaque AI metadata must not shadow transport or codec headers",
            ));
        }

        if let Some(transport) = ai.transport.as_ref() {
            validate_ai_tier("transport", transport, limits)?;
            for (key, value) in transport {
                validate_transport_key_domain(key, value)?;
            }
        }

        match ai.codec.as_ref() {
            Some(AiCodec::Headers(codec)) => validate_ai_codec_tier(codec)?,
            Some(AiCodec::Id(id)) => validate_ai_codec_id(id)?,
            None => {}
        }

        Ok(())
    }

    /// Validate AI headers once and return the typed transport view.
    pub fn validated_ai_transport_headers(
        &self,
    ) -> Result<Option<AiTransportHeaders<'_>>, AiHeaderValidationError> {
        self.validate_ai_headers()?;
        Ok(self.ai_transport_headers())
    }
}

/// Per-key transport value ceiling.
///
/// Most transport values are single opaque scalars and stay on the generic
/// [`AI_TRANSPORT_VALUE_MAX_BYTES`] budget. `steer-codec-message-ids` is a JSON
/// array whose length grows with the number of steers an agent drained in one
/// step attempt, so 256 bytes would cap it at roughly five ids and then fail
/// the whole assistant output publish. It gets its own ceiling, mirroring the
/// codec tier's existing per-key allowance for `provider-metadata`.
#[inline]
pub fn ai_transport_value_limit(key: &str) -> usize {
    AiHeaderLimits::default().value_limit_for(key)
}

fn validate_ai_tier(
    tier_name: &str,
    tier: &HashMap<String, String>,
    limits: AiHeaderLimits,
) -> Result<(), AiHeaderValidationError> {
    if tier.len() > AI_TRANSPORT_TIER_LIMIT {
        return Err(AiHeaderValidationError::too_large(format!(
            "extras.ai.{tier_name} exceeds {AI_TRANSPORT_TIER_LIMIT} keys"
        )));
    }

    for (key, value) in tier {
        if key.len() > AI_TRANSPORT_KEY_MAX_BYTES {
            return Err(AiHeaderValidationError::too_large(format!(
                "extras.ai.{tier_name} key exceeds {AI_TRANSPORT_KEY_MAX_BYTES} bytes"
            )));
        }
        if !is_ai_header_key(key) {
            return Err(AiHeaderValidationError::invalid_transport(format!(
                "extras.ai.{tier_name} key '{key}' must match [a-z0-9-]+"
            )));
        }
        let value_limit = limits.value_limit_for(key);
        if value.len() > value_limit {
            return Err(AiHeaderValidationError::too_large(format!(
                "extras.ai.{tier_name}.{key} exceeds {value_limit} bytes"
            )));
        }
    }

    Ok(())
}

#[inline]
fn is_ai_header_key(key: &str) -> bool {
    !key.is_empty()
        && key
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn validate_ai_codec_tier(codec: &HashMap<String, String>) -> Result<(), AiHeaderValidationError> {
    if codec.len() > AI_TRANSPORT_TIER_LIMIT {
        return Err(AiHeaderValidationError::too_large(format!(
            "extras.ai.codec exceeds {AI_TRANSPORT_TIER_LIMIT} keys"
        )));
    }

    for (key, value) in codec {
        if key.len() > AI_TRANSPORT_KEY_MAX_BYTES {
            return Err(AiHeaderValidationError::too_large(format!(
                "extras.ai.codec key exceeds {AI_TRANSPORT_KEY_MAX_BYTES} bytes"
            )));
        }
        if !is_ai_codec_key(key) {
            return Err(AiHeaderValidationError::invalid_transport(format!(
                "extras.ai.codec key '{key}' must match [A-Za-z0-9_-]+"
            )));
        }
        let value_max_bytes = ai_codec_value_max_bytes(key);
        if value.len() > value_max_bytes {
            return Err(AiHeaderValidationError::too_large(format!(
                "extras.ai.codec.{key} exceeds {value_max_bytes} bytes"
            )));
        }
    }

    Ok(())
}

/// An Ably AI Transport codec id is opaque: its charset and its empty value
/// belong to Ably, so only the length is bounded.
fn validate_ai_codec_id(id: &str) -> Result<(), AiHeaderValidationError> {
    if id.len() > AI_TRANSPORT_VALUE_MAX_BYTES {
        return Err(AiHeaderValidationError::too_large(format!(
            "extras.ai.codec exceeds {AI_TRANSPORT_VALUE_MAX_BYTES} bytes"
        )));
    }
    Ok(())
}

#[inline]
fn ai_codec_value_max_bytes(key: &str) -> usize {
    if key == "providerMetadata" {
        AI_CODEC_PROVIDER_METADATA_MAX_BYTES
    } else {
        AI_TRANSPORT_VALUE_MAX_BYTES
    }
}

#[inline]
fn is_ai_codec_key(key: &str) -> bool {
    !key.is_empty()
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

fn validate_transport_key_domain(key: &str, value: &str) -> Result<(), AiHeaderValidationError> {
    match key {
        AI_HEADER_RUN_ID
        | AI_HEADER_LEGACY_TURN_ID
        | AI_HEADER_LEGACY_TURN_CLIENT_ID
        | AI_HEADER_INPUT_CLIENT_ID
        | AI_HEADER_INPUT_CODEC_MESSAGE_ID
        | AI_HEADER_CODEC_MESSAGE_ID
        | "parent"
        | "fork-of"
        | "stream-id"
        | AI_HEADER_INVOCATION_ID
        | AI_HEADER_EVENT_ID
        | AI_HEADER_STEP_ID
        | AI_HEADER_STEP_START_SERIAL
        | AI_HEADER_STEER_CODEC_MESSAGE_IDS
        | AI_HEADER_MSG_REGENERATE
        | AI_HEADER_SUPERSEDES
        | "error-code"
        | "model" => {
            if value.is_empty() {
                return Err(AiHeaderValidationError::invalid_transport(format!(
                    "extras.ai.transport.{key} must not be empty"
                )));
            }
        }
        AI_HEADER_RUN_CLIENT_ID | AI_HEADER_STEP_CLIENT_ID => {}
        AI_HEADER_RUN_REASON => {
            if !matches!(value, "complete" | "cancelled" | "error") {
                return Err(AiHeaderValidationError::invalid_transport(
                    "extras.ai.transport.run-reason has invalid value",
                ));
            }
        }
        AI_HEADER_LEGACY_TURN_REASON => {
            if !matches!(value, "complete" | "cancelled" | "error" | "suspended") {
                return Err(AiHeaderValidationError::invalid_transport(
                    "extras.ai.transport.turn-reason has invalid value",
                ));
            }
        }
        AI_HEADER_STEP_REASON => {
            if !matches!(value, "complete" | "failed" | "cancelled") {
                return Err(AiHeaderValidationError::invalid_transport(
                    "extras.ai.transport.step-reason has invalid value",
                ));
            }
        }
        "stream" | "discrete" | AI_HEADER_LEGACY_TURN_CONTINUE | AI_HEADER_RUN_CONTINUE => {
            if !matches!(value, "true" | "false") {
                return Err(AiHeaderValidationError::invalid_transport(format!(
                    "extras.ai.transport.{key} must be true or false"
                )));
            }
        }
        "status" => {
            if !matches!(value, "streaming" | "complete" | "cancelled") {
                return Err(AiHeaderValidationError::invalid_transport(
                    "extras.ai.transport.status has invalid value",
                ));
            }
        }
        "role" => {
            if !matches!(value, "user" | "assistant" | "system" | "tool" | "agent") {
                return Err(AiHeaderValidationError::invalid_transport(
                    "extras.ai.transport.role has invalid value",
                ));
            }
        }
        "error-message" => {}
        _ => {
            return Err(AiHeaderValidationError::invalid_transport(format!(
                "unknown extras.ai.transport key '{key}'"
            )));
        }
    }

    Ok(())
}

/// Generate a unique message ID (UUIDv4) for client-side deduplication.
pub fn generate_message_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

pub const ANNOTATION_EVENT_NAME: &str = "sockudo_internal:annotation";
pub const MESSAGE_SUMMARY_EVENT_NAME: &str = "sockudo_internal:message";
pub const ANNOTATION_SUBSCRIBE_MODE: &str = "ANNOTATION_SUBSCRIBE";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum AnnotationEventAction {
    #[serde(rename = "annotation.create")]
    Create,
    #[serde(rename = "annotation.delete")]
    Delete,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AnnotationEventData {
    pub action: AnnotationEventAction,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub serial: String,
    pub message_serial: String,
    #[serde(rename = "type")]
    pub annotation_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encoding: Option<String>,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AnnotationSummaryEnvelope {
    pub summary: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MessageSummaryData {
    pub action: String,
    pub serial: String,
    pub annotations: AnnotationSummaryEnvelope,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PresenceData {
    pub ids: Vec<String>,
    pub hash: AHashMap<String, Option<Value>>,
    pub count: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub enum MessageData {
    String(String),
    /// Opaque binary application data. JSON projects this as a byte array;
    /// binary wire formats retain their native byte representation.
    Binary(Vec<u8>),
    Structured {
        channel_data: Option<String>,
        channel: Option<String>,
        user_data: Option<String>,
        extra: AHashMap<String, Value>,
    },
    Json(Value),
}

/// Serializes a `sonic_rs::Value` with object keys in sorted order.
///
/// `sonic_rs` backs owned objects with a randomized `AHashMap`, so serializing
/// the same logical value twice can emit a different key order. Sorting here
/// keeps `MessageData` byte-stable across runs, delta base-message hashing, and
/// cross-node re-serialization — without enabling the crate-wide
/// `sonic-rs/sort_keys` feature, which would also reorder the Ably
/// compatibility path (`AblyProtocolMessage.data`) and break its byte-level
/// upstream contract.
struct DeterministicValue<'a>(&'a Value);

impl Serialize for DeterministicValue<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        if let Some(object) = self.0.as_object() {
            let mut entries: Vec<(&str, &Value)> = object.iter().collect();
            entries.sort_unstable_by_key(|(key, _)| *key);
            let mut map = serializer.serialize_map(Some(entries.len()))?;
            for (key, value) in entries {
                map.serialize_entry(key, &DeterministicValue(value))?;
            }
            map.end()
        } else if let Some(array) = self.0.as_array() {
            let mut seq = serializer.serialize_seq(Some(array.len()))?;
            for value in array {
                seq.serialize_element(&DeterministicValue(value))?;
            }
            seq.end()
        } else {
            self.0.serialize(serializer)
        }
    }
}

/// Serialize `value` to JSON text with deterministic (sorted) object key order.
///
/// The MessagePack and Protobuf projections carry JSON data as text, so they
/// would otherwise inherit `sonic_rs`'s randomized object order.
pub(crate) fn to_deterministic_json(value: &Value) -> Result<String, sonic_rs::Error> {
    sonic_rs::to_string(&DeterministicValue(value))
}

impl Serialize for MessageData {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            MessageData::String(s) => serializer.serialize_str(s),
            MessageData::Binary(bytes) => serde_bytes::serialize(bytes, serializer),
            MessageData::Structured {
                channel_data,
                channel,
                user_data,
                extra,
            } => {
                let len = usize::from(channel_data.is_some())
                    + usize::from(channel.is_some())
                    + usize::from(user_data.is_some())
                    + extra.len();
                let mut map = serializer.serialize_map(Some(len))?;
                if let Some(channel_data) = channel_data {
                    map.serialize_entry("channel_data", channel_data)?;
                }
                if let Some(channel) = channel {
                    map.serialize_entry("channel", channel)?;
                }
                if let Some(user_data) = user_data {
                    map.serialize_entry("user_data", user_data)?;
                }
                if extra.len() <= 1 {
                    for (key, value) in extra {
                        map.serialize_entry(key, value)?;
                    }
                } else {
                    let mut entries: Vec<(&String, &Value)> = extra.iter().collect();
                    entries.sort_unstable_by_key(|(a, _)| *a);
                    for (key, value) in entries {
                        map.serialize_entry(key, value)?;
                    }
                }
                map.end()
            }
            MessageData::Json(value) => DeterministicValue(value).serialize(serializer),
        }
    }
}

/// Zero-copy borrowed-or-owned key helper for JSON object visitors.
struct KeyStr<'de>(Cow<'de, str>);

impl<'de> Deserialize<'de> for KeyStr<'de> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct KeyStrVisitor;

        impl<'de> Visitor<'de> for KeyStrVisitor {
            type Value = KeyStr<'de>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object key string")
            }

            fn visit_borrowed_str<E>(self, value: &'de str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(KeyStr(Cow::Borrowed(value)))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(KeyStr(Cow::Owned(value.to_owned())))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(KeyStr(Cow::Owned(value)))
            }
        }

        deserializer.deserialize_str(KeyStrVisitor)
    }
}

/// Deserializes any Serde data model directly into `sonic_rs::Value` without
/// round-tripping through `serde_json::Value` or re-parsing JSON text.
struct SonicValueSeed;

impl<'de> DeserializeSeed<'de> for SonicValueSeed {
    type Value = Value;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_any(SonicValueVisitor)
    }
}

struct OptionSonicValueSeed;

impl<'de> DeserializeSeed<'de> for OptionSonicValueSeed {
    type Value = Option<Value>;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct OptionVisitor;

        impl<'de> Visitor<'de> for OptionVisitor {
            type Value = Option<Value>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an optional JSON value")
            }

            fn visit_none<E>(self) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(None)
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(None)
            }

            fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                SonicValueSeed.deserialize(deserializer).map(Some)
            }
        }

        deserializer.deserialize_option(OptionVisitor)
    }
}

struct SonicValueVisitor;

impl<'de> Visitor<'de> for SonicValueVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("any valid JSON value")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(Value::from(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(Value::from(value))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(Value::from(value))
    }

    fn visit_i128<E>(self, value: i128) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        i64::try_from(value)
            .map(Value::from)
            .map_err(|_| E::custom("JSON integer out of i64 range"))
    }

    fn visit_u128<E>(self, value: u128) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        u64::try_from(value)
            .map(Value::from)
            .map_err(|_| E::custom("JSON integer out of u64 range"))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        // Float wire bytes intentionally differ from older builds: removing the
        // old `min(bits)` canonicalization preserves `-0.0`, and enabling
        // `serde_json/float_roundtrip` fixes IEEE-754 ties-to-even rounding at
        // 2^53 (e.g. `9007199254740993.0` -> `9007199254740992.0`).
        sonic_rs::Number::from_f64(value)
            .map(Value::from)
            .ok_or_else(|| E::custom("MessageData contains a non-finite JSON number"))
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(Value::from(value))
    }

    fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(Value::from(value.as_str()))
    }

    fn visit_none<E>(self) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(Value::new_null())
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(Value::new_null())
    }

    fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_any(self)
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut array = sonic_rs::Array::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(elem) = seq.next_element_seed(SonicValueSeed)? {
            array.push(elem);
        }
        Ok(array.into_value())
    }

    fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
    where
        M: MapAccess<'de>,
    {
        // `sonic-rs` is built with `sort_keys`, backing `Object` with a
        // `BTreeMap` so serialized JSON object key order is sorted and
        // deterministic across runs, delta base hashing, and cross-node fanout.
        let mut object = sonic_rs::Object::with_capacity(map.size_hint().unwrap_or(0));
        while let Some(KeyStr(key)) = map.next_key::<KeyStr<'de>>()? {
            let value = map.next_value_seed(SonicValueSeed)?;
            // `IndexMut` performs a single `BTreeMap::entry` insertion, avoiding
            // `Object::insert`'s double lookup and temporary `Box<FastStr>` copy.
            object[key.as_ref()] = value;
        }
        Ok(object.into_value())
    }
}

impl<'de> Deserialize<'de> for MessageData {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct MessageDataVisitor;

        impl<'de> Visitor<'de> for MessageDataVisitor {
            type Value = MessageData;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a string, binary payload, or JSON value")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(MessageData::String(value.to_owned()))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(MessageData::String(value))
            }

            fn visit_bytes<E>(self, value: &[u8]) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(MessageData::Binary(value.to_vec()))
            }

            fn visit_byte_buf<E>(self, value: Vec<u8>) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(MessageData::Binary(value))
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                SonicValueVisitor.visit_bool(value).map(MessageData::Json)
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                SonicValueVisitor.visit_i64(value).map(MessageData::Json)
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                SonicValueVisitor.visit_u64(value).map(MessageData::Json)
            }

            fn visit_i128<E>(self, value: i128) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                SonicValueVisitor.visit_i128(value).map(MessageData::Json)
            }

            fn visit_u128<E>(self, value: u128) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                SonicValueVisitor.visit_u128(value).map(MessageData::Json)
            }

            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                SonicValueVisitor.visit_f64(value).map(MessageData::Json)
            }

            fn visit_none<E>(self) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(MessageData::Json(Value::new_null()))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(MessageData::Json(Value::new_null()))
            }

            fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                deserializer.deserialize_any(self)
            }

            fn visit_seq<A>(self, seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                SonicValueVisitor.visit_seq(seq).map(MessageData::Json)
            }

            fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
            where
                M: MapAccess<'de>,
            {
                let mut object = sonic_rs::Object::with_capacity(map.size_hint().unwrap_or(0));
                let mut saw_structured_string_key = false;

                while let Some(KeyStr(key)) = map.next_key::<KeyStr<'de>>()? {
                    let value = map.next_value_seed(SonicValueSeed)?;
                    if matches!(key.as_ref(), "channel_data" | "channel" | "user_data")
                        && value.is_str()
                    {
                        saw_structured_string_key = true;
                    }
                    object[key.as_ref()] = value;
                }

                if !saw_structured_string_key {
                    return Ok(MessageData::Json(object.into_value()));
                }

                // Flatten workaround for sonic-rs issue #114:
                // manually split known structured keys and keep remaining keys in `extra`.
                let channel_data = object
                    .get(&"channel_data")
                    .and_then(|x| x.as_str())
                    .map(ToString::to_string);
                let channel = object
                    .get(&"channel")
                    .and_then(|x| x.as_str())
                    .map(ToString::to_string);
                let user_data = object
                    .get(&"user_data")
                    .and_then(|x| x.as_str())
                    .map(ToString::to_string);

                if channel_data.is_some() || channel.is_some() || user_data.is_some() {
                    let mut extra = AHashMap::with_capacity(object.len());
                    for (k, val) in object.iter_mut() {
                        if k != "channel_data" && k != "channel" && k != "user_data" {
                            extra.insert(k.to_string(), std::mem::take(val));
                        }
                    }
                    return Ok(MessageData::Structured {
                        channel_data,
                        channel,
                        user_data,
                        extra,
                    });
                }

                Ok(MessageData::Json(object.into_value()))
            }
        }

        deserializer.deserialize_any(MessageDataVisitor)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorData {
    pub code: Option<u32>,
    pub message: String,
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct PusherMessage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<MessageData>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    /// Tags for filtering - uses BTreeMap for deterministic serialization order
    /// which is required for delta compression to work correctly
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<BTreeMap<String, String>>,
    /// Delta compression sequence number for full messages
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sequence: Option<u64>,
    /// Delta compression conflation key for message grouping
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conflation_key: Option<String>,
    /// Unique message ID for client-side deduplication
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// Opaque per-channel continuity token for durable history and recovery.
    /// Changes only when the server can no longer prove continuity for the channel stream.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_id: Option<String>,
    /// Monotonically increasing serial for connection recovery.
    /// Assigned per-channel at broadcast time when connection recovery is enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub serial: Option<u64>,
    /// Idempotency key for cross-region deduplication.
    /// Threaded from the HTTP publish request through the broadcast pipeline
    /// so that receiving nodes can register it in their local cache.
    /// Never sent to WebSocket clients.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// V2 message extras envelope. Carries ephemeral flag, per-message echo
    /// control, header-based filtering metadata, and extras-level idempotency.
    /// Stripped from V1 deliveries; included in V2 wire format.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extras: Option<MessageExtras>,
    /// Delta sequence marker for full messages in V2 delta streams.
    #[serde(rename = "__delta_seq", skip_serializing_if = "Option::is_none")]
    pub delta_sequence: Option<u64>,
    /// Delta conflation key marker for full messages in V2 delta streams.
    #[serde(rename = "__conflation_key", skip_serializing_if = "Option::is_none")]
    pub delta_conflation_key: Option<String>,
}

impl std::fmt::Debug for PusherMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PusherMessage")
            .field("event", &self.event)
            .field("channel", &self.channel)
            .field("has_data", &self.data.is_some())
            .field("name", &self.name)
            .field("user_id", &self.user_id)
            .field("tags_count", &self.tags.as_ref().map(BTreeMap::len))
            .field("sequence", &self.sequence)
            .field("conflation_key", &self.conflation_key)
            .field("message_id", &self.message_id)
            .field("stream_id", &self.stream_id)
            .field("serial", &self.serial)
            .field("has_idempotency_key", &self.idempotency_key.is_some())
            .field("has_extras", &self.extras.is_some())
            .field("delta_sequence", &self.delta_sequence)
            .field("delta_conflation_key", &self.delta_conflation_key)
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PusherApiMessage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<ApiMessageData>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channels: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub socket_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub info: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<AHashMap<String, String>>,
    /// Per-publish delta compression control.
    /// - `Some(true)`: Force delta compression for this message (if client supports it)
    /// - `Some(false)`: Force full message (skip delta compression)
    /// - `None`: Use default behavior based on channel/global configuration
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta: Option<bool>,
    /// Idempotency key for deduplicating publish requests.
    /// If the same key is seen within the TTL window, the server returns the
    /// cached response without re-broadcasting.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Optional client-supplied idempotent create identity for V2/AI SDKs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// V2 extras envelope. Passed through to PusherMessage for V2 delivery.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extras: Option<MessageExtras>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchPusherApiMessage {
    pub batch: Vec<PusherApiMessage>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum ApiMessageData {
    String(String),
    Json(Value),
}

impl<'de> Deserialize<'de> for ApiMessageData {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct ApiMessageDataVisitor;

        impl<'de> Visitor<'de> for ApiMessageDataVisitor {
            type Value = ApiMessageData;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a string or JSON value")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(ApiMessageData::String(value.to_owned()))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(ApiMessageData::String(value))
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                SonicValueVisitor
                    .visit_bool(value)
                    .map(ApiMessageData::Json)
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                SonicValueVisitor.visit_i64(value).map(ApiMessageData::Json)
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                SonicValueVisitor.visit_u64(value).map(ApiMessageData::Json)
            }

            fn visit_i128<E>(self, value: i128) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                SonicValueVisitor
                    .visit_i128(value)
                    .map(ApiMessageData::Json)
            }

            fn visit_u128<E>(self, value: u128) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                SonicValueVisitor
                    .visit_u128(value)
                    .map(ApiMessageData::Json)
            }

            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                SonicValueVisitor.visit_f64(value).map(ApiMessageData::Json)
            }

            fn visit_none<E>(self) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(ApiMessageData::Json(Value::new_null()))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(ApiMessageData::Json(Value::new_null()))
            }

            fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                deserializer.deserialize_any(self)
            }

            fn visit_seq<A>(self, seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                SonicValueVisitor.visit_seq(seq).map(ApiMessageData::Json)
            }

            fn visit_map<M>(self, map: M) -> Result<Self::Value, M::Error>
            where
                M: MapAccess<'de>,
            {
                SonicValueVisitor.visit_map(map).map(ApiMessageData::Json)
            }
        }

        deserializer.deserialize_any(ApiMessageDataVisitor)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SentPusherMessage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<MessageData>,
}

// Helper implementations
impl MessageData {
    pub fn as_string(&self) -> Option<&str> {
        match self {
            MessageData::String(s) => Some(s),
            _ => None,
        }
    }

    pub fn into_string(self) -> Option<String> {
        match self {
            MessageData::String(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_value(&self) -> Option<&Value> {
        match self {
            MessageData::Structured { extra, .. } => extra.values().next(),
            _ => None,
        }
    }

    /// Extracts a `"channel"` field from structured, JSON object, or JSON-encoded string data.
    #[must_use]
    pub fn channel_name(&self) -> Option<Cow<'_, str>> {
        match self {
            MessageData::Structured { channel, .. } => channel.as_deref().map(Cow::Borrowed),
            MessageData::Json(data) => data
                .get("channel")
                .and_then(Value::as_str)
                .map(Cow::Borrowed),
            MessageData::String(s) => sonic_rs::from_str::<Value>(s).ok().and_then(|data| {
                data.get("channel")
                    .and_then(Value::as_str)
                    .map(|channel| Cow::Owned(channel.to_owned()))
            }),
            MessageData::Binary(_) => None,
        }
    }
}

impl From<String> for MessageData {
    fn from(s: String) -> Self {
        MessageData::String(s)
    }
}

impl From<Value> for MessageData {
    fn from(v: Value) -> Self {
        MessageData::Json(v)
    }
}

/// Metrics classification of a frame written to a WebSocket.
///
/// `Data` frames are application or presence deliveries and feed
/// `ws_messages_sent_total`. `Control` frames are protocol traffic (pong, acks,
/// errors, auth) and carry a bounded `frame_type` label for
/// `ws_control_frames_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameKind {
    Data,
    Control(&'static str),
}

impl PusherMessage {
    pub fn is_protocol_ping_or_pong(&self) -> bool {
        let Some(event) = self.event.as_deref() else {
            return false;
        };

        matches!(
            ProtocolVersion::parse_any_protocol_event(event),
            Some(("ping", _)) | Some(("pong", _))
        )
    }

    /// Classify this message for delivery metrics.
    ///
    /// Prefixes are normalised, so `pusher:`, `pusher_internal:`, `sockudo:` and
    /// `sockudo_internal:` forms of the same event classify identically. Every
    /// protocol-prefixed event is control traffic unless it carries an
    /// application or presence payload; unknown protocol events fall into
    /// `Control("other")` so new protocol frames cannot inflate deliveries.
    pub fn frame_kind(&self) -> FrameKind {
        use crate::protocol_version::*;

        let Some(event) = self.event.as_deref() else {
            return FrameKind::Data;
        };
        let Some((canonical, _)) = ProtocolVersion::parse_any_protocol_event(event) else {
            // User events and client-* events.
            return FrameKind::Data;
        };
        match canonical {
            // Protocol-prefixed events that are deliveries.
            CANONICAL_MEMBER_ADDED
            | CANONICAL_MEMBER_REMOVED
            | CANONICAL_PRESENCE_UPDATE
            | CANONICAL_DELTA => FrameKind::Data,
            // ANNOTATION_EVENT_NAME and MESSAGE_SUMMARY_EVENT_NAME.
            "annotation" | "message" | "object" => FrameKind::Data,
            // sockudo:message.{create,update,delete,append}.
            c if c.starts_with("message.") => FrameKind::Data,
            // Control frames.
            CANONICAL_PONG => FrameKind::Control("pong"),
            CANONICAL_ERROR | CANONICAL_SUBSCRIPTION_ERROR | CANONICAL_RESUME_FAILED => {
                FrameKind::Control("error")
            }
            CANONICAL_CONNECTION_ESTABLISHED => FrameKind::Control("connection_established"),
            CANONICAL_SUBSCRIPTION_SUCCEEDED | CANONICAL_RESUME_SUCCESS | "rewind_complete" => {
                FrameKind::Control("ack")
            }
            CANONICAL_SIGNIN_SUCCESS | CANONICAL_AUTH_SUCCESS | CANONICAL_TOKEN_EXPIRED => {
                FrameKind::Control("auth")
            }
            CANONICAL_CACHE_MISS => FrameKind::Control("cache_miss"),
            CANONICAL_DELTA_COMPRESSION_ENABLED | CANONICAL_DELTA_CACHE_SYNC => {
                FrameKind::Control("delta_negotiation")
            }
            CANONICAL_CHANNEL_HISTORY => FrameKind::Control("history"),
            _ => FrameKind::Control("other"),
        }
    }

    pub fn connection_established(socket_id: String, activity_timeout: u64) -> Self {
        Self {
            event: Some("pusher:connection_established".to_string()),
            data: Some(MessageData::from(
                json!({
                    "socket_id": socket_id,
                    "activity_timeout": activity_timeout  // Now configurable
                })
                .to_string(),
            )),
            channel: None,
            name: None,
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }
    pub fn subscription_succeeded(channel: String, presence_data: Option<PresenceData>) -> Self {
        let data_obj = if let Some(data) = presence_data {
            json!({
                "presence": {
                    "ids": data.ids,
                    "hash": data.hash,
                    "count": data.count
                }
            })
        } else {
            json!({})
        };

        Self {
            event: Some("pusher_internal:subscription_succeeded".to_string()),
            channel: Some(channel),
            data: Some(MessageData::String(data_obj.to_string())),
            name: None,
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }

    pub fn error(code: u32, message: String, channel: Option<String>) -> Self {
        Self {
            event: Some("pusher:error".to_string()),
            data: Some(MessageData::Json(json!({
                "code": code,
                "message": message
            }))),
            channel,
            name: None,
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }

    pub fn ping() -> Self {
        Self {
            event: Some("pusher:ping".to_string()),
            data: None,
            channel: None,
            name: None,
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }
    pub fn channel_event<S: Into<String>>(event: S, channel: S, data: Value) -> Self {
        Self::channel_event_data(event, channel, MessageData::String(data.to_string()))
    }

    /// Build a channel event retaining the supplied wire representation.
    pub fn channel_event_data<S: Into<String>>(event: S, channel: S, data: MessageData) -> Self {
        Self {
            event: Some(event.into()),
            channel: Some(channel.into()),
            data: Some(data),
            name: None,
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }

    pub fn member_added(channel: String, user_id: String, user_info: Option<Value>) -> Self {
        Self {
            event: Some("pusher_internal:member_added".to_string()),
            channel: Some(channel),
            // FIX: Use MessageData::String with JSON-encoded string instead of MessageData::Json
            data: Some(MessageData::String(
                json!({
                    "user_id": user_id,
                    "user_info": user_info.unwrap_or_else(|| json!({}))
                })
                .to_string(),
            )),
            name: None,
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }

    pub fn member_removed(channel: String, user_id: String) -> Self {
        Self {
            event: Some("pusher_internal:member_removed".to_string()),
            channel: Some(channel),
            // FIX: Also apply same fix to member_removed for consistency
            data: Some(MessageData::String(
                json!({
                    "user_id": user_id
                })
                .to_string(),
            )),
            name: None,
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }

    pub fn member_updated(channel: String, user_id: String, user_info: Value) -> Self {
        Self {
            event: Some("sockudo_internal:presence_update".to_string()),
            channel: Some(channel),
            data: Some(MessageData::String(
                json!({
                    "user_id": user_id,
                    "user_info": user_info
                })
                .to_string(),
            )),
            name: None,
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }

    // New helper method for pong response
    pub fn pong() -> Self {
        Self {
            event: Some("pusher:pong".to_string()),
            data: None,
            channel: None,
            name: None,
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }

    // Helper for creating channel info response
    pub fn channel_info(
        occupied: bool,
        subscription_count: Option<u64>,
        user_count: Option<u64>,
        cache_data: Option<(String, Duration)>,
    ) -> Value {
        let mut response = json!({
            "occupied": occupied
        });

        if let Some(count) = subscription_count {
            response["subscription_count"] = json!(count);
        }

        if let Some(count) = user_count {
            response["user_count"] = json!(count);
        }

        if let Some((data, ttl)) = cache_data {
            response["cache"] = json!({
                "data": data,
                "ttl": ttl.as_secs()
            });
        }

        response
    }

    // Helper for creating channels list response
    pub fn channels_list(channels_info: AHashMap<String, Value>) -> Value {
        json!({
            "channels": channels_info
        })
    }

    // Helper for creating user list response
    pub fn user_list(user_ids: Vec<String>) -> Value {
        let users = user_ids
            .into_iter()
            .map(|id| json!({ "id": id }))
            .collect::<Vec<_>>();

        json!({ "users": users })
    }

    // Helper for batch events response
    pub fn batch_response(batch_info: Vec<Value>) -> Value {
        json!({ "batch": batch_info })
    }

    // Helper for simple success response
    pub fn success_response() -> Value {
        json!({ "ok": true })
    }

    pub fn watchlist_online_event(user_ids: Vec<String>) -> Self {
        Self {
            event: Some("online".to_string()),
            channel: None, // Watchlist events don't use channels
            name: None,
            data: Some(MessageData::Json(json!({
                "user_ids": user_ids
            }))),
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }

    pub fn watchlist_offline_event(user_ids: Vec<String>) -> Self {
        Self {
            event: Some("offline".to_string()),
            channel: None,
            name: None,
            data: Some(MessageData::Json(json!({
                "user_ids": user_ids
            }))),
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }

    pub fn cache_miss_event(channel: String) -> Self {
        Self {
            event: Some("pusher:cache_miss".to_string()),
            channel: Some(channel),
            data: Some(MessageData::String("{}".to_string())),
            name: None,
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }

    pub fn signin_success(user_data: String) -> Self {
        Self {
            event: Some("pusher:signin_success".to_string()),
            data: Some(MessageData::Json(json!({
                "user_data": user_data
            }))),
            channel: None,
            name: None,
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }

    /// Create a delta-compressed message
    pub fn delta_message(
        channel: String,
        event: String,
        delta_base64: String,
        base_sequence: u32,
        target_sequence: u32,
        algorithm: &str,
    ) -> Self {
        Self {
            event: Some("pusher:delta".to_string()),
            channel: Some(channel.clone()),
            data: Some(MessageData::String(
                json!({
                    "channel": channel,
                    "event": event,
                    "delta": delta_base64,
                    "base_seq": base_sequence,
                    "target_seq": target_sequence,
                    "algorithm": algorithm,
                })
                .to_string(),
            )),
            name: None,
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }

    /// Rewrite the event name prefix to match the given protocol version.
    /// This is the single translation point between V1 (`pusher:`) and V2 (`sockudo:`) wire formats.
    pub fn rewrite_prefix(&mut self, version: ProtocolVersion) {
        if let Some(ref event) = self.event {
            self.event = Some(version.rewrite_event_prefix(event));
        }
    }

    /// Returns true if this message is ephemeral (skip recovery buffer and webhooks).
    pub fn is_ephemeral(&self) -> bool {
        self.extras
            .as_ref()
            .and_then(|e| e.ephemeral)
            .unwrap_or(false)
    }

    /// Returns the extras-level idempotency key, if set.
    pub fn extras_idempotency_key(&self) -> Option<&str> {
        self.extras
            .as_ref()
            .and_then(|e| e.idempotency_key.as_deref())
    }

    /// Resolve whether this message should be echoed back to the publishing socket.
    /// Message-level `extras.echo` takes precedence over the connection default.
    pub fn should_echo(&self, connection_default: bool) -> bool {
        self.extras
            .as_ref()
            .and_then(|e| e.echo)
            .unwrap_or(connection_default)
    }

    /// Returns the extras headers for server-side filtering, if present.
    pub fn filter_headers(&self) -> Option<&HashMap<String, ExtrasValue>> {
        self.extras.as_ref().and_then(|e| e.headers.as_ref())
    }

    /// Returns the AI Transport header view, if present.
    pub fn ai_transport_headers(&self) -> Option<AiTransportHeaders<'_>> {
        self.extras
            .as_ref()
            .and_then(MessageExtras::ai_transport_headers)
    }

    /// Returns the Sockudo codec header tier; `None` for an Ably codec id.
    pub fn ai_codec_headers(&self) -> Option<&HashMap<String, String>> {
        self.extras
            .as_ref()
            .and_then(MessageExtras::ai_codec_headers)
    }

    pub fn validate_ai_headers(&self) -> Result<(), AiHeaderValidationError> {
        self.validate_ai_headers_with(AiHeaderLimits::default())
    }

    /// Validates AI headers against operator-configured ceilings.
    pub fn validate_ai_headers_with(
        &self,
        limits: AiHeaderLimits,
    ) -> Result<(), AiHeaderValidationError> {
        if let Some(extras) = self.extras.as_ref() {
            extras.validate_ai_headers_with(limits)
        } else {
            Ok(())
        }
    }

    /// Validate AI headers once and return the typed transport view.
    pub fn validated_ai_transport_headers(
        &self,
    ) -> Result<Option<AiTransportHeaders<'_>>, AiHeaderValidationError> {
        self.validate_ai_headers()?;
        Ok(self.ai_transport_headers())
    }

    /// Returns true if the given protocol version should receive extras in delivered messages.
    pub fn should_include_extras(protocol: &ProtocolVersion) -> bool {
        matches!(protocol, ProtocolVersion::V2)
    }

    /// Add base sequence marker to a full message for delta tracking
    pub fn add_base_sequence(mut self, base_sequence: u32) -> Self {
        if let Some(MessageData::String(ref data_str)) = self.data
            && let Ok(mut data_obj) = sonic_rs::from_str::<Value>(data_str)
            && let Some(obj) = data_obj.as_object_mut()
        {
            obj.insert("__delta_base_seq", json!(base_sequence));
            self.data = Some(MessageData::String(data_obj.to_string()));
        }
        self
    }

    /// Create delta compression enabled confirmation
    pub fn delta_compression_enabled(default_algorithm: &str) -> Self {
        Self {
            event: Some("pusher:delta_compression_enabled".to_string()),
            data: Some(MessageData::Json(json!({
                "enabled": true,
                "default_algorithm": default_algorithm,
            }))),
            channel: None,
            name: None,
            user_id: None,
            sequence: None,
            conflation_key: None,
            tags: None,
            message_id: None,
            stream_id: None,
            serial: None,
            idempotency_key: None,
            extras: None,
            delta_sequence: None,
            delta_conflation_key: None,
        }
    }
}

// Add a helper extension trait for working with info parameters
pub trait InfoQueryParser {
    fn parse_info(&self) -> Vec<&str>;
    fn wants_user_count(&self) -> bool;
    fn wants_subscription_count(&self) -> bool;
    fn wants_cache(&self) -> bool;
}

fn parse_info_tokens(raw: Option<&str>) -> Vec<&str> {
    raw.map(|s| {
        s.split(',')
            .map(str::trim)
            .filter(|token| !token.is_empty())
            .collect::<Vec<_>>()
    })
    .unwrap_or_default()
}

impl<T: AsRef<str>> InfoQueryParser for Option<T> {
    fn parse_info(&self) -> Vec<&str> {
        parse_info_tokens(self.as_ref().map(AsRef::as_ref))
    }

    fn wants_user_count(&self) -> bool {
        self.parse_info().contains(&"user_count")
    }

    fn wants_subscription_count(&self) -> bool {
        self.parse_info().contains(&"subscription_count")
    }

    fn wants_cache(&self) -> bool {
        self.parse_info().contains(&"cache")
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AI_HEADER_RUN_ID, AiExtras, AnnotationEventAction, AnnotationEventData,
        AnnotationSummaryEnvelope, FrameKind, MessageData, MessageExtras, MessageSummaryData,
        PusherMessage,
    };
    use sonic_rs::JsonValueTrait;
    use std::collections::{BTreeMap, HashMap};

    fn message_with_event(event: Option<&str>) -> PusherMessage {
        let mut message: PusherMessage = sonic_rs::from_str("{}").unwrap();
        message.event = event.map(str::to_string);
        message
    }

    #[test]
    fn frame_kind_classifies_control_frames_in_every_prefix_form() {
        let control = [
            ("pong", false, "pong"),
            ("error", false, "error"),
            ("subscription_error", true, "error"),
            ("resume_failed", false, "error"),
            ("connection_established", false, "connection_established"),
            ("subscription_succeeded", true, "ack"),
            ("resume_success", false, "ack"),
            ("rewind_complete", false, "ack"),
            ("signin_success", false, "auth"),
            ("auth_success", false, "auth"),
            ("token_expired", false, "auth"),
            ("cache_miss", false, "cache_miss"),
            ("delta_compression_enabled", false, "delta_negotiation"),
            ("delta_cache_sync", false, "delta_negotiation"),
            ("channel_history", false, "history"),
            ("subscription_count", true, "other"),
            ("foo", false, "other"),
        ];
        for (canonical, internal, expected) in control {
            let prefixes: [&str; 2] = if internal {
                ["pusher_internal:", "sockudo_internal:"]
            } else {
                ["pusher:", "sockudo:"]
            };
            for prefix in prefixes {
                let event = format!("{prefix}{canonical}");
                assert_eq!(
                    message_with_event(Some(&event)).frame_kind(),
                    FrameKind::Control(expected),
                    "{event}"
                );
            }
        }
    }

    #[test]
    fn frame_kind_keeps_application_and_presence_payloads_as_data() {
        for event in [
            Some("pusher_internal:member_added"),
            Some("sockudo_internal:member_added"),
            Some("pusher_internal:member_removed"),
            Some("sockudo_internal:member_removed"),
            Some("pusher_internal:presence_update"),
            Some("sockudo:presence_update"),
            Some("pusher:delta"),
            Some("sockudo:delta"),
            Some("sockudo:message.create"),
            Some("sockudo:message.update"),
            Some("sockudo:message.delete"),
            Some("sockudo:message.append"),
            Some("sockudo_internal:annotation"),
            Some("sockudo_internal:message"),
            Some("sockudo:object"),
            Some("order-created"),
            Some("client-typing"),
            None,
        ] {
            assert_eq!(
                message_with_event(event).frame_kind(),
                FrameKind::Data,
                "{event:?}"
            );
        }
    }

    #[test]
    fn api_message_data_accepts_json_with_both_deserializers() {
        for input in [
            r#""plain string""#,
            r#""{\"still\":\"a string\"}""#,
            r#"{"nested":{"ok":true},"items":[1,"é",null]}"#,
            r#"[false,42,{"channel":"application data"}]"#,
            "true",
            "-42",
            "18446744073709551615",
            "1.25",
            "null",
        ] {
            let expected: serde_json::Value = serde_json::from_str(input).unwrap();
            let from_serde: super::ApiMessageData = serde_json::from_str(input).unwrap();
            let from_sonic: super::ApiMessageData = sonic_rs::from_str(input).unwrap();
            for actual in [from_serde, from_sonic] {
                assert_eq!(
                    matches!(actual, super::ApiMessageData::String(_)),
                    expected.is_string()
                );
                assert_eq!(serde_json::to_value(actual).unwrap(), expected);
            }
        }
    }

    #[test]
    fn api_publish_and_batch_accept_object_data() {
        let input = r#"{"name":"ai-run-start","channel":"private-ai-test","data":{"ok":true}}"#;
        let message: super::PusherApiMessage = serde_json::from_str(input).unwrap();
        assert!(matches!(message.data, Some(super::ApiMessageData::Json(_))));
        let batch: super::BatchPusherApiMessage =
            serde_json::from_str(&format!(r#"{{"batch":[{input}]}}"#)).unwrap();
        assert!(matches!(
            batch.batch[0].data,
            Some(super::ApiMessageData::Json(_))
        ));
    }

    #[test]
    fn protocol_heartbeat_detection_matches_both_prefix_families() {
        let mut ping = PusherMessage::ping();
        assert!(ping.is_protocol_ping_or_pong());

        ping.rewrite_prefix(crate::protocol_version::ProtocolVersion::V2);
        assert!(ping.is_protocol_ping_or_pong());

        let mut pong = PusherMessage::pong();
        assert!(pong.is_protocol_ping_or_pong());

        pong.rewrite_prefix(crate::protocol_version::ProtocolVersion::V2);
        assert!(pong.is_protocol_ping_or_pong());
    }

    #[test]
    fn protocol_heartbeat_detection_ignores_regular_messages() {
        let message = PusherMessage::channel_event(
            "chat.message",
            "room",
            sonic_rs::json!({"text": "hello"}),
        );

        assert!(!message.is_protocol_ping_or_pong());
    }

    #[test]
    fn pusher_message_debug_redacts_payload_extras_and_idempotency() {
        let mut transport = HashMap::new();
        transport.insert(AI_HEADER_RUN_ID.to_string(), "secret-run".to_string());
        let message = PusherMessage {
            event: Some("ai-output".to_string()),
            channel: Some("ai:room".to_string()),
            data: Some(MessageData::String("streaming prompt secret".to_string())),
            name: None,
            user_id: Some("client-1".to_string()),
            tags: None,
            sequence: None,
            conflation_key: None,
            message_id: Some("msg-1".to_string()),
            stream_id: None,
            serial: None,
            idempotency_key: Some("idempotency-secret".to_string()),
            extras: Some(MessageExtras {
                ai: Some(AiExtras {
                    opaque: Default::default(),
                    transport: Some(transport),
                    codec: None,
                }),
                ..MessageExtras::default()
            }),
            delta_sequence: None,
            delta_conflation_key: None,
        };

        let rendered = format!("{message:?}");

        assert!(!rendered.contains("streaming prompt secret"));
        assert!(!rendered.contains("idempotency-secret"));
        assert!(!rendered.contains("secret-run"));
        assert!(rendered.contains("has_data: true"));
        assert!(rendered.contains("has_extras: true"));
        assert!(rendered.contains("has_idempotency_key: true"));
    }

    #[test]
    fn annotation_create_serializes_camel_case_contract() {
        let data = AnnotationEventData {
            action: AnnotationEventAction::Create,
            id: Some("ann-1".to_string()),
            serial: "ann:1".to_string(),
            message_serial: "msg:1".to_string(),
            annotation_type: "reactions:distinct.v1".to_string(),
            name: Some("thumbsup".to_string()),
            client_id: Some("user-123".to_string()),
            count: Some(1),
            data: Some(sonic_rs::json!({"raw": true})),
            encoding: None,
            timestamp: 1_700_000_000_000,
        };

        let value = sonic_rs::to_value(&data).unwrap();
        assert_eq!(value["action"].as_str(), Some("annotation.create"));
        assert_eq!(value["messageSerial"].as_str(), Some("msg:1"));
        assert_eq!(value["type"].as_str(), Some("reactions:distinct.v1"));
        assert_eq!(value["clientId"].as_str(), Some("user-123"));
    }

    #[test]
    fn message_summary_serializes_summary_envelope() {
        let mut summary = BTreeMap::new();
        summary.insert(
            "reactions:distinct.v1".to_string(),
            sonic_rs::json!({"thumbsup": {"total": 5, "clientIds": ["a"], "clipped": false}}),
        );
        let data = MessageSummaryData {
            action: "message.summary".to_string(),
            serial: "msg:1".to_string(),
            annotations: AnnotationSummaryEnvelope { summary },
        };

        let value = sonic_rs::to_value(&data).unwrap();
        assert_eq!(value["action"].as_str(), Some("message.summary"));
        assert_eq!(value["serial"].as_str(), Some("msg:1"));
        assert_eq!(
            value["annotations"]["summary"]["reactions:distinct.v1"]["thumbsup"]["total"].as_u64(),
            Some(5)
        );
    }

    #[test]
    fn info_query_parser_trims_and_matches_exactly() {
        use super::InfoQueryParser;

        let s = "user_count".to_string();
        assert!(Some(&s).wants_user_count());
        assert!(!Some(&s).wants_subscription_count());

        assert!(Some("user_count").wants_user_count());
        assert!(Some("subscription_count").wants_subscription_count());

        assert!(Some(" user_count ").wants_user_count());
        assert!(Some("cache, user_count").wants_user_count());

        assert!(!Some("subscription_counts").wants_subscription_count());
        assert!(!Some("user_count_extra").wants_user_count());

        assert!(!None::<&str>.wants_user_count());
        assert!(!None::<&str>.wants_subscription_count());
        assert!(!None::<&str>.wants_cache());

        assert!(Some("cache").wants_cache());
    }

    #[test]
    fn message_data_round_trip_is_stable_for_extreme_floats_and_all_wire_formats() {
        use crate::wire::{WireFormat, deserialize_message, serialize_message};

        let extreme_inputs = [
            "0.0",
            "-0.0",
            "0.1",
            "0.30000000000000004",
            "1e-308",
            "2.2250738585072014e-308",
            "5e-324",
            "1.7976931348623157e308",
            "-1.7976931348623157e308",
            "9007199254740993.0",
            "1.2345678901234567e-100",
            r#"{"a":5e-324,"b":[1.7976931348623157e308,-0.0,1e-308,42,-42,18446744073709551615]}"#,
            r#"{"channel":"private-room","nested":{"x":2.2250738585072014e-308,"y":5e-324}}"#,
        ];

        for raw in extreme_inputs {
            let from_serde: MessageData = serde_json::from_str(raw).unwrap();
            let from_sonic: MessageData = sonic_rs::from_str(raw).unwrap();
            for data in [from_serde, from_sonic] {
                let message = PusherMessage {
                    event: Some("float-test".to_string()),
                    channel: Some("public-room".to_string()),
                    data: Some(data),
                    name: None,
                    user_id: None,
                    tags: None,
                    sequence: None,
                    conflation_key: None,
                    message_id: None,
                    stream_id: None,
                    serial: None,
                    idempotency_key: None,
                    extras: None,
                    delta_sequence: None,
                    delta_conflation_key: None,
                };
                for format in [
                    WireFormat::Json,
                    WireFormat::MessagePack,
                    WireFormat::Protobuf,
                ] {
                    let encoded = serialize_message(&message, format).unwrap();
                    let decoded = deserialize_message(&encoded, format).unwrap();
                    let reencoded = serialize_message(&decoded, format).unwrap();
                    let redecode = deserialize_message(&reencoded, format).unwrap();
                    assert_eq!(redecode, decoded, "unstable for {raw} in {format:?}");
                }
            }
        }
    }

    #[test]
    fn message_data_structured_and_duplicate_key_semantics_match() {
        let structured: MessageData =
            sonic_rs::from_str(r#"{"channel":"presence-1","channel_data":"{}","extra":123}"#)
                .unwrap();
        assert!(matches!(
            structured,
            MessageData::Structured {
                channel: Some(ref ch),
                channel_data: Some(ref cd),
                user_data: None,
                ref extra,
            } if ch == "presence-1" && cd == "{}" && extra.get("extra").and_then(|v| v.as_i64()) == Some(123)
        ));

        // Duplicate key overwriting string with non-string falls back to Json.
        let overwritten: MessageData =
            sonic_rs::from_str(r#"{"channel":"room","channel":123}"#).unwrap();
        assert!(matches!(overwritten, MessageData::Json(_)));
    }

    #[test]
    fn message_extras_and_ai_extras_round_trip_with_both_deserializers() {
        let input = r#"{
            "headers": {"tier": "pro", "score": 1.5, "ok": true, "empty": null},
            "ephemeral": true,
            "idempotencyKey": "idem-1",
            "push": {"notification": {"title": "Hi"}},
            "echo": false,
            "ai": {
                "transport": {"run-id": "r1"},
                "codec": "vercel-ai-sdk-ui-message",
                "type": "text-delta",
                "fields": {"nested": [1, 2, 3]}
            },
            "ref": {"timeserial": "ts-1"}
        }"#;

        let from_sonic: MessageExtras = sonic_rs::from_str(input).unwrap();
        let from_serde: MessageExtras = serde_json::from_str(input).unwrap();
        assert_eq!(from_sonic, from_serde);
        assert_eq!(from_sonic.ephemeral, Some(true));
        assert_eq!(from_sonic.idempotency_key.as_deref(), Some("idem-1"));
        assert_eq!(from_sonic.echo, Some(false));
        assert_eq!(
            from_sonic
                .push
                .as_ref()
                .and_then(|v| v["notification"]["title"].as_str()),
            Some("Hi")
        );
        assert_eq!(
            from_sonic
                .opaque_value("ref")
                .and_then(|v| v["timeserial"].as_str()),
            Some("ts-1")
        );
        assert!(from_sonic.validate_opaque().is_ok());

        let reencoded = sonic_rs::to_string(&from_sonic).unwrap();
        let reparsed: MessageExtras = sonic_rs::from_str(&reencoded).unwrap();
        assert_eq!(reparsed, from_sonic);

        // Null push deserializes as None; nested header values are rejected.
        let null_push: MessageExtras = sonic_rs::from_str(r#"{"push": null}"#).unwrap();
        assert!(null_push.push.is_none());

        let nested_header = sonic_rs::from_str::<MessageExtras>(r#"{"headers":{"bad":{"a":1}}}"#);
        assert!(nested_header.is_err());

        // Duplicate known keys are rejected.
        let dup_field =
            sonic_rs::from_str::<MessageExtras>(r#"{"ephemeral": true, "ephemeral": false}"#);
        assert!(dup_field.is_err());
    }

    #[test]
    fn message_data_json_object_serialization_is_deterministic_and_sorted() {
        let input =
            r#"{"h":8,"b":2,"f":6,"c":3,"g":7,"a":1,"nested":{"z":1,"m":2,"a":3},"e":5,"d":4}"#;
        let expected =
            r#"{"a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"nested":{"a":3,"m":2,"z":1}}"#;

        let from_serde_1: MessageData = serde_json::from_str(input).unwrap();
        let from_serde_2: MessageData = serde_json::from_str(input).unwrap();
        let from_sonic_1: MessageData = sonic_rs::from_str(input).unwrap();
        let from_sonic_2: MessageData = sonic_rs::from_str(input).unwrap();

        let bytes_serde_1 = sonic_rs::to_string(&from_serde_1).unwrap();
        let bytes_serde_2 = sonic_rs::to_string(&from_serde_2).unwrap();
        let bytes_sonic_1 = sonic_rs::to_string(&from_sonic_1).unwrap();
        let bytes_sonic_2 = sonic_rs::to_string(&from_sonic_2).unwrap();

        assert_eq!(bytes_serde_1, expected);
        assert_eq!(bytes_serde_2, expected);
        assert_eq!(bytes_sonic_1, expected);
        assert_eq!(bytes_sonic_2, expected);
    }

    #[test]
    fn message_data_pins_intentional_float_wire_semantics() {
        // `-0.0` sign bit survives `serde_json` deserialization + serialization.
        let neg_zero: MessageData = serde_json::from_str("-0.0").unwrap();
        assert_eq!(sonic_rs::to_string(&neg_zero).unwrap(), "-0.0");
        assert_eq!(serde_json::to_string(&neg_zero).unwrap(), "-0.0");

        // `9007199254740993.0` (2^53 + 1) rounds IEEE-754 ties-to-even to
        // `9007199254740992.0` under both `serde_json` (`float_roundtrip`) and `sonic_rs`.
        let tie_serde: MessageData = serde_json::from_str("9007199254740993.0").unwrap();
        let tie_sonic: MessageData = sonic_rs::from_str("9007199254740993.0").unwrap();
        assert_eq!(
            sonic_rs::to_string(&tie_serde).unwrap(),
            "9007199254740992.0"
        );
        assert_eq!(
            sonic_rs::to_string(&tie_sonic).unwrap(),
            "9007199254740992.0"
        );
    }

    #[test]
    fn message_data_manual_serialize_matches_wire_contract() {
        assert_eq!(
            sonic_rs::to_string(&MessageData::String("hi".to_string())).unwrap(),
            r#""hi""#
        );
        assert_eq!(
            sonic_rs::to_string(&MessageData::Binary(vec![1, 2, 255])).unwrap(),
            "[1,2,255]"
        );

        let mut extra = ahash::AHashMap::new();
        extra.insert("z_key".to_string(), sonic_rs::json!(2));
        extra.insert("a_key".to_string(), sonic_rs::json!(1));
        let structured = MessageData::Structured {
            channel_data: Some("{}".to_string()),
            channel: Some("presence-1".to_string()),
            user_data: None,
            extra,
        };
        assert_eq!(
            sonic_rs::to_string(&structured).unwrap(),
            r#"{"channel_data":"{}","channel":"presence-1","a_key":1,"z_key":2}"#
        );
    }

    #[test]
    fn message_data_channel_name_extracts_from_structured_json_and_string() {
        let structured = MessageData::Structured {
            channel_data: None,
            channel: Some("private-room".to_string()),
            user_data: None,
            extra: ahash::AHashMap::new(),
        };
        assert_eq!(structured.channel_name().as_deref(), Some("private-room"));

        let json = MessageData::Json(sonic_rs::json!({ "channel": "presence-room" }));
        assert_eq!(json.channel_name().as_deref(), Some("presence-room"));

        let string_json = MessageData::String(r#"{"channel":"chat-room"}"#.to_string());
        assert_eq!(string_json.channel_name().as_deref(), Some("chat-room"));

        let non_json = MessageData::String("not-json".to_string());
        assert_eq!(non_json.channel_name(), None);

        let binary = MessageData::Binary(vec![1, 2, 3]);
        assert_eq!(binary.channel_name(), None);
    }
}
