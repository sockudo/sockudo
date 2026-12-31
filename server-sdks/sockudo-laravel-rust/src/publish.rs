use std::collections::HashMap;

use sockudo_http::events::EventData;
use sockudo_http::{MessageExtras, TriggerParams};

use crate::{Error, Result};

/// Sockudo's limit on channels per publish.
const MAX_CHANNELS: usize = 100;

/// A Protocol V2 publish, built with [`crate::Sockudo::publish`].
///
/// ```no_run
/// # async fn example(sockudo: &sockudo_laravel::Sockudo) -> sockudo_laravel::Result<()> {
/// sockudo
///     .publish("order.shipped", serde_json::json!({ "id": 42 }))
///     .private("orders.42")
///     .tag("region", "eu")
///     .header("trace_id", "abc")
///     .idempotency_key("order.shipped:42:v1")
///     .send()
///     .await?;
/// # Ok(())
/// # }
/// ```
///
/// Sockudo strips tags and extras before delivering to Protocol V1 clients.
#[must_use = "a publish does nothing until `send` is awaited"]
pub struct Publish<'a> {
    client: &'a sockudo_http::Sockudo,
    event: String,
    data: serde_json::Value,
    channels: Vec<String>,
    socket_id: Option<String>,
    tags: HashMap<String, String>,
    idempotency_key: Option<String>,
    message_id: Option<String>,
    extras: MessageExtras,
}

impl<'a> Publish<'a> {
    pub(crate) fn new(
        client: &'a sockudo_http::Sockudo,
        event: String,
        data: serde_json::Value,
    ) -> Self {
        Self {
            client,
            event,
            data,
            channels: Vec::new(),
            socket_id: None,
            tags: HashMap::new(),
            idempotency_key: None,
            message_id: None,
            extras: MessageExtras::default(),
        }
    }

    /// Publishes on a public channel.
    pub fn channel(mut self, name: impl Into<String>) -> Self {
        self.channels.push(name.into());
        self
    }

    /// Publishes on `private-{name}`, matching Laravel Rust's `Channel::private`.
    pub fn private(self, name: impl AsRef<str>) -> Self {
        self.channel(format!("private-{}", name.as_ref()))
    }

    /// Publishes on `presence-{name}`, matching Laravel Rust's `Channel::presence`.
    pub fn presence(self, name: impl AsRef<str>) -> Self {
        self.channel(format!("presence-{}", name.as_ref()))
    }

    /// Excludes the connection with this socket ID, usually the `X-Socket-ID` request header.
    pub fn except_socket(mut self, socket_id: impl Into<String>) -> Self {
        self.socket_id = Some(socket_id.into());
        self
    }

    /// Adds a tag for subscriber tag filters.
    pub fn tag(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.tags.insert(name.into(), value.into());
        self
    }

    /// Adds a V2 message header (`extras.headers`).
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.extras
            .headers
            .get_or_insert_with(HashMap::new)
            .insert(name.into(), sonic_rs::Value::from(value.into().as_str()));
        self
    }

    /// Delivers to connected subscribers only, skipping history, recovery, and rewind.
    pub fn ephemeral(mut self) -> Self {
        self.extras.ephemeral = Some(true);
        self
    }

    /// Controls whether the publishing connection receives its own message.
    pub fn echo(mut self, echo: bool) -> Self {
        self.extras.echo = Some(echo);
        self
    }

    /// Deduplicates retries of this logical operation.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Sets a stable message identity for per-channel publish deduplication.
    pub fn message_id(mut self, message_id: impl Into<String>) -> Self {
        self.message_id = Some(message_id.into());
        self
    }

    /// The channels this publish targets.
    pub fn channels(&self) -> &[String] {
        &self.channels
    }

    /// The trigger parameters this publish sends.
    pub fn params(&self) -> TriggerParams {
        let mut params = TriggerParams::builder();

        if let Some(socket_id) = &self.socket_id {
            params = params.socket_id(socket_id.clone());
        }
        if !self.tags.is_empty() {
            params = params.tags(self.tags.clone());
        }
        if let Some(key) = &self.idempotency_key {
            params = params.idempotency_key(key.clone());
        }
        if let Some(message_id) = &self.message_id {
            params = params.message_id(message_id.clone());
        }
        if self.extras.headers.is_some()
            || self.extras.ephemeral.is_some()
            || self.extras.echo.is_some()
        {
            params = params.extras(self.extras.clone());
        }

        params.build()
    }

    /// Sends the publish.
    pub async fn send(self) -> Result<()> {
        if self.channels.is_empty() {
            return Err(Error::Publish("choose at least one channel".into()));
        }
        if self.channels.len() > MAX_CHANNELS {
            return Err(Error::Publish(format!(
                "at most {MAX_CHANNELS} channels per publish"
            )));
        }
        if !self.data.is_object() {
            return Err(Error::Publish("the payload must be a JSON object".into()));
        }

        let params = self.params();
        let data = EventData::String(self.data.to_string());
        let response = self
            .client
            .trigger_on_channels(&self.channels, &self.event, data, Some(params))
            .await?;

        if !response.status().is_success() {
            return Err(Error::Publish(format!(
                "Sockudo responded with {}",
                response.status()
            )));
        }

        Ok(())
    }
}
