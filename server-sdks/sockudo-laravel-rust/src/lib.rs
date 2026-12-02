//! Sockudo for [Laravel Rust](https://github.com/laravel/rust-framework).
//!
//! Register [`SockudoServiceProvider`] and the application gets:
//!
//! - A `sockudo` broadcast connection. Set `BROADCAST_CONNECTION=sockudo` and every
//!   `#[event(broadcast(..))]` event, `broadcast::private(..).send(..)`, and channel
//!   authorization route publishes to Sockudo. The connection uses Laravel Rust's
//!   Pusher-compatible transport, so Laravel Echo authorization keeps working.
//! - A [`Sockudo`] service for Protocol V2 publishes with tags, headers, ephemeral
//!   delivery, and idempotency keys, and for the full Sockudo HTTP API: history,
//!   versioned messages, annotations, presence history, and push.
//! - [`Sockudo::capability_token`], which signs Protocol V2 capability tokens for
//!   `@sockudo/client`'s `authUrl`.
//!
//! ```no_run
//! use laravel::Application;
//!
//! # fn configure() {
//! Application::configure().with_providers(|providers| {
//!     providers.add(sockudo_laravel::SockudoServiceProvider);
//! });
//! # }
//! ```

mod config;
mod provider;
mod publish;
mod token;

pub use config::SockudoConfig;
pub use provider::SockudoServiceProvider;
pub use publish::Publish;
pub use sockudo_http;
pub use token::{CapabilityToken, IssuedToken};

use std::collections::BTreeMap;
use std::time::Duration;

/// Errors from the Sockudo integration.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The `SOCKUDO_*` configuration is incomplete or invalid.
    #[error("invalid Sockudo configuration: {0}")]
    Config(String),
    /// A capability token request breaks Sockudo's token rules.
    #[error("invalid capability token: {0}")]
    Token(String),
    /// A publish request is invalid.
    #[error("invalid Sockudo publish: {0}")]
    Publish(String),
    /// The Sockudo HTTP API failed or rejected the request.
    #[error("Sockudo request failed: {0}")]
    Http(#[from] sockudo_http::SockudoError),
}

/// A `Result` whose error is [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// The Sockudo service: a signed HTTP API client plus capability-token issuing.
///
/// Inject it with `Inject<sockudo_laravel::Sockudo>`.
#[derive(Clone)]
pub struct Sockudo {
    client: sockudo_http::Sockudo,
    config: SockudoConfig,
}

impl std::fmt::Debug for Sockudo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sockudo")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl Sockudo {
    /// Builds the service from a configuration section.
    pub fn new(config: SockudoConfig) -> Result<Self> {
        config.validate()?;

        let client_config = sockudo_http::Config::builder()
            .app_id(&config.app_id)
            .key(&config.key)
            .secret(&config.secret)
            .host(&config.host)
            .port(config.port)
            .use_tls(config.scheme == "https")
            .timeout(Duration::from_secs(config.timeout_seconds))
            .build()?;

        Ok(Self {
            client: sockudo_http::Sockudo::new(client_config)?,
            config,
        })
    }

    /// The underlying [`sockudo_http::Sockudo`] client, for channel history, versioned
    /// messages, annotations, presence history, push, and connection management.
    pub fn client(&self) -> &sockudo_http::Sockudo {
        &self.client
    }

    /// The configuration the service was built from.
    pub fn config(&self) -> &SockudoConfig {
        &self.config
    }

    /// Starts a Protocol V2 publish of `event` with a JSON `data` payload.
    pub fn publish(&self, event: impl Into<String>, data: serde_json::Value) -> Publish<'_> {
        Publish::new(&self.client, event.into(), data)
    }

    /// Signs a capability token that grants `capability` (channel pattern => operations) to
    /// `client_id`, valid for the configured `SOCKUDO_TOKEN_TTL`.
    pub fn capability_token(
        &self,
        capability: BTreeMap<String, Vec<String>>,
        client_id: Option<&str>,
    ) -> Result<IssuedToken> {
        CapabilityToken::new(&self.config.key, &self.config.secret)
            .capability(capability)
            .client_id(client_id)
            .ttl(Duration::from_secs(self.config.token_ttl_seconds))
            .issue()
    }
}
