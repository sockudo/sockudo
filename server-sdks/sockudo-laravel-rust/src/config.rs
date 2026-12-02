use laravel::config::Env;

use crate::{Error, Result};

/// The `sockudo` configuration section, read from `SOCKUDO_*` variables.
///
/// | Variable | Default |
/// | --- | --- |
/// | `SOCKUDO_APP_ID`, `SOCKUDO_APP_KEY`, `SOCKUDO_APP_SECRET` | none, required |
/// | `SOCKUDO_HOST` | `127.0.0.1` |
/// | `SOCKUDO_PORT` | `6001` (`443` when the scheme is `https`) |
/// | `SOCKUDO_SCHEME` | `http` |
/// | `SOCKUDO_TIMEOUT` | `10` seconds |
/// | `SOCKUDO_TOKEN_TTL` | `3600` seconds |
///
/// Change it in `src/app.rs` with `config.section_mut::<SockudoConfig>()`.
#[derive(Clone, PartialEq, Eq)]
pub struct SockudoConfig {
    /// The Sockudo app ID.
    pub app_id: String,
    /// The app key that clients connect with.
    pub key: String,
    /// The app secret that signs API requests, channel authorization, and tokens.
    pub secret: String,
    /// The host of Sockudo's HTTP API.
    pub host: String,
    /// The port of Sockudo's HTTP API.
    pub port: u16,
    /// `http` or `https`.
    pub scheme: String,
    /// How long each API request may take, in seconds.
    pub timeout_seconds: u64,
    /// The lifetime of issued capability tokens, in seconds (at most 86400).
    pub token_ttl_seconds: u64,
}

impl std::fmt::Debug for SockudoConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SockudoConfig")
            .field("app_id", &self.app_id)
            .field("key", &"[redacted]")
            .field("secret", &"[redacted]")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("scheme", &self.scheme)
            .field("timeout_seconds", &self.timeout_seconds)
            .field("token_ttl_seconds", &self.token_ttl_seconds)
            .finish()
    }
}

impl Default for SockudoConfig {
    fn default() -> Self {
        Self {
            app_id: String::new(),
            key: String::new(),
            secret: String::new(),
            host: "127.0.0.1".into(),
            port: 6001,
            scheme: "http".into(),
            timeout_seconds: 10,
            token_ttl_seconds: 3600,
        }
    }
}

impl SockudoConfig {
    /// Reads the section from the `SOCKUDO_*` variables.
    pub fn from_env(env: &Env) -> Self {
        let defaults = Self::default();
        let scheme = env
            .get::<String>("SOCKUDO_SCHEME")
            .unwrap_or(defaults.scheme);
        let default_port = if scheme == "https" {
            443
        } else {
            defaults.port
        };

        Self {
            app_id: env.get("SOCKUDO_APP_ID").unwrap_or_default(),
            key: env.get("SOCKUDO_APP_KEY").unwrap_or_default(),
            secret: env.get("SOCKUDO_APP_SECRET").unwrap_or_default(),
            host: env.get("SOCKUDO_HOST").unwrap_or(defaults.host),
            port: env.get("SOCKUDO_PORT").unwrap_or(default_port),
            scheme,
            timeout_seconds: env
                .get("SOCKUDO_TIMEOUT")
                .unwrap_or(defaults.timeout_seconds),
            token_ttl_seconds: env
                .get("SOCKUDO_TOKEN_TTL")
                .unwrap_or(defaults.token_ttl_seconds),
        }
    }

    /// Whether the app ID, key, and secret are set.
    pub fn has_credentials(&self) -> bool {
        !self.app_id.is_empty() && !self.key.is_empty() && !self.secret.is_empty()
    }

    /// The HTTP origin of Sockudo's API, such as `http://127.0.0.1:6001`.
    pub fn endpoint(&self) -> String {
        let host = if self.host.parse::<std::net::Ipv6Addr>().is_ok() {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };

        format!("{}://{}:{}", self.scheme, host, self.port)
    }

    /// Checks the section before the service is built.
    pub fn validate(&self) -> Result<()> {
        if !self.has_credentials() {
            return Err(Error::Config(
                "SOCKUDO_APP_ID, SOCKUDO_APP_KEY, and SOCKUDO_APP_SECRET are required".into(),
            ));
        }

        if self.scheme != "http" && self.scheme != "https" {
            return Err(Error::Config("SOCKUDO_SCHEME must be http or https".into()));
        }

        if self.timeout_seconds == 0 {
            return Err(Error::Config(
                "SOCKUDO_TIMEOUT must be at least one second".into(),
            ));
        }

        if self.token_ttl_seconds == 0 || self.token_ttl_seconds > crate::token::MAX_TTL_SECONDS {
            return Err(Error::Config(
                "SOCKUDO_TOKEN_TTL must be between 1 and 86400".into(),
            ));
        }

        Ok(())
    }
}
