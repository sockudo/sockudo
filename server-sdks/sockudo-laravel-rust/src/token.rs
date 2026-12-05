use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use serde::Serialize;
use sha2::Sha256;

use crate::{Error, Result};

pub(crate) const MAX_TTL_SECONDS: u64 = 86_400;
const MAX_PATTERNS: usize = 100;
const MAX_IDENTIFIER_BYTES: usize = 128;
const MAX_TOKEN_BYTES: usize = 8 * 1024;

/// A signed capability token and when it expires.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct IssuedToken {
    /// The JWT to return to the client as `{ "token": ... }`.
    pub token: String,
    /// Expiry, in seconds since the Unix epoch.
    #[serde(rename = "expiresAt")]
    pub expires_at: u64,
    /// The token's unique ID, usable for revocation.
    #[serde(skip)]
    pub jti: String,
}

/// Builds a Protocol V2 capability token: an HS256 JWT signed with the app secret that lists
/// which channels a connection may use and for which operations.
#[derive(Clone)]
pub struct CapabilityToken<'a> {
    key: &'a str,
    secret: &'a str,
    capability: BTreeMap<String, Vec<String>>,
    client_id: Option<String>,
    ttl: Duration,
    jti: Option<String>,
    now: Option<u64>,
}

#[derive(Serialize)]
struct Header<'a> {
    alg: &'static str,
    typ: &'static str,
    kid: &'a str,
}

#[derive(Serialize)]
struct Claims<'a> {
    #[serde(rename = "x-sockudo-capability")]
    capability: &'a BTreeMap<String, Vec<String>>,
    #[serde(rename = "x-sockudo-client-id")]
    client_id: &'a str,
    iat: u64,
    exp: u64,
    jti: &'a str,
}

impl<'a> CapabilityToken<'a> {
    /// Starts a token signed for the app with this key and secret.
    pub fn new(key: &'a str, secret: &'a str) -> Self {
        Self {
            key,
            secret,
            capability: BTreeMap::new(),
            client_id: None,
            ttl: Duration::from_secs(3600),
            jti: None,
            now: None,
        }
    }

    /// Grants operations (`subscribe`, `publish`, `history`, `presence`, ...) on a channel
    /// pattern: an exact name, a namespace prefix such as `orders:*`, or `*`.
    pub fn allow<I, S>(mut self, pattern: impl Into<String>, operations: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.capability
            .entry(pattern.into())
            .or_default()
            .extend(operations.into_iter().map(Into::into));
        self
    }

    /// Replaces the whole capability map.
    pub fn capability(mut self, capability: BTreeMap<String, Vec<String>>) -> Self {
        self.capability = capability;
        self
    }

    /// Sets the verified identity used for presence and user-limited channels. Sockudo
    /// requires it, so [`issue`](Self::issue) fails without one.
    pub fn client_id(mut self, client_id: impl Into<String>) -> Self {
        self.client_id = Some(client_id.into());
        self
    }

    /// Sets the lifetime. Sockudo accepts at most 24 hours.
    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    /// Sets the token ID instead of a random one.
    pub fn jti(mut self, jti: impl Into<String>) -> Self {
        self.jti = Some(jti.into());
        self
    }

    /// Sets the issue time, in seconds since the Unix epoch, instead of now.
    pub fn issued_at(mut self, now: u64) -> Self {
        self.now = Some(now);
        self
    }

    /// Validates and signs the token.
    pub fn issue(self) -> Result<IssuedToken> {
        if self.key.is_empty() || self.secret.is_empty() {
            return Err(Error::Token("the app key and secret are required".into()));
        }

        let ttl = self.ttl.as_secs();
        if ttl == 0 || ttl > MAX_TTL_SECONDS {
            return Err(Error::Token(
                "the lifetime must be between 1 second and 24 hours".into(),
            ));
        }

        if self.capability.is_empty() {
            return Err(Error::Token("grant at least one channel pattern".into()));
        }
        if self.capability.len() > MAX_PATTERNS {
            return Err(Error::Token(format!(
                "grant at most {MAX_PATTERNS} channel patterns"
            )));
        }
        for (pattern, operations) in &self.capability {
            if pattern.is_empty()
                || operations.is_empty()
                || operations.iter().any(String::is_empty)
            {
                return Err(Error::Token(format!(
                    "channel pattern `{pattern}` needs a name and at least one operation"
                )));
            }
        }

        let Some(client_id) = self.client_id.as_deref() else {
            return Err(Error::Token("a client ID is required".into()));
        };
        check_identifier("client ID", client_id)?;

        let jti = self
            .jti
            .unwrap_or_else(|| hex::encode(rand::random::<[u8; 16]>()));
        check_identifier("jti", &jti)?;

        let now = self.now.unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_secs())
        });
        let exp = now + ttl;

        let header = encode(&Header {
            alg: "HS256",
            typ: "JWT",
            kid: self.key,
        })?;
        let claims = encode(&Claims {
            capability: &self.capability,
            client_id,
            iat: now,
            exp,
            jti: &jti,
        })?;
        let signing_input = format!("{header}.{claims}");

        let mut mac = Hmac::<Sha256>::new_from_slice(self.secret.as_bytes())
            .map_err(|_| Error::Token("the app secret can't sign tokens".into()))?;
        mac.update(signing_input.as_bytes());
        let token = format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        );

        if token.len() > MAX_TOKEN_BYTES {
            return Err(Error::Token(
                "the token is larger than 8 KiB; grant fewer patterns".into(),
            ));
        }

        Ok(IssuedToken {
            token,
            expires_at: exp,
            jti,
        })
    }
}

fn check_identifier(label: &str, value: &str) -> Result<()> {
    if value.is_empty() || value.len() > MAX_IDENTIFIER_BYTES {
        return Err(Error::Token(format!("the {label} must be 1 to 128 bytes")));
    }

    Ok(())
}

fn encode(value: &impl Serialize) -> Result<String> {
    let json = serde_json::to_vec(value).map_err(|error| Error::Token(error.to_string()))?;

    Ok(URL_SAFE_NO_PAD.encode(json))
}
