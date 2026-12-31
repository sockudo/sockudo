use std::collections::BTreeMap;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use laravel::config::broadcasting::ConnectionConfig;
use laravel::config::{Config, Env};
use laravel::foundation::ServiceProvider;
use sha2::Sha256;
use sockudo_laravel::{CapabilityToken, Sockudo, SockudoConfig, SockudoServiceProvider};

fn env(vars: &[(&str, &str)]) -> Env {
    let mut env = Env::default();
    env.set(
        vars.iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect(),
    );
    env
}

fn credentials() -> Vec<(&'static str, &'static str)> {
    vec![
        ("SOCKUDO_APP_ID", "app-id"),
        ("SOCKUDO_APP_KEY", "app-key"),
        ("SOCKUDO_APP_SECRET", "app-secret"),
    ]
}

fn decode(segment: &str) -> serde_json::Value {
    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(segment).unwrap()).unwrap()
}

#[test]
fn config_reads_sockudo_variables_with_defaults() {
    let mut vars = credentials();
    vars.push(("SOCKUDO_SCHEME", "https"));
    let config = SockudoConfig::from_env(&env(&vars));

    assert_eq!(config.app_id, "app-id");
    assert_eq!(config.host, "127.0.0.1");
    assert_eq!(config.port, 443);
    assert_eq!(config.endpoint(), "https://127.0.0.1:443");
    assert_eq!(config.token_ttl_seconds, 3600);
    assert!(config.validate().is_ok());
    assert!(!format!("{config:?}").contains("app-secret"));
}

#[test]
fn config_rejects_missing_credentials() {
    assert!(SockudoConfig::default().validate().is_err());
}

#[test]
fn provider_adds_the_sockudo_broadcast_connection() {
    let mut config = Config::default();
    let mut vars = credentials();
    vars.extend([
        ("SOCKUDO_HOST", "::1"),
        ("SOCKUDO_PORT", "6002"),
        ("SOCKUDO_TIMEOUT", "4"),
    ]);
    SockudoServiceProvider.config(&mut config, &env(&vars));

    let Some(ConnectionConfig::Reverb(connection)) = config.broadcasting.connections.get("sockudo")
    else {
        panic!("the sockudo connection is missing");
    };
    assert_eq!(connection.app_id, "app-id");
    assert_eq!(connection.key, "app-key");
    assert_eq!(connection.secret, "app-secret");
    assert_eq!(connection.endpoint, "http://[::1]:6002");
    assert_eq!(*connection.timeout, Duration::from_secs(4));
    assert_eq!(config.section::<SockudoConfig>().port, 6002);
}

#[test]
fn capability_tokens_are_hs256_jwts_signed_with_the_app_secret() {
    let issued = CapabilityToken::new("app-key", "app-secret")
        .allow("private-orders.1", ["subscribe", "history"])
        .client_id("user-1")
        .ttl(Duration::from_secs(600))
        .jti("jti-1")
        .issued_at(1_700_000_000)
        .issue()
        .unwrap();

    let parts: Vec<&str> = issued.token.split('.').collect();
    assert_eq!(
        decode(parts[0]),
        serde_json::json!({ "alg": "HS256", "typ": "JWT", "kid": "app-key" })
    );
    assert_eq!(
        decode(parts[1]),
        serde_json::json!({
            "x-sockudo-capability": { "private-orders.1": ["subscribe", "history"] },
            "x-sockudo-client-id": "user-1",
            "iat": 1_700_000_000,
            "exp": 1_700_000_600,
            "jti": "jti-1",
        })
    );

    let mut mac = Hmac::<Sha256>::new_from_slice(b"app-secret").unwrap();
    mac.update(format!("{}.{}", parts[0], parts[1]).as_bytes());
    assert_eq!(
        URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes()),
        parts[2]
    );
    assert_eq!(issued.expires_at, 1_700_000_600);
}

#[test]
fn capability_tokens_enforce_sockudo_limits() {
    let token = || CapabilityToken::new("k", "s").client_id("u");

    assert!(
        CapabilityToken::new("k", "s")
            .allow("*", ["subscribe"])
            .issue()
            .is_err(),
        "no client ID"
    );
    assert!(
        token()
            .allow("*", ["subscribe"])
            .client_id("")
            .issue()
            .is_err(),
        "empty client ID"
    );

    assert!(token().issue().is_err(), "no patterns");
    assert!(
        token().allow("*", Vec::<String>::new()).issue().is_err(),
        "no operations"
    );
    assert!(
        token()
            .allow("*", ["subscribe"])
            .ttl(Duration::from_secs(86_401))
            .issue()
            .is_err()
    );
    assert!(
        token()
            .allow("*", ["subscribe"])
            .client_id("a".repeat(129))
            .issue()
            .is_err()
    );

    let many: BTreeMap<String, Vec<String>> = (0..101)
        .map(|i| (format!("channel-{i}"), vec!["subscribe".into()]))
        .collect();
    assert!(token().capability(many).issue().is_err());
}

#[test]
fn the_service_issues_tokens_with_the_configured_ttl() {
    let mut config = SockudoConfig::from_env(&env(&credentials()));
    config.token_ttl_seconds = 120;
    let sockudo = Sockudo::new(config).unwrap();

    let issued = sockudo
        .capability_token(
            BTreeMap::from([("*".into(), vec!["subscribe".into()])]),
            "7",
        )
        .unwrap();
    let claims = decode(issued.token.split('.').nth(1).unwrap());

    assert_eq!(
        claims["exp"].as_u64().unwrap() - claims["iat"].as_u64().unwrap(),
        120
    );
    assert_eq!(claims["x-sockudo-client-id"], "7");
}

#[test]
fn publishes_carry_v2_parameters() {
    let sockudo = Sockudo::new(SockudoConfig::from_env(&env(&credentials()))).unwrap();
    let publish = sockudo
        .publish("order.shipped", serde_json::json!({ "id": 1 }))
        .private("orders.1")
        .presence("room.1")
        .tag("region", "eu")
        .header("trace", "abc")
        .ephemeral()
        .idempotency_key("order.shipped:1")
        .message_id("msg_01HX")
        .except_socket("1.2");

    assert_eq!(publish.channels(), ["private-orders.1", "presence-room.1"]);
    let params = publish.params();
    assert_eq!(params.socket_id.as_deref(), Some("1.2"));
    assert_eq!(params.idempotency_key.as_deref(), Some("order.shipped:1"));
    assert_eq!(params.message_id.as_deref(), Some("msg_01HX"));
    assert_eq!(
        params.tags.unwrap().get("region").map(String::as_str),
        Some("eu")
    );
    let extras = params.extras.unwrap();
    assert_eq!(extras.ephemeral, Some(true));
    assert!(extras.headers.unwrap().contains_key("trace"));
}

#[tokio::test]
async fn publishes_are_validated_before_sending() {
    let sockudo = Sockudo::new(SockudoConfig::from_env(&env(&credentials()))).unwrap();

    assert!(
        sockudo
            .publish("e", serde_json::json!({}))
            .send()
            .await
            .is_err()
    );
    assert!(
        sockudo
            .publish("e", serde_json::json!([1]))
            .channel("c")
            .send()
            .await
            .is_err()
    );
}

#[test]
fn live_objects_use_the_configured_http_client() {
    let service = Sockudo::new(SockudoConfig::from_env(&env(&credentials()))).unwrap();
    let object = service.client().object("room").unwrap();
    let generated = object
        .generate_object_id(&sonic_rs::json!({"counterCreate":{"count":0}}))
        .unwrap();
    assert!(generated.object_id.starts_with("counter:"));
}
