use std::{collections::BTreeMap, env};

fn enabled(name: &str) -> Result<bool, &'static str> {
    match env::var(name) {
        Err(env::VarError::NotPresent) => Ok(false),
        Ok(scope) if scope == "global" => Ok(false),
        Ok(scope) if scope == "app" => {
            if crate::push_http::credential_encryption_key().is_none() {
                return Err("app credential scope requires PUSH_CREDENTIAL_ENCRYPTION_KEY");
            }
            Ok(true)
        }
        _ => Err("push credential scope must be global or app"),
    }
}

pub(super) fn fcm() -> Result<bool, &'static str> {
    enabled("PUSH_FCM_CREDENTIAL_SCOPE")
}

pub(super) fn apns(
    config: &sockudo_core::options::PushApnsConfig,
) -> Result<Option<BTreeMap<String, String>>, &'static str> {
    if !enabled("PUSH_APNS_CREDENTIAL_SCOPE")? {
        return Ok(None);
    }
    if config.live_activities_enabled || config.broadcast_enabled {
        return Err("app credential scope supports APNs device notifications only");
    }
    let raw = env::var("PUSH_APNS_APP_TOPICS")
        .map_err(|_| "app credential scope requires PUSH_APNS_APP_TOPICS")?;
    topics(&raw).map(Some)
}

fn topics(raw: &str) -> Result<BTreeMap<String, String>, &'static str> {
    const INVALID: &str = "invalid PUSH_APNS_APP_TOPICS mapping";
    let topics: BTreeMap<String, String> = sonic_rs::from_str(raw).map_err(|_| INVALID)?;
    if topics.is_empty()
        || topics.iter().any(|(app, topic)| {
            app.trim().is_empty()
                || topic.len() > 255
                || topic.split('.').any(|part| {
                    part.is_empty() || !part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
        })
    {
        return Err(INVALID);
    }
    Ok(topics)
}

#[test]
fn topic_mapping_requires_explicit_bundle_ids() {
    assert!(topics("{}").is_err());
    assert!(topics(r#"{"app":"com.*"}"#).is_err());
    assert!(topics(r#"{"app":"bad\nheader"}"#).is_err());
    assert_eq!(
        topics(r#"{"a":"org.example.one","b":"org.example.two"}"#).unwrap()["a"],
        "org.example.one"
    );
}
