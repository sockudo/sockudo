//! Signed channel LiveObjects reads and atomic writes.
use crate::{Channel, Result, Sockudo, SockudoError};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use sha2::{Digest, Sha256};
use sonic_rs::{JsonValueTrait, Value};
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

/// A channel-bound handle. No network request is made until get or publish.
pub struct HttpObject<'a> {
    client: &'a Sockudo,
    route: String,
}

/// Select a nested path or start at a specific object. Compact by default.
#[derive(Debug, Default, Clone, Copy)]
pub struct GetParams<'a> {
    pub path: Option<&'a str>,
    pub object_id: Option<&'a str>,
    pub compact: Option<bool>,
}

/// Server acknowledgement of a successful batch.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublishResult {
    pub channel: String,
    pub message_id: String,
    pub object_ids: Vec<String>,
}

/// A precomputed ID and its matching initial value and nonce.
#[derive(Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GeneratedObjectId {
    pub object_id: String,
    pub initial_value: String,
    pub nonce: String,
}

impl Sockudo {
    /// Bind the native LiveObjects API to a channel.
    pub fn object(&self, channel: &str) -> Result<HttpObject<'_>> {
        let channel = Channel::from_string(channel)?;
        Ok(HttpObject {
            client: self,
            route: format!("/channels/{}/object", channel.full_name()),
        })
    }
}

impl HttpObject<'_> {
    /// Fetch compact data, or a full typed JSON graph when compact is false.
    pub async fn get(&self, params: GetParams<'_>) -> Result<Value> {
        let mut query = BTreeMap::new();
        if let Some(path) = params.path {
            query.insert("path".to_owned(), path.to_owned());
        }
        if let Some(compact) = params.compact {
            query.insert("compact".to_owned(), compact.to_string());
        }
        let route;
        let path = if let Some(id) = params.object_id {
            if id.is_empty()
                || !id
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b":@_-".contains(&c))
            {
                return Err(SockudoError::Validation {
                    message: "invalid object ID".into(),
                });
            }
            route = format!("{}/{id}", self.route);
            &route
        } else {
            &self.route
        };
        let response = self.client.get(path, Some(&query)).await?;
        Ok(sonic_rs::from_slice(&response.bytes().await?)?)
    }

    /// Publish one wire operation or an array of operations without retrying increments.
    pub async fn publish(&self, operations: &Value) -> Result<PublishResult> {
        let response = self.client.post(&self.route, operations).await?;
        Ok(sonic_rs::from_slice(&response.bytes().await?)?)
    }

    /// Generate an ID from a mapCreate or counterCreate operation in JSON wire form.
    pub fn generate_object_id(&self, create: &Value) -> Result<GeneratedObjectId> {
        let (kind, body) = match (create.get("mapCreate"), create.get("counterCreate")) {
            (Some(map), None) if map.is_object() => ("map", map),
            (None, Some(counter)) if counter.is_object() => ("counter", counter),
            _ => {
                return Err(SockudoError::Validation {
                    message: "expected mapCreate or counterCreate".into(),
                });
            }
        };
        let nonce = URL_SAFE_NO_PAD.encode(rand::random::<[u8; 12]>());
        let initial_value = sonic_rs::to_string(body)?;
        let hash = Sha256::new()
            .chain_update(&initial_value)
            .chain_update(":")
            .chain_update(&nonce)
            .finalize();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| SockudoError::Validation {
                message: "clock before epoch".into(),
            })?
            .as_millis();
        Ok(GeneratedObjectId {
            object_id: format!("{kind}:{}@{now}", URL_SAFE_NO_PAD.encode(hash)),
            initial_value,
            nonce,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sonic_rs::json;

    #[test]
    fn generated_id_binds_exact_initial_value_and_nonce() {
        let client = Sockudo::new(
            crate::Config::builder()
                .app_id("1")
                .key("key")
                .secret("secret")
                .build()
                .unwrap(),
        )
        .unwrap();
        let object = client.object("room").unwrap();
        let id = object
            .generate_object_id(&json!({"counterCreate":{"count":0}}))
            .unwrap();
        assert_eq!(id.initial_value, r#"{"count":0}"#);
        let hash = Sha256::digest(format!("{}:{}", id.initial_value, id.nonce));
        assert!(
            id.object_id
                .starts_with(&format!("counter:{}@", URL_SAFE_NO_PAD.encode(hash)))
        );
        assert!(object.generate_object_id(&json!({"mapSet":{}})).is_err());
    }

    #[tokio::test]
    async fn signed_batch_and_encoded_query_path() {
        use std::{
            io::{Read, Write},
            net::TcpListener,
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = Sockudo::new(
            crate::Config::builder()
                .app_id("app")
                .key("key")
                .secret("secret")
                .host("127.0.0.1")
                .port(listener.local_addr().unwrap().port())
                .use_tls(false)
                .build()
                .unwrap(),
        )
        .unwrap();
        let server = std::thread::spawn(move || {
            for (method, param, body) in [
                (
                    "POST",
                    "body_md5=",
                    r#"{"channel":"room","objectIds":["root"],"messageId":"m"}"#,
                ),
                ("GET", "path=a%26%2B%23", "5"),
            ] {
                let (mut stream, _) = listener.accept().unwrap();
                let mut bytes = [0; 4096];
                let len = stream.read(&mut bytes).unwrap();
                let request = std::str::from_utf8(&bytes[..len]).unwrap();
                assert!(request.starts_with(&format!("{method} /apps/app/channels/room/object?")));
                assert!(request.contains("auth_signature="));
                assert!(request.contains(param));
                write!(stream, "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()).unwrap();
            }
        });
        let object = client.object("room").unwrap();
        let result = object
            .publish(&json!([{"path":"a&+#","counterCreate":{"count":5}}]))
            .await
            .unwrap();
        assert_eq!(result.message_id, "m");
        let value = object
            .get(GetParams {
                path: Some("a&+#"),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(value.as_i64(), Some(5));
        server.join().unwrap();
    }
}
