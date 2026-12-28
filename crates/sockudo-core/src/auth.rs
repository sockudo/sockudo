use crate::app::{App, AppManager};
use crate::error::Error;
use crate::token::{Token, secure_compare};
use crate::websocket::SocketId;
use chrono::Utc;
use serde::Deserialize;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;
use tracing::debug;

/// Lowercase hex MD5 digest of an empty request body (`b""`), sent on bodyless
/// requests by Pusher SDKs such as `pusher-http-python`.
const EMPTY_BODY_MD5: &str = "d41d8cd98f00b204e9800998ecf8427e";

#[derive(Debug, Deserialize)]
pub struct ChannelAuth {
    pub channel_name: String,
    pub socket_id: String,
    #[serde(default)]
    pub user_data: Option<String>,
}

/// Query parameters for Pusher API authentication.
/// This is a standalone struct so sockudo-core doesn't depend on http_handler.
#[derive(Debug, Deserialize)]
pub struct EventQuery {
    #[serde(default)]
    pub auth_key: String,
    #[serde(default)]
    pub auth_timestamp: String,
    #[serde(default)]
    pub auth_version: String,
    #[serde(default)]
    pub body_md5: String,
    #[serde(default)]
    pub auth_signature: String,
}

pub struct AuthValidator {
    app_manager: Arc<dyn AppManager>,
}

#[derive(Debug)]
pub struct AuthValidationResult {
    pub is_valid: bool,
    pub signature: String,
}

impl AuthValidator {
    pub fn new(app_manager: Arc<dyn AppManager>) -> Self {
        AuthValidator { app_manager }
    }

    fn route_app_id_from_path(request_path: &str) -> Option<&str> {
        let mut segments = request_path
            .split('/')
            .filter(|segment| !segment.is_empty());
        match (segments.next(), segments.next()) {
            (Some("apps"), Some(app_id)) if !app_id.is_empty() => Some(app_id),
            _ => None,
        }
    }

    pub async fn validate_channel_auth(
        &self,
        socket_id: SocketId,
        app_key: &str,
        user_data: &str,
        auth: &str,
    ) -> Result<bool, Error> {
        let app = self.app_manager.find_by_key(app_key).await?;
        if app.is_none() {
            return Err(Error::InvalidAppKey);
        }
        let is_valid =
            self.sign_in_token_is_valid(&socket_id.to_string(), user_data, auth, app.unwrap());
        Ok(is_valid)
    }

    /// Authenticates a Pusher-compatible HTTP API request and returns the signing [`App`].
    ///
    /// Requires `body_md5` when the request body is non-empty; when `body_md5` is
    /// present on any request, it must match the lowercase hex MD5 of the raw body
    /// (treating `None` as an empty body).
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidAppKey`] for an unknown `auth_key`,
    /// [`Error::ApplicationDisabled`] after signature verification if the app is
    /// disabled, or [`Error::Auth`] for route mismatch, timestamp, `body_md5`, or
    /// signature failures.
    pub async fn authenticate_pusher_api_request(
        &self,
        auth_params_from_query_struct: &EventQuery,
        http_method: &str,
        request_path: &str,
        all_query_params_from_url: &BTreeMap<String, String>,
        request_body_bytes_for_md5_check: Option<&[u8]>,
    ) -> Result<App, Error> {
        let app = self
            .app_manager
            .find_by_key(&auth_params_from_query_struct.auth_key)
            .await?;

        if app.is_none() {
            debug!(
                reason = "unknown_app_key",
                "api request authentication failed"
            );
            return Err(Error::InvalidAppKey);
        }
        let app_config = app.unwrap();

        if let Some(route_app_id) = Self::route_app_id_from_path(request_path)
            && route_app_id != app_config.id
        {
            debug!(
                authenticated_app_id = %app_config.id,
                route_app_id = %route_app_id,
                "Authenticated app did not match route app id"
            );
            return Err(Error::Auth(
                "Authenticated app does not match route app_id".to_string(),
            ));
        }

        // --- Timestamp Validation ---
        let auth_ts_str = &auth_params_from_query_struct.auth_timestamp;
        if auth_ts_str.is_empty() {
            debug!("auth_timestamp is missing from query parameters.");
            return Err(Error::Auth("auth_timestamp is missing".to_string()));
        }
        let auth_ts: i64 = match auth_ts_str.parse() {
            Ok(ts) => ts,
            Err(_) => {
                debug!(
                    reason = "invalid_timestamp_format",
                    "api request authentication failed"
                );
                return Err(Error::Auth("Invalid auth_timestamp format".to_string()));
            }
        };

        let current_ts = Utc::now().timestamp();
        if (current_ts - auth_ts).abs() > 600 {
            debug!(
                reason = "timestamp_expired",
                "api request authentication failed"
            );
            return Err(Error::Auth(
                "Timestamp expired or too far in the future".to_string(),
            ));
        }

        let mut params_for_signing_string: BTreeMap<String, String> = BTreeMap::new();
        for (key, value) in all_query_params_from_url {
            params_for_signing_string.insert(key.to_lowercase(), value.clone());
        }

        let uppercased_http_method = http_method.to_uppercase();
        // Pusher requires `body_md5` only when the request has a non-empty body, and
        // official SDKs (such as `pusher-http-python`) still sign the empty body's MD5
        // on bodyless requests. Whenever `body_md5` is present, it must match the body.
        let body_bytes = request_body_bytes_for_md5_check.unwrap_or_default();
        if !body_bytes.is_empty()
            && params_for_signing_string
                .get("body_md5")
                .is_none_or(String::is_empty)
        {
            debug!(
                http_method = %uppercased_http_method,
                reason = "body_md5_missing",
                "api request authentication failed"
            );
            return Err(Error::Auth(
                "body_md5 is required and must be non-empty in query parameters for requests with a non-empty body"
                    .to_string(),
            ));
        }

        if let Some(body_md5_from_query) = params_for_signing_string.get("body_md5") {
            let actual_body_md5 = if body_bytes.is_empty() {
                Cow::Borrowed(EMPTY_BODY_MD5)
            } else {
                Cow::Owned(format!("{:x}", md5::compute(body_bytes)))
            };
            if !secure_compare(&actual_body_md5, body_md5_from_query) {
                debug!(
                    http_method = %uppercased_http_method,
                    reason = "body_md5_mismatch",
                    "api request authentication failed"
                );
                return Err(Error::Auth("body_md5 mismatch".to_string()));
            }
        }

        let mut sorted_params_kv_pairs: Vec<String> = Vec::new();
        for (key, value) in &params_for_signing_string {
            sorted_params_kv_pairs.push(format!("{}={}", key, value));
        }
        let query_string_for_sig = sorted_params_kv_pairs.join("&");

        let string_to_sign =
            format!("{uppercased_http_method}\n{request_path}\n{query_string_for_sig}");
        debug!(
            method = %uppercased_http_method,
            path = %request_path,
            query_param_count = params_for_signing_string.len(),
            "Prepared API request signature material"
        );

        let token_signer = Token::new(app_config.key.clone(), app_config.secret.clone());
        let generated_signature = token_signer.sign(&string_to_sign);

        debug!("Validated API request signature with redacted signature values");

        if !secure_compare(
            &generated_signature,
            &auth_params_from_query_struct.auth_signature,
        ) {
            return Err(Error::Auth("Invalid API signature".to_string()));
        }

        // Checked only after the signature is verified, so unauthenticated
        // callers cannot probe whether an app exists but is disabled.
        if !app_config.enabled {
            debug!(
                app_id = %app_config.id,
                reason = "app_disabled",
                "api request authentication failed"
            );
            return Err(Error::ApplicationDisabled);
        }

        Ok(app_config)
    }

    /// Validates a Pusher-compatible API request signature.
    ///
    /// - `auth_params_from_query_struct`: Parsed essential authentication query parameters (auth_key, auth_timestamp, auth_signature).
    /// - `http_method`: The HTTP method (e.g., "GET", "POST").
    /// - `request_path`: The full request path (e.g., "/apps/your_app_id/events").
    /// - `all_query_params_from_url`: A map of ALL query parameters from the request URL, excluding `auth_signature`.
    /// - `request_body_bytes_for_md5_check`: Raw request body bytes for the `body_md5` check (`None` or empty slice when there is no body).
    pub async fn validate_pusher_api_request(
        &self,
        auth_params_from_query_struct: &EventQuery,
        http_method: &str,
        request_path: &str,
        all_query_params_from_url: &BTreeMap<String, String>,
        request_body_bytes_for_md5_check: Option<&[u8]>,
    ) -> Result<bool, Error> {
        self.authenticate_pusher_api_request(
            auth_params_from_query_struct,
            http_method,
            request_path,
            all_query_params_from_url,
            request_body_bytes_for_md5_check,
        )
        .await
        .map(|_| true)
    }

    pub fn sign_in_token_is_valid(
        &self,
        socket_id: &str,
        user_data: &str,
        expected_signature: &str,
        app_config: App,
    ) -> bool {
        let signature = self.sign_in_token_for_user_data(socket_id, user_data, app_config);
        secure_compare(&signature, expected_signature)
    }

    pub fn sign_in_token_for_user_data(
        &self,
        socket_id: &str,
        user_data: &str,
        app_config: App,
    ) -> String {
        let decoded_string = format!("{socket_id}::user::{user_data}");
        let signature = Token::new(app_config.key, app_config.secret);
        signature.sign(&decoded_string)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::AppPolicy;
    use async_trait::async_trait;

    struct OneAppManager(App);

    #[async_trait]
    impl AppManager for OneAppManager {
        async fn init(&self) -> crate::error::Result<()> {
            Ok(())
        }
        async fn create_app(&self, _config: App) -> crate::error::Result<()> {
            Ok(())
        }
        async fn update_app(&self, _config: App) -> crate::error::Result<()> {
            Ok(())
        }
        async fn delete_app(&self, _app_id: &str) -> crate::error::Result<()> {
            Ok(())
        }
        async fn get_apps(&self) -> crate::error::Result<Vec<App>> {
            Ok(vec![self.0.clone()])
        }
        async fn find_by_key(&self, _key: &str) -> crate::error::Result<Option<App>> {
            Ok(Some(self.0.clone()))
        }
        async fn find_by_id(&self, _app_id: &str) -> crate::error::Result<Option<App>> {
            Ok(Some(self.0.clone()))
        }
        async fn check_health(&self) -> crate::error::Result<()> {
            Ok(())
        }
    }

    fn test_app() -> App {
        App::from_policy(
            "app-id".to_string(),
            "app-key".to_string(),
            "app-secret".to_string(),
            true,
            AppPolicy::default(),
        )
    }

    async fn signed_request(
        method: &str,
        path: &str,
        body: Option<&[u8]>,
        body_md5: Option<&str>,
    ) -> Result<App, Error> {
        let app = test_app();
        let timestamp = Utc::now().timestamp().to_string();
        let mut query = BTreeMap::from([
            ("auth_key".to_string(), "app-key".to_string()),
            ("auth_timestamp".to_string(), timestamp.clone()),
            ("auth_version".to_string(), "1.0".to_string()),
        ]);
        if let Some(md5_value) = body_md5 {
            query.insert("body_md5".to_string(), md5_value.to_string());
        }
        let query_string = query
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        let signature = Token::new("app-key".to_string(), "app-secret".to_string()).sign(&format!(
            "{}\n{path}\n{query_string}",
            method.to_uppercase()
        ));
        let auth = EventQuery {
            auth_key: "app-key".to_string(),
            auth_timestamp: timestamp,
            auth_version: "1.0".to_string(),
            body_md5: body_md5.unwrap_or_default().to_string(),
            auth_signature: signature,
        };
        AuthValidator::new(Arc::new(OneAppManager(app)))
            .authenticate_pusher_api_request(&auth, method, path, &query, body)
            .await
    }

    #[test]
    fn empty_body_md5_constant_matches_computed_digest() {
        assert_eq!(EMPTY_BODY_MD5, format!("{:x}", md5::compute(b"")));
    }

    #[tokio::test]
    async fn bodyless_requests_accept_empty_body_md5() {
        for (method, path, body) in [
            ("GET", "/apps/app-id/channels", None),
            ("GET", "/apps/app-id/channels", Some(&b""[..])),
            ("DELETE", "/apps/app-id/push/devices/dev-1", None),
            ("DELETE", "/apps/app-id/push/devices/dev-1", Some(&b""[..])),
            ("POST", "/apps/app-id/users/u1/terminate_connections", None),
            (
                "POST",
                "/apps/app-id/users/u1/terminate_connections",
                Some(&b""[..]),
            ),
        ] {
            let result = signed_request(method, path, body, Some(EMPTY_BODY_MD5)).await;
            assert!(
                result.is_ok(),
                "{method} with empty body ({body:?}) and empty-body MD5 should succeed, got {result:?}"
            );
        }
    }

    #[tokio::test]
    async fn bodyless_requests_accept_omitted_body_md5() {
        for (method, path, body) in [
            ("GET", "/apps/app-id/channels", None),
            ("GET", "/apps/app-id/channels", Some(&b""[..])),
            ("DELETE", "/apps/app-id/push/devices/dev-1", Some(&b""[..])),
            ("POST", "/apps/app-id/users/u1/terminate_connections", None),
            (
                "POST",
                "/apps/app-id/users/u1/terminate_connections",
                Some(&b""[..]),
            ),
        ] {
            let result = signed_request(method, path, body, None).await;
            assert!(
                result.is_ok(),
                "{method} with empty body ({body:?}) and no body_md5 should succeed, got {result:?}"
            );
        }
    }

    #[tokio::test]
    async fn bodyless_requests_reject_non_matching_or_empty_body_md5() {
        for (method, body) in [
            ("GET", None),
            ("GET", Some(&b""[..])),
            ("DELETE", Some(&b""[..])),
            ("POST", None),
            ("POST", Some(&b""[..])),
        ] {
            for bad_md5 in ["fc820aa38714282f8300c2ca039cd034", ""] {
                let error = signed_request(method, "/apps/app-id/channels", body, Some(bad_md5))
                    .await
                    .expect_err("non-matching or empty body_md5 on bodyless request must fail");
                assert!(
                    error.to_string().contains("body_md5 mismatch"),
                    "expected body_md5 mismatch for {method} body={body:?} body_md5={bad_md5:?}, got {error}"
                );
            }
        }
    }

    #[tokio::test]
    async fn non_empty_body_requires_matching_body_md5_regardless_of_method() {
        let body = br#"{"name":"ev","channel":"ch","data":"{}"}"#;
        let expected_md5 = format!("{:x}", md5::compute(body));

        for method in ["POST", "PUT"] {
            let ok = signed_request(
                method,
                "/apps/app-id/events",
                Some(body),
                Some(&expected_md5),
            )
            .await;
            assert!(
                ok.is_ok(),
                "{method} with matching body_md5 should succeed, got {ok:?}"
            );

            for missing in [None, Some("")] {
                let error = signed_request(method, "/apps/app-id/events", Some(body), missing)
                    .await
                    .expect_err("non-empty body without body_md5 must fail");
                assert!(
                    error.to_string().contains("body_md5 is required"),
                    "expected missing body_md5 error for {method} body_md5={missing:?}, got {error}"
                );
            }

            let wrong = signed_request(
                method,
                "/apps/app-id/events",
                Some(body),
                Some(EMPTY_BODY_MD5),
            )
            .await
            .expect_err("non-empty body with empty-body MD5 must fail");
            assert!(
                wrong.to_string().contains("body_md5 mismatch"),
                "expected mismatch for {method} with empty-body MD5, got {wrong}"
            );
        }
    }

    #[tokio::test]
    async fn unsigned_empty_body_md5_is_rejected_by_signature_check() {
        let app = test_app();
        let timestamp = Utc::now().timestamp().to_string();
        // Sign WITHOUT body_md5, then append body_md5 to the received query parameters.
        let string_to_sign = format!(
            "GET\n/apps/app-id/channels\nauth_key=app-key&auth_timestamp={timestamp}&auth_version=1.0"
        );
        let signature =
            Token::new("app-key".to_string(), "app-secret".to_string()).sign(&string_to_sign);
        let query = BTreeMap::from([
            ("auth_key".to_string(), "app-key".to_string()),
            ("auth_timestamp".to_string(), timestamp.clone()),
            ("auth_version".to_string(), "1.0".to_string()),
            ("body_md5".to_string(), EMPTY_BODY_MD5.to_string()),
        ]);
        let auth = EventQuery {
            auth_key: "app-key".to_string(),
            auth_timestamp: timestamp,
            auth_version: "1.0".to_string(),
            body_md5: EMPTY_BODY_MD5.to_string(),
            auth_signature: signature,
        };

        let error = AuthValidator::new(Arc::new(OneAppManager(app)))
            .authenticate_pusher_api_request(&auth, "GET", "/apps/app-id/channels", &query, None)
            .await
            .expect_err("appending an unsigned body_md5 must fail signature verification");
        assert!(
            error.to_string().contains("Invalid API signature"),
            "expected Invalid API signature, got {error}"
        );
    }
}
