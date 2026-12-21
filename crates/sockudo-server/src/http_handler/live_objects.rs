//! Signed object reads and atomic writes, sharing the V2 channel authority.

use super::{AppError, events::reject_publish_while_draining};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Extension, Path, Query, State},
    middleware,
    routing::get,
};
use serde::Deserialize;
use serde_json::Value;
use sockudo_adapter::ConnectionHandler;
use sockudo_core::{app::App, utils::validate_channel_name};
use sockudo_live_objects::LiveError;
use std::sync::Arc;
use tracing::warn;

pub(crate) fn routes(handler: Arc<ConnectionHandler>) -> Router<Arc<ConnectionHandler>> {
    Router::new()
        .route(
            "/apps/{appId}/channels/{channelName}/object",
            get(get_object).post(publish_objects),
        )
        .route(
            "/apps/{appId}/channels/{channelName}/object/{objectId}",
            get(get_object),
        )
        .route_layer(middleware::from_fn_with_state(
            handler,
            crate::middleware::pusher_api_auth_middleware,
        ))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ObjectPath {
    app_id: String,
    channel_name: String,
    object_id: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ObjectQuery {
    compact: Option<bool>,
    path: Option<String>,
    object_id: Option<String>,
}

impl ObjectPath {
    async fn validate(&self, app: &App, handler: &ConnectionHandler) -> Result<(), AppError> {
        if self.app_id != app.id || !app.enabled {
            return Err(AppError::Forbidden("Object application unavailable".into()));
        }
        if !handler.supports_live_objects() {
            return Err(AppError::ServiceUnavailable(
                "Clustered LiveObjects requires a shared object store".into(),
            ));
        }
        validate_channel_name(app, &self.channel_name).await?;
        if self.channel_name.starts_with("private-encrypted-")
            || self.channel_name.starts_with("#server-to-user-")
        {
            return Err(AppError::InvalidInput("Unsupported object channel".into()));
        }
        Ok(())
    }
}

fn object_error(error: LiveError) -> AppError {
    warn!(%error, "live object operation rejected");
    match error.status() {
        404 => AppError::NotFound(error.to_string()),
        413 => AppError::PayloadTooLarge(error.to_string()),
        503 => AppError::ServiceUnavailable(error.to_string()),
        _ => AppError::InvalidInput(error.to_string()),
    }
}

async fn get_object(
    Path(target): Path<ObjectPath>,
    Query(query): Query<ObjectQuery>,
    Extension(app): Extension<App>,
    State(handler): State<Arc<ConnectionHandler>>,
) -> Result<Json<Value>, AppError> {
    target.validate(&app, &handler).await?;
    if let (Some(a), Some(b)) = (&target.object_id, &query.object_id)
        && a != b
    {
        return Err(AppError::InvalidInput("Conflicting object IDs".into()));
    }
    handler
        .live_objects
        .read_current(
            &app.id,
            &target.channel_name,
            target.object_id.as_deref().or(query.object_id.as_deref()),
            query.path.as_deref(),
            query.compact.unwrap_or(true),
        )
        .await
        .map(Json)
        .map_err(object_error)
}

async fn publish_objects(
    Path(target): Path<ObjectPath>,
    Extension(app): Extension<App>,
    State(handler): State<Arc<ConnectionHandler>>,
    body: Bytes,
) -> Result<Json<Value>, AppError> {
    target.validate(&app, &handler).await?;
    reject_publish_while_draining(&handler)?;
    if let Some(max) = app.event_payload_limit_kb()
        && body.len() > (max as usize).saturating_mul(1024)
    {
        return Err(AppError::PayloadTooLarge("Object payload too large".into()));
    }
    let operations: Value = serde_json::from_slice(&body).map_err(|_| {
        warn!("invalid live object request body");
        AppError::InvalidInput("Invalid object JSON".into())
    })?;
    if let Some(max) = app.event_batch_size_limit()
        && operations
            .as_array()
            .is_some_and(|batch| batch.len() > max as usize)
    {
        return Err(AppError::LimitExceeded("Too many object operations".into()));
    }
    handler
        .live_objects
        .publish_current(&app.id, &target.channel_name, operations, None, None)
        .await
        .map(Json)
        .map_err(object_error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http_handler::test_support::{test_app, test_realtime_handler_harness};
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use sockudo_core::{app::AppManager, token::Token};
    use tower::ServiceExt;

    const URL: &str = "/apps/app-1/channels/room/object";

    fn signed(
        app: &App,
        method: &str,
        path: &str,
        options: &str,
        body: &'static str,
    ) -> Request<Body> {
        let mut query = format!(
            "auth_key={}&auth_timestamp={}&auth_version=1.0",
            app.key,
            chrono::Utc::now().timestamp()
        );
        if !body.is_empty() {
            query.push_str(&format!("&body_md5={:x}", md5::compute(body)));
        }
        query.push_str(options);
        let token = Token::new(app.key.clone(), app.secret.clone());
        let sig = token.sign(&format!("{method}\n{path}\n{query}"));
        Request::builder()
            .method(method)
            .uri(format!("{path}?{query}&auth_signature={sig}"))
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap()
    }

    #[tokio::test]
    async fn signed_batch_visible_on_snapshot_and_path_reads() {
        let (handler, apps) = test_realtime_handler_harness();
        let app = test_app();
        apps.create_app(app.clone()).await.unwrap();
        let api = routes(handler.clone()).with_state(handler.clone());
        let (_, mut receiver) = handler
            .live_objects
            .subscribe(&app.id, "room", true)
            .unwrap();
        let batch = r#"[{"path":"score","counterCreate":{"count":5}},{"path":"score","counterInc":{"number":2}}]"#;
        let response = api
            .clone()
            .oneshot(signed(&app, "POST", URL, "", batch))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let result: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
        let change = receiver.try_recv().unwrap();
        assert_eq!(change.native.as_ref().unwrap()["serial"], result["serial"]);
        assert!(receiver.is_empty());

        for (path, options) in [
            (URL.to_string(), "&path=score"),
            (format!("{URL}/root"), "&compact=false&path=score"),
        ] {
            let response = api
                .clone()
                .oneshot(signed(&app, "GET", &path, options, ""))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let value: Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap())
                    .unwrap();
            let count = if options.contains("compact=false") {
                &value["counter"]["data"]["number"]
            } else {
                &value
            };
            assert_eq!(count.as_f64(), Some(7.0));
        }
    }

    #[cfg(feature = "ably-compat")]
    #[tokio::test]
    async fn ably_and_native_requests_share_one_channel_graph() {
        use sockudo_ably_compat::AblyCompatRuntime;
        let (handler, apps) = test_realtime_handler_harness();
        let app = test_app();
        apps.create_app(app.clone()).await.unwrap();
        let ably = Arc::new(AblyCompatRuntime::new(Default::default()));
        let api = routes(handler.clone())
            .merge(ably.rest_router())
            .with_state(handler);
        let create = r#"{"path":"score","counterCreate":{"count":5}}"#;
        let response = api
            .clone()
            .oneshot(signed(&app, "POST", URL, "", create))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mutation = Request::post(format!(
            "/channels/room/object?key={}:{}",
            app.key, app.secret
        ))
        .header("content-type", "application/json")
        .body(Body::from(r#"{"path":"score","counterInc":{"number":4}}"#))
        .unwrap();
        let response = api.clone().oneshot(mutation).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = api
            .oneshot(signed(&app, "GET", URL, "&path=score", ""))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let score: f64 =
            serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
        assert_eq!(score, 9.0);
    }

    #[tokio::test]
    async fn unsigned_reads_and_writes_are_rejected() {
        let (handler, _) = test_realtime_handler_harness();
        let api = routes(handler.clone()).with_state(handler);
        for (method, path) in [
            ("GET", URL),
            ("POST", URL),
            ("GET", "/apps/app-1/channels/room/object/root"),
        ] {
            let req = Request::builder()
                .method(method)
                .uri(path)
                .body(Body::empty())
                .unwrap();
            let response = api.clone().oneshot(req).await.unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }
    }
}
