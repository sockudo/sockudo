use super::SockudoServer;
use crate::http_handler::{
    accept_traffic, app_connections, app_health, append_message, batch_events, channel,
    channel_history, channel_history_purge, channel_history_reset, channel_history_state,
    channel_message, channel_message_annotations, channel_message_versions,
    channel_presence_history, channel_presence_history_reset, channel_presence_history_snapshot,
    channel_presence_history_state, channel_users, channels, delete_annotation, delete_message,
    events, fallback_404, force_reconnect_user, live, metrics, operator_stats, publish_annotation,
    ready, revoke_capability_tokens, stats, terminate_channel_connections,
    terminate_user_connections, up, update_message, usage,
};
use crate::middleware::{AppApiRateLimiter, pusher_api_auth_middleware};
#[cfg(feature = "push")]
use crate::push_http::{
    batch_publish as push_batch_publish, delete_channel_subscriptions, delete_device,
    delete_devices_where, delete_scheduled_job, delete_template, get_device, get_publish_status,
    get_template, list_channel_subscriptions, list_credentials, list_dead_letters, list_devices,
    list_subscription_channels, list_templates, post_apns_credential, post_delivery_status,
    post_fcm_credential, post_hms_credential, post_template, post_webpush_credential,
    post_wns_credential, publish as push_publish, register_device, replay_dead_letter,
    upsert_channel_subscription,
};
#[cfg(all(feature = "push", feature = "push-apns"))]
use crate::push_http::{
    create_apns_live_activity_channel, delete_apns_live_activity_channel,
    get_apns_live_activity_channel, list_apns_live_activity_channels,
};
use crate::ws_handler::handle_ws_upgrade;
use axum::extract::DefaultBodyLimit;
use axum::http::HeaderValue;
use axum::http::Method;
use axum::http::header::HeaderName;
#[cfg(feature = "ably-compat")]
use axum::response::IntoResponse;
use axum::routing::{delete, get, post};
use axum::{Router, middleware as axum_middleware};
use sockudo_core::metrics::MetricsInterface;
use sockudo_core::origin_validation::OriginValidator;
use sockudo_core::rate_limiter::RateLimiter;
use sockudo_rate_limiter::middleware::IpKeyExtractor;
use std::str::FromStr;
use std::sync::Arc;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tracing::{debug, info, warn};

#[cfg(feature = "ably-compat")]
fn expose_ably_error_headers(cors: CorsLayer) -> CorsLayer {
    cors.expose_headers([
        HeaderName::from_static("x-ably-errorcode"),
        HeaderName::from_static("x-ably-errormessage"),
        HeaderName::from_static("link"),
    ])
}

#[cfg(feature = "ably-compat")]
fn is_ably_stats_request(
    query: &sockudo_ably_compat::AblyStatsQuery,
    headers: &axum::http::HeaderMap,
) -> bool {
    query.key.is_some()
        || query.access_token.is_some()
        || headers.contains_key(axum::http::header::AUTHORIZATION)
}

/// Native operator stats route: Pusher-signed requests only, scoped to the signing app
/// (GHSA-xfrj-v26g-242j).
pub(crate) fn operator_stats_route(
    handler: &Arc<sockudo_adapter::ConnectionHandler>,
) -> axum::routing::MethodRouter<Arc<sockudo_adapter::ConnectionHandler>> {
    get(stats).route_layer(axum_middleware::from_fn_with_state(
        handler.clone(),
        pusher_api_auth_middleware,
    ))
}

/// Routes on the internal metrics listener. It already exports every `app_id` through
/// `/metrics`, so the cross-tenant operator stats and the app-specific health probe live
/// here without credentials. The client-facing listener keeps the restricted variants.
pub(crate) fn metrics_listener_router(
    handler: &Arc<sockudo_adapter::ConnectionHandler>,
    usage_enabled: bool,
) -> Router {
    let mut router = Router::new()
        .route("/metrics", get(metrics))
        .route("/up", get(up))
        .route("/up/{appId}", get(app_health));
    if usage_enabled {
        router = router
            .route("/usage", get(usage))
            .route("/stats", get(operator_stats));
    }
    router.with_state(handler.clone())
}

impl SockudoServer {
    fn build_rate_limit_layer(
        limiter: Arc<dyn RateLimiter + Send + Sync>,
        key_prefix: &str,
        trust_hops: usize,
        config_name: &str,
        metrics: Option<&Arc<dyn MetricsInterface + Send + Sync>>,
    ) -> sockudo_rate_limiter::middleware::RateLimitLayer<IpKeyExtractor> {
        let options = sockudo_rate_limiter::middleware::RateLimitOptions {
            include_headers: true,
            fail_open: false,
            key_prefix: Some(key_prefix.to_string()),
        };

        let mut rate_limit_layer = sockudo_rate_limiter::middleware::RateLimitLayer::with_options(
            limiter,
            IpKeyExtractor::new(trust_hops),
            options,
        )
        .with_config_name(config_name.to_string());

        if let Some(metrics) = metrics {
            rate_limit_layer = rate_limit_layer.with_metrics(metrics.clone());
        }

        rate_limit_layer
    }

    pub(crate) fn configure_http_routes(&self) -> Router {
        let mut allowed_headers = self
            .config
            .cors
            .allowed_headers
            .iter()
            .map(|s| HeaderName::from_str(s).expect("Failed to parse CORS header"))
            .collect::<Vec<_>>();
        if self.config.opentelemetry.enabled {
            allowed_headers.extend([
                HeaderName::from_static("traceparent"),
                HeaderName::from_static("tracestate"),
            ]);
            if self.config.opentelemetry.propagation_baggage {
                allowed_headers.push(HeaderName::from_static("baggage"));
            }
        }

        let mut cors_builder = CorsLayer::new()
            .allow_methods(
                self.config
                    .cors
                    .methods
                    .iter()
                    .map(|s| Method::from_str(s).expect("Failed to parse CORS method"))
                    .collect::<Vec<_>>(),
            )
            .allow_headers(allowed_headers);

        let use_allow_origin_any = self
            .config
            .cors
            .origin
            .iter()
            .any(|s| s == "*" || s.eq_ignore_ascii_case("any"));

        if use_allow_origin_any {
            cors_builder = cors_builder.allow_origin(AllowOrigin::any());
            if self.config.cors.credentials {
                warn!("cors allow_credentials forced to false because allow_origin is wildcard");
                cors_builder = cors_builder.allow_credentials(false);
            }
            if self.config.cors.origin.len() > 1 {
                warn!("cors wildcard origin takes precedence over specific origins in list");
            }
        } else if !self.config.cors.origin.is_empty() {
            let allowed_origins = self.config.cors.origin.clone();
            cors_builder = cors_builder.allow_origin(AllowOrigin::predicate(
                move |origin: &HeaderValue, _parts: &http::request::Parts| {
                    origin.to_str().is_ok_and(|origin_str| {
                        OriginValidator::validate_origin(origin_str, &allowed_origins)
                    })
                },
            ));
            cors_builder = cors_builder.allow_credentials(self.config.cors.credentials);
        } else {
            warn!("cors origins list is empty; cors may be highly restrictive or disabled");
            if self.config.cors.credentials {
                warn!("cors credentials forced to false because origins list is empty");
                cors_builder = cors_builder.allow_credentials(false);
            }
        }

        #[cfg(feature = "ably-compat")]
        let cors_builder = expose_ably_error_headers(cors_builder);
        let cors = cors_builder;

        let api_rate_limiter_middleware_layer = if self.config.rate_limiter.enabled {
            if let Some(rate_limiter_instance) = &self.state.http_api_rate_limiter {
                let trust_hops = self
                    .config
                    .rate_limiter
                    .api_rate_limit
                    .trust_hops
                    .unwrap_or(0) as usize;

                info!(
                    trust_hops = trust_hops,
                    "http api rate limiting middleware configured"
                );
                Some(Self::build_rate_limit_layer(
                    rate_limiter_instance.clone(),
                    "api",
                    trust_hops,
                    "api_rate_limit",
                    self.state.metrics.as_ref(),
                ))
            } else {
                warn!(
                    "http api rate limiter configured but no instance found; rate limiting skipped"
                );
                None
            }
        } else {
            info!("http api rate limiting disabled in configuration");
            None
        };

        let websocket_rate_limiter_middleware_layer = if self.config.rate_limiter.enabled {
            if let Some(rate_limiter_instance) = &self.state.websocket_rate_limiter {
                let trust_hops = self
                    .config
                    .rate_limiter
                    .websocket_rate_limit
                    .trust_hops
                    .unwrap_or(0) as usize;

                info!(
                    trust_hops = trust_hops,
                    "websocket rate limiting middleware configured"
                );
                Some(Self::build_rate_limit_layer(
                    rate_limiter_instance.clone(),
                    "websocket_connect",
                    trust_hops,
                    "websocket_rate_limit",
                    self.state.metrics.as_ref(),
                ))
            } else {
                warn!(
                    "websocket rate limiter configured but no instance found; rate limiting skipped"
                );
                None
            }
        } else {
            info!("websocket rate limiting disabled in configuration");
            None
        };

        let body_limit_bytes =
            (self.config.http_api.request_limit_in_mb as usize).saturating_mul(1024 * 1024);
        debug!(
            limit_mb = self.config.http_api.request_limit_in_mb,
            limit_bytes = body_limit_bytes,
            "configuring http body limit"
        );

        let mut api_router = Router::new()
            .route(
                "/apps/{appId}/events",
                post(events).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            )
            .route(
                "/apps/{appId}/batch_events",
                post(batch_events).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            )
            .route(
                "/apps/{appId}/revocations",
                post(revoke_capability_tokens).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/messages/{messageSerial}",
                get(channel_message).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/messages/{messageSerial}/versions",
                get(channel_message_versions).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/messages/{messageSerial}/annotations",
                get(channel_message_annotations)
                    .post(publish_annotation)
                    .route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/messages/{messageSerial}/annotations/{annotationSerial}",
                delete(delete_annotation).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/messages/{messageSerial}/update",
                post(update_message).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/messages/{messageSerial}/delete",
                post(delete_message).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/messages/{messageSerial}/append",
                post(append_message).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/history",
                get(channel_history).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/presence/history",
                get(channel_presence_history).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/presence/history/state",
                get(channel_presence_history_state).route_layer(
                    axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    ),
                ),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/presence/history/reset",
                post(channel_presence_history_reset).route_layer(
                    axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    ),
                ),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/presence/history/snapshot",
                get(channel_presence_history_snapshot).route_layer(
                    axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    ),
                ),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/history/state",
                get(channel_history_state).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/history/reset",
                post(channel_history_reset).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            )
            .route(
                "/apps/{appId}/channels/{channelName}/history/purge",
                post(channel_history_purge).route_layer(axum_middleware::from_fn_with_state(
                    self.handler.clone(),
                    pusher_api_auth_middleware,
                )),
            );

        #[cfg(feature = "live-objects")]
        {
            api_router = api_router.merge(crate::http_handler::live_objects::routes(
                self.handler.clone(),
            ));
        }

        // Routes that require local socket state (channels, users, terminate, force-reconnect).
        if !self.config.server_role.is_api() {
            api_router = api_router
                .route(
                    "/apps/{appId}/channels",
                    get(channels).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/channels/{channelName}",
                    get(channel).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/channels/{channelName}/users",
                    get(channel_users).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/channels/{channelName}/terminate_connections",
                    post(terminate_channel_connections).route_layer(
                        axum_middleware::from_fn_with_state(
                            self.handler.clone(),
                            pusher_api_auth_middleware,
                        ),
                    ),
                )
                .route(
                    "/apps/{appId}/connections",
                    get(app_connections).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/users/{userId}/terminate_connections",
                    post(terminate_user_connections).route_layer(
                        axum_middleware::from_fn_with_state(
                            self.handler.clone(),
                            pusher_api_auth_middleware,
                        ),
                    ),
                )
                .route(
                    "/apps/{appId}/users/{userId}/force_reconnect",
                    post(force_reconnect_user).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                );
        }

        #[cfg(feature = "ably-compat")]
        {
            if self.config.server_role.is_api() {
                api_router = api_router.merge(self.ably_compat.rest_router_api());
            } else {
                api_router = api_router.merge(self.ably_compat.rest_router());
            }
        }

        #[cfg(feature = "push")]
        {
            api_router = api_router
                .route(
                    "/apps/{appId}/push/credentials/fcm",
                    post(post_fcm_credential).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/push/credentials/apns",
                    post(post_apns_credential).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/push/credentials/webpush",
                    post(post_webpush_credential).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/push/credentials/hms",
                    post(post_hms_credential).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/push/credentials/wns",
                    post(post_wns_credential).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/push/credentials",
                    get(list_credentials).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/push/templates",
                    post(post_template).get(list_templates).route_layer(
                        axum_middleware::from_fn_with_state(
                            self.handler.clone(),
                            pusher_api_auth_middleware,
                        ),
                    ),
                )
                .route(
                    "/apps/{appId}/push/templates/{id}",
                    get(get_template).delete(delete_template).route_layer(
                        axum_middleware::from_fn_with_state(
                            self.handler.clone(),
                            pusher_api_auth_middleware,
                        ),
                    ),
                )
                .route(
                    "/apps/{appId}/push/deviceRegistrations",
                    post(register_device)
                        .get(list_devices)
                        .delete(delete_devices_where)
                        .route_layer(axum_middleware::from_fn_with_state(
                            self.handler.clone(),
                            pusher_api_auth_middleware,
                        )),
                )
                .route(
                    "/apps/{appId}/push/deviceRegistrations/{id}",
                    get(get_device).delete(delete_device).route_layer(
                        axum_middleware::from_fn_with_state(
                            self.handler.clone(),
                            pusher_api_auth_middleware,
                        ),
                    ),
                )
                .route(
                    "/apps/{appId}/push/channelSubscriptions",
                    post(upsert_channel_subscription)
                        .get(list_channel_subscriptions)
                        .delete(delete_channel_subscriptions)
                        .route_layer(axum_middleware::from_fn_with_state(
                            self.handler.clone(),
                            pusher_api_auth_middleware,
                        )),
                )
                .route(
                    "/apps/{appId}/push/channelSubscriptions/channels",
                    get(list_subscription_channels).route_layer(
                        axum_middleware::from_fn_with_state(
                            self.handler.clone(),
                            pusher_api_auth_middleware,
                        ),
                    ),
                )
                .route(
                    "/apps/{appId}/push/publish",
                    post(push_publish).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/push/batch/publish",
                    post(push_batch_publish).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/push/publish/{publishId}/status",
                    get(get_publish_status).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/push/deadLetters",
                    get(list_dead_letters).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/push/deadLetters/{deadLetterId}/replay",
                    post(replay_dead_letter).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/push/scheduled/{jobId}",
                    delete(delete_scheduled_job).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .route(
                    "/apps/{appId}/push/deliveryStatus",
                    post(post_delivery_status).route_layer(axum_middleware::from_fn_with_state(
                        self.handler.clone(),
                        pusher_api_auth_middleware,
                    )),
                )
                .layer(axum::Extension(self.state.push_queue.clone()))
                .layer(axum::Extension(self.state.push_store.clone()))
                .layer(axum::Extension(self.state.push_admission.clone()))
                .layer(axum::Extension(
                    self.state.push_acceptance_rate_limiter.clone(),
                ));
        }

        #[cfg(all(feature = "push", feature = "push-apns"))]
        {
            api_router = api_router
                .route(
                    "/apps/{appId}/push/liveActivities/channels",
                    post(create_apns_live_activity_channel)
                        .get(list_apns_live_activity_channels)
                        .route_layer(axum_middleware::from_fn_with_state(
                            self.handler.clone(),
                            pusher_api_auth_middleware,
                        )),
                )
                .route(
                    "/apps/{appId}/push/liveActivities/channels/{channelId}",
                    get(get_apns_live_activity_channel)
                        .delete(delete_apns_live_activity_channel)
                        .route_layer(axum_middleware::from_fn_with_state(
                            self.handler.clone(),
                            pusher_api_auth_middleware,
                        )),
                )
                .layer(axum::Extension(self.state.apns_channel_manager.clone()));
        }

        // TCP listeners close idle keep-alive connections after
        // `http_api.keep_alive_timeout_seconds`. The Unix socket listener has no
        // idle timeout, and `0` disables it, so API responses close the connection.
        if self.config.unix_socket.enabled || self.config.http_api.keep_alive_timeout_seconds == 0 {
            api_router = api_router.layer(axum_middleware::map_response(
                |mut response: axum::response::Response| async move {
                    response.headers_mut().insert(
                        axum::http::header::CONNECTION,
                        axum::http::HeaderValue::from_static("close"),
                    );
                    response
                },
            ));
        }

        if let Some(limiter) = self.state.app_api_rate_limiter.clone() {
            api_router = api_router.layer(axum::Extension(AppApiRateLimiter(limiter)));
        }

        if let Some(middleware) = api_rate_limiter_middleware_layer {
            api_router = api_router.layer(middleware);
        }

        let mut router = Router::new();

        if !self.config.server_role.is_api() {
            let mut websocket_router = Router::new().route("/app/{appKey}", get(handle_ws_upgrade));
            #[cfg(feature = "ably-compat")]
            {
                websocket_router = websocket_router.merge(self.ably_compat.realtime_router());
            }
            if let Some(middleware) = websocket_rate_limiter_middleware_layer {
                websocket_router = websocket_router.layer(middleware);
            }
            router = router.merge(websocket_router);
        }

        let mut router = router
            .merge(api_router)
            .route("/accept-traffic", get(accept_traffic))
            .route("/up", get(up))
            .route("/ready", get(ready))
            .route("/up/{appId}", get(up))
            .route("/live", get(live));

        if self.config.http_api.usage_enabled {
            router = router.route("/usage", get(usage));
        }
        #[cfg(feature = "ably-compat")]
        let stats_enabled = self.config.http_api.usage_enabled || self.config.ably_compat.enabled;
        #[cfg(not(feature = "ably-compat"))]
        let stats_enabled = self.config.http_api.usage_enabled;

        if stats_enabled {
            // Keep the native operator contract on an unambiguous alias even
            // when authenticated Ably requests share the legacy `/stats` path.
            router = router.route("/operator/stats", operator_stats_route(&self.handler));
            #[cfg(feature = "ably-compat")]
            {
                let runtime = Arc::clone(&self.ably_compat);
                if self.config.ably_compat.enabled {
                    let aggregation_runtime = Arc::clone(&self.ably_compat);
                    let delivery_runtime = Arc::clone(&self.ably_compat);
                    router = router.route(
                        "/operator/stats/aggregation",
                        get(move || {
                            let snapshot = aggregation_runtime.stats_metrics();
                            async move { axum::Json(snapshot) }
                        }),
                    );
                    router = router.route(
                        "/operator/stats/ably-runtime",
                        get(move || {
                            let snapshot = delivery_runtime.metrics();
                            async move { axum::Json(snapshot) }
                        }),
                    );
                }
                router = router.route(
                    "/stats",
                    get(
                        move |uri: axum::http::Uri,
                              limiter: Option<
                            axum::Extension<crate::middleware::AppApiRateLimiter>,
                        >,
                              query: axum::extract::Query<sockudo_ably_compat::AblyStatsQuery>,
                              headers: axum::http::HeaderMap,
                              axum::extract::State(handler): axum::extract::State<
                            Arc<sockudo_adapter::ConnectionHandler>,
                        >| {
                            let runtime = Arc::clone(&runtime);
                            async move {
                                if is_ably_stats_request(&query, &headers) {
                                    sockudo_ably_compat::ably_stats(
                                        query,
                                        headers,
                                        axum::Extension(runtime),
                                        axum::extract::State(handler),
                                    )
                                    .await
                                } else {
                                    // Native stats require a Pusher-signed request.
                                    let app = match crate::middleware::authenticate_pusher_request(
                                        &handler,
                                        limiter.as_ref().map(|axum::Extension(limiter)| limiter),
                                        "GET",
                                        &uri,
                                        None,
                                    )
                                    .await
                                    {
                                        Ok(app) => app,
                                        Err(error) => return error.into_response(),
                                    };
                                    match stats(axum::extract::State(handler), axum::Extension(app))
                                        .await
                                    {
                                        Ok(response) => response.into_response(),
                                        Err(error) => error.into_response(),
                                    }
                                }
                            }
                        },
                    ),
                );
            }
            #[cfg(not(feature = "ably-compat"))]
            {
                router = router.route("/stats", operator_stats_route(&self.handler));
            }
        }

        router = router
            .layer(DefaultBodyLimit::max(body_limit_bytes))
            .layer(cors);

        // Return plain text 404 for unmatched routes.
        // Without this, Axum returns an empty-body 404 which nginx may serve as a file download.
        router = router.fallback(fallback_404);

        #[cfg(feature = "opentelemetry")]
        if self.config.opentelemetry.enabled && self.config.opentelemetry.traces_enabled {
            router = router.layer(axum_middleware::from_fn(
                crate::telemetry::trace_http_request,
            ));
        }

        router.with_state(self.handler.clone())
    }

    pub(crate) fn configure_metrics_routes(&self) -> Router {
        metrics_listener_router(&self.handler, self.config.http_api.usage_enabled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use sockudo_rate_limiter::memory_limiter::MemoryRateLimiter;
    use tower::ServiceExt;

    async fn ok_handler() -> StatusCode {
        StatusCode::OK
    }

    #[cfg(feature = "ably-compat")]
    async fn ably_error_handler() -> impl IntoResponse {
        (
            StatusCode::BAD_REQUEST,
            [
                (HeaderName::from_static("x-ably-errorcode"), "40000"),
                (
                    HeaderName::from_static("x-ably-errormessage"),
                    "invalid request",
                ),
                (HeaderName::from_static("link"), "<./next>; rel=\"next\""),
            ],
        )
    }

    fn scoped_test_router() -> Router {
        let api_layer = SockudoServer::build_rate_limit_layer(
            Arc::new(MemoryRateLimiter::new(1, 60)),
            "api",
            0,
            "api_rate_limit",
            None,
        );
        let websocket_layer = SockudoServer::build_rate_limit_layer(
            Arc::new(MemoryRateLimiter::new(1, 60)),
            "websocket_connect",
            0,
            "websocket_rate_limit",
            None,
        );

        Router::new()
            .merge(
                Router::new()
                    .route("/app/{appKey}", get(ok_handler))
                    .layer(websocket_layer),
            )
            .merge(
                Router::new()
                    .route("/apps/{appId}/events", post(ok_handler))
                    .layer(api_layer),
            )
    }

    #[cfg(feature = "ably-compat")]
    #[test]
    fn authenticated_stats_requests_use_the_ably_handler() {
        let query = sockudo_ably_compat::AblyStatsQuery::default();
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::ACCEPT,
            HeaderValue::from_static("application/x-msgpack"),
        );
        assert!(!is_ably_stats_request(&query, &headers));

        headers.insert(
            axum::http::header::AUTHORIZATION,
            HeaderValue::from_static("Basic ZGVtbzprZXk="),
        );
        assert!(is_ably_stats_request(&query, &headers));

        headers.remove(axum::http::header::AUTHORIZATION);
        let key_query = sockudo_ably_compat::AblyStatsQuery {
            key: Some("demo:key".to_string()),
            ..Default::default()
        };
        assert!(is_ably_stats_request(&key_query, &headers));

        let token_query = sockudo_ably_compat::AblyStatsQuery {
            access_token: Some("token".to_string()),
            ..Default::default()
        };
        assert!(is_ably_stats_request(&token_query, &headers));
    }

    #[tokio::test]
    async fn websocket_rate_limit_is_scoped_to_websocket_routes() {
        let app = scoped_test_router();

        let ws_request = Request::builder()
            .method("GET")
            .uri("/app/demo-key")
            .header("x-real-ip", "127.0.0.1")
            .body(Body::empty())
            .unwrap();
        let ws_response = app.clone().oneshot(ws_request).await.unwrap();
        assert_eq!(ws_response.status(), StatusCode::OK);

        let api_request = Request::builder()
            .method("POST")
            .uri("/apps/demo/events")
            .header("x-real-ip", "127.0.0.1")
            .body(Body::empty())
            .unwrap();
        let api_response = app.clone().oneshot(api_request).await.unwrap();
        assert_eq!(api_response.status(), StatusCode::OK);

        let second_ws_request = Request::builder()
            .method("GET")
            .uri("/app/demo-key")
            .header("x-real-ip", "127.0.0.1")
            .body(Body::empty())
            .unwrap();
        let second_ws_response = app.oneshot(second_ws_request).await.unwrap();
        assert_eq!(second_ws_response.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    #[tokio::test]
    async fn api_rate_limit_is_scoped_to_api_routes() {
        let app = scoped_test_router();

        let api_request = Request::builder()
            .method("POST")
            .uri("/apps/demo/events")
            .header("x-real-ip", "127.0.0.1")
            .body(Body::empty())
            .unwrap();
        let api_response = app.clone().oneshot(api_request).await.unwrap();
        assert_eq!(api_response.status(), StatusCode::OK);

        let ws_request = Request::builder()
            .method("GET")
            .uri("/app/demo-key")
            .header("x-real-ip", "127.0.0.1")
            .body(Body::empty())
            .unwrap();
        let ws_response = app.clone().oneshot(ws_request).await.unwrap();
        assert_eq!(ws_response.status(), StatusCode::OK);

        let second_api_request = Request::builder()
            .method("POST")
            .uri("/apps/demo/events")
            .header("x-real-ip", "127.0.0.1")
            .body(Body::empty())
            .unwrap();
        let second_api_response = app.oneshot(second_api_request).await.unwrap();
        assert_eq!(second_api_response.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    #[cfg(feature = "ably-compat")]
    #[tokio::test]
    async fn cors_exposes_ably_error_headers_to_browser_clients() {
        let app = Router::new()
            .route("/error", get(ably_error_handler))
            .layer(expose_ably_error_headers(CorsLayer::new().allow_origin(
                AllowOrigin::exact(HeaderValue::from_static("https://client.example")),
            )));

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/error")
                    .header("origin", "https://client.example")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let exposed = response
            .headers()
            .get("access-control-expose-headers")
            .and_then(|value| value.to_str().ok())
            .expect("Ably error headers must be browser-visible")
            .to_ascii_lowercase();
        assert!(exposed.contains("x-ably-errorcode"));
        assert!(exposed.contains("x-ably-errormessage"));
        assert!(exposed.contains("link"));
    }
}
