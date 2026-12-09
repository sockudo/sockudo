#[cfg(all(feature = "push", feature = "push-apns"))]
use super::push::create_apns_channel_manager;
#[cfg(all(feature = "push", feature = "monolith"))]
use super::push::workers::start_push_monolith_workers;
#[cfg(feature = "push")]
use super::push::{PushAdmissionSnapshot, create_push_queue, create_push_store};
use super::{MetricsFactory, ServerState, SockudoServer};
use crate::cleanup::multi_worker::MultiWorkerCleanupSystem;
use crate::cleanup::{CleanupSender, PresenceCleanupContext};
use crate::history::create_history_store;
#[cfg(feature = "versioned-messages")]
use crate::history::{create_annotation_store, create_version_store};
use crate::presence_history::create_presence_history_store;
use sockudo_adapter::ConnectionHandler;
use sockudo_adapter::factory::AdapterFactory;
use sockudo_adapter::presence::PresenceManager;
use sockudo_app::AppManagerFactory;
use sockudo_cache::CacheManagerFactory;
use sockudo_core::auth::AuthValidator;
use sockudo_core::error::{Error, Result};
#[cfg(feature = "ably-compat")]
use sockudo_core::options::CacheDriver;
use sockudo_core::options::{AdapterDriver, DeltaCoordinationBackend, QueueDriver, ServerOptions};
use sockudo_queue::QueueManagerFactory;
use sockudo_rate_limiter::factory::RateLimiterFactory;
use sockudo_webhook::integration::QueueManager;
use sockudo_webhook::{BatchingConfig, WebhookConfig, WebhookIntegration};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
#[cfg(feature = "delta")]
use std::time::Duration;
use tracing::{error, info, warn};

fn resolve_delta_coordination_backend(config: &ServerOptions) -> DeltaCoordinationBackend {
    match config.delta_compression.coordination_backend {
        DeltaCoordinationBackend::Auto => match config.adapter.driver {
            AdapterDriver::Redis => DeltaCoordinationBackend::Redis,
            AdapterDriver::RedisCluster => DeltaCoordinationBackend::RedisCluster,
            AdapterDriver::Nats => DeltaCoordinationBackend::Nats,
            _ => DeltaCoordinationBackend::None,
        },
        ref backend => backend.clone(),
    }
}

/// Resolves the Redis Cluster seed URLs for the queue manager.
///
/// Precedence (mirrors the horizontal adapter's unified Redis Cluster
/// configuration convention):
/// 1. Explicit `queue.redis_cluster.nodes` — normalized with the shared
///    cluster auth/TLS options so embedded credentials/TLS still apply.
/// 2. `database.redis.cluster` (via `cluster_node_urls()`) when the queue
///    nodes are empty but the database cluster is configured. This returns
///    auth/TLS-normalized `rediss://user:pass@host:port` seeds.
/// 3. Localhost dev fallback (`redis://127.0.0.1:6379`) when neither is set,
///    preserving the historical default single-node behavior.
fn resolve_redis_cluster_queue_nodes(config: &ServerOptions) -> Vec<String> {
    if !config.queue.redis_cluster.nodes.is_empty() {
        return config
            .database
            .redis
            .normalize_cluster_seed_urls(&config.queue.redis_cluster.nodes);
    }
    if config.database.redis.has_cluster_nodes() {
        return config.database.redis.cluster_node_urls();
    }
    vec!["redis://127.0.0.1:6379".to_string()]
}

impl SockudoServer {
    pub(crate) async fn new(config: ServerOptions) -> Result<Self> {
        Box::pin(Self::new_inner(config, None)).await
    }

    #[cfg(test)]
    async fn new_with_queue_manager(
        config: ServerOptions,
        queue_manager: Arc<QueueManager>,
    ) -> Result<Self> {
        Box::pin(Self::new_inner(config, Some(queue_manager))).await
    }

    async fn new_inner(
        config: ServerOptions,
        queue_manager_override: Option<Arc<QueueManager>>,
    ) -> Result<Self> {
        let debug_enabled = config.debug;
        info!(debug = debug_enabled, "initializing sockudo server");

        let cache_manager =
            CacheManagerFactory::create(&config.cache, &config.database.redis).await?;
        info!(cache_driver = ?config.cache.driver, "cache manager initialized");

        let app_manager = AppManagerFactory::create(
            &config.app_manager,
            &config.database,
            &config.database_pooling,
            cache_manager.clone(),
        )
        .await?;
        info!(
            app_manager = ?config.app_manager.driver,
            cache_enabled = config.app_manager.cache.enabled,
            "app manager initialized"
        );

        let (connection_manager, typed_adapter) = AdapterFactory::create_with_typed(
            &config.adapter,
            &config.database,
            config.server_role.is_api(),
        )
        .await?;
        let local_adapter = Some(typed_adapter.local_adapter());

        info!(adapter = ?config.adapter.driver, "adapter initialized");

        // Set up dead node cleanup event bus for horizontal adapters (only if cluster health is enabled)
        let dead_node_event_receiver = if config.adapter.cluster_health.enabled {
            let receiver_opt = connection_manager.configure_dead_node_events();

            if receiver_opt.is_some() {
                info!(adapter = ?config.adapter.driver, "dead node cleanup event bus configured");
            } else {
                info!(adapter = ?config.adapter.driver, "dead node cleanup event bus not required");
            }

            receiver_opt
        } else {
            info!("cluster health disabled");
            None
        };

        let auth_validator = Arc::new(AuthValidator::new(app_manager.clone()));

        let export_metrics_to_opentelemetry = cfg!(feature = "opentelemetry")
            && config.opentelemetry.enabled
            && config.opentelemetry.metrics_enabled;
        let metrics = if config.metrics.enabled || export_metrics_to_opentelemetry {
            info!(metrics_driver = ?config.metrics.driver, "initializing metrics");
            match MetricsFactory::create(
                config.metrics.driver.as_ref(),
                config.metrics.port,
                Some(&config.metrics.prometheus.prefix),
                config
                    .metrics
                    .tcp_exporter
                    .enabled
                    .then(|| sockudo_metrics::TcpExporterOptions {
                        host: config.metrics.tcp_exporter.host.clone(),
                        port: config.metrics.tcp_exporter.port,
                        buffer_size: config.metrics.tcp_exporter.buffer_size,
                    }),
                export_metrics_to_opentelemetry,
            )
            .await
            {
                Some(metrics_driver) => {
                    info!(metrics_driver = ?config.metrics.driver, "metrics driver initialized");
                    Some(metrics_driver)
                }
                None => {
                    warn!(metrics_driver = ?config.metrics.driver, "metrics driver initialization failed");
                    None
                }
            }
        } else {
            info!("metrics disabled");
            None
        };

        let http_api_rate_limiter_instance = if config.rate_limiter.enabled {
            RateLimiterFactory::create_api(&config.rate_limiter, &config.database.redis)
                .await
                .unwrap_or_else(|e| {
                    error!(error = %e, limiter = "http_api", "rate limiter initialization failed, using permissive limiter");
                    Arc::new(sockudo_rate_limiter::memory_limiter::MemoryRateLimiter::new(
                        u32::MAX, 1,
                    ))
                })
        } else {
            info!(
                limiter = "http_api",
                "rate limiting disabled, using permissive limiter"
            );
            Arc::new(sockudo_rate_limiter::memory_limiter::MemoryRateLimiter::new(u32::MAX, 1))
        };
        info!(
            limiter = "http_api",
            enabled = config.rate_limiter.enabled,
            driver = ?config.rate_limiter.driver,
            "rate limiter initialized"
        );

        let websocket_rate_limiter_instance = if config.rate_limiter.enabled {
            RateLimiterFactory::create_websocket(&config.rate_limiter, &config.database.redis)
                .await
                .unwrap_or_else(|e| {
                    error!(error = %e, limiter = "websocket", "rate limiter initialization failed, using permissive limiter");
                    Arc::new(sockudo_rate_limiter::memory_limiter::MemoryRateLimiter::new(
                        u32::MAX, 1,
                    ))
                })
        } else {
            info!(
                limiter = "websocket",
                "rate limiting disabled, using permissive limiter"
            );
            Arc::new(sockudo_rate_limiter::memory_limiter::MemoryRateLimiter::new(u32::MAX, 1))
        };
        info!(
            limiter = "websocket",
            enabled = config.rate_limiter.enabled,
            driver = ?config.rate_limiter.driver,
            "rate limiter initialized"
        );

        let app_api_rate_limiter_instance = if config.rate_limiter.enabled {
            match RateLimiterFactory::create_app_api(&config.rate_limiter, &config.database.redis)
                .await
            {
                Ok(limiter) => {
                    info!(
                        limiter = "app_api",
                        driver = ?config.rate_limiter.driver,
                        "rate limiter initialized"
                    );
                    Some(limiter)
                }
                Err(e) => {
                    error!(error = %e, limiter = "app_api", "rate limiter initialization failed, per-app API limits not enforced");
                    None
                }
            }
        } else {
            info!(
                limiter = "app_api",
                "rate limiting disabled, per-app API limits not enforced"
            );
            None
        };

        #[cfg(feature = "push")]
        let push_acceptance_rps = std::env::var("PUSH_ACCEPTANCE_RATE_LIMIT")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(config.push.default_quotas.acceptance_rps);

        #[cfg(feature = "push")]
        let push_acceptance_rate_limiter_instance = if config.rate_limiter.enabled
            && push_acceptance_rps > 0
        {
            let limit = push_acceptance_rps.min(u64::from(u32::MAX)) as u32;
            RateLimiterFactory::create_push_acceptance(
                &config.rate_limiter,
                limit,
                1,
                &config.database.redis,
            )
            .await
            .unwrap_or_else(|e| {
                error!(error = %e, limiter = "push_acceptance", "rate limiter initialization failed, using permissive limiter");
                Arc::new(sockudo_rate_limiter::memory_limiter::MemoryRateLimiter::new(
                    u32::MAX,
                    1,
                ))
            })
        } else {
            info!(
                limiter = "push_acceptance",
                "rate limiting disabled, using permissive limiter"
            );
            Arc::new(sockudo_rate_limiter::memory_limiter::MemoryRateLimiter::new(u32::MAX, 1))
        };
        #[cfg(feature = "push")]
        info!(
            limiter = "push_acceptance",
            enabled = config.rate_limiter.enabled && push_acceptance_rps > 0,
            driver = ?config.rate_limiter.driver,
            limit_per_second = push_acceptance_rps,
            "rate limiter initialized"
        );

        let owned_default_queue_redis_url: String;
        let queue_redis_url_arg: Option<&str>;

        if let Some(url_override) = config.queue.redis.url_override.as_ref() {
            queue_redis_url_arg = Some(url_override.as_str());
        } else {
            owned_default_queue_redis_url = config.database.redis.to_url();
            queue_redis_url_arg = Some(&owned_default_queue_redis_url);
        }

        let queue_manager_opt = match queue_manager_override {
            Some(queue_manager) => Some(queue_manager),
            None => match config.queue.driver {
                QueueDriver::Sqs => {
                    match QueueManagerFactory::create_sqs_with_reliability(
                        config.queue.sqs.clone(),
                        config.queue.reliability.clone(),
                    )
                    .await
                    {
                        Ok(queue_driver_impl) => {
                            info!(queue_driver = "sqs", "queue manager initialized");
                            Some(Arc::new(QueueManager::new(queue_driver_impl)))
                        }
                        Err(e) => {
                            warn!(queue_driver = "sqs", error = %e, "queue manager initialization failed, queues disabled");
                            None
                        }
                    }
                }
                QueueDriver::Sns => {
                    match QueueManagerFactory::create_sns_with_reliability(
                        config.queue.sns.clone(),
                        config.queue.reliability.clone(),
                    )
                    .await
                    {
                        Ok(queue_driver_impl) => {
                            info!(queue_driver = "sns", "queue manager initialized");
                            Some(Arc::new(QueueManager::new(queue_driver_impl)))
                        }
                        Err(e) => {
                            warn!(queue_driver = "sns", error = %e, "queue manager initialization failed, queues disabled");
                            None
                        }
                    }
                }
                QueueDriver::Nats => {
                    match QueueManagerFactory::create_nats_with_reliability(
                        config.queue.nats.clone(),
                        config.queue.reliability.clone(),
                    )
                    .await
                    {
                        Ok(queue_driver_impl) => {
                            info!(queue_driver = "nats", "queue manager initialized");
                            Some(Arc::new(QueueManager::new(queue_driver_impl)))
                        }
                        Err(e) => {
                            warn!(queue_driver = "nats", error = %e, "queue manager initialization failed, queues disabled");
                            None
                        }
                    }
                }
                QueueDriver::RabbitMq => {
                    match QueueManagerFactory::create_rabbitmq_with_reliability(
                        config.queue.rabbitmq.clone(),
                        config.queue.reliability.clone(),
                    )
                    .await
                    {
                        Ok(queue_driver_impl) => {
                            info!(queue_driver = "rabbitmq", "queue manager initialized");
                            Some(Arc::new(QueueManager::new(queue_driver_impl)))
                        }
                        Err(e) => {
                            warn!(queue_driver = "rabbitmq", error = %e, "queue manager initialization failed, queues disabled");
                            None
                        }
                    }
                }
                QueueDriver::Kafka => {
                    match QueueManagerFactory::create_kafka_with_reliability(
                        config.queue.kafka.clone(),
                        config.queue.reliability.clone(),
                    )
                    .await
                    {
                        Ok(queue_driver_impl) => {
                            info!(queue_driver = "kafka", "queue manager initialized");
                            Some(Arc::new(QueueManager::new(queue_driver_impl)))
                        }
                        Err(e) => {
                            warn!(queue_driver = "kafka", error = %e, "queue manager initialization failed, queues disabled");
                            None
                        }
                    }
                }
                QueueDriver::Iggy => {
                    match QueueManagerFactory::create_iggy_with_reliability(
                        config.queue.iggy.clone(),
                        config.queue.reliability.clone(),
                    )
                    .await
                    {
                        Ok(queue_driver_impl) => {
                            info!(queue_driver = "iggy", "queue manager initialized");
                            Some(Arc::new(QueueManager::new(queue_driver_impl)))
                        }
                        Err(e) => {
                            warn!(queue_driver = "iggy", error = %e, "queue manager initialization failed, queues disabled");
                            None
                        }
                    }
                }
                QueueDriver::Pulsar => {
                    match QueueManagerFactory::create_pulsar_with_reliability(
                        config.queue.pulsar.clone(),
                        config.queue.reliability.clone(),
                    )
                    .await
                    {
                        Ok(queue_driver_impl) => {
                            info!(queue_driver = "pulsar", "queue manager initialized");
                            Some(Arc::new(QueueManager::new(queue_driver_impl)))
                        }
                        Err(e) => {
                            warn!(queue_driver = "pulsar", error = %e, "queue manager initialization failed, queues disabled");
                            None
                        }
                    }
                }
                QueueDriver::GooglePubSub => {
                    match QueueManagerFactory::create_google_pubsub_with_reliability(
                        config.queue.google_pubsub.clone(),
                        config.queue.reliability.clone(),
                    )
                    .await
                    {
                        Ok(queue_driver_impl) => {
                            info!(queue_driver = "google_pubsub", "queue manager initialized");
                            Some(Arc::new(QueueManager::new(queue_driver_impl)))
                        }
                        Err(e) => {
                            warn!(queue_driver = "google_pubsub", error = %e, "queue manager initialization failed, queues disabled");
                            None
                        }
                    }
                }
                QueueDriver::None => {
                    info!(queue_driver = "none", "queue manager disabled");
                    None
                }
                QueueDriver::Redis | QueueDriver::RedisCluster | QueueDriver::Memory => {
                    let (
                        queue_redis_url_or_nodes,
                        queue_prefix,
                        queue_concurrency,
                        queue_response_timeout_ms,
                    ) = match config.queue.driver {
                        QueueDriver::Redis => {
                            let owned_default_queue_redis_url: String;
                            let queue_redis_url_arg: Option<&str>;

                            if let Some(url_override) = config.queue.redis.url_override.as_ref() {
                                queue_redis_url_arg = Some(url_override.as_str());
                            } else {
                                owned_default_queue_redis_url = config.database.redis.to_url();
                                queue_redis_url_arg = Some(&owned_default_queue_redis_url);
                            }

                            (
                                queue_redis_url_arg.map(|s| s.to_string()),
                                config
                                    .queue
                                    .redis
                                    .prefix
                                    .as_deref()
                                    .unwrap_or("sockudo_queue:"),
                                config.queue.redis.concurrency as usize,
                                Some(config.queue.redis.response_timeout_ms),
                            )
                        }
                        QueueDriver::RedisCluster => {
                            let cluster_nodes = resolve_redis_cluster_queue_nodes(&config);

                            let nodes_str = cluster_nodes.join(",");

                            (
                                Some(nodes_str),
                                config
                                    .queue
                                    .redis_cluster
                                    .prefix
                                    .as_deref()
                                    .unwrap_or("sockudo_queue:"),
                                config.queue.redis_cluster.concurrency as usize,
                                Some(config.queue.redis_cluster.request_timeout_ms),
                            )
                        }
                        _ => (None, "sockudo_queue:", 5, None),
                    };

                    let queue_sentinel = match config.queue.driver {
                        QueueDriver::Redis if config.queue.redis.url_override.is_none() => {
                            config.database.redis.sentinel_spec()
                        }
                        _ => None,
                    };

                    match QueueManagerFactory::create_with_redis_connection_options(
                        config.queue.driver.as_ref(),
                        queue_redis_url_or_nodes.as_deref(),
                        Some(queue_prefix),
                        Some(queue_concurrency),
                        queue_response_timeout_ms,
                        config.queue.reliability.clone(),
                        queue_sentinel,
                        config.database.redis.master_tls.clone(),
                    )
                    .await
                    {
                        Ok(queue_driver_impl) => {
                            info!(queue_driver = ?config.queue.driver, "queue manager initialized");
                            Some(Arc::new(QueueManager::new(queue_driver_impl)))
                        }
                        Err(e) => {
                            warn!(
                                queue_driver = ?config.queue.driver,
                                error = %e,
                                "queue manager initialization failed, queues disabled"
                            );
                            None
                        }
                    }
                }
            },
        };

        let webhook_config_for_integration = WebhookConfig {
            enabled: queue_manager_opt.is_some(),
            batching: BatchingConfig {
                enabled: config.webhooks.batching.enabled,
                duration: config.webhooks.batching.duration,
                size: config.webhooks.batching.size,
            },
            retry: config.webhooks.retry.clone(),
            request_timeout_ms: config.webhooks.request_timeout_ms,
            process_id: config.instance.process_id.clone(),
            debug: config.debug,
        };

        let webhook_integration = match WebhookIntegration::new_deferred(
            webhook_config_for_integration,
            app_manager.clone(),
            queue_manager_opt.clone(),
        )
        .await
        {
            Ok(integration) => {
                if integration.is_enabled() {
                    info!(
                        enabled = true,
                        queue_enabled = true,
                        "webhook integration initialized"
                    );
                } else if queue_manager_opt.is_none() {
                    info!(
                        enabled = false,
                        queue_enabled = false,
                        "webhook integration disabled"
                    );
                } else {
                    info!(
                        enabled = false,
                        queue_enabled = true,
                        "webhook integration initialized"
                    );
                }
                Arc::new(integration)
            }
            // Reached only with `require_redrive_policy = true` (or another invalid
            // config): fail the rollout instead of silently disabling webhooks.
            Err(error @ Error::Config(_)) => {
                error!(
                    error = %error,
                    "webhook queue does not meet required delivery guarantees"
                );
                return Err(error);
            }
            Err(e) => {
                warn!(error = %e, "webhook integration initialization failed, using disabled instance");
                let disabled_config = WebhookConfig {
                    enabled: false,
                    ..Default::default()
                };
                Arc::new(
                    WebhookIntegration::new_deferred(disabled_config, app_manager.clone(), None)
                        .await?,
                )
            }
        };

        let history_store = create_history_store(
            &config.history,
            &config.database,
            &config.database_pooling,
            metrics.clone(),
            Some(cache_manager.clone()),
        )
        .await?;

        let presence_history_store = create_presence_history_store(
            &config.presence_history,
            config.history.enabled,
            Some(history_store.clone()),
            metrics.clone(),
        )
        .await;

        #[cfg(feature = "versioned-messages")]
        let annotation_store: Arc<
            dyn sockudo_core::annotations::AnnotationStore + Send + Sync,
        > = if config.annotations.enabled {
            create_annotation_store(
                &config.versioned_messages,
                &config.history,
                &config.database,
                &config.database_pooling,
            )
            .await?
        } else {
            Arc::new(sockudo_core::annotations::NoopAnnotationStore)
        };
        #[cfg(feature = "versioned-messages")]
        if config.annotations.enabled && config.versioned_messages.retention_window_seconds > 0 {
            let purge_store = Arc::clone(&annotation_store);
            let retention_ms =
                (config.versioned_messages.retention_window_seconds as i64).saturating_mul(1_000);
            let interval = std::time::Duration::from_secs(
                config.versioned_messages.purge_interval_seconds.max(10),
            );
            let batch_size = config.versioned_messages.purge_batch_size.max(1);
            let max_per_tick = config.versioned_messages.max_purge_per_tick;
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    ticker.tick().await;
                    let cutoff = sockudo_core::history::now_ms().saturating_sub(retention_ms);
                    let mut total = 0_u64;
                    let mut cleanup_backlog = false;
                    loop {
                        match purge_store.purge_before(cutoff, batch_size).await {
                            Ok((deleted, has_more)) => {
                                total = total.saturating_add(deleted);
                                cleanup_backlog = has_more;
                                if !has_more || total >= max_per_tick as u64 {
                                    break;
                                }
                            }
                            Err(error) => {
                                tracing::warn!(
                                    error = %error,
                                    "annotation store purge failed"
                                );
                                break;
                            }
                        }
                    }
                    if total > 0 {
                        tracing::debug!(deleted = total, "annotation store purge tick complete");
                    }
                    if cleanup_backlog {
                        tracing::warn!(
                            deleted = total,
                            max_per_tick,
                            "annotation cleanup backlog remains after the bounded purge tick"
                        );
                    }
                }
            });
        }

        // Initialize cleanup queue if enabled
        let cleanup_config = config.cleanup.clone();
        let presence_manager = Arc::new(PresenceManager::new());

        // Validate cleanup configuration
        if let Err(e) = cleanup_config.validate() {
            error!(error = %e, "cleanup configuration invalid");
            return Err(Error::Internal(format!(
                "Invalid cleanup configuration: {}",
                e
            )));
        }

        let (cleanup_queue, cleanup_worker_handles, cleanup_cancellation) =
            if !config.server_role.is_api() && cleanup_config.async_enabled {
                let presence_cleanup = PresenceCleanupContext {
                    history_store: Arc::clone(&presence_history_store),
                    history_config: config.presence_history.clone(),
                    manager: Arc::clone(&presence_manager),
                };
                let multi_worker_system = MultiWorkerCleanupSystem::new(
                    connection_manager.clone(),
                    app_manager.clone(),
                    Some(webhook_integration.clone()),
                    presence_cleanup,
                    cleanup_config.clone(),
                    metrics.clone(),
                );

                let cleanup_sender =
                    if let Some(direct_sender) = multi_worker_system.get_direct_sender() {
                        info!(cleanup_mode = "direct", "cleanup sender initialized");
                        CleanupSender::Direct(direct_sender)
                    } else {
                        info!(cleanup_mode = "multi_worker", "cleanup sender initialized");
                        CleanupSender::Multi(multi_worker_system.get_sender())
                    };

                let cancellation = multi_worker_system.cancellation_token();
                let worker_handles = multi_worker_system.get_worker_handles();

                info!("multi-worker cleanup system initialized");
                (Some(cleanup_sender), worker_handles, cancellation)
            } else {
                (None, Vec::new(), tokio_util::sync::CancellationToken::new())
            };

        // Initialize delta compression manager
        #[cfg(feature = "delta")]
        let delta_compression_manager = {
            let algorithm = match config.delta_compression.algorithm.as_str() {
                "xdelta3" => sockudo_delta::DeltaAlgorithm::Xdelta3,
                _ => sockudo_delta::DeltaAlgorithm::Fossil,
            };

            let delta_config = sockudo_delta::DeltaCompressionConfig {
                enabled: config.delta_compression.enabled,
                algorithm,
                full_message_interval: config.delta_compression.full_message_interval,
                min_message_size: config.delta_compression.min_message_size,
                max_state_age: Duration::from_secs(config.delta_compression.max_state_age_secs),
                max_channel_states_per_socket: config
                    .delta_compression
                    .max_channel_states_per_socket,
                min_compression_ratio: 0.9,
                max_conflation_states_per_channel: config
                    .delta_compression
                    .max_conflation_states_per_channel,
                conflation_key_path: config.delta_compression.conflation_key_path.clone(),
                cluster_coordination: config.delta_compression.cluster_coordination,
                omit_delta_algorithm: config.delta_compression.omit_delta_algorithm,
            };
            let delta_compression_manager =
                sockudo_delta::DeltaCompressionManager::new(delta_config);

            // Setup cluster coordination if enabled and adapter supports it
            let delta_compression_manager = {
                #[allow(unused_mut)]
                let mut manager = delta_compression_manager;

                if config.delta_compression.cluster_coordination {
                    let coordination_backend = resolve_delta_coordination_backend(&config);

                    match coordination_backend {
                        #[cfg(feature = "redis")]
                        DeltaCoordinationBackend::Redis => {
                            let redis_url = config.database.redis.to_url();
                            match sockudo_delta::coordination::RedisClusterCoordinator::new_with_connection_options(
                                &redis_url,
                                config.database.redis.sentinel_spec(),
                                config.database.redis.master_tls.clone(),
                                Some(&config.database.redis.key_prefix),
                            )
                            .await
                            {
                                Ok(coordinator) => {
                                    info!(
                                        coordination_backend = "redis",
                                        "delta compression cluster coordination enabled"
                                    );
                                    manager.set_cluster_coordinator(Arc::new(coordinator));
                                }
                                Err(e) => {
                                    warn!(coordination_backend = "redis", error = %e, "delta coordination initialization failed, using node-local state");
                                }
                            }
                        }
                        #[cfg(feature = "redis")]
                        DeltaCoordinationBackend::RedisCluster => {
                            let nodes = config.database.redis.cluster_node_urls();
                            match sockudo_delta::coordination::RedisClusterCoordinator::new_cluster_with_tls(
                                nodes,
                                config.database.redis.cluster_tls_options(),
                                Some(&config.database.redis.key_prefix),
                            )
                            .await
                            {
                                Ok(coordinator) => {
                                    info!(
                                        coordination_backend = "redis_cluster",
                                        "delta compression cluster coordination enabled"
                                    );
                                    manager.set_cluster_coordinator(Arc::new(coordinator));
                                }
                                Err(e) => {
                                    warn!(coordination_backend = "redis_cluster", error = %e, "delta coordination initialization failed, using node-local state");
                                }
                            }
                        }
                        #[cfg(feature = "nats")]
                        DeltaCoordinationBackend::Nats => {
                            let nats_servers = config.adapter.nats.servers.clone();

                            match sockudo_delta::coordination::NatsClusterCoordinator::new(
                                nats_servers,
                                Some(&config.adapter.nats.prefix),
                            )
                            .await
                            {
                                Ok(coordinator) => {
                                    info!(
                                        coordination_backend = "nats",
                                        "delta compression cluster coordination enabled"
                                    );
                                    manager.set_cluster_coordinator(Arc::new(coordinator));
                                }
                                Err(e) => {
                                    warn!(coordination_backend = "nats", error = %e, "delta coordination initialization failed, using node-local state");
                                }
                            }
                        }
                        DeltaCoordinationBackend::None => {
                            info!(
                                coordination_backend = "none",
                                "delta compression cluster coordination disabled"
                            );
                        }
                        #[allow(unreachable_patterns)]
                        other => {
                            warn!(coordination_backend = ?other, "delta coordination backend unavailable, using node-local state");
                        }
                    }
                }

                Arc::new(manager)
            };

            // Start background cleanup task for delta compression state management
            delta_compression_manager.start_cleanup_task().await;
            delta_compression_manager
        };

        // Set cache manager for cross-region idempotency deduplication on horizontal adapters
        if config.idempotency.enabled {
            typed_adapter.set_cache_manager(cache_manager.clone(), config.idempotency.ttl_seconds);
            info!(
                adapter = ?config.adapter.driver,
                ttl_seconds = config.idempotency.ttl_seconds,
                "cross-region idempotency configured"
            );
        }

        #[cfg(feature = "push")]
        let push_store = create_push_store(&config).await?;
        #[cfg(all(feature = "push", not(feature = "push-apns")))]
        if config.push.apns.live_activities_enabled {
            return Err(Error::Internal(
                "APNs Live Activities require the push-apns build feature".to_owned(),
            ));
        }
        #[cfg(feature = "push")]
        let push_admission =
            Arc::new(PushAdmissionSnapshot::from_config(&config, &push_store).await);
        #[cfg(feature = "push")]
        let push_queue = create_push_queue(&config, queue_manager_opt.clone(), &push_admission)?;
        #[cfg(all(feature = "push", feature = "push-apns"))]
        let apns_channel_manager = create_apns_channel_manager(&config, &push_store).await?;
        #[cfg(all(feature = "push", feature = "monolith"))]
        let push_worker_handles = start_push_monolith_workers(
            &config,
            push_store.clone(),
            push_queue.clone(),
            app_manager.clone(),
        );

        let state = ServerState {
            app_manager: app_manager.clone(),
            connection_manager: connection_manager.clone(),
            local_adapter: local_adapter.clone(),
            auth_validator,
            cache_manager,
            queue_manager: queue_manager_opt,
            webhooks_integration: webhook_integration.clone(),
            metrics: metrics.clone(),
            running: Arc::new(AtomicBool::new(true)),
            http_api_rate_limiter: Some(http_api_rate_limiter_instance.clone()),
            websocket_rate_limiter: Some(websocket_rate_limiter_instance.clone()),
            app_api_rate_limiter: app_api_rate_limiter_instance,
            #[cfg(feature = "push")]
            push_acceptance_rate_limiter: push_acceptance_rate_limiter_instance.clone(),
            debug_enabled,
            cleanup_queue,
            cleanup_worker_handles: tokio::sync::Mutex::new(cleanup_worker_handles),
            cleanup_cancellation,
            cleanup_config,
            #[cfg(feature = "delta")]
            delta_compression: delta_compression_manager.clone(),
            typed_adapter: typed_adapter.clone(),
            #[cfg(feature = "push")]
            push_store,
            #[cfg(feature = "push")]
            push_queue,
            #[cfg(feature = "push")]
            push_admission,
            #[cfg(all(feature = "push", feature = "push-apns"))]
            apns_channel_manager,
            #[cfg(all(feature = "push", feature = "monolith"))]
            push_worker_handles,
        };

        #[cfg(feature = "ably-compat")]
        let ably_presence_registry =
            Arc::new(sockudo_core::presence_registry::PresenceRegistry::default());

        #[cfg(feature = "ably-compat")]
        let ably_compat = Arc::new(sockudo_ably_compat::AblyCompatRuntime::new(
            sockudo_ably_compat::AblyCompatDependencies {
                config: config.ably_compat.clone(),
                // Process-local compatibility state must not share the bounded,
                // evictable application memory cache. Redis-backed deployments
                // use the cache as their cross-node coordination authority.
                cache: matches!(
                    config.cache.driver,
                    CacheDriver::Redis | CacheDriver::RedisCluster
                )
                .then(|| state.cache_manager.clone() as Arc<dyn sockudo_core::cache::CacheManager>),
                stats_cache: Some(
                    state.cache_manager.clone() as Arc<dyn sockudo_core::cache::CacheManager>
                ),
                presence_registry: Arc::clone(&ably_presence_registry),
                push_store: Some(state.push_store.clone()),
                push_queue: Some(state.push_queue.clone()),
                push_admission: Some(state.push_admission.clone()),
            },
        ));

        let mut builder = ConnectionHandler::builder(
            state.app_manager.clone(),
            state.connection_manager.clone(),
            state.cache_manager.clone(),
            config.clone(),
        )
        .webhook_integration(webhook_integration);

        // Spawn the periodic history purge worker for backends without native TTL
        // (PostgreSQL, MySQL, SurrealDB). DynamoDB and ScyllaDB use native TTL and
        // inherit the trait's default `purge_before` which returns `(0, false)`.
        if config.history.enabled && config.history.retention_window_seconds > 0 {
            let purge_store = history_store.clone();
            let retention_ms =
                (config.history.retention_window_seconds as i64).saturating_mul(1000);
            let interval =
                std::time::Duration::from_secs(config.history.purge_interval_seconds.max(10));
            let batch_size = config.history.purge_batch_size.max(1);
            let max_per_tick = config.history.max_purge_per_tick;

            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    ticker.tick().await;
                    let cutoff = sockudo_core::history::now_ms().saturating_sub(retention_ms);
                    let mut total: u64 = 0;
                    loop {
                        match purge_store.purge_before(cutoff, batch_size).await {
                            Ok((deleted, has_more)) => {
                                total = total.saturating_add(deleted);
                                if !has_more || total >= max_per_tick as u64 {
                                    break;
                                }
                            }
                            Err(e) => {
                                tracing::warn!(
                                    error = %e,
                                    "history store purge failed"
                                );
                                break;
                            }
                        }
                    }
                    if total > 0 {
                        tracing::debug!(deleted = total, "history store purge tick complete");
                    }
                }
            });
            info!(
                store = "history",
                retention_seconds = config.history.retention_window_seconds,
                interval_seconds = interval.as_secs(),
                "store purge worker started"
            );
        }

        // Only the message history path is wrapped: presence history and the
        // purge worker keep using the raw store.
        let history_store: Arc<dyn sockudo_core::history::HistoryStore + Send + Sync> =
            Arc::new(sockudo_core::history::RetentionWindowHistoryStore::new(
                history_store,
                state.app_manager.clone(),
                config.history.clone(),
            ));
        builder = builder.history_store(history_store);
        #[cfg(feature = "versioned-messages")]
        if config.versioned_messages.enabled {
            let version_store = create_version_store(
                &config.versioned_messages,
                &config.history,
                &config.database,
                &config.database_pooling,
            )
            .await?;
            let version_store: Arc<dyn sockudo_core::version_store::VersionStore + Send + Sync> =
                if config.ai_transport.enabled {
                    const AI_TRANSPORT_VERSION_SERIAL_LEASE_SIZE: u64 = 128;
                    Arc::new(sockudo_core::version_store::LeasedVersionStore::new(
                        version_store,
                        AI_TRANSPORT_VERSION_SERIAL_LEASE_SIZE,
                    ))
                } else {
                    version_store
                };

            // Spawn the periodic purge worker for backends without native TTL
            // (MySQL, PostgreSQL, SurrealDB, Memory). ScyllaDB and DynamoDB
            // inherit the trait's default `purge_before`, which returns
            // `(0, false)` — the worker ticks against them are effectively
            // free, so we keep the code path uniform.
            if config.versioned_messages.retention_window_seconds > 0 {
                let purge_store = version_store.clone();
                let retention_ms = (config.versioned_messages.retention_window_seconds as i64)
                    .saturating_mul(1000);
                let interval = std::time::Duration::from_secs(
                    config.versioned_messages.purge_interval_seconds.max(10),
                );
                let batch_size = config.versioned_messages.purge_batch_size.max(1);
                let max_per_tick = config.versioned_messages.max_purge_per_tick;

                tokio::spawn(async move {
                    let mut ticker = tokio::time::interval(interval);
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    loop {
                        ticker.tick().await;
                        let cutoff = sockudo_core::history::now_ms().saturating_sub(retention_ms);
                        let mut total: u64 = 0;
                        loop {
                            match purge_store.purge_before(cutoff, batch_size).await {
                                Ok((deleted, has_more)) => {
                                    total = total.saturating_add(deleted);
                                    if !has_more || total >= max_per_tick as u64 {
                                        break;
                                    }
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        error = %e,
                                        "version store purge failed"
                                    );
                                    break;
                                }
                            }
                        }
                        if total > 0 {
                            tracing::debug!(deleted = total, "version store purge tick complete");
                        }
                    }
                });
                info!(
                    store = "version",
                    retention_seconds = config.versioned_messages.retention_window_seconds,
                    interval_seconds = interval.as_secs(),
                    "store purge worker started"
                );
            }

            builder = builder.version_store(version_store);
        }
        builder = builder.presence_history_store(presence_history_store);
        builder = builder.presence_manager(presence_manager);
        #[cfg(feature = "versioned-messages")]
        {
            builder = builder.annotation_store(annotation_store);
        }
        #[cfg(feature = "ably-compat")]
        {
            builder = builder.presence_registry(ably_presence_registry);
        }

        if let Some(adapter) = state.local_adapter.clone() {
            builder = builder.local_adapter(adapter);
        }
        if let Some(m) = state.metrics.clone() {
            builder = builder.metrics(m);
        }
        if let Some(q) = state.cleanup_queue.clone() {
            builder = builder.cleanup_queue(q);
        }
        #[cfg(feature = "ably-compat")]
        {
            builder = builder.realtime_egress_tap(ably_compat.egress_tap());
        }

        #[cfg(feature = "delta")]
        {
            builder = builder.delta_compression(delta_compression_manager.clone());
        }

        builder = builder.running(Arc::clone(&state.running));
        let handler = Arc::new(builder.build());

        #[cfg(feature = "ably-compat")]
        ably_compat.bind_handler(&handler);

        // Start dead node cleanup event processing loop (only runs if cluster health is enabled).
        if !config.server_role.is_api()
            && let Some(event_receiver) = dead_node_event_receiver
        {
            let handler_clone = handler.clone();
            tokio::spawn(async move {
                info!("dead node cleanup event loop started");
                while let Ok(event) = event_receiver.recv().await {
                    if let Err(e) = handler_clone.handle_dead_node_cleanup(event).await {
                        error!(error = %e, "dead node cleanup event processing failed");
                    }
                }
                info!("dead node cleanup event loop stopped");
            });
        }

        // Start replay buffer eviction task (only when connection recovery is enabled).
        #[cfg(feature = "recovery")]
        if !config.server_role.is_api()
            && config.connection_recovery.enabled
            && let Some(replay_buf) = handler.replay_buffer().cloned()
        {
            let eviction_interval =
                std::time::Duration::from_secs(config.connection_recovery.buffer_ttl_seconds / 4);
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(eviction_interval);
                loop {
                    interval.tick().await;
                    replay_buf.evict_expired();
                }
            });

            // Parked resume positions (resume sent before its subscription) expire after a
            // fixed TTL; sweep them so idle sockets do not hold them until disconnect.
            let pending_handler = handler.clone();
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(std::time::Duration::from_secs(10));
                loop {
                    interval.tick().await;
                    pending_handler.evict_expired_pending_resumes().await;
                }
            });
            info!(
                interval_seconds = eviction_interval.as_secs(),
                "connection recovery replay eviction task started"
            );
        }

        // Close live connections of apps that were disabled or removed; the app
        // manager alone only rejects new connections.
        if !config.server_role.is_api()
            && config.app_manager.availability_check_interval_seconds > 0
        {
            let handler_clone = handler.clone();
            let interval = std::time::Duration::from_secs(
                config.app_manager.availability_check_interval_seconds,
            );
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    handler_clone.close_connections_of_unavailable_apps().await;
                }
            });
            info!(
                interval_seconds = interval.as_secs(),
                "app availability check task started"
            );
        }

        // Set metrics for adapters using TypedAdapter (lock-free configuration)
        if let Some(metrics_instance_arc) = &metrics {
            if let Err(e) = typed_adapter
                .set_metrics(metrics_instance_arc.clone())
                .await
            {
                warn!(adapter = ?config.adapter.driver, error = %e, "adapter metrics configuration failed");
            } else {
                info!(adapter = ?config.adapter.driver, "adapter metrics configured");
            }
        }

        // Set delta compression for adapters using TypedAdapter (lock-free configuration)
        #[cfg(feature = "delta")]
        {
            typed_adapter
                .set_delta_compression(delta_compression_manager.clone(), app_manager.clone())
                .await;
            info!(adapter = ?config.adapter.driver, "delta compression initialized");
        }

        // Set tag filtering enabled flag using TypedAdapter
        #[cfg(feature = "tag-filtering")]
        {
            typed_adapter.set_tag_filtering_enabled(config.tag_filtering.enabled);
            if config.tag_filtering.enabled {
                info!(adapter = ?config.adapter.driver, "tag filtering enabled");
            }

            // Set global enable_tags flag using TypedAdapter
            typed_adapter.set_enable_tags_globally(config.tag_filtering.enable_tags);
            info!(
                enable_tags = config.tag_filtering.enable_tags,
                "global tag setting configured"
            );
        }

        Ok(Self {
            config,
            state,
            handler,
            #[cfg(feature = "ably-compat")]
            ably_compat,
        })
    }

    pub(crate) async fn init(&self) -> Result<()> {
        info!("server init sequence started");
        self.state.app_manager.init().await?;

        // Initialize ConnectionManager (Adapter)
        self.state.connection_manager.init().await;

        // Register apps from configuration
        if !self.config.app_manager.array.apps.is_empty() {
            info!(
                apps_count = self.config.app_manager.array.apps.len(),
                "registering apps from configuration"
            );
            let apps_to_register = self.config.app_manager.array.apps.clone();
            for app in apps_to_register {
                info!(app_id = %app.id, "app registration started");
                match self.state.app_manager.find_by_id(&app.id).await {
                    Ok(Some(_existing_app)) => {
                        info!(app_id = %app.id, "app already exists, attempting update");
                        if let Err(update_err) =
                            self.state.app_manager.update_app(app.clone()).await
                        {
                            error!(app_id = %app.id, error = %update_err, "existing app update failed");
                        } else {
                            info!(app_id = %app.id, "app updated");
                        }
                    }
                    Ok(None) => match self.state.app_manager.create_app(app.clone()).await {
                        Ok(_) => info!(app_id = %app.id, "new app registered"),
                        Err(create_err) => {
                            error!(app_id = %app.id, error = %create_err, "new app registration failed")
                        }
                    },
                    Err(e) => {
                        error!(app_id = %app.id, error = %e, "app existence check failed, registration skipped");
                    }
                }
            }
        }

        // Log registered apps
        match self.state.app_manager.get_apps().await {
            Ok(apps) => {
                info!(apps_count = apps.len(), "registered apps summary");
                for app in apps {
                    if let Some(metrics) = &self.state.metrics {
                        metrics.init_connected_gauge(&app.id);
                    }
                    info!(app_id = %app.id, enabled = app.enabled, "registered app");
                }
            }
            Err(e) => warn!(error = %e, "registered apps retrieval failed"),
        }

        // Initialize Metrics
        if let Some(metrics) = &self.state.metrics
            && let Err(e) = metrics.init().await
        {
            warn!(error = %e, "metrics initialization failed");
        }

        // Start webhook consumers only after apps and metrics are initialized so
        // queued jobs never race ahead of config app registration.
        match self.state.webhooks_integration.start().await {
            Ok(()) => {}
            // Strict delivery guarantees (e.g. `require_redrive_policy = true`): fail
            // startup rather than running with webhooks silently disabled.
            Err(error @ Error::Config(_)) => {
                error!(
                    error = %error,
                    "webhook queue does not meet required delivery guarantees"
                );
                return Err(error);
            }
            // Deliberate degraded-mode parity with queue/rate-limiter/new() fallback:
            // transient broker start errors disable webhook enqueueing for this
            // process lifetime instead of crash-looping the realtime server.
            Err(e) => {
                warn!(
                    error = %e,
                    "webhook integration start failed, disabling webhooks for process lifetime"
                );
                self.state.webhooks_integration.disable_enqueue();
            }
        }
        info!("server init sequence completed");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::resolve_redis_cluster_queue_nodes;
    use sockudo_core::options::{
        ClusterNode, QueueConfig, RedisClusterConnection, RedisClusterQueueConfig, ServerOptions,
    };

    fn server_options_with_database_cluster(nodes: Vec<(&str, u16)>) -> ServerOptions {
        let mut config = ServerOptions::default();
        config.database.redis.cluster = RedisClusterConnection {
            nodes: nodes
                .iter()
                .map(|(host, port)| ClusterNode {
                    host: (*host).to_string(),
                    port: *port,
                })
                .collect(),
            username: None,
            password: None,
            use_tls: false,
        };
        config
    }

    #[test]
    fn falls_back_to_database_cluster_when_queue_nodes_empty() {
        let config =
            server_options_with_database_cluster(vec![("10.0.0.1", 7000), ("10.0.0.2", 7000)]);

        // queue.redis_cluster.nodes defaults to empty now.
        assert!(config.queue.redis_cluster.nodes.is_empty());

        let resolved = resolve_redis_cluster_queue_nodes(&config);
        assert_eq!(
            resolved,
            vec!["redis://10.0.0.1:7000", "redis://10.0.0.2:7000"],
            "queue must inherit database.redis.cluster seeds when queue nodes are unset"
        );
    }

    #[test]
    fn explicit_queue_nodes_override_database_cluster() {
        let mut config = server_options_with_database_cluster(vec![("10.0.0.1", 7000)]);
        config.queue.redis_cluster = RedisClusterQueueConfig {
            nodes: vec!["redis://override.example:6380".to_string()],
            ..RedisClusterQueueConfig::default()
        };

        let resolved = resolve_redis_cluster_queue_nodes(&config);
        assert_eq!(
            resolved,
            vec!["redis://override.example:6380"],
            "explicit queue.redis_cluster.nodes must win over database.redis.cluster"
        );
    }

    #[test]
    fn database_cluster_credentials_are_embedded_in_fallback_seeds() {
        let mut config = server_options_with_database_cluster(vec![("10.0.0.1", 7000)]);
        config.database.redis.cluster.username = Some("cluster-user".to_string());
        config.database.redis.cluster.password = Some("s3cret".to_string());

        let resolved = resolve_redis_cluster_queue_nodes(&config);
        assert_eq!(
            resolved,
            vec!["redis://cluster-user:s3cret@10.0.0.1:7000"],
            "fallback seeds must include auth/TLS normalization from cluster_node_urls()"
        );
    }

    #[test]
    fn localhost_dev_fallback_when_nothing_configured() {
        let config = ServerOptions::default();

        assert!(config.queue.redis_cluster.nodes.is_empty());
        assert!(!config.database.redis.has_cluster_nodes());

        let resolved = resolve_redis_cluster_queue_nodes(&config);
        assert_eq!(resolved, vec!["redis://127.0.0.1:6379"]);
    }

    #[test]
    fn queue_config_default_has_empty_cluster_nodes() {
        assert!(QueueConfig::default().redis_cluster.nodes.is_empty());
    }

    #[tokio::test]
    async fn webhook_consumer_does_not_run_before_init_registers_config_apps() {
        use super::{QueueManager, SockudoServer};
        use sockudo_core::app::{App, AppPolicy};
        use sockudo_core::options::QueueReliabilityConfig;
        use sockudo_core::queue::QueueInterface;
        use sockudo_core::webhook_types::{JobData, JobPayload, Webhook};
        use sockudo_queue::MemoryQueueManager;
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::net::TcpListener;

        let delivered = Arc::new(std::sync::Mutex::new(Vec::<serde_json::Value>::new()));
        let delivered_notify = Arc::new(tokio::sync::Notify::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let receiver = axum::Router::new().route(
            "/hook",
            axum::routing::post({
                let delivered = delivered.clone();
                let delivered_notify = delivered_notify.clone();
                move |axum::Json(body): axum::Json<serde_json::Value>| {
                    let delivered = delivered.clone();
                    let delivered_notify = delivered_notify.clone();
                    async move {
                        delivered.lock().unwrap().push(body);
                        delivered_notify.notify_one();
                    }
                }
            }),
        );
        let receiver = tokio::spawn(async move { axum::serve(listener, receiver).await.unwrap() });

        let app = App::from_policy(
            "startup-race-app".to_string(),
            "startup-race-key".to_string(),
            "startup-race-secret".to_string(),
            true,
            AppPolicy {
                webhooks: Some(vec![Webhook {
                    url: Some(format!("http://{addr}/hook").parse().unwrap()),
                    event_types: vec!["channel_occupied".to_string()],
                    ..Default::default()
                }]),
                ..Default::default()
            },
        );

        let mut config: ServerOptions = serde_json::from_value(serde_json::json!({
            "adapter": {"driver": "local"},
            "app_manager": {"driver": "memory"},
            "cache": {"driver": "memory"},
            "queue": {"driver": "memory"},
            "push": {"storage_driver": "memory", "queue_driver": "memory", "allow_memory_drivers": true},
            "metrics": {"enabled": false},
            "rate_limiter": {"enabled": false},
            "cleanup": {"async_enabled": false}
        }))
        .unwrap();
        config.app_manager.array.apps = vec![app.clone()];

        // max_attempts = 1 ensures any premature InvalidAppKey would dead-letter the job
        // immediately rather than hiding behind a retry.
        let driver = MemoryQueueManager::new_with_config(QueueReliabilityConfig {
            max_attempts: 1,
            ..Default::default()
        })
        .unwrap();
        driver.start_processing();
        driver
            .add_to_queue(
                "webhooks",
                JobData {
                    job_id: Some("pre-startup-job".to_string()),
                    app_key: app.key.clone(),
                    app_id: app.id.clone(),
                    app_secret: app.secret.clone(),
                    trace_context: std::collections::BTreeMap::new(),
                    payload: JobPayload {
                        time_ms: 1_700_000_000_000,
                        events: vec![sonic_rs::json!({
                            "name": "channel_occupied",
                            "channel": "startup-room"
                        })],
                    },
                    original_signature: "pre-startup-sig".to_string(),
                },
            )
            .await
            .unwrap();

        let server = SockudoServer::new_with_queue_manager(
            config,
            Arc::new(QueueManager::new(Box::new(driver.clone()))),
        )
        .await
        .unwrap();

        assert!(
            server
                .state
                .app_manager
                .find_by_id(&app.id)
                .await
                .unwrap()
                .is_none(),
            "config app should not be registered until init()"
        );

        tokio::time::sleep(Duration::from_millis(50)).await;
        let pre_init_stats = driver.stats("webhooks").await.unwrap();
        assert_eq!(
            pre_init_stats.ready,
            Some(1),
            "queued job must not be consumed between new() and init()"
        );
        assert_eq!(pre_init_stats.active, Some(0));
        assert_eq!(pre_init_stats.completed, Some(0));
        assert_eq!(pre_init_stats.dead_letter, Some(0));
        assert!(delivered.lock().unwrap().is_empty());

        server.init().await.unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if !delivered.lock().unwrap().is_empty() {
                    break;
                }
                delivered_notify.notified().await;
            }
        })
        .await
        .expect("webhook job must be delivered after init() registers config apps");

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let stats = driver.stats("webhooks").await.unwrap();
                if stats.completed == Some(1) && stats.active == Some(0) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("pre-startup webhook job must complete cleanly");

        let post_init_stats = driver.stats("webhooks").await.unwrap();
        assert_eq!(post_init_stats.ready, Some(0));
        assert_eq!(post_init_stats.completed, Some(1));
        assert_eq!(
            post_init_stats.dead_letter,
            Some(0),
            "job must not fail with InvalidAppKey"
        );
        {
            let jobs = delivered.lock().unwrap();
            assert_eq!(jobs.len(), 1);
            assert_eq!(
                jobs[0]["events"][0]["channel"].as_str(),
                Some("startup-room")
            );
        }

        server.stop().await.unwrap();
        receiver.abort();
    }
}
