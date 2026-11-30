use crate::ConnectionManager;
#[cfg(feature = "google-pubsub")]
use crate::google_pubsub_adapter::GooglePubSubAdapter;
#[cfg(feature = "iggy")]
use crate::iggy_adapter::IggyAdapter;
#[cfg(feature = "kafka")]
use crate::kafka_adapter::KafkaAdapter;
use crate::local_adapter::LocalAdapter;
#[cfg(feature = "nats")]
use crate::nats_adapter::NatsAdapter;
#[cfg(feature = "omq")]
use crate::omq_adapter::OmqAdapter;
#[cfg(feature = "pulsar")]
use crate::pulsar_adapter::PulsarAdapter;
#[cfg(feature = "rabbitmq")]
use crate::rabbitmq_adapter::RabbitMqAdapter;
#[cfg(feature = "redis")]
use crate::redis_adapter::{RedisAdapter, RedisAdapterOptions};
#[cfg(feature = "redis-cluster")]
use crate::redis_cluster_adapter::RedisClusterAdapter;
#[cfg(feature = "solace")]
use crate::solace_adapter::SolaceAdapter;
use sockudo_core::error::{Error, Result};
use std::sync::Arc;

#[cfg(feature = "google-pubsub")]
use sockudo_core::options::GooglePubSubAdapterConfig;
#[cfg(feature = "kafka")]
use sockudo_core::options::KafkaAdapterConfig;
#[cfg(feature = "nats")]
use sockudo_core::options::NatsAdapterConfig;
#[cfg(feature = "omq")]
use sockudo_core::options::OmqAdapterConfig;
#[cfg(feature = "pulsar")]
use sockudo_core::options::PulsarAdapterConfig;
#[cfg(feature = "rabbitmq")]
use sockudo_core::options::RabbitMqAdapterConfig;
#[cfg(feature = "redis-cluster")]
use sockudo_core::options::RedisClusterAdapterConfig;
use sockudo_core::options::{AdapterConfig, AdapterDriver, DatabaseConfig};
#[cfg(feature = "redis")]
use sonic_rs::prelude::*;
use tracing::{info, warn};

/// Typed adapter enum for direct configuration without downcasting
/// This allows configuring adapters without going through the trait object
#[derive(Clone)]
pub enum TypedAdapter {
    Local(Arc<LocalAdapter>),
    #[cfg(feature = "redis")]
    Redis(Arc<RedisAdapter>),
    #[cfg(feature = "redis-cluster")]
    RedisCluster(Arc<RedisClusterAdapter>),
    #[cfg(feature = "nats")]
    Nats(Arc<NatsAdapter>),
    #[cfg(feature = "omq")]
    Omq(Arc<OmqAdapter>),
    #[cfg(feature = "pulsar")]
    Pulsar(Arc<PulsarAdapter>),
    #[cfg(feature = "google-pubsub")]
    GooglePubSub(Arc<GooglePubSubAdapter>),
    #[cfg(feature = "iggy")]
    Iggy(Arc<IggyAdapter>),
    #[cfg(feature = "kafka")]
    Kafka(Arc<KafkaAdapter>),
    #[cfg(feature = "rabbitmq")]
    RabbitMq(Arc<RabbitMqAdapter>),
    #[cfg(feature = "solace")]
    Solace(Arc<SolaceAdapter>),
}

impl TypedAdapter {
    /// Get the local adapter reference (available for all adapter types)
    pub fn local_adapter(&self) -> Arc<LocalAdapter> {
        match self {
            TypedAdapter::Local(adapter) => adapter.clone(),
            #[cfg(feature = "redis")]
            TypedAdapter::Redis(adapter) => adapter.local_adapter.clone(),
            #[cfg(feature = "redis-cluster")]
            TypedAdapter::RedisCluster(adapter) => adapter.local_adapter.clone(),
            #[cfg(feature = "nats")]
            TypedAdapter::Nats(adapter) => adapter.local_adapter.clone(),
            #[cfg(feature = "omq")]
            TypedAdapter::Omq(adapter) => adapter.local_adapter.clone(),
            #[cfg(feature = "pulsar")]
            TypedAdapter::Pulsar(adapter) => adapter.local_adapter.clone(),
            #[cfg(feature = "google-pubsub")]
            TypedAdapter::GooglePubSub(adapter) => adapter.local_adapter.clone(),
            #[cfg(feature = "iggy")]
            TypedAdapter::Iggy(adapter) => adapter.local_adapter.clone(),
            #[cfg(feature = "kafka")]
            TypedAdapter::Kafka(adapter) => adapter.local_adapter.clone(),
            #[cfg(feature = "rabbitmq")]
            TypedAdapter::RabbitMq(adapter) => adapter.local_adapter.clone(),
            #[cfg(feature = "solace")]
            TypedAdapter::Solace(adapter) => adapter.local_adapter.clone(),
        }
    }

    #[cfg(feature = "delta")]
    /// Set delta compression on the adapter
    /// For horizontal adapters, this delegates to the internal LocalAdapter (which uses OnceLock)
    pub async fn set_delta_compression(
        &self,
        delta_compression: Arc<sockudo_delta::DeltaCompressionManager>,
        app_manager: Arc<dyn sockudo_core::app::AppManager + Send + Sync>,
    ) {
        // All adapters delegate to their internal LocalAdapter which uses OnceLock for thread-safe set-once
        self.local_adapter()
            .set_delta_compression(delta_compression, app_manager)
            .await;
    }

    #[cfg(feature = "tag-filtering")]
    /// Set tag filtering enabled flag
    pub fn set_tag_filtering_enabled(&self, enabled: bool) {
        self.local_adapter().set_tag_filtering_enabled(enabled);
    }

    #[cfg(feature = "tag-filtering")]
    /// Set global enable_tags flag
    pub fn set_enable_tags_globally(&self, enabled: bool) {
        self.local_adapter().set_enable_tags_globally(enabled);
    }

    /// Set cache manager for cross-region idempotency deduplication
    /// (only applicable to horizontal adapters)
    #[allow(unused_variables)]
    pub fn set_cache_manager(
        &self,
        cache_manager: Arc<dyn sockudo_core::cache::CacheManager + Send + Sync>,
        idempotency_ttl: u64,
    ) {
        match self {
            TypedAdapter::Local(_) => {}
            #[cfg(feature = "redis")]
            TypedAdapter::Redis(adapter) => {
                adapter.set_cache_manager(cache_manager, idempotency_ttl);
            }
            #[cfg(feature = "redis-cluster")]
            TypedAdapter::RedisCluster(adapter) => {
                adapter.set_cache_manager(cache_manager, idempotency_ttl);
            }
            #[cfg(feature = "nats")]
            TypedAdapter::Nats(adapter) => {
                adapter.set_cache_manager(cache_manager, idempotency_ttl);
            }
            #[cfg(feature = "omq")]
            TypedAdapter::Omq(adapter) => {
                adapter.set_cache_manager(cache_manager, idempotency_ttl);
            }
            #[cfg(feature = "pulsar")]
            TypedAdapter::Pulsar(adapter) => {
                adapter.set_cache_manager(cache_manager, idempotency_ttl);
            }
            #[cfg(feature = "google-pubsub")]
            TypedAdapter::GooglePubSub(adapter) => {
                adapter.set_cache_manager(cache_manager, idempotency_ttl);
            }
            #[cfg(feature = "iggy")]
            TypedAdapter::Iggy(adapter) => {
                adapter.set_cache_manager(cache_manager, idempotency_ttl);
            }
            #[cfg(feature = "kafka")]
            TypedAdapter::Kafka(adapter) => {
                adapter.set_cache_manager(cache_manager, idempotency_ttl);
            }
            #[cfg(feature = "rabbitmq")]
            TypedAdapter::RabbitMq(adapter) => {
                adapter.set_cache_manager(cache_manager, idempotency_ttl);
            }
            #[cfg(feature = "solace")]
            TypedAdapter::Solace(adapter) => {
                adapter.set_cache_manager(cache_manager, idempotency_ttl);
            }
        }
    }

    /// Set metrics on the adapter (only applicable to horizontal adapters)
    /// Note: This uses interior mutability through the adapter's internal RwLock
    #[allow(unused_variables)]
    pub async fn set_metrics(
        &self,
        metrics: Arc<dyn sockudo_core::metrics::MetricsInterface + Send + Sync>,
    ) -> Result<()> {
        match self {
            TypedAdapter::Local(_) => {
                // LocalAdapter doesn't have set_metrics
                Ok(())
            }
            #[cfg(feature = "redis")]
            TypedAdapter::Redis(adapter) => adapter.set_metrics(metrics).await,
            #[cfg(feature = "redis-cluster")]
            TypedAdapter::RedisCluster(adapter) => adapter.set_metrics(metrics).await,
            #[cfg(feature = "nats")]
            TypedAdapter::Nats(adapter) => adapter.set_metrics(metrics).await,
            #[cfg(feature = "omq")]
            TypedAdapter::Omq(adapter) => adapter.set_metrics(metrics).await,
            #[cfg(feature = "pulsar")]
            TypedAdapter::Pulsar(adapter) => adapter.set_metrics(metrics).await,
            #[cfg(feature = "google-pubsub")]
            TypedAdapter::GooglePubSub(adapter) => adapter.set_metrics(metrics).await,
            #[cfg(feature = "iggy")]
            TypedAdapter::Iggy(adapter) => adapter.set_metrics(metrics).await,
            #[cfg(feature = "kafka")]
            TypedAdapter::Kafka(adapter) => adapter.set_metrics(metrics).await,
            #[cfg(feature = "rabbitmq")]
            TypedAdapter::RabbitMq(adapter) => adapter.set_metrics(metrics).await,
            #[cfg(feature = "solace")]
            TypedAdapter::Solace(adapter) => adapter.set_metrics(metrics).await,
        }
    }
}

pub struct AdapterFactory;

impl AdapterFactory {
    #[allow(dead_code)]
    async fn configure_horizontal_adapter<T>(
        adapter: &mut crate::horizontal_adapter_base::HorizontalAdapterBase<T>,
        config: &AdapterConfig,
        api_only: bool,
    ) -> Result<()>
    where
        T: crate::horizontal_transport::HorizontalTransport + 'static,
        T::Config: crate::horizontal_transport::TransportConfig,
    {
        adapter.set_cluster_health(&config.cluster_health).await?;
        adapter.set_socket_counting(config.enable_socket_counting);
        adapter.set_aggregate_counts(config.aggregate_counts);
        adapter.set_fast_presence_transitions(config.fast_presence_transitions);
        adapter.set_api_only(api_only);
        Ok(())
    }

    /// Create a connection manager with typed adapter for configuration
    /// Returns:
    /// - `Arc<dyn ConnectionManager>` for runtime use (lock-free, all methods are `&self`)
    /// - TypedAdapter for configuration (set_metrics, set_delta_compression, etc.)
    #[allow(unused_variables)]
    pub async fn create_with_typed(
        config: &AdapterConfig,
        db_config: &DatabaseConfig,
        api_only: bool,
    ) -> Result<(Arc<dyn ConnectionManager + Send + Sync>, TypedAdapter)> {
        info!(adapter = ?config.driver, "connection manager initializing");
        if api_only {
            info!(server_role = "api", "adapter configured for api-only mode");
        }
        match config.driver {
            // Match on the enum
            #[cfg(feature = "redis")]
            AdapterDriver::Redis => {
                let url_override = config
                    .redis
                    .redis_pub_options
                    .get("url")
                    .and_then(|v| v.as_str())
                    .map(String::from);

                // An explicit pub/sub URL override always wins and uses the standalone
                // path. Otherwise, when Sentinel hosts are configured, connect via a
                // native Sentinel client (the legacy `redis+sentinel://` URL cannot be
                // parsed by `redis::Client::open`).
                let (redis_url, sentinel) = match url_override {
                    Some(url) => (url, None),
                    None => match db_config.redis.sentinel_spec() {
                        // `url` is diagnostic-only on the Sentinel path; use a
                        // credential-free descriptor instead of the password-bearing URL.
                        Some(spec) => {
                            (format!("redis+sentinel://{}", spec.master_name), Some(spec))
                        }
                        None => (db_config.redis.to_url(), None),
                    },
                };

                let adapter_options = RedisAdapterOptions {
                    url: redis_url,
                    prefix: config.redis.prefix.clone(),
                    request_timeout_ms: config.redis.requests_timeout,
                    cluster_mode: config.redis.cluster_mode,
                    sentinel,
                    tls: db_config.redis.master_tls.clone(),
                    pubsub_ping_interval_ms: config.redis.pubsub_ping_interval_ms,
                };
                match RedisAdapter::new(adapter_options).await {
                    Ok(mut adapter) => {
                        Self::configure_horizontal_adapter(&mut adapter, config, api_only).await?;
                        let adapter = Arc::new(adapter);
                        let typed = TypedAdapter::Redis(adapter.clone());
                        Ok((adapter, typed))
                    }
                    Err(e) => {
                        if !config.fallback_to_local {
                            tracing::error!(adapter = "redis", error = %e, "failed to initialize adapter");
                            return Err(e);
                        }
                        warn!(adapter = "redis", error = %e, "failed to initialize adapter, falling back to local");
                        let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                            config.buffer_multiplier_per_cpu,
                        ));
                        let typed = TypedAdapter::Local(local_adapter.clone());
                        Ok((local_adapter, typed))
                    }
                }
            }
            #[cfg(feature = "redis-cluster")]
            AdapterDriver::RedisCluster => {
                // Use nodes from the specific RedisClusterAdapterConfig if available, else from DatabaseConfig.redis
                let nodes = if !config.cluster.nodes.is_empty() {
                    db_config
                        .redis
                        .normalize_cluster_seed_urls(&config.cluster.nodes)
                } else {
                    db_config.redis.cluster_node_urls()
                };

                if nodes.is_empty() {
                    if !config.fallback_to_local {
                        return Err(Error::HorizontalAdapter(
                            "Redis Cluster adapter selected but no nodes configured".to_string(),
                        ));
                    }
                    warn!(
                        adapter = "redis-cluster",
                        "no nodes configured, falling back to local adapter"
                    );
                    let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                        config.buffer_multiplier_per_cpu,
                    ));
                    let typed = TypedAdapter::Local(local_adapter.clone());
                    return Ok((local_adapter, typed));
                }

                let cluster_adapter_config = RedisClusterAdapterConfig {
                    // Use the specific config struct
                    nodes,
                    prefix: config.cluster.prefix.clone(),
                    request_timeout_ms: config.cluster.request_timeout_ms,
                    use_connection_manager: config.cluster.use_connection_manager,
                    use_sharded_pubsub: config.cluster.use_sharded_pubsub,
                    tls: db_config.redis.cluster_tls_options(),
                    pubsub_ping_interval_ms: config.cluster.pubsub_ping_interval_ms,
                    broadcast_mode: config.cluster.broadcast_mode,
                    broadcast_buckets: config.cluster.broadcast_buckets,
                };
                match RedisClusterAdapter::new(cluster_adapter_config).await {
                    Ok(mut adapter) => {
                        Self::configure_horizontal_adapter(&mut adapter, config, api_only).await?;
                        let adapter = Arc::new(adapter);
                        let typed = TypedAdapter::RedisCluster(adapter.clone());
                        Ok((adapter, typed))
                    }
                    Err(e) => {
                        if !config.fallback_to_local {
                            tracing::error!(adapter = "redis-cluster", error = %e, "failed to initialize adapter");
                            return Err(e);
                        }
                        warn!(adapter = "redis-cluster", error = %e, "failed to initialize adapter, falling back to local");
                        let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                            config.buffer_multiplier_per_cpu,
                        ));
                        let typed = TypedAdapter::Local(local_adapter.clone());
                        Ok((local_adapter, typed))
                    }
                }
            }
            #[cfg(feature = "nats")]
            AdapterDriver::Nats => {
                let nats_cfg = NatsAdapterConfig {
                    // Directly use the NatsAdapterConfig from options
                    servers: config.nats.servers.clone(),
                    prefix: config.nats.prefix.clone(),
                    request_timeout_ms: config.nats.request_timeout_ms,
                    username: config.nats.username.clone(),
                    password: config.nats.password.clone(),
                    token: config.nats.token.clone(),
                    connection_timeout_ms: config.nats.connection_timeout_ms,
                    nodes_number: config.nats.nodes_number,
                    discovery_max_wait_ms: config.nats.discovery_max_wait_ms,
                    discovery_idle_wait_ms: config.nats.discovery_idle_wait_ms,
                    subscription_capacity: config.nats.subscription_capacity,
                    client_capacity: config.nats.client_capacity,
                    max_reconnects: config.nats.max_reconnects,
                    presence_sync_chunk_size: config.nats.presence_sync_chunk_size,
                    no_echo: config.nats.no_echo,
                };
                match NatsAdapter::new(nats_cfg).await {
                    Ok(mut adapter) => {
                        Self::configure_horizontal_adapter(&mut adapter, config, api_only).await?;
                        let adapter = Arc::new(adapter);
                        let typed = TypedAdapter::Nats(adapter.clone());
                        Ok((adapter, typed))
                    }
                    Err(e) => {
                        if !config.fallback_to_local {
                            tracing::error!(adapter = "nats", error = %e, "failed to initialize adapter");
                            return Err(e);
                        }
                        warn!(adapter = "nats", error = %e, "failed to initialize adapter, falling back to local");
                        let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                            config.buffer_multiplier_per_cpu,
                        ));
                        let typed = TypedAdapter::Local(local_adapter.clone());
                        Ok((local_adapter, typed))
                    }
                }
            }
            #[cfg(feature = "omq")]
            AdapterDriver::Omq => {
                let omq_cfg = OmqAdapterConfig {
                    bind_endpoint: config.omq.bind_endpoint.clone(),
                    connect_endpoints: config.omq.connect_endpoints.clone(),
                    prefix: config.omq.prefix.clone(),
                    request_timeout_ms: config.omq.request_timeout_ms,
                    nodes_number: config.omq.nodes_number,
                    io_threads: config.omq.io_threads,
                    send_hwm: config.omq.send_hwm,
                    recv_hwm: config.omq.recv_hwm,
                };
                match OmqAdapter::new(omq_cfg).await {
                    Ok(mut adapter) => {
                        Self::configure_horizontal_adapter(&mut adapter, config, api_only).await?;
                        let adapter = Arc::new(adapter);
                        let typed = TypedAdapter::Omq(adapter.clone());
                        Ok((adapter, typed))
                    }
                    Err(e) => {
                        if !config.fallback_to_local {
                            tracing::error!(adapter = "omq", error = %e, "failed to initialize adapter");
                            return Err(e);
                        }
                        warn!(adapter = "omq", error = %e, "failed to initialize adapter, falling back to local");
                        let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                            config.buffer_multiplier_per_cpu,
                        ));
                        let typed = TypedAdapter::Local(local_adapter.clone());
                        Ok((local_adapter, typed))
                    }
                }
            }
            #[cfg(feature = "pulsar")]
            AdapterDriver::Pulsar => {
                let pulsar_cfg = PulsarAdapterConfig {
                    url: config.pulsar.url.clone(),
                    prefix: config.pulsar.prefix.clone(),
                    request_timeout_ms: config.pulsar.request_timeout_ms,
                    token: config.pulsar.token.clone(),
                    nodes_number: config.pulsar.nodes_number,
                };
                match PulsarAdapter::new(pulsar_cfg).await {
                    Ok(mut adapter) => {
                        Self::configure_horizontal_adapter(&mut adapter, config, api_only).await?;
                        let adapter = Arc::new(adapter);
                        let typed = TypedAdapter::Pulsar(adapter.clone());
                        Ok((adapter, typed))
                    }
                    Err(e) => {
                        if !config.fallback_to_local {
                            tracing::error!(adapter = "pulsar", error = %e, "failed to initialize adapter");
                            return Err(e);
                        }
                        warn!(adapter = "pulsar", error = %e, "failed to initialize adapter, falling back to local");
                        let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                            config.buffer_multiplier_per_cpu,
                        ));
                        let typed = TypedAdapter::Local(local_adapter.clone());
                        Ok((local_adapter, typed))
                    }
                }
            }
            #[cfg(feature = "rabbitmq")]
            AdapterDriver::RabbitMq => {
                let rabbitmq_cfg = RabbitMqAdapterConfig {
                    url: config.rabbitmq.url.clone(),
                    prefix: config.rabbitmq.prefix.clone(),
                    request_timeout_ms: config.rabbitmq.request_timeout_ms,
                    connection_timeout_ms: config.rabbitmq.connection_timeout_ms,
                    nodes_number: config.rabbitmq.nodes_number,
                };
                match RabbitMqAdapter::new(rabbitmq_cfg).await {
                    Ok(mut adapter) => {
                        Self::configure_horizontal_adapter(&mut adapter, config, api_only).await?;
                        let adapter = Arc::new(adapter);
                        let typed = TypedAdapter::RabbitMq(adapter.clone());
                        Ok((adapter, typed))
                    }
                    Err(e) => {
                        if !config.fallback_to_local {
                            tracing::error!(adapter = "rabbitmq", error = %e, "failed to initialize adapter");
                            return Err(e);
                        }
                        warn!(adapter = "rabbitmq", error = %e, "failed to initialize adapter, falling back to local");
                        let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                            config.buffer_multiplier_per_cpu,
                        ));
                        let typed = TypedAdapter::Local(local_adapter.clone());
                        Ok((local_adapter, typed))
                    }
                }
            }
            #[cfg(feature = "solace")]
            AdapterDriver::Solace => match SolaceAdapter::new(config.solace.clone()).await {
                Ok(mut adapter) => {
                    Self::configure_horizontal_adapter(&mut adapter, config, api_only).await?;
                    let adapter = Arc::new(adapter);
                    let typed = TypedAdapter::Solace(adapter.clone());
                    Ok((adapter, typed))
                }
                Err(e) => {
                    if !config.fallback_to_local {
                        tracing::error!(adapter = "solace", error = %e, "failed to initialize adapter");
                        return Err(e);
                    }
                    warn!(adapter = "solace", error = %e, "failed to initialize adapter, falling back to local");
                    let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                        config.buffer_multiplier_per_cpu,
                    ));
                    let typed = TypedAdapter::Local(local_adapter.clone());
                    Ok((local_adapter, typed))
                }
            },
            #[cfg(feature = "google-pubsub")]
            AdapterDriver::GooglePubSub => {
                let google_pubsub_cfg = GooglePubSubAdapterConfig {
                    project_id: config.google_pubsub.project_id.clone(),
                    prefix: config.google_pubsub.prefix.clone(),
                    request_timeout_ms: config.google_pubsub.request_timeout_ms,
                    emulator_host: config.google_pubsub.emulator_host.clone(),
                    nodes_number: config.google_pubsub.nodes_number,
                };
                match GooglePubSubAdapter::new(google_pubsub_cfg).await {
                    Ok(mut adapter) => {
                        Self::configure_horizontal_adapter(&mut adapter, config, api_only).await?;
                        let adapter = Arc::new(adapter);
                        let typed = TypedAdapter::GooglePubSub(adapter.clone());
                        Ok((adapter, typed))
                    }
                    Err(e) => {
                        if !config.fallback_to_local {
                            tracing::error!(adapter = "google-pubsub", error = %e, "failed to initialize adapter");
                            return Err(e);
                        }
                        warn!(adapter = "google-pubsub", error = %e, "failed to initialize adapter, falling back to local");
                        let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                            config.buffer_multiplier_per_cpu,
                        ));
                        let typed = TypedAdapter::Local(local_adapter.clone());
                        Ok((local_adapter, typed))
                    }
                }
            }
            #[cfg(feature = "kafka")]
            AdapterDriver::Kafka => {
                let kafka_cfg = KafkaAdapterConfig {
                    brokers: config.kafka.brokers.clone(),
                    prefix: config.kafka.prefix.clone(),
                    request_timeout_ms: config.kafka.request_timeout_ms,
                    security_protocol: config.kafka.security_protocol.clone(),
                    sasl_mechanism: config.kafka.sasl_mechanism.clone(),
                    sasl_username: config.kafka.sasl_username.clone(),
                    sasl_password: config.kafka.sasl_password.clone(),
                    nodes_number: config.kafka.nodes_number,
                };
                match KafkaAdapter::new(kafka_cfg).await {
                    Ok(mut adapter) => {
                        Self::configure_horizontal_adapter(&mut adapter, config, api_only).await?;
                        let adapter = Arc::new(adapter);
                        let typed = TypedAdapter::Kafka(adapter.clone());
                        Ok((adapter, typed))
                    }
                    Err(e) => {
                        if !config.fallback_to_local {
                            tracing::error!(adapter = "kafka", error = %e, "failed to initialize adapter");
                            return Err(e);
                        }
                        warn!(adapter = "kafka", error = %e, "failed to initialize adapter, falling back to local");
                        let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                            config.buffer_multiplier_per_cpu,
                        ));
                        let typed = TypedAdapter::Local(local_adapter.clone());
                        Ok((local_adapter, typed))
                    }
                }
            }
            #[cfg(feature = "iggy")]
            AdapterDriver::Iggy => match IggyAdapter::new(config.iggy.clone()).await {
                Ok(mut adapter) => {
                    Self::configure_horizontal_adapter(&mut adapter, config, api_only).await?;
                    let adapter = Arc::new(adapter);
                    let typed = TypedAdapter::Iggy(adapter.clone());
                    Ok((adapter, typed))
                }
                Err(e) => {
                    if !config.fallback_to_local {
                        tracing::error!(adapter = "iggy", error = %e, "failed to initialize adapter");
                        return Err(e);
                    }
                    warn!(adapter = "iggy", error = %e, "failed to initialize adapter, falling back to local");
                    let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                        config.buffer_multiplier_per_cpu,
                    ));
                    let typed = TypedAdapter::Local(local_adapter.clone());
                    Ok((local_adapter, typed))
                }
            },
            AdapterDriver::Local => {
                info!(adapter = "local", "adapter initialized");
                let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                    config.buffer_multiplier_per_cpu,
                ));
                let typed = TypedAdapter::Local(local_adapter.clone());
                Ok((local_adapter, typed))
            }
            #[cfg(not(feature = "redis"))]
            AdapterDriver::Redis => {
                if !config.fallback_to_local {
                    return Err(Error::HorizontalAdapter(
                        "Redis adapter requested but not compiled in. Fallback to local adapter is disabled. Build with --features redis or set adapter.fallback_to_local = true".to_string()
                    ));
                }
                warn!(
                    adapter = "redis",
                    "adapter requested but not compiled in, falling back to local"
                );
                let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                    config.buffer_multiplier_per_cpu,
                ));
                let typed = TypedAdapter::Local(local_adapter.clone());
                Ok((local_adapter, typed))
            }
            #[cfg(not(feature = "redis-cluster"))]
            AdapterDriver::RedisCluster => {
                if !config.fallback_to_local {
                    return Err(Error::HorizontalAdapter(
                        "Redis Cluster adapter requested but not compiled in. Fallback to local adapter is disabled. Build with --features redis-cluster or set adapter.fallback_to_local = true".to_string()
                    ));
                }
                warn!(
                    adapter = "redis-cluster",
                    "adapter requested but not compiled in, falling back to local"
                );
                let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                    config.buffer_multiplier_per_cpu,
                ));
                let typed = TypedAdapter::Local(local_adapter.clone());
                Ok((local_adapter, typed))
            }
            #[cfg(not(feature = "nats"))]
            AdapterDriver::Nats => {
                if !config.fallback_to_local {
                    return Err(Error::HorizontalAdapter(
                        "NATS adapter requested but not compiled in. Fallback to local adapter is disabled. Build with --features nats or set adapter.fallback_to_local = true".to_string()
                    ));
                }
                warn!(
                    adapter = "nats",
                    "adapter requested but not compiled in, falling back to local"
                );
                let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                    config.buffer_multiplier_per_cpu,
                ));
                let typed = TypedAdapter::Local(local_adapter.clone());
                Ok((local_adapter, typed))
            }
            #[cfg(not(feature = "omq"))]
            AdapterDriver::Omq => {
                if !config.fallback_to_local {
                    return Err(Error::HorizontalAdapter(
                        "OMQ adapter requested but not compiled in. Fallback to local adapter is disabled. Build with --features omq or set adapter.fallback_to_local = true".to_string()
                    ));
                }
                warn!(
                    adapter = "omq",
                    "adapter requested but not compiled in, falling back to local"
                );
                let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                    config.buffer_multiplier_per_cpu,
                ));
                let typed = TypedAdapter::Local(local_adapter.clone());
                Ok((local_adapter, typed))
            }
            #[cfg(not(feature = "pulsar"))]
            AdapterDriver::Pulsar => {
                if !config.fallback_to_local {
                    return Err(Error::HorizontalAdapter(
                        "Pulsar adapter requested but not compiled in. Fallback to local adapter is disabled. Build with --features pulsar or set adapter.fallback_to_local = true".to_string()
                    ));
                }
                warn!(
                    adapter = "pulsar",
                    "adapter requested but not compiled in, falling back to local"
                );
                let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                    config.buffer_multiplier_per_cpu,
                ));
                let typed = TypedAdapter::Local(local_adapter.clone());
                Ok((local_adapter, typed))
            }
            #[cfg(not(feature = "rabbitmq"))]
            AdapterDriver::RabbitMq => {
                if !config.fallback_to_local {
                    return Err(Error::HorizontalAdapter(
                        "RabbitMQ adapter requested but not compiled in. Fallback to local adapter is disabled. Build with --features rabbitmq or set adapter.fallback_to_local = true".to_string()
                    ));
                }
                warn!(
                    adapter = "rabbitmq",
                    "adapter requested but not compiled in, falling back to local"
                );
                let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                    config.buffer_multiplier_per_cpu,
                ));
                let typed = TypedAdapter::Local(local_adapter.clone());
                Ok((local_adapter, typed))
            }
            #[cfg(not(feature = "solace"))]
            AdapterDriver::Solace => {
                if !config.fallback_to_local {
                    return Err(Error::HorizontalAdapter(
                        "Solace adapter requested but not compiled in. Fallback to local adapter is disabled. Build with --features solace or set adapter.fallback_to_local = true".to_string()
                    ));
                }
                warn!(
                    adapter = "solace",
                    "adapter requested but not compiled in, falling back to local"
                );
                let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                    config.buffer_multiplier_per_cpu,
                ));
                let typed = TypedAdapter::Local(local_adapter.clone());
                Ok((local_adapter, typed))
            }
            #[cfg(not(feature = "google-pubsub"))]
            AdapterDriver::GooglePubSub => {
                if !config.fallback_to_local {
                    return Err(Error::HorizontalAdapter(
                        "Google Pub/Sub adapter requested but not compiled in. Fallback to local adapter is disabled. Build with --features google-pubsub or set adapter.fallback_to_local = true".to_string()
                    ));
                }
                warn!(
                    adapter = "google-pubsub",
                    "adapter requested but not compiled in, falling back to local"
                );
                let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                    config.buffer_multiplier_per_cpu,
                ));
                let typed = TypedAdapter::Local(local_adapter.clone());
                Ok((local_adapter, typed))
            }
            #[cfg(not(feature = "kafka"))]
            AdapterDriver::Kafka => {
                if !config.fallback_to_local {
                    return Err(Error::HorizontalAdapter(
                        "Kafka adapter requested but not compiled in. Fallback to local adapter is disabled. Build with --features kafka or set adapter.fallback_to_local = true".to_string()
                    ));
                }
                warn!(
                    adapter = "kafka",
                    "adapter requested but not compiled in, falling back to local"
                );
                let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                    config.buffer_multiplier_per_cpu,
                ));
                let typed = TypedAdapter::Local(local_adapter.clone());
                Ok((local_adapter, typed))
            }
            #[cfg(not(feature = "iggy"))]
            AdapterDriver::Iggy => {
                if !config.fallback_to_local {
                    return Err(Error::HorizontalAdapter(
                        "Apache Iggy adapter requested but not compiled in. Fallback to local adapter is disabled. Build with --features iggy or set adapter.fallback_to_local = true".to_string()
                    ));
                }
                warn!(
                    adapter = "iggy",
                    "adapter requested but not compiled in, falling back to local"
                );
                let local_adapter = Arc::new(LocalAdapter::new_with_buffer_multiplier(
                    config.buffer_multiplier_per_cpu,
                ));
                let typed = TypedAdapter::Local(local_adapter.clone());
                Ok((local_adapter, typed))
            }
        }
    }
}
