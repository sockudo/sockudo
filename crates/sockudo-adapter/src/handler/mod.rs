// src/adapter/handler/mod.rs
#[cfg(feature = "ai-transport")]
pub mod ai_observability;
pub mod ai_orphans;
#[cfg(feature = "ai-transport")]
mod ai_rollup;
pub mod annotations;
pub mod app_availability;
pub mod auth_tokens;
pub mod authentication;
pub mod connection_management;
mod core;
mod history_frames;
#[cfg(feature = "live-objects")]
mod live_objects;
pub mod message_handlers;
pub mod origin_validation;
pub mod presence_update;
pub mod rate_limiting;
mod readiness;
#[cfg(feature = "recovery")]
pub mod recovery;
pub mod signin_management;
pub mod subscription_management;
pub mod timeout_management;
pub mod types;
pub mod validation;
pub mod webhook_management;

use crate::ConnectionManager;
use crate::presence::PresenceManager;
use crate::watchlist::WatchlistManager;
#[cfg(feature = "ai-transport")]
use ai_rollup::{AiWorkerLifecycle, start_rollup_worker};
#[cfg(feature = "ai-transport")]
use sockudo_ai_transport::{RollupConfig, RollupEngine, observability::AiObservabilityTracker};
use sockudo_core::annotations::{AnnotationStore, MemoryAnnotationStore};
use sockudo_core::app::App;
use sockudo_core::app::AppManager;
use sockudo_core::cache::CacheManager;
use sockudo_core::error::{Error, Result};
use sockudo_core::history::{HistoryStore, NoopHistoryStore};
use sockudo_core::memory_pressure::{
    MemoryPressureMonitor, MemoryPressureObserver, MemoryPressureSnapshot,
};
use sockudo_core::message_envelope::MessageEnvelope;
use sockudo_core::metrics::{MetricsInterface, WsAdmissionRejection, WsShutdownCloseOutcome};
use sockudo_core::options::ServerOptions;
use sockudo_core::presence_history::{NoopPresenceHistoryStore, PresenceHistoryStore};
use sockudo_core::presence_registry::{PresenceRegistry, PresenceReplication};
use sockudo_core::rate_limiter::RateLimiter;
use sockudo_core::version_store::{NoopVersionStore, VersionStore};
use sockudo_core::websocket::{DisconnectCause, ShutdownCloseTarget, SocketId, SocketTermination};
use sockudo_protocol::constants::CLIENT_EVENT_PREFIX;
use sockudo_protocol::messages::{MessageData, PusherMessage, is_ai_event};
use sockudo_protocol::{AppendMode, ProtocolVersion, WireFormat};
use sockudo_webhook::WebhookIntegration;

use crate::handler::types::{
    ClientEventRequest, SignInRequest, SubscriptionErrorKind, SubscriptionRequest,
};
use dashmap::DashMap;
use sockudo_ws::Message;
use sockudo_ws::axum_integration::{WebSocket, WebSocketReader, WebSocketWriter};
use sonic_rs::Value;
use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracing::{debug, error, warn};

type FastDashMap<K, V> = DashMap<K, V, ahash::RandomState>;
type SharedRateLimiter = Arc<dyn RateLimiter + Send + Sync>;
const MAX_CHANNEL_PUBLISH_WAITERS: usize = 4_096;

#[derive(Debug)]
struct MessageError {
    error: Error,
    channel: Option<String>,
}

impl MessageError {
    fn with_channel(error: Error, channel: Option<String>, app_config: &App) -> Self {
        let channel = channel.filter(|ch| {
            !ch.is_empty()
                && ch.len() <= sockudo_core::utils::max_channel_name_length(app_config, ch)
        });
        Self { error, channel }
    }
}

impl From<Error> for MessageError {
    fn from(error: Error) -> Self {
        Self {
            error,
            channel: None,
        }
    }
}

struct ChannelPublishGate {
    semaphore: Arc<Semaphore>,
    waiters: AtomicUsize,
}

impl ChannelPublishGate {
    fn new() -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(1)),
            waiters: AtomicUsize::new(0),
        }
    }
}

struct ChannelPublishPermit {
    key: String,
    gate: Arc<ChannelPublishGate>,
    gates: Arc<FastDashMap<String, Arc<ChannelPublishGate>>>,
    permit: Option<OwnedSemaphorePermit>,
}

struct ChannelPublishWaiter(Arc<ChannelPublishGate>);

impl Drop for ChannelPublishWaiter {
    fn drop(&mut self) {
        self.0.waiters.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Drop for ChannelPublishPermit {
    fn drop(&mut self) {
        self.permit.take();
        self.gates.remove_if(&self.key, |_, current| {
            Arc::ptr_eq(current, &self.gate)
                && Arc::strong_count(current) == 2
                && current.waiters.load(Ordering::Acquire) == 0
                && current.semaphore.available_permits() == 1
        });
    }
}

pub trait RealtimeEgressTap: Send + Sync {
    fn has_subscribers(&self, app_id: &str, channel: &str) -> bool;

    fn deliver(
        &self,
        app_id: &str,
        channel: &str,
        message: &PusherMessage,
        envelope: &MessageEnvelope,
    ) -> Result<()>;

    fn deliver_presence(
        &self,
        _app_id: &str,
        _channel: &str,
        _replication: &PresenceReplication,
    ) -> Result<()> {
        Ok(())
    }

    fn replicate_presence(
        &self,
        app_id: &str,
        channel: &str,
        replication: &PresenceReplication,
    ) -> Result<()> {
        self.deliver_presence(app_id, channel, replication)
    }
}

#[derive(Clone, Copy)]
struct SocketWireOptions {
    protocol_version: ProtocolVersion,
    wire_format: WireFormat,
    echo_messages: bool,
    append_mode: AppendMode,
}

enum SocketLoopExit {
    Ended,
    PeerClose,
    FatalError,
}

fn fast_dashmap<K: Eq + std::hash::Hash, V>() -> FastDashMap<K, V> {
    DashMap::with_hasher(ahash::RandomState::new())
}

#[derive(Clone)]
pub struct ConnectionHandler {
    /// One object graph per app and channel shared by HTTP, V2, and the Ably facade.
    #[cfg(feature = "live-objects")]
    pub live_objects: Arc<sockudo_live_objects::LiveObjects>,
    #[cfg(feature = "live-objects")]
    object_subscriptions: Arc<FastDashMap<SocketId, live_objects::Subscriptions>>,
    pub(crate) app_manager: Arc<dyn AppManager + Send + Sync>,
    pub(crate) connection_manager: Arc<dyn ConnectionManager + Send + Sync>,
    pub(crate) local_adapter: Option<Arc<crate::local_adapter::LocalAdapter>>,
    pub(crate) cache_manager: Arc<dyn CacheManager + Send + Sync>,
    pub(crate) metrics: Option<Arc<dyn MetricsInterface + Send + Sync>>,
    pub(crate) history_store: Arc<dyn HistoryStore + Send + Sync>,
    pub(crate) annotation_store: Arc<dyn AnnotationStore + Send + Sync>,
    pub(crate) version_store: Arc<dyn VersionStore + Send + Sync>,
    #[cfg(feature = "ai-transport")]
    pub(crate) ai_rollup_engine: Option<Arc<RollupEngine>>,
    #[cfg(feature = "ai-transport")]
    pub(crate) ai_observability_tracker: Option<Arc<AiObservabilityTracker>>,
    #[cfg(feature = "ai-transport")]
    ai_worker_lifecycle: Option<Arc<AiWorkerLifecycle>>,
    pub(crate) presence_history_store: Arc<dyn PresenceHistoryStore + Send + Sync>,
    realtime_egress_tap: Option<Arc<dyn RealtimeEgressTap>>,
    webhook_integration: Option<Arc<WebhookIntegration>>,
    client_event_limiters: Arc<FastDashMap<SocketId, SharedRateLimiter>>,
    message_limiters: Arc<FastDashMap<SocketId, SharedRateLimiter>>,
    presence_update_limiters: Arc<FastDashMap<SocketId, SharedRateLimiter>>,
    history_request_limits: Arc<FastDashMap<SocketId, Arc<Semaphore>>>,
    publish_order_gates: Arc<FastDashMap<String, Arc<ChannelPublishGate>>>,
    watchlist_manager: Arc<WatchlistManager>,
    server_options: Arc<ServerOptions>,
    capacity: Arc<readiness::Capacity>,
    cleanup_queue: Option<crate::cleanup::CleanupSender>,
    socket_tasks: tokio_util::task::TaskTracker,
    disconnect_tasks: tokio_util::task::TaskTracker,
    cleanup_consecutive_failures: Arc<AtomicUsize>,
    cleanup_circuit_breaker_opened_at: Arc<AtomicU64>,
    #[cfg(feature = "delta")]
    delta_compression: Arc<sockudo_delta::DeltaCompressionManager>,
    /// Presence manager for race-safe presence channel operations
    pub(crate) presence_manager: Arc<PresenceManager>,
    /// Protocol-neutral authority for virtual/current presence members.
    presence_registry: Arc<PresenceRegistry>,
    #[cfg(feature = "recovery")]
    /// Replay buffer for connection recovery (enabled via config)
    pub(crate) replay_buffer: Option<Arc<crate::replay_buffer::ReplayBuffer>>,
    #[cfg(feature = "recovery")]
    /// Resume positions parked until the socket's matching subscription succeeds.
    /// Bounded per socket and removed with the socket's other per-connection state.
    pub(crate) pending_resumes: Arc<FastDashMap<SocketId, recovery::PendingResumes>>,
    /// Shared with the server runtime. Flipped to false on shutdown so the handler
    /// stops accepting new connections and `/up` reports draining.
    running: Arc<AtomicBool>,
    /// Independent sampler used only for new-connection admission.
    memory_pressure_monitor: Arc<MemoryPressureMonitor>,
}

/// Builder for constructing a `ConnectionHandler` without feature-gated function parameters.
pub struct ConnectionHandlerBuilder {
    app_manager: Arc<dyn AppManager + Send + Sync>,
    connection_manager: Arc<dyn ConnectionManager + Send + Sync>,
    local_adapter: Option<Arc<crate::local_adapter::LocalAdapter>>,
    cache_manager: Arc<dyn CacheManager + Send + Sync>,
    metrics: Option<Arc<dyn MetricsInterface + Send + Sync>>,
    history_store: Option<Arc<dyn HistoryStore + Send + Sync>>,
    annotation_store: Option<Arc<dyn AnnotationStore + Send + Sync>>,
    version_store: Option<Arc<dyn VersionStore + Send + Sync>>,
    presence_history_store: Option<Arc<dyn PresenceHistoryStore + Send + Sync>>,
    presence_manager: Option<Arc<PresenceManager>>,
    presence_registry: Option<Arc<PresenceRegistry>>,
    realtime_egress_tap: Option<Arc<dyn RealtimeEgressTap>>,
    webhook_integration: Option<Arc<WebhookIntegration>>,
    server_options: ServerOptions,
    cleanup_queue: Option<crate::cleanup::CleanupSender>,
    #[cfg(feature = "delta")]
    delta_compression: Option<Arc<sockudo_delta::DeltaCompressionManager>>,
    running: Option<Arc<AtomicBool>>,
}

impl ConnectionHandlerBuilder {
    pub fn new(
        app_manager: Arc<dyn AppManager + Send + Sync>,
        connection_manager: Arc<dyn ConnectionManager + Send + Sync>,
        cache_manager: Arc<dyn CacheManager + Send + Sync>,
        server_options: ServerOptions,
    ) -> Self {
        Self {
            app_manager,
            connection_manager,
            local_adapter: None,
            cache_manager,
            metrics: None,
            history_store: None,
            annotation_store: None,
            version_store: None,
            presence_history_store: None,
            presence_manager: None,
            presence_registry: None,
            realtime_egress_tap: None,
            webhook_integration: None,
            server_options,
            cleanup_queue: None,
            #[cfg(feature = "delta")]
            delta_compression: None,
            running: None,
        }
    }

    pub fn local_adapter(mut self, adapter: Arc<crate::local_adapter::LocalAdapter>) -> Self {
        self.local_adapter = Some(adapter);
        self
    }

    pub fn metrics(mut self, metrics: Arc<dyn MetricsInterface + Send + Sync>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn history_store(mut self, history_store: Arc<dyn HistoryStore + Send + Sync>) -> Self {
        self.history_store = Some(history_store);
        self
    }

    pub fn annotation_store(
        mut self,
        annotation_store: Arc<dyn AnnotationStore + Send + Sync>,
    ) -> Self {
        self.annotation_store = Some(annotation_store);
        self
    }

    pub fn version_store(mut self, version_store: Arc<dyn VersionStore + Send + Sync>) -> Self {
        self.version_store = Some(version_store);
        self
    }

    pub fn presence_history_store(
        mut self,
        presence_history_store: Arc<dyn PresenceHistoryStore + Send + Sync>,
    ) -> Self {
        self.presence_history_store = Some(presence_history_store);
        self
    }

    pub fn presence_manager(mut self, presence_manager: Arc<PresenceManager>) -> Self {
        self.presence_manager = Some(presence_manager);
        self
    }

    pub fn presence_registry(mut self, presence_registry: Arc<PresenceRegistry>) -> Self {
        self.presence_registry = Some(presence_registry);
        self
    }

    pub fn realtime_egress_tap(mut self, tap: Arc<dyn RealtimeEgressTap>) -> Self {
        self.realtime_egress_tap = Some(tap);
        self
    }

    pub fn webhook_integration(mut self, wh: Arc<WebhookIntegration>) -> Self {
        self.webhook_integration = Some(wh);
        self
    }

    pub fn cleanup_queue(mut self, queue: crate::cleanup::CleanupSender) -> Self {
        self.cleanup_queue = Some(queue);
        self
    }

    pub fn running(mut self, running: Arc<AtomicBool>) -> Self {
        self.running = Some(running);
        self
    }

    #[cfg(feature = "delta")]
    pub fn delta_compression(mut self, dc: Arc<sockudo_delta::DeltaCompressionManager>) -> Self {
        self.delta_compression = Some(dc);
        self
    }

    pub fn build(self) -> ConnectionHandler {
        #[cfg(feature = "recovery")]
        let replay_buffer = if self.server_options.connection_recovery.enabled {
            Some(Arc::new(crate::replay_buffer::ReplayBuffer::new(
                self.server_options.connection_recovery.max_buffer_size,
                std::time::Duration::from_secs(
                    self.server_options.connection_recovery.buffer_ttl_seconds,
                ),
            )))
        } else {
            None
        };

        #[cfg(feature = "delta")]
        let delta_compression = self.delta_compression.unwrap_or_else(|| {
            Arc::new(sockudo_delta::DeltaCompressionManager::new(
                sockudo_delta::DeltaCompressionConfig::default(),
            ))
        });

        #[cfg(feature = "ai-transport")]
        let ai_rollup_engine = if self.server_options.ai_transport.enabled
            && self.server_options.ai_transport.rollup.enabled
        {
            let rollup = &self.server_options.ai_transport.rollup;
            Some(Arc::new(RollupEngine::new(RollupConfig {
                enabled: rollup.enabled,
                window_ms: rollup.default_window_ms,
                orphan_ttl_ms: rollup.orphan_ttl_ms,
                shards: rollup.shards,
                max_active_streams_per_channel: self
                    .server_options
                    .ai_transport
                    .max_open_streaming_messages_per_channel,
            })))
        } else {
            None
        };

        #[cfg(feature = "ai-transport")]
        let ai_worker_lifecycle = self
            .server_options
            .ai_transport
            .enabled
            .then(|| Arc::new(AiWorkerLifecycle::new()));

        if let Some(tap) = self.realtime_egress_tap.as_ref() {
            self.connection_manager
                .set_realtime_egress_tap(Arc::clone(tap));
        }

        let memory_pressure_observer = self.metrics.as_ref().map(|metrics| {
            let metrics = Arc::clone(metrics);
            Arc::new(move |shedding| metrics.update_memory_pressure_shedding(shedding))
                as MemoryPressureObserver
        });
        let memory_pressure_monitor = MemoryPressureMonitor::new(
            &self.server_options.http_api.accept_traffic,
            memory_pressure_observer,
        );

        #[cfg(feature = "live-objects")]
        let live_objects = {
            let objects = if uses_history_object_store(&self.server_options) {
                self.history_store
                    .as_ref()
                    .and_then(|store| store.clone().live_object_store())
                    .map(sockudo_live_objects::LiveObjects::with_store)
                    .unwrap_or_default()
            } else if uses_shared_object_store(&self.server_options) {
                sockudo_live_objects::LiveObjects::shared(self.cache_manager.clone())
            } else {
                sockudo_live_objects::LiveObjects::default()
            };
            Arc::new(objects.configured(self.server_options.live_objects))
        };
        let handler = ConnectionHandler {
            #[cfg(feature = "live-objects")]
            live_objects,
            #[cfg(feature = "live-objects")]
            object_subscriptions: Arc::new(fast_dashmap()),
            app_manager: self.app_manager,
            connection_manager: self.connection_manager,
            local_adapter: self.local_adapter,
            cache_manager: self.cache_manager,
            metrics: self.metrics,
            history_store: self
                .history_store
                .unwrap_or_else(|| Arc::new(NoopHistoryStore)),
            annotation_store: self
                .annotation_store
                .unwrap_or_else(|| Arc::new(MemoryAnnotationStore::new())),
            version_store: self
                .version_store
                .unwrap_or_else(|| Arc::new(NoopVersionStore)),
            #[cfg(feature = "ai-transport")]
            ai_rollup_engine,
            #[cfg(feature = "ai-transport")]
            ai_observability_tracker: self
                .server_options
                .ai_transport
                .enabled
                .then(|| Arc::new(AiObservabilityTracker::default())),
            #[cfg(feature = "ai-transport")]
            ai_worker_lifecycle,
            presence_history_store: self
                .presence_history_store
                .unwrap_or_else(|| Arc::new(NoopPresenceHistoryStore)),
            realtime_egress_tap: self.realtime_egress_tap,
            webhook_integration: self.webhook_integration,
            client_event_limiters: Arc::new(fast_dashmap()),
            message_limiters: Arc::new(fast_dashmap()),
            presence_update_limiters: Arc::new(fast_dashmap()),
            history_request_limits: Arc::new(fast_dashmap()),
            publish_order_gates: Arc::new(fast_dashmap()),
            watchlist_manager: Arc::new(WatchlistManager::new()),
            server_options: Arc::new(self.server_options),
            capacity: Arc::new(readiness::Capacity::default()),
            cleanup_queue: self.cleanup_queue,
            socket_tasks: tokio_util::task::TaskTracker::new(),
            disconnect_tasks: tokio_util::task::TaskTracker::new(),
            cleanup_consecutive_failures: Arc::new(AtomicUsize::new(0)),
            cleanup_circuit_breaker_opened_at: Arc::new(AtomicU64::new(0)),
            #[cfg(feature = "delta")]
            delta_compression,
            presence_manager: self
                .presence_manager
                .unwrap_or_else(|| Arc::new(PresenceManager::new())),
            presence_registry: self
                .presence_registry
                .unwrap_or_else(|| Arc::new(PresenceRegistry::default())),
            #[cfg(feature = "recovery")]
            replay_buffer,
            #[cfg(feature = "recovery")]
            pending_resumes: Arc::new(fast_dashmap()),
            running: self
                .running
                .unwrap_or_else(|| Arc::new(AtomicBool::new(true))),
            memory_pressure_monitor,
        };

        #[cfg(feature = "live-objects")]
        if handler.live_objects.is_shared() {
            handler
                .connection_manager
                .wire_live_objects(&handler.live_objects);
        }
        handler.memory_pressure_monitor.start();

        #[cfg(feature = "ai-transport")]
        if handler.server_options.ai_transport.enabled {
            let lifecycle = handler
                .ai_worker_lifecycle
                .as_ref()
                .expect("enabled AI transport must have worker lifecycle")
                .clone();
            if let Some(engine) = handler.ai_rollup_engine.as_ref() {
                let mut worker_handler = handler.clone();
                worker_handler.ai_worker_lifecycle = None;
                start_rollup_worker(
                    worker_handler,
                    Arc::clone(&lifecycle),
                    Arc::clone(engine),
                    handler.server_options.ai_transport.rollup.wheel_tick_ms,
                );
            }
            let mut orphan_handler = handler.clone();
            orphan_handler.ai_worker_lifecycle = None;
            start_ai_stream_orphan_worker(
                orphan_handler,
                lifecycle,
                handler
                    .server_options
                    .ai_transport
                    .rollup
                    .wheel_tick_ms
                    .max(1_000),
            );
        }

        handler
    }
}

#[cfg(feature = "ai-transport")]
fn start_ai_stream_orphan_worker(
    handler: ConnectionHandler,
    lifecycle: Arc<AiWorkerLifecycle>,
    wheel_tick_ms: u64,
) {
    let cancellation = lifecycle.token();
    lifecycle.spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_millis(wheel_tick_ms));
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = interval.tick() => {}
            }
            let now_ms = sockudo_core::history::now_ms();
            let max_idle_ms = handler
                .server_options
                .ai_transport
                .rollup
                .orphan_ttl_ms
                .min(i64::MAX as u64) as i64;
            handler.expire_ai_observability_streams(now_ms, max_idle_ms);
            if let Err(error) = handler.sweep_ai_stream_orphans_once(now_ms).await {
                warn!(error = %error, "failed to sweep AI stream orphan registry");
            }
        }
    });
}

#[cfg(feature = "live-objects")]
fn uses_history_object_store(options: &ServerOptions) -> bool {
    options.history.enabled
        && options.history.backend != sockudo_core::options::HistoryBackend::Memory
}

#[cfg(feature = "live-objects")]
fn uses_shared_object_store(options: &ServerOptions) -> bool {
    use sockudo_core::options::CacheDriver;
    matches!(
        options.cache.driver,
        CacheDriver::Redis | CacheDriver::RedisCluster
    )
}

impl ConnectionHandler {
    #[cfg(feature = "live-objects")]
    /// A process-local authority cannot safely serve a distributed channel.
    pub fn supports_live_objects(&self) -> bool {
        self.live_objects.is_shared()
            || (!uses_history_object_store(&self.server_options)
                && self.server_options.adapter.driver
                    == sockudo_core::options::AdapterDriver::Local
                && !self.server_options.server_role.is_api()
                && self.connection_manager.as_horizontal_adapter().is_none())
    }

    /// Wait for socket readers and their detached disconnect producers after admission closes.
    pub async fn drain_connection_cleanup(&self) {
        self.socket_tasks.close();
        self.socket_tasks.wait().await;
        self.disconnect_tasks.close();
        self.disconnect_tasks.wait().await;
    }

    fn remove_socket_limiters(&self, socket_id: &SocketId) {
        self.client_event_limiters.remove(socket_id);
        self.message_limiters.remove(socket_id);
        self.presence_update_limiters.remove(socket_id);
        self.history_request_limits.remove(socket_id);
        #[cfg(feature = "live-objects")]
        self.object_subscriptions.remove(socket_id);
        #[cfg(feature = "recovery")]
        self.pending_resumes.remove(socket_id);
    }

    /// Stop AI background workers and wait for the bounded rollup shutdown drain.
    pub async fn shutdown_ai_workers(&self) {
        #[cfg(feature = "ai-transport")]
        if let Some(lifecycle) = self.ai_worker_lifecycle.as_ref() {
            lifecycle.shutdown().await;
        }
    }

    async fn acquire_channel_publish_permit(
        &self,
        app_id: &str,
        channel: &str,
    ) -> Result<ChannelPublishPermit> {
        let key = format!("{app_id}\0{channel}");
        let gate = self
            .publish_order_gates
            .entry(key.clone())
            .or_insert_with(|| Arc::new(ChannelPublishGate::new()))
            .clone();
        let previous = gate.waiters.fetch_add(1, Ordering::AcqRel);
        if previous >= MAX_CHANNEL_PUBLISH_WAITERS {
            gate.waiters.fetch_sub(1, Ordering::AcqRel);
            return Err(Error::OverCapacity);
        }
        let waiter = ChannelPublishWaiter(Arc::clone(&gate));
        let permit = Arc::clone(&gate.semaphore)
            .acquire_owned()
            .await
            .map_err(|_| Error::ConnectionClosed("publish order gate closed".to_string()))?;
        drop(waiter);
        Ok(ChannelPublishPermit {
            key,
            gate,
            gates: Arc::clone(&self.publish_order_gates),
            permit: Some(permit),
        })
    }

    /// Create a new `ConnectionHandlerBuilder`.
    pub fn builder(
        app_manager: Arc<dyn AppManager + Send + Sync>,
        connection_manager: Arc<dyn ConnectionManager + Send + Sync>,
        cache_manager: Arc<dyn CacheManager + Send + Sync>,
        server_options: ServerOptions,
    ) -> ConnectionHandlerBuilder {
        ConnectionHandlerBuilder::new(
            app_manager,
            connection_manager,
            cache_manager,
            server_options,
        )
    }

    /// Whether the server is still accepting new connections. Returns false once
    /// shutdown has flipped the shared running flag, signalling drain.
    pub fn is_accepting(&self) -> bool {
        self.running.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Whether live socket occupancy permits routing new traffic to this node.
    pub fn is_capacity_ready(&self) -> bool {
        self.capacity.is_ready(
            self.server_options.max_connections,
            &self.server_options.http_api.readiness,
        )
    }

    /// Whether memory pressure is currently closing only new-connection admission.
    pub fn is_memory_pressure_shedding(&self) -> bool {
        self.memory_pressure_monitor.is_shedding()
    }

    /// Latest memory-pressure state for operational endpoints.
    pub fn memory_pressure_snapshot(&self) -> MemoryPressureSnapshot {
        self.memory_pressure_monitor.snapshot()
    }

    /// Record one connection rejected by the memory-pressure admission gate.
    pub fn mark_memory_pressure_rejection(&self) {
        if let Some(metrics) = self.metrics.as_ref() {
            metrics.mark_memory_pressure_rejection();
            metrics.mark_ws_admission_rejection(WsAdmissionRejection::MemoryPressure);
        }
    }

    pub fn mark_ws_admission_rejection(&self, reason: WsAdmissionRejection) {
        if let Some(metrics) = &self.metrics {
            metrics.mark_ws_admission_rejection(reason);
        }
    }

    /// Get a reference to the presence manager
    pub fn presence_manager(&self) -> &Arc<PresenceManager> {
        &self.presence_manager
    }

    pub fn presence_registry(&self) -> &Arc<PresenceRegistry> {
        &self.presence_registry
    }

    /// Deliver presence locally and replicate it horizontally through a
    /// dedicated internal envelope that is never sent to Protocol V1 sockets.
    pub async fn fanout_presence(
        &self,
        app_id: &str,
        channel: &str,
        replication: PresenceReplication,
    ) -> Result<()> {
        if let Some(tap) = self.realtime_egress_tap.as_ref() {
            tap.deliver_presence(app_id, channel, &replication)?;
        }
        self.connection_manager
            .send_presence_replication(app_id, channel, replication)
            .await
    }

    pub fn app_manager(&self) -> &Arc<dyn AppManager + Send + Sync> {
        &self.app_manager
    }

    pub fn server_options(&self) -> &ServerOptions {
        &self.server_options
    }

    pub fn webhook_integration(&self) -> &Option<Arc<WebhookIntegration>> {
        &self.webhook_integration
    }

    /// Whether live fanout applies tag filters; gate drains must match it.
    #[cfg(feature = "tag-filtering")]
    pub(crate) fn tag_filtering_enabled(&self) -> bool {
        self.local_adapter
            .as_ref()
            .is_none_or(|adapter| adapter.is_tag_filtering_enabled())
    }

    /// Without the feature, live fanout never filters, so gate drains must not either.
    #[cfg(not(feature = "tag-filtering"))]
    pub(crate) fn tag_filtering_enabled(&self) -> bool {
        false
    }

    pub fn metrics(&self) -> &Option<Arc<dyn MetricsInterface + Send + Sync>> {
        &self.metrics
    }

    pub fn connection_manager(&self) -> &Arc<dyn ConnectionManager + Send + Sync> {
        &self.connection_manager
    }

    pub fn cache_manager(&self) -> &Arc<dyn CacheManager + Send + Sync> {
        &self.cache_manager
    }

    pub fn history_store(&self) -> &Arc<dyn HistoryStore + Send + Sync> {
        &self.history_store
    }

    pub fn annotation_store(&self) -> &Arc<dyn AnnotationStore + Send + Sync> {
        &self.annotation_store
    }

    pub fn version_store(&self) -> &Arc<dyn VersionStore + Send + Sync> {
        &self.version_store
    }

    pub fn presence_history_store(&self) -> &Arc<dyn PresenceHistoryStore + Send + Sync> {
        &self.presence_history_store
    }

    #[cfg(feature = "recovery")]
    pub fn replay_buffer(&self) -> Option<&Arc<crate::replay_buffer::ReplayBuffer>> {
        self.replay_buffer.as_ref()
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn handle_socket(
        &self,
        socket: WebSocket,
        app_key: String,
        origin: Option<String>,
        protocol_version: ProtocolVersion,
        wire_format: WireFormat,
        echo_messages: bool,
        append_mode: sockudo_protocol::AppendMode,
        initial_token: Option<String>,
    ) -> Result<()> {
        // Early validation and setup
        let _socket_task = self.socket_tasks.token();
        if !self.is_accepting() {
            self.mark_ws_admission_rejection(WsAdmissionRejection::Draining);
            return Err(Error::ConnectionClosed("server shutting down".into()));
        }
        // Large sub-futures here are boxed: they run once or briefly, and inline they would be
        // reserved for the whole lifetime of every connection's future.
        let app_config = match Box::pin(self.validate_and_get_app(&app_key)).await {
            Ok(app) => app,
            Err(e) => {
                match &e {
                    Error::ApplicationNotFound => {
                        self.mark_ws_admission_rejection(WsAdmissionRejection::AppNotFound);
                    }
                    Error::ApplicationDisabled => {
                        self.mark_ws_admission_rejection(WsAdmissionRejection::AppDisabled);
                    }
                    _ => {}
                }
                // Track application validation errors
                if let Some(ref metrics) = self.metrics {
                    let error_type = match &e {
                        Error::ApplicationNotFound => "app_not_found",
                        Error::ApplicationDisabled => "app_disabled",
                        _ => "app_validation_failed",
                    };
                    metrics.mark_connection_error(&app_key, error_type);
                }
                return Err(e);
            }
        };

        // Origin validation will happen after WebSocket upgrade to allow error message sending
        let (socket_rx, mut socket_tx) = socket.split();

        // Validate origin AFTER WebSocket establishment to allow error message sending
        if let Some(allowed_origins) = app_config.allowed_origins_ref()
            && !allowed_origins.is_empty()
        {
            use crate::handler::origin_validation::OriginValidator;

            // If no origin header is provided, reject the connection
            let origin_str = origin.as_deref().unwrap_or("");

            if !OriginValidator::validate_origin(origin_str, allowed_origins) {
                self.mark_ws_admission_rejection(WsAdmissionRejection::Origin);
                // Track origin validation errors
                if let Some(ref metrics) = self.metrics {
                    metrics.mark_connection_error(&app_config.id, "origin_not_allowed");
                }

                // Send error message directly through the raw WebSocket before closing
                // Create and send the error message
                let error_message = PusherMessage::error(
                    u32::from(Error::OriginNotAllowed.close_code()),
                    Error::OriginNotAllowed.to_string(),
                    None,
                );

                if let Ok(payload) =
                    sockudo_protocol::wire::serialize_message(&error_message, wire_format)
                {
                    let send_result = if wire_format.is_binary() {
                        socket_tx.send(Message::Binary(payload.into())).await
                    } else {
                        let payload_str = String::from_utf8(payload).map_err(|e| {
                            sockudo_ws::Error::Io(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                format!("invalid utf-8 payload: {e}"),
                            ))
                        });
                        match payload_str {
                            Ok(payload_str) => socket_tx.send(Message::text(payload_str)).await,
                            Err(e) => Err(e),
                        }
                    };
                    if let Err(e) = send_result {
                        warn!(error = %e, "origin rejection message send failed");
                    }
                } else {
                    warn!("origin rejection message serialization failed");
                }

                // Send close frame
                if let Err(e) = socket_tx
                    .close(
                        Error::OriginNotAllowed.close_code(),
                        &Error::OriginNotAllowed.to_string(),
                    )
                    .await
                {
                    warn!(error = %e, "origin rejection close frame send failed");
                }

                // Ensure frames are flushed
                if let Err(e) = socket_tx.flush().await {
                    warn!(error = %e, "origin rejection websocket flush failed");
                }

                return Err(Error::OriginNotAllowed);
            }
        }

        // Initialize socket with atomic quota check
        let socket_id = SocketId::new();
        tracing::Span::current().record("app_id", app_config.id.as_str());
        tracing::Span::current().record("socket_id", socket_id.to_string());
        let mut live_connection = Box::pin(self.initialize_socket_with_quota_check(
            socket_id,
            socket_tx,
            &app_config,
            SocketWireOptions {
                protocol_version,
                wire_format,
                echo_messages,
                append_mode,
            },
        ))
        .await?;
        // A validated upgrade can finish registration after the shutdown snapshot.
        if !self.is_accepting() {
            self.mark_ws_admission_rejection(WsAdmissionRejection::Draining);
            let outcome = if let Some(socket) = self
                .connection_manager
                .get_connection(&socket_id, &app_config.id)
                .await
            {
                socket
                    .shutdown_close_target()
                    .close(Some(&socket), ShutdownCloseTarget::TIMEOUT)
                    .await
            } else {
                None
            };
            if let (Some(metrics), Some(outcome)) = (&self.metrics, outcome) {
                metrics.mark_ws_shutdown_close(outcome);
            }
            live_connection.release();
            self.cleanup_socket(&socket_id, &app_config).await;
            return match outcome {
                Some(
                    outcome @ (WsShutdownCloseOutcome::QueueFull
                    | WsShutdownCloseOutcome::WriteFailed
                    | WsShutdownCloseOutcome::LockTimeout
                    | WsShutdownCloseOutcome::FlushTimeout),
                ) => Err(Error::Internal(format!(
                    "shutdown close failed: {}",
                    outcome.as_str()
                ))),
                _ => Ok(()),
            };
        }
        // Wrapped in an async block so any early return still reaches cleanup_socket below.
        let result = async {
            // Setup rate limiting if needed
            Box::pin(self.setup_rate_limiting(&socket_id, &app_config)).await?;
            Box::pin(self.setup_message_rate_limiting(&socket_id, &app_config)).await?;

            if let Some(token) = initial_token.as_deref() {
                let auth_result = Box::pin(async {
                    if protocol_version != ProtocolVersion::V2 {
                        return Err(Error::Auth(
                            "capability tokens require protocol V2".to_string(),
                        ));
                    }
                    let context = self.validate_connection_token(&app_config, token).await?;
                    self.apply_connection_token(&socket_id, &app_config, context, false)
                        .await
                })
                .await;

                if let Err(error) = auth_result {
                    if matches!(&error, Error::Auth(_)) {
                        self.mark_ws_admission_rejection(WsAdmissionRejection::Authentication);
                    }
                    let _ =
                        Box::pin(self.send_error(&app_config.id, &socket_id, &error, None)).await;
                    let _ = Box::pin(self.close_connection(
                        &socket_id,
                        &app_config,
                        error.close_code(),
                        &error.to_string(),
                    ))
                    .await;
                    return Err(error);
                }
            }

            // Keep the split transport alive until the reader has published its
            // terminal observation and completed any peer Close handshake.
            let termination = Box::pin(
                self.connection_manager
                    .get_connection(&socket_id, &app_config.id),
            )
            .await
            .map(|conn| conn.termination_handle())
            .unwrap_or_default();
            let reader_shutdown = termination.attach_reader();

            // Send connection established
            Box::pin(self.send_connection_established(&app_config.id, &socket_id)).await?;

            // Setup timeouts
            Box::pin(self.setup_initial_timeouts(&socket_id, &app_config)).await?;

            // Main message loop
            let result = self
                .run_message_loop(
                    socket_rx,
                    &socket_id,
                    &app_config,
                    &termination,
                    &mut live_connection,
                )
                .await;
            live_connection.release();
            let cause = termination.cause();
            if let Some(metrics) = &self.metrics {
                metrics.mark_ws_session_end(cause);
            }
            let span = tracing::Span::current();
            span.record("sockudo.ws.disconnect_reason", cause.as_str());
            if cause == DisconnectCause::TransportError {
                span.record("error.type", cause.as_str());
                span.record("otel.status_code", "ERROR");
            }
            debug!(%socket_id, reason = cause.as_str(), "websocket session ended");
            drop(reader_shutdown);
            match result? {
                SocketLoopExit::Ended => Ok(()),
                SocketLoopExit::PeerClose => {
                    Box::pin(self.handle_peer_close(&app_config.id, &socket_id)).await
                }
                SocketLoopExit::FatalError => {
                    Box::pin(self.handle_disconnect(&app_config.id, &socket_id)).await
                }
            }
        }
        .await;

        live_connection.release();
        Box::pin(self.cleanup_socket(&socket_id, &app_config)).await;

        result
    }

    /// Reserve node and app slots, then register the socket. The returned
    /// reservation keeps both slots held until the connection closes.
    async fn initialize_socket_with_quota_check(
        &self,
        socket_id: SocketId,
        mut socket_tx: WebSocketWriter,
        app_config: &App,
        wire_options: SocketWireOptions,
    ) -> Result<readiness::LiveConnection> {
        // Memory pressure closes admission only; established sockets remain untouched.
        if self.is_memory_pressure_shedding() {
            self.mark_memory_pressure_rejection();
            Self::send_error_frame(
                &mut socket_tx,
                &Error::OverCapacity,
                wire_options.wire_format,
            )
            .await;
            return Err(Error::OverCapacity);
        }

        // Reserve before registration: `add_socket` awaits app lookup, so a
        // check-then-register admission lets concurrent upgrades overshoot.
        let live_connection = match self.capacity.try_reserve(
            &app_config.id,
            self.server_options.max_connections,
            app_config.max_connections_limit(),
        ) {
            Ok(reservation) => reservation,
            Err(error) => {
                match &error {
                    Error::OverCapacity => {
                        self.mark_ws_admission_rejection(WsAdmissionRejection::NodeCapacity);
                    }
                    Error::OverConnectionQuota => {
                        self.mark_ws_admission_rejection(WsAdmissionRejection::AppQuota);
                    }
                    _ => {}
                }
                Self::send_error_frame(&mut socket_tx, &error, wire_options.wire_format).await;
                return Err(error);
            }
        };

        // The reservation above only bounds this node. A clustered adapter
        // reports peer sockets from `get_sockets_count`, so the app quota is
        // checked across the cluster before the socket is registered.
        if app_config.max_connections_limit() > 0
            && self.connection_manager.as_horizontal_adapter().is_some()
        {
            let cluster_count = self
                .connection_manager
                .get_sockets_count(&app_config.id)
                .await
                .map_err(|e| {
                    error!(app_id = %app_config.id, error = %e, "socket count lookup failed");
                    Error::Internal("Failed to check connection quota".to_string())
                })?;
            if cluster_count >= app_config.max_connections_limit() as usize {
                self.mark_ws_admission_rejection(WsAdmissionRejection::AppQuota);
                Self::send_error_frame(
                    &mut socket_tx,
                    &Error::OverConnectionQuota,
                    wire_options.wire_format,
                )
                .await;
                return Err(Error::OverConnectionQuota);
            }
        }

        // Remove any existing connection with the same socket_id (should be rare).
        // Balance the unconditional mark_new_connection below for the replaced
        // socket, otherwise the gauge leaks.
        if let Some(conn) = self
            .connection_manager
            .get_connection(&socket_id, &app_config.id)
            .await
        {
            self.connection_manager
                .cleanup_connection(&app_config.id, conn)
                .await;
            if let Some(metrics) = &self.metrics {
                metrics.mark_disconnection(&app_config.id, &socket_id);
            }
        }

        let buffer_config = self.server_options.websocket.to_buffer_config();
        self.connection_manager
            .add_socket(
                socket_id,
                socket_tx,
                &app_config.id,
                Arc::clone(&self.app_manager),
                buffer_config,
                wire_options.protocol_version,
                wire_options.wire_format,
                wire_options.echo_messages,
                wire_options.append_mode,
            )
            .await
            .inspect_err(|error| {
                if matches!(error, Error::ApplicationNotFound) {
                    self.mark_ws_admission_rejection(WsAdmissionRejection::AppNotFound);
                }
            })?;

        if let Some(metrics) = &self.metrics {
            metrics.mark_new_connection(&app_config.id, &socket_id);
        }

        Ok(live_connection)
    }

    async fn validate_and_get_app(&self, app_key: &str) -> Result<App> {
        match self.app_manager.find_by_key(app_key).await {
            Ok(Some(app)) if app.enabled => Ok(app),
            Ok(Some(_)) => Err(Error::ApplicationDisabled),
            Ok(None) => Err(Error::ApplicationNotFound),
            Err(e) => {
                error!(error = %e, "app lookup failed");
                Err(Error::Internal("App lookup failed".to_string()))
            }
        }
    }

    async fn run_message_loop(
        &self,
        mut reader: WebSocketReader,
        socket_id: &SocketId,
        app_config: &App,
        termination: &SocketTermination,
        live_connection: &mut readiness::LiveConnection,
    ) -> Result<SocketLoopExit> {
        let shutdown_token = termination.shutdown_token();
        loop {
            let next = if let Some(token) = shutdown_token {
                tokio::select! {
                    biased;
                    _ = token.cancelled() => {
                        debug!(socket_id = %socket_id, "socket reader cancelled");
                        break;
                    }
                    msg = reader.next() => msg,
                }
            } else {
                reader.next().await
            };

            let next = match next {
                Some(n) => n,
                None => {
                    live_connection.release();
                    termination.finish_reader_eof().await;
                    break;
                }
            };

            let message = match next {
                Ok(m) => m,
                Err(e)
                    if matches!(
                        &e,
                        sockudo_ws::Error::HeartbeatTimeout | sockudo_ws::Error::IdleTimeout
                    ) =>
                {
                    live_connection.release();
                    termination.record(DisconnectCause::from_websocket_error(&e));
                    warn!(
                        socket_id = %socket_id,
                        error = %e,
                        "native websocket activity timeout reached"
                    );
                    break;
                }
                Err(e) => {
                    termination.record(DisconnectCause::from_websocket_error(&e));
                    return Err(Error::WebSocket(e));
                }
            };
            match message {
                Message::Close(_) => {
                    termination.record(DisconnectCause::ClientClose);
                    live_connection.release();
                    debug!(socket_id = %socket_id, "socket close frame received");
                    // Cleanup drops the split halves; let the Close reply leave first.
                    Box::pin(sockudo_core::websocket::finish_peer_close(&mut reader)).await;
                    return Ok(SocketLoopExit::PeerClose);
                }
                Message::Text(_) | Message::Binary(_) => {
                    if let Err(MessageError { error: e, channel }) =
                        Box::pin(self.handle_message(message, socket_id, app_config.clone())).await
                    {
                        if e.is_fatal() {
                            termination.record(DisconnectCause::FatalError);
                            error!(
                                socket_id = %socket_id,
                                channel = channel.as_deref(),
                                error = %e,
                                "socket message handling failed"
                            );
                            Box::pin(self.handle_fatal_error(socket_id, app_config, &e)).await?;
                            return Ok(SocketLoopExit::FatalError);
                        } else if matches!(&e, Error::ConnectionClosed(_)) {
                            debug!(socket_id = %socket_id, error = %e, "socket message handling stopped");
                            break;
                        } else if matches!(
                            &e,
                            Error::Auth(_) | Error::InvalidSignature | Error::InvalidKey
                        ) {
                            warn!(
                                socket_id = %socket_id,
                                channel = channel.as_deref(),
                                error = %e,
                                "socket message rejected by authentication"
                            );
                        } else {
                            error!(
                                socket_id = %socket_id,
                                channel = channel.as_deref(),
                                error = %e,
                                "socket message handling failed"
                            );
                        }
                        // Send pusher:error (or sockudo:error on V2) with channel when known
                        if let Err(send_err) =
                            Box::pin(self.send_error(&app_config.id, socket_id, &e, channel)).await
                        {
                            error!(socket_id = %socket_id, error = %send_err, "socket error response send failed");
                        }
                    }
                }
                Message::Ping(_) | Message::Pong(_) => {
                    Box::pin(self.handle_ping_frame(socket_id, app_config)).await?;
                }
            }
        }

        Ok(SocketLoopExit::Ended)
    }

    #[tracing::instrument(
        name = "websocket.message",
        target = "sockudo_telemetry",
        level = "trace",
        skip_all,
        fields(
            otel.kind = "consumer",
            messaging.operation.name = "process",
            network.protocol.name = "websocket",
            app_id = %app_config.id,
            socket_id = %socket_id,
        )
    )]
    async fn handle_message(
        &self,
        message: Message,
        socket_id: &SocketId,
        app_config: App,
    ) -> std::result::Result<(), MessageError> {
        let t0 = std::time::Instant::now();

        // Update activity timeout
        self.update_activity_timeout(&app_config.id, socket_id)
            .await?;

        // Parse message
        let wire_format = self
            .connection_manager
            .get_connection(socket_id, &app_config.id)
            .await
            .map(|conn| conn.wire_format)
            .unwrap_or(WireFormat::Json);

        let parsed = match self.parse_message(&message, wire_format) {
            Ok(msg) => msg,
            Err(e) => {
                // Track message parsing errors
                if let Some(ref metrics) = self.metrics {
                    let error_type = match &e {
                        Error::InvalidMessageFormat(_) => "invalid_message_format",
                        _ => "message_parse_error",
                    };
                    metrics.mark_connection_error(&app_config.id, error_type);
                }
                return Err(e.into());
            }
        };

        let event_name = match parsed.event.as_deref() {
            Some(name) => name,
            None => {
                // Track missing event name errors
                if let Some(ref metrics) = self.metrics {
                    metrics.mark_connection_error(&app_config.id, "missing_event_name");
                }
                return Err(Error::InvalidEventName("Event name is required".into()).into());
            }
        };

        // Track WebSocket message received metrics
        if let Some(ref metrics) = self.metrics {
            let payload_size = match &message {
                Message::Text(b) | Message::Binary(b) => b.len(),
                _ => 0,
            };
            metrics.mark_ws_message_received(&app_config.id, payload_size);
        }

        debug!(
            %socket_id,
            event = %event_name,
            payload_bytes = match &message {
                Message::Text(bytes) | Message::Binary(bytes) => bytes.len(),
                _ => 0,
            },
            "Received WebSocket message"
        );

        // Check all-message rate limit first
        self.check_message_rate_limit(socket_id, &app_config)
            .await?;

        // Handle rate limiting for client events
        if event_name.starts_with(CLIENT_EVENT_PREFIX) || is_ai_event(event_name) {
            self.check_client_event_rate_limit(socket_id, &app_config, event_name)
                .await?;
        }

        // Route message to appropriate handler using canonical event names.
        // This accepts both pusher: and sockudo: prefixes transparently.
        use sockudo_protocol::protocol_version::*;
        let canonical = ProtocolVersion::parse_any_protocol_event(event_name);
        match canonical {
            Some((CANONICAL_PING, _)) => self.handle_ping(&app_config.id, socket_id).await?,
            Some((CANONICAL_SUBSCRIBE, _)) => {
                let t1 = t0.elapsed().as_micros();
                let request = match SubscriptionRequest::from_message(
                    &parsed,
                    &self.server_options.event_name_filtering,
                ) {
                    Ok(request) => request,
                    Err(error) => {
                        let channel = parsed
                            .data
                            .as_ref()
                            .and_then(MessageData::channel_name)
                            .map(Cow::into_owned);
                        self.record_channel_subscription_error(
                            &app_config.id,
                            channel.as_deref(),
                            SubscriptionErrorKind::ValidationFailed.as_str(),
                        );
                        return Err(MessageError::with_channel(error, channel, &app_config));
                    }
                };
                let channel = request.channel.clone();
                let result = self
                    .handle_subscribe_request(socket_id, &app_config, request)
                    .await;
                let total = t0.elapsed().as_micros();
                debug!(
                    socket_id = %socket_id,
                    total_us = total,
                    parse_to_handler_us = t1,
                    handler_us = total - t1,
                    "subscription handling timing"
                );
                result.map_err(|error| {
                    MessageError::with_channel(error, Some(channel), &app_config)
                })?;
            }
            Some((CANONICAL_UNSUBSCRIBE, _)) => {
                self.handle_unsubscribe(socket_id, &parsed, &app_config)
                    .await?;
            }
            Some((CANONICAL_SIGNIN, _)) => {
                let request = SignInRequest::from_message(&parsed)?;
                self.handle_signin_request(socket_id, &app_config, request)
                    .await?;
            }
            Some((CANONICAL_AUTH, _)) => {
                self.handle_auth_token_refresh(socket_id, &app_config, &parsed)
                    .await?;
            }
            Some((CANONICAL_PONG, _)) => self.handle_pong(&app_config.id, socket_id).await?,
            #[cfg(feature = "delta")]
            Some((CANONICAL_ENABLE_DELTA_COMPRESSION, _)) => {
                self.handle_enable_delta_compression(socket_id).await?;
            }
            #[cfg(feature = "delta")]
            Some((CANONICAL_DELTA_SYNC_ERROR, _)) => {
                self.handle_delta_sync_error(socket_id, &parsed).await?;
            }
            #[cfg(feature = "recovery")]
            Some((CANONICAL_RESUME, _)) => {
                self.handle_resume(socket_id, &app_config, &parsed).await?;
            }
            Some((CANONICAL_CHANNEL_HISTORY, _)) => {
                self.handle_channel_history_request(socket_id, &app_config, &parsed)
                    .await?;
            }
            Some((CANONICAL_PRESENCE_UPDATE, false)) => {
                self.handle_presence_update(socket_id, &app_config, &parsed)
                    .await?;
            }
            #[cfg(feature = "live-objects")]
            _ if matches!(
                event_name,
                sockudo_protocol::constants::EVENT_OBJECT_SYNC
                    | sockudo_protocol::constants::EVENT_OBJECT
            ) =>
            {
                self.handle_object_request(socket_id, &app_config, &parsed)
                    .await?;
            }
            None if event_name == "channel_history" => {
                self.handle_channel_history_request(socket_id, &app_config, &parsed)
                    .await?;
            }
            _ if event_name.starts_with(CLIENT_EVENT_PREFIX) => {
                let request = self.parse_client_event(&parsed)?;
                self.handle_client_event_request(socket_id, &app_config, request)
                    .await?;
            }
            _ if is_ai_event(event_name) => {
                self.handle_ai_event_request(socket_id, &app_config, parsed)
                    .await?;
            }
            _ => {
                warn!(socket_id = %socket_id, event = %event_name, "unknown socket event");
            }
        }

        Ok(())
    }

    fn parse_message(&self, message: &Message, wire_format: WireFormat) -> Result<PusherMessage> {
        let payload = match message {
            Message::Text(bytes) | Message::Binary(bytes) => bytes,
            _ => {
                return Err(Error::InvalidMessageFormat(
                    "Unsupported WebSocket message type".to_string(),
                ));
            }
        };

        sockudo_protocol::wire::deserialize_message(payload, wire_format)
            .map_err(|e| Error::InvalidMessageFormat(format!("Decode failed: {e}")))
    }

    fn parse_client_event(&self, message: &PusherMessage) -> Result<ClientEventRequest> {
        let event = message
            .event
            .as_ref()
            .ok_or_else(|| Error::InvalidEventName("Event name required".into()))?
            .clone();

        let channel = message
            .channel
            .as_ref()
            .ok_or_else(|| Error::ClientEvent("Channel required for client event".into()))?
            .clone();

        let data = message
            .data
            .clone()
            .unwrap_or_else(|| MessageData::Json(Value::new_null()));

        Ok(ClientEventRequest {
            event,
            channel,
            data,
        })
    }

    async fn handle_fatal_error(
        &self,
        socket_id: &SocketId,
        app_config: &App,
        error: &Error,
    ) -> Result<()> {
        // Send error message
        self.send_error(&app_config.id, socket_id, error, None)
            .await
            .unwrap_or_else(|e| {
                error!(socket_id = %socket_id, error = %e, "socket error response send failed");
            });

        // Close connection
        self.close_connection(
            socket_id,
            app_config,
            error.close_code(),
            &error.to_string(),
        )
        .await
    }

    async fn cleanup_socket(&self, socket_id: &SocketId, app_config: &App) {
        self.remove_socket_limiters(socket_id);

        // MEMORY LEAK FIX: Clean up delta compression state for this socket
        #[cfg(feature = "delta")]
        self.delta_compression.remove_socket(socket_id);

        // Clear timeouts
        if let Err(e) = self.clear_activity_timeout(&app_config.id, socket_id).await {
            warn!(socket_id = %socket_id, error = %e, "activity timeout clear failed");
        }

        if let Err(e) = self
            .clear_user_authentication_timeout(&app_config.id, socket_id)
            .await
        {
            warn!(socket_id = %socket_id, error = %e, "authentication timeout clear failed");
        }

        // Ensure disconnect cleanup is called to properly decrement connection count
        // This handles cases where the message loop exits without receiving a clean Close frame
        if let Err(e) = self
            .handle_ungraceful_disconnect(&app_config.id, socket_id)
            .await
        {
            warn!(socket_id = %socket_id, error = %e, "socket cleanup disconnect failed");
        }

        debug!(socket_id = %socket_id, "socket cleanup completed");
    }
}
