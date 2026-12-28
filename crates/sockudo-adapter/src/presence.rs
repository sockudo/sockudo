use crate::connection_manager::ConnectionManager;
use compact_str::{CompactString, format_compact};
use dashmap::DashMap;
use sockudo_core::app::App;
use sockudo_core::error::Result;
use sockudo_core::metrics::MetricsInterface;
use sockudo_core::presence_history::{
    PresenceHistoryEventCause, PresenceHistoryEventKind, PresenceHistoryRetentionPolicy,
    PresenceHistoryStore, PresenceHistoryTransitionRecord,
};
use sockudo_core::websocket::SocketId;
use sockudo_protocol::messages::PusherMessage;
use sockudo_webhook::WebhookIntegration;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use tokio::sync::{Mutex, Notify};
use tokio::time::{Duration, Instant};
use tracing::{debug, error, warn};

const MAX_PENDING_PRESENCE_REMOVALS: usize = 100_000;
static PRESENCE_REMOVAL_GENERATION: AtomicU64 = AtomicU64::new(1);

/// Lock key for presence operations to prevent TOCTOU races
/// Format: "app_id:channel:user_id"
fn presence_lock_key(app_id: &str, channel: &str, user_id: &str) -> CompactString {
    format_compact!("{app_id}:{channel}:{user_id}")
}

type PresenceLockMap = DashMap<CompactString, Arc<Mutex<()>>, ahash::RandomState>;

struct PendingRemovalTask {
    _drain_guard: tokio_util::task::task_tracker::TaskTrackerToken,
    connection_manager: Arc<dyn ConnectionManager + Send + Sync>,
    presence_history_store: Arc<dyn PresenceHistoryStore + Send + Sync>,
    presence_history_enabled: bool,
    webhook_integration: Option<Arc<WebhookIntegration>>,
    metrics: Option<Arc<dyn MetricsInterface + Send + Sync>>,
    app_config: App,
    channel: String,
    user_id: String,
    socket_for_leave: Option<String>,
    generation: u64,
    retention: Option<PresenceHistoryRetentionPolicy>,
}

/// Centralized presence channel management functionality
/// This module handles presence member removal logic that needs to be
/// consistent across different disconnect paths (sync, async, direct unsubscribe)
pub struct PresenceManager {
    /// Per-user locks to prevent TOCTOU races during presence operations
    /// Maps "app_id:channel:user_id" -> async mutex for true per-key exclusivity
    presence_locks: Arc<PresenceLockMap>,
    pending_removal_deadlines: Arc<Mutex<BTreeMap<Instant, VecDeque<PendingRemovalTask>>>>,
    pending_removal_count: Arc<AtomicUsize>,
    pending_removal_worker_started: AtomicBool,
    pending_removal_notify: Arc<Notify>,
    pending_removals: tokio_util::task::TaskTracker,
}

impl Default for PresenceManager {
    fn default() -> Self {
        Self::new()
    }
}

impl PresenceManager {
    pub fn new() -> Self {
        Self {
            presence_locks: Arc::new(DashMap::with_hasher(ahash::RandomState::new())),
            pending_removal_deadlines: Arc::new(Mutex::new(BTreeMap::new())),
            pending_removal_count: Arc::new(AtomicUsize::new(0)),
            pending_removal_worker_started: AtomicBool::new(false),
            pending_removal_notify: Arc::new(Notify::new()),
            pending_removals: tokio_util::task::TaskTracker::new(),
        }
    }

    /// Wait for pending leases without shortening reconnect suppression windows.
    /// Call only after disconnect producers and cleanup workers have drained.
    pub async fn drain_pending_removals(&self) {
        self.pending_removals.close();
        self.pending_removals.wait().await;
    }

    fn get_presence_lock(
        presence_locks: &PresenceLockMap,
        lock_key: &CompactString,
    ) -> Arc<Mutex<()>> {
        // Use `get_mut` rather than `get` or `entry`: it avoids cloning `lock_key`
        // on cache hits while taking the shard write lock, preventing rwlock/Arc
        // refcount ping-pong under multi-thread same-key contention.
        if let Some(existing) = presence_locks.get_mut(lock_key) {
            return Arc::clone(existing.value());
        }
        Arc::clone(
            presence_locks
                .entry(lock_key.clone())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .value(),
        )
    }

    fn ensure_pending_removal_worker(&self) {
        if self
            .pending_removal_worker_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            let presence_locks = Arc::clone(&self.presence_locks);
            let deadlines = Arc::clone(&self.pending_removal_deadlines);
            let count = Arc::clone(&self.pending_removal_count);
            let notify = Arc::clone(&self.pending_removal_notify);
            tokio::spawn(async move {
                Self::run_pending_removal_worker(presence_locks, deadlines, count, notify).await;
            });
        }
    }

    async fn schedule_pending_removal(
        &self,
        delay_seconds: u64,
        task: PendingRemovalTask,
    ) -> Result<()> {
        if self.pending_removal_count.fetch_add(1, Ordering::AcqRel)
            >= MAX_PENDING_PRESENCE_REMOVALS
        {
            self.pending_removal_count.fetch_sub(1, Ordering::AcqRel);
            return Err(sockudo_core::error::Error::OverCapacity);
        }

        self.ensure_pending_removal_worker();
        let deadline = Instant::now() + Duration::from_secs(delay_seconds);
        {
            let mut deadlines = self.pending_removal_deadlines.lock().await;
            deadlines.entry(deadline).or_default().push_back(task);
        }
        self.pending_removal_notify.notify_one();
        Ok(())
    }

    async fn run_pending_removal_worker(
        presence_locks: Arc<PresenceLockMap>,
        deadlines: Arc<Mutex<BTreeMap<Instant, VecDeque<PendingRemovalTask>>>>,
        count: Arc<AtomicUsize>,
        notify: Arc<Notify>,
    ) {
        loop {
            let next_deadline = {
                let deadlines = deadlines.lock().await;
                deadlines.keys().next().copied()
            };

            let Some(deadline) = next_deadline else {
                notify.notified().await;
                continue;
            };

            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => {}
                _ = notify.notified() => continue,
            }

            let due_tasks = Self::take_due_pending_removals(&deadlines, Instant::now()).await;
            for task in due_tasks {
                count.fetch_sub(1, Ordering::AcqRel);
                Self::process_pending_removal(&presence_locks, task).await;
            }
        }
    }

    async fn take_due_pending_removals(
        deadlines: &Mutex<BTreeMap<Instant, VecDeque<PendingRemovalTask>>>,
        now: Instant,
    ) -> Vec<PendingRemovalTask> {
        let mut deadlines = deadlines.lock().await;
        let mut tasks = Vec::new();

        while let Some((&deadline, _)) = deadlines.first_key_value() {
            if deadline > now {
                break;
            }

            if let Some((_, mut bucket)) = deadlines.pop_first() {
                tasks.reserve(bucket.len());
                tasks.extend(bucket.drain(..));
            }
        }

        tasks
    }

    async fn process_pending_removal(presence_locks: &PresenceLockMap, task: PendingRemovalTask) {
        let lock_key = presence_lock_key(&task.app_config.id, &task.channel, &task.user_id);
        let presence_lock = Self::get_presence_lock(presence_locks, &lock_key);

        {
            let _lock_guard = presence_lock.lock().await;

            let still_connected = match Self::user_has_other_connections_in_presence_channel(
                Arc::clone(&task.connection_manager),
                &task.app_config.id,
                &task.channel,
                &task.user_id,
                None,
            )
            .await
            {
                Ok(connected) => connected,
                Err(e) => {
                    warn!(
                        app_id = %task.app_config.id,
                        channel = %task.channel,
                        user_id = %task.user_id,
                        error = %e,
                        "failed to check remaining presence connections during pending removal"
                    );
                    false
                }
            };
            if still_connected {
                if let Err(e) = task
                    .connection_manager
                    .cancel_pending_presence_member(
                        &task.app_config.id,
                        &task.channel,
                        &task.user_id,
                    )
                    .await
                {
                    warn!(
                        app_id = %task.app_config.id,
                        channel = %task.channel,
                        user_id = %task.user_id,
                        error = %e,
                        "failed to cancel pending presence member"
                    );
                }
                return;
            }

            let pending = match task
                .connection_manager
                .remove_pending_presence_member(
                    &task.app_config.id,
                    &task.channel,
                    &task.user_id,
                    task.generation,
                )
                .await
            {
                Ok(pending) => pending,
                Err(e) => {
                    warn!(
                        app_id = %task.app_config.id,
                        channel = %task.channel,
                        user_id = %task.user_id,
                        error = %e,
                        "failed to remove pending presence member"
                    );
                    return;
                }
            };
            if pending.is_none() {
                return;
            }

            if let Some(socket_id) = task.socket_for_leave.as_deref()
                && let Some(horizontal_adapter) = task.connection_manager.as_horizontal_adapter()
                && let Err(e) = horizontal_adapter
                    .broadcast_presence_leave(
                        &task.app_config.id,
                        &task.channel,
                        &task.user_id,
                        socket_id,
                    )
                    .await
            {
                warn!(
                    app_id = %task.app_config.id,
                    channel = %task.channel,
                    user_id = %task.user_id,
                    error = %e,
                    "failed to broadcast pending presence leave"
                );
            }

            if let Err(e) = Self::broadcast_member_removed_inner(
                &task.connection_manager,
                &task.app_config,
                &task.channel,
                &task.user_id,
                None,
            )
            .await
            {
                warn!(
                    app_id = %task.app_config.id,
                    channel = %task.channel,
                    user_id = %task.user_id,
                    error = %e,
                    "failed to broadcast pending member_removed event"
                );
            }

            if task.presence_history_enabled {
                Self::record_presence_transition_inner(
                    task.presence_history_store,
                    task.metrics.as_ref(),
                    PresenceHistoryTransitionRecord {
                        app_id: task.app_config.id.clone(),
                        channel: task.channel.clone(),
                        event_kind: PresenceHistoryEventKind::MemberRemoved,
                        cause: PresenceHistoryEventCause::Timeout,
                        user_id: task.user_id.clone(),
                        connection_id: None,
                        user_info: None,
                        dead_node_id: None,
                        dedupe_key: format!(
                            "member_removed:{}:{}:{}:_:_",
                            task.app_config.id, task.channel, task.user_id
                        ),
                        published_at_ms: sockudo_core::history::now_ms(),
                        retention: task.retention.unwrap_or(
                            sockudo_core::presence_history::PresenceHistoryRetentionPolicy {
                                retention_window_seconds: 3600,
                                max_events_per_channel: None,
                                max_bytes_per_channel: None,
                            },
                        ),
                    },
                )
                .await;
            }
        }

        Self::spawn_deferred_member_removed_webhook(
            &task.connection_manager,
            task.webhook_integration.as_ref(),
            &task.app_config,
            &task.channel,
            &task.user_id,
        );
    }

    /// Handles presence member addition including both webhook and broadcast
    /// Only sends events if this is the user's FIRST connection to the presence channel
    ///
    /// FIX: Uses atomic check-and-act pattern to prevent TOCTOU race conditions
    #[allow(clippy::too_many_arguments)]
    pub async fn handle_member_added(
        &self,
        connection_manager: Arc<dyn ConnectionManager + Send + Sync>,
        presence_history_store: Arc<dyn PresenceHistoryStore + Send + Sync>,
        presence_history_enabled: bool,
        webhook_integration: Option<&Arc<WebhookIntegration>>,
        metrics: Option<&Arc<dyn MetricsInterface + Send + Sync>>,
        app_config: &App,
        channel: &str,
        user_id: &str,
        user_info: Option<&sonic_rs::Value>,
        excluding_socket: Option<&SocketId>,
        retention: Option<sockudo_core::presence_history::PresenceHistoryRetentionPolicy>,
    ) -> Result<()> {
        debug!(user_id = %user_id, channel = %channel, app_id = %app_config.id, "processing presence member addition");

        let lock_key = presence_lock_key(&app_config.id, channel, user_id);
        let presence_lock = Self::get_presence_lock(&self.presence_locks, &lock_key);

        // TOCTOU check AND member_added broadcasts under the per-user lock.
        // The lock serializes the count check so two concurrent first-joins cannot
        // both see count=0 and emit duplicate member_added events.
        // The broadcast must stay inside the lock: a concurrent last-leave/first-join
        // race on the same user emits both member_removed and member_added, and the
        // wire order must match the decision order or clients end up inverted.
        // Webhook enqueue and history recording happen after the lock is released.
        let (should_send_event, had_other_connections, had_pending_removal) = {
            let _lock_guard = presence_lock.lock().await;

            let cancelled_pending_socket = connection_manager
                .cancel_pending_presence_member(&app_config.id, channel, user_id)
                .await?;
            if let Some(old_socket_id) = cancelled_pending_socket.as_deref()
                && let Some(horizontal_adapter) = connection_manager.as_horizontal_adapter()
            {
                horizontal_adapter
                    .broadcast_presence_leave(&app_config.id, channel, user_id, old_socket_id)
                    .await
                    .ok();
            }

            let had_other_connections = Self::user_has_other_connections_in_presence_channel(
                Arc::clone(&connection_manager),
                &app_config.id,
                channel,
                user_id,
                excluding_socket,
            )
            .await?;

            let should_send_event = !had_other_connections && cancelled_pending_socket.is_none();

            if should_send_event {
                debug!(user_id = %user_id, channel = %channel, "user joining channel for first time, sending member_added events");

                let member_added_msg = sockudo_protocol::messages::PusherMessage::member_added(
                    channel.to_string(),
                    user_id.to_string(),
                    user_info.cloned(),
                );
                Self::broadcast_to_channel(
                    Arc::clone(&connection_manager),
                    &app_config.id,
                    channel,
                    member_added_msg,
                    excluding_socket,
                )
                .await?;

                if let Some(meta_channel) = sockudo_core::utils::meta_channel_for(channel) {
                    let _ = Self::broadcast_to_channel(
                        Arc::clone(&connection_manager),
                        &app_config.id,
                        &meta_channel,
                        sockudo_protocol::messages::PusherMessage {
                            event: Some("sockudo_internal:member_added".to_string()),
                            channel: Some(meta_channel.clone()),
                            data: Some(sockudo_protocol::messages::MessageData::Json(
                                sonic_rs::json!({
                                    "channel": channel,
                                    "user_id": user_id,
                                }),
                            )),
                            name: None,
                            user_id: None,
                            tags: None,
                            sequence: None,
                            conflation_key: None,
                            message_id: None,
                            stream_id: None,
                            serial: None,
                            idempotency_key: None,
                            extras: None,
                            delta_sequence: None,
                            delta_conflation_key: None,
                        },
                        None,
                    )
                    .await;
                }
            }

            (
                should_send_event,
                had_other_connections,
                cancelled_pending_socket.is_some(),
            )
        };

        if should_send_event {
            if let Some(webhook_integration) = webhook_integration
                && let Err(e) = webhook_integration
                    .send_member_added(app_config, channel, user_id)
                    .await
            {
                warn!(user_id = %user_id, channel = %channel, error = %e, "failed to send member_added webhook");
            }

            debug!(user_id = %user_id, channel = %channel, "successfully processed member_added");

            if presence_history_enabled {
                self.record_presence_transition(
                    presence_history_store,
                    metrics,
                    PresenceHistoryTransitionRecord {
                        app_id: app_config.id.clone(),
                        channel: channel.to_string(),
                        event_kind: PresenceHistoryEventKind::MemberAdded,
                        cause: PresenceHistoryEventCause::Join,
                        user_id: user_id.to_string(),
                        connection_id: excluding_socket.map(ToString::to_string),
                        user_info: user_info.cloned(),
                        dead_node_id: None,
                        dedupe_key: format!(
                            "member_added:{}:{}:{}:{}",
                            app_config.id,
                            channel,
                            user_id,
                            excluding_socket
                                .map(ToString::to_string)
                                .unwrap_or_else(|| "_".to_string())
                        ),
                        published_at_ms: sockudo_core::history::now_ms(),
                        retention: retention.clone().unwrap_or(
                            sockudo_core::presence_history::PresenceHistoryRetentionPolicy {
                                retention_window_seconds: 3600,
                                max_events_per_channel: None,
                                max_bytes_per_channel: None,
                            },
                        ),
                    },
                )
                .await;
            }
        } else {
            debug!(
                user_id = %user_id,
                channel = %channel,
                had_other_connections = had_other_connections,
                had_pending_removal = had_pending_removal,
                "user already present or pending removal, skipping member_added events"
            );
        }

        // Always broadcast presence join to all nodes for cluster replication (for every connection)
        // This is done OUTSIDE the lock to avoid holding it during network I/O
        if let Some(excluding_socket) = excluding_socket
            && let Some(horizontal_adapter) = connection_manager.as_horizontal_adapter()
        {
            horizontal_adapter
                .broadcast_presence_join(
                    &app_config.id,
                    channel,
                    user_id,
                    &excluding_socket.to_string(),
                    user_info.cloned(),
                )
                .await
                .map_err(|e| {
                    error!(error = %e, "failed to broadcast presence join");
                    e
                })
                .ok(); // Log but don't fail the operation
        }

        // Opportunistically cap lock-map growth on high-cardinality presence churn.
        self.cleanup_stale_locks();

        Ok(())
    }

    /// Handles presence member removal including both webhook and broadcast
    /// This centralizes the logic that was duplicated across sync cleanup,
    /// async cleanup, and direct unsubscribe paths
    ///
    /// FIX: Uses atomic check-and-act pattern to prevent TOCTOU race conditions
    #[allow(clippy::too_many_arguments)]
    pub async fn handle_member_removed(
        &self,
        connection_manager: &Arc<dyn ConnectionManager + Send + Sync>,
        presence_history_store: Arc<dyn PresenceHistoryStore + Send + Sync>,
        presence_history_enabled: bool,
        webhook_integration: Option<&Arc<WebhookIntegration>>,
        metrics: Option<&Arc<dyn MetricsInterface + Send + Sync>>,
        app_config: &App,
        channel: &str,
        user_id: &str,
        excluding_socket: Option<&SocketId>,
        cause: PresenceHistoryEventCause,
        dead_node_id: Option<&str>,
        ungraceful_timeout_seconds: u64,
        retention: Option<sockudo_core::presence_history::PresenceHistoryRetentionPolicy>,
    ) -> Result<()> {
        self.handle_member_removed_with_info(
            connection_manager,
            presence_history_store,
            presence_history_enabled,
            webhook_integration,
            metrics,
            app_config,
            channel,
            user_id,
            excluding_socket,
            cause,
            dead_node_id,
            None,
            ungraceful_timeout_seconds,
            retention,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn handle_member_removed_with_info(
        &self,
        connection_manager: &Arc<dyn ConnectionManager + Send + Sync>,
        presence_history_store: Arc<dyn PresenceHistoryStore + Send + Sync>,
        presence_history_enabled: bool,
        webhook_integration: Option<&Arc<WebhookIntegration>>,
        metrics: Option<&Arc<dyn MetricsInterface + Send + Sync>>,
        app_config: &App,
        channel: &str,
        user_id: &str,
        excluding_socket: Option<&SocketId>,
        cause: PresenceHistoryEventCause,
        dead_node_id: Option<&str>,
        pending_user_info: Option<sonic_rs::Value>,
        ungraceful_timeout_seconds: u64,
        retention: Option<sockudo_core::presence_history::PresenceHistoryRetentionPolicy>,
    ) -> Result<()> {
        debug!(user_id = %user_id, channel = %channel, app_id = %app_config.id, "processing presence member removal");

        let lock_key = presence_lock_key(&app_config.id, channel, user_id);

        let presence_lock = Self::get_presence_lock(&self.presence_locks, &lock_key);

        // TOCTOU check AND member_removed broadcasts under the per-user lock.
        // The lock serializes the count check so a disconnect racing a same-user
        // connect cannot emit member_removed for a user that is still present.
        // The broadcast must stay inside the lock so same-user leave/join wire
        // order matches the decision order.
        // Webhook enqueue and history recording happen after the lock is released.
        let should_send_event = {
            let _lock_guard = presence_lock.lock().await;

            let has_other_connections = Self::user_has_other_connections_in_presence_channel(
                Arc::clone(connection_manager),
                &app_config.id,
                channel,
                user_id,
                excluding_socket,
            )
            .await?;

            if !has_other_connections {
                if cause == PresenceHistoryEventCause::Disconnect && ungraceful_timeout_seconds > 0
                {
                    let generation = PRESENCE_REMOVAL_GENERATION.fetch_add(1, Ordering::Relaxed);
                    let user_info = match pending_user_info {
                        Some(ref user_info) => Some(user_info.clone()),
                        None => match excluding_socket {
                            Some(socket_id) => connection_manager
                                .get_presence_member(&app_config.id, channel, socket_id)
                                .await
                                .and_then(|member| member.user_info),
                            None => None,
                        },
                    };
                    let pending_result = connection_manager
                        .mark_presence_member_pending(
                            &app_config.id,
                            channel,
                            user_id,
                            &excluding_socket
                                .map(ToString::to_string)
                                .unwrap_or_else(|| "_".to_string()),
                            user_info,
                            generation,
                        )
                        .await;

                    match pending_result {
                        Ok(()) => {
                            let schedule_result = self
                                .schedule_pending_removal(
                                    ungraceful_timeout_seconds,
                                    PendingRemovalTask {
                                        _drain_guard: self.pending_removals.token(),
                                        connection_manager: Arc::clone(connection_manager),
                                        presence_history_store: Arc::clone(&presence_history_store),
                                        presence_history_enabled,
                                        webhook_integration: webhook_integration.cloned(),
                                        metrics: metrics.cloned(),
                                        app_config: app_config.clone(),
                                        channel: channel.to_string(),
                                        user_id: user_id.to_string(),
                                        socket_for_leave: excluding_socket.map(ToString::to_string),
                                        generation,
                                        retention: retention.clone(),
                                    },
                                )
                                .await;

                            match schedule_result {
                                Ok(()) => {
                                    drop(_lock_guard);
                                    self.cleanup_stale_locks();
                                    return Ok(());
                                }
                                Err(e) => {
                                    warn!(
                                        app_id = %app_config.id,
                                        channel = %channel,
                                        user_id = %user_id,
                                        error = %e,
                                        "presence removal scheduling failed, removing member immediately"
                                    );
                                    if let Err(remove_error) = connection_manager
                                        .remove_pending_presence_member(
                                            &app_config.id,
                                            channel,
                                            user_id,
                                            generation,
                                        )
                                        .await
                                    {
                                        error!(
                                            app_id = %app_config.id,
                                            channel = %channel,
                                            user_id = %user_id,
                                            error = %remove_error,
                                            "pending presence rollback failed"
                                        );
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            warn!(
                                app_id = %app_config.id,
                                channel = %channel,
                                user_id = %user_id,
                                error = %e,
                                "pending presence creation failed, removing member immediately"
                            );
                        }
                    }
                }

                debug!(user_id = %user_id, channel = %channel, "user has no other connections, sending member_removed events");

                let member_removed_msg =
                    PusherMessage::member_removed(channel.to_string(), user_id.to_string());
                Self::broadcast_to_channel(
                    Arc::clone(connection_manager),
                    &app_config.id,
                    channel,
                    member_removed_msg,
                    excluding_socket,
                )
                .await?;

                if let Some(meta_channel) = sockudo_core::utils::meta_channel_for(channel) {
                    let _ = Self::broadcast_to_channel(
                        Arc::clone(connection_manager),
                        &app_config.id,
                        &meta_channel,
                        PusherMessage {
                            event: Some("sockudo_internal:member_removed".to_string()),
                            channel: Some(meta_channel.clone()),
                            data: Some(sockudo_protocol::messages::MessageData::Json(
                                sonic_rs::json!({
                                    "channel": channel,
                                    "user_id": user_id,
                                }),
                            )),
                            name: None,
                            user_id: None,
                            tags: None,
                            sequence: None,
                            conflation_key: None,
                            message_id: None,
                            stream_id: None,
                            serial: None,
                            idempotency_key: None,
                            extras: None,
                            delta_sequence: None,
                            delta_conflation_key: None,
                        },
                        None,
                    )
                    .await;
                }

                true
            } else {
                debug!(user_id = %user_id, channel = %channel, "user has other connections, skipping member_removed events");
                false
            }
        };

        if should_send_event {
            Self::spawn_deferred_member_removed_webhook(
                connection_manager,
                webhook_integration,
                app_config,
                channel,
                user_id,
            );

            debug!(user_id = %user_id, channel = %channel, "successfully processed member_removed");

            if presence_history_enabled {
                self.record_presence_transition(
                    presence_history_store,
                    metrics,
                    PresenceHistoryTransitionRecord {
                        app_id: app_config.id.clone(),
                        channel: channel.to_string(),
                        event_kind: PresenceHistoryEventKind::MemberRemoved,
                        cause,
                        user_id: user_id.to_string(),
                        connection_id: excluding_socket.map(ToString::to_string),
                        user_info: None,
                        dead_node_id: dead_node_id.map(ToString::to_string),
                        dedupe_key: format!(
                            "member_removed:{}:{}:{}:{}:{}",
                            app_config.id,
                            channel,
                            user_id,
                            excluding_socket
                                .map(ToString::to_string)
                                .unwrap_or_else(|| "_".to_string()),
                            dead_node_id.unwrap_or("_")
                        ),
                        published_at_ms: sockudo_core::history::now_ms(),
                        retention: retention.clone().unwrap_or(
                            sockudo_core::presence_history::PresenceHistoryRetentionPolicy {
                                retention_window_seconds: 3600,
                                max_events_per_channel: None,
                                max_bytes_per_channel: None,
                            },
                        ),
                    },
                )
                .await;
            }
        }

        // Always broadcast presence leave to all nodes for cluster replication (for every disconnection)
        // This is done OUTSIDE the lock to avoid holding it during network I/O
        if let Some(excluding_socket) = excluding_socket
            && let Some(horizontal_adapter) = connection_manager.as_horizontal_adapter()
        {
            horizontal_adapter
                .broadcast_presence_leave(
                    &app_config.id,
                    channel,
                    user_id,
                    &excluding_socket.to_string(),
                )
                .await
                .map_err(|e| {
                    error!(error = %e, "failed to broadcast presence leave");
                    e
                })
                .ok(); // Log but don't fail the operation
        }

        // Opportunistically cap lock-map growth on high-cardinality presence churn.
        self.cleanup_stale_locks();

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn handle_member_updated(
        &self,
        connection_manager: &Arc<dyn ConnectionManager + Send + Sync>,
        presence_history_store: Arc<dyn PresenceHistoryStore + Send + Sync>,
        presence_history_enabled: bool,
        webhook_integration: Option<&Arc<WebhookIntegration>>,
        metrics: Option<&Arc<dyn MetricsInterface + Send + Sync>>,
        app_config: &App,
        channel: &str,
        socket_id: &SocketId,
        user_id: &str,
        user_info: sonic_rs::Value,
        retention: Option<sockudo_core::presence_history::PresenceHistoryRetentionPolicy>,
    ) -> Result<()> {
        let lock_key = presence_lock_key(&app_config.id, channel, user_id);
        let presence_lock = Self::get_presence_lock(&self.presence_locks, &lock_key);
        {
            let _lock_guard = presence_lock.lock().await;

            let Some(updated_member) = connection_manager
                .update_presence_member(&app_config.id, channel, socket_id, user_info.clone())
                .await?
            else {
                return Err(sockudo_core::error::Error::InvalidMessageFormat(
                    "presence_update requires an active channel membership".to_string(),
                ));
            };

            connection_manager
                .cancel_pending_presence_member(&app_config.id, channel, user_id)
                .await?;

            if let Some(horizontal_adapter) = connection_manager.as_horizontal_adapter()
                && let Err(e) = horizontal_adapter
                    .broadcast_presence_update(
                        &app_config.id,
                        channel,
                        user_id,
                        &socket_id.to_string(),
                        user_info.clone(),
                    )
                    .await
            {
                warn!(
                    app_id = %app_config.id,
                    channel = %channel,
                    user_id = %user_id,
                    error = %e,
                    "failed to broadcast horizontal presence update"
                );
            }

            let update_msg = PusherMessage::member_updated(
                channel.to_string(),
                user_id.to_string(),
                user_info.clone(),
            );
            Self::broadcast_to_channel(
                Arc::clone(connection_manager),
                &app_config.id,
                channel,
                update_msg,
                None,
            )
            .await?;

            if let Some(meta_channel) = sockudo_core::utils::meta_channel_for(channel)
                && let Err(e) = Self::broadcast_to_channel(
                    Arc::clone(connection_manager),
                    &app_config.id,
                    &meta_channel,
                    PusherMessage {
                        event: Some("sockudo_internal:presence_update".to_string()),
                        channel: Some(meta_channel.clone()),
                        data: Some(sockudo_protocol::messages::MessageData::Json(
                            sonic_rs::json!({
                                "channel": channel,
                                "user_id": user_id,
                            }),
                        )),
                        name: None,
                        user_id: None,
                        tags: None,
                        sequence: None,
                        conflation_key: None,
                        message_id: None,
                        stream_id: None,
                        serial: None,
                        idempotency_key: None,
                        extras: None,
                        delta_sequence: None,
                        delta_conflation_key: None,
                    },
                    None,
                )
                .await
            {
                warn!(
                    app_id = %app_config.id,
                    channel = %channel,
                    user_id = %user_id,
                    error = %e,
                    "failed to broadcast meta presence update"
                );
            }

            // Keep presence history ordered with membership changes so a subsequent
            // MemberRemoved cannot overtake this MemberUpdated in snapshot replay.
            if presence_history_enabled {
                self.record_presence_transition(
                    presence_history_store,
                    metrics,
                    PresenceHistoryTransitionRecord {
                        app_id: app_config.id.clone(),
                        channel: channel.to_string(),
                        event_kind: PresenceHistoryEventKind::MemberUpdated,
                        cause: PresenceHistoryEventCause::Join,
                        user_id: user_id.to_string(),
                        connection_id: Some(socket_id.to_string()),
                        user_info: updated_member.user_info,
                        dead_node_id: None,
                        dedupe_key: format!(
                            "member_updated:{}:{}:{}:{}",
                            app_config.id, channel, user_id, socket_id
                        ),
                        published_at_ms: sockudo_core::history::now_ms(),
                        retention: retention.unwrap_or(
                            sockudo_core::presence_history::PresenceHistoryRetentionPolicy {
                                retention_window_seconds: 3600,
                                max_events_per_channel: None,
                                max_bytes_per_channel: None,
                            },
                        ),
                    },
                )
                .await;
            }
        }

        if let Some(webhook_integration) = webhook_integration
            && let Err(e) = webhook_integration
                .send_member_updated(app_config, channel, user_id, user_info)
                .await
        {
            warn!(user_id = %user_id, channel = %channel, error = %e, "failed to send member_updated webhook");
        }

        self.cleanup_stale_locks();
        Ok(())
    }

    /// Cleanup stale lock entries periodically
    /// Call this from a background task to prevent unbounded growth of the locks map
    pub fn cleanup_stale_locks(&self) {
        let lock_count = self.presence_locks.len();
        if lock_count <= 100_000 {
            return;
        }

        let mut stale_count = 0usize;
        self.presence_locks.retain(|_, lock| {
            let in_use = Arc::strong_count(lock) > 1 || lock.try_lock().is_err();
            if !in_use {
                stale_count += 1;
            }
            in_use
        });

        warn!(
            lock_count,
            stale_count, "presence locks map has many entries, removing stale entries"
        );
    }

    /// Check if a user has other connections in a presence channel
    /// Uses the same logic as the original working implementation:
    /// Get all user's sockets and check if any are still subscribed to this channel (excluding specified socket)
    async fn user_has_other_connections_in_presence_channel(
        connection_manager: Arc<dyn ConnectionManager + Send + Sync>,
        app_id: &str,
        channel: &str,
        user_id: &str,
        excluding_socket: Option<&SocketId>,
    ) -> Result<bool> {
        connection_manager
            .user_has_connections_in_channel(user_id, app_id, channel, excluding_socket)
            .await
    }

    /// Broadcast a message to all clients in a channel, optionally excluding one socket
    async fn broadcast_to_channel(
        connection_manager: Arc<dyn ConnectionManager + Send + Sync>,
        app_id: &str,
        channel: &str,
        message: PusherMessage,
        excluding_socket: Option<&SocketId>,
    ) -> Result<()> {
        connection_manager
            .send(channel, message, excluding_socket, app_id, None)
            .await
    }

    async fn broadcast_member_removed_inner(
        connection_manager: &Arc<dyn ConnectionManager + Send + Sync>,
        app_config: &App,
        channel: &str,
        user_id: &str,
        excluding_socket: Option<&SocketId>,
    ) -> Result<()> {
        let member_removed_msg =
            PusherMessage::member_removed(channel.to_string(), user_id.to_string());
        Self::broadcast_to_channel(
            Arc::clone(connection_manager),
            &app_config.id,
            channel,
            member_removed_msg,
            excluding_socket,
        )
        .await?;

        if let Some(meta_channel) = sockudo_core::utils::meta_channel_for(channel) {
            let _ = Self::broadcast_to_channel(
                Arc::clone(connection_manager),
                &app_config.id,
                &meta_channel,
                PusherMessage {
                    event: Some("sockudo_internal:member_removed".to_string()),
                    channel: Some(meta_channel.clone()),
                    data: Some(sockudo_protocol::messages::MessageData::Json(
                        sonic_rs::json!({
                            "channel": channel,
                            "user_id": user_id,
                        }),
                    )),
                    name: None,
                    user_id: None,
                    tags: None,
                    sequence: None,
                    conflation_key: None,
                    message_id: None,
                    stream_id: None,
                    serial: None,
                    idempotency_key: None,
                    extras: None,
                    delta_sequence: None,
                    delta_conflation_key: None,
                },
                None,
            )
            .await;
        }

        debug!(user_id = %user_id, channel = %channel, "successfully processed member_removed");
        Ok(())
    }

    fn spawn_deferred_member_removed_webhook(
        connection_manager: &Arc<dyn ConnectionManager + Send + Sync>,
        webhook_integration: Option<&Arc<WebhookIntegration>>,
        app_config: &App,
        channel: &str,
        user_id: &str,
    ) {
        if let Some(webhook_integration) = webhook_integration {
            let wi = Arc::clone(webhook_integration);
            let cm = Arc::clone(connection_manager);
            let app = app_config.clone();
            let ch = channel.to_string();
            let uid = user_id.to_string();
            webhook_integration.spawn_deferred(async move {
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                let still_gone = match Self::user_has_other_connections_in_presence_channel(
                    cm, &app.id, &ch, &uid, None,
                )
                .await
                {
                    Ok(has_connections) => !has_connections,
                    Err(e) => {
                        warn!(
                            app_id = %app.id,
                            channel = %ch,
                            user_id = %uid,
                            error = %e,
                            "failed to check remaining presence connections before deferred member_removed webhook, sending removal webhook"
                        );
                        true
                    }
                };
                if still_gone && let Err(e) = wi.send_member_removed(&app, &ch, &uid).await {
                    tracing::warn!(user_id = %uid, channel = %ch, error = %e, "failed to send member_removed webhook");
                }
            });
        }
    }

    async fn record_presence_transition(
        &self,
        presence_history_store: Arc<dyn PresenceHistoryStore + Send + Sync>,
        metrics: Option<&Arc<dyn MetricsInterface + Send + Sync>>,
        record: PresenceHistoryTransitionRecord,
    ) {
        Self::record_presence_transition_inner(presence_history_store, metrics, record).await;
    }

    async fn record_presence_transition_inner(
        presence_history_store: Arc<dyn PresenceHistoryStore + Send + Sync>,
        metrics: Option<&Arc<dyn MetricsInterface + Send + Sync>>,
        record: PresenceHistoryTransitionRecord,
    ) {
        if let Err(error) = presence_history_store
            .record_transition(record.clone())
            .await
        {
            warn!(
                user_id = %record.user_id,
                channel = %record.channel,
                error = %error,
                "failed to record presence history transition"
            );
            if let Some(metrics) = metrics {
                metrics.mark_presence_history_write_failure(&record.app_id);
            }
        }
    }
}

/// Static helper functions for backward compatibility with code that doesn't have
/// access to a PresenceManager instance. These use a global lock map.
///
/// NOTE: Prefer using the instance methods when possible for better testability
/// and to allow cleanup of stale locks.
mod static_helpers {
    use super::*;
    use std::sync::LazyLock;

    /// Global presence manager for static helper functions
    static GLOBAL_PRESENCE_MANAGER: LazyLock<PresenceManager> = LazyLock::new(PresenceManager::new);

    /// Get the global presence manager instance
    pub fn global() -> &'static PresenceManager {
        &GLOBAL_PRESENCE_MANAGER
    }
}

/// Re-export static helper access for backward compatibility
pub fn global_presence_manager() -> &'static PresenceManager {
    static_helpers::global()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::delegate_connection_manager;
    use crate::test_support::NoopConnectionManager;
    use async_trait::async_trait;
    use sockudo_core::app::{App, AppPolicy};
    use sockudo_core::presence_history::{
        MemoryPresenceHistoryStore, PresenceHistoryDirection, PresenceHistoryEventCause,
        PresenceHistoryEventKind, PresenceHistoryReadRequest, PresenceHistoryRetentionPolicy,
    };
    use std::collections::VecDeque;
    use std::sync::Mutex as StdMutex;

    #[test]
    fn test_presence_lock_key_format() {
        let key = presence_lock_key("app123", "presence-room", "user456");
        assert_eq!(key, "app123:presence-room:user456");
    }

    #[test]
    fn test_presence_manager_creation() {
        let manager = PresenceManager::new();
        assert_eq!(manager.presence_locks.len(), 0);
    }

    #[test]
    fn test_cleanup_stale_locks_threshold() {
        let manager = PresenceManager::new();

        // Add entries below threshold
        for i in 0..100 {
            manager
                .presence_locks
                .insert(format_compact!("key_{i}"), Arc::new(Mutex::new(())));
        }

        manager.cleanup_stale_locks();
        // Should not clear because below 100_000 threshold
        assert_eq!(manager.presence_locks.len(), 100);
    }

    struct TestAdapter {
        counts: StdMutex<VecDeque<Result<usize>>>,
    }

    impl TestAdapter {
        fn new(counts: Vec<usize>) -> Self {
            Self::with_results(counts.into_iter().map(Ok).collect())
        }

        fn with_results(counts: Vec<Result<usize>>) -> Self {
            Self {
                counts: StdMutex::new(counts.into()),
            }
        }
    }

    #[async_trait]
    impl NoopConnectionManager for TestAdapter {
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self
        }
        async fn count_user_connections_in_channel(
            &self,
            _user_id: &str,
            _app_id: &str,
            _channel: &str,
            _excluding_socket: Option<&SocketId>,
        ) -> Result<usize> {
            self.counts.lock().unwrap().pop_front().unwrap_or(Ok(0))
        }
    }
    delegate_connection_manager!(TestAdapter);

    fn test_app() -> App {
        App::from_policy(
            "app-1".to_string(),
            "key".to_string(),
            "secret".to_string(),
            true,
            AppPolicy::default(),
        )
    }

    fn default_retention() -> PresenceHistoryRetentionPolicy {
        PresenceHistoryRetentionPolicy {
            retention_window_seconds: 3600,
            max_events_per_channel: None,
            max_bytes_per_channel: None,
        }
    }

    #[tokio::test]
    async fn shutdown_drain_preserves_reconnect_suppression() {
        use sockudo_core::queue::QueueInterface;
        use sockudo_core::webhook_types::Webhook;
        use sockudo_webhook::{WebhookConfig, integration::QueueManager};

        // Zero exercises the delayed webhook; one exercises the presence lease.
        for lease in [0, 1] {
            let manager = PresenceManager::new();
            let adapter = Arc::new(TestAdapter::new(vec![0, 1]));
            let connection_manager: Arc<dyn ConnectionManager + Send + Sync> = adapter.clone();
            let queue = sockudo_queue::MemoryQueueManager::new();
            let webhooks = Arc::new(
                WebhookIntegration::new(
                    WebhookConfig::default(),
                    Arc::new(sockudo_app::memory_app_manager::MemoryAppManager::new()),
                    Some(Arc::new(QueueManager::new(Box::new(queue.clone())))),
                )
                .await
                .unwrap(),
            );
            let mut app = test_app();
            app.policy.webhooks = Some(vec![Webhook {
                event_types: vec!["member_removed".into()],
                ..Default::default()
            }]);
            manager
                .handle_member_removed(
                    &connection_manager,
                    Arc::new(MemoryPresenceHistoryStore::new(Default::default())),
                    false,
                    Some(&webhooks),
                    None,
                    &app,
                    "presence-room",
                    "reconnected-user",
                    None,
                    PresenceHistoryEventCause::Disconnect,
                    None,
                    lease,
                    None,
                )
                .await
                .unwrap();

            tokio::time::timeout(Duration::from_secs(5), async {
                manager.drain_pending_removals().await;
                webhooks.shutdown().await.unwrap();
            })
            .await
            .expect("drain must finish after the normal reconnect check");

            assert!(
                adapter.counts.lock().unwrap().is_empty(),
                "reconnect must be rechecked before drain finishes"
            );
            let stats = queue.stats("webhooks").await.unwrap();
            assert_eq!(stats.ready, Some(0));
            assert_eq!(stats.completed, Some(0));
            assert_eq!(stats.dead_letter, Some(0));
            queue.disconnect().await.unwrap();
        }
    }

    #[tokio::test]
    async fn presence_manager_records_authoritative_join_and_leave_history() {
        let manager = PresenceManager::new();
        let connection_manager: Arc<dyn ConnectionManager + Send + Sync> =
            Arc::new(TestAdapter::new(vec![0, 0]));
        let store = Arc::new(MemoryPresenceHistoryStore::new(Default::default()));
        let app = test_app();
        let socket = SocketId::new();

        manager
            .handle_member_added(
                Arc::clone(&connection_manager),
                store.clone(),
                true,
                None,
                None,
                &app,
                "presence-room",
                "user-1",
                None,
                Some(&socket),
                Some(default_retention()),
            )
            .await
            .unwrap();

        manager
            .handle_member_removed(
                &connection_manager,
                store.clone(),
                true,
                None,
                None,
                &app,
                "presence-room",
                "user-1",
                Some(&socket),
                PresenceHistoryEventCause::Disconnect,
                None,
                0,
                Some(default_retention()),
            )
            .await
            .unwrap();

        let page = store
            .read_page(PresenceHistoryReadRequest {
                app_id: app.id.clone(),
                channel: "presence-room".to_string(),
                direction: PresenceHistoryDirection::OldestFirst,
                limit: 10,
                cursor: None,
                bounds: Default::default(),
            })
            .await
            .unwrap();

        assert_eq!(page.items.len(), 2);
        assert_eq!(page.items[0].event, PresenceHistoryEventKind::MemberAdded);
        assert_eq!(page.items[1].event, PresenceHistoryEventKind::MemberRemoved);
        assert_eq!(page.items[1].cause, PresenceHistoryEventCause::Disconnect);
    }

    #[tokio::test]
    async fn presence_manager_skips_non_authoritative_socket_churn_history() {
        let manager = PresenceManager::new();
        let connection_manager: Arc<dyn ConnectionManager + Send + Sync> =
            Arc::new(TestAdapter::new(vec![0, 1, 1, 0]));
        let store = Arc::new(MemoryPresenceHistoryStore::new(Default::default()));
        let app = test_app();
        let socket_a = SocketId::new();
        let socket_b = SocketId::new();

        manager
            .handle_member_added(
                Arc::clone(&connection_manager),
                store.clone(),
                true,
                None,
                None,
                &app,
                "presence-room",
                "user-1",
                None,
                Some(&socket_a),
                Some(default_retention()),
            )
            .await
            .unwrap();

        manager
            .handle_member_added(
                Arc::clone(&connection_manager),
                store.clone(),
                true,
                None,
                None,
                &app,
                "presence-room",
                "user-1",
                None,
                Some(&socket_b),
                Some(default_retention()),
            )
            .await
            .unwrap();

        manager
            .handle_member_removed(
                &connection_manager,
                store.clone(),
                true,
                None,
                None,
                &app,
                "presence-room",
                "user-1",
                Some(&socket_a),
                PresenceHistoryEventCause::Disconnect,
                None,
                0,
                Some(default_retention()),
            )
            .await
            .unwrap();

        manager
            .handle_member_removed(
                &connection_manager,
                store.clone(),
                true,
                None,
                None,
                &app,
                "presence-room",
                "user-1",
                Some(&socket_b),
                PresenceHistoryEventCause::Disconnect,
                None,
                0,
                Some(default_retention()),
            )
            .await
            .unwrap();

        let page = store
            .read_page(PresenceHistoryReadRequest {
                app_id: app.id.clone(),
                channel: "presence-room".to_string(),
                direction: PresenceHistoryDirection::OldestFirst,
                limit: 10,
                cursor: None,
                bounds: Default::default(),
            })
            .await
            .unwrap();

        assert_eq!(page.items.len(), 2);
        assert_eq!(page.items[0].event, PresenceHistoryEventKind::MemberAdded);
        assert_eq!(page.items[1].event, PresenceHistoryEventKind::MemberRemoved);
    }

    #[tokio::test]
    async fn presence_manager_suppresses_duplicate_authoritative_join_reports() {
        let manager = PresenceManager::new();
        let connection_manager: Arc<dyn ConnectionManager + Send + Sync> =
            Arc::new(TestAdapter::new(vec![0, 0]));
        let store = Arc::new(MemoryPresenceHistoryStore::new(Default::default()));
        let app = test_app();
        let socket_a = SocketId::new();
        let socket_b = SocketId::new();

        manager
            .handle_member_added(
                Arc::clone(&connection_manager),
                store.clone(),
                true,
                None,
                None,
                &app,
                "presence-room",
                "user-1",
                None,
                Some(&socket_a),
                Some(default_retention()),
            )
            .await
            .unwrap();

        manager
            .handle_member_added(
                Arc::clone(&connection_manager),
                store.clone(),
                true,
                None,
                None,
                &app,
                "presence-room",
                "user-1",
                None,
                Some(&socket_b),
                Some(default_retention()),
            )
            .await
            .unwrap();

        let page = store
            .read_page(PresenceHistoryReadRequest {
                app_id: app.id.clone(),
                channel: "presence-room".to_string(),
                direction: PresenceHistoryDirection::OldestFirst,
                limit: 10,
                cursor: None,
                bounds: Default::default(),
            })
            .await
            .unwrap();

        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].event, PresenceHistoryEventKind::MemberAdded);
    }

    #[tokio::test]
    async fn presence_manager_suppresses_duplicate_authoritative_remove_reports() {
        let manager = PresenceManager::new();
        let connection_manager: Arc<dyn ConnectionManager + Send + Sync> =
            Arc::new(TestAdapter::new(vec![0, 0, 0]));
        let store = Arc::new(MemoryPresenceHistoryStore::new(Default::default()));
        let app = test_app();
        let socket = SocketId::new();

        manager
            .handle_member_added(
                Arc::clone(&connection_manager),
                store.clone(),
                true,
                None,
                None,
                &app,
                "presence-room",
                "user-1",
                None,
                Some(&socket),
                Some(default_retention()),
            )
            .await
            .unwrap();

        manager
            .handle_member_removed(
                &connection_manager,
                store.clone(),
                true,
                None,
                None,
                &app,
                "presence-room",
                "user-1",
                Some(&socket),
                PresenceHistoryEventCause::Disconnect,
                None,
                0,
                Some(default_retention()),
            )
            .await
            .unwrap();

        manager
            .handle_member_removed(
                &connection_manager,
                store.clone(),
                true,
                None,
                None,
                &app,
                "presence-room",
                "user-1",
                None,
                PresenceHistoryEventCause::OrphanCleanup,
                Some("dead-node"),
                0,
                Some(default_retention()),
            )
            .await
            .unwrap();

        let page = store
            .read_page(PresenceHistoryReadRequest {
                app_id: app.id.clone(),
                channel: "presence-room".to_string(),
                direction: PresenceHistoryDirection::OldestFirst,
                limit: 10,
                cursor: None,
                bounds: Default::default(),
            })
            .await
            .unwrap();

        assert_eq!(page.items.len(), 2);
        assert_eq!(page.items[0].event, PresenceHistoryEventKind::MemberAdded);
        assert_eq!(page.items[1].event, PresenceHistoryEventKind::MemberRemoved);
        assert_eq!(page.items[1].cause, PresenceHistoryEventCause::Disconnect);
    }

    struct BlockingPendingRemovalAdapter {
        entered_tx: StdMutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release_rx: StdMutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }

    #[async_trait]
    impl NoopConnectionManager for BlockingPendingRemovalAdapter {
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self
        }

        async fn count_user_connections_in_channel(
            &self,
            _user_id: &str,
            _app_id: &str,
            _channel: &str,
            _excluding_socket: Option<&SocketId>,
        ) -> Result<usize> {
            let release_rx = self.release_rx.lock().unwrap().take();
            if let Some(tx) = self.entered_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = release_rx {
                let _ = rx.await;
            }
            Ok(0)
        }

        async fn remove_pending_presence_member(
            &self,
            _app_id: &str,
            _channel: &str,
            user_id: &str,
            _generation: u64,
        ) -> Result<Option<sockudo_core::channel::PresenceMemberInfo>> {
            Ok(Some(sockudo_core::channel::PresenceMemberInfo {
                user_id: user_id.to_string(),
                user_info: None,
            }))
        }
    }
    delegate_connection_manager!(BlockingPendingRemovalAdapter);

    #[tokio::test]
    async fn process_pending_removal_serializes_with_presence_lock() {
        let manager = PresenceManager::new();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let connection_manager: Arc<dyn ConnectionManager + Send + Sync> =
            Arc::new(BlockingPendingRemovalAdapter {
                entered_tx: StdMutex::new(Some(entered_tx)),
                release_rx: StdMutex::new(Some(release_rx)),
            });
        let store = Arc::new(MemoryPresenceHistoryStore::new(Default::default()));
        let app = test_app();

        let lock_key = presence_lock_key(&app.id, "presence-room", "user-lock");
        let locks = Arc::clone(&manager.presence_locks);
        let task = PendingRemovalTask {
            _drain_guard: manager.pending_removals.token(),
            connection_manager: Arc::clone(&connection_manager),
            presence_history_store: store.clone(),
            presence_history_enabled: true,
            webhook_integration: None,
            metrics: None,
            app_config: app.clone(),
            channel: "presence-room".to_string(),
            user_id: "user-lock".to_string(),
            socket_for_leave: Some("sock-1".to_string()),
            generation: 42,
            retention: Some(default_retention()),
        };

        let removal_handle = tokio::spawn(async move {
            PresenceManager::process_pending_removal(&locks, task).await;
        });

        tokio::time::timeout(Duration::from_secs(2), entered_rx)
            .await
            .expect("process_pending_removal did not reach connection check")
            .unwrap();

        // While parked inside user_has_other_connections_in_presence_channel,
        // the per-user presence lock must be held exclusively by the task.
        let lock = PresenceManager::get_presence_lock(&manager.presence_locks, &lock_key);
        assert!(
            lock.try_lock().is_err(),
            "process_pending_removal did not hold the per-user presence_lock"
        );

        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), removal_handle)
            .await
            .expect("process_pending_removal did not complete after release")
            .unwrap();

        assert!(
            lock.try_lock().is_ok(),
            "process_pending_removal did not release the per-user presence_lock"
        );

        let page = store
            .read_page(PresenceHistoryReadRequest {
                app_id: app.id.clone(),
                channel: "presence-room".to_string(),
                direction: PresenceHistoryDirection::OldestFirst,
                limit: 10,
                cursor: None,
                bounds: Default::default(),
            })
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].event, PresenceHistoryEventKind::MemberRemoved);
    }

    #[test]
    fn cleanup_stale_locks_retains_in_use_entries_atomically() {
        let manager = PresenceManager::new();
        for i in 0..100_005 {
            manager
                .presence_locks
                .insert(format_compact!("app:ch:idle-{i}"), Arc::new(Mutex::new(())));
        }
        let active_key = format_compact!("app:ch:active");
        let active_lock = PresenceManager::get_presence_lock(&manager.presence_locks, &active_key);

        manager.cleanup_stale_locks();

        assert_eq!(manager.presence_locks.len(), 1);
        let retained = PresenceManager::get_presence_lock(&manager.presence_locks, &active_key);
        assert!(
            Arc::ptr_eq(&active_lock, &retained),
            "cleanup_stale_locks evicted an in-use lock"
        );
    }

    const DEFERRED_CHECK_FALLBACK_WARN: &str = "failed to check remaining presence connections before deferred member_removed webhook, sending removal webhook";

    struct DeferredWebhookHarness {
        manager: PresenceManager,
        adapter: Arc<TestAdapter>,
        connection_manager: Arc<dyn ConnectionManager + Send + Sync>,
        webhooks: Arc<WebhookIntegration>,
        app: App,
        webhook_events: tokio::sync::mpsc::UnboundedReceiver<sonic_rs::Value>,
        log_buf: Arc<StdMutex<Vec<u8>>>,
        log_guard: Option<tracing::subscriber::DefaultGuard>,
    }

    impl DeferredWebhookHarness {
        async fn new(counts: Vec<Result<usize>>) -> Self {
            use crate::test_support::CapturingWebhookQueue;
            use sockudo_core::webhook_types::Webhook;
            use sockudo_webhook::{WebhookConfig, integration::QueueManager};

            #[derive(Clone)]
            struct LogWriter(Arc<StdMutex<Vec<u8>>>);
            impl std::io::Write for LogWriter {
                fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                    self.0.lock().unwrap().extend_from_slice(bytes);
                    Ok(bytes.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }

            let log_buf = Arc::new(StdMutex::new(Vec::new()));
            let writer = LogWriter(Arc::clone(&log_buf));
            let subscriber = tracing_subscriber::fmt()
                .json()
                .without_time()
                .with_max_level(tracing::Level::WARN)
                .with_writer(move || writer.clone())
                .finish();
            // set_default is thread-local, so it only reaches the spawn_deferred task
            // because #[tokio::test] runs a current_thread runtime; adding
            // flavor = "multi_thread" to this test would silently stop the capture.
            let log_guard = Some(tracing::subscriber::set_default(subscriber));

            let manager = PresenceManager::new();
            let adapter = Arc::new(TestAdapter::with_results(counts));
            let connection_manager: Arc<dyn ConnectionManager + Send + Sync> = adapter.clone();
            let (webhook_tx, webhook_events) = tokio::sync::mpsc::unbounded_channel();
            let webhooks = Arc::new(
                WebhookIntegration::new(
                    WebhookConfig::default(),
                    Arc::new(sockudo_app::memory_app_manager::MemoryAppManager::new()),
                    Some(Arc::new(QueueManager::new(Box::new(
                        CapturingWebhookQueue(webhook_tx),
                    )))),
                )
                .await
                .unwrap(),
            );
            let mut app = test_app();
            app.policy.webhooks = Some(vec![Webhook {
                event_types: vec!["member_removed".into()],
                ..Default::default()
            }]);

            Self {
                manager,
                adapter,
                connection_manager,
                webhooks,
                app,
                webhook_events,
                log_buf,
                log_guard,
            }
        }

        async fn trigger_member_removed(&self, user_id: &str) {
            self.manager
                .handle_member_removed(
                    &self.connection_manager,
                    Arc::new(MemoryPresenceHistoryStore::new(Default::default())),
                    false,
                    Some(&self.webhooks),
                    None,
                    &self.app,
                    "presence-room",
                    user_id,
                    None,
                    PresenceHistoryEventCause::Disconnect,
                    None,
                    0,
                    None,
                )
                .await
                .unwrap();
        }

        fn take_log_entries(&mut self) -> Vec<sonic_rs::Value> {
            drop(self.log_guard.take());
            let raw = String::from_utf8(self.log_buf.lock().unwrap().clone()).unwrap();
            raw.lines()
                .filter(|line| !line.trim().is_empty())
                .map(|line| {
                    sonic_rs::from_str::<sonic_rs::Value>(line)
                        .unwrap_or_else(|e| panic!("invalid JSON log line `{line}`: {e}"))
                })
                .collect()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn deferred_member_removed_webhook_logs_warn_and_sends_on_check_error() {
        use sonic_rs::JsonValueTrait;

        let mut harness = DeferredWebhookHarness::new(vec![
            Ok(0),
            Err(sockudo_core::error::Error::Connection(
                "simulated presence check failure".into(),
            )),
        ])
        .await;

        harness.trigger_member_removed("errored-user").await;
        tokio::time::advance(Duration::from_secs(3)).await;
        harness.webhooks.shutdown().await.unwrap();

        assert!(
            harness.adapter.counts.lock().unwrap().is_empty(),
            "both initial and deferred connection checks must run"
        );

        let event = harness
            .webhook_events
            .try_recv()
            .expect("fallback must still enqueue member_removed webhook");
        assert_eq!(event["name"].as_str(), Some("member_removed"));
        assert_eq!(event["channel"].as_str(), Some("presence-room"));
        assert_eq!(event["user_id"].as_str(), Some("errored-user"));
        assert!(
            harness.webhook_events.try_recv().is_err(),
            "fallback must enqueue exactly one webhook event"
        );

        let entries = harness.take_log_entries();
        assert_eq!(
            entries.len(),
            1,
            "expected exactly one WARN log entry, got: {entries:?}"
        );
        let entry = &entries[0];
        assert_eq!(entry["level"].as_str(), Some("WARN"));
        assert_eq!(entry["target"].as_str(), Some("sockudo_adapter::presence"));
        assert_eq!(
            entry["fields"]["message"].as_str(),
            Some(DEFERRED_CHECK_FALLBACK_WARN)
        );
        assert_eq!(entry["fields"]["app_id"].as_str(), Some("app-1"));
        assert_eq!(entry["fields"]["channel"].as_str(), Some("presence-room"));
        assert_eq!(entry["fields"]["user_id"].as_str(), Some("errored-user"));
        assert!(
            entry["fields"]["error"]
                .as_str()
                .is_some_and(|e| e.contains("simulated presence check failure")),
            "expected error field to contain underlying cause, got: {entry}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn deferred_member_removed_webhook_suppresses_send_on_reconnect() {
        let mut harness = DeferredWebhookHarness::new(vec![Ok(0), Ok(1)]).await;

        harness.trigger_member_removed("reconnected-user").await;
        tokio::time::advance(Duration::from_secs(3)).await;
        harness.webhooks.shutdown().await.unwrap();

        assert!(
            harness.adapter.counts.lock().unwrap().is_empty(),
            "both initial and deferred connection checks must run"
        );
        assert!(
            harness.webhook_events.try_recv().is_err(),
            "a user who reconnected inside the grace window must not get a member_removed webhook"
        );

        let entries = harness.take_log_entries();
        assert!(
            entries.is_empty(),
            "reconnect suppression must not emit the fallback warning or any other WARN log, got: {entries:?}"
        );
    }
}
