use sockudo_core::app::App;
use sockudo_core::app::AppManager;
use sockudo_core::error::{Error, Result};
use sockudo_core::queue::QueueInterface;
use sockudo_core::webhook_types::{JobData, JobPayload, JobProcessorFnAsync};

use crate::sender::WebhookSender;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sonic_rs::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::time::interval;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{Instrument, debug, error, warn};

const WEBHOOK_QUEUE_NAME: &str = "webhooks";

/// Configuration for the webhook integration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookConfig {
    pub enabled: bool,
    pub batching: BatchingConfig,
    pub retry: sockudo_core::options::WebhookRetryConfig,
    pub request_timeout_ms: u64,
    pub process_id: String,
    pub debug: bool,
}

impl Default for WebhookConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            batching: BatchingConfig::default(),
            retry: sockudo_core::options::WebhookRetryConfig::default(),
            request_timeout_ms: 10_000,
            process_id: uuid::Uuid::new_v4().to_string(),
            debug: false,
        }
    }
}

/// Configuration for webhook batching (Sockudo's internal batching)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchingConfig {
    pub enabled: bool,
    pub duration: u64, // in milliseconds
    pub size: usize,
}

impl Default for BatchingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            duration: 50,
            size: 100,
        }
    }
}

/// Thin wrapper around a queue driver, mirroring the main crate's QueueManager.
/// This avoids a circular dependency while keeping the same API surface.
pub struct QueueManager {
    driver: Box<dyn QueueInterface>,
}

impl QueueManager {
    pub fn new(driver: Box<dyn QueueInterface>) -> Self {
        Self { driver }
    }

    pub async fn add_to_queue(&self, queue_name: &str, data: JobData) -> Result<()> {
        self.driver.add_to_queue(queue_name, data).await
    }

    pub async fn enqueue(
        &self,
        queue_name: &str,
        data: JobData,
        options: sockudo_core::queue::QueueJobOptions,
    ) -> Result<sockudo_core::queue::QueueJobId> {
        self.driver.enqueue(queue_name, data, options).await
    }

    pub async fn add_batch_to_queue(&self, queue_name: &str, data: Vec<JobData>) -> Result<()> {
        self.driver.add_batch_to_queue(queue_name, data).await
    }

    pub async fn process_queue(
        &self,
        queue_name: &str,
        callback: JobProcessorFnAsync,
    ) -> Result<()> {
        self.driver.process_queue(queue_name, callback).await
    }

    pub async fn disconnect(&self) -> Result<()> {
        self.driver.disconnect().await
    }

    pub async fn check_health(&self) -> Result<()> {
        self.driver.check_health().await
    }

    pub async fn validate_delivery_guarantees(&self, queue_name: &str) -> Result<()> {
        self.driver.validate_delivery_guarantees(queue_name).await
    }

    pub async fn replay_dead_letters(&self, queue_name: &str, limit: u32) -> Result<u64> {
        self.driver.replay_dead_letters(queue_name, limit).await
    }

    pub fn backend(&self) -> sockudo_core::queue::QueueBackendKind {
        self.driver.backend()
    }

    pub fn capabilities(&self) -> sockudo_core::queue::QueueCapabilities {
        self.driver.capabilities()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LifecycleState {
    Idle,
    Started,
    ShutDown { was_started: bool },
}

/// Webhook integration for processing events
pub struct WebhookIntegration {
    batching: BatchingConfig,
    retry: sockudo_core::options::WebhookRetryConfig,
    request_timeout_ms: u64,
    enabled: AtomicBool,
    lifecycle: tokio::sync::Mutex<LifecycleState>,
    batched_webhooks: Arc<Mutex<Vec<JobData>>>,
    queue_manager: Option<Arc<QueueManager>>,
    app_manager: Arc<dyn AppManager + Send + Sync>,
    deferred_tasks: TaskTracker,
    enqueue_tasks: TaskTracker,
    batching_tasks: TaskTracker,
    batching_stop: CancellationToken,
    closed: AtomicBool,
    deferred_closed: AtomicBool,
}

impl WebhookIntegration {
    /// Construct a [`WebhookIntegration`] and validate queue delivery guarantees without
    /// starting queue consumers or the batching flush task. Call [`Self::start`] once
    /// apps and other server dependencies are initialized.
    ///
    /// # Errors
    ///
    /// Returns an error if the configured queue backend fails delivery guarantee
    /// validation (for example, `Error::Config` when strict redrive validation fails).
    pub async fn new_deferred(
        config: WebhookConfig,
        app_manager: Arc<dyn AppManager + Send + Sync>,
        queue_manager: Option<Arc<QueueManager>>,
    ) -> Result<Self> {
        let mut enabled = config.enabled;
        let stored_queue_manager = if enabled {
            if let Some(qm) = queue_manager {
                qm.validate_delivery_guarantees(WEBHOOK_QUEUE_NAME).await?;
                Some(qm)
            } else {
                warn!("webhooks enabled but no queue manager provided, disabling webhooks");
                enabled = false;
                None
            }
        } else {
            None
        };

        Ok(Self {
            batching: config.batching,
            retry: config.retry,
            request_timeout_ms: config.request_timeout_ms,
            enabled: AtomicBool::new(enabled),
            lifecycle: tokio::sync::Mutex::new(LifecycleState::Idle),
            batched_webhooks: Arc::new(Mutex::new(Vec::new())),
            queue_manager: stored_queue_manager,
            app_manager,
            deferred_tasks: TaskTracker::new(),
            enqueue_tasks: TaskTracker::new(),
            batching_tasks: TaskTracker::new(),
            batching_stop: CancellationToken::new(),
            closed: AtomicBool::new(false),
            deferred_closed: AtomicBool::new(false),
        })
    }

    /// Construct a [`WebhookIntegration`], validate queue delivery guarantees, and
    /// immediately start queue consumers and the optional batching flush task.
    ///
    /// # Errors
    ///
    /// Returns an error if queue delivery guarantee validation fails or if starting
    /// the queue processor fails.
    pub async fn new(
        config: WebhookConfig,
        app_manager: Arc<dyn AppManager + Send + Sync>,
        queue_manager: Option<Arc<QueueManager>>,
    ) -> Result<Self> {
        let integration = Self::new_deferred(config, app_manager, queue_manager).await?;
        integration.start().await?;
        Ok(integration)
    }

    /// Start webhook queue consumers and the optional batching flush task.
    ///
    /// Serialized against concurrent [`Self::start`] and [`Self::shutdown`] calls:
    /// concurrent callers wait until setup completes, repeated calls after a successful
    /// start are no-ops, failed starts remain retryable, and calls after shutdown are
    /// no-ops.
    ///
    /// # Errors
    ///
    /// Returns an error if the integration is enabled without an attached queue manager
    /// or if [`QueueManager::process_queue`] fails.
    pub async fn start(&self) -> Result<()> {
        let mut state = self.lifecycle.lock().await;
        if !self.is_enabled()
            || self.closed.load(Ordering::Acquire)
            || *state != LifecycleState::Idle
        {
            return Ok(());
        }
        let Some(queue_manager) = self.queue_manager.as_deref() else {
            debug_assert!(
                false,
                "enabled webhook integration must have a queue manager"
            );
            return Err(Error::Internal(
                "Queue manager not initialized for webhooks".to_string(),
            ));
        };
        self.setup_webhook_processor(queue_manager).await?;
        if self.batching.enabled && !self.closed.load(Ordering::Acquire) {
            self.start_batching_task();
        }
        *state = LifecycleState::Started;
        Ok(())
    }

    async fn setup_webhook_processor(&self, queue_manager: &QueueManager) -> Result<()> {
        let webhook_sender = Arc::new(WebhookSender::new(
            self.app_manager.clone(),
            self.retry.clone(),
            self.request_timeout_ms,
        ));
        let sender_clone = webhook_sender.clone();

        let processor: JobProcessorFnAsync = Box::new(move |job_data| {
            let consumer_span = crate::telemetry::consumer_span(&job_data);
            let sender_for_task = sender_clone.clone();
            Box::pin(
                async move {
                    debug!(
                        app_id = %job_data.app_id,
                        webhook_job_id = job_data.job_id.as_deref().unwrap_or("legacy"),
                        event_count = job_data.payload.events.len(),
                        "webhook job processing started"
                    );
                    sender_for_task.process_webhook_job(job_data).await
                }
                .instrument(consumer_span),
            )
        });

        queue_manager
            .process_queue(WEBHOOK_QUEUE_NAME, processor)
            .await?;
        Ok(())
    }

    fn start_batching_task(&self) {
        if !self.batching.enabled {
            return;
        }
        let queue_manager_clone = self.queue_manager.clone();
        let batched_webhooks_clone = self.batched_webhooks.clone();
        let batch_duration = self.batching.duration;
        let batch_size = self.batching.size.max(1);
        let stop = self.batching_stop.clone();

        self.batching_tasks.spawn(async move {
            let mut interval = interval(Duration::from_millis(batch_duration));
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    _ = interval.tick() => {}
                }
                // Finish an in-flight enqueue before honoring shutdown.
                if let Err(error) = Self::drain_batched_webhooks(
                    &batched_webhooks_clone,
                    &queue_manager_clone,
                    batch_size,
                )
                .await
                {
                    error!(error = %error, "failed to enqueue batched webhook jobs");
                }
            }
        });
    }

    /// Track delayed lifecycle producers so shutdown can preserve their normal deadlines.
    pub fn spawn_deferred(&self, future: impl std::future::Future<Output = ()> + Send + 'static) {
        let token = self.deferred_tasks.token();
        if self.deferred_closed.load(Ordering::Acquire) {
            warn!("deferred webhook rejected after shutdown");
            return;
        }
        tokio::spawn(async move {
            let _token = token;
            future.await;
        });
    }

    async fn drain_batched_webhooks(
        buffer: &Mutex<Vec<JobData>>,
        queue: &Option<Arc<QueueManager>>,
        batch_size: usize,
    ) -> Result<usize> {
        let jobs = std::mem::take(&mut *buffer.lock());
        let count = jobs.len();
        if count != 0 {
            let queue = queue
                .as_ref()
                .ok_or_else(|| Error::Queue("webhook queue unavailable".into()))?;
            queue
                .add_batch_to_queue(
                    WEBHOOK_QUEUE_NAME,
                    Self::merge_jobs_for_queue(jobs, batch_size),
                )
                .await?;
        }
        Ok(count)
    }

    /// Drain producers, join the interval task, then flush the final batch. Call after
    /// socket cleanup and presence leases have drained. The caller must bound this wait.
    /// Repeated calls re-enter the memory-queue drain when consumers were started, so a
    /// retried shutdown still waits for accepted jobs.
    ///
    /// # Errors
    ///
    /// Returns an error if flushing the final batched webhooks fails or if polling
    /// memory-queue drain statistics fails.
    pub async fn shutdown(&self) -> Result<usize> {
        self.deferred_closed.store(true, Ordering::Release);
        self.deferred_tasks.close();
        self.deferred_tasks.wait().await;
        self.closed.store(true, Ordering::Release);
        self.enqueue_tasks.close();
        self.enqueue_tasks.wait().await;
        let consumers_started = {
            let mut state = self.lifecycle.lock().await;
            let consumers_started = match *state {
                LifecycleState::Idle => false,
                LifecycleState::Started => true,
                LifecycleState::ShutDown { was_started } => was_started,
            };
            *state = LifecycleState::ShutDown {
                was_started: consumers_started,
            };
            consumers_started
        };
        self.batching_stop.cancel();
        self.batching_tasks.close();
        self.batching_tasks.wait().await;
        let flush_result = Self::drain_batched_webhooks(
            &self.batched_webhooks,
            &self.queue_manager,
            self.batching.size.max(1),
        )
        .await;
        if let Err(error) = &flush_result {
            warn!(error = %error, "failed to enqueue final webhook batch");
        }

        // Memory queues cannot preserve ready jobs across process exit. Broker-backed
        // queues retain queued work; waiting for their global depth would include peers.
        // A batch can be partially accepted before enqueue fails, so drain accepted
        // jobs within the caller's budget before returning the original flush error.
        if consumers_started
            && let Some(queue) = &self.queue_manager
            && queue.driver.backend() == sockudo_core::queue::QueueBackendKind::Memory
        {
            loop {
                let stats = queue.driver.stats(WEBHOOK_QUEUE_NAME).await?;
                if stats.ready == Some(0) && stats.active == Some(0) && stats.delayed == Some(0) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        flush_result
    }

    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    /// Stop accepting new webhook enqueues and prevent future [`Self::start`] calls
    /// from starting consumers. Does not stop queue consumers that are already running.
    pub fn disable_enqueue(&self) {
        self.enabled.store(false, Ordering::Release);
    }

    async fn add_webhook(&self, mut job_data: JobData) -> Result<()> {
        let _enqueue = self.enqueue_tasks.token();
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Queue("webhook integration is shutting down".into()));
        }
        if !self.is_enabled() {
            return Ok(());
        }
        crate::telemetry::capture(&mut job_data);
        if self.batching.enabled {
            self.batched_webhooks.lock().push(job_data);
        } else if let Some(qm) = &self.queue_manager {
            job_data.job_id = Some(uuid::Uuid::new_v4().simple().to_string());
            qm.add_to_queue(WEBHOOK_QUEUE_NAME, job_data).await?;
        } else {
            return Err(Error::Internal(
                "Queue manager not initialized for webhooks".to_string(),
            ));
        }
        Ok(())
    }

    /// Enqueue latency-sensitive work directly into the bounded queue.
    ///
    /// AI lifecycle traffic bypasses the optional in-process batching vector so
    /// producer backpressure and queue retry policy remain authoritative.
    async fn add_bounded_webhook(&self, mut job_data: JobData) -> Result<()> {
        let _enqueue = self.enqueue_tasks.token();
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Queue("webhook integration is shutting down".into()));
        }
        if !self.is_enabled() {
            return Ok(());
        }
        crate::telemetry::capture(&mut job_data);
        let Some(queue_manager) = &self.queue_manager else {
            return Err(Error::Internal(
                "Queue manager not initialized for webhooks".to_string(),
            ));
        };
        queue_manager
            .add_to_queue(WEBHOOK_QUEUE_NAME, job_data)
            .await
    }

    fn merge_jobs_for_queue(jobs: Vec<JobData>, batch_size: usize) -> Vec<JobData> {
        let mut merged = Vec::with_capacity(jobs.len());
        let mut current: Option<JobData> = None;
        let batch_size = batch_size.max(1);

        for job in jobs {
            for chunk in Self::split_job_by_size(job, batch_size) {
                match current.as_mut() {
                    Some(existing)
                        if existing.app_id == chunk.app_id
                            && existing.app_key == chunk.app_key
                            && existing.app_secret == chunk.app_secret
                            && existing.trace_context == chunk.trace_context
                            && existing.payload.events.len() + chunk.payload.events.len()
                                <= batch_size =>
                    {
                        existing.payload.time_ms =
                            existing.payload.time_ms.min(chunk.payload.time_ms);
                        existing.payload.events.extend(chunk.payload.events);
                    }
                    Some(_) => {
                        if let Some(finished) = current.take() {
                            merged.push(finished);
                        }
                        current = Some(chunk);
                    }
                    None => current = Some(chunk),
                }
            }
        }

        if let Some(finished) = current {
            merged.push(finished);
        }

        for job in &mut merged {
            job.job_id = Some(uuid::Uuid::new_v4().simple().to_string());
        }

        merged
    }

    fn split_job_by_size(job: JobData, batch_size: usize) -> Vec<JobData> {
        let batch_size = batch_size.max(1);
        if job.payload.events.len() <= batch_size {
            return vec![job];
        }

        let JobData {
            job_id: _,
            app_key,
            app_id,
            app_secret,
            trace_context,
            payload,
            original_signature,
        } = job;

        let JobPayload { time_ms, events } = payload;
        let chunk_count = events.len().div_ceil(batch_size);
        let mut chunks = Vec::with_capacity(chunk_count);

        let mut events = events.into_iter();
        for _ in 0..chunk_count {
            chunks.push(JobData {
                job_id: None,
                app_key: app_key.clone(),
                app_id: app_id.clone(),
                app_secret: app_secret.clone(),
                trace_context: trace_context.clone(),
                payload: JobPayload {
                    time_ms,
                    events: events.by_ref().take(batch_size).collect(),
                },
                original_signature: original_signature.clone(),
            });
        }

        chunks
    }

    fn create_job_data(
        &self,
        app: &App,
        events_payload: Vec<Value>,
        original_signature_for_queue: &str,
    ) -> JobData {
        let job_payload = JobPayload {
            time_ms: chrono::Utc::now().timestamp_millis(),
            events: events_payload,
        };
        JobData {
            job_id: None,
            app_key: app.key.clone(),
            app_id: app.id.clone(),
            app_secret: app.secret.clone(),
            trace_context: Default::default(),
            payload: job_payload,
            original_signature: original_signature_for_queue.to_string(),
        }
    }

    fn should_send_webhook(&self, app: &App, event_type_name: &str) -> bool {
        self.webhook_configured(app, event_type_name)
    }

    /// Cheap synchronous check: is a webhook configured for `event_type` on this app?
    /// Unlike `should_send_webhook` this does not allocate, so it is safe to
    /// call on the subscribe/unsubscribe hot path.
    pub fn webhook_configured(&self, app: &App, event_type: &str) -> bool {
        self.is_enabled()
            && app.webhooks_ref().is_some_and(|webhooks| {
                webhooks
                    .iter()
                    .any(|wh| wh.event_types.iter().any(|e| e.as_str() == event_type))
            })
    }

    /// Whether any subscription-count-derived webhook (channel_occupied,
    /// channel_vacated, subscription_count) is configured for this app. When this is
    /// false — and no client subscribes to the channel's meta-channel — the
    /// subscribe/unsubscribe hot path can skip the cluster-wide count fanout.
    pub fn wants_subscription_count(&self, app: &App) -> bool {
        self.webhook_configured(app, "channel_occupied")
            || self.webhook_configured(app, "channel_vacated")
            || self.webhook_configured(app, "subscription_count")
    }

    /// Like [`Self::webhook_configured`] but also checks the webhook's filter
    /// against `channel`. No filter matches all channels.
    pub fn wants_channel_count_webhook(&self, app: &App, event_type: &str, channel: &str) -> bool {
        self.is_enabled()
            && app.webhooks_ref().is_some_and(|webhooks| {
                webhooks.iter().any(|wh| {
                    wh.event_types.iter().any(|e| e.as_str() == event_type)
                        && wh
                            .filter
                            .as_ref()
                            .is_none_or(|f| f.matches_channel(channel))
                })
            })
    }

    pub async fn send_channel_occupied(&self, app: &App, channel: &str) -> Result<()> {
        if !self.should_send_webhook(app, "channel_occupied") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "channel_occupied",
            "channel": channel
        });
        let signature = format!("{}:{}:channel_occupied", app.id, channel);
        let job_data = self.create_job_data(app, vec![event_obj], &signature);

        self.add_webhook(job_data).await
    }

    pub async fn send_channel_vacated(&self, app: &App, channel: &str) -> Result<()> {
        if !self.should_send_webhook(app, "channel_vacated") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "channel_vacated",
            "channel": channel
        });
        let signature = format!("{}:{}:channel_vacated", app.id, channel);
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_webhook(job_data).await
    }

    pub async fn send_member_added(&self, app: &App, channel: &str, user_id: &str) -> Result<()> {
        if !self.should_send_webhook(app, "member_added") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "member_added",
            "channel": channel,
            "user_id": user_id
        });
        let signature = format!("{}:{}:{}:member_added", app.id, channel, user_id);
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_webhook(job_data).await
    }

    pub async fn send_member_removed(&self, app: &App, channel: &str, user_id: &str) -> Result<()> {
        if !self.should_send_webhook(app, "member_removed") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "member_removed",
            "channel": channel,
            "user_id": user_id
        });
        let signature = format!("{}:{}:{}:member_removed", app.id, channel, user_id);
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_webhook(job_data).await
    }

    pub async fn send_member_updated(
        &self,
        app: &App,
        channel: &str,
        user_id: &str,
        user_info: Value,
    ) -> Result<()> {
        if !self.should_send_webhook(app, "member_updated") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "member_updated",
            "channel": channel,
            "user_id": user_id,
            "user_info": user_info
        });
        let signature = format!("{}:{}:{}:member_updated", app.id, channel, user_id);
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_webhook(job_data).await
    }

    pub async fn send_client_event(
        &self,
        app: &App,
        channel: &str,
        event_name: &str,
        event_data: Value,
        socket_id: Option<&str>,
        user_id: Option<&str>,
    ) -> Result<()> {
        if !self.should_send_webhook(app, "client_event") {
            return Ok(());
        }

        let mut client_event_pusher_payload = json!({
            "name": "client_event",
            "channel": channel,
            "event": event_name,
            "data": event_data,
            "socket_id": socket_id,
        });

        if channel.starts_with("presence-")
            && let Some(uid) = user_id
        {
            client_event_pusher_payload["user_id"] = json!(uid);
        }

        let signature = format!(
            "{}:{}:{}:client_event",
            app.id,
            channel,
            socket_id.unwrap_or("unknown")
        );
        let job_data = self.create_job_data(app, vec![client_event_pusher_payload], &signature);
        self.add_webhook(job_data).await
    }

    pub async fn send_cache_missed(&self, app: &App, channel: &str) -> Result<()> {
        if !self.should_send_webhook(app, "cache_miss") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "cache_miss",
            "channel": channel,
            "data" : "{}"
        });
        let signature = format!("{}:{}:cache_miss", app.id, channel);
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_webhook(job_data).await
    }

    pub async fn send_ai_stream_cancelled(
        &self,
        app: &App,
        channel: &str,
        message_serial: &str,
        reason: &str,
    ) -> Result<()> {
        if !self.should_send_webhook(app, "ai_stream_cancelled") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "ai_stream_cancelled",
            "channel": channel,
            "message_serial": message_serial,
            "reason": reason,
        });
        let signature = format!(
            "{}:{}:{}:ai_stream_cancelled",
            app.id, channel, message_serial
        );
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_bounded_webhook(job_data).await
    }

    pub async fn send_ai_run_started(
        &self,
        app: &App,
        channel: &str,
        run_id: Option<&str>,
        client_id: Option<&str>,
    ) -> Result<()> {
        if !self.should_send_webhook(app, "ai_run_started") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "ai_run_started",
            "channel": channel,
            "run_id": run_id,
            "client_id": client_id,
        });
        let signature = format!(
            "{}:{}:{}:ai_run_started",
            app.id,
            channel,
            run_id.unwrap_or("unknown")
        );
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_bounded_webhook(job_data).await
    }

    pub async fn send_ai_turn_started(
        &self,
        app: &App,
        channel: &str,
        turn_id: Option<&str>,
        client_id: Option<&str>,
    ) -> Result<()> {
        if !self.should_send_webhook(app, "ai_turn_started") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "ai_turn_started",
            "channel": channel,
            "turn_id": turn_id,
            "client_id": client_id,
        });
        let signature = format!(
            "{}:{}:{}:ai_turn_started",
            app.id,
            channel,
            turn_id.unwrap_or("unknown")
        );
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_bounded_webhook(job_data).await
    }

    pub async fn send_ai_run_ended(
        &self,
        app: &App,
        channel: &str,
        run_id: Option<&str>,
        reason: &str,
        error_code: Option<&str>,
    ) -> Result<()> {
        if !self.should_send_webhook(app, "ai_run_ended") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "ai_run_ended",
            "channel": channel,
            "run_id": run_id,
            "reason": reason,
            "error_code": error_code,
        });
        let signature = format!(
            "{}:{}:{}:{}:ai_run_ended",
            app.id,
            channel,
            run_id.unwrap_or("unknown"),
            reason
        );
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_bounded_webhook(job_data).await
    }

    pub async fn send_ai_turn_ended(
        &self,
        app: &App,
        channel: &str,
        turn_id: Option<&str>,
        reason: &str,
        error_code: Option<&str>,
    ) -> Result<()> {
        if !self.should_send_webhook(app, "ai_turn_ended") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "ai_turn_ended",
            "channel": channel,
            "turn_id": turn_id,
            "reason": reason,
            "error_code": error_code,
        });
        let signature = format!(
            "{}:{}:{}:{}:ai_turn_ended",
            app.id,
            channel,
            turn_id.unwrap_or("unknown"),
            reason
        );
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_bounded_webhook(job_data).await
    }

    pub async fn send_ai_cancel_requested(
        &self,
        app: &App,
        channel: &str,
        turn_id: Option<&str>,
        client_id: Option<&str>,
    ) -> Result<()> {
        if !self.should_send_webhook(app, "ai_cancel_requested") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "ai_cancel_requested",
            "channel": channel,
            "run_id": turn_id,
            "turn_id": turn_id,
            "client_id": client_id,
        });
        let signature = format!(
            "{}:{}:{}:ai_cancel_requested",
            app.id,
            channel,
            turn_id.unwrap_or("unknown")
        );
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_bounded_webhook(job_data).await
    }

    pub async fn send_ai_stream_orphaned(
        &self,
        app: &App,
        channel: &str,
        message_serial: &str,
        reason: &str,
    ) -> Result<()> {
        if !self.should_send_webhook(app, "ai_stream_orphaned") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "ai_stream_orphaned",
            "channel": channel,
            "message_serial": message_serial,
            "reason": reason,
        });
        let signature = format!(
            "{}:{}:{}:ai_stream_orphaned",
            app.id, channel, message_serial
        );
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_bounded_webhook(job_data).await
    }

    pub async fn send_message_version_created(
        &self,
        app: &App,
        channel: &str,
        message_serial: &str,
        version_serial: &str,
        action: &str,
    ) -> Result<()> {
        if !self.should_send_webhook(app, "message_version_created") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "message_version_created",
            "channel": channel,
            "message_serial": message_serial,
            "version_serial": version_serial,
            "action": action,
        });
        let signature = format!(
            "{}:{}:{}:{}:message_version_created",
            app.id, channel, message_serial, version_serial
        );
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_webhook(job_data).await
    }

    pub async fn send_annotation_created(
        &self,
        app: &App,
        channel: &str,
        message_serial: &str,
        annotation_serial: &str,
        annotation_type: &str,
    ) -> Result<()> {
        if !self.should_send_webhook(app, "annotation_created") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "annotation_created",
            "channel": channel,
            "message_serial": message_serial,
            "annotation_serial": annotation_serial,
            "annotation_type": annotation_type,
        });
        let signature = format!(
            "{}:{}:{}:{}:annotation_created",
            app.id, channel, message_serial, annotation_serial
        );
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_webhook(job_data).await
    }

    pub async fn send_annotation_deleted(
        &self,
        app: &App,
        channel: &str,
        message_serial: &str,
        annotation_serial: &str,
        deleted_annotation_serial: &str,
        annotation_type: &str,
    ) -> Result<()> {
        if !self.should_send_webhook(app, "annotation_deleted") {
            return Ok(());
        }
        let event_obj = json!({
            "name": "annotation_deleted",
            "channel": channel,
            "message_serial": message_serial,
            "annotation_serial": annotation_serial,
            "deleted_annotation_serial": deleted_annotation_serial,
            "annotation_type": annotation_type,
        });
        let signature = format!(
            "{}:{}:{}:{}:annotation_deleted",
            app.id, channel, message_serial, annotation_serial
        );
        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_webhook(job_data).await
    }

    /// Sends a webhook when the subscription count for a channel changes.
    pub async fn send_subscription_count_changed(
        &self,
        app: &App,
        channel: &str,
        subscription_count: usize,
    ) -> Result<()> {
        if !self.should_send_webhook(app, "subscription_count") {
            return Ok(());
        }

        let event_obj = json!({
            "name": "subscription_count",
            "channel": channel,
            "subscription_count": subscription_count
        });

        let signature = format!(
            "{}:{}:subscription_count:{}",
            app.id, channel, subscription_count
        );

        let job_data = self.create_job_data(app, vec![event_obj], &signature);
        self.add_webhook(job_data).await
    }

    /// Check the health of the queue manager used by webhook integration
    pub async fn check_queue_health(&self) -> Result<()> {
        if let Some(qm) = &self.queue_manager {
            qm.check_health().await
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sockudo_app::memory_app_manager::MemoryAppManager;
    use sockudo_core::app::{AppFeaturesPolicy, AppLimitsPolicy, AppPolicy};
    use sockudo_core::webhook_types::{JobData, JobPayload, Webhook, WebhookFilter};
    use sockudo_queue::MemoryQueueManager;

    struct ControlledQueue {
        entered: tokio::sync::Notify,
        release: tokio::sync::Semaphore,
        jobs: Mutex<Vec<JobData>>,
        fail: AtomicBool,
    }

    struct ControlledDriver(Arc<ControlledQueue>);

    #[async_trait::async_trait]
    impl QueueInterface for ControlledDriver {
        async fn add_to_queue(&self, _: &str, job: JobData) -> Result<()> {
            self.0.entered.notify_one();
            self.0.release.acquire().await.unwrap().forget();
            if self.0.fail.load(Ordering::Acquire) {
                return Err(Error::Queue("injected enqueue failure".into()));
            }
            self.0.jobs.lock().push(job);
            Ok(())
        }
        async fn process_queue(&self, _: &str, _: JobProcessorFnAsync) -> Result<()> {
            Ok(())
        }
        async fn disconnect(&self) -> Result<()> {
            Ok(())
        }
        async fn check_health(&self) -> Result<()> {
            Ok(())
        }
    }

    fn controlled_queue() -> Arc<ControlledQueue> {
        Arc::new(ControlledQueue {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
            jobs: Mutex::new(Vec::new()),
            fail: AtomicBool::new(false),
        })
    }

    async fn batched_integration(queue: Arc<ControlledQueue>) -> Arc<WebhookIntegration> {
        Arc::new(
            WebhookIntegration::new(
                WebhookConfig {
                    batching: BatchingConfig {
                        enabled: true,
                        duration: 60_000,
                        size: 100,
                    },
                    ..Default::default()
                },
                Arc::new(MemoryAppManager::new()),
                Some(Arc::new(QueueManager::new(Box::new(ControlledDriver(
                    queue,
                ))))),
            )
            .await
            .unwrap(),
        )
    }

    fn removal_app() -> App {
        let mut app = test_app();
        app.policy.webhooks = Some(vec![Webhook {
            event_types: vec!["member_removed".into()],
            ..Default::default()
        }]);
        app
    }

    #[tokio::test]
    async fn shutdown_joins_in_flight_interval_enqueue_before_the_final_flush() {
        let queue = controlled_queue();
        let integration = batched_integration(queue.clone()).await;
        integration
            .send_member_removed(&removal_app(), "presence-room", "first")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), queue.entered.notified())
            .await
            .unwrap();
        integration
            .send_member_removed(&removal_app(), "presence-room", "last")
            .await
            .unwrap();
        let shutdown = tokio::spawn({
            let integration = integration.clone();
            async move { integration.shutdown().await }
        });
        tokio::task::yield_now().await;
        assert!(
            !shutdown.is_finished(),
            "an in-flight enqueue must be joined"
        );
        queue.release.add_permits(2);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), shutdown)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            1
        );
        assert_eq!(queue.jobs.lock().len(), 2);
        assert!(
            integration
                .send_member_removed(&removal_app(), "presence-room", "late")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn final_flush_propagates_enqueue_failure() {
        let queue = controlled_queue();
        let integration = batched_integration(queue.clone()).await;
        // Stop the ticker deterministically so only shutdown can enqueue this job.
        integration.batching_stop.cancel();
        integration.batching_tasks.close();
        integration.batching_tasks.wait().await;
        integration
            .send_member_removed(&removal_app(), "presence-room", "user")
            .await
            .unwrap();
        queue.fail.store(true, Ordering::Release);
        queue.release.add_permits(1);
        assert!(integration.shutdown().await.is_err());
        assert!(queue.jobs.lock().is_empty());
    }

    #[tokio::test]
    async fn final_flush_drains_accepted_memory_jobs_before_returning_capacity_error() {
        let driver =
            MemoryQueueManager::new_with_config(sockudo_core::options::QueueReliabilityConfig {
                memory_capacity: 1,
                ..Default::default()
            })
            .unwrap();
        // Attach the real queue without starting a processor or interval task, so
        // the final flush deterministically accepts one job and rejects the next.
        let mut integration = WebhookIntegration::new(
            WebhookConfig {
                enabled: false,
                batching: BatchingConfig {
                    enabled: true,
                    size: 1,
                    ..Default::default()
                },
                ..Default::default()
            },
            Arc::new(MemoryAppManager::new()),
            None,
        )
        .await
        .unwrap();
        integration.enabled.store(true, Ordering::Release);
        *integration.lifecycle.get_mut() = LifecycleState::Started;
        integration.queue_manager = Some(Arc::new(QueueManager::new(Box::new(driver.clone()))));
        for user in ["accepted", "rejected"] {
            integration
                .send_member_removed(&removal_app(), "presence-room", user)
                .await
                .unwrap();
        }

        let shutdown = integration.shutdown();
        tokio::pin!(shutdown);
        assert!(
            futures::poll!(&mut shutdown).is_pending(),
            "a partial enqueue failure must still wait for accepted ready jobs"
        );
        assert_eq!(
            driver.stats(WEBHOOK_QUEUE_NAME).await.unwrap().ready,
            Some(1)
        );

        let (started, mut received) = tokio::sync::mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        driver
            .process_queue(
                WEBHOOK_QUEUE_NAME,
                Box::new({
                    let release = release.clone();
                    move |job| {
                        let release = release.clone();
                        let started = started.clone();
                        Box::pin(async move {
                            started.send(job).unwrap();
                            release.acquire().await.unwrap().forget();
                            Ok(())
                        })
                    }
                }),
            )
            .await
            .unwrap();
        let job = tokio::time::timeout(Duration::from_secs(2), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(job.payload.events[0]["user_id"], json!("accepted"));
        assert_eq!(
            driver.stats(WEBHOOK_QUEUE_NAME).await.unwrap().active,
            Some(1)
        );
        assert!(
            futures::poll!(&mut shutdown).is_pending(),
            "shutdown must also wait for the accepted job to finish processing"
        );
        release.add_permits(1);
        let error = tokio::time::timeout(Duration::from_secs(2), &mut shutdown)
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(error, Error::BufferFull(_)));
        driver.disconnect().await.unwrap();
        let stats = driver.stats(WEBHOOK_QUEUE_NAME).await.unwrap();
        assert_eq!(stats.ready, Some(0));
        assert_eq!(stats.active, Some(0));
        assert_eq!(stats.completed, Some(1));
    }

    #[tokio::test]
    async fn shutdown_waits_for_a_deferred_producer_then_flushes_its_event() {
        let queue = controlled_queue();
        let integration = batched_integration(queue.clone()).await;
        let (release, wait) = tokio::sync::oneshot::channel();
        integration.spawn_deferred({
            let integration = integration.clone();
            async move {
                wait.await.unwrap();
                integration
                    .send_member_removed(&removal_app(), "presence-room", "user")
                    .await
                    .unwrap();
            }
        });
        let shutdown = tokio::spawn({
            let integration = integration.clone();
            async move { integration.shutdown().await }
        });
        tokio::task::yield_now().await;
        assert!(!shutdown.is_finished());
        queue.release.add_permits(1);
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), shutdown)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(queue.jobs.lock().len(), 1);
    }

    #[tokio::test]
    async fn shutdown_of_an_empty_buffer_is_idempotent() {
        let integration = batched_integration(controlled_queue()).await;
        assert_eq!(integration.shutdown().await.unwrap(), 0);
        assert_eq!(integration.shutdown().await.unwrap(), 0);
    }

    fn create_test_queue_manager() -> Arc<QueueManager> {
        let driver = MemoryQueueManager::new();
        driver.start_processing();
        Arc::new(QueueManager::new(Box::new(driver)))
    }

    fn test_app() -> App {
        App::from_policy(
            "test_app".to_string(),
            "test_key".to_string(),
            "test_secret".to_string(),
            true,
            AppPolicy {
                limits: AppLimitsPolicy {
                    max_connections: 100,
                    max_client_events_per_second: 100,
                    ..Default::default()
                },
                features: AppFeaturesPolicy {
                    enable_client_messages: true,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
    }

    #[tokio::test]
    async fn test_send_cache_missed() {
        let app = test_app();
        let app_manager = Arc::new(MemoryAppManager::new());
        let config = WebhookConfig {
            ..Default::default()
        };
        let queue_manager = create_test_queue_manager();
        let integration = WebhookIntegration::new(config, app_manager.clone(), Some(queue_manager))
            .await
            .unwrap();

        let result = integration.send_cache_missed(&app, "test_channel").await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_send_ai_stream_cancelled() {
        let mut app = test_app();
        app.policy.webhooks = Some(vec![Webhook {
            event_types: vec!["ai_stream_cancelled".to_string()],
            ..Webhook::default()
        }]);
        let app_manager = Arc::new(MemoryAppManager::new());
        let config = WebhookConfig {
            ..Default::default()
        };
        let queue_manager = create_test_queue_manager();
        let integration = WebhookIntegration::new(config, app_manager, Some(queue_manager))
            .await
            .unwrap();

        let result = integration
            .send_ai_stream_cancelled(&app, "ai-chat", "msg-1", "orphan_timeout")
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn ai_webhooks_bypass_the_unbounded_batching_vector() {
        let mut app = test_app();
        app.policy.webhooks = Some(vec![Webhook {
            event_types: vec!["ai_run_started".to_string()],
            ..Webhook::default()
        }]);
        let app_manager = Arc::new(MemoryAppManager::new());
        let queue_manager = create_test_queue_manager();
        let integration = WebhookIntegration::new(
            WebhookConfig {
                batching: BatchingConfig {
                    enabled: true,
                    duration: 60_000,
                    size: 100,
                },
                ..WebhookConfig::default()
            },
            app_manager,
            Some(queue_manager),
        )
        .await
        .unwrap();

        integration
            .send_ai_run_started(&app, "ai-chat", Some("run-1"), Some("client-1"))
            .await
            .unwrap();
        assert!(integration.batched_webhooks.lock().is_empty());
    }

    #[tokio::test]
    async fn test_send_ai_observability_and_version_webhooks() {
        let mut app = test_app();
        app.policy.webhooks = Some(vec![Webhook {
            event_types: vec![
                "ai_run_started".to_string(),
                "ai_run_ended".to_string(),
                "ai_turn_started".to_string(),
                "ai_turn_ended".to_string(),
                "ai_cancel_requested".to_string(),
                "ai_stream_orphaned".to_string(),
                "message_version_created".to_string(),
                "annotation_created".to_string(),
                "annotation_deleted".to_string(),
            ],
            ..Webhook::default()
        }]);
        let app_manager = Arc::new(MemoryAppManager::new());
        let queue_manager = create_test_queue_manager();
        let integration =
            WebhookIntegration::new(WebhookConfig::default(), app_manager, Some(queue_manager))
                .await
                .unwrap();

        assert!(
            integration
                .send_ai_run_started(&app, "ai-chat", Some("run-1"), Some("client-1"))
                .await
                .is_ok()
        );
        assert!(
            integration
                .send_ai_run_ended(&app, "ai-chat", Some("run-1"), "complete", None)
                .await
                .is_ok()
        );
        assert!(
            integration
                .send_ai_turn_started(&app, "ai-chat", Some("legacy-turn-1"), Some("client-1"))
                .await
                .is_ok()
        );
        assert!(
            integration
                .send_ai_turn_ended(&app, "ai-chat", Some("legacy-turn-1"), "complete", None)
                .await
                .is_ok()
        );
        assert!(
            integration
                .send_ai_cancel_requested(&app, "ai-chat", Some("run-1"), Some("client-1"))
                .await
                .is_ok()
        );
        assert!(
            integration
                .send_ai_stream_orphaned(&app, "ai-chat", "msg-1", "orphan_timeout")
                .await
                .is_ok()
        );
        assert!(
            integration
                .send_message_version_created(&app, "ai-chat", "msg-1", "ver-1", "message.append",)
                .await
                .is_ok()
        );
        assert!(
            integration
                .send_annotation_created(&app, "ai-chat", "msg-1", "ann-1", "reaction")
                .await
                .is_ok()
        );
        assert!(
            integration
                .send_annotation_deleted(
                    &app,
                    "ai-chat",
                    "msg-1",
                    "ann-del-1",
                    "ann-1",
                    "reaction",
                )
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn test_send_subscription_count_changed() {
        let app = test_app();
        let app_manager = Arc::new(MemoryAppManager::new());
        let config = WebhookConfig {
            ..Default::default()
        };
        let queue_manager = create_test_queue_manager();
        let integration = WebhookIntegration::new(config, app_manager.clone(), Some(queue_manager))
            .await
            .unwrap();

        let result = integration
            .send_subscription_count_changed(&app, "test_channel", 5)
            .await;
        assert!(result.is_ok());

        let config = WebhookConfig {
            enabled: true,
            ..Default::default()
        };
        let queue_manager = create_test_queue_manager();
        let integration = WebhookIntegration::new(config, app_manager, Some(queue_manager))
            .await
            .unwrap();

        let result = integration
            .send_subscription_count_changed(&app, "test_channel", 5)
            .await;
        assert!(result.is_ok());
    }

    #[test]
    fn test_webhook_config_serialization() {
        let config = WebhookConfig {
            enabled: true,
            batching: BatchingConfig {
                enabled: true,
                duration: 1000,
                size: 50,
            },
            retry: sockudo_core::options::WebhookRetryConfig::default(),
            request_timeout_ms: 10_000,
            process_id: "test-process".to_string(),
            debug: false,
        };

        let serialized = sonic_rs::to_string(&config).unwrap();
        let deserialized: WebhookConfig = sonic_rs::from_str(&serialized).unwrap();

        assert_eq!(config.enabled, deserialized.enabled);
        assert_eq!(config.batching.enabled, deserialized.batching.enabled);
        assert_eq!(config.batching.duration, deserialized.batching.duration);
        assert_eq!(config.batching.size, deserialized.batching.size);
    }

    #[tokio::test]
    async fn test_webhook_integration_new() {
        let app_manager = Arc::new(MemoryAppManager::new());
        let config = WebhookConfig {
            ..Default::default()
        };

        let queue_manager = create_test_queue_manager();
        let integration = WebhookIntegration::new(config, app_manager, Some(queue_manager)).await;
        assert!(integration.is_ok());
    }

    #[tokio::test]
    async fn test_webhook_integration_send_event() {
        let app = test_app();
        let app_manager = Arc::new(MemoryAppManager::new());
        let config = WebhookConfig {
            ..Default::default()
        };
        let queue_manager = create_test_queue_manager();
        let integration = WebhookIntegration::new(config, app_manager.clone(), Some(queue_manager))
            .await
            .unwrap();

        let result = integration
            .send_client_event(
                &app,
                "test_channel",
                "test_event",
                json!("test_data"),
                None,
                None,
            )
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_webhook_integration_send_client_event() {
        let app = test_app();
        let app_manager = Arc::new(MemoryAppManager::new());
        let config = WebhookConfig {
            ..Default::default()
        };
        let queue_manager = create_test_queue_manager();
        let integration = WebhookIntegration::new(config, app_manager.clone(), Some(queue_manager))
            .await
            .unwrap();

        let result = integration
            .send_client_event(
                &app,
                "test_channel",
                "test_event",
                json!("test_data"),
                None,
                None,
            )
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_webhook_integration_send_member_added() {
        let app = test_app();
        let app_manager = Arc::new(MemoryAppManager::new());
        let config = WebhookConfig {
            ..Default::default()
        };
        let queue_manager = create_test_queue_manager();
        let integration = WebhookIntegration::new(config, app_manager.clone(), Some(queue_manager))
            .await
            .unwrap();

        let result = integration
            .send_member_added(&app, "test_channel", "test_user")
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_webhook_integration_send_member_removed() {
        let app = test_app();
        let app_manager = Arc::new(MemoryAppManager::new());
        let config = WebhookConfig {
            ..Default::default()
        };
        let queue_manager = create_test_queue_manager();
        let integration = WebhookIntegration::new(config, app_manager.clone(), Some(queue_manager))
            .await
            .unwrap();

        let result = integration
            .send_member_removed(&app, "test_channel", "test_user")
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_webhook_integration_send_channel_occupied() {
        let app = test_app();
        let app_manager = Arc::new(MemoryAppManager::new());
        let config = WebhookConfig {
            ..Default::default()
        };
        let queue_manager = create_test_queue_manager();
        let integration = WebhookIntegration::new(config, app_manager.clone(), Some(queue_manager))
            .await
            .unwrap();

        let result = integration
            .send_channel_occupied(&app, "test_channel")
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_webhook_integration_send_channel_vacated() {
        let app = test_app();
        let app_manager = Arc::new(MemoryAppManager::new());
        let config = WebhookConfig {
            ..Default::default()
        };
        let queue_manager = create_test_queue_manager();
        let integration = WebhookIntegration::new(config, app_manager.clone(), Some(queue_manager))
            .await
            .unwrap();

        let result = integration.send_channel_vacated(&app, "test_channel").await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_webhook_integration_send_subscription_count_changed() {
        let app = test_app();
        let app_manager = Arc::new(MemoryAppManager::new());
        let config = WebhookConfig {
            ..Default::default()
        };
        let queue_manager = create_test_queue_manager();
        let integration = WebhookIntegration::new(config, app_manager.clone(), Some(queue_manager))
            .await
            .unwrap();

        let result = integration
            .send_subscription_count_changed(&app, "test_channel", 5)
            .await;
        assert!(result.is_ok());
    }

    #[test]
    fn test_merge_jobs_for_queue_batches_by_app_and_size() {
        let jobs = vec![
            JobData {
                job_id: None,
                app_key: "key-a".to_string(),
                app_id: "app-a".to_string(),
                app_secret: "secret-a".to_string(),
                trace_context: Default::default(),
                payload: JobPayload {
                    time_ms: 10,
                    events: vec![json!({"name": "channel_occupied", "channel": "one"})],
                },
                original_signature: "sig-1".to_string(),
            },
            JobData {
                job_id: None,
                app_key: "key-a".to_string(),
                app_id: "app-a".to_string(),
                app_secret: "secret-a".to_string(),
                trace_context: Default::default(),
                payload: JobPayload {
                    time_ms: 20,
                    events: vec![json!({"name": "channel_vacated", "channel": "two"})],
                },
                original_signature: "sig-2".to_string(),
            },
            JobData {
                job_id: None,
                app_key: "key-b".to_string(),
                app_id: "app-b".to_string(),
                app_secret: "secret-b".to_string(),
                trace_context: Default::default(),
                payload: JobPayload {
                    time_ms: 30,
                    events: vec![json!({"name": "channel_occupied", "channel": "three"})],
                },
                original_signature: "sig-3".to_string(),
            },
        ];

        let merged = WebhookIntegration::merge_jobs_for_queue(jobs, 2);

        assert_eq!(merged.len(), 2);
        assert!(merged.iter().all(|job| job.job_id.is_some()));
        assert_ne!(merged[0].job_id, merged[1].job_id);
        assert_eq!(merged[0].app_id, "app-a");
        assert_eq!(merged[0].payload.events.len(), 2);
        assert_eq!(merged[1].app_id, "app-b");
        assert_eq!(merged[1].payload.events.len(), 1);
    }

    async fn make_integration(enabled: bool) -> WebhookIntegration {
        let app_manager = Arc::new(MemoryAppManager::new());
        let queue_manager = create_test_queue_manager();
        WebhookIntegration::new(
            WebhookConfig {
                enabled,
                ..Default::default()
            },
            app_manager,
            Some(queue_manager),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn wants_channel_count_webhook_no_webhooks_configured() {
        let integration = make_integration(true).await;
        let app = test_app();
        assert!(!integration.wants_channel_count_webhook(
            &app,
            "channel_occupied",
            "presence-lobby"
        ));
    }

    #[tokio::test]
    async fn wants_channel_count_webhook_event_type_mismatch() {
        let integration = make_integration(true).await;
        let mut app = test_app();
        app.policy.webhooks = Some(vec![Webhook {
            event_types: vec!["channel_vacated".to_string()],
            ..Webhook::default()
        }]);
        assert!(!integration.wants_channel_count_webhook(
            &app,
            "channel_occupied",
            "presence-lobby"
        ));
    }

    #[tokio::test]
    async fn wants_channel_count_webhook_match_no_filter() {
        let integration = make_integration(true).await;
        let mut app = test_app();
        app.policy.webhooks = Some(vec![Webhook {
            event_types: vec!["channel_occupied".to_string()],
            ..Webhook::default()
        }]);
        assert!(integration.wants_channel_count_webhook(&app, "channel_occupied", "public-room"));
        assert!(integration.wants_channel_count_webhook(&app, "channel_occupied", "private-x"));
        assert!(integration.wants_channel_count_webhook(
            &app,
            "channel_occupied",
            "presence-lobby"
        ));
    }

    #[tokio::test]
    async fn wants_channel_count_webhook_filter_prefix_match() {
        let integration = make_integration(true).await;
        let mut app = test_app();
        app.policy.webhooks = Some(vec![Webhook {
            event_types: vec!["channel_occupied".to_string()],
            filter: Some(WebhookFilter {
                channel_prefix: Some("presence-".to_string()),
                ..Default::default()
            }),
            ..Webhook::default()
        }]);
        assert!(integration.wants_channel_count_webhook(
            &app,
            "channel_occupied",
            "presence-lobby"
        ));
    }

    #[tokio::test]
    async fn wants_channel_count_webhook_filter_prefix_no_match() {
        let integration = make_integration(true).await;
        let mut app = test_app();
        app.policy.webhooks = Some(vec![Webhook {
            event_types: vec!["channel_occupied".to_string()],
            filter: Some(WebhookFilter {
                channel_prefix: Some("presence-".to_string()),
                ..Default::default()
            }),
            ..Webhook::default()
        }]);
        assert!(!integration.wants_channel_count_webhook(&app, "channel_occupied", "private-x"));
    }

    #[tokio::test]
    async fn wants_channel_count_webhook_two_webhooks_second_filter_matches() {
        let integration = make_integration(true).await;
        let mut app = test_app();
        app.policy.webhooks = Some(vec![
            Webhook {
                event_types: vec!["channel_occupied".to_string()],
                filter: Some(WebhookFilter {
                    channel_prefix: Some("presence-".to_string()),
                    ..Default::default()
                }),
                ..Webhook::default()
            },
            Webhook {
                event_types: vec!["channel_occupied".to_string()],
                filter: Some(WebhookFilter {
                    channel_prefix: Some("private-".to_string()),
                    ..Default::default()
                }),
                ..Webhook::default()
            },
        ]);
        assert!(integration.wants_channel_count_webhook(&app, "channel_occupied", "private-x"));
    }

    #[tokio::test]
    async fn wants_channel_count_webhook_no_filter_webhook_matches_all() {
        let integration = make_integration(true).await;
        let mut app = test_app();
        app.policy.webhooks = Some(vec![
            Webhook {
                event_types: vec!["channel_occupied".to_string()],
                filter: None,
                ..Webhook::default()
            },
            Webhook {
                event_types: vec!["channel_occupied".to_string()],
                filter: Some(WebhookFilter {
                    channel_prefix: Some("presence-".to_string()),
                    ..Default::default()
                }),
                ..Webhook::default()
            },
        ]);
        assert!(integration.wants_channel_count_webhook(&app, "channel_occupied", "public-room"));
        assert!(integration.wants_channel_count_webhook(&app, "channel_occupied", "private-x"));
    }

    #[tokio::test]
    async fn wants_channel_count_webhook_disabled_integration() {
        let integration = make_integration(false).await;
        let mut app = test_app();
        app.policy.webhooks = Some(vec![Webhook {
            event_types: vec!["channel_occupied".to_string()],
            ..Webhook::default()
        }]);
        assert!(!integration.wants_channel_count_webhook(
            &app,
            "channel_occupied",
            "presence-lobby"
        ));
    }

    #[test]
    fn test_merge_jobs_for_queue_splits_oversized_jobs() {
        let job = JobData {
            job_id: None,
            app_key: "key-a".to_string(),
            app_id: "app-a".to_string(),
            app_secret: "secret-a".to_string(),
            trace_context: Default::default(),
            payload: JobPayload {
                time_ms: 10,
                events: vec![
                    json!({"name": "channel_occupied", "channel": "one"}),
                    json!({"name": "channel_occupied", "channel": "two"}),
                    json!({"name": "channel_occupied", "channel": "three"}),
                ],
            },
            original_signature: "sig-1".to_string(),
        };

        let merged = WebhookIntegration::merge_jobs_for_queue(vec![job], 2);

        assert_eq!(merged.len(), 2);
        assert!(merged.iter().all(|job| job.job_id.is_some()));
        assert_ne!(merged[0].job_id, merged[1].job_id);
        assert_eq!(merged[0].payload.events.len(), 2);
        assert_eq!(merged[1].payload.events.len(), 1);
    }

    struct CountingProcessQueueDriver {
        process_calls: Arc<std::sync::atomic::AtomicUsize>,
        fail_process: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl QueueInterface for CountingProcessQueueDriver {
        async fn add_to_queue(&self, _: &str, _: JobData) -> Result<()> {
            Ok(())
        }
        async fn process_queue(&self, _: &str, _: JobProcessorFnAsync) -> Result<()> {
            self.process_calls.fetch_add(1, Ordering::AcqRel);
            if self.fail_process.load(Ordering::Acquire) {
                return Err(Error::Queue("injected process_queue failure".into()));
            }
            Ok(())
        }
        async fn disconnect(&self) -> Result<()> {
            Ok(())
        }
        async fn check_health(&self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn deferred_start_does_not_consume_until_started() {
        let driver = MemoryQueueManager::new();
        driver.start_processing();

        let app = removal_app();
        let app_manager = Arc::new(MemoryAppManager::new());
        let integration = WebhookIntegration::new_deferred(
            WebhookConfig::default(),
            app_manager.clone(),
            Some(Arc::new(QueueManager::new(Box::new(driver.clone())))),
        )
        .await
        .unwrap();

        integration
            .send_member_removed(&app, "presence-room", "user-1")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let stats = driver.stats(WEBHOOK_QUEUE_NAME).await.unwrap();
        assert_eq!(
            stats.ready,
            Some(1),
            "job must remain queued before start() is called"
        );
        assert_eq!(stats.active, Some(0));
        assert_eq!(stats.completed, Some(0));

        app_manager.create_app(app).await.unwrap();
        integration.start().await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let stats = driver.stats(WEBHOOK_QUEUE_NAME).await.unwrap();
                if stats.ready == Some(0) && stats.active == Some(0) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("consumer should drain queued job once start() is called");
        driver.disconnect().await.unwrap();
    }

    #[tokio::test]
    async fn start_is_idempotent_and_resets_on_process_queue_error() {
        let process_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fail_process = Arc::new(AtomicBool::new(true));
        let integration = WebhookIntegration::new_deferred(
            WebhookConfig::default(),
            Arc::new(MemoryAppManager::new()),
            Some(Arc::new(QueueManager::new(Box::new(
                CountingProcessQueueDriver {
                    process_calls: process_calls.clone(),
                    fail_process: fail_process.clone(),
                },
            )))),
        )
        .await
        .unwrap();

        assert_eq!(process_calls.load(Ordering::Acquire), 0);
        assert!(integration.start().await.is_err());
        assert_eq!(process_calls.load(Ordering::Acquire), 1);

        fail_process.store(false, Ordering::Release);
        integration.start().await.unwrap();
        integration.start().await.unwrap();
        assert_eq!(
            process_calls.load(Ordering::Acquire),
            2,
            "start() must retry after failure and then be idempotent"
        );
    }

    #[tokio::test]
    async fn shutdown_before_start_on_memory_queue_returns_without_hanging() {
        let driver = MemoryQueueManager::new();
        let integration = WebhookIntegration::new_deferred(
            WebhookConfig::default(),
            Arc::new(MemoryAppManager::new()),
            Some(Arc::new(QueueManager::new(Box::new(driver.clone())))),
        )
        .await
        .unwrap();

        integration
            .send_member_removed(&removal_app(), "presence-room", "user-1")
            .await
            .unwrap();
        assert_eq!(
            driver.stats(WEBHOOK_QUEUE_NAME).await.unwrap().ready,
            Some(1)
        );

        let flushed = tokio::time::timeout(Duration::from_secs(1), integration.shutdown())
            .await
            .expect("shutdown() before start() must not hang waiting for unstarted memory workers")
            .unwrap();
        assert_eq!(flushed, 0);
    }

    #[tokio::test]
    async fn start_after_shutdown_is_a_noop() {
        let process_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let integration = WebhookIntegration::new_deferred(
            WebhookConfig {
                batching: BatchingConfig {
                    enabled: true,
                    duration: 10,
                    size: 10,
                },
                ..Default::default()
            },
            Arc::new(MemoryAppManager::new()),
            Some(Arc::new(QueueManager::new(Box::new(
                CountingProcessQueueDriver {
                    process_calls: process_calls.clone(),
                    fail_process: Arc::new(AtomicBool::new(false)),
                },
            )))),
        )
        .await
        .unwrap();

        integration.shutdown().await.unwrap();
        integration.start().await.unwrap();
        assert_eq!(
            process_calls.load(Ordering::Acquire),
            0,
            "start() after shutdown() must not start queue processors"
        );
        assert_eq!(
            *integration.lifecycle.lock().await,
            LifecycleState::ShutDown { was_started: false },
            "lifecycle must remain ShutDown when start() is called after shutdown()"
        );
    }

    struct BlockingMemoryQueueDriver {
        inner: MemoryQueueManager,
        process_calls: Arc<std::sync::atomic::AtomicUsize>,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Semaphore>,
        fail_process: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl QueueInterface for BlockingMemoryQueueDriver {
        async fn add_to_queue(&self, queue_name: &str, data: JobData) -> Result<()> {
            self.inner.add_to_queue(queue_name, data).await
        }
        async fn process_queue(
            &self,
            queue_name: &str,
            callback: JobProcessorFnAsync,
        ) -> Result<()> {
            self.process_calls.fetch_add(1, Ordering::AcqRel);
            self.entered.notify_one();
            self.release.acquire().await.unwrap().forget();
            if self.fail_process.load(Ordering::Acquire) {
                return Err(Error::Queue("injected process_queue failure".into()));
            }
            self.inner.process_queue(queue_name, callback).await
        }
        async fn disconnect(&self) -> Result<()> {
            self.inner.disconnect().await
        }
        async fn check_health(&self) -> Result<()> {
            self.inner.check_health().await
        }
        fn backend(&self) -> sockudo_core::queue::QueueBackendKind {
            self.inner.backend()
        }
        async fn stats(&self, queue_name: &str) -> Result<sockudo_core::queue::QueueStats> {
            self.inner.stats(queue_name).await
        }
    }

    #[tokio::test]
    async fn concurrent_start_waits_for_in_flight_setup() {
        let process_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let integration = Arc::new(
            WebhookIntegration::new_deferred(
                WebhookConfig::default(),
                Arc::new(MemoryAppManager::new()),
                Some(Arc::new(QueueManager::new(Box::new(
                    BlockingMemoryQueueDriver {
                        inner: MemoryQueueManager::new(),
                        process_calls: process_calls.clone(),
                        entered: entered.clone(),
                        release: release.clone(),
                        fail_process: Arc::new(AtomicBool::new(false)),
                    },
                )))),
            )
            .await
            .unwrap(),
        );

        let first = tokio::spawn({
            let integration = integration.clone();
            async move { integration.start().await }
        });
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .unwrap();

        let second = tokio::spawn({
            let integration = integration.clone();
            async move { integration.start().await }
        });
        tokio::task::yield_now().await;
        assert!(
            !second.is_finished(),
            "concurrent start() must wait until consumers finish starting"
        );

        release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(2), first)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), second)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(process_calls.load(Ordering::Acquire), 1);
    }

    #[tokio::test]
    async fn concurrent_shutdown_during_failed_start_does_not_hang_memory_drain() {
        let inner = MemoryQueueManager::new();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let integration = Arc::new(
            WebhookIntegration::new_deferred(
                WebhookConfig::default(),
                Arc::new(MemoryAppManager::new()),
                Some(Arc::new(QueueManager::new(Box::new(
                    BlockingMemoryQueueDriver {
                        inner: inner.clone(),
                        process_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                        entered: entered.clone(),
                        release: release.clone(),
                        fail_process: Arc::new(AtomicBool::new(true)),
                    },
                )))),
            )
            .await
            .unwrap(),
        );

        integration
            .send_member_removed(&removal_app(), "presence-room", "user-1")
            .await
            .unwrap();
        assert_eq!(
            inner.stats(WEBHOOK_QUEUE_NAME).await.unwrap().ready,
            Some(1)
        );

        let start_task = tokio::spawn({
            let integration = integration.clone();
            async move { integration.start().await }
        });
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .unwrap();

        let shutdown_task = tokio::spawn({
            let integration = integration.clone();
            async move { integration.shutdown().await }
        });
        tokio::task::yield_now().await;
        assert!(
            !shutdown_task.is_finished(),
            "shutdown() must serialize behind in-flight start()"
        );

        release.add_permits(1);
        assert!(
            tokio::time::timeout(Duration::from_secs(2), start_task)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        let flushed = tokio::time::timeout(Duration::from_secs(1), shutdown_task)
            .await
            .expect("shutdown() must not hang on memory drain after failed start()")
            .unwrap()
            .unwrap();
        assert_eq!(flushed, 0);
    }

    struct HoldingConsumerMemoryQueueDriver {
        inner: MemoryQueueManager,
        job_started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Semaphore>,
    }

    #[async_trait::async_trait]
    impl QueueInterface for HoldingConsumerMemoryQueueDriver {
        async fn add_to_queue(&self, queue_name: &str, data: JobData) -> Result<()> {
            self.inner.add_to_queue(queue_name, data).await
        }
        async fn process_queue(&self, queue_name: &str, _: JobProcessorFnAsync) -> Result<()> {
            let job_started = self.job_started.clone();
            let release = self.release.clone();
            self.inner
                .process_queue(
                    queue_name,
                    Box::new(move |_| {
                        let job_started = job_started.clone();
                        let release = release.clone();
                        Box::pin(async move {
                            job_started.notify_one();
                            release.acquire().await.unwrap().forget();
                            Ok(())
                        })
                    }),
                )
                .await
        }
        async fn disconnect(&self) -> Result<()> {
            self.inner.disconnect().await
        }
        async fn check_health(&self) -> Result<()> {
            self.inner.check_health().await
        }
        fn backend(&self) -> sockudo_core::queue::QueueBackendKind {
            self.inner.backend()
        }
        async fn stats(&self, queue_name: &str) -> Result<sockudo_core::queue::QueueStats> {
            self.inner.stats(queue_name).await
        }
    }

    #[tokio::test]
    async fn shutdown_retry_after_cancel_still_drains_memory_queue() {
        let inner = MemoryQueueManager::new();
        inner.start_processing();
        let job_started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let integration = WebhookIntegration::new(
            WebhookConfig::default(),
            Arc::new(MemoryAppManager::new()),
            Some(Arc::new(QueueManager::new(Box::new(
                HoldingConsumerMemoryQueueDriver {
                    inner: inner.clone(),
                    job_started: job_started.clone(),
                    release: release.clone(),
                },
            )))),
        )
        .await
        .unwrap();

        integration
            .send_member_removed(&removal_app(), "presence-room", "user-1")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), job_started.notified())
            .await
            .expect("consumer should pick up the queued job");
        assert_eq!(
            inner.stats(WEBHOOK_QUEUE_NAME).await.unwrap().active,
            Some(1)
        );

        {
            let mut first_shutdown = std::pin::pin!(integration.shutdown());
            assert!(
                futures::poll!(&mut first_shutdown).is_pending(),
                "first shutdown must wait for the in-flight memory job"
            );
            // Dropping `first_shutdown` simulates cancelling the drain at a timeout.
        }
        assert_eq!(
            *integration.lifecycle.lock().await,
            LifecycleState::ShutDown { was_started: true }
        );

        let mut retry_shutdown = std::pin::pin!(integration.shutdown());
        assert!(
            futures::poll!(&mut retry_shutdown).is_pending(),
            "retried shutdown must still wait for accepted memory jobs"
        );

        release.add_permits(1);
        let flushed = tokio::time::timeout(Duration::from_secs(2), &mut retry_shutdown)
            .await
            .expect("retried shutdown must complete once the active job finishes")
            .unwrap();
        assert_eq!(flushed, 0);

        let stats = inner.stats(WEBHOOK_QUEUE_NAME).await.unwrap();
        assert_eq!(stats.ready, Some(0));
        assert_eq!(stats.active, Some(0));
        assert_eq!(stats.completed, Some(1));
        inner.disconnect().await.unwrap();
    }
}
