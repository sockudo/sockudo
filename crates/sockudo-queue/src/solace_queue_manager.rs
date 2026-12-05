//! Solace PubSub+ queue backend over MQTT 5.
//!
//! Jobs are published with QoS 1 to `<prefix>/queue/<name>` and consumed through the MQTT 5
//! shared subscription `$share/sockudo-workers/<prefix>/queue/<name>`, so each job reaches
//! one worker. The connection type (`mqtt`, `mqtts`, `ws`, `wss`) only selects the transport.
//!
//! Delivery notes:
//! - Solace shared subscriptions are QoS 0 only and need a clean session, so consumption is
//!   at most once: a job delivered to a worker that crashes before finishing is lost. Publishing
//!   uses QoS 1 and waits for the broker PUBACK, so an enqueue is confirmed.
//! - A failed job is republished with an incremented attempt counter. After
//!   `reliability.max_attempts` it is published to `<prefix>/queue/<name>/dlq`.
//! - MQTT has no broker-side delay, so delayed delivery is not supported.
//! - Jobs survive only if the broker retains them. Provision a Solace queue that subscribes
//!   to the job topics (and the `/dlq` topics) so they are persisted. If the broker reports
//!   that nothing matched the topic, the enqueue fails instead of silently dropping the job.

use crate::ArcJobProcessorFn;
use crate::broker_batch::prepare_default_batch;
use crate::worker_registry::WorkerRegistry;
use async_trait::async_trait;
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use rumqttc::Outgoing;
use rumqttc::PublishOptions;
use rumqttc::mqttbytes::QoS;
use rumqttc::mqttbytes::v5::{PubAckReason, Publish, PublishProperties, SubscribeReasonCode};
use rumqttc::{AsyncClient, Event, EventLoop, Incoming};
use sockudo_core::error::{Error, Result};
use sockudo_core::options::{QueueReliabilityConfig, SolaceAdapterConfig, validate_solace_topic};
use sockudo_core::queue::{
    QueueBackendKind, QueueCapabilities, QueueInterface, QueueJobId, QueueJobRequest,
};
use sockudo_core::solace_client::build_mqtt_options;
use sockudo_core::webhook_types::{JobData, JobProcessorFnAsync};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

const DELIVERY_ATTEMPT_PROPERTY: &str = "sockudo-delivery-attempt";
const SHARE_GROUP: &str = "sockudo-workers";
const REQUEST_CHANNEL_CAPACITY: usize = 4096;
const RECONNECT_DELAY_MIN: Duration = Duration::from_secs(1);
const RECONNECT_DELAY_MAX: Duration = Duration::from_secs(30);
const DISCONNECT_FLUSH_TIMEOUT: Duration = Duration::from_millis(500);

type PublishWaiter = oneshot::Sender<std::result::Result<(), String>>;

/// Publish confirmations. Only one publish is outstanding at a time (`publish_lock`), so the
/// next outgoing packet id and PUBACK belong to it.
#[derive(Default)]
struct Confirmations {
    /// The publish handed to the client whose packet id is not known yet.
    awaiting_send: Option<PublishWaiter>,
    /// True once `awaiting_send` has been queued in the client.
    queued: bool,
    /// Abandoned publishes that may still leave the client later. Their outgoing events are
    /// skipped so they are not attributed to a newer publish.
    stale_sends: usize,
    /// Publishes on the wire, waiting for the broker PUBACK.
    in_flight: HashMap<u16, PublishWaiter>,
    /// The subscribe handed to the client whose packet id is not known yet.
    awaiting_subscribe: Option<oneshot::Sender<bool>>,
    /// True once `awaiting_subscribe` has been queued in the client.
    subscribe_queued: bool,
    /// Abandoned subscribes that may still leave the client later. Their outgoing events are
    /// skipped so they are not attributed to a newer subscribe.
    stale_subscribe_sends: usize,
    /// Subscribes on the wire, waiting for the broker SUBACK.
    subscribe_in_flight: HashMap<u16, oneshot::Sender<bool>>,
}

struct Shared {
    client: AsyncClient,
    config: SolaceAdapterConfig,
    reliability: QueueReliabilityConfig,
    connected: AtomicBool,
    /// Stops the consumer workers.
    workers_stop: CancellationToken,
    /// Stops the MQTT event loop, after the workers have drained.
    shutdown: CancellationToken,
    publish_lock: tokio::sync::Mutex<()>,
    subscribe_lock: tokio::sync::Mutex<()>,
    /// Consumers whose subscription is being restored after a reconnect.
    pending_resubscribes: AtomicUsize,
    confirmations: Mutex<Confirmations>,
    /// Job topic -> worker inbox.
    consumers: DashMap<String, mpsc::Sender<Publish>>,
}

pub struct SolaceQueueManager {
    shared: Arc<Shared>,
    workers: WorkerRegistry,
}

impl SolaceQueueManager {
    pub async fn new(config: SolaceAdapterConfig) -> Result<Self> {
        Self::new_with_reliability(config, QueueReliabilityConfig::default()).await
    }

    pub async fn new_with_reliability(
        config: SolaceAdapterConfig,
        reliability: QueueReliabilityConfig,
    ) -> Result<Self> {
        reliability.validate().map_err(Error::Config)?;
        let client_id = format!("sockudo-queue-{}", uuid::Uuid::new_v4().simple());
        let mut options = build_mqtt_options(&config, &client_id)
            .map_err(|e| Error::Queue(format!("Invalid Solace queue configuration: {e}")))?;
        // Solace rejects shared subscriptions on sessions that outlive the connection.
        options.set_clean_start(true);

        let (client, mut eventloop) = AsyncClient::builder(options)
            .capacity(REQUEST_CHANNEL_CAPACITY)
            .build();

        let connect_timeout = Duration::from_millis(config.connection_timeout_ms.max(1));
        match tokio::time::timeout(connect_timeout, async {
            loop {
                match eventloop.poll().await {
                    Ok(Event::Incoming(Incoming::ConnAck(_))) => return Ok(()),
                    Ok(_) => {}
                    Err(e) => return Err(e),
                }
            }
        })
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                return Err(Error::Queue(format!("Failed to connect to Solace: {e}")));
            }
            Err(_) => {
                return Err(Error::Queue("Timed out connecting to Solace".to_string()));
            }
        }

        let shared = Arc::new(Shared {
            client,
            config,
            reliability,
            connected: AtomicBool::new(true),
            workers_stop: CancellationToken::new(),
            shutdown: CancellationToken::new(),
            publish_lock: tokio::sync::Mutex::new(()),
            subscribe_lock: tokio::sync::Mutex::new(()),
            pending_resubscribes: AtomicUsize::new(0),
            confirmations: Mutex::new(Confirmations::default()),
            consumers: DashMap::new(),
        });
        let workers = WorkerRegistry::default();
        tokio::spawn(run_event_loop(shared.clone(), eventloop));

        info!(
            connection_type = shared.config.connection_type.as_str(),
            "queue manager connected"
        );
        Ok(Self { shared, workers })
    }

    fn job_topic(&self, queue_name: &str) -> Result<String> {
        validate_queue_name(queue_name)?;
        Ok(format!(
            "{}/queue/{}",
            self.shared.config.prefix, queue_name
        ))
    }

    async fn publish_batch(&self, queue_name: &str, jobs: Vec<JobData>) -> Result<()> {
        if jobs.is_empty() {
            return Ok(());
        }
        let topic = self.job_topic(queue_name)?;
        for data in jobs {
            let payload = sonic_rs::to_vec(&data)
                .map_err(|e| Error::Queue(format!("Failed to serialize Solace job: {e}")))?;
            self.shared.publish_confirmed(&topic, payload, 1).await?;
        }
        Ok(())
    }
}

impl Shared {
    fn timeout(&self) -> Duration {
        Duration::from_millis(self.config.request_timeout_ms.max(1))
    }

    fn require_connected(&self) -> Result<()> {
        if self.connected.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(Error::Queue(
                "Solace queue connection is not connected".to_string(),
            ))
        }
    }

    /// Publish at QoS 1 and wait for the broker PUBACK. The whole call, including waiting for
    /// the publish slot, is bounded by `request_timeout_ms`.
    async fn publish_confirmed(&self, topic: &str, payload: Vec<u8>, attempt: u32) -> Result<()> {
        self.require_connected()?;
        let deadline = tokio::time::Instant::now() + self.timeout();
        let timed_out =
            || Error::Queue("Timed out waiting for Solace to confirm the job".to_string());

        let guard = tokio::time::timeout_at(deadline, self.publish_lock.lock())
            .await
            .map_err(|_| timed_out())?;
        let (tx, rx) = oneshot::channel();
        {
            let mut confirmations = self.confirmations.lock();
            confirmations.awaiting_send = Some(tx);
            confirmations.queued = false;
        }

        let properties = PublishProperties {
            user_properties: vec![(DELIVERY_ATTEMPT_PROPERTY.to_string(), attempt.to_string())],
            ..Default::default()
        };
        let outcome = tokio::time::timeout_at(deadline, async {
            self.client
                .publish(
                    topic,
                    Bytes::from(payload),
                    PublishOptions::new(QoS::AtLeastOnce)
                        .retain(false)
                        .properties(properties),
                )
                .await
                .map_err(|e| Error::Queue(format!("Failed to publish Solace job: {e}")))?;
            self.confirmations.lock().queued = true;
            match rx.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(reason)) => Err(Error::Queue(format!("Solace rejected job: {reason}"))),
                Err(_) => Err(Error::Queue(
                    "Solace session was reset before the job was confirmed".to_string(),
                )),
            }
        })
        .await;

        {
            let mut confirmations = self.confirmations.lock();
            // A queued publish that never reported a packet id may still leave later.
            if confirmations.awaiting_send.take().is_some() && confirmations.queued {
                confirmations.stale_sends += 1;
            }
            confirmations.queued = false;
        }
        drop(guard);
        outcome.unwrap_or_else(|_| Err(timed_out()))
    }

    /// Subscribe and wait for the broker to accept every filter.
    async fn subscribe_confirmed(&self, filter: String) -> Result<()> {
        self.require_connected()?;
        let deadline = tokio::time::Instant::now() + self.timeout();
        let _guard = tokio::time::timeout_at(deadline, self.subscribe_lock.lock())
            .await
            .map_err(|_| Error::Queue("Timed out waiting to subscribe on Solace".to_string()))?;
        let (tx, rx) = oneshot::channel();
        {
            let mut confirmations = self.confirmations.lock();
            confirmations.awaiting_subscribe = Some(tx);
            confirmations.subscribe_queued = false;
        }
        let result = tokio::time::timeout_at(deadline, async {
            self.client
                .subscribe(filter, QoS::AtMostOnce)
                .await
                .map_err(|e| Error::Queue(format!("Failed to subscribe to Solace queue: {e}")))?;
            self.confirmations.lock().subscribe_queued = true;
            match rx.await {
                Ok(true) => Ok(()),
                Ok(false) => Err(Error::Queue(
                    "Solace rejected the queue subscription; check the client ACL and that shared subscriptions are enabled"
                        .to_string(),
                )),
                Err(_) => Err(Error::Queue(
                    "Solace session was reset before the subscription was confirmed".to_string(),
                )),
            }
        })
        .await;
        self.finish_subscribe();
        result.unwrap_or_else(|_| {
            Err(Error::Queue(
                "Timed out waiting for Solace to confirm the subscription".to_string(),
            ))
        })
    }

    fn finish_subscribe(&self) {
        let mut confirmations = self.confirmations.lock();
        // A queued subscribe that never reported a packet id may still leave later.
        if confirmations.awaiting_subscribe.take().is_some() && confirmations.subscribe_queued {
            confirmations.stale_subscribe_sends += 1;
        }
        confirmations.subscribe_queued = false;
        confirmations
            .subscribe_in_flight
            .retain(|_, waiter| !waiter.is_closed());
    }

    fn on_outgoing_publish(&self, pkid: u16) {
        if pkid == 0 {
            return;
        }
        let mut confirmations = self.confirmations.lock();
        // A retransmission reuses the packet id.
        if confirmations.in_flight.contains_key(&pkid) {
            return;
        }
        if confirmations.stale_sends > 0 {
            confirmations.stale_sends -= 1;
            return;
        }
        if let Some(waiter) = confirmations.awaiting_send.take() {
            confirmations.in_flight.insert(pkid, waiter);
        }
    }

    fn on_puback(&self, pkid: u16, reason: PubAckReason) {
        let Some(waiter) = self.confirmations.lock().in_flight.remove(&pkid) else {
            return;
        };
        let result = match reason {
            PubAckReason::Success => Ok(()),
            PubAckReason::NoMatchingSubscribers => {
                Err("no matching subscribers; bind a Solace queue to the job topic".to_string())
            }
            other => Err(format!("{other:?}")),
        };
        let _ = waiter.send(result);
    }

    fn on_outgoing_subscribe(&self, pkid: u16) {
        if pkid == 0 {
            return;
        }
        let mut confirmations = self.confirmations.lock();
        // A retransmission reuses the packet id.
        if confirmations.subscribe_in_flight.contains_key(&pkid) {
            return;
        }
        if confirmations.stale_subscribe_sends > 0 {
            confirmations.stale_subscribe_sends -= 1;
            return;
        }
        if let Some(waiter) = confirmations.awaiting_subscribe.take() {
            confirmations.subscribe_in_flight.insert(pkid, waiter);
        }
    }

    fn on_suback(&self, pkid: u16, accepted: bool) {
        let Some(waiter) = self.confirmations.lock().subscribe_in_flight.remove(&pkid) else {
            return;
        };
        let _ = waiter.send(accepted);
    }

    /// Fail requests that were on the wire when the session ended. Requests still queued in
    /// the client keep their place, so their confirmations stay aligned.
    fn fail_in_flight(&self) {
        let mut confirmations = self.confirmations.lock();
        confirmations.in_flight.clear();
        confirmations.subscribe_in_flight.clear();
    }
}

/// Restore one consumer's subscription after a reconnect, retrying until the broker accepts it.
async fn resubscribe_consumer(shared: Arc<Shared>, topic: String) {
    shared.pending_resubscribes.fetch_add(1, Ordering::AcqRel);
    loop {
        if shared.shutdown.is_cancelled() || !shared.consumers.contains_key(&topic) {
            break;
        }
        match shared.subscribe_confirmed(share_filter(&topic)).await {
            Ok(()) => break,
            Err(e) => warn!(queue = %topic, error = %e, "resubscribe failed, retrying"),
        }
        tokio::select! {
            _ = shared.shutdown.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
    }
    shared.pending_resubscribes.fetch_sub(1, Ordering::AcqRel);
}

fn validate_queue_name(queue_name: &str) -> Result<()> {
    // `<name>/dlq` is the dead-letter topic of queue `<name>`, so it cannot be a queue itself.
    if validate_solace_topic(queue_name).is_err() || queue_name.ends_with("/dlq") {
        return Err(Error::Queue(
            "invalid Solace queue name: use letters, digits, '.', '_', '-' and '/' segments, not ending in /dlq"
                .to_string(),
        ));
    }
    Ok(())
}

async fn run_event_loop(shared: Arc<Shared>, mut eventloop: EventLoop) {
    let mut reconnect_delay = RECONNECT_DELAY_MIN;
    loop {
        let event = tokio::select! {
            _ = shared.shutdown.cancelled() => break,
            event = eventloop.poll() => event,
        };
        match event {
            Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                reconnect_delay = RECONNECT_DELAY_MIN;
                shared.connected.store(true, Ordering::Release);
                // Sessions are clean: publishes on the old wire are gone and the
                // subscriptions must be restored.
                shared.fail_in_flight();
                let topics: Vec<String> = shared
                    .consumers
                    .iter()
                    .map(|entry| entry.key().clone())
                    .collect();
                for topic in topics {
                    tokio::spawn(resubscribe_consumer(shared.clone(), topic));
                }
                info!("queue connection established");
            }
            Ok(Event::Incoming(Incoming::SubAck(ack))) => {
                shared.on_suback(
                    ack.pkid,
                    ack.return_codes
                        .iter()
                        .all(|code| matches!(code, SubscribeReasonCode::Success(_))),
                );
            }
            Ok(Event::Incoming(Incoming::PubAck(ack))) => {
                shared.on_puback(ack.pkid, ack.reason);
            }
            Ok(Event::Incoming(Incoming::Publish(publish))) => dispatch_delivery(&shared, publish),
            Ok(Event::Outgoing(Outgoing::Publish(pkid))) => shared.on_outgoing_publish(pkid),
            Ok(Event::Outgoing(Outgoing::Subscribe(pkid))) => shared.on_outgoing_subscribe(pkid),
            Ok(_) => {}
            Err(e) => {
                shared.connected.store(false, Ordering::Release);
                // Publishes already on the wire fail now instead of timing out.
                shared.fail_in_flight();
                warn!(
                                        error = %e,
                    retry_delay_ms = reconnect_delay.as_millis() as u64,
                    "queue connection error, retrying"
                );
                tokio::select! {
                    _ = shared.shutdown.cancelled() => break,
                    _ = tokio::time::sleep(reconnect_delay) => {}
                }
                reconnect_delay = (reconnect_delay * 2).min(RECONNECT_DELAY_MAX);
            }
        }
    }
    if shared.connected.load(Ordering::Acquire) && shared.client.try_disconnect().is_ok() {
        let _ = tokio::time::timeout(DISCONNECT_FLUSH_TIMEOUT, async {
            loop {
                match eventloop.poll().await {
                    Ok(Event::Outgoing(Outgoing::Disconnect)) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        })
        .await;
    }
    debug!("event loop ended");
}

fn share_filter(topic: &str) -> String {
    format!("$share/{SHARE_GROUP}/{topic}")
}

fn dispatch_delivery(shared: &Arc<Shared>, publish: Publish) {
    let topic = String::from_utf8_lossy(&publish.topic).into_owned();
    let Some(sender) = shared.consumers.get(&topic).map(|entry| entry.clone()) else {
        warn!(queue = %topic, "delivery for a queue without a consumer, job dropped");
        return;
    };
    // Shared subscriptions deliver at QoS 0, so a full worker inbox means the job is lost.
    if sender.try_send(publish).is_err() {
        warn!(queue = %topic, "worker inbox full or closed, job dropped");
    }
}

impl Drop for SolaceQueueManager {
    fn drop(&mut self) {
        // The event loop and workers hold `Shared`, so an abandoned manager only releases
        // its connection and tasks if dropping cancels them.
        self.shared.workers_stop.cancel();
        self.shared.shutdown.cancel();
    }
}

#[async_trait]
impl QueueInterface for SolaceQueueManager {
    async fn add_to_queue(&self, queue_name: &str, data: JobData) -> Result<()> {
        self.publish_batch(queue_name, vec![data]).await
    }

    async fn add_batch_to_queue(&self, queue_name: &str, data: Vec<JobData>) -> Result<()> {
        self.publish_batch(queue_name, data).await
    }

    async fn enqueue_batch(
        &self,
        queue_name: &str,
        jobs: Vec<QueueJobRequest>,
    ) -> Result<Vec<QueueJobId>> {
        let prepared = prepare_default_batch(self.backend(), jobs)?;
        self.publish_batch(queue_name, prepared.data).await?;
        Ok(prepared.ids)
    }

    async fn process_queue(&self, queue_name: &str, callback: JobProcessorFnAsync) -> Result<()> {
        let topic = self.job_topic(queue_name)?;
        let dead_letter_topic = format!("{topic}/dlq");
        let prefetch = self.shared.reliability.worker_prefetch.max(1);
        let max_attempts = self.shared.reliability.max_attempts;

        let (tx, mut rx) = mpsc::channel::<Publish>(prefetch);
        match self.shared.consumers.entry(topic.clone()) {
            dashmap::Entry::Occupied(_) => {
                return Err(Error::Queue(format!(
                    "Solace queue {queue_name} already has a consumer"
                )));
            }
            dashmap::Entry::Vacant(entry) => {
                entry.insert(tx);
            }
        }
        if let Err(e) = self.shared.subscribe_confirmed(share_filter(&topic)).await {
            self.shared.consumers.remove(&topic);
            return Err(e);
        }

        let callback: ArcJobProcessorFn = Arc::from(callback);
        let shared = self.shared.clone();

        self.workers.spawn(async move {
            let permits = Arc::new(Semaphore::new(prefetch));
            let mut in_flight = tokio::task::JoinSet::new();
            let mut stopping = false;
            loop {
                let publish = tokio::select! {
                    _ = shared.workers_stop.cancelled(), if !stopping => {
                        // Stop new deliveries to this worker, then drain buffered jobs.
                        shared.consumers.remove(&topic);
                        stopping = true;
                        continue;
                    }
                    Some(result) = in_flight.join_next(), if !in_flight.is_empty() => {
                        if let Err(error) = result {
                            error!(error = %error, "solace queue callback task failed");
                        }
                        continue;
                    }
                    publish = rx.recv() => publish,
                };
                let Some(publish) = publish else { break };
                let Ok(permit) = permits.clone().acquire_owned().await else {
                    break;
                };
                let shared = shared.clone();
                let callback = callback.clone();
                let topic = topic.clone();
                let dead_letter_topic = dead_letter_topic.clone();
                in_flight.spawn(async move {
                    process_delivery(
                        &shared,
                        publish,
                        callback,
                        &topic,
                        &dead_letter_topic,
                        max_attempts,
                    )
                    .await;
                    drop(permit);
                });
            }
            while let Some(result) = in_flight.join_next().await {
                if let Err(error) = result {
                    error!(error = %error, "solace queue callback task failed while draining");
                }
            }
            info!("queue consumer stopped");
        });

        Ok(())
    }

    async fn disconnect(&self) -> Result<()> {
        // Stop consumers first, drain buffered jobs and active callbacks while the connection is
        // still up, then close the connection.
        self.shared.workers_stop.cancel();
        self.workers
            .shutdown(Duration::from_millis(
                self.shared.reliability.shutdown_timeout_ms,
            ))
            .await;
        self.shared.shutdown.cancel();
        Ok(())
    }

    async fn check_health(&self) -> Result<()> {
        self.shared.require_connected()?;
        if self.shared.pending_resubscribes.load(Ordering::Acquire) > 0 {
            return Err(Error::Queue(
                "Solace queue subscriptions are being restored".to_string(),
            ));
        }
        Ok(())
    }

    fn backend(&self) -> QueueBackendKind {
        QueueBackendKind::Solace
    }

    fn capabilities(&self) -> QueueCapabilities {
        QueueCapabilities {
            consume: true,
            acknowledgements: false,
            delayed_delivery: false,
            retries: true,
            dead_letter: true,
            deduplication: false,
            leasing: false,
            // Durability depends on the broker queue bound to the job topics.
            durable: false,
            batch_enqueue: true,
            observable_lag: false,
        }
    }
}

async fn process_delivery(
    shared: &Shared,
    publish: Publish,
    callback: ArcJobProcessorFn,
    topic: &str,
    dead_letter_topic: &str,
    max_attempts: u32,
) {
    let attempt = delivery_attempt(&publish);
    let outcome = match sonic_rs::from_slice::<JobData>(&publish.payload) {
        Ok(job) => match callback(job).await {
            Ok(()) => Outcome::Done,
            Err(_) => {
                // The processor error can carry endpoint or payload data, so only its
                // occurrence is logged.
                warn!(
                    attempt_count = attempt,
                    max_attempts = max_attempts,
                    "queue processor failed, error omitted because it may contain endpoint or payload data"
                );
                if attempt >= max_attempts {
                    Outcome::DeadLetter
                } else {
                    Outcome::Retry(attempt.saturating_add(1))
                }
            }
        },
        Err(error) => {
            error!(error = %error, "failed to deserialize queue job");
            Outcome::DeadLetter
        }
    };

    let republished = match outcome {
        Outcome::Done => Ok(()),
        Outcome::Retry(next) => {
            shared
                .publish_confirmed(topic, publish.payload.to_vec(), next)
                .await
        }
        Outcome::DeadLetter => {
            shared
                .publish_confirmed(dead_letter_topic, publish.payload.to_vec(), attempt)
                .await
        }
    };
    if let Err(error) = republished {
        // The delivery was QoS 0, so there is nothing to leave unacknowledged.
        error!(
                        error = %error,
            "failed to republish queue delivery, job dropped"
        );
    }
}

enum Outcome {
    Done,
    Retry(u32),
    DeadLetter,
}

fn delivery_attempt(publish: &Publish) -> u32 {
    publish
        .properties
        .as_ref()
        .and_then(|properties| {
            properties
                .user_properties
                .iter()
                .find(|(key, _)| key == DELIVERY_ATTEMPT_PROPERTY)
        })
        .and_then(|(_, value)| value.parse().ok())
        .unwrap_or(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_names_reject_mqtt_wildcards() {
        assert!(validate_queue_name("webhooks").is_ok());
        assert!(validate_queue_name("push/fcm").is_ok());
        assert!(validate_queue_name("a+b").is_err());
        assert!(validate_queue_name("a#").is_err());
        assert!(validate_queue_name("").is_err());
    }

    fn test_shared() -> Shared {
        let options = build_mqtt_options(&SolaceAdapterConfig::default(), "test").unwrap();
        let (client, _eventloop) = AsyncClient::builder(options).capacity(8).build();
        Shared {
            client,
            config: SolaceAdapterConfig::default(),
            reliability: QueueReliabilityConfig::default(),
            connected: AtomicBool::new(true),
            workers_stop: CancellationToken::new(),
            shutdown: CancellationToken::new(),
            publish_lock: tokio::sync::Mutex::new(()),
            subscribe_lock: tokio::sync::Mutex::new(()),
            pending_resubscribes: AtomicUsize::new(0),
            confirmations: Mutex::new(Confirmations::default()),
            consumers: DashMap::new(),
        }
    }

    #[test]
    fn dropping_the_manager_cancels_the_event_loop_and_workers() {
        let shared = Arc::new(test_shared());
        let manager = SolaceQueueManager {
            shared: shared.clone(),
            workers: WorkerRegistry::default(),
        };
        drop(manager);
        assert!(shared.workers_stop.is_cancelled());
        assert!(shared.shutdown.is_cancelled());
    }

    #[test]
    fn puback_resolves_the_waiter_that_owns_the_packet_id() {
        let shared = test_shared();
        let (tx, mut rx) = oneshot::channel();
        shared.confirmations.lock().awaiting_send = Some(tx);
        shared.on_outgoing_publish(7);
        shared.on_puback(7, PubAckReason::Success);
        assert_eq!(rx.try_recv().unwrap(), Ok(()));
    }

    #[test]
    fn no_matching_subscribers_rejects_the_enqueue() {
        let shared = test_shared();
        let (tx, mut rx) = oneshot::channel();
        shared.confirmations.lock().awaiting_send = Some(tx);
        shared.on_outgoing_publish(3);
        shared.on_puback(3, PubAckReason::NoMatchingSubscribers);
        assert!(rx.try_recv().unwrap().is_err());
    }

    #[test]
    fn abandoned_publish_is_not_attributed_to_the_next_job() {
        let shared = test_shared();
        // Job A timed out while queued, then job B registers its waiter.
        shared.confirmations.lock().stale_sends = 1;
        let (tx_b, mut rx_b) = oneshot::channel();
        shared.confirmations.lock().awaiting_send = Some(tx_b);

        // A leaves the client first and gets packet id 1; B gets packet id 2.
        shared.on_outgoing_publish(1);
        shared.on_outgoing_publish(2);
        shared.on_puback(1, PubAckReason::UnspecifiedError);
        assert!(rx_b.try_recv().is_err(), "A's PUBACK must not resolve B");
        shared.on_puback(2, PubAckReason::Success);
        assert_eq!(rx_b.try_recv().unwrap(), Ok(()));
    }

    #[test]
    fn session_reset_fails_publishes_already_on_the_wire() {
        let shared = test_shared();
        let (tx, mut rx) = oneshot::channel();
        shared.confirmations.lock().awaiting_send = Some(tx);
        shared.on_outgoing_publish(9);
        shared.fail_in_flight();
        assert!(matches!(
            rx.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
    }

    #[test]
    fn suback_resolves_the_waiter_that_owns_the_packet_id() {
        let shared = test_shared();
        let (tx, mut rx) = oneshot::channel();
        shared.confirmations.lock().awaiting_subscribe = Some(tx);
        shared.on_outgoing_subscribe(5);
        shared.on_suback(5, true);
        assert!(rx.try_recv().unwrap());
    }

    #[test]
    fn abandoned_subscribe_is_not_attributed_to_the_next_subscription() {
        let shared = test_shared();
        // Subscribe A timed out while queued, then B registers its waiter.
        shared.confirmations.lock().stale_subscribe_sends = 1;
        let (tx_b, mut rx_b) = oneshot::channel();
        shared.confirmations.lock().awaiting_subscribe = Some(tx_b);

        // A leaves the client first and gets packet id 1; B gets packet id 2.
        shared.on_outgoing_subscribe(1);
        shared.on_outgoing_subscribe(2);
        shared.on_suback(1, true);
        assert!(rx_b.try_recv().is_err(), "A's SUBACK must not resolve B");
        shared.on_suback(2, false);
        assert!(!rx_b.try_recv().unwrap());
    }

    #[test]
    fn late_suback_after_finish_does_not_resolve_a_newer_subscription() {
        let shared = test_shared();
        // A reached the wire, but its waiter was dropped when the call timed out.
        let (tx_a, rx_a) = oneshot::channel();
        shared.confirmations.lock().awaiting_subscribe = Some(tx_a);
        shared.on_outgoing_subscribe(3);
        drop(rx_a);
        shared.finish_subscribe();

        let (tx_b, mut rx_b) = oneshot::channel();
        shared.confirmations.lock().awaiting_subscribe = Some(tx_b);
        shared.on_outgoing_subscribe(4);
        shared.on_suback(3, true);
        assert!(
            rx_b.try_recv().is_err(),
            "A's late SUBACK must not resolve B"
        );
        shared.on_suback(4, true);
        assert!(rx_b.try_recv().unwrap());
    }

    #[test]
    fn delivery_attempt_defaults_to_one() {
        let publish = Publish::new("t", QoS::AtLeastOnce, Bytes::new(), None);
        assert_eq!(delivery_attempt(&publish), 1);

        let publish = Publish::new(
            "t",
            QoS::AtLeastOnce,
            Bytes::new(),
            Some(PublishProperties {
                user_properties: vec![(DELIVERY_ATTEMPT_PROPERTY.to_string(), "3".to_string())],
                ..Default::default()
            }),
        );
        assert_eq!(delivery_attempt(&publish), 3);
    }
}
