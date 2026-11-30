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
use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::mqttbytes::v5::{PubAckReason, Publish, PublishProperties};
use rumqttc::v5::{AsyncClient, Event, EventLoop, Incoming};
use sockudo_core::error::{Error, Result};
use sockudo_core::options::{QueueReliabilityConfig, SolaceAdapterConfig, validate_solace_topic};
use sockudo_core::queue::{
    QueueBackendKind, QueueCapabilities, QueueInterface, QueueJobId, QueueJobRequest,
};
use sockudo_core::solace_client::build_mqtt_options;
use sockudo_core::webhook_types::{JobData, JobProcessorFnAsync};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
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

#[derive(Default)]
struct Confirmations {
    /// Publishes handed to the client whose packet id is not known yet, in send order.
    awaiting_send: VecDeque<PublishWaiter>,
    /// Publishes on the wire, waiting for the broker PUBACK.
    in_flight: HashMap<u16, PublishWaiter>,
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

        let (client, mut eventloop) = AsyncClient::new(options, REQUEST_CHANNEL_CAPACITY);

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
            confirmations: Mutex::new(Confirmations::default()),
            consumers: DashMap::new(),
        });
        let workers = WorkerRegistry::default();
        tokio::spawn(run_event_loop(shared.clone(), eventloop));

        info!(
            queue_driver = "solace",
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
        for chunk in jobs.chunks(self.shared.reliability.max_batch_size) {
            let mut pending = Vec::with_capacity(chunk.len());
            for data in chunk {
                let payload = sonic_rs::to_vec(data)
                    .map_err(|e| Error::Queue(format!("Failed to serialize Solace job: {e}")))?;
                pending.push(self.shared.send(&topic, payload, 1).await?);
            }
            for waiter in pending {
                self.shared.await_confirmation(waiter).await?;
            }
        }
        Ok(())
    }
}

impl Shared {
    fn timeout(&self) -> Duration {
        Duration::from_millis(self.config.request_timeout_ms.max(1))
    }

    /// Hand a QoS 1 message to the MQTT client and return a receiver for the broker PUBACK.
    async fn send(
        &self,
        topic: &str,
        payload: Vec<u8>,
        attempt: u32,
    ) -> Result<oneshot::Receiver<std::result::Result<(), String>>> {
        let (tx, rx) = oneshot::channel();
        // Holding the lock across the send keeps `awaiting_send` in packet-id assignment order.
        let _guard = self.publish_lock.lock().await;
        self.confirmations.lock().awaiting_send.push_back(tx);
        let properties = PublishProperties {
            user_properties: vec![(DELIVERY_ATTEMPT_PROPERTY.to_string(), attempt.to_string())],
            ..Default::default()
        };
        if let Err(e) = self
            .client
            .publish_with_properties(
                topic,
                QoS::AtLeastOnce,
                false,
                Bytes::from(payload),
                properties,
            )
            .await
        {
            self.confirmations.lock().awaiting_send.pop_back();
            return Err(Error::Queue(format!("Failed to publish Solace job: {e}")));
        }
        Ok(rx)
    }

    async fn await_confirmation(
        &self,
        rx: oneshot::Receiver<std::result::Result<(), String>>,
    ) -> Result<()> {
        match tokio::time::timeout(self.timeout(), rx).await {
            Ok(Ok(Ok(()))) => Ok(()),
            Ok(Ok(Err(reason))) => Err(Error::Queue(format!("Solace rejected job: {reason}"))),
            Ok(Err(_)) => Err(Error::Queue(
                "Solace session was reset before the job was confirmed".to_string(),
            )),
            Err(_) => Err(Error::Queue(
                "Timed out waiting for Solace to confirm the job".to_string(),
            )),
        }
    }

    async fn publish_confirmed(&self, topic: &str, payload: Vec<u8>, attempt: u32) -> Result<()> {
        let rx = self.send(topic, payload, attempt).await?;
        self.await_confirmation(rx).await
    }

    fn on_outgoing_publish(&self, pkid: u16) {
        if pkid == 0 {
            return;
        }
        let mut confirmations = self.confirmations.lock();
        // A retransmission after reconnect reuses the packet id.
        if confirmations.in_flight.contains_key(&pkid) {
            return;
        }
        if let Some(waiter) = confirmations.awaiting_send.pop_front() {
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

    fn reset_confirmations(&self) {
        let mut confirmations = self.confirmations.lock();
        confirmations.awaiting_send.clear();
        confirmations.in_flight.clear();
    }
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
                // Sessions are clean, so earlier publishes are gone and subscriptions must be
                // restored.
                shared.reset_confirmations();
                for entry in shared.consumers.iter() {
                    if let Err(e) = shared
                        .client
                        .try_subscribe(share_filter(entry.key()), QoS::AtMostOnce)
                    {
                        warn!(queue_driver = "solace", error = %e, "resubscribe failed");
                    }
                }
                info!(queue_driver = "solace", "queue connection established");
            }
            Ok(Event::Incoming(Incoming::PubAck(ack))) => {
                shared.on_puback(ack.pkid, ack.reason);
            }
            Ok(Event::Incoming(Incoming::Publish(publish))) => dispatch_delivery(&shared, publish),
            Ok(Event::Outgoing(Outgoing::Publish(pkid))) => shared.on_outgoing_publish(pkid),
            Ok(_) => {}
            Err(e) => {
                shared.connected.store(false, Ordering::Release);
                // Waiting publishers fail now instead of timing out.
                shared.reset_confirmations();
                warn!(
                    queue_driver = "solace",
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
    debug!(queue_driver = "solace", "event loop ended");
}

fn share_filter(topic: &str) -> String {
    format!("$share/{SHARE_GROUP}/{topic}")
}

fn dispatch_delivery(shared: &Arc<Shared>, publish: Publish) {
    let topic = String::from_utf8_lossy(&publish.topic).into_owned();
    let Some(sender) = shared.consumers.get(&topic).map(|entry| entry.clone()) else {
        warn!(queue_driver = "solace", queue = %topic, "delivery for a queue without a consumer, job dropped");
        return;
    };
    // Shared subscriptions deliver at QoS 0, so a full worker inbox means the job is lost.
    if sender.try_send(publish).is_err() {
        warn!(queue_driver = "solace", queue = %topic, "worker inbox full or closed, job dropped");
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
        if let Err(e) = self
            .shared
            .client
            .subscribe(share_filter(&topic), QoS::AtMostOnce)
            .await
        {
            self.shared.consumers.remove(&topic);
            return Err(Error::Queue(format!(
                "Failed to subscribe to Solace queue: {e}"
            )));
        }

        let callback: ArcJobProcessorFn = Arc::from(callback);
        let shared = self.shared.clone();

        self.workers.spawn(async move {
            let permits = Arc::new(Semaphore::new(prefetch));
            let mut in_flight = tokio::task::JoinSet::new();
            loop {
                let publish = tokio::select! {
                    _ = shared.workers_stop.cancelled() => break,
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
            info!(queue_driver = "solace", "queue consumer stopped");
        });

        Ok(())
    }

    async fn disconnect(&self) -> Result<()> {
        // Drain the workers while the connection is still up, then close it.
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
        if self.shared.connected.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(Error::Queue(
                "Solace queue connection is not connected".to_string(),
            ))
        }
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
                warn!(
                    queue_driver = "solace",
                    attempt_count = attempt,
                    "queue processor failed"
                );
                if attempt >= max_attempts {
                    Outcome::DeadLetter
                } else {
                    Outcome::Retry(attempt.saturating_add(1))
                }
            }
        },
        Err(error) => {
            error!(queue_driver = "solace", error = %error, "failed to deserialize queue job");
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
            queue_driver = "solace",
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
