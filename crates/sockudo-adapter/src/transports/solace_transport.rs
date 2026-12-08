//! Solace PubSub+ horizontal transport over MQTT 5.
//!
//! The connection type (`mqtt`, `mqtts`, `ws`, `wss`) only changes the transport under
//! MQTT; topics, QoS, and message handling are identical for all of them. Every node
//! subscribes to three topics (`<prefix>/broadcast`, `/requests`, `/responses`) and the
//! shared handlers drop messages that originate from the node itself.

use crate::horizontal_adapter::{BroadcastMessage, RequestBody, ResponseBody};
use crate::horizontal_transport::{
    BoxFuture, HorizontalTransport, ListenerState, TransportConfig, TransportHandlers,
};
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use rumqttc::Outgoing;
use rumqttc::PublishOptions;
use rumqttc::mqttbytes::QoS;
use rumqttc::mqttbytes::v5::Publish;
use rumqttc::mqttbytes::v5::{SubscribeFilter, SubscribeReasonCode};
use rumqttc::{AsyncClient, Event, EventLoop, Incoming};
use sockudo_core::error::{Error, Result};
use sockudo_core::metrics::MetricsInterface;
use sockudo_core::options::SolaceAdapterConfig;
use sockudo_core::solace_client::{build_mqtt_options, qos_from_config};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, trace, warn};

const DRIVER: &str = "solace";
/// Messages buffered between the MQTT event loop and each handler task. When a handler falls
/// this far behind, new messages are dropped and counted instead of stalling the event loop.
const INBOUND_BUFFER: usize = 1024;
const REQUEST_CHANNEL_CAPACITY: usize = 4096;
const RECONNECT_DELAY_MIN: Duration = Duration::from_secs(1);
const RECONNECT_DELAY_MAX: Duration = Duration::from_secs(30);
const RESUBSCRIBE_RETRY_DELAY: Duration = Duration::from_secs(1);
const DISCONNECT_FLUSH_TIMEOUT: Duration = Duration::from_millis(500);

impl TransportConfig for SolaceAdapterConfig {
    fn request_timeout_ms(&self) -> u64 {
        self.request_timeout_ms
    }

    fn prefix(&self) -> &str {
        &self.prefix
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Broadcast,
    Request,
    Response,
}

struct Topics {
    broadcast: String,
    request: String,
    response: String,
}

impl Topics {
    fn new(prefix: &str) -> Self {
        Self {
            broadcast: format!("{prefix}/broadcast"),
            request: format!("{prefix}/requests"),
            response: format!("{prefix}/responses"),
        }
    }

    fn all(&self) -> [&str; 3] {
        [&self.broadcast, &self.request, &self.response]
    }

    fn classify(&self, topic: &[u8]) -> Option<Kind> {
        if topic == self.broadcast.as_bytes() {
            Some(Kind::Broadcast)
        } else if topic == self.request.as_bytes() {
            Some(Kind::Request)
        } else if topic == self.response.as_bytes() {
            Some(Kind::Response)
        } else {
            None
        }
    }
}

struct Receivers {
    broadcast: mpsc::Receiver<Bytes>,
    request: mpsc::Receiver<Bytes>,
    response: mpsc::Receiver<Bytes>,
}

struct Senders {
    broadcast: mpsc::Sender<Bytes>,
    request: mpsc::Sender<Bytes>,
    response: mpsc::Sender<Bytes>,
}

struct Shared {
    client: AsyncClient,
    topics: Topics,
    qos: QoS,
    publish_timeout: Duration,
    connected: AtomicBool,
    listening: AtomicBool,
    /// Set once `Lost` has been reported, so `Restored` is only reported after a `Lost`.
    lost_reported: AtomicBool,
    /// True while the broker has accepted every subscription on the current session.
    subscribed: AtomicBool,
    subscribe_lock: tokio::sync::Mutex<()>,
    subscribe_waiter: Mutex<Option<oneshot::Sender<bool>>>,
    shutdown: CancellationToken,
    metrics: OnceLock<Arc<dyn MetricsInterface + Send + Sync>>,
    on_listener_state: OnceLock<Arc<dyn Fn(ListenerState) + Send + Sync>>,
    receivers: Mutex<Option<Receivers>>,
}

pub struct SolaceTransport {
    shared: Arc<Shared>,
    config: SolaceAdapterConfig,
    /// Only the original transport cancels shutdown on drop; clones share the connection.
    owns_shutdown: bool,
}

#[async_trait]
impl HorizontalTransport for SolaceTransport {
    type Config = SolaceAdapterConfig;

    async fn new(config: Self::Config) -> Result<Self> {
        let client_id = format!("sockudo-adapter-{}", uuid::Uuid::new_v4().simple());
        let options = build_mqtt_options(&config, &client_id)?;
        let (client, mut eventloop) = AsyncClient::builder(options)
            .capacity(REQUEST_CHANNEL_CAPACITY)
            .build();

        // Fail fast when the broker is unreachable or rejects the credentials.
        let connect_timeout = Duration::from_millis(config.connection_timeout_ms.max(1));
        let connected = tokio::time::timeout(connect_timeout, async {
            loop {
                match eventloop.poll().await {
                    Ok(Event::Incoming(Incoming::ConnAck(_))) => return Ok(()),
                    Ok(_) => {}
                    Err(e) => return Err(e),
                }
            }
        })
        .await;
        match connected {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                return Err(Error::Internal(format!("Failed to connect to Solace: {e}")));
            }
            Err(_) => {
                return Err(Error::Internal(
                    "Timed out connecting to Solace".to_string(),
                ));
            }
        }

        let (broadcast_tx, broadcast_rx) = mpsc::channel(INBOUND_BUFFER);
        let (request_tx, request_rx) = mpsc::channel(INBOUND_BUFFER);
        let (response_tx, response_rx) = mpsc::channel(INBOUND_BUFFER);

        let shared = Arc::new(Shared {
            client,
            topics: Topics::new(&config.prefix),
            qos: qos_from_config(&config),
            publish_timeout: Duration::from_millis(config.request_timeout_ms.max(1)),
            connected: AtomicBool::new(true),
            listening: AtomicBool::new(false),
            lost_reported: AtomicBool::new(false),
            subscribed: AtomicBool::new(false),
            subscribe_lock: tokio::sync::Mutex::new(()),
            subscribe_waiter: Mutex::new(None),
            shutdown: CancellationToken::new(),
            metrics: OnceLock::new(),
            on_listener_state: OnceLock::new(),
            receivers: Mutex::new(Some(Receivers {
                broadcast: broadcast_rx,
                request: request_rx,
                response: response_rx,
            })),
        });

        tokio::spawn(run_event_loop(
            shared.clone(),
            eventloop,
            Senders {
                broadcast: broadcast_tx,
                request: request_tx,
                response: response_tx,
            },
        ));

        info!(
            adapter = DRIVER,
            connection_type = config.connection_type.as_str(),
            qos = config.qos,
            "transport initialized"
        );

        Ok(Self {
            shared,
            config,
            owns_shutdown: true,
        })
    }

    async fn publish_broadcast(&self, message: &BroadcastMessage) -> Result<()> {
        self.publish(&self.shared.topics.broadcast, message).await
    }

    async fn publish_request(&self, request: &RequestBody) -> Result<()> {
        self.publish(&self.shared.topics.request, request).await
    }

    async fn publish_response(&self, response: &ResponseBody) -> Result<()> {
        self.publish(&self.shared.topics.response, response).await
    }

    async fn start_listeners(&self, handlers: TransportHandlers) -> Result<()> {
        let receivers = self.shared.receivers.lock().take().ok_or_else(|| {
            Error::Internal("Solace transport listeners already started".to_string())
        })?;

        let _ = self
            .shared
            .on_listener_state
            .set(handlers.on_listener_state.clone());

        // Consumers start first so nothing the subscriptions deliver has nowhere to go.
        spawn_broadcast_like(
            self.shared.clone(),
            receivers.broadcast,
            handlers.on_broadcast.clone(),
            "broadcast",
        );
        spawn_broadcast_like(
            self.shared.clone(),
            receivers.response,
            handlers.on_response.clone(),
            "response",
        );
        spawn_request_handler(
            self.shared.clone(),
            receivers.request,
            handlers.on_request.clone(),
        );

        tokio::time::timeout(self.shared.publish_timeout, subscribe_all(&self.shared))
            .await
            .map_err(|_| Error::Internal("Timed out subscribing on Solace".to_string()))??;
        self.shared.subscribed.store(true, Ordering::Release);
        self.shared.listening.store(true, Ordering::Release);
        Ok(())
    }

    async fn get_node_count(&self) -> Result<usize> {
        Ok(self.config.nodes_number.unwrap_or(1) as usize)
    }

    async fn check_health(&self) -> Result<()> {
        if !self.shared.connected.load(Ordering::Acquire) {
            return Err(Error::Internal(
                "Solace connection is not currently connected".to_string(),
            ));
        }
        if self.shared.listening.load(Ordering::Acquire)
            && !self.shared.subscribed.load(Ordering::Acquire)
        {
            return Err(Error::Internal(
                "Solace subscriptions are not active".to_string(),
            ));
        }
        Ok(())
    }

    fn set_metrics(&self, metrics: Arc<dyn MetricsInterface + Send + Sync>) {
        let _ = self.shared.metrics.set(metrics);
    }
}

impl SolaceTransport {
    async fn publish<T: serde::Serialize>(&self, topic: &str, message: &T) -> Result<()> {
        let payload = sonic_rs::to_vec(message)
            .map_err(|e| Error::Other(format!("Failed to serialize Solace message: {e}")))?;
        publish_payload(&self.shared, topic, payload).await
    }
}

async fn publish_payload(shared: &Shared, topic: &str, payload: Vec<u8>) -> Result<()> {
    // While disconnected the client buffers requests without bound of time, so fail fast.
    if !shared.connected.load(Ordering::Acquire) {
        return Err(Error::Internal(
            "Solace connection is not currently connected".to_string(),
        ));
    }
    match tokio::time::timeout(
        shared.publish_timeout,
        shared.client.publish(
            topic,
            Bytes::from(payload),
            PublishOptions::new(shared.qos).retain(false),
        ),
    )
    .await
    {
        Ok(result) => {
            result.map_err(|e| Error::Internal(format!("Failed to publish to Solace: {e}")))
        }
        Err(_) => Err(Error::Internal(
            "Timed out publishing to Solace".to_string(),
        )),
    }
}

/// Subscribe to all topics in one packet and wait for the broker to accept every filter.
async fn subscribe_all(shared: &Shared) -> Result<()> {
    let _guard = shared.subscribe_lock.lock().await;
    let (tx, rx) = oneshot::channel();
    *shared.subscribe_waiter.lock() = Some(tx);
    let filters: Vec<SubscribeFilter> = shared
        .topics
        .all()
        .into_iter()
        .map(|topic| SubscribeFilter::new(topic, shared.qos))
        .collect();
    if let Err(e) = shared.client.subscribe_many(filters).await {
        *shared.subscribe_waiter.lock() = None;
        return Err(Error::Internal(format!(
            "Failed to subscribe on Solace: {e}"
        )));
    }
    match rx.await {
        Ok(true) => Ok(()),
        Ok(false) => Err(Error::Internal(
            "Solace rejected a subscription; check the client ACL for the topic prefix".to_string(),
        )),
        Err(_) => Err(Error::Internal(
            "Solace session was reset before the subscription was confirmed".to_string(),
        )),
    }
}

/// Re-establish the subscriptions on a fresh session, retrying until they are queued, then
/// report `Restored` if a `Lost` was reported earlier.
async fn resubscribe(shared: Arc<Shared>) {
    loop {
        let attempt = tokio::select! {
            _ = shared.shutdown.cancelled() => return,
            attempt = tokio::time::timeout(shared.publish_timeout, subscribe_all(&shared)) => attempt,
        };
        match attempt {
            Ok(Ok(())) => {
                shared.subscribed.store(true, Ordering::Release);
                break;
            }
            Ok(Err(e)) => warn!(adapter = DRIVER, error = %e, "resubscribe failed, retrying"),
            Err(_) => warn!(adapter = DRIVER, "resubscribe timed out, retrying"),
        }
        tokio::select! {
            _ = shared.shutdown.cancelled() => return,
            _ = tokio::time::sleep(RESUBSCRIBE_RETRY_DELAY) => {}
        }
        if !shared.connected.load(Ordering::Acquire) {
            // A new ConnAck starts its own resubscribe task.
            return;
        }
    }
    if shared.lost_reported.swap(false, Ordering::AcqRel)
        && let Some(notify) = shared.on_listener_state.get()
    {
        notify(ListenerState::Restored);
    }
}

async fn run_event_loop(shared: Arc<Shared>, mut eventloop: EventLoop, senders: Senders) {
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
                shared.subscribed.store(false, Ordering::Release);
                if shared.listening.load(Ordering::Acquire) {
                    // Sessions start clean, so subscriptions are gone after a reconnect.
                    tokio::spawn(resubscribe(shared.clone()));
                }
                info!(adapter = DRIVER, "transport connection established");
            }
            Ok(Event::Incoming(Incoming::SubAck(ack))) => {
                let accepted = ack
                    .return_codes
                    .iter()
                    .all(|code| matches!(code, SubscribeReasonCode::Success(_)));
                if !accepted {
                    warn!(adapter = DRIVER, "broker rejected a subscription");
                }
                if let Some(waiter) = shared.subscribe_waiter.lock().take() {
                    let _ = waiter.send(accepted);
                }
            }
            Ok(Event::Incoming(Incoming::Publish(publish))) => {
                route_publish(&shared, &senders, publish);
            }
            Ok(_) => {}
            Err(e) => {
                shared.subscribed.store(false, Ordering::Release);
                if shared.connected.swap(false, Ordering::AcqRel)
                    && shared.listening.load(Ordering::Acquire)
                    && !shared.lost_reported.swap(true, Ordering::AcqRel)
                    && let Some(notify) = shared.on_listener_state.get()
                {
                    notify(ListenerState::Lost);
                }
                warn!(
                    adapter = DRIVER,
                    error = %e,
                    retry_delay_ms = reconnect_delay.as_millis() as u64,
                    "transport connection error, retrying"
                );
                tokio::select! {
                    _ = shared.shutdown.cancelled() => break,
                    _ = tokio::time::sleep(reconnect_delay) => {}
                }
                reconnect_delay = (reconnect_delay * 2).min(RECONNECT_DELAY_MAX);
            }
        }
    }

    // Give the DISCONNECT packet a chance to reach the broker.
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
    debug!(adapter = DRIVER, "event loop ended");
}

fn route_publish(shared: &Shared, senders: &Senders, publish: Publish) {
    let Some(kind) = shared.topics.classify(&publish.topic) else {
        trace!(adapter = DRIVER, "message on unexpected topic ignored");
        return;
    };
    let sender = match kind {
        Kind::Broadcast => &senders.broadcast,
        Kind::Request => &senders.request,
        Kind::Response => &senders.response,
    };
    if sender.try_send(publish.payload).is_err() {
        if let Some(metrics) = shared.metrics.get() {
            metrics.mark_horizontal_transport_message_dropped(DRIVER);
        }
        warn!(
            adapter = DRIVER,
            kind = kind_name(kind),
            buffer_count = INBOUND_BUFFER,
            "inbound buffer full or closed, message dropped"
        );
    }
}

fn kind_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Broadcast => "broadcast",
        Kind::Request => "request",
        Kind::Response => "response",
    }
}

fn spawn_broadcast_like<T>(
    shared: Arc<Shared>,
    mut rx: mpsc::Receiver<Bytes>,
    handler: Arc<dyn Fn(T) -> BoxFuture<'static, ()> + Send + Sync>,
    kind: &'static str,
) where
    T: serde::de::DeserializeOwned + Send + 'static,
{
    tokio::spawn(async move {
        loop {
            let payload = tokio::select! {
                _ = shared.shutdown.cancelled() => break,
                payload = rx.recv() => payload,
            };
            let Some(payload) = payload else { break };
            match sonic_rs::from_slice::<T>(&payload) {
                Ok(message) => handler(message).await,
                Err(e) => {
                    if let Some(metrics) = shared.metrics.get() {
                        metrics.mark_horizontal_transport_message_dropped(DRIVER);
                    }
                    warn!(adapter = DRIVER, kind = kind, error = %e, "payload parse failed");
                }
            }
        }
        debug!(adapter = DRIVER, kind = kind, "consumer loop ended");
    });
}

fn spawn_request_handler(
    shared: Arc<Shared>,
    mut rx: mpsc::Receiver<Bytes>,
    handler: Arc<dyn Fn(RequestBody) -> BoxFuture<'static, Result<ResponseBody>> + Send + Sync>,
) {
    tokio::spawn(async move {
        loop {
            let payload = tokio::select! {
                _ = shared.shutdown.cancelled() => break,
                payload = rx.recv() => payload,
            };
            let Some(payload) = payload else { break };
            let request = match sonic_rs::from_slice::<RequestBody>(&payload) {
                Ok(request) => request,
                Err(e) => {
                    if let Some(metrics) = shared.metrics.get() {
                        metrics.mark_horizontal_transport_message_dropped(DRIVER);
                    }
                    warn!(adapter = DRIVER, error = %e, "request payload parse failed");
                    continue;
                }
            };
            match handler(request).await {
                Ok(response) => match sonic_rs::to_vec(&response) {
                    Ok(bytes) => {
                        if let Err(e) =
                            publish_payload(&shared, &shared.topics.response, bytes).await
                        {
                            warn!(adapter = DRIVER, error = %e, "response publish failed");
                        }
                    }
                    Err(e) => {
                        warn!(adapter = DRIVER, error = %e, "response serialization failed");
                    }
                },
                Err(
                    Error::OwnRequestIgnored
                    | Error::RequestNotForThisNode
                    | Error::NoResponseNeeded,
                ) => {}
                Err(e) => {
                    warn!(adapter = DRIVER, error = %e, "request handler failed");
                }
            }
        }
        debug!(adapter = DRIVER, "request consumer loop ended");
    });
}

impl Clone for SolaceTransport {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
            config: self.config.clone(),
            owns_shutdown: false,
        }
    }
}

impl Drop for SolaceTransport {
    fn drop(&mut self) {
        if self.owns_shutdown {
            self.shared.shutdown.cancel();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topics_are_derived_from_prefix() {
        let topics = Topics::new("sockudo/adapter");
        assert_eq!(topics.broadcast, "sockudo/adapter/broadcast");
        assert!(matches!(
            topics.classify(b"sockudo/adapter/requests"),
            Some(Kind::Request)
        ));
        assert!(topics.classify(b"other").is_none());
    }
}
