//! Shared commits wake observers on peers via the internal request bus. Only
//! channel names cross the bus. The object store remains the sole authority,
//! so duplicate, missing and out-of-order hints are safe.

use super::{HorizontalAdapter, RequestBody, RequestType, generate_request_id};
use crate::horizontal_transport::HorizontalTransport;
use sockudo_live_objects::LiveObjects;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tracing::warn;

const QUEUE_SIZE: usize = 1024;
const MAX_BATCH: usize = 16;
const MAX_NAME_BYTES: usize = 2048;
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(1);
type Hint = (String, String);

fn valid_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= MAX_NAME_BYTES
}

impl HorizontalAdapter {
    pub(crate) fn wire_live_objects<T: HorizontalTransport + 'static>(
        self: &Arc<Self>,
        objects: &Arc<LiveObjects>,
        transport: T,
    ) {
        if !objects.is_shared() {
            return;
        }
        let runtime = match tokio::runtime::Handle::try_current() {
            Ok(runtime) => runtime,
            Err(error) => {
                warn!(%error, "live object notifications require a runtime");
                return;
            }
        };
        // The listener must not keep the engine (and thus the sender) alive.
        if self.live_objects.set(Arc::downgrade(objects)).is_err() {
            warn!("live object notifications already wired");
            return;
        }
        let (sender, receiver) = mpsc::channel(QUEUE_SIZE);
        let dropped = AtomicU64::new(0);
        objects.set_notifier(Arc::new(move |app, channel| {
            if !valid_name(app) || !valid_name(channel) {
                return;
            }
            // Never block a committed write on a broker. Avoid even allocating
            // the hint if a slow transport has filled the queue.
            match sender.try_reserve() {
                Ok(permit) => {
                    permit.send((app.to_owned(), channel.to_owned()));
                    if dropped.load(Ordering::Relaxed) > 0
                        && let dropped_count = dropped.swap(0, Ordering::Relaxed)
                        && dropped_count > 0
                    {
                        warn!(dropped_count, "live object notification queue recovered");
                    }
                }
                Err(error) => {
                    if dropped.fetch_add(1, Ordering::Relaxed) == 0 {
                        warn!(%error, "live object notifications dropped until the queue recovers");
                    }
                }
            }
        }));
        runtime.spawn(publish_hints(Arc::downgrade(self), transport, receiver));
    }

    pub(super) fn receive_object_hints(&self, request: &RequestBody) {
        let Some(channels) = request.channels.as_deref() else {
            return;
        };
        if channels.len() > MAX_BATCH || !valid_name(&request.app_id) {
            return;
        }
        let Some(objects) = self.live_objects.get().and_then(Weak::upgrade) else {
            return;
        };
        for channel in channels {
            if valid_name(channel) {
                objects.notify(&request.app_id, channel);
            }
        }
    }
}

async fn publish_hints<T: HorizontalTransport>(
    adapter: Weak<HorizontalAdapter>,
    transport: T,
    mut receiver: mpsc::Receiver<Hint>,
) {
    let mut batch = Vec::with_capacity(MAX_BATCH);
    // Drain immediately available hints only. Quiet channels pay no batching
    // delay, and bursts on a hot channel need just one wakeup per batch.
    while receiver.recv_many(&mut batch, MAX_BATCH).await != 0 {
        let Some(peer) = adapter.upgrade() else {
            return;
        };
        batch.sort_unstable();
        batch.dedup();
        let mut hints = batch.drain(..).peekable();
        while let Some((app_id, first)) = hints.next() {
            let mut channels = vec![first];
            while let Some((_, channel)) = hints.next_if(|(app, _)| app == &app_id) {
                channels.push(channel);
            }
            let request = RequestBody {
                request_id: generate_request_id(),
                node_id: peer.node_id.clone(),
                app_id,
                request_type: RequestType::LiveObjectChanged,
                channels: Some(channels),
                channel: None,
                socket_id: None,
                user_id: None,
                user_info: None,
                timestamp: None,
                dead_node_id: None,
                target_node_id: None,
                reply_to: None,
                trace_context: Default::default(),
            };
            // API-only publishers have no listeners or peer inventory. Always
            // send, without creating any pending request/reply state.
            if let Some(metrics) = peer.metrics.get() {
                metrics.mark_horizontal_adapter_request_sent(&request.app_id);
            }
            match timeout(PUBLISH_TIMEOUT, transport.publish_request(&request)).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    // Broker errors can include credentials or raw payloads.
                    warn!("live object notification publish failed");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    break;
                }
                Err(error) => {
                    warn!(%error, "live object notification publish timed out");
                    break;
                }
            }
        }
    }
}
