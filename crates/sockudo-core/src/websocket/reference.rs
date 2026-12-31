use super::PER_SOCKET_MAP_SHARDS;
use super::buffer::{
    BufferedRewindMessage, ByteCounter, MessageSenderHandle, RewindGate, RewindGateAdmission,
    RewindGateDrain, SizedMessage, SizedMessageSenderHandle, WebSocketBufferConfig,
};
use super::capabilities::ConnectionCapabilities;
use super::connection::WebSocket;
use super::socket_id::SocketId;
use crate::capability_token::TokenAuthContext;
use crate::error::{Error, Result};
use crate::metrics::WsShutdownCloseOutcome;
use bytes::Bytes;
use crossfire::TrySendError;
use dashmap::DashMap;
use sockudo_filter::{FilterNode, MessagePredicate};
use sockudo_protocol::messages::PusherMessage;
use sockudo_protocol::{ProtocolVersion, WireFormat};
use sonic_rs::Value;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

#[derive(Clone)]
pub struct WebSocketRef {
    pub broadcast_tx: SizedMessageSenderHandle,
    pub(super) message_sender: MessageSenderHandle,
    pub channel_state: Arc<DashMap<Arc<str>, PerChannelState>>,
    continuity_gates: Arc<DashMap<Arc<str>, Arc<Mutex<RewindGate>>>>,
    pub socket_id: SocketId,
    pub buffer_config: WebSocketBufferConfig,
    pub byte_counter: Option<Arc<ByteCounter>>,
    pub shutdown_token: CancellationToken,
    termination: Arc<super::SocketTermination>,
    // Set at the start of close(), before the close frame is queued, so no data
    // frame can slip in behind it. The shutdown_token is only cancelled after the
    // close frame is queued (cancelling earlier would make the writer task drop it).
    close_state: Arc<CloseState>,
    pub inner: Arc<Mutex<WebSocket>>,
    pub protocol_version: ProtocolVersion,
    pub wire_format: WireFormat,
    /// V2 only. Connection-level echo setting. Default: true.
    pub echo_messages: bool,
    /// V2 only. Live append frame mode for this socket.
    pub append_mode: sockudo_protocol::AppendMode,
}

#[derive(Default)]
struct CloseState {
    closing: AtomicBool,
    shutdown_close_reported: Mutex<bool>,
}

/// A drain snapshot entry that does not keep the socket or its queues alive.
pub struct ShutdownCloseTarget {
    pub socket_id: SocketId,
    close_state: Arc<CloseState>,
}

impl ShutdownCloseTarget {
    /// One budget for waiting for the connection lock and writing the Close.
    pub const TIMEOUT: Duration = Duration::from_secs(5);

    /// Return one drain outcome per socket. If an owner is cancelled before
    /// producing an outcome, a waiting caller takes over.
    pub async fn close(
        &self,
        socket: Option<&WebSocketRef>,
        budget: Duration,
    ) -> Option<WsShutdownCloseOutcome> {
        let socket = socket.filter(|socket| Arc::ptr_eq(&self.close_state, &socket.close_state));
        // Hold ownership until there is an outcome to report. Dropping the
        // future releases the lock without marking the attempt complete.
        let mut reported = self.close_state.shutdown_close_reported.lock().await;
        if *reported {
            return None;
        }
        let outcome = match socket {
            Some(socket) => socket.close_for_shutdown(budget).await,
            None => WsShutdownCloseOutcome::AlreadyGone,
        };
        *reported = true;
        Some(outcome)
    }
}

#[derive(Default)]
pub struct PerChannelState {
    pub filter: Option<Arc<FilterNode>>,
    /// V2 compile-once delivery predicate. All components are evaluated atomically.
    pub predicate: Option<Arc<MessagePredicate>>,
    /// V2 event name filter. None = receive all events.
    pub event_name_filter: Option<Vec<String>>,
    /// V2 raw annotation delivery mode.
    pub annotation_subscribe: bool,
    /// V2 history head captured at subscription acknowledgement time.
    pub attach_serial: Option<u64>,
}

impl WebSocketRef {
    pub fn new(websocket: WebSocket) -> Self {
        let broadcast_tx = websocket.broadcast_tx.clone();
        let message_sender = websocket.message_sender.sender_handle();
        let socket_id = *websocket.get_socket_id();
        let buffer_config = websocket.buffer_config;
        let byte_counter = websocket.byte_counter.clone();
        let shutdown_token = websocket.shutdown_token.clone();
        let termination = Arc::clone(websocket.message_sender.termination());
        let protocol_version = websocket.state.protocol_version;
        let wire_format = websocket.state.wire_format;
        let echo_messages = websocket.state.echo_messages;
        let append_mode = websocket.state.append_mode;

        let channel_state = Arc::new(DashMap::with_capacity_and_shard_amount(
            websocket.state.subscribed_channels.len(),
            PER_SOCKET_MAP_SHARDS,
        ));
        for (channel, filter) in &websocket.state.subscribed_channels {
            channel_state.insert(
                Arc::<str>::from(channel.as_str()),
                PerChannelState {
                    filter: filter.clone().map(Arc::new),
                    ..PerChannelState::default()
                },
            );
        }

        Self {
            broadcast_tx,
            message_sender,
            channel_state,
            continuity_gates: Arc::new(DashMap::with_shard_amount(PER_SOCKET_MAP_SHARDS)),
            socket_id,
            buffer_config,
            byte_counter,
            shutdown_token,
            termination,
            close_state: Arc::new(CloseState::default()),
            protocol_version,
            wire_format,
            echo_messages,
            append_mode,
            inner: Arc::new(Mutex::new(websocket)),
        }
    }

    #[inline]
    pub fn send_broadcast(&self, bytes: Bytes) -> Result<()> {
        self.send_broadcast_frame(bytes, WireFormat::Json)
    }

    #[inline]
    pub fn send_broadcast_frame(&self, bytes: Bytes, wire_format: WireFormat) -> Result<()> {
        if self.close_state.closing.load(Ordering::Acquire) || self.shutdown_token.is_cancelled() {
            return Err(Error::ConnectionClosed("Connection shutting down".into()));
        }

        let msg_size = bytes.len();

        let byte_reservation = self
            .byte_counter
            .as_ref()
            .zip(self.buffer_config.limit.byte_limit());
        if let Some((counter, byte_limit)) = byte_reservation
            && !counter.try_reserve(msg_size, byte_limit)
        {
            return self.handle_buffer_full("byte limit", byte_limit, Some(msg_size));
        }

        let sized_msg = SizedMessage::with_wire_format(bytes, wire_format);

        match self.broadcast_tx.try_send(sized_msg) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => {
                if let Some((counter, _)) = byte_reservation {
                    counter.sub(msg_size);
                }
                let limit = self.buffer_config.limit.message_limit().unwrap_or(0);
                self.handle_buffer_full("message limit", limit, None)
            }
            Err(TrySendError::Disconnected(_)) => {
                if let Some((counter, _)) = byte_reservation {
                    counter.sub(msg_size);
                }
                Err(Error::ConnectionClosed(
                    "Broadcast channel closed".to_string(),
                ))
            }
        }
    }

    #[inline]
    fn handle_buffer_full(
        &self,
        limit_type: &str,
        limit_value: usize,
        msg_size: Option<usize>,
    ) -> Result<()> {
        if self.buffer_config.disconnect_on_full {
            let size_info = msg_size
                .map(|s| format!(", message size: {} bytes", s))
                .unwrap_or_default();
            Err(Error::BufferFull(format!(
                "Client buffer full ({}: {}{}), disconnecting slow consumer",
                limit_type, limit_value, size_info
            )))
        } else {
            warn!(
                socket_id = %self.socket_id,
                limit_type = limit_type,
                limit_value = limit_value,
                "Dropping message for slow consumer (buffer full)"
            );
            Ok(())
        }
    }

    pub fn buffer_stats(&self) -> BufferStats {
        BufferStats {
            pending_bytes: self.byte_counter.as_ref().map(|c| c.get()),
            byte_limit: self.buffer_config.limit.byte_limit(),
            message_limit: self.buffer_config.limit.message_limit(),
        }
    }

    pub fn send_message(&self, message: &PusherMessage) -> Result<()> {
        if self.close_state.closing.load(Ordering::Acquire) || self.shutdown_token.is_cancelled() {
            return Err(Error::ConnectionClosed("Connection shutting down".into()));
        }

        let payload = sockudo_protocol::wire::serialize_message(message, self.wire_format)
            .map_err(|e| Error::InvalidMessageFormat(format!("Serialization failed: {e}")))?;

        if self.wire_format.is_binary() {
            self.message_sender
                .try_send(sockudo_ws::Message::Binary(Bytes::from(payload)))
                .map_err(|e| match e {
                    TrySendError::Full(_) => Error::BufferFull("Message buffer full".into()),
                    TrySendError::Disconnected(_) => {
                        Error::ConnectionClosed("Channel closed".into())
                    }
                })
        } else {
            let text = String::from_utf8(payload).map_err(|e| {
                Error::InvalidMessageFormat(format!("JSON payload is not UTF-8: {e}"))
            })?;

            self.message_sender
                .try_send(sockudo_ws::Message::text(text))
                .map_err(|e| match e {
                    TrySendError::Full(_) => Error::BufferFull("Message buffer full".into()),
                    TrySendError::Disconnected(_) => {
                        Error::ConnectionClosed("Channel closed".into())
                    }
                })
        }
    }

    /// Mark this socket as closing before queueing a Close frame so no data
    /// frame can be enqueued behind it. The caller must still cancel the token
    /// after the close attempt.
    #[inline]
    pub fn mark_closing(&self) {
        self.close_state.closing.store(true, Ordering::Release);
    }

    pub async fn close(&self, code: u16, reason: String) -> Result<()> {
        self.close_with_cause(code, reason, super::DisconnectCause::Unknown)
            .await
    }

    pub(crate) async fn close_with_cause(
        &self,
        code: u16,
        reason: String,
        cause: super::DisconnectCause,
    ) -> Result<()> {
        // Reject new sends before queueing the close frame so no data frame can be
        // enqueued behind it. Token cancellation must stay AFTER ws.close(): the
        // writer task breaks on cancellation and would drop the queued close frame.
        let result = {
            let mut ws = self.inner.lock().await;
            self.mark_closing();
            ws.close_with_outcome(code, reason, cause).await
        };
        if !result
            .as_ref()
            .is_err_and(|error| self.termination.preserve_reader_after_close_error(error))
        {
            self.shutdown_token.cancel();
        }
        result.map(|_| ())
    }

    pub fn shutdown_close_target(&self) -> ShutdownCloseTarget {
        ShutdownCloseTarget {
            socket_id: self.socket_id,
            close_state: Arc::clone(&self.close_state),
        }
    }

    async fn close_for_shutdown(&self, budget: Duration) -> WsShutdownCloseOutcome {
        use super::DisconnectCause;
        use WsShutdownCloseOutcome as Outcome;

        let socket_id = self.socket_id;
        if self.termination.writer_unavailable() {
            return Outcome::AlreadyGone;
        }
        self.mark_closing();
        let shutdown = self.shutdown_token.drop_guard_ref();
        let deadline = tokio::time::Instant::now() + budget;
        let mut socket = match tokio::time::timeout_at(deadline, self.inner.lock()).await {
            Ok(socket) => socket,
            Err(error) => {
                if self
                    .termination
                    .begin_local_close(DisconnectCause::ServerShutdown)
                    .is_err()
                {
                    shutdown.disarm();
                    return Outcome::AlreadyGone;
                }
                warn!(
                    %socket_id,
                    timeout_ms = budget.as_millis() as u64,
                    error = %error,
                    "websocket close lock timed out during shutdown"
                );
                return Outcome::LockTimeout;
            }
        };
        if self.termination.writer_unavailable() {
            shutdown.disarm();
            return Outcome::AlreadyGone;
        }

        match tokio::time::timeout_at(
            deadline,
            socket.close_with_outcome(
                4200,
                "Server shutting down".to_string(),
                DisconnectCause::ServerShutdown,
            ),
        )
        .await
        {
            Ok(result) => {
                if result.as_ref().is_err_and(|error| {
                    matches!(error, Error::ConnectionClosed(_))
                        || self.termination.preserve_reader_after_close_error(error)
                }) {
                    shutdown.disarm();
                }
                Self::shutdown_close_outcome(socket_id, result)
            }
            Err(error) => {
                warn!(
                    %socket_id,
                    timeout_ms = budget.as_millis() as u64,
                    error = %error,
                    "websocket close timed out during shutdown"
                );
                Outcome::FlushTimeout
            }
        }
    }

    fn shutdown_close_outcome(
        socket_id: SocketId,
        result: Result<super::CloseOutcome>,
    ) -> WsShutdownCloseOutcome {
        use super::{CloseOutcome, DisconnectCause};
        use WsShutdownCloseOutcome as Outcome;

        match result {
            Ok(CloseOutcome::Flushed) => Outcome::Flushed,
            Ok(CloseOutcome::AlreadyClosing) => Outcome::AlreadyClosing,
            Err(Error::ConnectionClosed(error)) => {
                debug!(%socket_id, error = %error, "websocket already gone before shutdown close");
                Outcome::AlreadyGone
            }
            Err(Error::BufferFull(error)) => {
                warn!(%socket_id, error = %error, "websocket shutdown close queue full");
                Outcome::QueueFull
            }
            Err(Error::WebSocket(error))
                if DisconnectCause::from_websocket_error(&error).is_confirmed_peer_loss() =>
            {
                debug!(%socket_id, reason = error.metric_name(), "websocket already gone before shutdown close");
                Outcome::AlreadyGone
            }
            Err(Error::WebSocket(error))
                if DisconnectCause::from_websocket_error(&error).is_native_timeout() =>
            {
                // The native driver ended the transport before this Close could
                // start, so no frame was written. Report the socket as already
                // gone instead of as a failed shutdown write.
                debug!(%socket_id, reason = error.metric_name(), "websocket already gone before shutdown close");
                Outcome::AlreadyGone
            }
            Err(Error::WebSocket(sockudo_ws::Error::Io(error))) => {
                warn!(
                    %socket_id,
                    io_kind = ?error.kind(),
                    os_error = error.raw_os_error(),
                    "websocket shutdown close write failed"
                );
                Outcome::WriteFailed
            }
            Err(Error::WebSocket(error)) => {
                warn!(%socket_id, reason = error.metric_name(), "websocket shutdown close write failed");
                Outcome::WriteFailed
            }
            Err(error) => {
                warn!(%socket_id, error = %error, "websocket shutdown close write failed");
                Outcome::WriteFailed
            }
        }
    }

    /// Signal both reader and writer tasks to shut down.
    pub fn shutdown(&self) {
        self.shutdown_token.cancel();
    }

    pub fn termination_handle(&self) -> Arc<super::SocketTermination> {
        Arc::clone(&self.termination)
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.shutdown_token.clone()
    }

    pub fn get_socket_id_sync(&self) -> &SocketId {
        &self.socket_id
    }

    pub async fn get_socket_id(&self) -> SocketId {
        self.socket_id
    }

    pub async fn is_subscribed_to(&self, channel: &str) -> bool {
        let ws = self.inner.lock().await;
        ws.is_subscribed_to(channel)
    }

    pub async fn get_user_id(&self) -> Option<String> {
        let ws = self.inner.lock().await;
        ws.state.user_id.clone()
    }

    /// Returns the user ID authenticated via `signin` or V2 capability token auth,
    /// excluding presence-derived `user_id` fallbacks.
    pub async fn get_authenticated_user_id(&self) -> Option<String> {
        let ws = self.inner.lock().await;
        ws.state.authenticated_user_id().map(str::to_string)
    }

    pub async fn get_connection_capabilities(&self) -> Option<ConnectionCapabilities> {
        let ws = self.inner.lock().await;
        ws.state.connection_capabilities.clone()
    }

    pub async fn get_token_auth_context(&self) -> Option<TokenAuthContext> {
        let ws = self.inner.lock().await;
        ws.state.token_auth_context.clone()
    }

    pub async fn set_token_auth_context(&self, context: TokenAuthContext) {
        let mut ws = self.inner.lock().await;
        ws.set_token_auth_context(context);
    }

    pub async fn get_connection_meta(&self) -> Option<Value> {
        let ws = self.inner.lock().await;
        ws.state.connection_meta.clone()
    }

    pub async fn update_activity(&self) {
        let mut ws = self.inner.lock().await;
        ws.update_activity();
    }

    pub async fn subscribe_to_channel(&self, channel: String) {
        let mut ws = self.inner.lock().await;
        ws.subscribe_to_channel(channel.clone());
        self.upsert_channel_state(Arc::<str>::from(channel), None, None, None, false);
    }

    pub async fn subscribe_to_channel_with_filter(
        &self,
        channel: String,
        mut filter: Option<FilterNode>,
    ) {
        if let Some(ref mut f) = filter {
            f.optimize();
        }

        let mut ws = self.inner.lock().await;
        ws.subscribe_to_channel_with_filter(channel.clone(), filter.clone());
        self.upsert_channel_state(
            Arc::<str>::from(channel),
            filter.map(Arc::new),
            None,
            None,
            false,
        );
    }

    /// Subscribe with both tag filter and event name filter (V2).
    pub async fn subscribe_to_channel_with_filters(
        &self,
        channel: String,
        mut tag_filter: Option<FilterNode>,
        event_name_filter: Option<Vec<String>>,
        predicate: Option<Arc<MessagePredicate>>,
        annotation_subscribe: bool,
    ) {
        if let Some(ref mut f) = tag_filter {
            f.optimize();
        }

        let mut ws = self.inner.lock().await;
        ws.subscribe_to_channel_with_filter(channel.clone(), tag_filter.clone());
        self.upsert_channel_state(
            Arc::<str>::from(channel),
            tag_filter.map(Arc::new),
            event_name_filter,
            predicate,
            annotation_subscribe,
        );
    }

    pub async fn unsubscribe_from_channel(&self, channel: &str) -> bool {
        let mut ws = self.inner.lock().await;
        let result = ws.unsubscribe_from_channel(channel);
        self.channel_state.remove(channel);
        self.continuity_gates.remove(channel);
        result
    }

    pub async fn get_channel_filter(&self, channel: &str) -> Option<Arc<FilterNode>> {
        self.channel_state
            .get(channel)
            .and_then(|entry| entry.value().filter.clone())
    }

    pub fn get_channel_filter_sync(&self, channel: &str) -> Option<Arc<FilterNode>> {
        self.channel_state
            .get(channel)
            .and_then(|entry| entry.value().filter.clone())
    }

    /// Get the event name filter for a channel. Returns None if no filter (all events).
    pub fn get_event_name_filter_sync(&self, channel: &str) -> Option<Vec<String>> {
        self.channel_state
            .get(channel)
            .and_then(|entry| entry.value().event_name_filter.clone())
    }

    pub fn allows_annotation_events_sync(&self, channel: &str) -> bool {
        self.channel_state
            .get(channel)
            .is_some_and(|entry| entry.value().annotation_subscribe)
    }

    pub fn set_attach_serial(&self, channel: String, serial: u64) {
        self.channel_state
            .entry(Arc::<str>::from(channel))
            .or_default()
            .attach_serial = Some(serial);
    }

    pub fn attach_serial(&self, channel: &str) -> Option<u64> {
        self.channel_state
            .get(channel)
            .and_then(|entry| entry.value().attach_serial)
    }

    pub fn start_rewind_gate(&self, channel: String) {
        self.continuity_gates
            .entry(Arc::<str>::from(channel))
            .or_insert_with(|| Arc::new(Mutex::new(RewindGate::new(self.buffer_config))));
    }

    pub fn has_rewind_gate(&self, channel: &str) -> bool {
        self.continuity_gates.contains_key(channel)
    }

    pub async fn buffer_rewind_message(
        &self,
        channel: &str,
        message: Arc<PusherMessage>,
        message_size: usize,
    ) -> Result<bool> {
        let Some(gate) = self
            .continuity_gates
            .get(channel)
            .map(|entry| Arc::clone(entry.value()))
        else {
            return Ok(false);
        };

        let mut gate = gate.lock().await;
        let buffered = BufferedRewindMessage {
            serial: message.serial,
            message_id: message.message_id.clone(),
            message,
        };
        match gate.try_buffer(buffered, message_size) {
            RewindGateAdmission::Buffered => Ok(true),
            RewindGateAdmission::Closed => Ok(false),
            RewindGateAdmission::Overflowed(overflow) => {
                warn!(
                    socket_id = %self.socket_id,
                    channel,
                    limit_kind = overflow.limit_kind.as_str(),
                    limit = overflow.limit,
                    buffered_messages = overflow.buffered_messages,
                    buffered_bytes = overflow.buffered_bytes,
                    incoming_message_bytes = overflow.incoming_message_bytes,
                    "Rewind gate overflow; shutting down connection to preserve continuity"
                );
                let error = Error::BufferFull(format!(
                    "attach gate exceeded bounded {} capacity (limit: {}, buffered messages: {}, buffered bytes: {}, incoming bytes: {})",
                    overflow.limit_kind.as_str(),
                    overflow.limit,
                    overflow.buffered_messages,
                    overflow.buffered_bytes,
                    overflow.incoming_message_bytes
                ));
                drop(gate);
                self.shutdown();
                Err(error)
            }
        }
    }

    pub async fn finish_rewind_gate(&self, channel: &str) -> Result<Vec<BufferedRewindMessage>> {
        let Some((_, gate)) = self.continuity_gates.remove(channel) else {
            return Ok(Vec::new());
        };
        let mut gate = gate.lock().await;
        match gate.finish() {
            RewindGateDrain::Buffered(buffered) => Ok(buffered),
            RewindGateDrain::Overflowed(overflow) => Err(Error::BufferFull(format!(
                "attach gate overflowed before continuity could be established ({} limit: {}, buffered messages: {}, buffered bytes: {}, incoming bytes: {})",
                overflow.limit_kind.as_str(),
                overflow.limit,
                overflow.buffered_messages,
                overflow.buffered_bytes,
                overflow.incoming_message_bytes
            ))),
        }
    }

    /// Drain one bounded continuity-gate batch without allowing newer live
    /// messages to overtake it. `None` means the gate was atomically closed.
    pub async fn drain_rewind_gate_batch(
        &self,
        channel: &str,
    ) -> Result<Option<Vec<BufferedRewindMessage>>> {
        let Some(gate) = self
            .continuity_gates
            .get(channel)
            .map(|entry| Arc::clone(entry.value()))
        else {
            return Ok(None);
        };

        let drain = {
            let mut gate = gate.lock().await;
            gate.drain_batch()
        };
        match drain {
            RewindGateDrain::Buffered(buffered) if buffered.is_empty() => {
                self.continuity_gates.remove(channel);
                Ok(None)
            }
            RewindGateDrain::Buffered(buffered) => Ok(Some(buffered)),
            RewindGateDrain::Overflowed(overflow) => {
                self.continuity_gates.remove(channel);
                Err(Error::BufferFull(format!(
                    "continuity gate overflowed before recovery completed ({} limit: {}, buffered messages: {}, buffered bytes: {}, incoming bytes: {})",
                    overflow.limit_kind.as_str(),
                    overflow.limit,
                    overflow.buffered_messages,
                    overflow.buffered_bytes,
                    overflow.incoming_message_bytes
                )))
            }
        }
    }

    fn upsert_channel_state(
        &self,
        channel: Arc<str>,
        filter: Option<Arc<FilterNode>>,
        event_name_filter: Option<Vec<String>>,
        predicate: Option<Arc<MessagePredicate>>,
        annotation_subscribe: bool,
    ) {
        let mut state = self.channel_state.entry(channel).or_default();
        state.filter = filter;
        state.event_name_filter = event_name_filter;
        state.predicate = predicate;
        state.annotation_subscribe = annotation_subscribe;
        state.attach_serial = None;
    }
}

impl Hash for WebSocketRef {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        let ptr = Arc::as_ptr(&self.inner) as *const () as usize;
        ptr.hash(state);
    }
}

impl PartialEq for WebSocketRef {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}

impl Eq for WebSocketRef {}

impl Debug for WebSocketRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebSocketRef")
            .field("ptr", &Arc::as_ptr(&self.inner))
            .finish()
    }
}

// Helper trait for easier WebSocket operations
pub trait WebSocketExt {
    async fn send_pusher_message(&self, message: PusherMessage) -> Result<()>;
    async fn send_error(&self, code: u16, message: String, channel: Option<String>) -> Result<()>;
    async fn send_pong(&self) -> Result<()>;
}

impl WebSocketExt for WebSocketRef {
    async fn send_pusher_message(&self, message: PusherMessage) -> Result<()> {
        self.send_message(&message)
    }

    async fn send_error(&self, code: u16, message: String, channel: Option<String>) -> Result<()> {
        let error_msg = PusherMessage::error(u32::from(code), message, channel);
        self.send_message(&error_msg)
    }

    async fn send_pong(&self) -> Result<()> {
        let pong_msg = PusherMessage::pong();
        self.send_message(&pong_msg)
    }
}

/// Buffer usage statistics for monitoring
#[derive(Debug, Clone)]
pub struct BufferStats {
    pub pending_bytes: Option<usize>,
    pub byte_limit: Option<usize>,
    pub message_limit: Option<usize>,
}

#[cfg(test)]
mod shutdown_close_tests {
    use super::*;

    #[test]
    fn generic_transport_failure_during_close_is_not_assumed_to_be_peer_loss() {
        let socket_id = SocketId::new();
        assert_eq!(
            WebSocketRef::shutdown_close_outcome(
                socket_id,
                Err(Error::WebSocket(sockudo_ws::Error::ConnectionClosed)),
            ),
            WsShutdownCloseOutcome::WriteFailed
        );
        assert_eq!(
            WebSocketRef::shutdown_close_outcome(
                socket_id,
                Err(Error::WebSocket(sockudo_ws::Error::ConnectionReset)),
            ),
            WsShutdownCloseOutcome::AlreadyGone
        );
    }

    /// A native heartbeat or idle deadline can land between the shutdown
    /// availability check and Close admission. The transport is already
    /// terminal at that point, so no Close was written.
    #[test]
    fn native_timeout_before_shutdown_close_is_already_gone() {
        let socket_id = SocketId::new();
        for error in [
            sockudo_ws::Error::IdleTimeout,
            sockudo_ws::Error::HeartbeatTimeout,
        ] {
            assert_eq!(
                WebSocketRef::shutdown_close_outcome(socket_id, Err(Error::WebSocket(error))),
                WsShutdownCloseOutcome::AlreadyGone
            );
        }
    }
}
