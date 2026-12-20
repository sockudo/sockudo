package io.sockudo.client

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okhttp3.MediaType.Companion.toMediaType
import okio.ByteString.Companion.toByteString
import java.net.URI
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

private const val INBOX_CAPACITY = 256

private val CHANNEL_AUTH_ERROR_MESSAGES =
    listOf(
        "Channel requires authentication",
        "Authentication signature required",
        "Invalid signature",
        "Invalid key",
    )

class SockudoClient internal constructor(
    val key: String,
    val options: SockudoOptions,
    internal val httpClient: OkHttpClient,
    private val webSocketFactory: (OkHttpClient, Request, WebSocketListener) -> WebSocket,
) {
    constructor(
        key: String,
        options: SockudoOptions,
        httpClient: OkHttpClient = OkHttpClient.Builder().readTimeout(0, TimeUnit.MILLISECONDS).build(),
    ) : this(
        key = key,
        options = options,
        httpClient = httpClient,
        webSocketFactory = { client, request, listener -> client.newWebSocket(request, listener) },
    )

    init {
        require(key.isNotBlank()) { throw SockudoException.InvalidAppKey }
        require(options.cluster.isNotBlank()) {
            throw SockudoException.InvalidOptions("Options must provide a cluster.")
        }
    }

    private data class InboundFrame(
        val generation: Long,
        val payload: Any,
    )

    private class SocketSession(
        val generation: Long,
        val webSocket: WebSocket,
    )

    private sealed interface TransportState {
        val session: SocketSession?
            get() = null

        val webSocket: WebSocket?
            get() = session?.webSocket

        val socketId: String?
            get() = null

        data object Idle : TransportState

        data class FetchingInitialToken(
            val attemptId: Long,
            val job: Job,
        ) : TransportState

        data class Connecting(
            override val session: SocketSession,
        ) : TransportState

        data class Connected(
            override val session: SocketSession?,
            override val socketId: String,
        ) : TransportState
    }

    private sealed interface ProtocolErrorResolution {
        data object None : ProtocolErrorResolution

        data class Notify(
            val notifications: List<() -> Unit>,
            val resumedChannelNames: List<String> = emptyList(),
        ) : ProtocolErrorResolution

        data object ReconnectToResetCancelled : ProtocolErrorResolution
    }

    private enum class SocketDisposition {
        NONE,
        CLOSE_NORMAL,
        CANCEL,
    }

    @Volatile
    private var eventThread: Thread? = null

    private val eventExecutor: ExecutorService =
        Executors.newSingleThreadExecutor { runnable ->
            Thread(runnable, "sockudo-event").also {
                it.isDaemon = true
                eventThread = it
            }
        }

    private val eventDispatcher: CoroutineDispatcher = eventExecutor.asCoroutineDispatcher()

    private val scope = CoroutineScope(SupervisorJob() + eventDispatcher)
    private val closed = AtomicBoolean(false)
    private val overflowNotificationPending = AtomicBoolean(false)

    // Decode and subscriber callbacks run on the event dispatcher, never on OkHttp's reader thread.
    private val inbox = Channel<Any>(capacity = INBOX_CAPACITY)

    internal val p = ProtocolPrefix(options.protocolVersion)
    internal val config = ResolvedConfiguration(options, httpClient)
    private val dispatcher = EventDispatcher()
    private val connectionStateListeners =
        CopyOnWriteArrayList<Pair<EventBindingToken, SockudoConnectionEventListener>>()
    private val channels = ConcurrentHashMap<String, SockudoChannel>()
    // Wire-routing tables owned exclusively by the sockudo-event thread so queued inbound
    // frames cannot race with caller-thread subscribe()/unsubscribe() map updates.
    private val activeChannels = hashMapOf<String, SockudoChannel>()
    private val cancelledPendingChannels = hashMapOf<String, SockudoChannel>()
    @Volatile
    private var transport: TransportState = TransportState.Idle
    private var nextSocketGeneration: Long = 0L
    private var nextTokenAttemptId: Long = 0L
    private var activityJob: Job? = null
    private var unavailableJob: Job? = null
    private var retryJob: Job? = null
    private var reconnectAttempts: Int = 0
    private var authRefreshJob: Job? = null
    private var currentTransport: SockudoTransport? = null
    private var attemptedFallback: Boolean = false
    private var manuallyDisconnected: Boolean = false
    private var currentAuthToken: String? = options.authToken
    private val deltaManager: DeltaCompressionManager? =
        options.deltaCompression?.let { deltaOptions ->
            DeltaCompressionManager(deltaOptions, { event, data ->
                sendEvent(event, data, null)
            }, p)
        }
    private val deduplicator: MessageDeduplicator? =
        if (options.messageDeduplication) MessageDeduplicator(options.messageDeduplicationCapacity) else null
    private val channelPositions = ConcurrentHashMap<String, RecoveryPosition>()

    val user = UserFacade()
    val watchlist = WatchlistFacade()

    @Volatile
    var connectionState: ConnectionState = ConnectionState.INITIALIZED
        private set

    val socketId: String?
        get() = transport.socketId

    val shouldUseTls: Boolean
        get() = config.useTls

    init {
        user.attach(this)
        watchlist.attach(this)
        startEventLoop()
    }

    // Always enqueue onto sockudo-event (never re-enter inline) so every event-thread turn runs
    // atomically to completion even when listeners invoke connect/disconnect/subscribe/unsubscribe.
    private inline fun dispatchOnEventThread(crossinline block: () -> Unit) {
        if (closed.get()) {
            return
        }
        scope.launch {
            if (!closed.get()) {
                block()
            }
        }
    }

    private inline fun <T> runOnEventThreadForTest(crossinline block: () -> T): T =
        if (Thread.currentThread() === eventThread) {
            block()
        } else {
            runBlocking(eventDispatcher) { block() }
        }

    internal fun processRawForTest(raw: Any) {
        runOnEventThreadForTest { handleRawMessage(raw) }
    }

    internal fun closeSocketForTest(code: Int, reason: String?) {
        runOnEventThreadForTest { handleSocketClosed(code, reason) }
    }

    internal fun flushEventThreadForTest() {
        runOnEventThreadForTest {}
    }

    internal fun activeWebSocketForTest(): WebSocket? = transport.webSocket

    internal fun attachWebSocketForTest(socket: WebSocket) {
        runOnEventThreadForTest {
            val session = SocketSession(generation = ++nextSocketGeneration, webSocket = socket)
            transport =
                when (val current = transport) {
                    is TransportState.Connected ->
                        TransportState.Connected(session = session, socketId = current.socketId)
                    else -> TransportState.Connecting(session = session)
                }
        }
    }

    private fun startEventLoop() {
        scope.launch {
            for (raw in inbox) {
                val payload =
                    if (raw is InboundFrame) {
                        if (transport.session?.generation != raw.generation) {
                            continue
                        }
                        raw.payload
                    } else {
                        raw
                    }
                try {
                    handleRawMessage(payload)
                } catch (error: Throwable) {
                    reportError(error)
                }
            }
        }
    }

    fun on(eventName: String, callback: (Any?, EventMetadata?) -> Unit): EventBindingToken =
        dispatcher.bind(eventName, callback)

    fun bind(eventName: String, callback: (Any?, EventMetadata?) -> Unit): EventBindingToken = on(eventName, callback)

    fun onGlobal(callback: (String, Any?) -> Unit): EventBindingToken = dispatcher.bindGlobal(callback)

    fun bindGlobal(callback: (String, Any?) -> Unit): EventBindingToken = onGlobal(callback)

    fun bindConnectionListener(listener: SockudoConnectionEventListener): EventBindingToken {
        val token = EventBindingToken()
        connectionStateListeners += token to listener
        return token
    }

    fun unbindConnectionListener(token: EventBindingToken) {
        connectionStateListeners.removeIf { it.first == token }
    }

    fun off(eventName: String? = null, token: EventBindingToken? = null) {
        dispatcher.unbind(eventName, token)
    }

    fun unbind(eventName: String? = null, token: EventBindingToken? = null) = off(eventName, token)

    fun unbindAll() {
        off()
    }

    fun channel(name: String): SockudoChannel? = channels[name]

    fun allChannels(): List<SockudoChannel> = channels.values.sortedBy { it.name }

    fun subscribe(channelName: String, options: SubscriptionOptions? = null): SockudoChannel {
        val channel = channels.computeIfAbsent(channelName) { createChannel(channelName) }
        dispatchOnEventThread {
            performSubscribe(channel, options)
        }
        return channel
    }

    private fun performSubscribe(channel: SockudoChannel, options: SubscriptionOptions?) {
        if (channels[channel.name] !== channel) {
            return
        }
        activeChannels[channel.name] = channel
        options?.let {
            channel.filter = it.filter
            channel.deltaSettings = it.delta
            channel.eventsFilter = it.events
            channel.expressionFilter = it.expression
            channel.rewind = it.rewind
            channel.annotationSubscribe = it.annotationSubscribe
        }
        // If an earlier subscribe frame for this channel is still awaiting a server reply after
        // unsubscribe(), defer subscribing the replacement until that reply settles so the late
        // ack cannot prematurely subscribe this replacement with stale credentials/options.
        if (!cancelledPendingChannels.containsKey(channel.name)) {
            channel.subscribeIfPossible()
        }
    }

    fun subscribe(channelName: String, filter: FilterNode): SockudoChannel =
        subscribe(channelName, SubscriptionOptions(filter = filter))

    fun unsubscribe(channelName: String) {
        if (closed.get()) {
            return
        }
        val removed = channels.remove(channelName)
        dispatchOnEventThread {
            performUnsubscribe(channelName, removed)
        }
    }

    private fun performUnsubscribe(channelName: String, channel: SockudoChannel?) {
        channelPositions.remove(channelName)
        deltaManager?.clearChannelState(channelName)
        if (channel == null) {
            return
        }
        if (activeChannels[channelName] === channel) {
            activeChannels.remove(channelName)
        }
        // A cancelled wire subscription can outlive its local object requests.
        channel.disconnectLiveObjects()
        when (channel.subscriptionState) {
            SubscriptionState.Unsubscribed -> Unit
            is SubscriptionState.Authorizing -> channel.cancelAuthorizingSubscription()
            is SubscriptionState.Subscribing -> {
                channel.markSubscribingCancelled()
                cancelledPendingChannels[channelName] = channel
            }
            SubscriptionState.Subscribed -> channel.unsubscribe()
        }
    }

    fun connect() {
        dispatchOnEventThread {
            performConnect()
        }
    }

    private fun performConnect() {
        if (transport !is TransportState.Idle || connectionState == ConnectionState.CONNECTING) {
            return
        }
        retryJob?.cancel()
        retryJob = null
        clearUnavailableTimer()
        val transports = transportSequence()
        if (transports.isEmpty()) {
            updateState(ConnectionState.FAILED)
            return
        }
        manuallyDisconnected = false
        attemptedFallback = false
        reconnectAttempts = 0
        updateState(ConnectionState.CONNECTING)
        if (manuallyDisconnected || closed.get() || transport !is TransportState.Idle) {
            return
        }
        connectWithTransport(transports.first(), ClientAuthTokenReason.INITIAL)
    }

    private fun connectWithTransport(
        preferredTransport: SockudoTransport,
        tokenReason: ClientAuthTokenReason,
    ) {
        if (options.protocolVersion >= 2 && options.authTokenProvider != null) {
            startTokenFetchAndOpen(preferredTransport, tokenReason)
        } else {
            openWebSocket(preferredTransport)
            setUnavailableTimer()
        }
    }

    private fun startTokenFetchAndOpen(
        preferredTransport: SockudoTransport,
        reason: ClientAuthTokenReason,
    ) {
        val attemptId = ++nextTokenAttemptId
        val job =
            scope.launch(start = CoroutineStart.LAZY) {
                try {
                    val committed =
                        refreshAuthToken(
                            reason = reason,
                            sendRefreshFrame = false,
                            expectedTokenAttemptId = attemptId,
                        )
                    if (!committed || !isCurrentTokenAttempt(attemptId) || manuallyDisconnected || closed.get()) {
                        return@launch
                    }
                    openWebSocket(preferredTransport)
                    setUnavailableTimer()
                } catch (error: Throwable) {
                    if (error is CancellationException && !isActive) {
                        if (isCurrentTokenAttempt(attemptId)) {
                            transport = TransportState.Idle
                        }
                        throw error
                    }
                    if (!isCurrentTokenAttempt(attemptId)) {
                        return@launch
                    }
                    transport = TransportState.Idle
                    clearUnavailableTimer()
                    reportError(error)
                    updateState(ConnectionState.FAILED)
                }
            }
        transport = TransportState.FetchingInitialToken(attemptId = attemptId, job = job)
        job.start()
    }

    private fun isCurrentTokenAttempt(attemptId: Long): Boolean {
        val current = transport as? TransportState.FetchingInitialToken ?: return false
        return current.attemptId == attemptId
    }

    fun disconnect() {
        dispatchOnEventThread {
            performDisconnect()
        }
    }

    private fun performDisconnect() {
        manuallyDisconnected = true
        reconnectAttempts = 0
        retryJob?.cancel()
        retryJob = null
        teardownTransport(SocketDisposition.CLOSE_NORMAL)
        currentTransport = null
        updateState(ConnectionState.DISCONNECTED)
    }

    private fun teardownTransport(disposition: SocketDisposition) {
        invalidateActivityTimer()
        clearUnavailableTimer()
        invalidateAuthRefreshTimer()
        val previous = transport
        transport = TransportState.Idle
        when (previous) {
            TransportState.Idle -> Unit
            is TransportState.FetchingInitialToken -> previous.job.cancel()
            is TransportState.Connecting -> applySocketDisposition(previous.session.webSocket, disposition)
            is TransportState.Connected -> previous.session?.let { applySocketDisposition(it.webSocket, disposition) }
        }
        activeChannels.values.toList().forEach { it.disconnect() }
        cancelledPendingChannels.values.forEach { it.disconnect() }
        cancelledPendingChannels.clear()
    }

    private fun applySocketDisposition(
        socket: WebSocket,
        disposition: SocketDisposition,
    ) {
        when (disposition) {
            SocketDisposition.NONE -> Unit
            SocketDisposition.CLOSE_NORMAL -> socket.close(1000, null)
            SocketDisposition.CANCEL -> socket.cancel()
        }
    }

    fun signIn() {
        user.signIn()
    }

    fun getDeltaStats(): DeltaStats? = deltaManager?.getStats()

    fun resetDeltaStats() {
        deltaManager?.resetStats()
    }

    fun getRecoveryPosition(channelName: String): RecoveryPosition? = channelPositions[channelName]

    fun getRecoveryPositions(): Map<String, RecoveryPosition> = channelPositions.toMap()

    fun setRecoveryPosition(
        channelName: String,
        position: RecoveryPosition?,
    ) {
        if (position == null) {
            channelPositions.remove(channelName)
        } else {
            channelPositions[channelName] = position
        }
    }

    fun setRecoveryPositions(positions: Map<String, RecoveryPosition>) {
        channelPositions.clear()
        channelPositions.putAll(positions)
    }

    fun close() {
        closeWithTimeout(2_000)
    }

    internal fun closeWithTimeout(timeoutMs: Long) {
        if (!closed.compareAndSet(false, true)) {
            return
        }
        if (Thread.currentThread() === eventThread) {
            performDisconnect()
        } else {
            val completed =
                runCatching {
                    runBlocking {
                        withTimeout(timeoutMs) {
                            withContext(eventDispatcher) {
                                performDisconnect()
                            }
                        }
                    }
                }.isSuccess
            if (!completed) {
                // Event thread did not drain before timeout; tear down the live transport directly
                // so close() never leaks an open WebSocket or token fetch after scope/executor shutdown.
                val dangling = transport
                transport = TransportState.Idle
                when (dangling) {
                    TransportState.Idle -> Unit
                    is TransportState.FetchingInitialToken -> dangling.job.cancel()
                    is TransportState.Connecting -> dangling.session.webSocket.cancel()
                    is TransportState.Connected -> dangling.session?.webSocket?.cancel()
                }
            }
        }
        inbox.close()
        scope.cancel()
        eventExecutor.shutdown()
    }

    internal suspend fun fetchPresenceHistory(
        channelName: String,
        params: PresenceHistoryParams,
    ): PresenceHistoryPage {
        val config = options.presenceHistory
            ?: throw SockudoException.UnsupportedFeature(
                "presenceHistory.endpoint must be configured to use presence.history(). This endpoint should proxy requests to the Sockudo server REST API.",
            )

        val payload = performPresenceHistoryRequest(
            endpoint = config.endpoint,
            headers = config.headers + (config.headersProvider?.invoke() ?: emptyMap()),
            channelName = channelName,
            params = params.toPayload(),
            action = "history",
        )

        return decodePresenceHistoryPage(payload) { cursor ->
            fetchPresenceHistory(channelName, params.copy(cursor = cursor))
        }
    }

    internal suspend fun fetchPresenceSnapshot(
        channelName: String,
        params: PresenceSnapshotParams,
    ): PresenceSnapshot {
        val config = options.presenceHistory
            ?: throw SockudoException.UnsupportedFeature(
                "presenceHistory.endpoint must be configured to use presence.snapshot(). This endpoint should proxy requests to the Sockudo server REST API.",
            )

        val payload = performPresenceHistoryRequest(
            endpoint = config.endpoint,
            headers = config.headers + (config.headersProvider?.invoke() ?: emptyMap()),
            channelName = channelName,
            params = params.toPayload(),
            action = "snapshot",
        )

        return decodePresenceSnapshot(payload)
    }

    internal suspend fun fetchChannelHistory(
        channelName: String,
        params: ChannelHistoryParams,
    ): ChannelHistoryPage {
        val config = options.versionedMessages
            ?: throw SockudoException.UnsupportedFeature(
                "versionedMessages.endpoint must be configured to use channelHistory(). This endpoint should proxy requests to the Sockudo server REST API.",
            )

        val payload = performPresenceHistoryRequest(
            endpoint = config.endpoint,
            headers = config.headers + (config.headersProvider?.invoke() ?: emptyMap()),
            channelName = channelName,
            params = params.toPayload(),
            action = "channel_history",
        )

        return decodeChannelHistoryPage(payload) { cursor ->
            fetchChannelHistory(channelName, params.copy(cursor = cursor))
        }
    }

    internal suspend fun fetchLatestMessage(
        channelName: String,
        messageSerial: String,
    ): Map<String, Any?> {
        val config = options.versionedMessages
            ?: throw SockudoException.UnsupportedFeature(
                "versionedMessages.endpoint must be configured to use getMessage(). This endpoint should proxy requests to the Sockudo server REST API.",
            )

        val payload = performPresenceHistoryRequest(
            endpoint = config.endpoint,
            headers = config.headers + (config.headersProvider?.invoke() ?: emptyMap()),
            channelName = channelName,
            params = emptyMap(),
            action = "get_message",
            messageSerial = messageSerial,
        )

        return payload["item"] as? Map<String, Any?> ?: emptyMap()
    }

    internal suspend fun fetchMessageVersions(
        channelName: String,
        messageSerial: String,
        params: MessageVersionsParams,
    ): MessageVersionsPage {
        val config = options.versionedMessages
            ?: throw SockudoException.UnsupportedFeature(
                "versionedMessages.endpoint must be configured to use getMessageVersions(). This endpoint should proxy requests to the Sockudo server REST API.",
            )

        val payload = performPresenceHistoryRequest(
            endpoint = config.endpoint,
            headers = config.headers + (config.headersProvider?.invoke() ?: emptyMap()),
            channelName = channelName,
            params = params.toPayload(),
            action = "get_message_versions",
            messageSerial = messageSerial,
        )

        return decodeMessageVersionsPage(payload, channelName) { cursor ->
            fetchMessageVersions(channelName, messageSerial, params.copy(cursor = cursor))
        }
    }

    internal suspend fun publishAnnotation(
        channelName: String,
        messageSerial: String,
        annotation: PublishAnnotationRequest,
    ): PublishAnnotationResponse {
        val config = options.versionedMessages
            ?: throw SockudoException.UnsupportedFeature(
                "versionedMessages.endpoint must be configured to use publishAnnotation(). This endpoint should proxy requests to the Sockudo server REST API.",
            )

        val payload = performPresenceHistoryRequest(
            endpoint = config.endpoint,
            headers = config.headers + (config.headersProvider?.invoke() ?: emptyMap()),
            channelName = channelName,
            params = emptyMap(),
            action = "publish_annotation",
            messageSerial = messageSerial,
            annotation = annotation.toPayload(),
        )

        return PublishAnnotationResponse(payload["annotationSerial"] as? String ?: "")
    }

    internal suspend fun deleteAnnotation(
        channelName: String,
        messageSerial: String,
        annotationSerial: String,
        socketId: String? = null,
    ): DeleteAnnotationResponse {
        val config = options.versionedMessages
            ?: throw SockudoException.UnsupportedFeature(
                "versionedMessages.endpoint must be configured to use deleteAnnotation(). This endpoint should proxy requests to the Sockudo server REST API.",
            )

        val payload = performPresenceHistoryRequest(
            endpoint = config.endpoint,
            headers = config.headers + (config.headersProvider?.invoke() ?: emptyMap()),
            channelName = channelName,
            params = emptyMap(),
            action = "delete_annotation",
            messageSerial = messageSerial,
            annotationSerial = annotationSerial,
            socketId = socketId,
        )

        return DeleteAnnotationResponse(
            annotationSerial = payload["annotationSerial"] as? String ?: "",
            deletedAnnotationSerial = payload["deletedAnnotationSerial"] as? String ?: "",
        )
    }

    internal suspend fun listAnnotations(
        channelName: String,
        messageSerial: String,
        params: AnnotationEventsParams,
    ): AnnotationEventsPage {
        val config = options.versionedMessages
            ?: throw SockudoException.UnsupportedFeature(
                "versionedMessages.endpoint must be configured to use listAnnotations(). This endpoint should proxy requests to the Sockudo server REST API.",
            )

        val payload = performPresenceHistoryRequest(
            endpoint = config.endpoint,
            headers = config.headers + (config.headersProvider?.invoke() ?: emptyMap()),
            channelName = channelName,
            params = params.toPayload(),
            action = "list_annotations",
            messageSerial = messageSerial,
        )

        return decodeAnnotationEventsPage(payload, channelName, messageSerial) { cursor ->
            listAnnotations(channelName, messageSerial, params.copy(fromSerial = cursor))
        }
    }

    internal suspend fun createVersionedMessage(
        channelName: String,
        request: VersionedMessageCreateRequest,
        timeout: Duration,
    ): VersionedMessageCreateAck {
        val fields = performVersionedMessageMutation(channelName, "message_create", request.toPayload(), timeout)
        return VersionedMessageCreateAck(
            messageSerial = fields.messageSerial,
            versionSerial = fields.versionSerial,
            historySerial = fields.historySerial,
            deliverySerial = fields.deliverySerial,
            eventName = fields.eventName,
            raw = fields.raw,
        )
    }

    internal suspend fun appendVersionedMessage(
        channelName: String,
        request: VersionedMessageAppendRequest,
        timeout: Duration,
    ): VersionedMessageAppendAck {
        val fields = performVersionedMessageMutation(channelName, "message_append", request.toPayload(), timeout)
        return VersionedMessageAppendAck(
            messageSerial = fields.messageSerial,
            versionSerial = fields.versionSerial,
            historySerial = fields.historySerial,
            deliverySerial = fields.deliverySerial,
            eventName = fields.eventName,
            raw = fields.raw,
        )
    }

    internal suspend fun updateVersionedMessage(
        channelName: String,
        request: VersionedMessageUpdateRequest,
        timeout: Duration,
    ): VersionedMessageUpdateAck {
        val fields = performVersionedMessageMutation(channelName, "message_update", request.toPayload(), timeout)
        return VersionedMessageUpdateAck(
            messageSerial = fields.messageSerial,
            versionSerial = fields.versionSerial,
            historySerial = fields.historySerial,
            deliverySerial = fields.deliverySerial,
            eventName = fields.eventName,
            raw = fields.raw,
        )
    }

    internal suspend fun deleteVersionedMessage(
        channelName: String,
        request: VersionedMessageDeleteRequest,
        timeout: Duration,
    ): VersionedMessageDeleteAck {
        val fields = performVersionedMessageMutation(channelName, "message_delete", request.toPayload(), timeout)
        return VersionedMessageDeleteAck(
            messageSerial = fields.messageSerial,
            versionSerial = fields.versionSerial,
            historySerial = fields.historySerial,
            deliverySerial = fields.deliverySerial,
            eventName = fields.eventName,
            raw = fields.raw,
        )
    }

    private suspend fun performVersionedMessageMutation(
        channelName: String,
        action: String,
        params: Map<String, Any?>,
        timeout: Duration,
    ): VersionedMessageAckFields {
        val config = options.versionedMessages
            ?: throw SockudoException.UnsupportedFeature(
                "versionedMessages.endpoint must be configured to use mutable message helpers. This endpoint should proxy requests to the Sockudo server REST API.",
            )

        val payload =
            performVersionedMessagesRequest(
                endpoint = config.endpoint,
                headers = config.headers + (config.headersProvider?.invoke() ?: emptyMap()),
                channelName = channelName,
                action = action,
                params = params,
                timeout = timeout,
            )
        return decodeVersionedMessageAckFields(payload)
    }

    internal fun launchSubscription(
        start: CoroutineStart = CoroutineStart.DEFAULT,
        block: suspend () -> Unit,
    ): Job = scope.launch(start = start) { block() }

    internal fun removeChannelIfPresent(name: String, expected: SockudoChannel) {
        channels.remove(name, expected)
        if (activeChannels[name] === expected) {
            activeChannels.remove(name)
        }
    }

    internal fun sendEvent(name: String, data: Any?, channel: String?): Boolean {
        val socket = transport.webSocket ?: return false
        val payload = linkedMapOf<String, Any?>(
            "event" to name,
            "data" to data,
        )
        channel?.let { payload["channel"] = it }
        return when (val encoded = ProtocolCodec.encodeEnvelope(payload, options.wireFormat)) {
            is String -> socket.send(encoded)
            is ByteArray -> socket.send(encoded.toByteString())
            else -> false
        }
    }

    private fun subscribeAll() {
        activeChannels.values.toList().forEach { channel ->
            if (!cancelledPendingChannels.containsKey(channel.name)) {
                channel.subscribeIfPossible()
            }
        }
    }

    private fun isSameConnection(
        expectedSession: SocketSession?,
        expectedSocketId: String?,
    ): Boolean {
        if (expectedSession != null) {
            if (transport.session !== expectedSession) {
                return false
            }
            // Allow the one-way handshake transition (null -> assigned socketId) on the same session.
            return expectedSocketId == null || transport.socketId == expectedSocketId
        }
        return expectedSocketId == null || transport.socketId == expectedSocketId
    }

    private fun launchAuthRefresh(reason: ClientAuthTokenReason = ClientAuthTokenReason.REFRESH) {
        if (options.protocolVersion < 2 || options.authTokenProvider == null) {
            return
        }
        val session = transport.session
        val targetSocketId = transport.socketId
        scope.launch {
            try {
                refreshAuthToken(
                    reason = reason,
                    sendRefreshFrame = true,
                    expectedSession = session,
                    expectedSocketId = targetSocketId,
                )
            } catch (error: Throwable) {
                if (error is CancellationException && !isActive) {
                    throw error
                }
                reportError(error)
            }
        }
    }

    private suspend fun refreshAuthToken(
        reason: ClientAuthTokenReason,
        sendRefreshFrame: Boolean,
        expectedTokenAttemptId: Long? = null,
        expectedSession: SocketSession? = null,
        expectedSocketId: String? = null,
    ): Boolean {
        val provider = options.authTokenProvider ?: return false
        val token = provider.token(ClientAuthTokenRequest(socketId = socketId, reason = reason))
        if (manuallyDisconnected || closed.get()) {
            invalidateAuthRefreshTimer()
            return false
        }
        if (expectedTokenAttemptId != null && !isCurrentTokenAttempt(expectedTokenAttemptId)) {
            return false
        }
        if (sendRefreshFrame && !isSameConnection(expectedSession, expectedSocketId)) {
            return false
        }
        currentAuthToken = token.takeIf { it.isNotBlank() }
        if (sendRefreshFrame && currentAuthToken != null) {
            sendEvent(p.event("auth"), mapOf("token" to currentAuthToken), null)
        }
        scheduleAuthTokenRefresh(currentAuthToken, provider)
        return true
    }

    private fun scheduleAuthTokenRefresh(
        token: String?,
        provider: ClientAuthTokenProvider?,
    ) {
        invalidateAuthRefreshTimer()
        if (token == null || provider == null) {
            return
        }
        val delayMillis = clientAuthTokenRefreshDelayMillis(token) ?: return
        val session = transport.session
        val targetSocketId = transport.socketId
        authRefreshJob =
            scope.launch {
                delay(delayMillis)
                if (manuallyDisconnected || closed.get()) {
                    return@launch
                }
                if (transport is TransportState.Idle || transport is TransportState.FetchingInitialToken) {
                    return@launch
                }
                if (!isSameConnection(session, targetSocketId)) {
                    return@launch
                }
                val currentSession = transport.session
                val currentSocketId = transport.socketId
                try {
                    refreshAuthToken(
                        reason = ClientAuthTokenReason.REFRESH,
                        sendRefreshFrame = true,
                        expectedSession = currentSession,
                        expectedSocketId = currentSocketId,
                    )
                } catch (error: Throwable) {
                    if (error is CancellationException && !isActive) {
                        throw error
                    }
                    reportError(error)
                }
            }
    }

    private fun createChannel(name: String): SockudoChannel =
        when {
            name.startsWith("private-encrypted-") -> EncryptedChannel(name, this)
            name.startsWith("presence-") -> PresenceChannel(name, this)
            name.startsWith("private-") -> PrivateChannel(name, this)
            name.startsWith("#") -> {
                SockudoLogger.error("Cannot create a channel with name '$name'")
                SockudoChannel(name, this)
            }

            else -> SockudoChannel(name, this)
        }

    private fun openWebSocket(preferredTransport: SockudoTransport) {
        currentTransport = preferredTransport
        val generation = ++nextSocketGeneration
        val url = socketUrl(preferredTransport)
        val request = Request.Builder().url(url).build()
        val webSocketClient =
            if (options.protocolVersion >= 2) {
                httpClient
                    .newBuilder()
                    .pingInterval(config.activityTimeout.inWholeMilliseconds, TimeUnit.MILLISECONDS)
                    .build()
            } else {
                httpClient
            }
        val created =
            webSocketFactory(
                webSocketClient,
                request,
                object : WebSocketListener() {
                    override fun onOpen(webSocket: WebSocket, response: Response) = Unit

                    override fun onMessage(webSocket: WebSocket, text: String) {
                        if (inbox.trySend(InboundFrame(generation, text)).isFailure) {
                            scheduleInboxOverflow()
                        }
                    }

                    override fun onMessage(webSocket: WebSocket, bytes: okio.ByteString) {
                        if (inbox.trySend(InboundFrame(generation, bytes)).isFailure) {
                            scheduleInboxOverflow()
                        }
                    }

                    override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                        scope.launch {
                            if (transport.session?.generation != generation) return@launch
                            reportError(t)
                            if (transport.session?.generation != generation) return@launch
                            handleSocketClosed(1006, t.message)
                        }
                    }

                    override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                        scope.launch {
                            if (transport.session?.generation != generation) return@launch
                            handleSocketClosed(code, reason)
                        }
                    }
                },
            )
        val session = SocketSession(generation = generation, webSocket = created)
        transport = TransportState.Connecting(session = session)
        if (closed.get()) {
            if (transport.session === session) {
                transport = TransportState.Idle
            }
            created.cancel()
        }
    }

    private fun scheduleInboxOverflow() {
        if (overflowNotificationPending.compareAndSet(false, true)) {
            dispatchOnEventThread {
                overflowNotificationPending.set(false)
                onInboxOverflow()
            }
        }
    }

    private fun onInboxOverflow() {
        reportError(
            SockudoError(
                message = "Inbound event queue overflow; frames were dropped",
                code = "client_overloaded",
            ),
        )
    }

    private fun handleRawMessage(rawMessage: Any) {
        try {
            val event = decodeEvent(rawMessage)
            if (event.messageId != null && deduplicator != null) {
                if (deduplicator.isDuplicate(event.messageId)) {
                    return
                }
                deduplicator.track(event.messageId)
            }
            resetActivityTimer()
            // Track serial per channel for connection recovery
            if (options.connectionRecovery && event.channel != null && event.serial != null) {
                channelPositions[event.channel] =
                    RecoveryPosition(
                        streamId = event.streamId,
                        serial = event.serial,
                        lastMessageId = event.messageId,
                    )
            }

            val eventName = event.event
            when {
                eventName == p.event("connection_established") -> {
                    val payload = event.data as? Map<*, *> ?: throw SockudoException.InvalidHandshake
                    val newSocketId = payload["socket_id"] as? String ?: throw SockudoException.InvalidHandshake
                    val session = transport.session
                    transport = TransportState.Connected(session = session, socketId = newSocketId)
                    val negotiatedTimeout = ((payload["activity_timeout"] as? Number)?.toDouble()
                        ?: config.activityTimeout.inWholeSeconds.toDouble()) * 1000.0
                    config.activityTimeout =
                        minOf(config.activityTimeout.inWholeMilliseconds.toDouble(), negotiatedTimeout).toLong()
                            .milliseconds()
                    clearUnavailableTimer()
                    reconnectAttempts = 0
                    updateState(ConnectionState.CONNECTED, mapOf("socket_id" to newSocketId))
                    if (
                        transport.session !== session ||
                        transport.socketId != newSocketId ||
                        connectionState != ConnectionState.CONNECTED
                    ) {
                        return
                    }
                    subscribeAll()
                    if (options.connectionRecovery && channelPositions.isNotEmpty()) {
                        sendEvent(
                            p.event("resume"),
                            JsonSupport.encode(
                                mapOf(
                                    "channel_positions" to
                                        channelPositions.mapValues { (_, position) ->
                                            linkedMapOf<String, Any?>(
                                                "serial" to position.serial,
                                                "stream_id" to position.streamId,
                                                "last_message_id" to position.lastMessageId,
                                            ).filterValues { it != null }
                                        },
                                ),
                            ),
                            null,
                        )
                    }
                    if (options.deltaCompression?.enabled == true) {
                        deltaManager?.enable()
                    }
                    user.handleConnected()
                }

                eventName == p.event("error") -> {
                    if (isTokenExpiredPayload(event.data)) {
                        launchAuthRefresh(ClientAuthTokenReason.EXPIRED)
                    }
                    val sockudoError = toSockudoError(event.data)
                    val resolution = resolveChannelProtocolError(event.channel, sockudoError)
                    val session = transport.session
                    val currentSocketId = transport.socketId
                    reportError(event.data, sockudoError)
                    when (resolution) {
                        ProtocolErrorResolution.None -> Unit
                        is ProtocolErrorResolution.Notify -> {
                            resolution.notifications.forEach { it() }
                            resolution.resumedChannelNames.forEach { name ->
                                activeChannels[name]?.takeIf { channels[name] === it }?.subscribeIfPossible()
                            }
                        }
                        ProtocolErrorResolution.ReconnectToResetCancelled -> {
                            if (
                                transport.session === session &&
                                transport.socketId == currentSocketId &&
                                !manuallyDisconnected &&
                                !closed.get()
                            ) {
                                scheduleRetry(Duration.ZERO)
                            }
                        }
                    }
                }
                eventName == p.event("auth_success") -> dispatcher.emit(eventName, event.data)
                eventName == p.event("token_expired") -> {
                    if (isTokenExpiredPayload(event.data)) {
                        launchAuthRefresh(ClientAuthTokenReason.EXPIRED)
                    }
                    dispatcher.emit(eventName, event.data)
                }
                eventName == p.event("ping") -> sendEvent(p.event("pong"), emptyMap<String, Any>(), null)
                eventName == p.event("pong") -> Unit
                eventName == p.event("signin_success") -> user.handleSignInSuccess(event.data)
                eventName == p.internal_("watchlist_events") -> watchlist.handle(event.data)
                eventName == p.event("delta_compression_enabled") -> {
                    deltaManager?.handleEnabled(event.data)
                    dispatcher.emit(eventName, event.data)
                }

                eventName == p.event("delta_cache_sync") -> {
                    event.channel?.let { channelName ->
                        deltaManager?.handleCacheSync(channelName, event.data)
                    }
                }

                eventName == p.event("delta") -> {
                    event.channel?.let { channelName ->
                        val reconstructed = deltaManager?.handleDeltaMessage(channelName, event.data)
                        if (reconstructed != null) {
                            (activeChannels[channelName] ?: channels[channelName])?.handle(reconstructed)
                            dispatcher.emit(reconstructed.event, reconstructed.data)
                        }
                    }
                }

                eventName == p.event("resume_success") -> {
                    val data = decodeResumeSuccessData(event.data)
                    data.recovered.forEach { recovered ->
                        recovered.position?.let { position ->
                            channelPositions[recovered.channel] = position
                        }
                    }
                    SockudoLogger.debug("Connection recovery succeeded", data)
                    dispatcher.emit(eventName, data)
                }

                eventName == p.event("resume_failed") -> {
                    val failData = decodeResumeFailedData(event.data)
                    val failedChannelName = failData.channel
                    if (failedChannelName.isNotEmpty()) {
                        channelPositions.remove(failedChannelName)
                        SockudoLogger.warn("Connection recovery failed for channel", failedChannelName)
                        activeChannels[failedChannelName]?.subscribeIfPossible()
                    }
                    dispatcher.emit(eventName, failData)
                }

                else -> {
                    val normalizedEvent =
                        if (eventName == p.event("rewind_complete")) {
                            event.copy(data = decodeRewindCompleteData(event.data))
                        } else {
                            event
                        }
                    normalizedEvent.channel?.let { channelName ->
                        if (eventName == p.internal_("subscription_succeeded")) {
                            val cancelled = cancelledPendingChannels.remove(channelName)
                            if (cancelled != null) {
                                cancelled.completeCancelledSubscription()
                                activeChannels[channelName]?.subscribeIfPossible()
                                return@let
                            }
                            val activeChannel = activeChannels[channelName]
                            if (activeChannel != null) {
                                if (channels[channelName] !== activeChannel) {
                                    // Caller already called unsubscribe() before this queued ack was processed;
                                    // mark subscribed quietly so the queued performUnsubscribe() sends sockudo:unsubscribe.
                                    activeChannel.markSubscriptionSucceededQuietly()
                                } else {
                                    activeChannel.handle(normalizedEvent)
                                }
                                return@let
                            }
                        }
                        val targetChannel = activeChannels[channelName] ?: channels[channelName]
                        if (targetChannel != null) {
                            targetChannel.handle(normalizedEvent)
                        }
                        if (!p.isPlatformEvent(eventName) &&
                            !p.isInternalEvent(eventName) &&
                            normalizedEvent.sequence != null
                        ) {
                            deltaManager?.handleFullMessage(
                                channel = channelName,
                                rawMessage = stripDeltaMetadata(rawMessage),
                                sequence = normalizedEvent.sequence,
                                conflationKey = normalizedEvent.conflationKey,
                            )
                        }
                    }
                    if (!p.isInternalEvent(eventName)) {
                        dispatcher.emit(eventName, normalizedEvent.data, EventMetadata(normalizedEvent.userId))
                    }
                }
            }
        } catch (error: Throwable) {
            reportError(error)
        }
    }

    private fun decodeEvent(rawMessage: Any): SockudoEvent = ProtocolCodec.decodeEvent(rawMessage, options.wireFormat)

    private fun isTokenExpiredPayload(data: Any?): Boolean {
        val map = data as? Map<*, *> ?: return false
        val code = map["code"] ?: map["status"] ?: map["error_code"]
        return parseSockudoLong(code) == 40142L
    }

    private fun stripDeltaMetadata(rawMessage: Any): String =
        (rawMessage as? String ?: decodeEvent(rawMessage).rawMessage)
            .replace(Regex(""","__delta_seq":\d+"""), "")
            .replace(Regex(""""__delta_seq":\d+,"""), "")
            .replace(Regex(""","__conflation_key":"[^"]*"""), "")
            .replace(Regex(""""__conflation_key":"[^"]*","""), "")

    private fun handleSocketClosed(code: Int, reason: String?) {
        teardownTransport(SocketDisposition.NONE)

        val action = closeAction(code)
        when (action) {
            CloseAction.TlsOnly -> {
                config.useTls = true
                scheduleRetry(reconnectDelay(action))
            }

            CloseAction.Backoff -> scheduleRetry(reconnectDelay(action))
            CloseAction.Retry -> scheduleRetry(reconnectDelay(action))
            CloseAction.Refused -> updateState(ConnectionState.DISCONNECTED)
            null -> if (!manuallyDisconnected) {
                scheduleRetry(reconnectDelay(null))
            }
        }

        if (!reason.isNullOrBlank()) {
            reportError(SockudoException.ConnectionUnavailable)
            SockudoLogger.warn("Socket closed", code, reason)
        }
    }

    private fun closeAction(code: Int): CloseAction? =
        when {
            code < 4000 -> if (code in 1002..1004) CloseAction.Backoff else null
            code == 4000 -> CloseAction.TlsOnly
            code < 4100 -> CloseAction.Refused
            code < 4200 -> CloseAction.Backoff
            code < 4300 -> CloseAction.Retry
            else -> CloseAction.Refused
        }

    private fun socketUrl(transport: SockudoTransport): String {
        val scheme = if (transport == SockudoTransport.wss) "wss" else "ws"
        val host = config.wsHost
        val port = if (transport == SockudoTransport.wss) config.wssPort else config.wsPort
        val path = "${config.wsPath}/app/$key"
        val query =
            QueryString.encode(
                linkedMapOf<String, AuthValue>().apply {
                    put("protocol", AuthValue.Integer(p.version))
                    if (options.protocolVersion >= 2) {
                        put("format", AuthValue.Text(options.wireFormat.queryValue))
                        put("append_mode", AuthValue.Text(options.appendMode.queryValue))
                        options.appendRollupWindow?.let { put("append_rollup_window", AuthValue.Integer(it)) }
                        currentAuthToken?.let { put("token", AuthValue.Text(it)) }
                    }
                    put("client", AuthValue.Text("kotlin"))
                    put("version", AuthValue.Text("2.3.0"))
                    put("flash", AuthValue.Flag(false))
                },
            )
        return URI(scheme, null, host, port, path, query, null).toString()
    }

    private fun transportSequence(): List<SockudoTransport> {
        var transports =
            if (config.useTls) listOf(SockudoTransport.wss) else listOf(SockudoTransport.ws, SockudoTransport.wss)
        config.enabledTransports?.let { enabled ->
            transports = transports.filter { it in enabled }
        }
        config.disabledTransports?.let { disabled ->
            transports = transports.filterNot { it in disabled }
        }
        return transports
    }

    private fun decodeResumeRecoveredChannel(raw: Any?): ResumeRecoveredChannel {
        val map = raw as? Map<*, *> ?: emptyMap<Any?, Any?>()
        return ResumeRecoveredChannel(
            channel = map["channel"] as? String ?: "",
            source = map["source"] as? String ?: "",
            replayed = (map["replayed"] as? Number)?.toInt() ?: 0,
            position = decodeRecoveryPosition(map["position"]),
        )
    }

    private fun decodeRecoveryPosition(raw: Any?): RecoveryPosition? {
        val map = raw as? Map<*, *> ?: return null
        val serial = parseSockudoLong(map["serial"]) ?: return null
        return RecoveryPosition(
            streamId = map["stream_id"] as? String,
            serial = serial,
            lastMessageId = map["last_message_id"] as? String,
        )
    }

    private fun decodeResumeFailedData(raw: Any?): ResumeFailedChannel {
        val map = raw as? Map<*, *> ?: emptyMap<Any?, Any?>()
        return ResumeFailedChannel(
            channel = map["channel"] as? String ?: "",
            code = map["code"] as? String ?: "",
            reason = map["reason"] as? String ?: "",
            expectedStreamId = map["expected_stream_id"] as? String,
            currentStreamId = map["current_stream_id"] as? String,
            oldestAvailableSerial = (map["oldest_available_serial"] as? Number)?.toLong(),
            newestAvailableSerial = (map["newest_available_serial"] as? Number)?.toLong(),
        )
    }

    private fun decodeResumeSuccessData(raw: Any?): ResumeSuccessData {
        val map = raw as? Map<*, *> ?: emptyMap<Any?, Any?>()
        val recovered =
            (map["recovered"] as? List<*>)?.map(::decodeResumeRecoveredChannel) ?: emptyList()
        val failed = (map["failed"] as? List<*>)?.map(::decodeResumeFailedData) ?: emptyList()
        return ResumeSuccessData(recovered = recovered, failed = failed)
    }

    private fun decodeRewindCompleteData(raw: Any?): RewindCompleteData {
        val map = raw as? Map<*, *> ?: emptyMap<Any?, Any?>()
        return RewindCompleteData(
            historicalCount = (map["historical_count"] as? Number)?.toInt() ?: 0,
            liveCount = (map["live_count"] as? Number)?.toInt() ?: 0,
            complete = map["complete"] as? Boolean ?: false,
            truncatedByRetention = map["truncated_by_retention"] as? Boolean ?: false,
            truncatedByLimit = map["truncated_by_limit"] as? Boolean ?: false,
        )
    }

    private fun sendPing() {
        if (options.protocolVersion >= 2) {
            return
        }
        val session = transport.session
        val currentSocketId = transport.socketId
        sendEvent(p.event("ping"), emptyMap<String, Any>(), null)
        invalidateActivityTimer()
        activityJob =
            scope.launch {
                delay(config.pongTimeout)
                if (transport.session !== session || transport.socketId != currentSocketId) {
                    return@launch
                }
                scheduleRetry(Duration.ZERO)
            }
    }

    private fun resetActivityTimer() {
        invalidateActivityTimer()
        if (options.protocolVersion >= 2) {
            return
        }
        activityJob =
            scope.launch {
                delay(config.activityTimeout)
                sendPing()
            }
    }

    private fun invalidateActivityTimer() {
        activityJob?.cancel()
        activityJob = null
    }

    private fun setUnavailableTimer() {
        clearUnavailableTimer()
        unavailableJob =
            scope.launch {
                delay(config.unavailableTimeout)
                updateState(ConnectionState.UNAVAILABLE)
            }
    }

    private fun clearUnavailableTimer() {
        unavailableJob?.cancel()
        unavailableJob = null
    }

    private fun reconnectDelay(action: CloseAction?): Duration {
        if (action == CloseAction.Retry) return Duration.ZERO
        if (action == CloseAction.TlsOnly) return Duration.ZERO
        val intervalSeconds = (reconnectAttempts * reconnectAttempts).toDouble()
        val cappedSeconds = minOf(intervalSeconds, options.maxReconnectGapInSeconds)
        // Spread retries so clients dropped by one event do not return in lockstep.
        val jitter = options.effectiveReconnectJitter
        if (jitter <= 0.0 || cappedSeconds <= 0.0) return cappedSeconds.seconds
        return (cappedSeconds - Random.nextDouble(cappedSeconds * jitter)).seconds
    }

    private fun scheduleRetry(after: Duration) {
        if (manuallyDisconnected) {
            return
        }

        val maxAttempts = options.maxReconnectAttempts
        if (maxAttempts != null && reconnectAttempts >= maxAttempts) {
            teardownTransport(SocketDisposition.CANCEL)
            updateState(ConnectionState.DISCONNECTED)
            return
        }
        reconnectAttempts++

        retryJob?.cancel()
        retryJob =
            scope.launch {
                delay(after)
                if (manuallyDisconnected || closed.get()) {
                    return@launch
                }
                // Reset active transport and channel state before superseding the socket:
                // transitioning transport to Idle suppresses the cancelled socket's onFailure/onClosed
                // callback, so direct callers like V1 pong timeouts must reset channels here.
                teardownTransport(SocketDisposition.CANCEL)
                updateState(ConnectionState.RECONNECTING)
                if (manuallyDisconnected || closed.get() || transport !is TransportState.Idle) {
                    return@launch
                }
                val transports = transportSequence()
                val nextTransport =
                    if (
                        currentTransport == SockudoTransport.ws &&
                        !attemptedFallback &&
                        transports.contains(SockudoTransport.wss)
                    ) {
                        attemptedFallback = true
                        SockudoTransport.wss
                    } else {
                        attemptedFallback = false
                        transports.firstOrNull() ?: SockudoTransport.wss
                    }
                connectWithTransport(nextTransport, ClientAuthTokenReason.RECONNECT)
            }
    }

    private fun invalidateAuthRefreshTimer() {
        authRefreshJob?.cancel()
        authRefreshJob = null
    }

    private fun updateState(state: ConnectionState, metadata: Map<String, Any?>? = null) {
        val change = ConnectionStateChange(
            previous = connectionState,
            current = state,
        )
        connectionState = state
        connectionStateListeners.forEach { (_, listener) -> listener.onConnectionStateChange(change) }
        dispatcher.emit(
            "state_change",
            mapOf(
                "previous" to change.previous.name.lowercase(),
                "current" to change.current.name.lowercase(),
            ),
        )
        dispatcher.emit(state.name.lowercase(), metadata)
    }

    private fun resolveChannelProtocolError(
        channelName: String?,
        error: SockudoError,
    ): ProtocolErrorResolution {
        val code = error.code?.toIntOrNull()
        val resumedChannelNames = mutableListOf<String>()
        val targets =
            when {
                channelName != null -> {
                    val cancelled = cancelledPendingChannels.remove(channelName)
                    if (cancelled != null) {
                        resumedChannelNames += channelName
                        listOf(cancelled)
                    } else {
                        listOfNotNull(activeChannels[channelName] ?: channels[channelName])
                    }
                }
                // Legacy fallback for servers that omit `channel` on subscribe errors:
                // only match channels currently in Subscribing (wire subscribe already sent),
                // never channels still awaiting HTTP authorization.
                (code == 4009 && isChannelAuthErrorMessage(error.message)) || code == 4300 -> {
                    val matches: (SockudoChannel) -> Boolean =
                        if (code == 4009) {
                            { ch -> ch.subscriptionState is SubscriptionState.Subscribing && ch is PrivateChannel }
                        } else {
                            { ch -> ch.subscriptionState is SubscriptionState.Subscribing }
                        }
                    val cancelledMatches = cancelledPendingChannels.entries.filter { (_, ch) -> matches(ch) }
                    val activeMatches = activeChannels.values.filter(matches)
                    when {
                        cancelledMatches.isEmpty() -> activeMatches
                        cancelledMatches.size == 1 && activeMatches.isEmpty() -> {
                            val (name, ch) = cancelledMatches.single()
                            cancelledPendingChannels.remove(name)
                            resumedChannelNames += name
                            listOf(ch)
                        }
                        else -> {
                            // Ambiguous legacy error across multiple pending/cancelled attempts:
                            // keep cancelled attempts tracked so a late ack for an unrelated
                            // channel cannot complete a replacement, and reconnect to reset cleanly.
                            return ProtocolErrorResolution.ReconnectToResetCancelled
                        }
                    }
                }
                else -> emptyList()
            }
        val notifications =
            targets.mapNotNull { channel ->
                channel.prepareSubscriptionError(
                    error = error,
                    isAuthFailure = code == 4009 && channel is PrivateChannel,
                )
            }
        if (notifications.isEmpty() && resumedChannelNames.isEmpty()) {
            return ProtocolErrorResolution.None
        }
        return ProtocolErrorResolution.Notify(
            notifications = notifications,
            resumedChannelNames = resumedChannelNames,
        )
    }

    private fun isChannelAuthErrorMessage(message: String): Boolean =
        CHANNEL_AUTH_ERROR_MESSAGES.any { message.contains(it, ignoreCase = true) }

    private fun toSockudoError(raw: Any?): SockudoError =
        when (raw) {
            is SockudoError -> raw
            is Throwable -> SockudoError(message = raw.message ?: raw.toString(), cause = raw)
            is Map<*, *> -> {
                val code =
                    parseSockudoLong(raw["code"] ?: raw["status"] ?: raw["error_code"])?.toString()
                        ?: (raw["code"] ?: raw["status"] ?: raw["error_code"])?.toString()
                val message = (raw["message"] ?: raw["error"])?.toString() ?: raw.toString()
                SockudoError(message = message, code = code)
            }

            else -> SockudoError(message = raw?.toString() ?: "Unknown error")
        }

    private fun reportError(raw: Any?, resolvedError: SockudoError = toSockudoError(raw)) {
        dispatcher.emit("error", raw)
        connectionStateListeners.forEach { (_, listener) -> listener.onError(resolvedError) }
    }

    class UserFacade {
        private var client: SockudoClient? = null
        private val dispatcher = EventDispatcher { event, _ ->
            SockudoLogger.debug("No callbacks on user for $event")
        }

        var isSignInRequested: Boolean = false
            private set
        var userData: Map<String, Any?>? = null
            private set
        val userId: String?
            get() = userData?.get("id") as? String
        private var serverChannel: SockudoChannel? = null

        internal fun attach(client: SockudoClient) {
            this.client = client
        }

        fun on(eventName: String, callback: (Any?, EventMetadata?) -> Unit): EventBindingToken =
            dispatcher.bind(eventName, callback)

        fun signIn() {
            isSignInRequested = true
            attemptSignIn()
        }

        internal fun handleConnected() {
            attemptSignIn()
        }

        internal fun handleSignInSuccess(data: Any?) {
            val payload = data as? Map<*, *> ?: run {
                cleanup()
                return
            }
            val userDataString = payload["user_data"] as? String ?: run {
                cleanup()
                return
            }
            val parsed = JsonSupport.fromJsonElement(JsonSupport.decode(userDataString)) as? Map<String, Any?> ?: run {
                cleanup()
                return
            }
            val userId = parsed["id"] as? String
            if (userId.isNullOrBlank()) {
                cleanup()
                return
            }
            userData = parsed
            subscribeServerChannel(userId)
        }

        private fun attemptSignIn() {
            val client = client ?: return
            if (!isSignInRequested || client.connectionState != ConnectionState.CONNECTED) {
                return
            }
            val socketId = client.socketId ?: return
            client.scope.launch {
                try {
                    val auth = client.config.userAuthenticator.authenticate(UserAuthenticationRequest(socketId))
                    if (client.connectionState != ConnectionState.CONNECTED || client.socketId != socketId) {
                        return@launch
                    }
                    client.sendEvent(
                        client.p.event("signin"),
                        mapOf("auth" to auth.auth, "user_data" to auth.userData),
                        null,
                    )
                } catch (error: Throwable) {
                    if (error is CancellationException && !isActive) {
                        throw error
                    }
                    if (client.connectionState == ConnectionState.CONNECTED && client.socketId == socketId) {
                        cleanup()
                    }
                }
            }
        }

        private fun subscribeServerChannel(userId: String) {
            val client = client ?: return
            val channel = SockudoChannel("#server-to-user-$userId", client)
            channel.onGlobal { eventName, data ->
                if (!client.p.isInternalEvent(eventName) && !client.p.isPlatformEvent(eventName)) {
                    dispatcher.emit(eventName, data)
                }
            }
            serverChannel = channel
            channel.subscribeIfPossible()
        }

        private fun cleanup() {
            userData = null
            serverChannel?.unbindAll()
            serverChannel?.disconnect()
            serverChannel = null
        }
    }

    class WatchlistFacade {
        private val dispatcher = EventDispatcher { event, _ ->
            SockudoLogger.debug("No callbacks on watchlist for $event")
        }

        fun on(eventName: String, callback: (Any?, EventMetadata?) -> Unit): EventBindingToken =
            dispatcher.bind(eventName, callback)

        internal fun attach(client: SockudoClient) = Unit

        internal fun handle(data: Any?) {
            val payload = data as? Map<*, *> ?: return
            val events = payload["events"] as? List<*> ?: return
            events.filterIsInstance<Map<*, *>>().forEach { event ->
                val name = event["name"] as? String ?: return@forEach
                dispatcher.emit(name, event)
            }
        }
    }

    internal class ResolvedConfiguration(
        options: SockudoOptions,
        private val httpClient: OkHttpClient,
    ) {
        val cluster: String = options.cluster
        var activityTimeout: Duration = options.activityTimeout
        var useTls: Boolean = options.forceTls != false
        val wsHost: String = options.wsHost ?: "ws-${options.cluster}.sockudo.io"
        val wsPort: Int = options.wsPort
        val wssPort: Int = options.wssPort
        val wsPath: String = options.wsPath
        val httpHost: String = options.httpHost ?: "sockjs-${options.cluster}.sockudo.io"
        val httpPort: Int = options.httpPort
        val httpsPort: Int = options.httpsPort
        val httpPath: String = options.httpPath
        val pongTimeout: Duration = options.pongTimeout
        val unavailableTimeout: Duration = options.unavailableTimeout
        val enableStats: Boolean = options.enableStats
        val statsHost: String = options.statsHost
        val timelineParams: Map<String, AuthValue> = options.timelineParams
        val enabledTransports: List<SockudoTransport>? = options.enabledTransports
        val disabledTransports: List<SockudoTransport>? = options.disabledTransports
        val channelAuthorizer: ChannelAuthorizationHandler =
            options.channelAuthorization.customHandler ?: makeChannelAuthorizer(options.channelAuthorization)
        val userAuthenticator: UserAuthenticationHandler =
            options.userAuthentication.customHandler ?: makeUserAuthenticator(options.userAuthentication)

        private fun makeChannelAuthorizer(options: ChannelAuthorizationOptions): ChannelAuthorizationHandler =
            ChannelAuthorizationHandler { request ->
                performAuthRequest(
                    endpoint = options.endpoint,
                    headers = options.headers + (options.headersProvider?.invoke() ?: emptyMap()),
                    params =
                        options.params +
                                (options.paramsProvider?.invoke() ?: emptyMap()) +
                                mapOf(
                                    "socket_id" to AuthValue.Text(request.socketId),
                                    "channel_name" to AuthValue.Text(request.channelName),
                                ),
                    parse = { json ->
                        val auth = json["auth"] as? String
                            ?: throw SockudoException.AuthFailure(200, "JSON returned from auth endpoint was invalid")
                        ChannelAuthorizationData(
                            auth = auth,
                            channelData = json["channel_data"] as? String,
                            sharedSecret = json["shared_secret"] as? String,
                        )
                    },
                )
            }

        private fun makeUserAuthenticator(options: UserAuthenticationOptions): UserAuthenticationHandler =
            UserAuthenticationHandler { request ->
                performAuthRequest(
                    endpoint = options.endpoint,
                    headers = options.headers + (options.headersProvider?.invoke() ?: emptyMap()),
                    params =
                        options.params +
                                (options.paramsProvider?.invoke() ?: emptyMap()) +
                                mapOf("socket_id" to AuthValue.Text(request.socketId)),
                    parse = { json ->
                        val auth = json["auth"] as? String
                            ?: throw SockudoException.AuthFailure(200, "JSON returned from auth endpoint was invalid")
                        val userData = json["user_data"] as? String
                            ?: throw SockudoException.AuthFailure(200, "JSON returned from auth endpoint was invalid")
                        UserAuthenticationData(auth, userData)
                    },
                )
            }

        private suspend fun <T> performAuthRequest(
            endpoint: String,
            headers: Map<String, String>,
            params: Map<String, AuthValue>,
            parse: (Map<String, Any?>) -> T,
        ): T = withContext(Dispatchers.IO) {
            val request =
                Request.Builder()
                    .url(endpoint)
                    .post(QueryString.encode(params).toRequestBody("application/x-www-form-urlencoded".toMediaType()))
                    .apply {
                        headers.forEach { (name, value) -> addHeader(name, value) }
                    }
                    .build()

            val response = httpClient.newCall(request).execute()
            response.use {
                if (!it.isSuccessful) {
                    throw SockudoException.AuthFailure(
                        it.code,
                        "Could not get auth info from endpoint, status: ${it.code}",
                    )
                }
                val body = it.body?.string()
                    ?: throw SockudoException.AuthFailure(it.code, "Auth endpoint returned an empty body")
                val parsed = JsonSupport.fromJsonElement(JsonSupport.decode(body)) as? Map<String, Any?>
                    ?: throw SockudoException.AuthFailure(200, "JSON returned from auth endpoint was invalid")
                parse(parsed)
            }
        }
    }

    private enum class CloseAction {
        TlsOnly,
        Refused,
        Backoff,
        Retry,
    }
}

private suspend fun SockudoClient.performPresenceHistoryRequest(
    endpoint: String,
    headers: Map<String, String>,
    channelName: String,
    params: Map<String, Any>,
    action: String,
    messageSerial: String? = null,
    annotationSerial: String? = null,
    socketId: String? = null,
    annotation: Map<String, Any?>? = null,
): Map<String, Any?> {
    val request =
        Request.Builder()
            .url(endpoint)
            .post(
                JsonSupport.encode(
                    mapOf(
                        "channel" to channelName,
                        "params" to params,
                        "action" to action,
                        "messageSerial" to messageSerial,
                        "annotationSerial" to annotationSerial,
                        "socketId" to socketId,
                        "annotation" to annotation,
                    ),
                ).toRequestBody("application/json".toMediaType()),
            )
            .apply {
                headers.forEach { (name, value) -> addHeader(name, value) }
                addHeader("Content-Type", "application/json")
            }
            .build()

    val response = httpClient.newCall(request).execute()
    response.use {
        val body = it.body?.string().orEmpty()
        if (!it.isSuccessful) {
            throw SockudoException.InvalidOptions(
                "Presence $action request failed (${it.code}): $body",
            )
        }
        return JsonSupport.fromJsonElement(JsonSupport.decode(body)) as? Map<String, Any?>
            ?: throw SockudoException.InvalidOptions(
                "Presence $action endpoint returned invalid JSON",
            )
    }
}

private suspend fun SockudoClient.performVersionedMessagesRequest(
    endpoint: String,
    headers: Map<String, String>,
    channelName: String,
    action: String,
    params: Map<String, Any?>,
    timeout: Duration,
): Map<String, Any?> =
    withTimeout(timeout) {
        withContext(Dispatchers.IO) {
            val request =
                Request.Builder()
                    .url(endpoint)
                    .post(
                        JsonSupport.encode(
                            mapOf(
                                "channel" to channelName,
                                "params" to params,
                                "action" to action,
                            ),
                        ).toRequestBody("application/json".toMediaType()),
                    )
                    .apply {
                        headers.forEach { (name, value) -> addHeader(name, value) }
                        addHeader("Content-Type", "application/json")
                    }
                    .build()

            val response = httpClient.newCall(request).execute()
            response.use {
                val body = it.body?.string().orEmpty()
                if (!it.isSuccessful) {
                    throw SockudoException.InvalidOptions(
                        "Versioned message $action request failed (${it.code}): $body",
                    )
                }
                JsonSupport.fromJsonElement(JsonSupport.decode(body)) as? Map<String, Any?>
                    ?: throw SockudoException.InvalidOptions(
                        "Versioned message $action endpoint returned invalid JSON",
                    )
            }
        }
    }

private fun decodeChannelHistoryPage(
    payload: Map<String, Any?>,
    fetchNext: suspend (String) -> ChannelHistoryPage,
): ChannelHistoryPage {
    val items =
        (payload["items"] as? List<*>).orEmpty()
            .mapNotNull { it as? Map<String, Any?> }

    return ChannelHistoryPage(
        items = items,
        direction = payload["direction"] as? String ?: "oldest_first",
        limit = (payload["limit"] as? Number)?.toInt() ?: 0,
        hasMore = payload["has_more"] as? Boolean ?: false,
        nextCursor = payload["next_cursor"] as? String,
        bounds = payload["bounds"] as? Map<String, Any?> ?: emptyMap(),
        continuity = payload["continuity"] as? Map<String, Any?> ?: emptyMap(),
        fetchNext = fetchNext,
    )
}

private fun decodeMessageVersionsPage(
    payload: Map<String, Any?>,
    defaultChannel: String,
    fetchNext: suspend (String) -> MessageVersionsPage,
): MessageVersionsPage {
    val items =
        (payload["items"] as? List<*>).orEmpty()
            .mapNotNull { it as? Map<String, Any?> }

    return MessageVersionsPage(
        channel = payload["channel"] as? String ?: defaultChannel,
        items = items,
        direction = payload["direction"] as? String ?: "oldest_first",
        limit = (payload["limit"] as? Number)?.toInt() ?: 0,
        hasMore = payload["has_more"] as? Boolean ?: false,
        nextCursor = payload["next_cursor"] as? String,
        fetchNext = fetchNext,
    )
}

private fun decodeAnnotationEventsPage(
    payload: Map<String, Any?>,
    defaultChannel: String,
    defaultMessageSerial: String,
    fetchNext: suspend (String) -> AnnotationEventsPage,
): AnnotationEventsPage {
    val items =
        (payload["items"] as? List<*>).orEmpty()
            .mapNotNull { it as? Map<String, Any?> }

    return AnnotationEventsPage(
        channel = payload["channel"] as? String ?: defaultChannel,
        messageSerial = payload["messageSerial"] as? String ?: defaultMessageSerial,
        limit = (payload["limit"] as? Number)?.toInt() ?: 0,
        hasMore = payload["hasMore"] as? Boolean ?: false,
        nextCursor = payload["nextCursor"] as? String,
        items = items,
        fetchNext = fetchNext,
    )
}

private fun decodePresenceHistoryPage(
    payload: Map<String, Any?>,
    fetchNext: suspend (String) -> PresenceHistoryPage,
): PresenceHistoryPage {
    val items =
        (payload["items"] as? List<*>).orEmpty()
            .mapNotNull { it as? Map<String, Any?> }
            .map { item ->
                PresenceHistoryItem(
                    streamId = item["stream_id"] as? String ?: "",
                    serial = (item["serial"] as? Number)?.toLong() ?: 0L,
                    publishedAtMs = (item["published_at_ms"] as? Number)?.toLong() ?: 0L,
                    event = item["event"] as? String ?: "",
                    cause = item["cause"] as? String ?: "",
                    userId = item["user_id"] as? String ?: "",
                    connectionId = item["connection_id"] as? String,
                    deadNodeId = item["dead_node_id"] as? String,
                    payloadSizeBytes = (item["payload_size_bytes"] as? Number)?.toInt() ?: 0,
                    presenceEvent = item["presence_event"] as? Map<String, Any?> ?: emptyMap(),
                )
            }

    return PresenceHistoryPage(
        items = items,
        direction = payload["direction"] as? String ?: "oldest_first",
        limit = (payload["limit"] as? Number)?.toInt() ?: 0,
        hasMore = payload["has_more"] as? Boolean ?: false,
        nextCursor = payload["next_cursor"] as? String,
        bounds = decodePresenceHistoryBounds(payload["bounds"] as? Map<String, Any?>),
        continuity = decodePresenceHistoryContinuity(payload["continuity"] as? Map<String, Any?>),
        fetchNext = fetchNext,
    )
}

private fun decodePresenceSnapshot(payload: Map<String, Any?>): PresenceSnapshot {
    val members =
        (payload["members"] as? List<*>).orEmpty()
            .mapNotNull { it as? Map<String, Any?> }
            .map { member ->
                PresenceSnapshotMember(
                    userId = member["user_id"] as? String ?: "",
                    lastEvent = member["last_event"] as? String ?: "",
                    lastEventSerial = (member["last_event_serial"] as? Number)?.toLong() ?: 0L,
                    lastEventAtMs = (member["last_event_at_ms"] as? Number)?.toLong() ?: 0L,
                )
            }

    return PresenceSnapshot(
        channel = payload["channel"] as? String ?: "",
        members = members,
        memberCount = (payload["member_count"] as? Number)?.toInt() ?: 0,
        eventsReplayed = (payload["events_replayed"] as? Number)?.toLong() ?: 0L,
        snapshotSerial = (payload["snapshot_serial"] as? Number)?.toLong(),
        snapshotTimeMs = (payload["snapshot_time_ms"] as? Number)?.toLong(),
        continuity = decodePresenceHistoryContinuity(payload["continuity"] as? Map<String, Any?>),
    )
}

private fun decodePresenceHistoryBounds(payload: Map<String, Any?>?): PresenceHistoryBounds =
    PresenceHistoryBounds(
        startSerial = (payload?.get("start_serial") as? Number)?.toLong(),
        endSerial = (payload?.get("end_serial") as? Number)?.toLong(),
        startTimeMs = (payload?.get("start_time_ms") as? Number)?.toLong(),
        endTimeMs = (payload?.get("end_time_ms") as? Number)?.toLong(),
    )

private fun decodePresenceHistoryContinuity(payload: Map<String, Any?>?): PresenceHistoryContinuity =
    PresenceHistoryContinuity(
        streamId = payload?.get("stream_id") as? String,
        oldestAvailableSerial = (payload?.get("oldest_available_serial") as? Number)?.toLong(),
        newestAvailableSerial = (payload?.get("newest_available_serial") as? Number)?.toLong(),
        oldestAvailablePublishedAtMs = (payload?.get("oldest_available_published_at_ms") as? Number)?.toLong(),
        newestAvailablePublishedAtMs = (payload?.get("newest_available_published_at_ms") as? Number)?.toLong(),
        retainedEvents = (payload?.get("retained_events") as? Number)?.toLong() ?: 0L,
        retainedBytes = (payload?.get("retained_bytes") as? Number)?.toLong() ?: 0L,
        degraded = payload?.get("degraded") as? Boolean ?: false,
        complete = payload?.get("complete") as? Boolean ?: false,
        truncatedByRetention = payload?.get("truncated_by_retention") as? Boolean ?: false,
    )

private fun Long.milliseconds(): Duration = Duration.parse("${this}ms")
