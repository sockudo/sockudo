package io.sockudo.client

import com.iwebpp.crypto.TweetNaclFast
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import java.util.Base64
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

internal sealed interface SubscriptionState {
    data object Unsubscribed : SubscriptionState

    data class Authorizing(
        val attemptId: Long,
        val socketId: String,
        val job: Job,
    ) : SubscriptionState

    data class Subscribing(
        val cancelled: Boolean = false,
    ) : SubscriptionState

    data object Subscribed : SubscriptionState
}

open class SockudoChannel internal constructor(
    val name: String,
    internal val client: SockudoClient,
) {
    private val objects = lazy { RealtimeObject(this) }
    val liveObject: RealtimeObject get() = objects.value
    val `object`: RealtimeObject get() = liveObject
    internal val dispatcher = EventDispatcher { event, _ ->
        SockudoLogger.debug("No callbacks on $name for $event")
    }
    internal val listeners =
        CopyOnWriteArrayList<Pair<EventBindingToken, SockudoChannelEventListener>>()

    @Volatile
    internal var subscriptionState: SubscriptionState = SubscriptionState.Unsubscribed
        private set

    val isSubscribed: Boolean
        get() = subscriptionState is SubscriptionState.Subscribed

    val subscriptionPending: Boolean
        get() =
            when (subscriptionState) {
                is SubscriptionState.Authorizing, is SubscriptionState.Subscribing -> true
                SubscriptionState.Unsubscribed, SubscriptionState.Subscribed -> false
            }

    val subscriptionCancelled: Boolean
        get() = (subscriptionState as? SubscriptionState.Subscribing)?.cancelled == true

    internal val subscribeSent: Boolean
        get() = subscriptionState is SubscriptionState.Subscribing

    @Volatile
    var subscriptionCount: Int? = null
        internal set
    var filter: FilterNode? = null
    var deltaSettings: ChannelDeltaSettings? = null
    var eventsFilter: List<String>? = null
    var expressionFilter: SubscriptionExpression? = null
    var rewind: SubscriptionRewind? = null
    var annotationSubscribe: Boolean = false
    @Volatile
    var attachSerial: Long? = null
        internal set

    private var nextSubscriptionAttemptId: Long = 0L

    fun on(eventName: String, callback: (Any?, EventMetadata?) -> Unit): EventBindingToken =
        dispatcher.bind(eventName, callback)

    fun bind(eventName: String, callback: (Any?, EventMetadata?) -> Unit): EventBindingToken = on(eventName, callback)

    fun onGlobal(callback: (String, Any?) -> Unit): EventBindingToken = dispatcher.bindGlobal(callback)

    fun bindGlobal(callback: (String, Any?) -> Unit): EventBindingToken = onGlobal(callback)

    fun bindChannelListener(listener: SockudoChannelEventListener): EventBindingToken {
        val token = EventBindingToken()
        listeners += token to listener
        return token
    }

    fun unbindChannelListener(token: EventBindingToken) {
        listeners.removeIf { it.first == token }
    }

    fun off(eventName: String? = null, token: EventBindingToken? = null) {
        dispatcher.unbind(eventName, token)
    }

    fun unbind(eventName: String? = null, token: EventBindingToken? = null) = off(eventName, token)

    fun unbindAll() {
        dispatcher.unbind()
    }

    open fun trigger(event: String, data: Any): Boolean {
        require(event.startsWith("client-")) {
            throw SockudoException.BadEventName("Event '$event' does not start with 'client-'")
        }
        if (!isSubscribed) {
            SockudoLogger.warn("Client event triggered before channel subscription succeeded")
        }
        return client.sendEvent(event, data, name)
    }

    internal open suspend fun authorize(socketId: String): ChannelAuthorizationData =
        ChannelAuthorizationData(auth = "")

    protected open fun onAuthorized(auth: ChannelAuthorizationData): ChannelAuthorizationData = auth

    internal fun subscribeIfPossible() {
        when (val state = subscriptionState) {
            is SubscriptionState.Subscribing -> {
                if (state.cancelled) {
                    subscriptionState = SubscriptionState.Subscribing(cancelled = false)
                }
            }

            SubscriptionState.Unsubscribed -> {
                if (client.connectionState != ConnectionState.CONNECTED) {
                    return
                }
                val targetSocketId = client.socketId?.takeIf { it.isNotBlank() } ?: return
                val attemptId = ++nextSubscriptionAttemptId
                val job =
                    client.launchSubscription(start = CoroutineStart.LAZY) {
                        subscribe(attemptId, targetSocketId)
                    }
                subscriptionState =
                    SubscriptionState.Authorizing(
                        attemptId = attemptId,
                        socketId = targetSocketId,
                        job = job,
                    )
                job.start()
            }

            is SubscriptionState.Authorizing, SubscriptionState.Subscribed -> Unit
        }
    }

    internal fun cancelAuthorizingSubscription() {
        val state = subscriptionState as? SubscriptionState.Authorizing ?: return
        subscriptionState = SubscriptionState.Unsubscribed
        state.job.cancel()
    }

    internal fun markSubscribingCancelled() {
        if (subscriptionState is SubscriptionState.Subscribing) {
            subscriptionState = SubscriptionState.Subscribing(cancelled = true)
        }
    }

    internal fun completeCancelledSubscription() {
        subscriptionState = SubscriptionState.Unsubscribed
        unsubscribe()
    }

    internal fun markSubscriptionSucceededQuietly() {
        val previous = subscriptionState
        subscriptionState = SubscriptionState.Subscribed
        if (previous is SubscriptionState.Authorizing) {
            previous.job.cancel()
        }
    }

    protected fun markSubscriptionSucceeded() {
        markSubscriptionSucceededQuietly()
    }

    private fun isCurrentAuthorizingAttempt(attemptId: Long, targetSocketId: String): Boolean {
        val current = subscriptionState as? SubscriptionState.Authorizing ?: return false
        return current.attemptId == attemptId && current.socketId == targetSocketId
    }

    private suspend fun subscribe(attemptId: Long, targetSocketId: String) {
        if (!isCurrentAuthorizingAttempt(attemptId, targetSocketId)) {
            return
        }

        try {
            val auth = authorize(targetSocketId)
            if (!isCurrentAuthorizingAttempt(attemptId, targetSocketId)) {
                return
            }
            if (
                client.connectionState != ConnectionState.CONNECTED ||
                client.socketId != targetSocketId ||
                client.channel(name) !== this
            ) {
                subscriptionState = SubscriptionState.Unsubscribed
                return
            }

            val committedAuth = onAuthorized(auth)
            val payload = buildSubscribePayload(committedAuth)
            subscriptionState = SubscriptionState.Subscribing(cancelled = false)
            val sent = client.sendEvent(client.p.event("subscribe"), payload, null)
            if (!sent && subscriptionState is SubscriptionState.Subscribing) {
                subscriptionState = SubscriptionState.Unsubscribed
            }
        } catch (error: Exception) {
            if (error is CancellationException && !currentCoroutineContext().isActive) {
                if (isCurrentAuthorizingAttempt(attemptId, targetSocketId)) {
                    subscriptionState = SubscriptionState.Unsubscribed
                }
                throw error
            }
            if (!isCurrentAuthorizingAttempt(attemptId, targetSocketId)) {
                return
            }
            subscriptionState = SubscriptionState.Unsubscribed
            if (client.socketId != targetSocketId || client.connectionState != ConnectionState.CONNECTED) {
                return
            }
            val message = error.message ?: "Unknown auth error"
            dispatcher.emit(
                client.p.event("subscription_error"),
                mapOf(
                    "type" to "AuthError",
                    "error" to message,
                ),
            )
            listeners.forEach { (_, listener) ->
                listener.onAuthenticationFailure(this, SockudoAuthError(message = message, cause = error))
            }
        }
    }

    private fun buildSubscribePayload(committedAuth: ChannelAuthorizationData): Map<String, Any?> {
        val payload = linkedMapOf<String, Any?>(
            "auth" to committedAuth.auth,
            "channel" to name,
        )
        committedAuth.channelData?.let { payload["channel_data"] = it }
        if (eventsFilter != null || expressionFilter != null) {
            payload["filter"] =
                linkedMapOf<String, Any?>().apply {
                    eventsFilter?.let { put("events", it) }
                    filter?.let { put("tags", JsonSupport.fromJsonElement(JsonSupport.toJsonElement(it))) }
                    expressionFilter?.let { put("expression", it.subscriptionValue()) }
                }
        } else {
            filter?.let { payload["tags_filter"] = JsonSupport.fromJsonElement(JsonSupport.toJsonElement(it)) }
        }
        deltaSettings?.let { payload["delta"] = it.subscriptionValue() }
        rewind?.let { payload["rewind"] = it.subscriptionValue() }
        if (annotationSubscribe) {
            payload["modes"] = listOf("SUBSCRIBE", "ANNOTATION_SUBSCRIBE")
        }
        return payload
    }

    suspend fun channelHistory(params: ChannelHistoryParams = ChannelHistoryParams()): ChannelHistoryPage =
        client.fetchChannelHistory(name, params)

    suspend fun getMessage(messageSerial: String): Map<String, Any?> =
        client.fetchLatestMessage(name, messageSerial)

    suspend fun getMessageVersions(
        messageSerial: String,
        params: MessageVersionsParams = MessageVersionsParams(),
    ): MessageVersionsPage = client.fetchMessageVersions(name, messageSerial, params)

    suspend fun publishAnnotation(
        messageSerial: String,
        annotation: PublishAnnotationRequest,
    ): PublishAnnotationResponse = client.publishAnnotation(name, messageSerial, annotation)

    suspend fun deleteAnnotation(
        messageSerial: String,
        annotationSerial: String,
        socketId: String? = null,
    ): DeleteAnnotationResponse = client.deleteAnnotation(name, messageSerial, annotationSerial, socketId)

    suspend fun listAnnotations(
        messageSerial: String,
        params: AnnotationEventsParams = AnnotationEventsParams(),
    ): AnnotationEventsPage = client.listAnnotations(name, messageSerial, params)

    suspend fun createMessage(
        request: VersionedMessageCreateRequest,
        timeout: Duration = 10.seconds,
    ): VersionedMessageCreateAck = client.createVersionedMessage(name, request, timeout)

    suspend fun createMessage(
        eventName: String,
        data: Any?,
        extras: MessageExtras? = null,
        socketId: String? = null,
        idempotencyKey: String? = null,
        timeout: Duration = 10.seconds,
    ): VersionedMessageCreateAck =
        createMessage(
            VersionedMessageCreateRequest(
                eventName = eventName,
                data = data,
                extras = extras,
                socketId = socketId,
                idempotencyKey = idempotencyKey,
            ),
            timeout,
        )

    suspend fun appendMessage(
        request: VersionedMessageAppendRequest,
        timeout: Duration = 10.seconds,
    ): VersionedMessageAppendAck = client.appendVersionedMessage(name, request, timeout)

    suspend fun appendMessage(
        messageSerial: String,
        data: Any?,
        extras: MessageExtras? = null,
        socketId: String? = null,
        idempotencyKey: String? = null,
        expectedVersionSerial: String? = null,
        timeout: Duration = 10.seconds,
    ): VersionedMessageAppendAck =
        appendMessage(
            VersionedMessageAppendRequest(
                messageSerial = messageSerial,
                data = data,
                extras = extras,
                socketId = socketId,
                idempotencyKey = idempotencyKey,
                expectedVersionSerial = expectedVersionSerial,
            ),
            timeout,
        )

    suspend fun updateMessage(
        request: VersionedMessageUpdateRequest,
        timeout: Duration = 10.seconds,
    ): VersionedMessageUpdateAck = client.updateVersionedMessage(name, request, timeout)

    suspend fun updateMessage(
        messageSerial: String,
        data: Any?,
        extras: MessageExtras? = null,
        socketId: String? = null,
        idempotencyKey: String? = null,
        expectedVersionSerial: String? = null,
        timeout: Duration = 10.seconds,
    ): VersionedMessageUpdateAck =
        updateMessage(
            VersionedMessageUpdateRequest(
                messageSerial = messageSerial,
                data = data,
                extras = extras,
                socketId = socketId,
                idempotencyKey = idempotencyKey,
                expectedVersionSerial = expectedVersionSerial,
            ),
            timeout,
        )

    suspend fun deleteMessage(
        request: VersionedMessageDeleteRequest,
        timeout: Duration = 10.seconds,
    ): VersionedMessageDeleteAck = client.deleteVersionedMessage(name, request, timeout)

    suspend fun deleteMessage(
        messageSerial: String,
        data: Any? = null,
        extras: MessageExtras? = null,
        socketId: String? = null,
        idempotencyKey: String? = null,
        expectedVersionSerial: String? = null,
        timeout: Duration = 10.seconds,
    ): VersionedMessageDeleteAck =
        deleteMessage(
            VersionedMessageDeleteRequest(
                messageSerial = messageSerial,
                data = data,
                extras = extras,
                socketId = socketId,
                idempotencyKey = idempotencyKey,
                expectedVersionSerial = expectedVersionSerial,
            ),
            timeout,
        )

    internal open fun unsubscribe() {
        val previous = subscriptionState
        subscriptionState = SubscriptionState.Unsubscribed
        if (previous is SubscriptionState.Authorizing) {
            previous.job.cancel()
        }
        client.sendEvent(client.p.event("unsubscribe"), mapOf("channel" to name), null)
    }

    internal fun disconnectLiveObjects() {
        if (objects.isInitialized()) liveObject.disconnect()
    }

    internal open fun disconnect() {
        val previous = subscriptionState
        subscriptionState = SubscriptionState.Unsubscribed
        when (previous) {
            is SubscriptionState.Authorizing -> previous.job.cancel()
            is SubscriptionState.Subscribing -> {
                if (previous.cancelled) {
                    client.removeChannelIfPresent(name, this)
                }
            }
            SubscriptionState.Unsubscribed, SubscriptionState.Subscribed -> Unit
        }
        disconnectLiveObjects()
    }

    internal fun prepareSubscriptionError(
        error: SockudoError,
        isAuthFailure: Boolean,
    ): (() -> Unit)? {
        val state = subscriptionState as? SubscriptionState.Subscribing ?: return null
        subscriptionState = SubscriptionState.Unsubscribed
        if (state.cancelled || client.channel(name) !== this) {
            client.removeChannelIfPresent(name, this)
            return null
        }
        return {
            dispatcher.emit(
                client.p.event("subscription_error"),
                buildMap {
                    put("type", if (isAuthFailure) "AuthError" else "ChannelError")
                    put("error", error.message)
                    error.code?.let { put("code", it) }
                },
            )
            listeners.forEach { (_, listener) ->
                listener.onError(this, error)
                if (isAuthFailure) {
                    listener.onAuthenticationFailure(
                        this,
                        SockudoAuthError(message = error.message, cause = error.cause),
                    )
                }
            }
        }
    }

    internal open fun handle(event: SockudoEvent) {
        val p = client.p
        when {
            event.event == p.internal_("subscription_succeeded") -> {
                val wasCancelled = subscriptionCancelled
                markSubscriptionSucceeded()
                if (wasCancelled) {
                    client.unsubscribe(name)
                } else {
                    attachSerial = parseAttachSerial(event.data)
                    dispatcher.emit(p.event("subscription_succeeded"), event.data)
                    listeners.forEach { (_, listener) -> listener.onSubscriptionSucceeded(this) }
                }
            }

            event.event == p.internal_("subscription_count") -> {
                subscriptionCount = (event.data as? Map<*, *>)?.get("subscription_count") as? Int
                dispatcher.emit(p.event("subscription_count"), event.data)
            }

            event.event == p.internal_("message") -> {
                val data = event.data as? Map<*, *>
                if (data?.get("action") == "message.summary") {
                    dispatcher.emit("message.summary", event.data)
                }
            }

            event.event == p.internal_("annotation") -> {
                val data = event.data as? Map<*, *>
                val action = data?.get("action") as? String
                if (action != null) {
                    dispatcher.emit(action, event.data)
                }
            }

            else -> {
                dispatcher.emit(event.event, event.data, EventMetadata(userId = event.userId))
                listeners.forEach { (_, listener) -> listener.onEvent(this, event) }
            }
        }
    }
}

open class PrivateChannel internal constructor(
    name: String,
    client: SockudoClient,
) : SockudoChannel(name, client) {
    override suspend fun authorize(socketId: String): ChannelAuthorizationData {
        val result = client.config.channelAuthorizer.authorize(ChannelAuthorizationRequest(socketId, name))
        if (result.auth.isBlank()) {
            throw SockudoException.AuthFailure(null, "Empty auth token returned for channel '$name'")
        }
        return result
    }
}

class PresenceMembers {
    private val lock = Any()
    private val members = linkedMapOf<String, Any?>()

    @Volatile
    var count: Int = 0
        internal set
    @Volatile
    var myId: String? = null
        internal set
    @Volatile
    var me: PresenceMember? = null
        internal set

    fun member(id: String): PresenceMember? =
        synchronized(lock) {
            if (members.containsKey(id)) PresenceMember(id, members[id]) else null
        }

    fun forEach(body: (PresenceMember) -> Unit) {
        val snapshot = synchronized(lock) { members.entries.map { (id, info) -> PresenceMember(id, info) } }
        snapshot.forEach(body)
    }

    internal fun rememberMyId(id: String) {
        synchronized(lock) {
            myId = id
        }
    }

    internal fun applySubscriptionData(data: Map<String, Any?>) {
        val presence = data["presence"] as? Map<*, *>
        val hash =
            (presence?.get("hash") as? Map<*, *>)?.entries?.associate { it.key.toString() to it.value } ?: emptyMap()
        synchronized(lock) {
            members.clear()
            members.putAll(hash)
            count = (presence?.get("count") as? Number)?.toInt() ?: hash.size
            me = myId?.let { id -> if (members.containsKey(id)) PresenceMember(id, members[id]) else null }
        }
    }

    internal fun add(data: Map<String, Any?>): PresenceMember? {
        val userId = data["user_id"] as? String ?: return null
        val info = data["user_info"]
        synchronized(lock) {
            if (!members.containsKey(userId)) {
                count += 1
            }
            members[userId] = info
        }
        return PresenceMember(userId, info)
    }

    internal fun update(data: Map<String, Any?>): PresenceMember? {
        val userId = data["user_id"] as? String ?: return null
        val info = data["user_info"]
        synchronized(lock) {
            if (!members.containsKey(userId)) {
                return null
            }
            members[userId] = info
            if (myId == userId) {
                me = PresenceMember(userId, info)
            }
        }
        return PresenceMember(userId, info)
    }

    internal fun remove(data: Map<String, Any?>): PresenceMember? {
        val userId = data["user_id"] as? String ?: return null
        val info =
            synchronized(lock) {
                if (!members.containsKey(userId)) {
                    return null
                }
                val removed = members.remove(userId)
                count = maxOf(0, count - 1)
                removed
            }
        return PresenceMember(userId, info)
    }

    internal fun reset() {
        synchronized(lock) {
            members.clear()
            count = 0
            myId = null
            me = null
        }
    }
}

class PresenceChannel internal constructor(
    name: String,
    client: SockudoClient,
) : PrivateChannel(name, client) {
    val members = PresenceMembers()

    fun update(data: Any): Boolean {
        if (client.p.version < 2) {
            throw SockudoException.UnsupportedFeature("Presence member updates require Protocol V2.")
        }
        return client.sendEvent(client.p.event("presence_update"), data, name)
    }

    override suspend fun authorize(socketId: String): ChannelAuthorizationData {
        val response = super.authorize(socketId)
        extractUserId(response)
            ?: throw SockudoException.AuthFailure(
                null,
                "Invalid auth response for presence channel '$name'",
            )
        return response
    }

    override fun onAuthorized(auth: ChannelAuthorizationData): ChannelAuthorizationData {
        extractUserId(auth)?.let { members.rememberMyId(it) }
        return auth
    }

    private fun extractUserId(auth: ChannelAuthorizationData): String? {
        val channelData = auth.channelData
        if (channelData != null) {
            val parsed = JsonSupport.fromJsonElement(JsonSupport.decode(channelData)) as? Map<*, *>
            val userId = parsed?.get("user_id") as? String
            if (userId != null) {
                return userId
            }
        }
        return client.user.userId
    }

    override fun handle(event: SockudoEvent) {
        val p = client.p
        when {
            event.event == p.internal_("subscription_succeeded") -> {
                val wasCancelled = subscriptionCancelled
                markSubscriptionSucceeded()
                if (wasCancelled) {
                    client.unsubscribe(name)
                } else {
                    val payload = event.data as? Map<String, Any?> ?: emptyMap()
                    attachSerial = parseAttachSerial(payload)
                    members.applySubscriptionData(payload)
                    dispatcher.emit(p.event("subscription_succeeded"), members)
                    listeners.forEach { (_, listener) -> listener.onSubscriptionSucceeded(this) }
                }
            }

            event.event == p.internal_("subscription_count") -> super.handle(event)
            event.event == p.internal_("member_added") -> {
                val payload = event.data as? Map<String, Any?> ?: return
                members.add(payload)?.let { dispatcher.emit(p.event("member_added"), it) }
            }

            event.event == p.internal_("member_removed") -> {
                val payload = event.data as? Map<String, Any?> ?: return
                members.remove(payload)?.let { dispatcher.emit(p.event("member_removed"), it) }
            }

            event.event == p.internal_("presence_update") -> {
                val payload = event.data as? Map<String, Any?> ?: return
                members.update(payload)?.let { dispatcher.emit(p.event("presence_update"), it) }
            }

            else -> {
                dispatcher.emit(event.event, event.data, EventMetadata(userId = event.userId))
            }
        }
    }

    override fun disconnect() {
        members.reset()
        super.disconnect()
    }

    suspend fun history(params: PresenceHistoryParams = PresenceHistoryParams()): PresenceHistoryPage =
        client.fetchPresenceHistory(name, params)

    suspend fun snapshot(params: PresenceSnapshotParams = PresenceSnapshotParams()): PresenceSnapshot =
        client.fetchPresenceSnapshot(name, params)
}

class EncryptedChannel internal constructor(
    name: String,
    client: SockudoClient,
) : PrivateChannel(name, client) {
    private var sharedSecret: ByteArray? = null

    override suspend fun authorize(socketId: String): ChannelAuthorizationData {
        val response = super.authorize(socketId)
        val secret = response.sharedSecret
            ?: throw SockudoException.AuthFailure(
                null,
                "No shared_secret key in auth payload for encrypted channel: $name",
            )
        // Validate base64 before committing in onAuthorized() after the stale-attempt check passes.
        Base64.getDecoder().decode(secret)
        return response
    }

    override fun onAuthorized(auth: ChannelAuthorizationData): ChannelAuthorizationData {
        val secret = auth.sharedSecret
        if (secret != null) {
            sharedSecret = Base64.getDecoder().decode(secret)
        }
        return auth.copy(sharedSecret = null)
    }

    override fun trigger(event: String, data: Any): Boolean {
        throw SockudoException.UnsupportedFeature(
            "Client events are not currently supported for encrypted channels",
        )
    }

    internal override fun handle(event: SockudoEvent) {
        if (client.p.isInternalEvent(event.event) || client.p.isPlatformEvent(event.event)) {
            super.handle(event)
            return
        }

        val secret = sharedSecret
        if (secret == null) {
            SockudoLogger.debug("Received encrypted event before key has been retrieved from the auth endpoint")
            return
        }

        val payload = event.data as? Map<*, *> ?: run {
            SockudoLogger.error("Unexpected format for encrypted event on $name")
            return
        }
        val cipherText = (payload["ciphertext"] as? String)?.let(Base64.getDecoder()::decode)
        val nonce = (payload["nonce"] as? String)?.let(Base64.getDecoder()::decode)
        if (cipherText == null || nonce == null) {
            SockudoLogger.error("Unexpected format for encrypted event on $name")
            return
        }
        if (cipherText.size < TweetNaclFast.SecretBox.overheadLength) {
            SockudoLogger.error("Expected encrypted event ciphertext length to be ${TweetNaclFast.SecretBox.overheadLength}, got: ${cipherText.size}")
            return
        }
        if (nonce.size < TweetNaclFast.SecretBox.nonceLength) {
            SockudoLogger.error("Expected encrypted event nonce length to be ${TweetNaclFast.SecretBox.nonceLength}, got: ${nonce.size}")
            return
        }

        val box = TweetNaclFast.SecretBox(secret)
        var bytes = box.open(cipherText, nonce)
        if (bytes == null) {
            SockudoLogger.debug("Failed to decrypt an event. Fetching a new key from the auth endpoint...")
            val targetSocketId = client.socketId?.takeIf { it.isNotBlank() } ?: return
            client.launchSubscription {
                runCatching { authorize(targetSocketId) }
                    .onSuccess { refreshedAuth ->
                        if (
                            client.socketId != targetSocketId ||
                            client.channel(name) !== this@EncryptedChannel ||
                            !isSubscribed
                        ) {
                            return@onSuccess
                        }
                        onAuthorized(refreshedAuth)
                        val refreshedSecret = sharedSecret ?: return@onSuccess
                        bytes = TweetNaclFast.SecretBox(refreshedSecret).open(cipherText, nonce)
                        if (bytes == null) {
                            SockudoLogger.error("Failed to decrypt event with new key. Dropping encrypted event")
                            return@onSuccess
                        }
                        emitDecrypted(event.event, bytes)
                    }.onFailure {
                        SockudoLogger.error("Failed to fetch new encryption key: ${it.message}")
                    }
            }
            return
        }

        emitDecrypted(event.event, bytes)
    }

    private fun emitDecrypted(eventName: String, bytes: ByteArray) {
        val raw = bytes.decodeToString()
        val payload = runCatching { JsonSupport.fromJsonElement(JsonSupport.decode(raw)) }.getOrElse { raw }
        dispatcher.emit(eventName, payload)
    }
}

private fun parseAttachSerial(data: Any?): Long? =
    (data as? Map<*, *>)?.let { payload ->
        parseSockudoLong(payload["attach_serial"]) ?: parseSockudoLong(payload["attachSerial"])
    }
