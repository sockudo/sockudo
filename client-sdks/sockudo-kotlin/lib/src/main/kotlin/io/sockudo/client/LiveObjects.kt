package io.sockudo.client

import java.util.Base64
import java.util.IdentityHashMap
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArraySet
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.job
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeout

data class LiveCounter(val count: Number = 0)
data class LiveMap(val entries: Map<String, Any> = emptyMap())

private fun path(keys: List<String>) = keys.joinToString(".") { it.replace("\\", "\\\\").replace(".", "\\.").replace("*", "\\*") }

private fun leaf(value: Any): Map<String, Any> = when (value) {
    is ByteArray -> mapOf("bytes" to Base64.getEncoder().encodeToString(value))
    is String -> mapOf("string" to value)
    is Boolean -> mapOf("boolean" to value)
    is Number -> mapOf("number" to value)
    else -> mapOf("json" to JsonSupport.encode(value))
}

private fun Any?.field(key: String) = (this as? Map<*, *>)?.get(key)

internal fun applyObjectPatch(root: Any?, patch: List<*>): Map<*, *>? {
    val copies = IdentityHashMap<Any, MutableMap<Any?, Any?>>()
    fun copy(value: Any?): MutableMap<Any?, Any?>? {
        if (value !is Map<*, *>) return null
        copies[value]?.let { return it }
        val next = LinkedHashMap<Any?, Any?>(value)
        copies[next] = next
        return next
    }
    val next = copy(root) ?: return null
    for (change in patch) {
        val path = change.field("path") as? String ?: return null
        if (!path.startsWith('/')) return null
        val keys = path.drop(1).split('/').map { it.replace("~1", "/").replace("~0", "~") }
        var parent = next
        for (i in 0 until keys.lastIndex) {
            val child = copy(parent[keys[i]]) ?: return null
            parent[keys[i]] = child
            parent = child
        }
        val key = keys.last()
        when (change.field("op")) {
            "remove" -> if (parent.remove(key) == null) return null
            "add", "replace" -> {
                if (change.field("op") == "replace" && key !in parent) return null
                parent[key] = change.field("value") ?: return null
            }
            else -> return null
        }
    }
    return next.takeIf { it.field("map").field("entries") is Map<*, *> }
}

private fun compact(node: Any?): Any? {
    val entries = node.field("map").field("entries") as? Map<*, *>
    if (entries != null) return entries.entries.associate { it.key.toString() to compact(it.value.field("data")) }
    (node.field("json") as? String)?.let { return JsonSupport.fromJsonElement(JsonSupport.decode(it)) }
    (node.field("bytes") as? String)?.let { return Base64.getDecoder().decode(it) }
    return node.field("counter").field("data").field("number")
        ?: node.field("boolean") ?: node.field("number") ?: node.field("string")
}

class BatchContext internal constructor(
    private val keys: List<String>,
    private val ops: MutableList<Map<String, Any>>,
) {
    fun get(key: String) = BatchContext(keys + key, ops)

    private fun add(action: String, data: Map<String, Any>) {
        val target = if (keys.isEmpty()) "objectId" to "root" else "path" to path(keys)
        ops += mapOf(target, action to data)
    }

    fun set(key: String, value: Any) {
        val child = get(key)
        when (value) {
            is LiveCounter -> child.add("counterCreate", mapOf("count" to value.count))
            is LiveMap -> {
                child.add("mapCreate", mapOf("semantics" to 0))
                value.entries.forEach { (k, v) -> child.set(k, v) }
            }
            else -> add("mapSet", mapOf("key" to key, "value" to leaf(value)))
        }
    }

    fun remove(key: String) = add("mapRemove", mapOf("key" to key))
    fun increment(amount: Number = 1) = add("counterInc", mapOf("number" to amount))
    fun decrement(amount: Number = 1) = increment(-amount.toDouble())
}

class PathObject internal constructor(
    private val owner: RealtimeObject,
    private val keys: List<String> = emptyList(),
) {
    fun path() = path(keys)
    fun get(key: String) = PathObject(owner, keys + key)
    private fun resolve(node: Any?) = keys.fold(node) { item, key ->
        item.field("map").field("entries").field(key).field("data")
    }
    fun value(): Any? = resolve(owner.root).takeIf { it.field("map") == null }?.let(::compact)
    fun compact(): Any? = compact(resolve(owner.root))
    fun size() = (resolve(owner.root).field("map").field("entries") as? Map<*, *>)?.size
    fun subscribe(listener: (PathObject) -> Unit): () -> Unit = owner.watch { previous ->
        if (resolve(previous) != resolve(owner.root)) listener(this)
    }

    suspend fun batch(write: BatchContext.() -> Unit) {
        val ops = mutableListOf<Map<String, Any>>()
        BatchContext(keys, ops).write()
        if (ops.isNotEmpty()) owner.publish(ops)
    }

    suspend fun set(key: String, value: Any) = batch { set(key, value) }
    suspend fun remove(key: String) = batch { remove(key) }
    suspend fun increment(amount: Number = 1) = batch { increment(amount) }
    suspend fun decrement(amount: Number = 1) = batch { decrement(amount) }
}

enum class ObjectSyncState { INITIALIZED, SYNCING, SYNCED, DISCONNECTED }

class RealtimeObject internal constructor(private val channel: SockudoChannel) {
    private class PendingRequest(val job: Job) {
        val response = CompletableDeferred<Any?>()
    }

    private val listeners = CopyOnWriteArraySet<(Any?) -> Unit>()
    private val pending = ConcurrentHashMap<String, PendingRequest>()
    private val serial = MutableStateFlow(-1L)
    private val sync = Mutex()
    private val status = MutableStateFlow(ObjectSyncState.INITIALIZED)
    val state = status.asStateFlow()
    private val deleted = CopyOnWriteArraySet<(String) -> Unit>()

    fun onDeleted(listener: (String) -> Unit): () -> Unit {
        deleted.add(listener)
        return { deleted.remove(listener) }
    }

    @Volatile
    internal var root: Any? = null
        private set

    init {
        channel.bind("sockudo:object") { frame, _ -> update(frame) }
        channel.bind("sockudo:object_sync") { frame, _ ->
            update(frame)
            receive(frame)
        }
        channel.bind("sockudo:object_ack") { frame, _ -> receive(frame) }
        channel.bind("sockudo:subscription_succeeded") { _, _ ->
            if (serial.value >= 0) {
                root = null
                serial.value = -1
                recover()
            }
        }
    }

    private fun recover() {
        if (status.value == ObjectSyncState.SYNCING) return
        status.value = ObjectSyncState.SYNCING
        channel.client.launchSubscription {
            try {
                get()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                channel.dispatcher.emit("sockudo:object_error", e)
            }
        }
    }

    internal fun disconnect() {
        root = null
        status.value = ObjectSyncState.DISCONNECTED
        // Cancel only the request's timeout scope, including waits for attach or a post-ack update.
        pending.values.forEach { it.job.cancel(CancellationException("Channel disconnected")) }
    }

    internal fun watch(listener: (Any?) -> Unit): () -> Unit {
        listeners.add(listener)
        return { listeners.remove(listener) }
    }

    private fun receive(frame: Any?) {
        val id = frame.field("requestId") as? String ?: return
        val response = pending[id]?.response ?: return
        val error = frame.field("error")
        if (error == null) response.complete(frame)
        else response.completeExceptionally(IllegalStateException(error.field("message").toString()))
    }

    private fun update(frame: Any?) {
        if (!channel.isSubscribed || channel.client.channel(channel.name) !== channel) return
        val next = frame.field("serial").toString().toLongOrNull() ?: return
        if (serial.value >= next) return
        val before = root
        val patch = frame.field("patch") as? List<*>
        root = if (patch != null) {
            if (frame.field("baseSerial").toString().toLongOrNull() != serial.value) return recover()
            applyObjectPatch(before, patch) ?: return recover()
        } else frame.field("value") ?: return
        serial.value = next
        status.value = ObjectSyncState.SYNCED
        (frame.field("deleted") as? List<*>)?.forEach { id ->
            if (id is String && id != "root") deleted.forEach { it(id) }
        }
        listeners.forEach { it(before) }
    }

    suspend fun get(): PathObject = sync.withLock {
        check(channel.client.channel(channel.name) === channel) { "Channel disconnected" }
        if (root == null || state.value != ObjectSyncState.SYNCED) {
            status.value = ObjectSyncState.SYNCING
            try {
                request(null)
                check(root != null) { "Invalid object sync response" }
            } finally {
                status.compareAndSet(ObjectSyncState.SYNCING, ObjectSyncState.DISCONNECTED)
            }
        }
        PathObject(this)
    }

    suspend fun publish(operations: List<Map<String, Any>>): Any? = request(operations)

    private suspend fun request(ops: List<Map<String, Any>>?): Any? = withTimeout(15_000L) {
        check(channel.client.options.protocolVersion == 2 && !channel.name.startsWith("private-encrypted-")) {
            "LiveObjects requires an unencrypted Protocol V2 channel"
        }
        check(pending.size < 256) { "Too many pending object requests" }
        val id = UUID.randomUUID().toString()
        val request = PendingRequest(coroutineContext.job)
        pending[id] = request
        try {
            check(channel.client.channel(channel.name) === channel) { "Channel disconnected" }
            if (!channel.isSubscribed) {
                val ready = CompletableDeferred<Unit>()
                val token = channel.bind("sockudo:subscription_succeeded") { _, _ -> ready.complete(Unit) }
                try {
                    if (!channel.isSubscribed) ready.await()
                } finally {
                    channel.unbind(token = token)
                }
            }
            ensureActive()
            check(channel.isSubscribed && channel.client.channel(channel.name) === channel) { "Channel disconnected" }
            val body = mutableMapOf<String, Any>("requestId" to id)
            if (ops != null) body["operations"] = ops else body["delta"] = true
            val event = if (ops == null) "sockudo:object_sync" else "sockudo:object"
            check(channel.client.sendEvent(event, body, channel.name)) { "Object request was not sent" }
            val frame = request.response.await()
            val expected = frame.field("serial").toString().toLongOrNull()
            if (expected != null && root != null) serial.first { it >= expected }
            frame
        } finally {
            pending.remove(id)
        }
    }
}
