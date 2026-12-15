package io.sockudo.client

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.math.floor

data class EventMetadata(val userId: String? = null)

data class EventBindingToken internal constructor(
    internal val id: String = UUID.randomUUID().toString(),
)

sealed class SockudoException(message: String, cause: Throwable? = null) : RuntimeException(message, cause) {
    data object InvalidAppKey : SockudoException("You must pass your app key when you instantiate SockudoClient.")
    class InvalidOptions(message: String) : SockudoException(message)
    class UnsupportedFeature(message: String) : SockudoException(message)
    class BadEventName(message: String) : SockudoException(message)
    class BadChannelName(message: String) : SockudoException(message)
    class MessageParseError(message: String) : SockudoException(message)
    class AuthFailure(val statusCode: Int?, message: String) : SockudoException(message)
    data object InvalidHandshake : SockudoException("Invalid handshake")
    class DecryptionFailure(message: String) : SockudoException(message)
    class DeltaFailure(message: String) : SockudoException(message)
    class InvalidUrl(message: String) : SockudoException(message)
    data object ConnectionUnavailable : SockudoException("Connection unavailable")
}

object JsonSupport {
    val json: Json =
        Json {
            ignoreUnknownKeys = true
            isLenient = true
        }

    fun encode(value: Any?): String = json.encodeToString(JsonElement.serializer(), toJsonElement(value))

    fun decode(text: String): JsonElement = json.parseToJsonElement(text)

    fun toJsonElement(value: Any?): JsonElement =
        when (value) {
            null -> JsonNull
            is JsonElement -> value
            is String -> JsonPrimitive(value)
            is Number -> JsonPrimitive(value)
            is Boolean -> JsonPrimitive(value)
            is Map<*, *> ->
                JsonObject(
                    value.entries.associate { (key, entryValue) ->
                        key.toString() to toJsonElement(entryValue)
                    },
                )

            is Iterable<*> -> JsonArray(value.map(::toJsonElement))
            is Array<*> -> JsonArray(value.map(::toJsonElement))
            is AuthValue -> JsonPrimitive(value.stringValue)
            else -> JsonPrimitive(value.toString())
        }

    fun fromJsonElement(value: JsonElement): Any? =
        when (value) {
            JsonNull -> null
            is JsonObject -> value.mapValues { fromJsonElement(it.value) }
            is JsonArray -> value.map(::fromJsonElement)
            is JsonPrimitive ->
                when {
                    value.isString -> value.content
                    value.content == "true" || value.content == "false" -> value.content.toBoolean()
                    value.content.toLongOrNull() != null -> value.content.toLong()
                    value.content.toDoubleOrNull() != null -> value.content.toDouble()
                    else -> value.content
                }
        }
}

private val INTEGER_STRING = Regex("^-?\\d+$")
private const val MAX_SAFE_INTEGER_DOUBLE = 9_007_199_254_740_991.0

internal fun parseSockudoLong(value: Any?): Long? =
    when (value) {
        is Long -> value
        is Int -> value.toLong()
        is Short -> value.toLong()
        is Byte -> value.toLong()
        is String -> {
            val trimmed = value.trim()
            if (INTEGER_STRING.matches(trimmed)) trimmed.toLongOrNull() else null
        }
        is Double ->
            if (
                value.isFinite() &&
                value == floor(value) &&
                value >= -MAX_SAFE_INTEGER_DOUBLE &&
                value <= MAX_SAFE_INTEGER_DOUBLE
            ) {
                value.toLong()
            } else {
                null
            }
        is Float -> parseSockudoLong(value.toDouble())
        is Number -> parseSockudoLong(value.toString())
        else -> null
    }

internal fun parseSockudoInt(value: Any?): Int? =
    parseSockudoLong(value)
        ?.takeIf { it >= Int.MIN_VALUE && it <= Int.MAX_VALUE }
        ?.toInt()

object QueryString {
    fun encode(params: Map<String, AuthValue>): String =
        params.entries
            .sortedBy { it.key }
            .joinToString("&") { (key, value) ->
                "${percentEncode(key)}=${percentEncode(value.stringValue)}"
            }

    private fun percentEncode(value: String): String = URLEncoder.encode(value, StandardCharsets.UTF_8.name())
}

internal class EventDispatcher(
    private val failThrough: ((String, Any?) -> Unit)? = null,
) {
    private val callbacks =
        ConcurrentHashMap<String, CopyOnWriteArrayList<Pair<EventBindingToken, (Any?, EventMetadata?) -> Unit>>>()
    private val globalCallbacks =
        CopyOnWriteArrayList<Pair<EventBindingToken, (String, Any?) -> Unit>>()

    fun bind(eventName: String, callback: (Any?, EventMetadata?) -> Unit): EventBindingToken {
        val token = EventBindingToken()
        callbacks.compute(eventName) { _, existing ->
            (existing ?: CopyOnWriteArrayList()).apply { add(token to callback) }
        }
        return token
    }

    fun bindGlobal(callback: (String, Any?) -> Unit): EventBindingToken {
        val token = EventBindingToken()
        globalCallbacks.add(token to callback)
        return token
    }

    fun unbind(eventName: String? = null, token: EventBindingToken? = null) {
        when {
            eventName != null && token == null -> callbacks.remove(eventName)
            eventName != null && token != null -> {
                callbacks.computeIfPresent(eventName) { _, list ->
                    list.removeIf { it.first == token }
                    if (list.isEmpty()) null else list
                }
            }

            token != null -> {
                for (key in callbacks.keys) {
                    callbacks.computeIfPresent(key) { _, list ->
                        list.removeIf { it.first == token }
                        if (list.isEmpty()) null else list
                    }
                }
                globalCallbacks.removeIf { it.first == token }
            }

            else -> {
                callbacks.clear()
                globalCallbacks.clear()
            }
        }
    }

    fun emit(eventName: String, data: Any?, metadata: EventMetadata? = null) {
        for ((_, callback) in globalCallbacks) {
            callback(eventName, data)
        }
        val listeners = callbacks[eventName]
        if (listeners.isNullOrEmpty()) {
            failThrough?.invoke(eventName, data)
            return
        }
        for ((_, callback) in listeners) {
            callback(data, metadata)
        }
    }
}

object SockudoLogger {
    @Volatile
    var logToConsole: Boolean = false

    @Volatile
    var customLog: ((String) -> Unit)? = null

    fun debug(vararg parts: Any?) = log("DEBUG", *parts)

    fun warn(vararg parts: Any?) = log("WARN", *parts)

    fun error(vararg parts: Any?) = log("ERROR", *parts)

    private fun log(level: String, vararg parts: Any?) {
        val message = buildString {
            append("[Sockudo:$level] ")
            append(parts.joinToString(" ") { it?.toString().orEmpty() })
        }
        customLog?.invoke(message)
        if (logToConsole) {
            println(message)
        }
    }
}

data class SockudoEvent(
    val event: String,
    val channel: String? = null,
    val data: Any? = null,
    val userId: String? = null,
    val streamId: String? = null,
    val messageId: String? = null,
    val rawMessage: String,
    val sequence: Int? = null,
    val conflationKey: String? = null,
    val serial: Long? = null,
    val extras: MessageExtras? = null,
)
