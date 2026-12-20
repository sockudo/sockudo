package io.sockudo.client

import com.iwebpp.crypto.TweetNaclFast
import java.nio.charset.StandardCharsets
import java.util.Base64
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.coroutines.Continuation
import kotlin.coroutines.resume
import kotlin.coroutines.suspendCoroutine
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString

class ReconnectionTest {

    @Test
    fun `ConnectionState contains RECONNECTING`() {
        val states = ConnectionState.entries.map { it.name }
        assertTrue("RECONNECTING" in states)
    }

    @Test
    fun `RECONNECTING name lowercases to reconnecting`() {
        assertEquals("reconnecting", ConnectionState.RECONNECTING.name.lowercase())
    }

    @Test
    fun `connectionState exposes the latest state`() {
        val client = testClient()
        assertEquals(ConnectionState.INITIALIZED, client.connectionState)

        client.disconnect()
        client.flushEventThreadForTest()

        assertEquals(ConnectionState.DISCONNECTED, client.connectionState)
    }

    @Test
    fun `channel listener receives app events on channel handle`() {
        val client = testClient()
        val channel = client.subscribe("private-test")
        val received = mutableListOf<SockudoEvent>()

        channel.bindChannelListener(
            object : SockudoChannelEventListener {
                override fun onEvent(channel: SockudoChannel, event: SockudoEvent) {
                    received += event
                }
            },
        )

        val event = SockudoEvent(
            event = "call-started",
            channel = "private-test",
            data = mapOf("id" to 42),
            rawMessage = """{"event":"call-started","channel":"private-test","data":{"id":42}}""",
        )
        channel.handle(event)

        assertEquals(listOf(event), received)
    }

    @Test
    fun `connection state listener receives previous and current state`() {
        val client = testClient()
        val changes = mutableListOf<ConnectionStateChange>()
        client.bindConnectionListener(
            object : SockudoConnectionEventListener {
                override fun onConnectionStateChange(change: ConnectionStateChange) {
                    changes += change
                }
            },
        )

        client.disconnect()
        client.flushEventThreadForTest()

        assertEquals(
            listOf(ConnectionStateChange(ConnectionState.INITIALIZED, ConnectionState.DISCONNECTED)),
            changes,
        )
    }

    @Test
    fun `connection state listener preserves raw state_change event`() {
        val client = testClient()
        var rawChange: Map<*, *>? = null
        client.bind("state_change") { data, _ -> rawChange = data as? Map<*, *> }

        client.disconnect()
        client.flushEventThreadForTest()

        assertEquals("initialized", rawChange?.get("previous"))
        assertEquals("disconnected", rawChange?.get("current"))
    }

    @Test
    fun `SockudoOptions maxReconnectAttempts defaults to 6`() {
        val options = SockudoOptions(cluster = "test")
        assertEquals(6, options.maxReconnectAttempts)
    }

    @Test
    fun `SockudoOptions maxReconnectGapInSeconds defaults to 120`() {
        val options = SockudoOptions(cluster = "test")
        assertEquals(120.0, options.maxReconnectGapInSeconds)
    }

    @Test
    fun `SockudoOptions reconnectJitter defaults to 0`() {
        val options = SockudoOptions(cluster = "test")
        assertEquals(0.0, options.reconnectJitter)
        assertEquals(0.0, options.effectiveReconnectJitter)
    }

    @Test
    fun `SockudoOptions reconnectJitter is clamped to 0 through 1`() {
        assertEquals(1.0, SockudoOptions(cluster = "test", reconnectJitter = 5.0).effectiveReconnectJitter)
        assertEquals(0.0, SockudoOptions(cluster = "test", reconnectJitter = -1.0).effectiveReconnectJitter)
        assertEquals(0.0, SockudoOptions(cluster = "test", reconnectJitter = Double.NaN).effectiveReconnectJitter)
        assertEquals(0.25, SockudoOptions(cluster = "test", reconnectJitter = 0.25).effectiveReconnectJitter)
    }

    @Test
    fun `SockudoOptions maxReconnectAttempts accepts null for unlimited`() {
        val options = SockudoOptions(cluster = "test", maxReconnectAttempts = null)
        assertNull(options.maxReconnectAttempts)
    }

    @Test
    fun `state_change emits reconnecting during retry`() =
        runBlocking {
            val stateChanges = CopyOnWriteArrayList<String>()
            val client = testClient()
            client.bind("state_change") { data, _ ->
                val map = data as? Map<*, *>
                val current = map?.get("current") as? String
                if (current != null) stateChanges += current
            }

            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            invokeHandleSocketClosed(client, 4100, null)

            waitFor { "reconnecting" in stateChanges }

            assertTrue("reconnecting" in stateChanges, "Expected 'reconnecting' in state_change events, got: $stateChanges")
        }

    @Test
    fun `reconnect stops after maxReconnectAttempts exceeded`() =
        runBlocking {
            val stateChanges = CopyOnWriteArrayList<String>()
            val client = testClient(maxReconnectAttempts = 2)
            client.bind("state_change") { data, _ ->
                val map = data as? Map<*, *>
                val current = map?.get("current") as? String
                if (current != null) stateChanges += current
            }

            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            setReconnectAttempts(client, 2)
            invokeHandleSocketClosed(client, 4100, null)

            waitFor { "disconnected" in stateChanges }
            assertTrue("disconnected" in stateChanges, "Expected DISCONNECTED after max attempts, got: $stateChanges")
        }

    @Test
    fun `connect resets reconnectAttempts`() =
        runBlocking {
            val client = testClient(maxReconnectAttempts = 1)

            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            invokeHandleSocketClosed(client, 4100, null)
            delay(50)
            invokeHandleSocketClosed(client, 4100, null)
            delay(50)

            client.connect()
            client.flushEventThreadForTest()

            val reconnectAttempts = getReconnectAttempts(client)
            assertEquals(0, reconnectAttempts)
        }

    @Test
    fun `disconnect resets reconnectAttempts`() =
        runBlocking {
            val client = testClient()

            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            invokeHandleSocketClosed(client, 4100, null)
            delay(50)

            client.disconnect()
            client.flushEventThreadForTest()

            val reconnectAttempts = getReconnectAttempts(client)
            assertEquals(0, reconnectAttempts)
        }

    @Test
    fun `stale authorize completing after reconnect does not send subscribe for old socketId`() =
        runBlocking {
            // Non-cancellable suspendCoroutine simulates a blocking authorizer that ignores Job.cancel()
            // and resumes with stale auth data after reconnect, directly exercising the post-authorize guard.
            val firstAuthContinuation = CompletableDeferred<Continuation<ChannelAuthorizationData>>()
            val secondAuthCompleted = CompletableDeferred<Unit>()
            val sentFrames = CopyOnWriteArrayList<String>()

            val client =
                recordingClient(
                    sentFrames = sentFrames,
                    authorizer =
                        ChannelAuthorizationHandler { request ->
                            if (request.socketId == "1.1") {
                                suspendCoroutine { cont ->
                                    firstAuthContinuation.complete(cont)
                                }
                            } else {
                                secondAuthCompleted.complete(Unit)
                                ChannelAuthorizationData(auth = "app-key:new-sig")
                            }
                        },
                )

            client.connect()
            client.flushEventThreadForTest()
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )
            client.subscribe("private-calls")
            val staleContinuation = firstAuthContinuation.await()

            // Connection drops and reconnects with a new socket_id before first authorize returns.
            invokeHandleSocketClosed(client, 4200, null)
            assertNull(client.socketId)
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"2.2","activity_timeout":120}}""",
            )
            secondAuthCompleted.await()
            waitFor { sentFrames.any { it.contains("app-key:new-sig") } }

            // Resume the stale authorize(1.1) coroutine directly into the post-authorize guard.
            staleContinuation.resume(ChannelAuthorizationData(auth = "app-key:old-sig"))
            client.flushEventThreadForTest()

            assertFalse(sentFrames.any { it.contains("app-key:old-sig") }, "Stale auth must not be sent: $sentFrames")
            assertEquals(1, sentFrames.count { it.contains("\"event\":\"sockudo:subscribe\"") })

            // Stale attempt #1 must not have cleared attempt #2's pending/sent state:
            val channel = client.channel("private-calls")!!
            assertTrue(channel.subscriptionPending, "Stale attempt must not clear newer attempt's subscriptionPending")
            assertTrue(channel.subscribeSent, "Stale attempt must not clear newer attempt's subscribeSent")

            // A subsequent 4009 for attempt #2 must still be processed and fire onAuthenticationFailure:
            val authFailures = CopyOnWriteArrayList<SockudoAuthError>()
            channel.bindChannelListener(
                object : SockudoChannelEventListener {
                    override fun onAuthenticationFailure(channel: SockudoChannel, error: SockudoAuthError) {
                        authFailures += error
                    }
                },
            )
            replayRaw(
                client,
                """{"event":"sockudo:error","channel":"private-calls","data":{"code":4009,"message":"Invalid signature"}}""",
            )
            client.flushEventThreadForTest()

            assertFalse(channel.subscriptionPending)
            assertEquals(1, authFailures.size)
            client.close()
        }

    @Test
    fun `reconnecting inside onError from socket failure preserves the replacement socket`() =
        runBlocking {
            val sockets = CopyOnWriteArrayList<RecordingWebSocket>()
            val listeners = CopyOnWriteArrayList<WebSocketListener>()
            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, listener ->
                        RecordingWebSocket(request, CopyOnWriteArrayList()).also {
                            sockets += it
                            listeners += listener
                        }
                    },
                )

            var reconnectedOnce = false
            client.bindConnectionListener(
                object : SockudoConnectionEventListener {
                    override fun onError(error: SockudoError) {
                        if (!reconnectedOnce) {
                            reconnectedOnce = true
                            client.disconnect()
                            client.connect()
                        }
                    }
                },
            )

            client.connect()
            client.flushEventThreadForTest()
            assertEquals(1, sockets.size)

            // Trigger onFailure on socket 1; onError immediately replaces it with socket 2.
            listeners[0].onFailure(sockets[0], RuntimeException("socket drop"), null)
            waitFor { sockets.size >= 2 }
            client.flushEventThreadForTest()
            delay(50)

            assertEquals(2, sockets.size, "Replacement socket should not be torn down or retried")
            assertFalse(sockets[1].cancelled, "Replacement socket must not be cancelled")
            assertFalse(sockets[1].closed, "Replacement socket must not be closed")

            listeners[1].onMessage(
                sockets[1],
                """{"event":"sockudo:connection_established","data":{"socket_id":"2.2","activity_timeout":120}}""",
            )
            waitFor { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }
            assertEquals("2.2", client.socketId)
            client.close()
        }

    @Test
    fun `late subscription_succeeded for cancelled attempt unsubscribes old attempt and subscribes replacement with new options`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            var authAttempt = 0
            val succeededCount = CopyOnWriteArrayList<String>()

            val client =
                recordingClient(
                    sentFrames = sentFrames,
                    authorizer =
                        ChannelAuthorizationHandler {
                            authAttempt += 1
                            ChannelAuthorizationData(auth = "app-key:sig-$authAttempt")
                        },
                )

            client.connect()
            client.flushEventThreadForTest()
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            client.subscribe("private-replace", SubscriptionOptions(filter = Filter.eq("version", "v1")))
            waitFor { sentFrames.any { it.contains("app-key:sig-1") } }

            // Rapid unsubscribe + resubscribe with new options while sig-1 is still awaiting server ack.
            client.unsubscribe("private-replace")
            val replacement =
                client.subscribe("private-replace", SubscriptionOptions(filter = Filter.eq("version", "v2")))
            replacement.bindChannelListener(
                object : SockudoChannelEventListener {
                    override fun onSubscriptionSucceeded(channel: SockudoChannel) {
                        succeededCount += channel.name
                    }
                },
            )
            client.flushEventThreadForTest()

            // Replacement must wait for sig-1 to settle before sending sig-2.
            assertFalse(replacement.isSubscribed)
            assertFalse(sentFrames.any { it.contains("app-key:sig-2") })

            // Late subscription_succeeded for sig-1 must unsubscribe old attempt and then send sig-2 with v2 filter.
            replayRaw(
                client,
                """{"event":"sockudo_internal:subscription_succeeded","channel":"private-replace","data":{}}""",
            )
            waitFor { sentFrames.any { it.contains("app-key:sig-2") } }

            assertFalse(replacement.isSubscribed, "Replacement must not be marked subscribed by old attempt's ack")
            assertTrue(succeededCount.isEmpty(), "Replacement must not receive onSubscriptionSucceeded from old ack")
            val unsubIndex = sentFrames.indexOfFirst { it.contains("\"event\":\"sockudo:unsubscribe\"") }
            val sig2Index = sentFrames.indexOfFirst { it.contains("app-key:sig-2") }
            assertTrue(unsubIndex in 0 until sig2Index, "Expected unsubscribe before replacement subscribe: $sentFrames")
            assertTrue(sentFrames[sig2Index].contains("v2"), "Replacement subscribe must carry v2 filter: ${sentFrames[sig2Index]}")
            assertFalse(sentFrames[sig2Index].contains("v1"), "Replacement subscribe must not carry v1 filter: ${sentFrames[sig2Index]}")

            // Ack for sig-2 now subscribes the replacement once.
            replayRaw(
                client,
                """{"event":"sockudo_internal:subscription_succeeded","channel":"private-replace","data":{}}""",
            )
            client.flushEventThreadForTest()

            assertTrue(replacement.isSubscribed)
            assertEquals(listOf("private-replace"), succeededCount)
            client.close()
        }

    @Test
    fun `queued subscription_succeeded before unsubscribe and resubscribe unsubscribes old attempt and subscribes replacement`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val sockets = CopyOnWriteArrayList<RecordingWebSocket>()
            val listeners = CopyOnWriteArrayList<WebSocketListener>()
            var authAttempt = 0
            val succeededCount = CopyOnWriteArrayList<String>()

            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            channelAuthorization =
                                ChannelAuthorizationOptions(
                                    customHandler =
                                        ChannelAuthorizationHandler {
                                            authAttempt += 1
                                            ChannelAuthorizationData(auth = "app-key:sig-$authAttempt")
                                        },
                                ),
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, listener ->
                        RecordingWebSocket(request, sentFrames).also {
                            sockets += it
                            listeners += listener
                        }
                    },
                )

            val eventLoopStalled = CountDownLatch(1)
            val releaseEventLoop = CountDownLatch(1)
            client.bind("stall-event-loop") { _, _ ->
                eventLoopStalled.countDown()
                releaseEventLoop.await(5, TimeUnit.SECONDS)
            }

            client.connect()
            client.flushEventThreadForTest()
            val socket = sockets[0]
            val listener = listeners[0]

            listener.onMessage(
                socket,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )
            waitFor { client.connectionState == ConnectionState.CONNECTED }

            client.subscribe("private-queued-ack", SubscriptionOptions(filter = Filter.eq("version", "v1")))
            waitFor { sentFrames.any { it.contains("app-key:sig-1") } }

            // Stall sockudo-event, queue subscription_succeeded for sig-1 BEFORE unsubscribe + resubscribe run.
            listener.onMessage(socket, """{"event":"stall-event-loop","data":{}}""")
            assertTrue(eventLoopStalled.await(2, TimeUnit.SECONDS))

            listener.onMessage(
                socket,
                """{"event":"sockudo_internal:subscription_succeeded","channel":"private-queued-ack","data":{}}""",
            )
            client.unsubscribe("private-queued-ack")
            val replacement =
                client.subscribe("private-queued-ack", SubscriptionOptions(filter = Filter.eq("version", "v2")))
            replacement.bindChannelListener(
                object : SockudoChannelEventListener {
                    override fun onSubscriptionSucceeded(channel: SockudoChannel) {
                        succeededCount += channel.name
                    }
                },
            )

            releaseEventLoop.countDown()
            waitFor { sentFrames.any { it.contains("app-key:sig-2") } }

            assertFalse(replacement.isSubscribed, "Queued ack for old attempt must not subscribe replacement")
            assertTrue(succeededCount.isEmpty(), "Replacement must not fire onSubscriptionSucceeded from old ack")
            val unsubIndex = sentFrames.indexOfFirst { it.contains("\"event\":\"sockudo:unsubscribe\"") }
            val sig2Index = sentFrames.indexOfFirst { it.contains("app-key:sig-2") }
            assertTrue(unsubIndex in 0 until sig2Index, "Expected unsubscribe before replacement subscribe: $sentFrames")
            assertTrue(sentFrames[sig2Index].contains("v2"), "Expected v2 filter on replacement subscribe: ${sentFrames[sig2Index]}")
            assertFalse(sentFrames[sig2Index].contains("v1"), "Must not carry v1 filter: ${sentFrames[sig2Index]}")

            listener.onMessage(
                socket,
                """{"event":"sockudo_internal:subscription_succeeded","channel":"private-queued-ack","data":{}}""",
            )
            waitFor { replacement.isSubscribed && succeededCount.isNotEmpty() }
            client.flushEventThreadForTest()
            assertEquals(listOf("private-queued-ack"), succeededCount)
            client.close()
        }

    @Test
    fun `queued subscription_succeeded before unsubscribe alone sends unsubscribe and allows later subscribe`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val sockets = CopyOnWriteArrayList<RecordingWebSocket>()
            val listeners = CopyOnWriteArrayList<WebSocketListener>()
            var authAttempt = 0

            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            channelAuthorization =
                                ChannelAuthorizationOptions(
                                    customHandler =
                                        ChannelAuthorizationHandler {
                                            authAttempt += 1
                                            ChannelAuthorizationData(auth = "app-key:sig-$authAttempt")
                                        },
                                ),
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, listener ->
                        RecordingWebSocket(request, sentFrames).also {
                            sockets += it
                            listeners += listener
                        }
                    },
                )

            val eventLoopStalled = CountDownLatch(1)
            val releaseEventLoop = CountDownLatch(1)
            client.bind("stall-event-loop") { _, _ ->
                eventLoopStalled.countDown()
                releaseEventLoop.await(5, TimeUnit.SECONDS)
            }

            client.connect()
            client.flushEventThreadForTest()
            val socket = sockets[0]
            val listener = listeners[0]

            listener.onMessage(
                socket,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )
            waitFor { client.connectionState == ConnectionState.CONNECTED }

            client.subscribe("private-queued-unsub")
            waitFor { sentFrames.any { it.contains("app-key:sig-1") } }

            // Stall sockudo-event, queue ack ahead of unsubscribe() with no immediate resubscribe.
            listener.onMessage(socket, """{"event":"stall-event-loop","data":{}}""")
            assertTrue(eventLoopStalled.await(2, TimeUnit.SECONDS))

            listener.onMessage(
                socket,
                """{"event":"sockudo_internal:subscription_succeeded","channel":"private-queued-unsub","data":{}}""",
            )
            client.unsubscribe("private-queued-unsub")

            releaseEventLoop.countDown()
            waitFor { sentFrames.any { it.contains("\"event\":\"sockudo:unsubscribe\"") } }

            // Future subscriptions on the same channel name must not be blocked by stale cancelled state.
            client.subscribe("private-queued-unsub")
            waitFor { sentFrames.any { it.contains("app-key:sig-2") } }
            assertEquals(2, sentFrames.count { it.contains("\"event\":\"sockudo:subscribe\"") })
            client.close()
        }

    @Test
    fun `disconnect inside CONNECTING listener leaves client disconnected with no active socket`() =
        runBlocking {
            val sockets = CopyOnWriteArrayList<RecordingWebSocket>()
            val states = CopyOnWriteArrayList<ConnectionState>()
            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, _ ->
                        RecordingWebSocket(request, CopyOnWriteArrayList()).also { sockets += it }
                    },
                )

            client.bindConnectionListener(
                object : SockudoConnectionEventListener {
                    override fun onConnectionStateChange(change: ConnectionStateChange) {
                        states += change.current
                        if (change.current == ConnectionState.CONNECTING) {
                            client.disconnect()
                        }
                    }
                },
            )

            client.connect()
            waitFor { client.connectionState == ConnectionState.DISCONNECTED }
            client.flushEventThreadForTest()

            assertEquals(listOf(ConnectionState.CONNECTING, ConnectionState.DISCONNECTED), states)
            assertEquals(ConnectionState.DISCONNECTED, client.connectionState)
            assertNull(getWebSocket(client), "No active WebSocket should remain after disconnect inside CONNECTING")
            assertTrue(sockets.all { it.closed }, "Any socket opened before queued disconnect must be closed")
            client.close()
        }

    @Test
    fun `V1 pong timeout reconnect resets channels and resubscribes on replacement socket`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val sockets = CopyOnWriteArrayList<RecordingWebSocket>()
            val listeners = CopyOnWriteArrayList<WebSocketListener>()

            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            protocolVersion = 1,
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            activityTimeout = 50.milliseconds,
                            pongTimeout = 50.milliseconds,
                            channelAuthorization =
                                ChannelAuthorizationOptions(
                                    customHandler =
                                        ChannelAuthorizationHandler { request ->
                                            ChannelAuthorizationData(auth = "app-key:sig-${request.socketId}")
                                        },
                                ),
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, listener ->
                        RecordingWebSocket(request, sentFrames).also {
                            sockets += it
                            listeners += listener
                        }
                    },
                )

            client.connect()
            client.flushEventThreadForTest()

            listeners[0].onMessage(
                sockets[0],
                """{"event":"pusher:connection_established","data":"{\"socket_id\":\"1.1\",\"activity_timeout\":120}"}""",
            )
            waitFor { client.connectionState == ConnectionState.CONNECTED }

            val channel = client.subscribe("private-v1")
            waitFor { sentFrames.any { it.contains("app-key:sig-1.1") } }

            listeners[0].onMessage(
                sockets[0],
                """{"event":"pusher_internal:subscription_succeeded","channel":"private-v1","data":"{}"}""",
            )
            waitFor { channel.isSubscribed }

            // Let V1 activity + pong timers expire without sending pusher:pong.
            waitFor(timeoutMs = 3_000) { sockets.size >= 2 }
            assertTrue(sockets[0].cancelled, "Timed-out socket must be cancelled")
            assertFalse(channel.isSubscribed, "Channel must be reset on pong-timeout reconnect")
            assertNull(client.socketId, "socketId must be cleared on pong-timeout reconnect")

            listeners[1].onMessage(
                sockets[1],
                """{"event":"pusher:connection_established","data":"{\"socket_id\":\"2.2\",\"activity_timeout\":120}"}""",
            )
            waitFor { sentFrames.any { it.contains("app-key:sig-2.2") } }
            assertEquals(2, sentFrames.count { it.contains("\"event\":\"pusher:subscribe\"") })
            client.close()
        }

    @Test
    fun `stale non-cancellable authorize does not overwrite presence myId or encrypted sharedSecret`() =
        runBlocking {
            val stalePresenceCont = CompletableDeferred<Continuation<ChannelAuthorizationData>>()
            val staleEncryptedCont = CompletableDeferred<Continuation<ChannelAuthorizationData>>()
            val sentFrames = CopyOnWriteArrayList<String>()
            val oldSecret = ByteArray(32) { 1 }
            val newSecret = ByteArray(32) { 2 }
            val oldSecretB64 = Base64.getEncoder().encodeToString(oldSecret)
            val newSecretB64 = Base64.getEncoder().encodeToString(newSecret)

            val client =
                recordingClient(
                    sentFrames = sentFrames,
                    authorizer =
                        ChannelAuthorizationHandler { request ->
                            when (request.channelName) {
                                "presence-stale" ->
                                    if (request.socketId == "1.1") {
                                        suspendCoroutine { cont -> stalePresenceCont.complete(cont) }
                                    } else {
                                        ChannelAuthorizationData(
                                            auth = "app-key:pres-new",
                                            channelData = """{"user_id":"user-new"}""",
                                        )
                                    }

                                "private-encrypted-stale" ->
                                    if (request.socketId == "1.1") {
                                        suspendCoroutine { cont -> staleEncryptedCont.complete(cont) }
                                    } else {
                                        ChannelAuthorizationData(
                                            auth = "app-key:enc-new",
                                            sharedSecret = newSecretB64,
                                        )
                                    }

                                else -> ChannelAuthorizationData(auth = "app-key:other")
                            }
                        },
                )

            client.connect()
            client.flushEventThreadForTest()
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            val presenceChannel = client.subscribe("presence-stale") as PresenceChannel
            val encryptedChannel = client.subscribe("private-encrypted-stale") as EncryptedChannel
            val oldPresCont = stalePresenceCont.await()
            val oldEncCont = staleEncryptedCont.await()

            // Reconnect with socket_id 2.2 so attempt #2 commits user-new and newSecret.
            invokeHandleSocketClosed(client, 4200, null)
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"2.2","activity_timeout":120}}""",
            )
            waitFor {
                sentFrames.any { it.contains("app-key:pres-new") } &&
                    sentFrames.any { it.contains("app-key:enc-new") }
            }
            assertEquals("user-new", presenceChannel.members.myId)

            // Resume both stale 1.1 continuations; they must not overwrite user-new or newSecret.
            oldPresCont.resume(
                ChannelAuthorizationData(
                    auth = "app-key:pres-old",
                    channelData = """{"user_id":"user-old"}""",
                ),
            )
            oldEncCont.resume(
                ChannelAuthorizationData(
                    auth = "app-key:enc-old",
                    sharedSecret = oldSecretB64,
                ),
            )
            client.flushEventThreadForTest()

            assertEquals("user-new", presenceChannel.members.myId)
            assertFalse(sentFrames.any { it.contains("pres-old") || it.contains("enc-old") })

            // Verify encryptedChannel still decrypts with newSecret (not overwritten by oldSecret).
            val decrypted = CopyOnWriteArrayList<Any?>()
            encryptedChannel.bind("secret-msg") { data, _ -> decrypted += data }
            val nonce = ByteArray(TweetNaclFast.SecretBox.nonceLength) { 7 }
            val cipherText = TweetNaclFast.SecretBox(newSecret).box("""{"ok":true}""".encodeToByteArray(), nonce)
            replayRaw(
                client,
                """{"event":"secret-msg","channel":"private-encrypted-stale","data":{"ciphertext":"${Base64.getEncoder().encodeToString(cipherText)}","nonce":"${Base64.getEncoder().encodeToString(nonce)}"}}""",
            )
            client.flushEventThreadForTest()

            assertEquals(listOf<Any?>(mapOf("ok" to true)), decrypted)
            client.close()
        }

    @Test
    fun `close cancels the live WebSocket when sockudo-event stalls past timeout`() =
        runBlocking {
            val sockets = CopyOnWriteArrayList<RecordingWebSocket>()
            val listeners = CopyOnWriteArrayList<WebSocketListener>()
            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, listener ->
                        RecordingWebSocket(request, CopyOnWriteArrayList()).also {
                            sockets += it
                            listeners += listener
                        }
                    },
                )

            val stalled = CountDownLatch(1)
            val release = CountDownLatch(1)
            client.bind("stall-close") { _, _ ->
                stalled.countDown()
                release.await(5, TimeUnit.SECONDS)
            }

            client.connect()
            client.flushEventThreadForTest()
            assertEquals(1, sockets.size)

            listeners[0].onMessage(sockets[0], """{"event":"stall-close","data":{}}""")
            assertTrue(stalled.await(2, TimeUnit.SECONDS))

            // Close with a short timeout while sockudo-event is blocked.
            client.closeWithTimeout(100)

            assertTrue(sockets[0].cancelled, "Live socket must be cancelled when close() times out waiting on event thread")
            assertNull(getWebSocket(client))
            release.countDown()
        }

    @Test
    fun `legacy channel-less 4009 across multiple cancelled replacements reconnects instead of completing wrong channel`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val sockets = CopyOnWriteArrayList<RecordingWebSocket>()
            val listeners = CopyOnWriteArrayList<WebSocketListener>()

            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            channelAuthorization =
                                ChannelAuthorizationOptions(
                                    customHandler =
                                        ChannelAuthorizationHandler { request ->
                                            ChannelAuthorizationData(auth = "app-key:${request.channelName}-${request.socketId}")
                                        },
                                ),
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, listener ->
                        RecordingWebSocket(request, sentFrames).also {
                            sockets += it
                            listeners += listener
                        }
                    },
                )

            client.connect()
            client.flushEventThreadForTest()
            listeners[0].onMessage(
                sockets[0],
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )
            waitFor { client.connectionState == ConnectionState.CONNECTED }

            // Subscribe both private-a and private-b with v1 filters and wait for both subscribe frames.
            client.subscribe("private-a", SubscriptionOptions(filter = Filter.eq("version", "v1")))
            client.subscribe("private-b", SubscriptionOptions(filter = Filter.eq("version", "v1")))
            waitFor {
                sentFrames.any { it.contains("private-a-1.1") } &&
                    sentFrames.any { it.contains("private-b-1.1") }
            }

            // Cancel and replace both channels with v2 options before either original subscribe settles.
            client.unsubscribe("private-a")
            val replacementA = client.subscribe("private-a", SubscriptionOptions(filter = Filter.eq("version", "v2")))
            client.unsubscribe("private-b")
            val replacementB = client.subscribe("private-b", SubscriptionOptions(filter = Filter.eq("version", "v2")))
            client.flushEventThreadForTest()

            // Legacy server sends channel-less 4009 (only A failed), followed by original B's ack on socket 1.
            listeners[0].onMessage(
                sockets[0],
                """{"event":"sockudo:error","data":{"code":4009,"message":"Invalid signature"}}""",
            )
            listeners[0].onMessage(
                sockets[0],
                """{"event":"sockudo_internal:subscription_succeeded","channel":"private-b","data":{}}""",
            )

            // Client must reconnect cleanly instead of clearing cancelledPendingChannels and letting B's old ack hit replacementB.
            waitFor { sockets.size >= 2 }
            assertTrue(sockets[0].cancelled, "Ambiguous legacy error must reset the old socket")
            assertFalse(replacementA.isSubscribed, "Replacement A must not be marked subscribed by old socket")
            assertFalse(replacementB.isSubscribed, "Replacement B must not be marked subscribed by old B's ack")

            // On the fresh replacement socket, both replacement channels subscribe with v2 options.
            listeners[1].onMessage(
                sockets[1],
                """{"event":"sockudo:connection_established","data":{"socket_id":"2.2","activity_timeout":120}}""",
            )
            waitFor {
                sentFrames.any { it.contains("private-a-2.2") && it.contains("v2") } &&
                    sentFrames.any { it.contains("private-b-2.2") && it.contains("v2") }
            }
            client.close()
        }

    @Test
    fun `legacy channel-less 4009 with maxReconnectAttempts zero resets socket and allows manual reconnect`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val sockets = CopyOnWriteArrayList<RecordingWebSocket>()
            val listeners = CopyOnWriteArrayList<WebSocketListener>()

            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            maxReconnectAttempts = 0,
                            channelAuthorization =
                                ChannelAuthorizationOptions(
                                    customHandler =
                                        ChannelAuthorizationHandler { request ->
                                            ChannelAuthorizationData(auth = "app-key:${request.channelName}-${request.socketId}")
                                        },
                                ),
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, listener ->
                        RecordingWebSocket(request, sentFrames).also {
                            sockets += it
                            listeners += listener
                        }
                    },
                )

            client.connect()
            client.flushEventThreadForTest()
            listeners[0].onMessage(
                sockets[0],
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )
            waitFor { client.connectionState == ConnectionState.CONNECTED }

            client.subscribe("private-a", SubscriptionOptions(filter = Filter.eq("version", "v1")))
            client.subscribe("private-b", SubscriptionOptions(filter = Filter.eq("version", "v1")))
            waitFor {
                sentFrames.any { it.contains("private-a-1.1") } &&
                    sentFrames.any { it.contains("private-b-1.1") }
            }

            client.unsubscribe("private-a")
            val replacementA = client.subscribe("private-a", SubscriptionOptions(filter = Filter.eq("version", "v2")))
            client.unsubscribe("private-b")
            val replacementB = client.subscribe("private-b", SubscriptionOptions(filter = Filter.eq("version", "v2")))
            client.flushEventThreadForTest()

            listeners[0].onMessage(
                sockets[0],
                """{"event":"sockudo:error","data":{"code":4009,"message":"Invalid signature"}}""",
            )
            waitFor { client.connectionState == ConnectionState.DISCONNECTED }

            assertTrue(sockets[0].cancelled, "Socket must be cancelled even when maxReconnectAttempts == 0")
            assertNull(getWebSocket(client), "webSocket must be cleared so manual connect() can recover")
            assertNull(client.socketId)
            assertFalse(replacementA.isSubscribed)
            assertFalse(replacementB.isSubscribed)

            // Manual connect() must succeed and subscribe both replacements cleanly with v2 options.
            client.connect()
            waitFor { sockets.size >= 2 }
            listeners[1].onMessage(
                sockets[1],
                """{"event":"sockudo:connection_established","data":{"socket_id":"2.2","activity_timeout":120}}""",
            )
            waitFor {
                sentFrames.any { it.contains("private-a-2.2") && it.contains("v2") } &&
                    sentFrames.any { it.contains("private-b-2.2") && it.contains("v2") }
            }
            client.close()
        }

    @Test
    fun `inbox overflow from WebSocket reader thread reports client_overloaded on event thread and coalesces bursts`() =
        runBlocking {
            val sockets = CopyOnWriteArrayList<RecordingWebSocket>()
            val listeners = CopyOnWriteArrayList<WebSocketListener>()
            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, listener ->
                        RecordingWebSocket(request, CopyOnWriteArrayList()).also {
                            sockets += it
                            listeners += listener
                        }
                    },
                )

            val eventLoopBlocked = CountDownLatch(1)
            val releaseEventLoop = CountDownLatch(1)
            val overflowThreads = CopyOnWriteArrayList<String>()

            client.bind("block-event-loop") { _, _ ->
                eventLoopBlocked.countDown()
                releaseEventLoop.await(5, TimeUnit.SECONDS)
            }
            client.bindConnectionListener(
                object : SockudoConnectionEventListener {
                    override fun onError(error: SockudoError) {
                        if (error.code == "client_overloaded") {
                            overflowThreads += Thread.currentThread().name
                        }
                    }
                },
            )

            client.connect()
            client.flushEventThreadForTest()
            val socket = sockets[0]
            val listener = listeners[0]

            // Stall sockudo-event on the first frame, then overflow the 256-slot inbox from a simulated reader thread.
            listener.onMessage(socket, """{"event":"block-event-loop","data":{}}""")
            assertTrue(eventLoopBlocked.await(2, TimeUnit.SECONDS))

            val readerThread =
                Thread(
                    {
                        repeat(320) { index ->
                            listener.onMessage(socket, """{"event":"burst","data":{"i":$index}}""")
                        }
                    },
                    "fake-okhttp-reader",
                )
            readerThread.start()
            readerThread.join(2_000)

            releaseEventLoop.countDown()
            waitFor { overflowThreads.isNotEmpty() }
            client.flushEventThreadForTest()

            assertTrue(
                overflowThreads.all { it.startsWith("sockudo-event") },
                "Overflow errors must run on sockudo-event thread, got: $overflowThreads",
            )
            assertTrue(
                overflowThreads.size <= 2,
                "Burst overflow notifications should be coalesced, got ${overflowThreads.size}",
            )
            client.close()
        }

    @Test
    fun `stale WebSocket onClosed and queued inbox frames do not disrupt new socket`() =
        runBlocking {
            val sockets = CopyOnWriteArrayList<RecordingWebSocket>()
            val listeners = CopyOnWriteArrayList<WebSocketListener>()
            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, listener ->
                        RecordingWebSocket(request, CopyOnWriteArrayList()).also {
                            sockets += it
                            listeners += listener
                        }
                    },
                )

            client.connect()
            client.flushEventThreadForTest()
            val firstSocket = sockets[0]
            val firstListener = listeners[0]

            // Close code 4200 triggers immediate retry (Duration.ZERO) so socket 2 opens deterministically.
            invokeHandleSocketClosed(client, 4200, null)
            waitFor { sockets.size >= 2 }
            val secondSocket = sockets[1]
            val secondListener = listeners[1]

            secondListener.onMessage(
                secondSocket,
                """{"event":"sockudo:connection_established","data":{"socket_id":"2.2","activity_timeout":120}}""",
            )
            waitFor { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }

            // Stale frame + stale onClosed/onFailure from socket 1 must be ignored.
            firstListener.onMessage(
                firstSocket,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )
            firstListener.onClosed(firstSocket, 1006, "stale close")
            firstListener.onFailure(firstSocket, RuntimeException("stale failure"), null)
            client.flushEventThreadForTest()
            delay(50)

            assertEquals(ConnectionState.CONNECTED, client.connectionState)
            assertEquals("2.2", client.socketId)
            client.close()
        }

    @Test
    fun `channel-scoped 4009 clears subscriptionPending before connection onError and supports immediate resubscribe`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            var authAttempts = 0
            val connErrorSawPendingFalse = CopyOnWriteArrayList<Boolean>()
            val channelAuthFailures = CopyOnWriteArrayList<SockudoAuthError>()

            val client =
                recordingClient(
                    sentFrames = sentFrames,
                    authorizer =
                        ChannelAuthorizationHandler {
                            authAttempts += 1
                            ChannelAuthorizationData(auth = "app-key:sig-$authAttempts")
                        },
                )

            val channelListener =
                object : SockudoChannelEventListener {
                    override fun onAuthenticationFailure(channel: SockudoChannel, error: SockudoAuthError) {
                        channelAuthFailures += error
                    }
                }
            val channel = client.subscribe("private-recovery")
            channel.bindChannelListener(channelListener)
            client.bindConnectionListener(
                object : SockudoConnectionEventListener {
                    override fun onError(error: SockudoError) {
                        if (error.code == "4009") {
                            connErrorSawPendingFalse += !(client.channel("private-recovery")?.subscriptionPending ?: false)
                            // Simulate SockudoService.refreshChannelsAuthorization() inside connection onError:
                            client.unsubscribe("private-recovery")
                            client.subscribe("private-recovery").bindChannelListener(channelListener)
                        }
                    }
                },
            )

            client.connect()
            client.flushEventThreadForTest()
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )
            waitFor { sentFrames.any { it.contains("app-key:sig-1") } }
            assertTrue(channel.subscriptionPending)

            // Server rejects subscribe with channel-scoped 4009:
            replayRaw(
                client,
                """{"event":"sockudo:error","channel":"private-recovery","data":{"code":4009,"message":"Authentication error: Invalid signature"}}""",
            )
            waitFor { sentFrames.any { it.contains("app-key:sig-2") } }

            assertEquals(listOf(true), connErrorSawPendingFalse)
            assertEquals(1, channelAuthFailures.size)
            assertEquals(2, sentFrames.count { it.contains("\"event\":\"sockudo:subscribe\"") })

            // Also verify legacy channel=null fallback with "Invalid key":
            replayRaw(
                client,
                """{"event":"sockudo:error","data":{"code":4009,"message":"Invalid key"}}""",
            )
            waitFor { sentFrames.any { it.contains("app-key:sig-3") } }
            assertEquals(listOf(true, true), connErrorSawPendingFalse)
            assertEquals(2, channelAuthFailures.size)
            client.close()
        }

    @Test
    fun `connection-level 4009 and already-subscribed 4009 do not fire onAuthenticationFailure`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val authFailures = CopyOnWriteArrayList<SockudoAuthError>()

            val client =
                recordingClient(
                    sentFrames = sentFrames,
                    authorizer = ChannelAuthorizationHandler { ChannelAuthorizationData(auth = "app-key:sig") },
                )

            val pendingChannel = client.subscribe("private-pending")
            val subscribedChannel = client.subscribe("private-joined")
            val listener =
                object : SockudoChannelEventListener {
                    override fun onAuthenticationFailure(channel: SockudoChannel, error: SockudoAuthError) {
                        authFailures += error
                    }
                }
            pendingChannel.bindChannelListener(listener)
            subscribedChannel.bindChannelListener(listener)

            client.connect()
            client.flushEventThreadForTest()
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )
            waitFor { sentFrames.count { it.contains("\"event\":\"sockudo:subscribe\"") } == 2 }

            // Mark private-joined as already subscribed.
            replayRaw(
                client,
                """{"event":"sockudo_internal:subscription_succeeded","channel":"private-joined","data":{}}""",
            )
            assertTrue(subscribedChannel.isSubscribed)

            // Connection-level 4009 (channel = null, non-channel message) must not hit pending private channels.
            replayRaw(
                client,
                """{"event":"sockudo:error","data":{"code":4009,"message":"Connection is unauthorized"}}""",
            )
            // Channel-scoped 4009 targeting already-subscribed channel must not clear isSubscribed or fire auth failure.
            replayRaw(
                client,
                """{"event":"sockudo:error","channel":"private-joined","data":{"code":4009,"message":"Invalid signature"}}""",
            )
            client.flushEventThreadForTest()

            assertTrue(authFailures.isEmpty(), "Expected no auth failures, got: $authFailures")
            assertTrue(subscribedChannel.isSubscribed)
            assertTrue(pendingChannel.subscriptionPending)
            client.close()
        }

    @Test
    fun `blank auth token fails locally without sending subscribe`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val authFailures = CopyOnWriteArrayList<SockudoAuthError>()

            val client =
                recordingClient(
                    sentFrames = sentFrames,
                    authorizer = ChannelAuthorizationHandler { ChannelAuthorizationData(auth = "   ") },
                )

            val channel = client.subscribe("private-blank")
            channel.bindChannelListener(
                object : SockudoChannelEventListener {
                    override fun onAuthenticationFailure(channel: SockudoChannel, error: SockudoAuthError) {
                        authFailures += error
                    }
                },
            )

            client.connect()
            client.flushEventThreadForTest()
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            waitFor { authFailures.isNotEmpty() }
            assertFalse(channel.subscriptionPending)
            assertFalse(sentFrames.any { it.contains("\"event\":\"sockudo:subscribe\"") })
            client.close()
        }

    @Test
    fun `duplicate subscribe and unsubscribe during pending authorize do not send duplicate or orphaned frames`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val authStarted = CountDownLatch(1)
            val allowAuth = CompletableDeferred<Unit>()
            var authCalls = 0

            val client =
                recordingClient(
                    sentFrames = sentFrames,
                    authorizer =
                        ChannelAuthorizationHandler {
                            authCalls += 1
                            authStarted.countDown()
                            allowAuth.await()
                            ChannelAuthorizationData(auth = "app-key:sig")
                        },
                )

            client.connect()
            client.flushEventThreadForTest()
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            // Duplicate subscribe calls must only launch one authorize().
            client.subscribe("private-dup")
            client.subscribe("private-dup")
            assertTrue(authStarted.await(2, TimeUnit.SECONDS))

            // Unsubscribe before authorize finishes must cancel and remove the channel without sending subscribe/unsubscribe.
            client.unsubscribe("private-dup")
            allowAuth.complete(Unit)
            client.flushEventThreadForTest()
            delay(50)

            assertEquals(1, authCalls)
            assertNull(client.channel("private-dup"))
            assertTrue(sentFrames.isEmpty(), "Expected no frames sent, got: $sentFrames")
            client.close()
        }

    @Test
    fun `unsubscribe during pending and sent is not resubscribed after disconnect and reconnect`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            var authCalls = 0

            val client =
                recordingClient(
                    sentFrames = sentFrames,
                    authorizer =
                        ChannelAuthorizationHandler { request ->
                            authCalls += 1
                            ChannelAuthorizationData(auth = "app-key:sig-${request.socketId}")
                        },
                )

            client.connect()
            client.flushEventThreadForTest()
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            val channel = client.subscribe("private-cancel-reconnect")
            waitFor { sentFrames.any { it.contains("app-key:sig-1.1") } }
            assertTrue(channel.subscriptionPending)
            assertTrue(channel.subscribeSent)

            // User unsubscribes while subscribe frame is already on the wire.
            client.unsubscribe("private-cancel-reconnect")
            client.flushEventThreadForTest()

            // Socket drops before server responds, then reconnects with a new socket_id.
            invokeHandleSocketClosed(client, 4200, null)
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"2.2","activity_timeout":120}}""",
            )
            client.flushEventThreadForTest()
            delay(50)

            assertNull(client.channel("private-cancel-reconnect"))
            assertEquals(1, authCalls)
            assertEquals(1, sentFrames.count { it.contains("\"event\":\"sockudo:subscribe\"") })
            client.close()
        }

    @Test
    fun `unsubscribe cancels LiveObjects before attach and after an ack awaiting its update`() =
        runBlocking {
            val sent = CopyOnWriteArrayList<String>()
            val client = recordingClient(sent, ChannelAuthorizationHandler { ChannelAuthorizationData(auth = "") })
            try {
                client.connect()
                client.flushEventThreadForTest()
                replayRaw(client, """{"event":"sockudo:connection_established","data":{"socket_id":"1.1"}}""")
                val pending = client.subscribe("pending").liveObject
                waitFor { sent.any { it.contains("sockudo:subscribe") } }
                val sync = async(start = CoroutineStart.UNDISPATCHED) { runCatching { pending.get() } }
                client.unsubscribe("pending")
                client.flushEventThreadForTest()
                assertEquals(ObjectSyncState.DISCONNECTED, pending.state.value)
                assertTrue(withTimeout(1_000) { sync.await().isFailure })

                val active = client.subscribe("active").liveObject
                waitFor { sent.any { it.contains("active") } }
                replayRaw(client, """{"event":"sockudo_internal:subscription_succeeded","channel":"active","data":{}}""")
                replayRaw(client, """{"event":"sockudo:object","channel":"active","data":{"serial":1,"value":{"map":{"entries":{}}}}}""")
                val root = active.get()
                assertEquals(0, root.size())
                val write = async(start = CoroutineStart.UNDISPATCHED) { runCatching { root.get("score").increment() } }
                val frame = JsonSupport.fromJsonElement(JsonSupport.decode(sent.last())) as Map<*, *>
                val id = (frame["data"] as Map<*, *>)["requestId"]
                replayRaw(client, """{"event":"sockudo:object_ack","channel":"active","data":{"requestId":"$id","serial":2}}""")
                yield()
                assertFalse(write.isCompleted)
                client.unsubscribe("active")
                client.flushEventThreadForTest()
                assertEquals(ObjectSyncState.DISCONNECTED, active.state.value)
                assertNull(root.size())
                assertTrue(withTimeout(1_000) { write.await().isFailure })
                client.subscribe("active")
                val stale = runCatching { withTimeout(1_000) { active.get() } }
                assertEquals("Channel disconnected", stale.exceptionOrNull()?.message)
            } finally {
                client.close()
            }
        }

    @Test
    fun `unsubscribe during pending and sent emits sockudo unsubscribe once subscription succeeds`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val client =
                recordingClient(
                    sentFrames = sentFrames,
                    authorizer = ChannelAuthorizationHandler { ChannelAuthorizationData(auth = "app-key:sig") },
                )

            client.connect()
            client.flushEventThreadForTest()
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            client.subscribe("private-cancel-ack")
            waitFor { sentFrames.any { it.contains("\"event\":\"sockudo:subscribe\"") } }

            client.unsubscribe("private-cancel-ack")
            client.flushEventThreadForTest()

            replayRaw(
                client,
                """{"event":"sockudo_internal:subscription_succeeded","channel":"private-cancel-ack","data":{}}""",
            )
            client.flushEventThreadForTest()

            assertNull(client.channel("private-cancel-ack"))
            assertTrue(
                sentFrames.any {
                    it.contains("\"event\":\"sockudo:unsubscribe\"") && it.contains("private-cancel-ack")
                },
                "Expected sockudo:unsubscribe after late subscription_succeeded, got: $sentFrames",
            )
            client.close()
        }

    @Test
    fun `connect cancels a pending scheduled retry and does not kill the new socket`() =
        runBlocking {
            val sockets = CopyOnWriteArrayList<RecordingWebSocket>()
            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            maxReconnectGapInSeconds = 0.25,
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, _ ->
                        RecordingWebSocket(request, CopyOnWriteArrayList()).also { sockets += it }
                    },
                )

            client.connect()
            client.flushEventThreadForTest()
            assertEquals(1, sockets.size)

            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            // Schedule a 250 ms retry (reconnectAttempts = 1 -> min(1.0, 0.25) = 0.25 s).
            setReconnectAttempts(client, 1)
            invokeHandleSocketClosed(client, 4100, null)

            // Explicitly call connect() before the scheduled retry fires.
            client.connect()
            client.flushEventThreadForTest()
            assertEquals(2, sockets.size)
            val manualSocket = sockets[1]

            // Wait past the original 250 ms retry timer and verify it was cancelled.
            delay(400)
            client.flushEventThreadForTest()

            assertEquals(2, sockets.size, "Pending retry should have been cancelled without opening a third socket")
            assertFalse(manualSocket.cancelled, "Manual connect socket must not be cancelled by stale retry")
            assertEquals(ConnectionState.CONNECTING, client.connectionState)
            client.close()
        }

    @Test
    fun `subscribe and connect after close do not wedge or throw`() {
        val client = testClient()
        client.close()

        val channel = client.subscribe("private-after-close")
        client.connect()
        client.unsubscribe("private-after-close")

        assertFalse(channel.subscriptionPending)
        assertEquals(ConnectionState.DISCONNECTED, client.connectionState)
    }

    @Test
    fun `legacy channel-less 4009 does not abort a channel still awaiting HTTP authorization`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val authGate = CompletableDeferred<ChannelAuthorizationData>()
            val authorizingStarted = CompletableDeferred<Unit>()
            val client =
                recordingClient(
                    sentFrames = sentFrames,
                    authorizer =
                        ChannelAuthorizationHandler { request ->
                            when (request.channelName) {
                                "private-sent" -> ChannelAuthorizationData(auth = "app-key:sent-sig")
                                "private-authorizing" -> {
                                    authorizingStarted.complete(Unit)
                                    authGate.await()
                                }
                                else -> ChannelAuthorizationData(auth = "app-key:other")
                            }
                        },
                )

            client.connect()
            client.flushEventThreadForTest()
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            val sentChannel = client.subscribe("private-sent")
            val authorizingChannel = client.subscribe("private-authorizing")
            val sentFailures = CopyOnWriteArrayList<SockudoAuthError>()
            val authorizingFailures = CopyOnWriteArrayList<SockudoAuthError>()
            sentChannel.bindChannelListener(
                object : SockudoChannelEventListener {
                    override fun onAuthenticationFailure(channel: SockudoChannel, error: SockudoAuthError) {
                        sentFailures += error
                    }
                },
            )
            authorizingChannel.bindChannelListener(
                object : SockudoChannelEventListener {
                    override fun onAuthenticationFailure(channel: SockudoChannel, error: SockudoAuthError) {
                        authorizingFailures += error
                    }
                },
            )

            waitFor { sentFrames.any { it.contains("private-sent") } }
            authorizingStarted.await()
            assertTrue(sentChannel.subscribeSent)
            assertTrue(authorizingChannel.subscriptionPending)
            assertFalse(authorizingChannel.subscribeSent)

            // Legacy server omits `channel` on 4009; only the wire-sent channel may be failed.
            replayRaw(
                client,
                """{"event":"sockudo:error","data":{"code":4009,"message":"Invalid signature"}}""",
            )
            client.flushEventThreadForTest()

            assertEquals(1, sentFailures.size)
            assertFalse(sentChannel.subscriptionPending)
            assertTrue(authorizingFailures.isEmpty(), "Authorizing channel must not receive 4009 before subscribe is sent")
            assertTrue(authorizingChannel.subscriptionPending)
            assertFalse(authorizingChannel.subscribeSent)

            // Completing authorization for private-authorizing must still send subscribe and succeed.
            authGate.complete(ChannelAuthorizationData(auth = "app-key:authorizing-sig"))
            waitFor { sentFrames.any { it.contains("app-key:authorizing-sig") } }
            assertTrue(authorizingChannel.subscribeSent)

            replayRaw(
                client,
                """{"event":"sockudo_internal:subscription_succeeded","channel":"private-authorizing","data":{}}""",
            )
            client.flushEventThreadForTest()

            assertTrue(authorizingChannel.isSubscribed)
            assertTrue(authorizingFailures.isEmpty())
            client.close()
        }

    @Test
    fun `stale initial authTokenProvider fetch after disconnect and reconnect does not open a duplicate socket`() =
        runBlocking {
            val sockets = CopyOnWriteArrayList<RecordingWebSocket>()
            val firstTokenContinuation = CompletableDeferred<Continuation<String>>()
            var tokenCallCount = 0
            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            protocolVersion = 2,
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            authTokenProvider =
                                ClientAuthTokenProvider {
                                    tokenCallCount += 1
                                    if (tokenCallCount == 1) {
                                        // Use non-cancellable suspendCoroutine so the stale completion actually runs.
                                        suspendCoroutine { cont -> firstTokenContinuation.complete(cont) }
                                    } else {
                                        "token-second"
                                    }
                                },
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, _ ->
                        RecordingWebSocket(request, CopyOnWriteArrayList()).also { sockets += it }
                    },
                )

            client.connect()
            val staleContinuation = firstTokenContinuation.await()
            assertEquals(0, sockets.size)

            client.disconnect()
            client.flushEventThreadForTest()

            client.connect()
            waitFor { sockets.size == 1 }
            assertTrue(sockets[0].request().url.toString().contains("token=token-second"))

            // Resume the stale first token fetch; TransportState.FetchingInitialToken attemptId must reject it.
            staleContinuation.resume("token-stale")
            client.flushEventThreadForTest()
            delay(50)

            assertEquals(1, sockets.size, "Stale token fetch must not open a duplicate WebSocket")
            assertEquals(sockets[0], getWebSocket(client))
            assertFalse(sockets[0].cancelled)
            assertFalse(sockets[0].closed)
            client.close()
        }

    @Test
    fun `stale user signIn auth completion after reconnect does not send signin for old socket`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val firstSignInContinuation = CompletableDeferred<Continuation<UserAuthenticationData>>()
            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            userAuthentication =
                                UserAuthenticationOptions(
                                    customHandler =
                                        UserAuthenticationHandler { request ->
                                            if (request.socketId == "1.1") {
                                                suspendCoroutine { cont -> firstSignInContinuation.complete(cont) }
                                            } else {
                                                UserAuthenticationData(
                                                    auth = "app-key:signin-2.2",
                                                    userData = """{"id":"user-2"}""",
                                                )
                                            }
                                        },
                                ),
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, _ ->
                        RecordingWebSocket(request, sentFrames)
                    },
                )

            client.connect()
            client.flushEventThreadForTest()
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            client.signIn()
            val staleContinuation = firstSignInContinuation.await()

            invokeHandleSocketClosed(client, 4200, null)
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"2.2","activity_timeout":120}}""",
            )
            waitFor { sentFrames.any { it.contains("app-key:signin-2.2") } }

            staleContinuation.resume(
                UserAuthenticationData(
                    auth = "app-key:signin-1.1",
                    userData = """{"id":"user-1"}""",
                ),
            )
            client.flushEventThreadForTest()
            delay(50)

            assertFalse(
                sentFrames.any { it.contains("app-key:signin-1.1") },
                "Stale sign-in auth for old socket_id must not be sent: $sentFrames",
            )
            assertEquals(1, sentFrames.count { it.contains("\"event\":\"sockudo:signin\"") })
            client.close()
        }

    @Test
    fun `stale in-place token refresh after reconnect does not send auth frame on replacement socket`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val expiredRefreshContinuation = CompletableDeferred<Continuation<String>>()
            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            protocolVersion = 2,
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            authTokenProvider =
                                ClientAuthTokenProvider { request ->
                                    when (request.reason) {
                                        ClientAuthTokenReason.INITIAL -> "token-initial"
                                        ClientAuthTokenReason.EXPIRED ->
                                            suspendCoroutine { cont -> expiredRefreshContinuation.complete(cont) }
                                        ClientAuthTokenReason.RECONNECT -> "token-reconnect"
                                        ClientAuthTokenReason.REFRESH -> "token-refresh"
                                    }
                                },
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, _ ->
                        RecordingWebSocket(request, sentFrames)
                    },
                )

            client.connect()
            waitFor { getWebSocket(client) != null }
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            replayRaw(client, """{"event":"sockudo:token_expired","data":{"code":40142}}""")
            val staleContinuation = expiredRefreshContinuation.await()

            // Reconnect before the in-place refresh completes.
            invokeHandleSocketClosed(client, 4200, null)
            waitFor { getWebSocket(client) != null }
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"2.2","activity_timeout":120}}""",
            )

            staleContinuation.resume("token-stale-expired")
            client.flushEventThreadForTest()
            delay(50)

            assertFalse(
                sentFrames.any { it.contains("token-stale-expired") },
                "Stale in-place refresh must not send sockudo:auth on replacement socket: $sentFrames",
            )
            client.close()
        }

    @Test
    fun `initial authTokenProvider withTimeout transitions to FAILED and allows retry connect without disconnect`() =
        runBlocking {
            val sockets = CopyOnWriteArrayList<RecordingWebSocket>()
            val errors = CopyOnWriteArrayList<SockudoError>()
            var attempt = 0
            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            protocolVersion = 2,
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            authTokenProvider =
                                ClientAuthTokenProvider {
                                    attempt += 1
                                    if (attempt == 1) {
                                        withTimeout(20) {
                                            delay(5_000)
                                            "never"
                                        }
                                    } else {
                                        "token-after-timeout"
                                    }
                                },
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, _ ->
                        RecordingWebSocket(request, CopyOnWriteArrayList()).also { sockets += it }
                    },
                )
            client.bindConnectionListener(
                object : SockudoConnectionEventListener {
                    override fun onError(error: SockudoError) {
                        errors += error
                    }
                },
            )

            client.connect()
            waitFor { client.connectionState == ConnectionState.FAILED }
            assertTrue(errors.any { it.cause is TimeoutCancellationException })
            assertTrue(sockets.isEmpty())

            // Caller can retry connect() directly without needing to call disconnect() first.
            client.connect()
            waitFor { sockets.size == 1 }
            assertEquals(ConnectionState.CONNECTING, client.connectionState)
            assertTrue(sockets[0].request().url.toString().contains("token=token-after-timeout"))
            client.close()
        }

    @Test
    fun `channel authorizer withTimeout emits auth failure and allows resubscribe`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            var attempt = 0
            val client =
                recordingClient(
                    sentFrames = sentFrames,
                    authorizer =
                        ChannelAuthorizationHandler {
                            attempt += 1
                            if (attempt == 1) {
                                withTimeout(20) {
                                    delay(5_000)
                                    ChannelAuthorizationData(auth = "never")
                                }
                            } else {
                                ChannelAuthorizationData(auth = "app-key:after-timeout")
                            }
                        },
                )

            client.connect()
            client.flushEventThreadForTest()
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )

            val channel = client.subscribe("private-timeout")
            val failures = CopyOnWriteArrayList<SockudoAuthError>()
            channel.bindChannelListener(
                object : SockudoChannelEventListener {
                    override fun onAuthenticationFailure(channel: SockudoChannel, error: SockudoAuthError) {
                        failures += error
                    }
                },
            )

            waitFor { failures.size == 1 }
            assertTrue(failures[0].cause is TimeoutCancellationException)
            assertFalse(channel.subscriptionPending)

            client.subscribe("private-timeout")
            waitFor { sentFrames.any { it.contains("app-key:after-timeout") } }
            assertTrue(channel.subscribeSent)
            client.close()
        }

    @Test
    fun `proactive JWT refresh overlapping slow handshake still sends auth and continues refreshing`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val firstRefreshStarted = CompletableDeferred<Unit>()
            val releaseFirstRefresh = CompletableDeferred<Unit>()
            val secondRefreshSeen = CompletableDeferred<Unit>()
            var refreshCalls = 0
            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            protocolVersion = 2,
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            authTokenProvider =
                                ClientAuthTokenProvider { request ->
                                    when (request.reason) {
                                        ClientAuthTokenReason.INITIAL -> immediateRefreshJwt("initial")
                                        ClientAuthTokenReason.REFRESH -> {
                                            refreshCalls += 1
                                            if (refreshCalls == 1) {
                                                firstRefreshStarted.complete(Unit)
                                                releaseFirstRefresh.await()
                                                immediateRefreshJwt("refresh-1")
                                            } else {
                                                secondRefreshSeen.complete(Unit)
                                                longLivedJwt("refresh-2")
                                            }
                                        }
                                        else -> longLivedJwt("other")
                                    }
                                },
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, _ ->
                        RecordingWebSocket(request, sentFrames)
                    },
                )

            client.connect()
            firstRefreshStarted.await()
            assertNull(client.socketId)

            // Handshake finishes while refresh #1 is suspended (socketId transitions null -> "1.1").
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )
            releaseFirstRefresh.complete(Unit)

            secondRefreshSeen.await()
            waitFor { sentFrames.count { it.contains("\"event\":\"sockudo:auth\"") } >= 2 }
            assertEquals(2, refreshCalls)
            client.close()
        }

    @Test
    fun `proactive JWT refresh completing before handshake still fires next refresh after connection_established`() =
        runBlocking {
            val sentFrames = CopyOnWriteArrayList<String>()
            val firstRefreshCompleted = CompletableDeferred<Unit>()
            val allowSecondRefresh = CompletableDeferred<Unit>()
            val secondRefreshSeen = CompletableDeferred<Unit>()
            var refreshCalls = 0
            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            protocolVersion = 2,
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            authTokenProvider =
                                ClientAuthTokenProvider { request ->
                                    when (request.reason) {
                                        ClientAuthTokenReason.INITIAL -> immediateRefreshJwt("initial")
                                        ClientAuthTokenReason.REFRESH -> {
                                            refreshCalls += 1
                                            if (refreshCalls == 1) {
                                                firstRefreshCompleted.complete(Unit)
                                                // Short-lived JWT so the timer for refresh #2 is scheduled before handshake
                                                // and wakes after connection_established assigns socketId.
                                                unsignedJwt(
                                                    mapOf(
                                                        "sub" to "refresh-1",
                                                        "exp" to (System.currentTimeMillis() / 1000L + 1),
                                                    ),
                                                )
                                            } else {
                                                allowSecondRefresh.await()
                                                secondRefreshSeen.complete(Unit)
                                                longLivedJwt("refresh-2")
                                            }
                                        }
                                        else -> longLivedJwt("other")
                                    }
                                },
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { _, request, _ ->
                        RecordingWebSocket(request, sentFrames)
                    },
                )

            client.connect()
            firstRefreshCompleted.await()
            waitFor { sentFrames.count { it.contains("\"event\":\"sockudo:auth\"") } == 1 }
            assertNull(client.socketId)

            // Handshake finishes after refresh #1 already scheduled refresh #2 with (session1, socketId=null).
            replayRaw(
                client,
                """{"event":"sockudo:connection_established","data":{"socket_id":"1.1","activity_timeout":120}}""",
            )
            allowSecondRefresh.complete(Unit)

            secondRefreshSeen.await()
            waitFor { sentFrames.count { it.contains("\"event\":\"sockudo:auth\"") } >= 2 }
            assertEquals(2, refreshCalls)
            client.close()
        }

    private fun immediateRefreshJwt(subject: String): String {
        val nowSeconds = System.currentTimeMillis() / 1000L
        return unsignedJwt(
            mapOf(
                "sub" to subject,
                "iat" to (nowSeconds - 10),
                "exp" to (nowSeconds + 1),
            ),
        )
    }

    private fun longLivedJwt(subject: String): String {
        val nowSeconds = System.currentTimeMillis() / 1000L
        return unsignedJwt(
            mapOf(
                "sub" to subject,
                "iat" to nowSeconds,
                "exp" to (nowSeconds + 3600),
            ),
        )
    }

    private fun unsignedJwt(payload: Map<String, Any?>): String {
        val header =
            Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString("""{"alg":"none","typ":"JWT"}""".toByteArray(StandardCharsets.UTF_8))
        val body =
            Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(JsonSupport.encode(payload).toByteArray(StandardCharsets.UTF_8))
        return "$header.$body.signature"
    }

    private class RecordingWebSocket(
        private val originalRequest: Request,
        private val sentFrames: CopyOnWriteArrayList<String>,
    ) : WebSocket {
        @Volatile
        var cancelled: Boolean = false
            private set

        @Volatile
        var closed: Boolean = false
            private set

        override fun request(): Request = originalRequest

        override fun queueSize(): Long = 0L

        override fun send(text: String): Boolean {
            sentFrames += text
            return true
        }

        override fun send(bytes: ByteString): Boolean = true

        override fun close(code: Int, reason: String?): Boolean {
            closed = true
            return true
        }

        override fun cancel() {
            cancelled = true
        }
    }

    private fun recordingClient(
        sentFrames: CopyOnWriteArrayList<String>,
        authorizer: ChannelAuthorizationHandler,
    ): SockudoClient =
        SockudoClient(
            key = "app-key",
            options =
                SockudoOptions(
                    cluster = "local",
                    forceTls = false,
                    enabledTransports = listOf(SockudoTransport.ws),
                    wsHost = "127.0.0.1",
                    wsPort = 6001,
                    channelAuthorization = ChannelAuthorizationOptions(customHandler = authorizer),
                ),
            httpClient = OkHttpClient(),
            webSocketFactory = { _, request, _ ->
                RecordingWebSocket(request, sentFrames)
            },
        )

    private fun testClient(maxReconnectAttempts: Int? = 6): SockudoClient =
        SockudoClient(
            "app-key",
            SockudoOptions(
                cluster = "local",
                forceTls = false,
                enabledTransports = listOf(SockudoTransport.ws),
                wsHost = "127.0.0.1",
                wsPort = 6001,
                maxReconnectAttempts = maxReconnectAttempts,
            ),
        )

    private fun replayRaw(client: SockudoClient, raw: String) {
        client.processRawForTest(raw)
    }

    private fun invokeHandleSocketClosed(client: SockudoClient, code: Int, reason: String?) {
        client.closeSocketForTest(code, reason)
    }

    private fun getWebSocket(client: SockudoClient): WebSocket? = client.activeWebSocketForTest()

    private fun getReconnectAttempts(client: SockudoClient): Int {
        val field = SockudoClient::class.java.getDeclaredField("reconnectAttempts")
        field.isAccessible = true
        return field.getInt(client)
    }

    private fun setReconnectAttempts(client: SockudoClient, attempts: Int) {
        val field = SockudoClient::class.java.getDeclaredField("reconnectAttempts")
        field.isAccessible = true
        field.setInt(client, attempts)
    }

    private suspend fun waitFor(timeoutMs: Long = 2_000, condition: () -> Boolean) {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            if (condition()) return
            delay(20)
        }
        error("Timed out waiting for condition")
    }
}
