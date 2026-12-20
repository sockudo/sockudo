package io.sockudo.client

import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.Continuation
import kotlin.coroutines.resume
import kotlin.coroutines.suspendCoroutine
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString

class TransportSliceTest {

    // -------------------------------------------------------------------------
    // K1: Server-initiated closes & Blocker 2 close-action ordering
    // -------------------------------------------------------------------------

    @Test
    fun `K1 onClosing replies 1000 and null without echoing reserved code or oversized reason`() =
        runBlocking {
            val harness = FakeWebSocketHarness()
            val client = harness.newClient()
            try {
                client.connect()
                val first = harness.awaitSocket(0)
                first.deliverHandshake("1.1")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED }

                first.deliverClosing(1005, "x".repeat(200))

                assertEquals(listOf<Pair<Int, String?>>(1000 to null), first.socket.closeCalls)
            } finally {
                client.close()
            }
        }

    @Test
    fun `K1 racing onClosing onClosed and onFailure triggers exactly one reconnect`() =
        runBlocking {
            val timers = ControllableTimers()
            val harness = FakeWebSocketHarness(timers = timers)
            val client = harness.newClient()
            try {
                client.connect()
                val first = harness.awaitSocket(0)
                first.deliverHandshake("1.1")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED }

                first.deliverClosing(4200, "restart")
                first.deliverClosed(4200, "restart")
                first.deliverFailure(RuntimeException("late tcp reset"))

                val retryTimer = timers.awaitNext(Duration.ZERO)
                retryTimer.fire()

                val second = harness.awaitSocket(1)
                second.deliverHandshake("2.2")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }
                client.flushEventThreadForTest()

                assertEquals(2, harness.openedSockets.size)
                assertEquals(listOf<Pair<Int, String?>>(1000 to null), first.socket.closeCalls)
                assertFalse(second.socket.cancelled)
                assertFalse(second.socket.closed)
            } finally {
                client.close()
            }
        }

    @Test
    fun `K1 stale generation callbacks do not affect replacement socket`() =
        runBlocking {
            val timers = ControllableTimers()
            val harness = FakeWebSocketHarness(timers = timers)
            val client = harness.newClient()
            try {
                client.connect()
                val first = harness.awaitSocket(0)
                first.deliverHandshake("1.1")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED }

                first.deliverClosed(4200, "")
                timers.awaitNext(Duration.ZERO).fire()
                val second = harness.awaitSocket(1)
                second.deliverHandshake("2.2")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }

                first.deliverClosing(4001, "stale")
                first.deliverClosed(4001, "stale")
                first.deliverFailure(RuntimeException("stale"))
                client.flushEventThreadForTest()

                assertEquals(2, harness.openedSockets.size)
                assertEquals(ConnectionState.CONNECTED, client.connectionState)
                assertEquals("2.2", client.socketId)
                assertFalse(second.socket.cancelled)
                assertFalse(second.socket.closed)
            } finally {
                client.close()
            }
        }

    @Test
    fun `K1 close 4000 applies TLS upgrade before onError connect opens WSS exactly once`() =
        runBlocking {
            val timers = ControllableTimers()
            val harness = FakeWebSocketHarness(timers = timers)
            val client =
                harness.newClient(
                    forceTls = false,
                    enabledTransports = listOf(SockudoTransport.ws, SockudoTransport.wss),
                )
            try {
                var reconnectedFromError = false
                client.bindConnectionListener(
                    object : SockudoConnectionEventListener {
                        override fun onError(error: SockudoError) {
                            if (!reconnectedFromError) {
                                reconnectedFromError = true
                                client.connect()
                            }
                        }
                    },
                )

                client.connect()
                val first = harness.awaitSocket(0)
                assertEquals("http", first.request.url.scheme, "Initial connection should use WS (http)")
                first.deliverHandshake("1.1")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED }

                first.deliverClosed(4000, "TLS required")

                val second = harness.awaitSocket(1)
                client.flushEventThreadForTest()

                assertTrue(client.shouldUseTls, "4000 must enable TLS before onError runs")
                assertEquals("https", second.request.url.scheme, "Replacement must use WSS (https)")
                assertEquals(2, harness.openedSockets.size, "Must open WSS replacement exactly once")
                assertFalse(
                    timers.records.any { it.duration == Duration.ZERO && !it.cancelled },
                    "Listener connect() must suppress duplicate zero-delay retry timer",
                )

                second.deliverHandshake("2.2")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }
                assertFalse(second.socket.cancelled)
                assertFalse(second.socket.closed)
            } finally {
                client.close()
            }
        }

    @Test
    fun `K1 listener disconnect and replacement connect on close and failure prevent duplicate retries`() =
        runBlocking {
            for (triggerViaFailure in listOf(false, true)) {
                for (action in listOf("disconnect", "connect")) {
                    val timers = ControllableTimers()
                    val harness = FakeWebSocketHarness(timers = timers)
                    val client = harness.newClient(unavailableTimeout = 10.seconds)
                    try {
                        var acted = false
                        client.bindConnectionListener(
                            object : SockudoConnectionEventListener {
                                override fun onError(error: SockudoError) {
                                    if (!acted) {
                                        acted = true
                                        if (action == "disconnect") client.disconnect() else client.connect()
                                    }
                                }
                            },
                        )

                        client.connect()
                        val first = harness.awaitSocket(0)
                        first.deliverHandshake("1.1")
                        awaitCondition { client.connectionState == ConnectionState.CONNECTED }

                        val timersBefore = timers.records.size
                        if (triggerViaFailure) {
                            first.deliverFailure(RuntimeException("socket drop"))
                        } else {
                            first.deliverClosed(4100, "server restarting")
                        }

                        if (action == "disconnect") {
                            awaitCondition { client.connectionState == ConnectionState.DISCONNECTED }
                            client.flushEventThreadForTest()
                            assertEquals(1, harness.openedSockets.size)
                            assertEquals(timersBefore, timers.records.size, "No retry timer after disconnect()")
                        } else {
                            val replacement = harness.awaitSocket(1)
                            replacement.deliverHandshake("2.2")
                            awaitCondition { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }
                            client.flushEventThreadForTest()
                            assertEquals(2, harness.openedSockets.size)
                            assertFalse(replacement.socket.cancelled)
                            assertFalse(replacement.socket.closed)
                            assertTrue(
                                timers.records.drop(timersBefore).none { it.duration == Duration.ZERO },
                                "No duplicate retry timer should be armed when onError calls connect()",
                            )
                        }
                    } finally {
                        client.close()
                    }
                }
            }
        }

    // -------------------------------------------------------------------------
    // K2: Attempt-scoped unavailableTimeout watchdog & bounded off-thread token
    // -------------------------------------------------------------------------

    @Test
    fun `K2 single watchdog spans token fetch and socket handshake without re-arming`() =
        runBlocking {
            val timers = ControllableTimers()
            val tokenGate = CompletableDeferred<String>()
            val tokenStarted = CountDownLatch(1)
            val states = CopyOnWriteArrayList<ConnectionState>()
            val harness = FakeWebSocketHarness(timers = timers)
            val client =
                harness.newClient(
                    protocolVersion = 2,
                    unavailableTimeout = 10.seconds,
                    maxReconnectAttempts = 3,
                    authTokenProvider =
                        ClientAuthTokenProvider {
                            tokenStarted.countDown()
                            tokenGate.await()
                        },
                )
            try {
                client.bindConnectionListener(
                    object : SockudoConnectionEventListener {
                        override fun onConnectionStateChange(change: ConnectionStateChange) {
                            states += change.current
                        }
                    },
                )

                val channel = client.subscribe("public-updates")
                client.connect()
                assertTrue(tokenStarted.await(2, TimeUnit.SECONDS))

                // Watchdog armed BEFORE token fetch finishes.
                val watchdog = timers.awaitAt(0)
                assertEquals(10.seconds, watchdog.duration)
                assertFalse(watchdog.cancelled)

                // Token completes -> socket opens -> SAME watchdog stays armed (no second timer).
                tokenGate.complete("tok-1")
                val first = harness.awaitSocket(0)
                client.flushEventThreadForTest()
                assertEquals(1, timers.records.size, "Watchdog must not re-arm after token success")
                assertFalse(watchdog.cancelled)

                // Firing that single watchdog cancels socket 0, resets channels, emits UNAVAILABLE, schedules retry.
                watchdog.fire()
                val retryTimer = timers.awaitAt(1)
                assertEquals(Duration.ZERO, retryTimer.duration)
                assertTrue(first.socket.cancelled)
                assertFalse(channel.isSubscribed)
                assertEquals(listOf(ConnectionState.CONNECTING, ConnectionState.UNAVAILABLE), states)

                retryTimer.fire()
                val second = harness.awaitSocket(1)
                second.deliverHandshake("2.2")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }
                awaitCondition { second.socket.sentFrames.any { it.contains("public-updates") } }
                assertTrue(timers.awaitAt(2).cancelled, "Attempt 2 watchdog must cancel on handshake")
            } finally {
                client.close()
            }
        }

    @Test
    fun `K2 stale non-cancellable watchdog wake never tears down replacement or connected socket`() =
        runBlocking {
            val firstWatchdogCont = CompletableDeferred<Continuation<Unit>>()
            val secondWatchdogCancelled = CompletableDeferred<Unit>()
            val timerCall = AtomicInteger(0)
            val harness =
                FakeWebSocketHarness(
                    customTimerDelay = { _ ->
                        when (timerCall.incrementAndGet()) {
                            1 -> suspendCoroutine { cont -> firstWatchdogCont.complete(cont) }
                            2 ->
                                try {
                                    CompletableDeferred<Unit>().await()
                                } catch (e: CancellationException) {
                                    secondWatchdogCancelled.complete(Unit)
                                    throw e
                                }
                            else -> CompletableDeferred<Unit>().await()
                        }
                    },
                )
            val client = harness.newClient(unavailableTimeout = 10.seconds)
            try {
                client.connect()
                val first = harness.awaitSocket(0)
                val staleCont = withTimeout(2_000) { firstWatchdogCont.await() }

                // Replace attempt #1 with attempt #2.
                client.disconnect()
                client.connect()
                val second = harness.awaitSocket(1)
                assertTrue(first.socket.closed)

                // Resume stale attempt #1 watchdog while attempt #2 is Connecting; socket #2 must stay intact.
                staleCont.resume(Unit)
                client.flushEventThreadForTest()
                assertEquals(ConnectionState.CONNECTING, client.connectionState)
                assertEquals(second.socket, client.activeWebSocketForTest())
                assertFalse(second.socket.cancelled)

                // Complete handshake on attempt #2; its watchdog is cancelled.
                second.deliverHandshake("2.2")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED }
                withTimeout(2_000) { secondWatchdogCancelled.await() }
            } finally {
                client.close()
            }
        }

    @Test
    fun `K2 watchdog respects maxReconnectAttempts exhaustion`() =
        runBlocking {
            for (maxAttempts in listOf(0, 1)) {
                val timers = ControllableTimers()
                val states = CopyOnWriteArrayList<ConnectionState>()
                val harness = FakeWebSocketHarness(timers = timers)
                val client =
                    harness.newClient(
                        unavailableTimeout = 10.seconds,
                        maxReconnectAttempts = maxAttempts,
                    )
                try {
                    client.bindConnectionListener(
                        object : SockudoConnectionEventListener {
                            override fun onConnectionStateChange(change: ConnectionStateChange) {
                                states += change.current
                            }
                        },
                    )

                    client.connect()
                    harness.awaitSocket(0)
                    timers.awaitAt(0).fire()

                    if (maxAttempts == 1) {
                        timers.awaitAt(1).fire() // retry delay
                        harness.awaitSocket(1)
                        timers.awaitAt(2).fire() // retry attempt watchdog
                    }

                    awaitCondition { client.connectionState == ConnectionState.DISCONNECTED }
                    client.flushEventThreadForTest()

                    assertEquals(maxAttempts + 1, harness.openedSockets.size)
                    assertTrue(harness.openedSockets.all { it.socket.cancelled })
                    assertEquals(maxAttempts + 1, states.count { it == ConnectionState.UNAVAILABLE })
                    assertEquals(ConnectionState.DISCONNECTED, states.last())
                } finally {
                    client.close()
                }
            }
        }

    @Test
    fun `K2 listener disconnect close and connect from UNAVAILABLE suppress backoff retry`() =
        runBlocking {
            for (action in listOf("disconnect", "close", "connect")) {
                val timers = ControllableTimers()
                val states = CopyOnWriteArrayList<ConnectionState>()
                val harness = FakeWebSocketHarness(timers = timers)
                val client = harness.newClient(unavailableTimeout = 10.seconds, maxReconnectAttempts = 3)
                try {
                    var acted = false
                    client.bindConnectionListener(
                        object : SockudoConnectionEventListener {
                            override fun onConnectionStateChange(change: ConnectionStateChange) {
                                states += change.current
                                if (change.current == ConnectionState.UNAVAILABLE && !acted) {
                                    acted = true
                                    when (action) {
                                        "disconnect" -> client.disconnect()
                                        "close" -> client.close()
                                        "connect" -> client.connect()
                                    }
                                }
                            }
                        },
                    )

                    client.connect()
                    val first = harness.awaitSocket(0)
                    timers.awaitAt(0).fire()

                    when (action) {
                        "disconnect", "close" -> {
                            awaitCondition { client.connectionState == ConnectionState.DISCONNECTED }
                            if (action == "disconnect") client.flushEventThreadForTest()
                            assertTrue(first.socket.cancelled)
                            assertEquals(1, harness.openedSockets.size)
                            assertEquals(1, timers.records.size, "No retry timer should be scheduled after $action")
                            assertEquals(
                                listOf(ConnectionState.CONNECTING, ConnectionState.UNAVAILABLE, ConnectionState.DISCONNECTED),
                                states,
                            )
                        }
                        "connect" -> {
                            val second = harness.awaitSocket(1)
                            client.flushEventThreadForTest()
                            assertTrue(first.socket.cancelled)
                            assertFalse(second.socket.cancelled)
                            assertEquals(2, harness.openedSockets.size)
                            assertEquals(
                                listOf(ConnectionState.CONNECTING, ConnectionState.UNAVAILABLE, ConnectionState.CONNECTING),
                                states,
                            )
                            assertTrue(
                                timers.records.none { it.duration == Duration.ZERO },
                                "Manual connect() must not leave a backoff retry timer",
                            )
                            second.deliverHandshake("2.2")
                            awaitCondition { client.connectionState == ConnectionState.CONNECTED }
                        }
                    }
                } finally {
                    client.close()
                }
            }
        }

    @OptIn(ExperimentalCoroutinesApi::class)
    @Test
    fun `K2 blocking authTokenProvider runs off event thread, late completion settles safely, and workers stay bounded`() =
        runBlocking {
            val timers = ControllableTimers()
            val providerStarted = CountDownLatch(1)
            val releaseFirst = CountDownLatch(1)
            val firstCoroutineDone = CountDownLatch(1)
            val providerThread = AtomicReference<String?>()
            val callCount = AtomicInteger(0)
            val harness = FakeWebSocketHarness(timers = timers)

            val client =
                harness.newClient(
                    protocolVersion = 2,
                    unavailableTimeout = 10.seconds,
                    maxReconnectAttempts = 3,
                    authTokenProvider =
                        ClientAuthTokenProvider {
                            val call = callCount.incrementAndGet()
                            if (call == 1) {
                                currentCoroutineContext()[Job]?.parent?.invokeOnCompletion {
                                    firstCoroutineDone.countDown()
                                }
                                providerThread.set(Thread.currentThread().name)
                                providerStarted.countDown()
                                assertTrue(releaseFirst.await(5, TimeUnit.SECONDS), "Test must release blocked provider")
                                "stale-blocked-token"
                            } else {
                                "fresh-retry-token"
                            }
                        },
                )
            try {
                client.connect()
                assertTrue(providerStarted.await(2, TimeUnit.SECONDS))
                assertFalse(
                    assertNotNull(providerThread.get()).startsWith("sockudo-event"),
                    "authTokenProvider must run off sockudo-event",
                )

                // Watchdog fires while provider #1 is blocked synchronously -> retry #2 succeeds on permit #2.
                timers.awaitAt(0).fire()
                timers.awaitAt(1).fire()
                val retrySocket = harness.awaitSocket(0)
                assertTrue(retrySocket.request.url.toString().contains("token=fresh-retry-token"))
                retrySocket.deliverHandshake("2.2")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }

                // Release blocked provider #1 and wait for its entire attempt coroutine to finish on sockudo-event.
                releaseFirst.countDown()
                assertTrue(firstCoroutineDone.await(3, TimeUnit.SECONDS), "Stale attempt coroutine must complete")
                client.flushEventThreadForTest()

                assertEquals(1, harness.openedSockets.size)
                assertEquals(ConnectionState.CONNECTED, client.connectionState)
                assertEquals("2.2", client.socketId)
                assertFalse(retrySocket.socket.cancelled)
            } finally {
                releaseFirst.countDown()
                client.close()
            }

            // Prove permanently blocked providers cannot accumulate unbounded IO workers across retries.
            val boundedTimers = ControllableTimers()
            val releaseHung = CountDownLatch(1)
            val activeBlocked = AtomicInteger(0)
            val maxConcurrentBlocked = AtomicInteger(0)
            val firstBlocked = CountDownLatch(1)
            val secondBlocked = CountDownLatch(1)
            val boundedHarness = FakeWebSocketHarness(timers = boundedTimers)
            val boundedClient =
                boundedHarness.newClient(
                    protocolVersion = 2,
                    unavailableTimeout = 10.seconds,
                    maxReconnectAttempts = 5,
                    authTokenProvider =
                        ClientAuthTokenProvider {
                            val current = activeBlocked.incrementAndGet()
                            maxConcurrentBlocked.accumulateAndGet(current, ::maxOf)
                            if (current == 1) firstBlocked.countDown()
                            if (current == 2) secondBlocked.countDown()
                            try {
                                assertTrue(releaseHung.await(5, TimeUnit.SECONDS))
                            } finally {
                                activeBlocked.decrementAndGet()
                            }
                            "never-used"
                        },
                )
            try {
                boundedClient.connect()
                // Wait for attempts 0 and 1 to occupy both IO permits before firing their watchdogs,
                // then drive remaining retries through watchdog expiry.
                var timerIndex = 0
                repeat(5) { attempt ->
                    if (attempt == 0) assertTrue(firstBlocked.await(2, TimeUnit.SECONDS))
                    if (attempt == 1) assertTrue(secondBlocked.await(2, TimeUnit.SECONDS))
                    boundedTimers.awaitAt(timerIndex++).fire() // attempt watchdog
                    boundedTimers.awaitAt(timerIndex++).fire() // retry delay
                }
                boundedTimers.awaitAt(timerIndex).fire() // final attempt watchdog -> maxReconnectAttempts reached
                awaitCondition { boundedClient.connectionState == ConnectionState.DISCONNECTED }

                assertEquals(2, maxConcurrentBlocked.get(), "Blocked IO workers must be bounded to 2 permits")
                assertEquals(0, boundedHarness.openedSockets.size)
            } finally {
                releaseHung.countDown()
                boundedClient.close()
            }
        }

    @OptIn(ExperimentalCoroutinesApi::class)
    @Test
    fun `K2 late non-cancellable suspendCoroutine token completion settles safely after watchdog`() =
        runBlocking {
            val timers = ControllableTimers()
            val firstCont = CompletableDeferred<Continuation<String>>()
            val firstCoroutineDone = CountDownLatch(1)
            val callCount = AtomicInteger(0)
            val harness = FakeWebSocketHarness(timers = timers)
            val client =
                harness.newClient(
                    protocolVersion = 2,
                    unavailableTimeout = 10.seconds,
                    maxReconnectAttempts = 2,
                    authTokenProvider =
                        ClientAuthTokenProvider {
                            if (callCount.incrementAndGet() == 1) {
                                currentCoroutineContext()[Job]?.parent?.invokeOnCompletion {
                                    firstCoroutineDone.countDown()
                                }
                                suspendCoroutine { cont -> firstCont.complete(cont) }
                            } else {
                                "token-attempt-2"
                            }
                        },
                )
            try {
                client.connect()
                val staleCont = withTimeout(2_000) { firstCont.await() }

                timers.awaitAt(0).fire() // attempt 1 watchdog
                timers.awaitAt(1).fire() // retry delay
                val secondSocket = harness.awaitSocket(0)
                secondSocket.deliverHandshake("2.2")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED }

                staleCont.resume("token-attempt-1-late")
                assertTrue(firstCoroutineDone.await(3, TimeUnit.SECONDS), "Stale attempt coroutine must complete")
                client.flushEventThreadForTest()

                assertEquals(1, harness.openedSockets.size)
                assertEquals(ConnectionState.CONNECTED, client.connectionState)
                assertEquals("2.2", client.socketId)
                assertFalse(secondSocket.socket.cancelled)
            } finally {
                client.close()
            }
        }

    // -------------------------------------------------------------------------
    // K3: Default HTTP callTimeout & derived WebSocket readTimeout(0)
    // -------------------------------------------------------------------------

    @Test
    fun `K3 default client uses 15s callTimeout and derived WebSocket disables readTimeout for V1 and V2`() =
        runBlocking {
            val defaultClient =
                SockudoClient(
                    "app-key",
                    SockudoOptions(
                        cluster = "local",
                        forceTls = false,
                        enabledTransports = listOf(SockudoTransport.ws),
                        wsHost = "127.0.0.1",
                        wsPort = 6001,
                    ),
                )
            try {
                assertEquals(15_000, defaultClient.httpClient.callTimeoutMillis)
                assertTrue(defaultClient.httpClient.readTimeoutMillis > 0)
            } finally {
                defaultClient.close()
            }

            val injected =
                OkHttpClient.Builder()
                    .connectTimeout(4, TimeUnit.SECONDS)
                    .readTimeout(2, TimeUnit.SECONDS)
                    .writeTimeout(3, TimeUnit.SECONDS)
                    .callTimeout(7, TimeUnit.SECONDS)
                    .build()

            for (protocolVersion in listOf(1, 2)) {
                val harness = FakeWebSocketHarness()
                val client =
                    harness.newClient(
                        protocolVersion = protocolVersion,
                        activityTimeout = 45.seconds,
                        httpClient = injected,
                    )
                try {
                    client.connect()
                    val opened = harness.awaitSocket(0)

                    assertEquals(2_000, client.httpClient.readTimeoutMillis)
                    assertEquals(0, opened.client.readTimeoutMillis)
                    assertEquals(4_000, opened.client.connectTimeoutMillis)
                    assertEquals(3_000, opened.client.writeTimeoutMillis)
                    assertEquals(7_000, opened.client.callTimeoutMillis)
                    assertEquals(if (protocolVersion == 2) 45_000 else 0, opened.client.pingIntervalMillis)
                } finally {
                    client.close()
                }
            }
        }

    // -------------------------------------------------------------------------
    // K4: Remove cross-socket heartbeat timeout ratcheting
    // -------------------------------------------------------------------------

    @Test
    fun `K4 V2 native pingInterval stays pinned to configured activityTimeout across handshakes`() =
        runBlocking {
            val timers = ControllableTimers()
            val harness = FakeWebSocketHarness(timers = timers)
            val client = harness.newClient(protocolVersion = 2, activityTimeout = 30.seconds)
            try {
                client.connect()
                val first = harness.awaitSocket(0)
                assertEquals(30_000, first.client.pingIntervalMillis)

                first.deliverHandshake("1.1", activityTimeoutSeconds = 2)
                awaitCondition { client.connectionState == ConnectionState.CONNECTED }

                first.deliverClosed(4200, "")
                timers.awaitNext(Duration.ZERO).fire()
                val second = harness.awaitSocket(1)
                assertEquals(30_000, second.client.pingIntervalMillis)

                second.deliverHandshake("2.2", activityTimeoutSeconds = 120)
                awaitCondition { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }

                second.deliverClosed(4200, "")
                timers.awaitNext(Duration.ZERO).fire()
                val third = harness.awaitSocket(2)
                assertEquals(30_000, third.client.pingIntervalMillis)
            } finally {
                client.close()
            }
        }

    @Test
    fun `K4 V1 negotiates effective activity timer per socket and resets on reconnect without ratcheting`() =
        runBlocking {
            val timers = ControllableTimers()
            val harness = FakeWebSocketHarness(timers = timers)
            val client =
                harness.newClient(
                    protocolVersion = 1,
                    activityTimeout = 10.seconds,
                    pongTimeout = 5.seconds,
                )
            try {
                client.connect()
                val first = harness.awaitSocket(0)
                assertEquals(0, first.client.pingIntervalMillis)

                // Low handshake (2s) immediately arms a 2s V1 activity timer (cancelling pre-handshake timer).
                first.deliverHandshake("1.1", activityTimeoutSeconds = 2, v1 = true)
                awaitCondition { client.connectionState == ConnectionState.CONNECTED }
                val socket1Activity = timers.awaitNext(2.seconds)
                assertFalse(socket1Activity.cancelled)

                // Firing socket 1's 2s activity timer sends pusher:ping and arms 5s pongTimeout.
                socket1Activity.fire()
                awaitCondition { first.socket.sentFrames.any { it.contains("\"event\":\"pusher:ping\"") } }
                val socket1Pong = timers.awaitNext(5.seconds)
                assertFalse(socket1Pong.cancelled)

                // Reconnect + high handshake (60s): activity timer resets and caps at configured 10s (not 2s).
                first.deliverClosed(4200, "")
                timers.awaitNext(Duration.ZERO).fire()
                val second = harness.awaitSocket(1)
                second.deliverHandshake("2.2", activityTimeoutSeconds = 60, v1 = true)
                awaitCondition { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }
                client.flushEventThreadForTest()
                val activeAfterSocket2 = timers.activeTimers()
                assertEquals(listOf(10.seconds), activeAfterSocket2.map { it.duration })

                // Reconnect + mid handshake (4s): negotiates to 4s on socket 3.
                second.deliverClosed(4200, "")
                timers.awaitNext(Duration.ZERO).fire()
                val third = harness.awaitSocket(2)
                third.deliverHandshake("3.3", activityTimeoutSeconds = 4, v1 = true)
                awaitCondition { client.connectionState == ConnectionState.CONNECTED && client.socketId == "3.3" }
                client.flushEventThreadForTest()
                val activeAfterSocket3 = timers.activeTimers()
                assertEquals(listOf(4.seconds), activeAfterSocket3.map { it.duration })
            } finally {
                client.close()
            }
        }

    // -------------------------------------------------------------------------
    // Section 5: Synchronous socket-open failure cleanup and recovery
    // -------------------------------------------------------------------------

    @Test
    fun `sync open failure on initial connect and invalid URL cancels watchdog and reaches reusable FAILED`() =
        runBlocking {
            val timers = ControllableTimers()
            val factoryCalls = AtomicInteger(0)
            val errors = CopyOnWriteArrayList<SockudoError>()
            val states = CopyOnWriteArrayList<ConnectionState>()
            val harness =
                FakeWebSocketHarness(
                    timers = timers,
                    beforeOpen = { index, _, _ ->
                        factoryCalls.incrementAndGet()
                        if (index == 0) throw IllegalStateException("factory boom")
                    },
                )
            val client = harness.newClient(unavailableTimeout = 10.seconds)
            try {
                client.bindConnectionListener(
                    object : SockudoConnectionEventListener {
                        override fun onConnectionStateChange(change: ConnectionStateChange) {
                            states += change.current
                        }

                        override fun onError(error: SockudoError) {
                            errors += error
                        }
                    },
                )

                client.connect()
                awaitCondition { client.connectionState == ConnectionState.FAILED }
                client.flushEventThreadForTest()

                assertEquals(1, factoryCalls.get())
                assertEquals(listOf(ConnectionState.CONNECTING, ConnectionState.FAILED), states)
                assertTrue(errors.any { it.cause is IllegalStateException && it.message.contains("factory boom") })
                assertNull(client.activeWebSocketForTest())
                assertTrue(timers.activeTimers().isEmpty(), "Watchdog must be cancelled on sync open failure")

                // Manual recovery from FAILED succeeds cleanly.
                client.connect()
                val recovered = harness.awaitSocket(0)
                recovered.deliverHandshake("2.2")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }
            } finally {
                client.close()
            }

            // Invalid host in socketUrl() also reaches FAILED cleanly with watchdog cancelled.
            val urlTimers = ControllableTimers()
            val urlHarness = FakeWebSocketHarness(timers = urlTimers)
            val badUrlClient = urlHarness.newClient(wsHost = "invalid host with spaces", unavailableTimeout = 10.seconds)
            try {
                badUrlClient.connect()
                awaitCondition { badUrlClient.connectionState == ConnectionState.FAILED }
                badUrlClient.flushEventThreadForTest()
                assertEquals(0, urlHarness.openedSockets.size)
                assertTrue(urlTimers.activeTimers().isEmpty(), "Watchdog must be cancelled on invalid socketUrl")
            } finally {
                badUrlClient.close()
            }
        }

    @Test
    fun `sync open failure on reconnect schedules backoff retries and stops at maxReconnectAttempts`() =
        runBlocking {
            val timers = ControllableTimers()
            val factoryCalls = AtomicInteger(0)
            val states = CopyOnWriteArrayList<ConnectionState>()
            val harness =
                FakeWebSocketHarness(
                    timers = timers,
                    beforeOpen = { _, _, _ ->
                        if (factoryCalls.incrementAndGet() == 2) throw RuntimeException("transient boom")
                    },
                )
            val client = harness.newClient(maxReconnectAttempts = 3)
            try {
                client.bindConnectionListener(
                    object : SockudoConnectionEventListener {
                        override fun onConnectionStateChange(change: ConnectionStateChange) {
                            states += change.current
                        }
                    },
                )

                client.connect()
                val first = harness.awaitSocket(0)
                first.deliverHandshake("1.1")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED }

                first.deliverClosed(4200, "")
                timers.awaitNext(Duration.ZERO).fire() // retry #1 -> factory throws -> schedules 1s backoff
                val secondBackoff = timers.awaitNext(1.seconds)
                secondBackoff.fire() // retry #2 -> succeeds

                val recovered = harness.awaitSocket(1)
                recovered.deliverHandshake("2.2")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }
                assertEquals(3, factoryCalls.get())
                assertFalse(ConnectionState.FAILED in states)
            } finally {
                client.close()
            }

            // Exhausting maxReconnectAttempts on persistent reconnect open failures ends in DISCONNECTED.
            val exhaustTimers = ControllableTimers()
            val exhaustCalls = AtomicInteger(0)
            val exhaustHarness =
                FakeWebSocketHarness(
                    timers = exhaustTimers,
                    beforeOpen = { _, _, _ ->
                        if (exhaustCalls.incrementAndGet() >= 2) throw RuntimeException("persistent boom")
                    },
                )
            val exhaustClient = exhaustHarness.newClient(maxReconnectAttempts = 2)
            try {
                exhaustClient.connect()
                val first = exhaustHarness.awaitSocket(0)
                first.deliverHandshake("1.1")
                awaitCondition { exhaustClient.connectionState == ConnectionState.CONNECTED }

                first.deliverClosed(4200, "")
                exhaustTimers.awaitNext(Duration.ZERO).fire() // attempt 1 (throws -> schedules 1s)
                exhaustTimers.awaitNext(1.seconds).fire() // attempt 2 (throws -> maxReconnectAttempts reached)

                awaitCondition { exhaustClient.connectionState == ConnectionState.DISCONNECTED }
                assertEquals(3, exhaustCalls.get())
                assertNull(exhaustClient.activeWebSocketForTest())
            } finally {
                exhaustClient.close()
            }
        }

    @Test
    fun `sync open failure after authTokenProvider follows initial FAILED and reconnect retry policies`() =
        runBlocking {
            val timers = ControllableTimers()
            val factoryCalls = AtomicInteger(0)
            val reasons = CopyOnWriteArrayList<ClientAuthTokenReason>()
            val harness =
                FakeWebSocketHarness(
                    timers = timers,
                    beforeOpen = { _, _, _ ->
                        val call = factoryCalls.incrementAndGet()
                        if (call == 1 || call == 3) throw IllegalStateException("open failed #$call")
                    },
                )
            val client =
                harness.newClient(
                    protocolVersion = 2,
                    maxReconnectAttempts = 3,
                    authTokenProvider =
                        ClientAuthTokenProvider { req ->
                            reasons += req.reason
                            "tok-${reasons.size}"
                        },
                )
            try {
                client.connect()
                awaitCondition { client.connectionState == ConnectionState.FAILED }

                client.connect()
                val first = harness.awaitSocket(0)
                first.deliverHandshake("1.1")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED }

                first.deliverClosed(4200, "")
                timers.awaitNext(Duration.ZERO).fire() // call #3 throws -> schedules 1s retry
                timers.awaitNext(1.seconds).fire() // call #4 succeeds

                val recovered = harness.awaitSocket(1)
                recovered.deliverHandshake("2.2")
                awaitCondition { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }
                assertEquals(
                    listOf(
                        ClientAuthTokenReason.INITIAL,
                        ClientAuthTokenReason.INITIAL,
                        ClientAuthTokenReason.RECONNECT,
                        ClientAuthTokenReason.RECONNECT,
                    ),
                    reasons,
                )
            } finally {
                client.close()
            }
        }

    @Test
    fun `sync open failure listener disconnect connect and close on initial and reconnect`() =
        runBlocking {
            for (isReconnect in listOf(false, true)) {
                for (action in listOf("disconnect", "connect", "close")) {
                    val timers = ControllableTimers()
                    val calls = AtomicInteger(0)
                    val states = CopyOnWriteArrayList<ConnectionState>()
                    val failCall = if (isReconnect) 2 else 1
                    val harness =
                        FakeWebSocketHarness(
                            timers = timers,
                            beforeOpen = { _, _, _ ->
                                if (calls.incrementAndGet() == failCall) throw RuntimeException("open boom")
                            },
                        )
                    val client = harness.newClient(maxReconnectAttempts = 5)
                    try {
                        var acted = false
                        client.bindConnectionListener(
                            object : SockudoConnectionEventListener {
                                override fun onConnectionStateChange(change: ConnectionStateChange) {
                                    states += change.current
                                }

                                override fun onError(error: SockudoError) {
                                    if (error.message.contains("open boom") && !acted) {
                                        acted = true
                                        when (action) {
                                            "disconnect" -> client.disconnect()
                                            "connect" -> client.connect()
                                            "close" -> client.close()
                                        }
                                    }
                                }
                            },
                        )

                        client.connect()
                        if (isReconnect) {
                            val first = harness.awaitSocket(0)
                            first.deliverHandshake("1.1")
                            awaitCondition { client.connectionState == ConnectionState.CONNECTED }
                            first.deliverClosed(4200, "")
                            timers.awaitNext(Duration.ZERO).fire()
                        }

                        when (action) {
                            "disconnect", "close" -> {
                                awaitCondition { client.connectionState == ConnectionState.DISCONNECTED }
                                if (action == "disconnect") client.flushEventThreadForTest()
                                assertEquals(failCall, calls.get())
                                assertFalse(ConnectionState.FAILED in states)
                            }
                            "connect" -> {
                                val expectedIdx = if (isReconnect) 1 else 0
                                val recovered = harness.awaitSocket(expectedIdx)
                                recovered.deliverHandshake("2.2")
                                awaitCondition {
                                    client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2"
                                }
                                assertEquals(failCall + 1, calls.get())
                                assertFalse(ConnectionState.FAILED in states)
                            }
                        }
                    } finally {
                        client.close()
                    }
                }
            }
        }

    // -------------------------------------------------------------------------
    // Controllable timers & FakeWebSocketHarness
    // -------------------------------------------------------------------------

    internal class ScheduledTimer(
        val duration: Duration,
        private val gate: CompletableDeferred<Unit> = CompletableDeferred(),
    ) {
        @Volatile
        var cancelled: Boolean = false
            internal set

        @Volatile
        var fired: Boolean = false
            internal set

        val isActive: Boolean
            get() = !cancelled && !fired

        fun fire() {
            fired = true
            gate.complete(Unit)
        }

        internal suspend fun await() {
            try {
                gate.await()
            } catch (e: CancellationException) {
                cancelled = true
                throw e
            }
        }
    }

    internal class ControllableTimers {
        val records = CopyOnWriteArrayList<ScheduledTimer>()
        private val channel = Channel<ScheduledTimer>(Channel.UNLIMITED)
        private val nextCursor = AtomicInteger(0)

        fun activeTimers(): List<ScheduledTimer> = records.filter { it.isActive }

        suspend fun awaitDelay(duration: Duration) {
            val timer = ScheduledTimer(duration)
            records += timer
            channel.trySend(timer)
            timer.await()
        }

        suspend fun awaitAt(index: Int, timeoutMs: Long = 3_000): ScheduledTimer =
            withTimeout(timeoutMs) {
                while (records.size <= index) {
                    channel.receive()
                }
                records[index]
            }

        suspend fun awaitNext(duration: Duration, timeoutMs: Long = 3_000): ScheduledTimer =
            withTimeout(timeoutMs) {
                while (true) {
                    while (nextCursor.get() < records.size) {
                        val candidate = records[nextCursor.getAndIncrement()]
                        if (candidate.duration == duration && !candidate.cancelled) {
                            return@withTimeout candidate
                        }
                    }
                    channel.receive()
                }
                @Suppress("UNREACHABLE_CODE")
                error("unreachable")
            }
    }

    internal class FakeWebSocket(
        private val originalRequest: Request,
    ) : WebSocket {
        val sentFrames = CopyOnWriteArrayList<String>()
        val closeCalls = CopyOnWriteArrayList<Pair<Int, String?>>()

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
            closeCalls += code to reason
            closed = true
            return true
        }

        override fun cancel() {
            cancelled = true
        }
    }

    internal class OpenedSocket(
        val client: OkHttpClient,
        val request: Request,
        val listener: WebSocketListener,
        val socket: FakeWebSocket,
    ) {
        fun deliverHandshake(
            socketId: String,
            activityTimeoutSeconds: Int = 120,
            v1: Boolean = false,
        ) {
            val frame =
                if (v1) {
                    """{"event":"pusher:connection_established","data":"{\"socket_id\":\"$socketId\",\"activity_timeout\":$activityTimeoutSeconds}"}"""
                } else {
                    """{"event":"sockudo:connection_established","data":{"socket_id":"$socketId","activity_timeout":$activityTimeoutSeconds}}"""
                }
            listener.onMessage(socket, frame)
        }

        fun deliverClosing(code: Int, reason: String) = listener.onClosing(socket, code, reason)

        fun deliverClosed(code: Int, reason: String) = listener.onClosed(socket, code, reason)

        fun deliverFailure(t: Throwable) = listener.onFailure(socket, t, null)
    }

    internal class FakeWebSocketHarness(
        private val timers: ControllableTimers? = null,
        private val customTimerDelay: (suspend (Duration) -> Unit)? = null,
        private val beforeOpen: ((Int, OkHttpClient, Request) -> Unit)? = null,
    ) {
        val openedSockets = CopyOnWriteArrayList<OpenedSocket>()
        private val openChannel = Channel<OpenedSocket>(Channel.UNLIMITED)
        private val openCounter = AtomicInteger(0)

        fun newClient(
            protocolVersion: Int = 2,
            forceTls: Boolean = false,
            enabledTransports: List<SockudoTransport> = listOf(SockudoTransport.ws),
            wsHost: String = "127.0.0.1",
            activityTimeout: Duration = 120.seconds,
            pongTimeout: Duration = 30.seconds,
            unavailableTimeout: Duration = 10.seconds,
            maxReconnectAttempts: Int? = 6,
            authTokenProvider: ClientAuthTokenProvider? = null,
            httpClient: OkHttpClient = OkHttpClient.Builder().callTimeout(15, TimeUnit.SECONDS).build(),
        ): SockudoClient =
            SockudoClient(
                key = "app-key",
                options =
                    SockudoOptions(
                        cluster = "local",
                        protocolVersion = protocolVersion,
                        forceTls = forceTls,
                        enabledTransports = enabledTransports,
                        wsHost = wsHost,
                        wsPort = 6001,
                        wssPort = 6443,
                        activityTimeout = activityTimeout,
                        pongTimeout = pongTimeout,
                        unavailableTimeout = unavailableTimeout,
                        maxReconnectAttempts = maxReconnectAttempts,
                        authTokenProvider = authTokenProvider,
                    ),
                httpClient = httpClient,
                webSocketFactory = { wsClient, request, listener ->
                    val index = openCounter.getAndIncrement()
                    beforeOpen?.invoke(index, wsClient, request)
                    val socket = FakeWebSocket(request)
                    val opened = OpenedSocket(wsClient, request, listener, socket)
                    openedSockets += opened
                    openChannel.trySend(opened)
                    socket
                },
                timerDelay = customTimerDelay ?: timers?.let { { d -> it.awaitDelay(d) } } ?: { kotlinx.coroutines.delay(it) },
            )

        suspend fun awaitSocket(index: Int, timeoutMs: Long = 3_000): OpenedSocket =
            withTimeout(timeoutMs) {
                while (openedSockets.size <= index) {
                    openChannel.receive()
                }
                openedSockets[index]
            }
    }

    private suspend fun awaitCondition(timeoutMs: Long = 3_000, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        while (System.nanoTime() < deadline) {
            if (condition()) return
            kotlinx.coroutines.delay(10)
        }
        error("Timed out after ${timeoutMs}ms waiting for condition")
    }
}
