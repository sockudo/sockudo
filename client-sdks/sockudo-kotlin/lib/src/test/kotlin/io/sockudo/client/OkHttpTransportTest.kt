package io.sockudo.client

import java.io.BufferedInputStream
import java.io.EOFException
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketTimeoutException
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.Base64
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeout
import okhttp3.OkHttpClient
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.RecordedRequest
import okhttp3.mockwebserver.SocketPolicy
import okio.ByteString

class OkHttpTransportTest {

    // -------------------------------------------------------------------------
    // K1: Real OkHttp 5.4.0 server-initiated WebSocket close tests
    // -------------------------------------------------------------------------

    @Test
    fun `real OkHttp close 4200 replies 1000 preserves peer code and reason and reconnects once`() =
        runBlocking {
            val result = runRealServerCloseScenario(code = 4200, reason = "node draining", expectReconnect = true)
            assertEquals(1000 to "", result.clientCloseReply)
            assertEquals(2, result.connectionCount)
            assertTrue(
                result.logs.any { it.contains("Socket closed") && it.contains("4200") && it.contains("node draining") },
                "Expected peer code/reason in logs, got: ${result.logs}",
            )
            assertTrue(result.errors.any { it.cause is SockudoException.ConnectionUnavailable })
        }

    @Test
    fun `real OkHttp empty close 1005 completes handshake without throwing and reconnects once`() =
        runBlocking {
            val result =
                runRealServerCloseScenario(
                    code = null,
                    reason = "",
                    expectReconnect = true,
                    maxReconnectGapInSeconds = 0.05,
                )
            assertEquals(1000 to "", result.clientCloseReply)
            assertEquals(2, result.connectionCount)
            assertTrue(result.errors.none { it.cause is IllegalArgumentException }, "Unexpected error: ${result.errors}")
        }

    @Test
    fun `real OkHttp close 4200 followed immediately by TCP FIN sends close frame and reconnects once`() =
        runBlocking {
            val result =
                runRealServerCloseScenario(
                    code = 4200,
                    reason = "immediate fin",
                    expectReconnect = true,
                    immediateFin = true,
                )
            assertTrue(result.closeFrameSent, "Server must have sent close 4200 before TCP FIN")
            assertEquals(1000 to "", result.clientCloseReply)
            assertEquals(2, result.connectionCount)
            assertTrue(
                result.logs.any { it.contains("4200") && it.contains("immediate fin") },
                "Expected 4200/reason processed before FIN, got: ${result.logs}",
            )
        }

    @Test
    fun `real OkHttp close 4001 refused replies 1000 preserves reason and stops in DISCONNECTED`() =
        runBlocking {
            val result = runRealServerCloseScenario(code = 4001, reason = "app disabled", expectReconnect = false)
            assertEquals(1000 to "", result.clientCloseReply)
            assertEquals(1, result.connectionCount)
            assertTrue(
                result.logs.any { it.contains("4001") && it.contains("app disabled") },
                "Expected 4001/reason in logs, got: ${result.logs}",
            )
        }

    private data class CloseScenarioResult(
        val clientCloseReply: Pair<Int?, String>,
        val closeFrameSent: Boolean,
        val connectionCount: Int,
        val logs: List<String>,
        val errors: List<SockudoError>,
    )

    private suspend fun runRealServerCloseScenario(
        code: Int?,
        reason: String,
        expectReconnect: Boolean,
        immediateFin: Boolean = false,
        maxReconnectGapInSeconds: Double = 120.0,
    ): CloseScenarioResult {
        lateinit var result: CloseScenarioResult
        withCapturedLogs { logs ->
            val clientCloseReply = CompletableDeferred<Pair<Int?, String>>()
            val firstConnected = CountDownLatch(1)
            val closeFrameSent = AtomicBoolean(false)
            val connectionCount = AtomicInteger(0)
            val errors = CopyOnWriteArrayList<SockudoError>()

            val server =
                RawTcpServer { index, socket ->
                    connectionCount.incrementAndGet()
                    val conn = RawWsConnection(socket)
                    conn.sendUpgrade101(conn.readHttpUpgradeKey())
                    if (index == 0) {
                        try {
                            conn.sendTextFrame(handshakeFrame("1.1"))
                            assertTrue(firstConnected.await(3, TimeUnit.SECONDS))
                            conn.sendCloseFrame(code, reason)
                            closeFrameSent.set(true)
                            if (immediateFin) {
                                conn.shutdownOutput()
                            }
                            val reply = conn.readClientCloseFrame(timeoutMs = 2_000)
                            assertTrue(reply != null, "Expected client close frame reply")
                            clientCloseReply.complete(reply)
                        } catch (t: Throwable) {
                            clientCloseReply.completeExceptionally(t)
                            throw t
                        } finally {
                            conn.close()
                        }
                    } else {
                        conn.sendTextFrame(handshakeFrame("2.2"))
                        conn.drainUntilEof()
                    }
                }

            val client =
                realWsClient(
                    port = server.port,
                    maxReconnectAttempts = 3,
                    maxReconnectGapInSeconds = maxReconnectGapInSeconds,
                )
            try {
                client.bindConnectionListener(
                    object : SockudoConnectionEventListener {
                        override fun onConnectionStateChange(change: ConnectionStateChange) {
                            if (change.current == ConnectionState.CONNECTED && client.socketId == "1.1") {
                                firstConnected.countDown()
                            }
                        }

                        override fun onError(error: SockudoError) {
                            errors += error
                        }
                    },
                )

                client.connect()
                if (expectReconnect) {
                    awaitCondition { client.connectionState == ConnectionState.CONNECTED && client.socketId == "2.2" }
                } else {
                    awaitCondition { client.connectionState == ConnectionState.DISCONNECTED }
                }
                client.flushEventThreadForTest()

                result =
                    CloseScenarioResult(
                        clientCloseReply = withTimeout(2_000) { clientCloseReply.await() },
                        closeFrameSent = closeFrameSent.get(),
                        connectionCount = connectionCount.get(),
                        logs = logs.toList(),
                        errors = errors.toList(),
                    )
            } finally {
                client.close()
                server.closeAndVerify()
            }
        }
        return result
    }

    @Test
    fun `real OkHttp stale socket close callback is ignored after replacement connects`() =
        runBlocking {
            val firstConnected = CountDownLatch(1)
            val secondConnected = CountDownLatch(1)
            val staleCallbackEnqueued = CountDownLatch(1)
            val openIndex = AtomicInteger(0)
            val connectionCount = AtomicInteger(0)

            val server =
                RawTcpServer { index, socket ->
                    connectionCount.incrementAndGet()
                    val conn = RawWsConnection(socket)
                    conn.sendUpgrade101(conn.readHttpUpgradeKey())
                    if (index == 0) {
                        conn.sendTextFrame(handshakeFrame("1.1"))
                        assertTrue(firstConnected.await(3, TimeUnit.SECONDS))
                        assertTrue(secondConnected.await(3, TimeUnit.SECONDS))
                        conn.sendCloseFrame(4001, "stale socket close")
                        conn.close()
                    } else {
                        conn.sendTextFrame(handshakeFrame("2.2"))
                        conn.drainUntilEof()
                    }
                }

            val client =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = server.port,
                        ),
                    httpClient = OkHttpClient(),
                    webSocketFactory = { wsClient, request, delegate ->
                        val idx = openIndex.getAndIncrement()
                        wsClient.newWebSocket(
                            request,
                            object : WebSocketListener() {
                                override fun onOpen(webSocket: WebSocket, response: Response) =
                                    delegate.onOpen(webSocket, response)

                                override fun onMessage(webSocket: WebSocket, text: String) =
                                    delegate.onMessage(webSocket, text)

                                override fun onMessage(webSocket: WebSocket, bytes: ByteString) =
                                    delegate.onMessage(webSocket, bytes)

                                override fun onClosing(webSocket: WebSocket, code: Int, reason: String) =
                                    delegate.onClosing(webSocket, code, reason)

                                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                                    delegate.onClosed(webSocket, code, reason)
                                    if (idx == 0) staleCallbackEnqueued.countDown()
                                }

                                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                                    delegate.onFailure(webSocket, t, response)
                                    if (idx == 0) staleCallbackEnqueued.countDown()
                                }
                            },
                        )
                    },
                )
            try {
                client.bindConnectionListener(
                    object : SockudoConnectionEventListener {
                        override fun onConnectionStateChange(change: ConnectionStateChange) {
                            if (change.current == ConnectionState.CONNECTED && client.socketId == "1.1") {
                                firstConnected.countDown()
                            } else if (change.current == ConnectionState.CONNECTED && client.socketId == "2.2") {
                                secondConnected.countDown()
                            }
                        }
                    },
                )

                client.connect()
                assertTrue(firstConnected.await(3, TimeUnit.SECONDS))

                client.disconnect()
                client.connect()
                assertTrue(secondConnected.await(3, TimeUnit.SECONDS))

                // Wait for real OkHttp delivery of socket 0's terminal callback, then barrier on sockudo-event.
                assertTrue(staleCallbackEnqueued.await(3, TimeUnit.SECONDS))
                client.flushEventThreadForTest()

                assertEquals(2, connectionCount.get())
                assertEquals(ConnectionState.CONNECTED, client.connectionState)
                assertEquals("2.2", client.socketId)
            } finally {
                client.close()
                server.closeAndVerify()
            }
        }

    // -------------------------------------------------------------------------
    // K3: Real OkHttp 5.4.0 WebSocket upgrade & slow split-frame tests
    // -------------------------------------------------------------------------

    @Test
    fun `real OkHttp stalled 101 upgrade is bounded by callTimeout`() =
        runBlocking {
            val requestReceived = CountDownLatch(1)
            val errors = CopyOnWriteArrayList<SockudoError>()
            val server =
                RawTcpServer { _, socket ->
                    val conn = RawWsConnection(socket)
                    conn.readHttpUpgradeKey()
                    requestReceived.countDown()
                    conn.drainUntilEof()
                }

            val client =
                realWsClient(
                    port = server.port,
                    unavailableTimeout = 30.seconds,
                    maxReconnectAttempts = 0,
                    httpClient = OkHttpClient.Builder().callTimeout(250, TimeUnit.MILLISECONDS).build(),
                )
            try {
                client.bindConnectionListener(
                    object : SockudoConnectionEventListener {
                        override fun onError(error: SockudoError) {
                            errors += error
                        }
                    },
                )

                client.connect()
                assertTrue(requestReceived.await(2, TimeUnit.SECONDS))
                awaitCondition(timeoutMs = 3_000) { client.connectionState == ConnectionState.DISCONNECTED }
                assertTrue(errors.any { it.cause is IOException }, "Expected IOException timeout, got: $errors")
            } finally {
                client.close()
                server.closeAndVerify()
            }
        }

    @Test
    fun `real OkHttp upgraded WebSocket survives past callTimeout and injected readTimeout including slow split frame`() =
        runBlocking {
            val connected = CountDownLatch(1)
            val received = CompletableDeferred<Any?>()
            val errors = CopyOnWriteArrayList<SockudoError>()

            val server =
                RawTcpServer { _, socket ->
                    val conn = RawWsConnection(socket)
                    conn.sendUpgrade101(conn.readHttpUpgradeKey())
                    conn.sendTextFrame(handshakeFrame("1.1"))
                    assertTrue(connected.await(3, TimeUnit.SECONDS))
                    // Exceed both injected callTimeout (250ms) and readTimeout (200ms) before and during frame.
                    Thread.sleep(350)
                    conn.sendSplitTextFrame("""{"event":"slow-msg","data":{"ok":true}}""", pauseMs = 350)
                    conn.drainUntilEof()
                }

            val client =
                realWsClient(
                    port = server.port,
                    httpClient =
                        OkHttpClient.Builder()
                            .callTimeout(250, TimeUnit.MILLISECONDS)
                            .readTimeout(200, TimeUnit.MILLISECONDS)
                            .build(),
                )
            try {
                client.bindConnectionListener(
                    object : SockudoConnectionEventListener {
                        override fun onConnectionStateChange(change: ConnectionStateChange) {
                            if (change.current == ConnectionState.CONNECTED) connected.countDown()
                        }

                        override fun onError(error: SockudoError) {
                            errors += error
                        }
                    },
                )
                client.bind("slow-msg") { data, _ -> received.complete(data) }

                client.connect()
                assertEquals(mapOf("ok" to true), withTimeout(4_000) { received.await() })
                assertEquals(ConnectionState.CONNECTED, client.connectionState)
                assertTrue(errors.isEmpty(), "Unexpected errors: $errors")
            } finally {
                client.close()
                server.closeAndVerify()
            }
        }

    // -------------------------------------------------------------------------
    // BLOCKER 1 & K3: Versioned-message timeout contract & HTTP cancellation
    // -------------------------------------------------------------------------

    @Test
    fun `versioned message JSON encoding runs off caller thread`() {
        runBlocking {
            val callerThread = Thread.currentThread()
            val encodingThread = CompletableDeferred<Thread>()
            val payload =
                object {
                    override fun toString(): String {
                        encodingThread.complete(Thread.currentThread())
                        return "payload"
                    }
                }
            val server = MockWebServer()
            server.enqueue(
                MockResponse()
                    .setResponseCode(200)
                    .setBody(
                        """{"ack":{"message_serial":"msg-1","version_serial":"v-1","history_serial":1,"delivery_serial":1,"event":"chat"}}""",
                    ),
            )
            server.start()
            val client =
                SockudoClient(
                    "app-key",
                    SockudoOptions(
                        cluster = "local",
                        forceTls = false,
                        enabledTransports = listOf(SockudoTransport.ws),
                        wsHost = "127.0.0.1",
                        wsPort = 6001,
                        versionedMessages = VersionedMessagesOptions(endpoint = server.url("/versioned").toString()),
                    ),
                )
            try {
                val ack = client.subscribe("chat").createMessage("chat", payload)
                assertEquals("msg-1", ack.messageSerial)
                val thread = withTimeout(2_000) { encodingThread.await() }
                assertTrue(thread !== callerThread, "JSON encoding must not run on caller thread ${callerThread.name}")
            } finally {
                client.close()
                server.shutdown()
            }
        }
    }

    @Test
    fun `versioned message timeout preserves INFINITE, ZERO, negative, oversized, and TimeoutCancellationException`(): Unit =
        runBlocking {
            val infiniteGate = CountDownLatch(1)
            val infiniteRequestArrived = CountDownLatch(1)
            val ackBody =
                """{"ack":{"message_serial":"msg-1","version_serial":"v-1","history_serial":1,"delivery_serial":1,"event":"chat"}}"""

            val server = MockWebServer()
            server.dispatcher =
                object : Dispatcher() {
                    override fun dispatch(request: RecordedRequest): MockResponse =
                        when (request.path) {
                            "/infinite" -> {
                                infiniteRequestArrived.countDown()
                                assertTrue(infiniteGate.await(5, TimeUnit.SECONDS))
                                MockResponse().setResponseCode(200).setBody(ackBody)
                            }
                            "/oversized" -> MockResponse().setResponseCode(200).setBody(ackBody)
                            "/stall" -> MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE)
                            "/slow-body" ->
                                MockResponse()
                                    .setResponseCode(200)
                                    .setBody(ackBody)
                                    .throttleBody(8, 60, TimeUnit.MILLISECONDS)
                            else -> MockResponse().setResponseCode(404)
                        }
                }
            server.start()
            try {
                fun clientFor(path: String): SockudoClient =
                    SockudoClient(
                        "app-key",
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            versionedMessages = VersionedMessagesOptions(endpoint = server.url(path).toString()),
                        ),
                    )

                // 1. Duration.INFINITE works without IllegalArgumentException and completes when server replies.
                val infClient = clientFor("/infinite")
                try {
                    val infChannel = infClient.subscribe("chat")
                    val deferred =
                        launch(Dispatchers.Default) {
                            assertTrue(infiniteRequestArrived.await(2, TimeUnit.SECONDS))
                            infiniteGate.countDown()
                        }
                    val ack = infChannel.createMessage("chat", mapOf("text" to "ok"), timeout = Duration.INFINITE)
                    deferred.join()
                    assertEquals("msg-1", ack.messageSerial)
                } finally {
                    infiniteGate.countDown()
                    infClient.close()
                }

                // 2. Oversized Duration (> Int.MAX_VALUE ms) works without IllegalArgumentException.
                val oversizedClient = clientFor("/oversized")
                try {
                    val ack =
                        oversizedClient
                            .subscribe("chat")
                            .createMessage("chat", mapOf("text" to "ok"), timeout = 365_000.days)
                    assertEquals("msg-1", ack.messageSerial)
                } finally {
                    oversizedClient.close()
                }

                // 3. ZERO and negative Durations throw TimeoutCancellationException immediately without sending HTTP.
                val requestsBefore = server.requestCount
                val zeroClient = clientFor("/oversized")
                try {
                    val ch = zeroClient.subscribe("chat")
                    assertFailsWith<TimeoutCancellationException> {
                        ch.createMessage("chat", "hi", timeout = Duration.ZERO)
                    }
                    assertFailsWith<TimeoutCancellationException> {
                        ch.createMessage("chat", "hi", timeout = (-50).milliseconds)
                    }
                    assertEquals(requestsBefore, server.requestCount, "ZERO/negative timeout must fail before HTTP")
                } finally {
                    zeroClient.close()
                }

                // 4. Ordinary expiry throws TimeoutCancellationException (not IOException).
                val stallClient = clientFor("/stall")
                try {
                    assertFailsWith<TimeoutCancellationException> {
                        stallClient.subscribe("chat").createMessage("chat", "hi", timeout = 150.milliseconds)
                    }
                } finally {
                    stallClient.close()
                }

                // 5. Response streaming + JSON decoding is governed by the outer withTimeout deadline.
                val slowBodyClient = clientFor("/slow-body")
                try {
                    assertFailsWith<TimeoutCancellationException> {
                        slowBodyClient.subscribe("chat").createMessage("chat", "hi", timeout = 120.milliseconds)
                    }
                } finally {
                    slowBodyClient.close()
                }
            } finally {
                server.shutdown()
            }
        }

    @Test
    fun `versioned message timeout expiry cancels underlying OkHttp socket IO`() =
        runBlocking {
            val requestReceived = CountDownLatch(1)
            val serverSawClose = CountDownLatch(1)
            val server =
                RawTcpServer { _, socket ->
                    val conn = RawWsConnection(socket)
                    conn.readHttpRequestHeaders()
                    requestReceived.countDown()
                    conn.writeRaw("HTTP/1.1 200 OK\r\nContent-Length: 200\r\n\r\n{\"ack\":")
                    conn.drainUntilEof()
                    serverSawClose.countDown()
                }

            val client =
                SockudoClient(
                    "app-key",
                    SockudoOptions(
                        cluster = "local",
                        forceTls = false,
                        enabledTransports = listOf(SockudoTransport.ws),
                        wsHost = "127.0.0.1",
                        wsPort = 6001,
                        versionedMessages = VersionedMessagesOptions(endpoint = "http://127.0.0.1:${server.port}/v"),
                    ),
                )
            try {
                assertFailsWith<TimeoutCancellationException> {
                    client.subscribe("chat").createMessage("chat", mapOf("text" to "hi"), timeout = 150.milliseconds)
                }
                assertTrue(requestReceived.await(1, TimeUnit.SECONDS))
                assertTrue(serverSawClose.await(2, TimeUnit.SECONDS), "withTimeout expiry must cancel OkHttp socket")
            } finally {
                client.close()
                server.closeAndVerify()
            }
        }

    @Test
    fun `stalled auth and presence history HTTP calls honor callTimeout and cancel socket IO`() =
        runBlocking {
            // Part A: MockWebServer verifies callTimeout bounds channel auth and presence history.
            val mockServer = MockWebServer()
            mockServer.enqueue(MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE))
            mockServer.enqueue(MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE))
            mockServer.start()
            val boundedClient =
                SockudoClient(
                    key = "app-key",
                    options =
                        SockudoOptions(
                            cluster = "local",
                            forceTls = false,
                            enabledTransports = listOf(SockudoTransport.ws),
                            wsHost = "127.0.0.1",
                            wsPort = 6001,
                            channelAuthorization = ChannelAuthorizationOptions(endpoint = mockServer.url("/auth").toString()),
                            presenceHistory = PresenceHistoryOptions(endpoint = mockServer.url("/presence").toString()),
                        ),
                    httpClient = OkHttpClient.Builder().callTimeout(200, TimeUnit.MILLISECONDS).build(),
                    webSocketFactory = { _, request, _ -> TransportSliceTest.FakeWebSocket(request) },
                )
            try {
                boundedClient.connect()
                boundedClient.flushEventThreadForTest()
                boundedClient.processRawForTest(handshakeFrame("1.1"))

                val authFailure = CompletableDeferred<SockudoAuthError>()
                boundedClient.subscribe("private-stalled").bindChannelListener(
                    object : SockudoChannelEventListener {
                        override fun onAuthenticationFailure(channel: SockudoChannel, error: SockudoAuthError) {
                            authFailure.complete(error)
                        }
                    },
                )
                assertTrue(withTimeout(2_000) { authFailure.await() }.cause is IOException)

                val presence = boundedClient.subscribe("presence-stalled") as PresenceChannel
                assertFailsWith<IOException> { presence.history() }
            } finally {
                boundedClient.close()
                mockServer.shutdown()
            }

            // Part B: RawTcpServer verifies coroutine/unsubscribe cancellation closes actual TCP sockets promptly.
            val authReqReceived = CountDownLatch(1)
            val authSocketClosed = CountDownLatch(1)
            val historyReqReceived = CountDownLatch(1)
            val historySocketClosed = CountDownLatch(1)
            val cancelServer =
                RawTcpServer { _, socket ->
                    val conn = RawWsConnection(socket)
                    val headers = conn.readHttpRequestHeaders()
                    val isAuth = headers[":request"]?.contains("/auth") == true
                    if (isAuth) {
                        authReqReceived.countDown()
                        conn.drainUntilEof()
                        authSocketClosed.countDown()
                    } else {
                        historyReqReceived.countDown()
                        conn.drainUntilEof()
                        historySocketClosed.countDown()
                    }
                }
            val defaultClient =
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
                                ChannelAuthorizationOptions(endpoint = "http://127.0.0.1:${cancelServer.port}/auth"),
                            presenceHistory =
                                PresenceHistoryOptions(endpoint = "http://127.0.0.1:${cancelServer.port}/presence"),
                        ),
                    httpClient = OkHttpClient.Builder().callTimeout(15, TimeUnit.SECONDS).build(),
                    webSocketFactory = { _, request, _ -> TransportSliceTest.FakeWebSocket(request) },
                )
            try {
                defaultClient.connect()
                defaultClient.flushEventThreadForTest()
                defaultClient.processRawForTest(handshakeFrame("1.1"))

                defaultClient.subscribe("private-cancel")
                assertTrue(authReqReceived.await(2, TimeUnit.SECONDS))
                defaultClient.unsubscribe("private-cancel")
                assertTrue(authSocketClosed.await(2, TimeUnit.SECONDS), "unsubscribe must cancel auth OkHttp call")

                val presence = defaultClient.subscribe("presence-cancel") as PresenceChannel
                val job =
                    launch(Dispatchers.Default) {
                        try {
                            presence.history()
                        } catch (_: CancellationException) {
                            // Expected
                        }
                    }
                assertTrue(historyReqReceived.await(2, TimeUnit.SECONDS))
                job.cancel()
                job.join()
                assertTrue(historySocketClosed.await(2, TimeUnit.SECONDS), "cancel must close presence OkHttp call")
            } finally {
                defaultClient.close()
                cancelServer.closeAndVerify()
            }
        }

    // -------------------------------------------------------------------------
    // Helpers & failure-transparent raw TCP/WebSocket test server
    // -------------------------------------------------------------------------

    private fun handshakeFrame(socketId: String): String =
        """{"event":"sockudo:connection_established","data":{"socket_id":"$socketId","activity_timeout":120}}"""

    private fun realWsClient(
        port: Int,
        unavailableTimeout: Duration = 10.seconds,
        maxReconnectAttempts: Int? = 6,
        maxReconnectGapInSeconds: Double = 120.0,
        httpClient: OkHttpClient? = null,
    ): SockudoClient {
        val options =
            SockudoOptions(
                cluster = "local",
                forceTls = false,
                enabledTransports = listOf(SockudoTransport.ws),
                wsHost = "127.0.0.1",
                wsPort = port,
                unavailableTimeout = unavailableTimeout,
                maxReconnectAttempts = maxReconnectAttempts,
                maxReconnectGapInSeconds = maxReconnectGapInSeconds,
            )
        return if (httpClient == null) SockudoClient("app-key", options) else SockudoClient("app-key", options, httpClient)
    }

    private suspend fun withCapturedLogs(block: suspend (CopyOnWriteArrayList<String>) -> Unit) {
        loggerMutex.withLock {
            val logs = CopyOnWriteArrayList<String>()
            val previous = SockudoLogger.customLog
            SockudoLogger.customLog = { logs += it }
            try {
                block(logs)
            } finally {
                SockudoLogger.customLog = previous
            }
        }
    }

    private class RawTcpServer(
        private val onAccept: (Int, Socket) -> Unit,
    ) {
        private val serverSocket = ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
        private val closed = AtomicBoolean(false)
        private val activeSockets = CopyOnWriteArrayList<Socket>()
        private val workerThreads = CopyOnWriteArrayList<Thread>()
        private val serverFailures = CopyOnWriteArrayList<Throwable>()
        private val counter = AtomicInteger(0)

        val port: Int
            get() = serverSocket.localPort

        private val acceptThread =
            Thread(
                {
                    while (!closed.get()) {
                        val socket =
                            try {
                                serverSocket.accept()
                            } catch (e: IOException) {
                                if (!closed.get()) serverFailures += e
                                break
                            }
                        activeSockets += socket
                        val index = counter.getAndIncrement()
                        val worker =
                            Thread(
                                {
                                    try {
                                        onAccept(index, socket)
                                    } catch (e: IOException) {
                                        if (!closed.get()) serverFailures += e
                                    } catch (t: Throwable) {
                                        serverFailures += t
                                    } finally {
                                        runCatching { socket.close() }
                                    }
                                },
                                "raw-ws-conn-$index",
                            ).apply {
                                isDaemon = true
                                start()
                            }
                        workerThreads += worker
                    }
                },
                "raw-ws-accept",
            ).apply {
                isDaemon = true
                start()
            }

        fun closeAndVerify() {
            if (closed.compareAndSet(false, true)) {
                runCatching { serverSocket.close() }
                activeSockets.forEach { runCatching { it.close() } }
                acceptThread.join(2_000)
                workerThreads.forEach { it.join(2_000) }
            }
            if (serverFailures.isNotEmpty()) {
                val primary = serverFailures.first()
                serverFailures.drop(1).forEach { primary.addSuppressed(it) }
                throw AssertionError("RawTcpServer worker failed: ${primary.message}", primary)
            }
        }
    }

    private class RawWsConnection(
        private val socket: Socket,
    ) {
        private val input: InputStream = BufferedInputStream(socket.getInputStream())
        private val output: OutputStream = socket.getOutputStream()

        fun readHttpRequestHeaders(): Map<String, String> {
            val headers = linkedMapOf<String, String>()
            val requestLine = readLine() ?: throw EOFException("EOF reading request line")
            headers[":request"] = requestLine
            while (true) {
                val line = readLine() ?: throw EOFException("EOF reading headers")
                if (line.isEmpty()) break
                val colon = line.indexOf(':')
                if (colon > 0) {
                    headers[line.substring(0, colon).trim().lowercase()] = line.substring(colon + 1).trim()
                }
            }
            return headers
        }

        fun readHttpUpgradeKey(): String =
            readHttpRequestHeaders()["sec-websocket-key"] ?: error("Missing Sec-WebSocket-Key")

        fun sendUpgrade101(key: String) {
            val acceptBytes =
                MessageDigest.getInstance("SHA-1")
                    .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").toByteArray(StandardCharsets.US_ASCII))
            val accept = Base64.getEncoder().encodeToString(acceptBytes)
            writeRaw(
                "HTTP/1.1 101 Switching Protocols\r\n" +
                    "Upgrade: websocket\r\n" +
                    "Connection: Upgrade\r\n" +
                    "Sec-WebSocket-Accept: $accept\r\n\r\n",
            )
        }

        fun writeRaw(text: String) {
            output.write(text.toByteArray(StandardCharsets.UTF_8))
            output.flush()
        }

        fun sendTextFrame(text: String) = writeServerFrame(0x01, text.toByteArray(StandardCharsets.UTF_8))

        fun sendSplitTextFrame(text: String, pauseMs: Long) {
            val payload = text.toByteArray(StandardCharsets.UTF_8)
            require(payload.size < 126)
            output.write(byteArrayOf(0x81.toByte(), payload.size.toByte()))
            output.flush()
            Thread.sleep(pauseMs)
            output.write(payload)
            output.flush()
        }

        fun sendCloseFrame(code: Int?, reason: String = "") {
            val payload =
                if (code == null) {
                    ByteArray(0)
                } else {
                    val reasonBytes = reason.toByteArray(StandardCharsets.UTF_8)
                    ByteArray(2 + reasonBytes.size).apply {
                        this[0] = ((code ushr 8) and 0xFF).toByte()
                        this[1] = (code and 0xFF).toByte()
                        System.arraycopy(reasonBytes, 0, this, 2, reasonBytes.size)
                    }
                }
            writeServerFrame(0x08, payload)
        }

        fun readClientCloseFrame(timeoutMs: Long = 2_000): Pair<Int?, String>? {
            val prev = socket.soTimeout
            socket.soTimeout = timeoutMs.toInt()
            try {
                while (true) {
                    val b0 = input.read()
                    if (b0 == -1) return null
                    val b1 = input.read()
                    if (b1 == -1) return null
                    val opcode = b0 and 0x0F
                    val masked = (b1 and 0x80) != 0
                    val len =
                        when (val raw = b1 and 0x7F) {
                            126 -> ((input.read() shl 8) or input.read())
                            127 -> error("Unsupported 64-bit test frame length")
                            else -> raw
                        }
                    val mask = if (masked) readExact(4) ?: return null else null
                    val payload = readExact(len) ?: return null
                    if (mask != null) {
                        for (i in payload.indices) {
                            payload[i] = (payload[i].toInt() xor mask[i % 4].toInt()).toByte()
                        }
                    }
                    if (opcode == 0x08) {
                        return if (payload.size >= 2) {
                            val code = ((payload[0].toInt() and 0xFF) shl 8) or (payload[1].toInt() and 0xFF)
                            code to String(payload, 2, payload.size - 2, StandardCharsets.UTF_8)
                        } else {
                            null to ""
                        }
                    }
                }
            } catch (_: SocketTimeoutException) {
                return null
            } finally {
                runCatching { socket.soTimeout = prev }
            }
        }

        fun drainUntilEof() {
            val buf = ByteArray(256)
            try {
                while (input.read(buf) != -1) {
                    // Drain until client closes or cancels.
                }
            } catch (_: IOException) {
                // Expected on teardown/reset.
            }
        }

        fun shutdownOutput() {
            socket.shutdownOutput()
        }

        fun close() = runCatching { socket.close() }

        private fun writeServerFrame(opcode: Int, payload: ByteArray) {
            output.write(0x80 or (opcode and 0x0F))
            when {
                payload.size < 126 -> output.write(payload.size)
                payload.size <= 0xFFFF -> {
                    output.write(126)
                    output.write((payload.size ushr 8) and 0xFF)
                    output.write(payload.size and 0xFF)
                }
                else -> error("Test frame too large")
            }
            output.write(payload)
            output.flush()
        }

        private fun readExact(length: Int): ByteArray? {
            val buf = ByteArray(length)
            var offset = 0
            while (offset < length) {
                val read = input.read(buf, offset, length - offset)
                if (read == -1) return null
                offset += read
            }
            return buf
        }

        private fun readLine(): String? {
            val sb = StringBuilder()
            while (true) {
                val ch = input.read()
                if (ch == -1) return if (sb.isEmpty()) null else sb.toString()
                if (ch == '\n'.code) {
                    if (sb.isNotEmpty() && sb[sb.length - 1] == '\r') sb.deleteCharAt(sb.length - 1)
                    return sb.toString()
                }
                sb.append(ch.toChar())
            }
        }
    }

    private suspend fun awaitCondition(timeoutMs: Long = 3_000, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        while (System.nanoTime() < deadline) {
            if (condition()) return
            delay(10)
        }
        error("Timed out after ${timeoutMs}ms waiting for condition")
    }

    companion object {
        private val loggerMutex = Mutex()
    }
}
