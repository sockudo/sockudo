import Foundation
import Testing

// swiftlint:disable function_body_length
// Reconnection scenarios intentionally keep their timing and assertions together.

@testable import SockudoSwift

private final class FakeWebSocketTask: WebSocketTaskProtocol, @unchecked Sendable {
  private let lock = NSLock()
  private var _closeCode: URLSessionWebSocketTask.CloseCode = .invalid
  private var _closeReason: Data?
  private var _sentMessages: [URLSessionWebSocketTask.Message] = []
  private var _cancelCount = 0
  private var _resumeCount = 0
  private var _pendingReceive: CheckedContinuation<URLSessionWebSocketTask.Message, any Error>?
  private var _bufferedReceives: [Result<URLSessionWebSocketTask.Message, any Error>] = []
  private var _pendingPings: [@Sendable ((any Error)?) -> Void] = []
  let onClose: @Sendable (any WebSocketTaskProtocol, URLSessionWebSocketTask.CloseCode, String?) -> Void

  init(
    onClose: @escaping @Sendable (
      any WebSocketTaskProtocol, URLSessionWebSocketTask.CloseCode, String?
    ) -> Void
  ) {
    self.onClose = onClose
  }

  var closeCode: URLSessionWebSocketTask.CloseCode {
    lock.lock()
    defer { lock.unlock() }
    return _closeCode
  }

  var closeReason: Data? {
    lock.lock()
    defer { lock.unlock() }
    return _closeReason
  }

  var cancelCount: Int {
    lock.lock()
    defer { lock.unlock() }
    return _cancelCount
  }

  var resumeCount: Int {
    lock.lock()
    defer { lock.unlock() }
    return _resumeCount
  }

  var pendingPingCount: Int {
    lock.lock()
    defer { lock.unlock() }
    return _pendingPings.count
  }

  func resume() {
    lock.lock()
    _resumeCount += 1
    lock.unlock()
  }

  func cancel(with closeCode: URLSessionWebSocketTask.CloseCode, reason: Data?) {
    lock.lock()
    _cancelCount += 1
    if _closeCode == .invalid {
      _closeCode = closeCode
      _closeReason = reason
    }
    let pending = _pendingReceive
    _pendingReceive = nil
    lock.unlock()
    pending?.resume(throwing: CancellationError())
  }

  func send(
    _ message: URLSessionWebSocketTask.Message,
    completionHandler: @escaping @Sendable ((any Error)?) -> Void
  ) {
    lock.lock()
    _sentMessages.append(message)
    lock.unlock()
    completionHandler(nil)
  }

  func receive() async throws -> URLSessionWebSocketTask.Message {
    try await withTaskCancellationHandler {
      try await withCheckedThrowingContinuation { continuation in
        lock.lock()
        if !_bufferedReceives.isEmpty {
          let next = _bufferedReceives.removeFirst()
          lock.unlock()
          continuation.resume(with: next)
          return
        }
        if Task.isCancelled {
          lock.unlock()
          continuation.resume(throwing: CancellationError())
          return
        }
        _pendingReceive = continuation
        lock.unlock()
      }
    } onCancel: {
      lock.lock()
      let pending = _pendingReceive
      _pendingReceive = nil
      lock.unlock()
      pending?.resume(throwing: CancellationError())
    }
  }

  func sendPing(pongReceiveHandler: @escaping @Sendable ((any Error)?) -> Void) {
    lock.lock()
    _pendingPings.append(pongReceiveHandler)
    lock.unlock()
  }

  func deliverText(_ text: String) {
    deliverResult(.success(.string(text)))
  }

  func failReceive(
    _ error: any Error = URLError(.networkConnectionLost),
    closeCode: URLSessionWebSocketTask.CloseCode = .invalid,
    closeReason: String? = nil
  ) {
    lock.lock()
    if closeCode != .invalid {
      _closeCode = closeCode
      _closeReason = closeReason.map { Data($0.utf8) }
    }
    lock.unlock()
    deliverResult(.failure(error))
  }

  func triggerDidClose(
    code: URLSessionWebSocketTask.CloseCode,
    reason: String? = nil
  ) {
    lock.lock()
    _closeCode = code
    _closeReason = reason.map { Data($0.utf8) }
    lock.unlock()
    onClose(self, code, reason)
  }

  func completeLatestPing(with error: (any Error)?) {
    lock.lock()
    let handler = _pendingPings.isEmpty ? nil : _pendingPings.removeFirst()
    lock.unlock()
    handler?(error)
  }

  func sentEnvelopes() -> [[String: Any]] {
    lock.lock()
    let messages = _sentMessages
    lock.unlock()
    return messages.compactMap { message in
      guard case .string(let text) = message,
        let data = text.data(using: .utf8),
        let object = try? JSONSerialization.jsonObject(with: data) as? [String: Any]
      else { return nil }
      return object
    }
  }

  func sentSubscribePayloads() -> [[String: Any]] {
    sentEnvelopes().compactMap { envelope in
      let event = envelope["event"] as? String
      guard event == "sockudo:subscribe" || event == "pusher:subscribe" else { return nil }
      return envelope["data"] as? [String: Any]
    }
  }

  func sentUnsubscribeChannels() -> [String] {
    sentEnvelopes().compactMap { envelope in
      let event = envelope["event"] as? String
      guard event == "sockudo:unsubscribe" || event == "pusher:unsubscribe" else { return nil }
      return (envelope["data"] as? [String: Any])?["channel"] as? String
    }
  }

  private func deliverResult(_ result: Result<URLSessionWebSocketTask.Message, any Error>) {
    lock.lock()
    if let pending = _pendingReceive {
      _pendingReceive = nil
      lock.unlock()
      pending.resume(with: result)
    } else {
      _bufferedReceives.append(result)
      lock.unlock()
    }
  }
}

@SockudoActor
private final class FakeSocketHarness {
  var tasks: [FakeWebSocketTask] = []
  var onTaskCreated: ((Int, FakeWebSocketTask) -> Void)?

  var latestTask: FakeWebSocketTask? { tasks.last }

  func makeClient(
    protocolVersion: Int = 2,
    activityTimeout: TimeInterval = 120,
    pongTimeout: TimeInterval = 30,
    unavailableTimeout: TimeInterval = 10,
    maxReconnectAttempts: Int? = 6,
    authorizer: ChannelAuthorizationHandler? = nil
  ) throws -> SockudoClient {
    let options = SockudoClient.Options(
      cluster: "local",
      protocolVersion: protocolVersion,
      activityTimeout: activityTimeout,
      forceTLS: false,
      enabledTransports: [.ws],
      wsHost: "127.0.0.1",
      wsPort: 6001,
      pongTimeout: pongTimeout,
      unavailableTimeout: unavailableTimeout,
      channelAuthorization: .init(customHandler: authorizer),
      maxReconnectAttempts: maxReconnectAttempts
    )
    return try SockudoClient("app-key", options: options, urlSession: nil) { [weak self] _, didClose in
      let task = FakeWebSocketTask(onClose: didClose)
      if let self {
        let index = self.tasks.count
        self.tasks.append(task)
        self.onTaskCreated?(index, task)
      }
      return task
    }
  }
}

private final class AtomicCounter: @unchecked Sendable {
  private let lock = NSLock()
  private var value = 0

  func next() -> Int {
    lock.lock()
    defer { lock.unlock() }
    value += 1
    return value
  }
}

private final class PendingAuthStore: @unchecked Sendable {
  private let lock = NSLock()
  private var callbacks:
    [(
      request: ChannelAuthorizationRequest,
      completion: @Sendable (Result<ChannelAuthorizationData, Error>) -> Void
    )] = []

  var count: Int {
    lock.lock()
    defer { lock.unlock() }
    return callbacks.count
  }

  func record(
    _ request: ChannelAuthorizationRequest,
    completion: @escaping @Sendable (Result<ChannelAuthorizationData, Error>) -> Void
  ) {
    lock.lock()
    callbacks.append((request, completion))
    lock.unlock()
  }

  func complete(at index: Int, with result: Result<ChannelAuthorizationData, Error>) {
    lock.lock()
    let entry = callbacks[index]
    lock.unlock()
    entry.completion(result)
  }

  func request(at index: Int) -> ChannelAuthorizationRequest {
    lock.lock()
    defer { lock.unlock() }
    return callbacks[index].request
  }
}

@SockudoActor
private func waitUntil(
  timeout: TimeInterval = 2,
  pollNanoseconds: UInt64 = 10_000_000,
  _ condition: () -> Bool
) async throws {
  let deadline = Date().addingTimeInterval(timeout)
  while Date() < deadline {
    if condition() { return }
    try await Task.sleep(nanoseconds: pollNanoseconds)
  }
  Issue.record("Timed out waiting for condition")
}

private func connectionEstablishedFrame(socketID: String) -> String {
  #"{"event":"sockudo:connection_established","data":{"socket_id":"\#(socketID)","activity_timeout":120}}"#
}

private func subscriptionSucceededFrame(channel: String, data: String = "{}") -> String {
  #"{"event":"sockudo_internal:subscription_succeeded","channel":"\#(channel)","data":\#(data)}"#
}

private func protocolErrorFrame(code: Int, message: String, channel: String? = nil) -> String {
  if let channel {
    return
      #"{"event":"sockudo:error","channel":"\#(channel)","data":{"code":\#(code),"message":"\#(message)"}}"#
  }
  return #"{"event":"sockudo:error","data":{"code":\#(code),"message":"\#(message)"}}"#
}

@Suite("Reconnection & Subscription Recovery")
@SockudoActor
struct ReconnectionAndSubscriptionTests {

  @Test func staleAuthorizationCompletingAfterReconnectDoesNotSendStaleSubscribe() async throws {
    let harness = FakeSocketHarness()
    let authStore = PendingAuthStore()
    let client = try harness.makeClient { request, completion in
      authStore.record(request, completion: completion)
    }
    defer { client.disconnect() }

    _ = client.subscribe("private-user-42")
    client.connect()

    let socket1 = try #require(harness.latestTask)
    socket1.deliverText(connectionEstablishedFrame(socketID: "old-socket"))
    try await waitUntil { authStore.count == 1 }
    #expect(authStore.request(at: 0).socketID == "old-socket")

    // Socket drops and reconnects immediately (4200 -> .retry -> 0s delay).
    socket1.triggerDidClose(code: .init(rawValue: 4200)!, reason: nil)
    try await waitUntil { client.socketID == nil }

    try await waitUntil { harness.tasks.count == 2 }
    let socket2 = harness.tasks[1]
    socket2.deliverText(connectionEstablishedFrame(socketID: "new-socket"))
    try await waitUntil { authStore.count == 2 }
    #expect(authStore.request(at: 1).socketID == "new-socket")

    // Stale authorization for old-socket completes late — must be dropped completely.
    authStore.complete(at: 0, with: .success(.init(auth: "app-key:stale-sig")))
    try await Task.sleep(nanoseconds: 50_000_000)
    #expect(socket2.sentSubscribePayloads().isEmpty)

    // Current authorization for new-socket succeeds and subscribes.
    authStore.complete(at: 1, with: .success(.init(auth: "app-key:fresh-sig")))
    try await waitUntil { socket2.sentSubscribePayloads().count == 1 }
    #expect(socket2.sentSubscribePayloads().first?["auth"] as? String == "app-key:fresh-sig")
  }

  @Test func staleAuthorizationCompletingDuringReconnectGapDoesNotSendOnOpeningSocket() async throws
  {
    let harness = FakeSocketHarness()
    let authStore = PendingAuthStore()
    let client = try harness.makeClient { request, completion in
      authStore.record(request, completion: completion)
    }
    defer { client.disconnect() }

    _ = client.subscribe("private-user-42")
    client.connect()

    let socket1 = try #require(harness.latestTask)
    socket1.deliverText(connectionEstablishedFrame(socketID: "old-socket"))
    try await waitUntil { authStore.count == 1 }

    // Socket closes and socket2 is opened, but connection_established has NOT arrived yet.
    socket1.triggerDidClose(code: .init(rawValue: 4200)!, reason: nil)
    try await waitUntil { harness.tasks.count == 2 }
    let socket2 = harness.tasks[1]
    #expect(client.socketID == nil)

    // Completing old-socket auth during this gap must not send onto socket2.
    authStore.complete(at: 0, with: .success(.init(auth: "app-key:stale-sig")))
    try await Task.sleep(nanoseconds: 50_000_000)
    #expect(socket2.sentSubscribePayloads().isEmpty)
  }

  @Test func stalePresenceAndEncryptedAuthorizationDoesNotCorruptChannelState() async throws {
    let harness = FakeSocketHarness()
    let authStore = PendingAuthStore()
    let client = try harness.makeClient { request, completion in
      authStore.record(request, completion: completion)
    }
    defer { client.disconnect() }

    let presence = try #require(client.subscribe("presence-room") as? PresenceChannel)
    let encrypted = try #require(client.subscribe("private-encrypted-room") as? EncryptedChannel)
    client.connect()

    let socket1 = try #require(harness.latestTask)
    socket1.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { authStore.count == 2 }

    socket1.triggerDidClose(code: .init(rawValue: 4200)!, reason: nil)
    try await waitUntil { harness.tasks.count == 2 }
    let socket2 = harness.tasks[1]
    socket2.deliverText(connectionEstablishedFrame(socketID: "socket-2"))
    try await waitUntil { authStore.count == 4 }

    let staleSecret = Data(repeating: 0x11, count: 32).base64EncodedString()
    let freshSecret = Data(repeating: 0x22, count: 32).base64EncodedString()

    // Complete fresh auths first, then stale auths.
    for index in 2..<4 {
      let req = authStore.request(at: index)
      if req.channelName == "presence-room" {
        authStore.complete(
          at: index,
          with: .success(.init(auth: "key:fresh", channelData: #"{"user_id":"fresh-user"}"#))
        )
      } else {
        authStore.complete(
          at: index,
          with: .success(.init(auth: "key:fresh", sharedSecret: freshSecret))
        )
      }
    }
    try await waitUntil { socket2.sentSubscribePayloads().count == 2 }
    #expect(presence.members.myID == "fresh-user")
    #expect(encrypted.subscriptionPending == true)

    // Now finish stale auths from socket-1: must NOT overwrite presence.members.myID.
    for index in 0..<2 {
      let req = authStore.request(at: index)
      if req.channelName == "presence-room" {
        authStore.complete(
          at: index,
          with: .success(.init(auth: "key:stale", channelData: #"{"user_id":"stale-user"}"#))
        )
      } else {
        authStore.complete(
          at: index,
          with: .success(.init(auth: "key:stale", sharedSecret: staleSecret))
        )
      }
    }
    try await Task.sleep(nanoseconds: 50_000_000)
    #expect(presence.members.myID == "fresh-user")
    #expect(socket2.sentSubscribePayloads().count == 2)
  }

  @Test func staleTaskCloseAndPingFailureDoNotClobberNewSocket() async throws {
    let harness = FakeSocketHarness()
    let client = try harness.makeClient(activityTimeout: 0.02, pongTimeout: 5)
    defer { client.disconnect() }

    client.connect()
    let socket1 = try #require(harness.latestTask)
    socket1.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { client.socketID == "socket-1" }

    // Wait explicitly for the activity timer to send a ping on socket1.
    try await waitUntil(timeout: 2) { socket1.pendingPingCount == 1 }

    // Trigger reconnect to socket2.
    client.scheduleRetry(after: 0)
    try await waitUntil { harness.tasks.count == 2 }
    let socket2 = harness.tasks[1]
    socket2.deliverText(connectionEstablishedFrame(socketID: "socket-2"))
    try await waitUntil { client.socketID == "socket-2" }

    // Late callbacks from socket1 must be completely ignored.
    socket1.completeLatestPing(with: URLError(.cancelled))
    socket1.triggerDidClose(code: .abnormalClosure, reason: "stale close")
    try await Task.sleep(nanoseconds: 50_000_000)

    #expect(client.connectionState == .connected)
    #expect(client.socketID == "socket-2")
    #expect(harness.tasks.count == 2)
    #expect(socket2.cancelCount == 0)
  }

  @Test func directScheduleRetryResetsChannelsAndResubscribesOnReconnect() async throws {
    let harness = FakeSocketHarness()
    let client = try harness.makeClient { request, completion in
      completion(.success(.init(auth: "key:\(request.socketID)")))
    }
    defer { client.disconnect() }

    let channel = client.subscribe("private-user-1")
    client.connect()
    let socket1 = try #require(harness.latestTask)
    socket1.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { socket1.sentSubscribePayloads().count == 1 }
    socket1.deliverText(subscriptionSucceededFrame(channel: "private-user-1"))
    try await waitUntil { channel.isSubscribed }

    // Direct scheduleRetry(after: 0) (same path as V2 ping timeout / reachability).
    client.scheduleRetry(after: 0)
    try await waitUntil { harness.tasks.count == 2 }

    #expect(client.socketID == nil)
    #expect(channel.isSubscribed == false)
    #expect(channel.subscriptionPending == false)

    let socket2 = harness.tasks[1]
    socket2.deliverText(connectionEstablishedFrame(socketID: "socket-2"))
    try await waitUntil { socket2.sentSubscribePayloads().count == 1 }
    #expect(socket2.sentSubscribePayloads().first?["auth"] as? String == "key:socket-2")
  }

  @Test func maxReconnectAttemptsReachedResetsTransportAndChannels() async throws {
    let harness = FakeSocketHarness()
    let client = try harness.makeClient(maxReconnectAttempts: 1) { request, completion in
      completion(.success(.init(auth: "key:\(request.socketID)")))
    }
    defer { client.disconnect() }

    let channel = client.subscribe("private-user-1")
    client.connect()
    let socket1 = try #require(harness.latestTask)
    socket1.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { socket1.sentSubscribePayloads().count == 1 }
    socket1.deliverText(subscriptionSucceededFrame(channel: "private-user-1"))
    try await waitUntil { channel.isSubscribed }

    client.reconnectAttempts = 1
    client.scheduleRetry(after: 0)

    #expect(client.connectionState == .disconnected)
    #expect(client.socketID == nil)
    #expect(channel.isSubscribed == false)
    #expect(channel.subscriptionPending == false)
    #expect(socket1.cancelCount == 1)
  }

  @Test func protocolError4009ClearsPendingBeforeListenersAndAllowsImmediateResubscribe()
    async throws
  {
    let harness = FakeSocketHarness()
    let authAttempt = AtomicCounter()
    let client = try harness.makeClient { request, completion in
      let attempt = authAttempt.next()
      completion(.success(.init(auth: "key:\(request.socketID):\(attempt)")))
    }
    defer { client.disconnect() }

    let channel = client.subscribe("private-user-42")
    var order: [String] = []
    var pendingDuringConnectionError: Bool?
    var receivedSubError: [String: Any]?

    client.bind("error") { _, _ in
      order.append("connection_error")
      pendingDuringConnectionError = channel.subscriptionPending
    }
    channel.bind("sockudo:subscription_error") { data, _ in
      order.append("subscription_error")
      receivedSubError = data as? [String: Any]
      // Calling subscribe(name) directly (iOS SockudoRealtime pattern) must work immediately.
      _ = client.subscribe("private-user-42")
    }

    client.connect()
    let socket = try #require(harness.latestTask)
    socket.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { socket.sentSubscribePayloads().count == 1 }
    #expect(channel.subscriptionPending == true)

    socket.deliverText(
      protocolErrorFrame(
        code: 4009,
        message: "Authentication error: Channel requires authentication",
        channel: "private-user-42"
      )
    )

    try await waitUntil { socket.sentSubscribePayloads().count == 2 }
    #expect(order == ["connection_error", "subscription_error"])
    #expect(pendingDuringConnectionError == false)
    #expect(receivedSubError?["type"] as? String == "AuthError")
    #expect(receivedSubError?["code"] as? Int == 4009)
    #expect(socket.sentSubscribePayloads()[1]["auth"] as? String == "key:socket-1:2")
  }

  @Test func legacyChannelLess4009OnlyTargetsSubscribingPrivateChannels() async throws {
    let harness = FakeSocketHarness()
    let authStore = PendingAuthStore()
    let client = try harness.makeClient { request, completion in
      authStore.record(request, completion: completion)
    }
    defer { client.disconnect() }

    let subscribingPrivate = client.subscribe("private-subscribing")
    let authorizingPrivate = client.subscribe("private-authorizing")
    let subscribedPrivate = client.subscribe("private-subscribed")
    let publicChannel = client.subscribe("public-updates")

    var failedChannels: [String] = []
    for channel in [subscribingPrivate, authorizingPrivate, subscribedPrivate, publicChannel] {
      channel.bind("sockudo:subscription_error") { _, _ in
        failedChannels.append(channel.name)
      }
    }

    client.connect()
    let socket = try #require(harness.latestTask)
    socket.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { authStore.count == 3 }

    // Complete auth for private-subscribing and private-subscribed; keep private-authorizing in .authorizing.
    for index in 0..<authStore.count {
      let name = authStore.request(at: index).channelName
      if name == "private-subscribing" || name == "private-subscribed" {
        authStore.complete(at: index, with: .success(.init(auth: "key:sig")))
      }
    }
    try await waitUntil { socket.sentSubscribePayloads().count == 3 }  // 2 private + 1 public

    // Mark private-subscribed as subscribed.
    socket.deliverText(subscriptionSucceededFrame(channel: "private-subscribed"))
    try await waitUntil { subscribedPrivate.isSubscribed }

    // Legacy server sends channel-less 4009 ("Invalid key").
    socket.deliverText(protocolErrorFrame(code: 4009, message: "Invalid key", channel: nil))
    try await waitUntil { failedChannels == ["private-subscribing"] }

    #expect(subscribingPrivate.subscriptionPending == false)
    #expect(authorizingPrivate.subscriptionPending == true)  // untouched: never sent subscribe
    #expect(subscribedPrivate.isSubscribed == true)
    #expect(publicChannel.subscriptionPending == true)
  }

  @Test func connectionLevel4009DoesNotEmitChannelSubscriptionError() async throws {
    let harness = FakeSocketHarness()
    let client = try harness.makeClient { _, completion in
      completion(.success(.init(auth: "key:sig")))
    }
    defer { client.disconnect() }

    let channel = client.subscribe("private-user-42")
    var channelErrorCount = 0
    var connectionErrorCount = 0
    client.bind("error") { _, _ in connectionErrorCount += 1 }
    channel.bind("sockudo:subscription_error") { _, _ in channelErrorCount += 1 }

    client.connect()
    let socket = try #require(harness.latestTask)
    socket.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { socket.sentSubscribePayloads().count == 1 }

    socket.deliverText(
      protocolErrorFrame(code: 4009, message: "Connection is unauthorized", channel: nil))
    try await waitUntil { connectionErrorCount == 1 }
    try await Task.sleep(nanoseconds: 40_000_000)

    #expect(channelErrorCount == 0)
    #expect(channel.subscriptionPending == true)
  }

  @Test func blankAuthRejectedLocallyWithoutSendingSubscribe() async throws {
    let harness = FakeSocketHarness()
    let client = try harness.makeClient { _, completion in
      completion(.success(.init(auth: "   ")))
    }
    defer { client.disconnect() }

    let channel = client.subscribe("private-user-42")
    var subError: [String: Any]?
    channel.bind("sockudo:subscription_error") { data, _ in
      subError = data as? [String: Any]
    }

    client.connect()
    let socket = try #require(harness.latestTask)
    socket.deliverText(connectionEstablishedFrame(socketID: "socket-1"))

    try await waitUntil { subError != nil }
    #expect(subError?["type"] as? String == "AuthError")
    #expect(channel.subscriptionPending == false)
    #expect(socket.sentSubscribePayloads().isEmpty)
  }

  @Test func unsubscribeWhileAuthorizingCancelsWithoutSendingSubscribe() async throws {
    let harness = FakeSocketHarness()
    let authStore = PendingAuthStore()
    let client = try harness.makeClient { request, completion in
      authStore.record(request, completion: completion)
    }
    defer { client.disconnect() }

    _ = client.subscribe("private-user-42")
    client.connect()
    let socket = try #require(harness.latestTask)
    socket.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { authStore.count == 1 }

    client.unsubscribe("private-user-42")
    #expect(client.channel(named: "private-user-42") == nil)

    authStore.complete(at: 0, with: .success(.init(auth: "key:sig")))
    try await Task.sleep(nanoseconds: 50_000_000)
    #expect(socket.sentSubscribePayloads().isEmpty)
  }

  @Test func rapidUnsubscribeAndResubscribeAfterSubscribeSentDefersReplacement() async throws {
    let harness = FakeSocketHarness()
    let authCount = AtomicCounter()
    let client = try harness.makeClient { _, completion in
      let attempt = authCount.next()
      completion(.success(.init(auth: "key:attempt-\(attempt)")))
    }
    defer { client.disconnect() }

    let firstChannel = client.subscribe("private-user-42")
    var firstSucceeded = false
    firstChannel.bind("sockudo:subscription_succeeded") { _, _ in firstSucceeded = true }

    client.connect()
    let socket = try #require(harness.latestTask)
    socket.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { socket.sentSubscribePayloads().count == 1 }

    // Unsubscribe while first subscribe is in flight on the wire, then immediately resubscribe.
    client.unsubscribe("private-user-42")
    let replacement = client.subscribe("private-user-42")
    #expect(replacement !== firstChannel)

    // Replacement must wait until firstChannel's reply settles.
    try await Task.sleep(nanoseconds: 50_000_000)
    #expect(socket.sentSubscribePayloads().count == 1)

    // Server acks the cancelled subscribe -> SDK unsubscribes first, then subscribes replacement.
    socket.deliverText(subscriptionSucceededFrame(channel: "private-user-42"))
    try await waitUntil {
      socket.sentUnsubscribeChannels() == ["private-user-42"]
        && socket.sentSubscribePayloads().count == 2
    }
    #expect(firstSucceeded == false)
    #expect(socket.sentSubscribePayloads()[1]["auth"] as? String == "key:attempt-2")
  }

  @Test func ambiguousLegacyErrorWithCancelledPendingReconnectsCleanly() async throws {
    let harness = FakeSocketHarness()
    let client = try harness.makeClient { _, completion in
      completion(.success(.init(auth: "key:sig")))
    }
    defer { client.disconnect() }

    _ = client.subscribe("private-a")
    _ = client.subscribe("private-b")
    client.connect()
    let socket1 = try #require(harness.latestTask)
    socket1.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { socket1.sentSubscribePayloads().count == 2 }

    // Cancel private-a while both private-a and private-b are awaiting server reply.
    client.unsubscribe("private-a")
    _ = client.subscribe("private-a")

    // Ambiguous legacy channel-less 4009 triggers clean reconnect.
    socket1.deliverText(
      protocolErrorFrame(
        code: 4009,
        message: "Authentication error: Channel requires authentication",
        channel: nil
      )
    )
    try await waitUntil { harness.tasks.count == 2 }
    #expect(socket1.cancelCount == 1)
  }

  @Test func disconnectInsideConnectedListenerAbortsSubscribeAll() async throws {
    let harness = FakeSocketHarness()
    let client = try harness.makeClient { _, completion in
      completion(.success(.init(auth: "key:sig")))
    }
    defer { client.disconnect() }

    _ = client.subscribe("private-user-42")
    client.bind("connected") { _, _ in
      client.disconnect()
    }

    client.connect()
    let socket = try #require(harness.latestTask)
    socket.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { client.connectionState == .disconnected }
    try await Task.sleep(nanoseconds: 40_000_000)

    #expect(client.socketID == nil)
    #expect(socket.sentSubscribePayloads().isEmpty)
  }

  @Test func receiveFailurePreservesRefusedCloseCode() async throws {
    let harness = FakeSocketHarness()
    let client = try harness.makeClient()
    defer { client.disconnect() }

    client.connect()
    let socket = try #require(harness.latestTask)
    socket.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { client.socketID == "socket-1" }

    // Server closed with 4009 (refused) and receive() fails before didClose fires.
    socket.failReceive(
      URLError(.networkConnectionLost),
      closeCode: .init(rawValue: 4009)!,
      closeReason: "Connection unauthorized"
    )
    try await waitUntil { client.connectionState == .disconnected }
    try await Task.sleep(nanoseconds: 50_000_000)

    // Refused close code must not schedule a reconnect.
    #expect(harness.tasks.count == 1)
    #expect(client.socketID == nil)
  }

  @Test func unsubscribeAndResubscribeFromConnectionErrorListenerSucceedsImmediately() async throws
  {
    let harness = FakeSocketHarness()
    let authCount = AtomicCounter()
    let client = try harness.makeClient { _, completion in
      let attempt = authCount.next()
      completion(.success(.init(auth: "key:attempt-\(attempt)")))
    }
    defer { client.disconnect() }

    _ = client.subscribe("private-user-42")
    var retried = false
    client.bind("error") { _, _ in
      guard !retried else { return }
      retried = true
      client.unsubscribe("private-user-42")
      _ = client.subscribe("private-user-42")
    }

    client.connect()
    let socket = try #require(harness.latestTask)
    socket.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { socket.sentSubscribePayloads().count == 1 }

    socket.deliverText(
      protocolErrorFrame(
        code: 4009,
        message: "Authentication error: Channel requires authentication",
        channel: "private-user-42"
      )
    )
    try await waitUntil { socket.sentSubscribePayloads().count == 2 }
    #expect(socket.sentSubscribePayloads()[1]["auth"] as? String == "key:attempt-2")
  }

  @Test func channelScoped4009OnCancelledPendingSilentlyResumesReplacement() async throws {
    let harness = FakeSocketHarness()
    let authCount = AtomicCounter()
    let client = try harness.makeClient { _, completion in
      let attempt = authCount.next()
      completion(.success(.init(auth: "key:attempt-\(attempt)")))
    }
    defer { client.disconnect() }

    let firstChannel = client.subscribe("private-user-42")
    var firstErrors = 0
    firstChannel.bind("sockudo:subscription_error") { _, _ in firstErrors += 1 }

    client.connect()
    let socket = try #require(harness.latestTask)
    socket.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { socket.sentSubscribePayloads().count == 1 }

    client.unsubscribe("private-user-42")
    let replacement = client.subscribe("private-user-42")
    var replacementErrors = 0
    replacement.bind("sockudo:subscription_error") { _, _ in replacementErrors += 1 }

    socket.deliverText(
      protocolErrorFrame(
        code: 4009,
        message: "Authentication error: Channel requires authentication",
        channel: "private-user-42"
      )
    )
    try await waitUntil { socket.sentSubscribePayloads().count == 2 }
    #expect(firstErrors == 0)
    #expect(replacementErrors == 0)
    #expect(socket.sentSubscribePayloads()[1]["auth"] as? String == "key:attempt-2")
  }

  @Test func disconnectWhileInitialCapabilityTokenInFlightDoesNotOpenWebSocket() async throws {
    final class CallbackBox: @unchecked Sendable {
      private let lock = NSLock()
      private var stored: (@Sendable (Result<String, Error>) -> Void)?
      func set(_ callback: @escaping @Sendable (Result<String, Error>) -> Void) {
        lock.lock()
        stored = callback
        lock.unlock()
      }
      func get() -> (@Sendable (Result<String, Error>) -> Void)? {
        lock.lock()
        defer { lock.unlock() }
        return stored
      }
    }

    let harness = FakeSocketHarness()
    let tokenCallback = CallbackBox()
    let options = SockudoClient.Options(
      cluster: "local",
      protocolVersion: 2,
      forceTLS: false,
      enabledTransports: [.ws],
      wsHost: "127.0.0.1",
      wsPort: 6001,
      capabilityToken: .init(provider: { completion in
        tokenCallback.set(completion)
      })
    )
    let client = try SockudoClient("app-key", options: options, urlSession: nil) { [weak harness] _, didClose in
      let task = FakeWebSocketTask(onClose: didClose)
      harness?.tasks.append(task)
      return task
    }
    defer { client.disconnect() }

    client.connect()
    try await waitUntil { tokenCallback.get() != nil }

    client.disconnect()
    tokenCallback.get()?(.success("fresh-cap-token"))

    try await Task.sleep(nanoseconds: 50_000_000)
    #expect(client.connectionState == .disconnected)
    #expect(harness.tasks.isEmpty)
  }

  @Test func hungConnectTimesOutCancelsTaskAndRetriesWithNewSocket() async throws {
    let harness = FakeSocketHarness()
    // Deliver connection_established immediately when socket2 opens so it cannot race
    // a second unavailableTimeout on a loaded CI runner.
    harness.onTaskCreated = { index, task in
      if index == 1 {
        task.deliverText(connectionEstablishedFrame(socketID: "socket-2"))
      }
    }
    let client = try harness.makeClient(unavailableTimeout: 0.1, maxReconnectAttempts: 3)
    defer { client.disconnect() }

    var states: [String] = []
    client.bind("state_change") { data, _ in
      if let dict = data as? [String: String], let current = dict["current"] {
        states.append(current)
      }
    }

    // socket1 opens but never delivers connection_established (receive() hangs).
    client.connect()
    let socket1 = try #require(harness.latestTask)

    // unavailableTimeout tears down socket1 and opens socket2, which connects cleanly.
    try await waitUntil(timeout: 2) { client.connectionState == .connected }
    #expect(harness.tasks.count == 2)
    #expect(socket1.cancelCount == 1)
    #expect(states.contains("unavailable"))
    #expect(states.contains("reconnecting"))
    #expect(client.socketID == "socket-2")
  }

  @Test func hungConnectRespectsMaxReconnectAttempts() async throws {
    let harness = FakeSocketHarness()
    let client = try harness.makeClient(unavailableTimeout: 0.02, maxReconnectAttempts: 1)
    defer { client.disconnect() }

    client.connect()
    let socket1 = try #require(harness.latestTask)
    // First attempt times out -> schedules retry (attempt 1 -> socket2).
    try await waitUntil(timeout: 2) { harness.tasks.count == 2 }
    #expect(socket1.cancelCount == 1)

    // Second attempt times out at attempt == maxReconnectAttempts (1) -> transitions to disconnected.
    try await waitUntil(timeout: 2) { client.connectionState == .disconnected }
    #expect(harness.tasks[1].cancelCount == 1)
    try await Task.sleep(nanoseconds: 50_000_000)
    #expect(harness.tasks.count == 2)
  }

  @Test func disconnectInsideUnavailableListenerStopsRetry() async throws {
    let harness = FakeSocketHarness()
    let client = try harness.makeClient(unavailableTimeout: 0.02, maxReconnectAttempts: 3)
    defer { client.disconnect() }

    client.bind("unavailable") { _, _ in
      client.disconnect()
    }

    client.connect()
    let socket1 = try #require(harness.latestTask)
    try await waitUntil(timeout: 2) { client.connectionState == .disconnected }
    try await Task.sleep(nanoseconds: 60_000_000)

    #expect(socket1.cancelCount == 1)
    #expect(harness.tasks.count == 1)
  }

  @Test func releasingConnectedClientWithoutDisconnectDeallocatesAndCancelsSocket() async throws {
    let harness = FakeSocketHarness()
    weak var weakClient: SockudoClient?
    var socket: FakeWebSocketTask?

    do {
      let client = try harness.makeClient()
      weakClient = client
      client.connect()
      let task = try #require(harness.latestTask)
      socket = task
      task.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
      try await waitUntil { client.socketID == "socket-1" }
    }

    // Releasing the last strong reference must not be blocked by the receive loop.
    try await waitUntil(timeout: 2) { weakClient == nil }
    #expect(weakClient == nil)
    #expect(socket?.cancelCount == 1)
  }

  @Test func staleCapabilityTokenRequestDoesNotOverwriteNewerTokenOrRefreshTimer() async throws {
    final class TokenCallbacks: @unchecked Sendable {
      private let lock = NSLock()
      private var callbacks: [@Sendable (Result<String, Error>) -> Void] = []

      var count: Int {
        lock.lock()
        defer { lock.unlock() }
        return callbacks.count
      }

      func append(_ callback: @escaping @Sendable (Result<String, Error>) -> Void) {
        lock.lock()
        callbacks.append(callback)
        lock.unlock()
      }

      func complete(at index: Int, with result: Result<String, Error>) {
        lock.lock()
        let callback = callbacks[index]
        lock.unlock()
        callback(result)
      }
    }

    func makeJWT(iat: Int64 = Int64(Date().timeIntervalSince1970), exp: Int64) throws -> String {
      let header = try JSONSerialization.data(withJSONObject: ["alg": "HS256"])
      let payload = try JSONSerialization.data(
        withJSONObject: ["iat": iat, "exp": exp])
      let encode: (Data) -> String = {
        $0.base64EncodedString()
          .replacingOccurrences(of: "+", with: "-")
          .replacingOccurrences(of: "/", with: "_")
          .replacingOccurrences(of: "=", with: "")
      }
      return "\(encode(header)).\(encode(payload)).sig"
    }

    let harness = FakeSocketHarness()
    let callbacks = TokenCallbacks()
    // Keep the default 10 s unavailableTimeout so no second watchdog can race handshake delivery.
    let options = SockudoClient.Options(
      cluster: "local",
      protocolVersion: 2,
      forceTLS: false,
      enabledTransports: [.ws],
      wsHost: "127.0.0.1",
      wsPort: 6001,
      capabilityToken: .init(provider: { completion in
        callbacks.append(completion)
      }),
      maxReconnectAttempts: 3
    )
    let client = try SockudoClient("app-key", options: options, urlSession: nil) { [weak harness] _, didClose in
      let task = FakeWebSocketTask(onClose: didClose)
      harness?.tasks.append(task)
      return task
    }
    defer { client.disconnect() }

    // Deterministically abandon the in-flight first token request and trigger retry #2.
    client.connect()
    try await waitUntil(timeout: 2) { callbacks.count == 1 }
    client.scheduleRetry(after: 0)
    try await waitUntil(timeout: 2) { callbacks.count == 2 }

    let freshJWT = try makeJWT(exp: Int64(Date().timeIntervalSince1970) + 3600)
    callbacks.complete(at: 1, with: .success(freshJWT))
    try await waitUntil(timeout: 2) { harness.tasks.count == 1 }
    let socket1 = try #require(harness.latestTask)
    socket1.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil(timeout: 2) { client.socketID == "socket-1" }
    #expect(client.config.capabilityToken == freshJWT)
    #expect(client.hasCapabilityTokenRefreshTimer == true)

    // Stale first request finishes late with an opaque token — must NOT clobber freshJWT or cancel its refresh timer.
    callbacks.complete(at: 0, with: .success("stale-opaque-token"))
    try await Task.sleep(nanoseconds: 50_000_000)

    #expect(client.config.capabilityToken == freshJWT)
    #expect(client.hasCapabilityTokenRefreshTimer == true)
    #expect(harness.tasks.count == 1)
  }

  @Test func teardownCancelsRefreshTimerAndSessionChangeDoesNotWedgeFutureRefreshes() async throws {
    final class TokenCallbacks: @unchecked Sendable {
      private let lock = NSLock()
      private var callbacks: [@Sendable (Result<String, Error>) -> Void] = []

      var count: Int {
        lock.lock()
        defer { lock.unlock() }
        return callbacks.count
      }

      func append(_ callback: @escaping @Sendable (Result<String, Error>) -> Void) {
        lock.lock()
        callbacks.append(callback)
        lock.unlock()
      }

      func complete(at index: Int, with result: Result<String, Error>) {
        lock.lock()
        let callback = callbacks[index]
        lock.unlock()
        callback(result)
      }
    }

    func makeJWT(iat: Int64 = Int64(Date().timeIntervalSince1970), exp: Int64) throws -> String {
      let header = try JSONSerialization.data(withJSONObject: ["alg": "HS256"])
      let payload = try JSONSerialization.data(
        withJSONObject: ["iat": iat, "exp": exp])
      let encode: (Data) -> String = {
        $0.base64EncodedString()
          .replacingOccurrences(of: "+", with: "-")
          .replacingOccurrences(of: "/", with: "_")
          .replacingOccurrences(of: "=", with: "")
      }
      return "\(encode(header)).\(encode(payload)).sig"
    }

    let harness = FakeSocketHarness()
    let callbacks = TokenCallbacks()
    let options = SockudoClient.Options(
      cluster: "local",
      protocolVersion: 2,
      forceTLS: false,
      enabledTransports: [.ws],
      wsHost: "127.0.0.1",
      wsPort: 6001,
      unavailableTimeout: 10,
      capabilityToken: .init(provider: { completion in
        callbacks.append(completion)
      }),
      maxReconnectAttempts: 3
    )
    let client = try SockudoClient("app-key", options: options, urlSession: nil) { [weak harness] _, didClose in
      let task = FakeWebSocketTask(onClose: didClose)
      harness?.tasks.append(task)
      return task
    }
    defer { client.disconnect() }

    // 1. Connect with a JWT that arms the proactive refresh timer, then drop the socket:
    // teardownTransport() must cancel the old refresh timer immediately.
    client.connect()
    try await waitUntil(timeout: 2) { callbacks.count == 1 }
    let jwt1 = try makeJWT(exp: Int64(Date().timeIntervalSince1970) + 3600)
    callbacks.complete(at: 0, with: .success(jwt1))
    try await waitUntil(timeout: 2) { harness.tasks.count == 1 }
    let socket1 = try #require(harness.latestTask)
    socket1.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil(timeout: 2) { client.socketID == "socket-1" }
    #expect(client.hasCapabilityTokenRefreshTimer == true)

    // Close with a non-retrying code (4009) so no 0 s reconnect retry races client.disconnect().
    socket1.failReceive(closeCode: .init(rawValue: 4009)!)
    try await waitUntil(timeout: 2) { client.socketID == nil }
    #expect(client.hasCapabilityTokenRefreshTimer == false)

    // 2. Even if an in-place refresh starts while transport.session == nil and completes
    // after a new socket opens, activeTokenRefresh must be cleared so subsequent
    // sockudo:token_expired events still trigger an in-place refresh.
    // Use a positive lifetime with refreshAt in the past so a real refresh timer fires immediately.
    client.disconnect()
    let now = Int64(Date().timeIntervalSince1970)
    let jwtDueForRefresh = try makeJWT(iat: now - 1000, exp: now - 10)
    client.scheduleCapabilityTokenRefreshIfNeeded(for: jwtDueForRefresh)
    try await waitUntil(timeout: 2) { callbacks.count == 2 }  // refresh #1 started with session == nil

    client.connect()
    try await waitUntil(timeout: 2) { callbacks.count == 3 }  // initial token for new connect
    let jwt2 = try makeJWT(exp: Int64(Date().timeIntervalSince1970) + 3600)
    callbacks.complete(at: 2, with: .success(jwt2))
    try await waitUntil(timeout: 2) { harness.tasks.count == 2 }
    let socket2 = try #require(harness.latestTask)
    socket2.deliverText(connectionEstablishedFrame(socketID: "socket-2"))
    try await waitUntil(timeout: 2) { client.socketID == "socket-2" }

    // Stale refresh #1 returns after socket2 is active: must be ignored AND clear activeTokenRefresh.
    callbacks.complete(at: 1, with: .success("stale-refresh-token"))
    try await Task.sleep(nanoseconds: 50_000_000)
    #expect(client.config.capabilityToken == jwt2)

    // Subsequent server-driven token_expired on socket2 must NOT be blocked.
    socket2.deliverText(
      #"{"event":"sockudo:token_expired","data":{"code":40142,"reason":"expired"}}"#)
    try await waitUntil(timeout: 2) { callbacks.count == 4 }
    callbacks.complete(at: 3, with: .success("fresh-after-stale-refresh"))
    try await waitUntil(timeout: 2) {
      client.config.capabilityToken == "fresh-after-stale-refresh"
    }
    let authFrames = socket2.sentEnvelopes().filter {
      ($0["event"] as? String) == "sockudo:auth"
    }
    #expect(authFrames.count == 1)
  }

  @Test func connectStartsReachabilityBeforeHandshakeAndSkipsOnEmptyTransports() async throws {
    let harness = FakeSocketHarness()
    let client = try harness.makeClient()
    defer { client.disconnect() }

    #expect(client.isReachabilityMonitoringStarted == false)
    client.connect()
    #expect(client.isReachabilityMonitoringStarted == true)

    let badOptions = SockudoClient.Options(
      cluster: "local",
      enabledTransports: []
    )
    let failedClient = try SockudoClient("app-key", options: badOptions, urlSession: nil) { _, didClose in
      FakeWebSocketTask(onClose: didClose)
    }
    failedClient.connect()
    #expect(failedClient.connectionState == .failed)
    #expect(failedClient.isReachabilityMonitoringStarted == false)
  }

  @Test func onlineResetsAttemptsAndResumesExhaustedBudgetButNotRefusedOrManual() async throws {
    // 1. Exhausted retry budget resumes via connect() on online.
    let harness = FakeSocketHarness()
    let client = try harness.makeClient(maxReconnectAttempts: 1)
    defer { client.disconnect() }

    client.connect()
    let socket1 = try #require(harness.latestTask)
    socket1.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { client.socketID == "socket-1" }

    client.reconnectAttempts = 1
    client.scheduleRetry(after: 0)
    #expect(client.connectionState == .disconnected)

    client.handleReachabilityChange(isOnline: true)
    try await waitUntil { harness.tasks.count == 2 }
    #expect(client.connectionState == .connecting)

    // 2. While reconnecting with high attempt count, online resets attempts and retries immediately.
    client.reconnectAttempts = 5
    client.scheduleRetry(after: 60)
    client.handleReachabilityChange(isOnline: true)
    try await waitUntil { harness.tasks.count == 3 }
    #expect(client.reconnectAttempts <= 1)

    // 3. Refused (4009) must NOT auto-reconnect on online.
    let socket3 = harness.tasks[2]
    socket3.triggerDidClose(code: .init(rawValue: 4009)!, reason: "Unauthorized")
    try await waitUntil { client.connectionState == .disconnected }
    client.handleReachabilityChange(isOnline: true)
    try await Task.sleep(nanoseconds: 50_000_000)
    #expect(client.connectionState == .disconnected)
    #expect(harness.tasks.count == 3)

    // 4. Manual disconnect must NOT auto-reconnect on online.
    client.connect()
    try await waitUntil { harness.tasks.count == 4 }
    client.disconnect()
    client.handleReachabilityChange(isOnline: true)
    try await Task.sleep(nanoseconds: 50_000_000)
    #expect(client.connectionState == .disconnected)
    #expect(harness.tasks.count == 4)
  }

  @Test func openWebSocketThrowResetsTransportAndDoesNotRearmUnavailableTimer() async throws {
    let harness = FakeSocketHarness()
    // URLComponents rejects a non-empty path without a leading "/", causing socketURL to throw.
    let options = SockudoClient.Options(
      cluster: "local",
      protocolVersion: 2,
      forceTLS: false,
      enabledTransports: [.ws],
      wsHost: "127.0.0.1",
      wsPort: 6001,
      wsPath: "invalid-no-leading-slash",
      unavailableTimeout: 0.03
    )
    let client = try SockudoClient("app-key", options: options, urlSession: nil) { [weak harness] _, didClose in
      let task = FakeWebSocketTask(onClose: didClose)
      harness?.tasks.append(task)
      return task
    }
    defer { client.disconnect() }

    var sawUnavailable = false
    client.bind("unavailable") { _, _ in sawUnavailable = true }

    client.connect()
    #expect(client.connectionState == .failed)
    try await Task.sleep(nanoseconds: 80_000_000)

    #expect(sawUnavailable == false)
    #expect(client.connectionState == .failed)
    #expect(harness.tasks.isEmpty)
  }

  @Test func capabilityTokenFailureDuringReconnectRetriesInsteadOfFailing() async throws {
    let harness = FakeSocketHarness()
    let callCount = AtomicCounter()
    let options = SockudoClient.Options(
      cluster: "local",
      protocolVersion: 2,
      forceTLS: false,
      enabledTransports: [.ws],
      wsHost: "127.0.0.1",
      wsPort: 6001,
      capabilityToken: .init(provider: { completion in
        let attempt = callCount.next()
        if attempt == 2 {
          completion(.failure(URLError(.notConnectedToInternet)))
        } else {
          completion(.success("token-\(attempt)"))
        }
      }),
      maxReconnectAttempts: 5
    )
    let client = try SockudoClient("app-key", options: options, urlSession: nil) { [weak harness] _, didClose in
      let task = FakeWebSocketTask(onClose: didClose)
      harness?.tasks.append(task)
      return task
    }
    defer { client.disconnect() }

    // Initial connect succeeds with token-1.
    client.connect()
    try await waitUntil { harness.tasks.count == 1 }
    let socket1 = harness.tasks[0]
    socket1.deliverText(connectionEstablishedFrame(socketID: "socket-1"))
    try await waitUntil { client.connectionState == .connected }

    // Socket drops (4200 -> 0s retry). Attempt 2 token fetch fails; must retry instead of .failed.
    socket1.triggerDidClose(code: .init(rawValue: 4200)!, reason: nil)
    try await waitUntil(timeout: 3) { harness.tasks.count == 2 }
    #expect(client.connectionState != .failed)
    #expect(client.config.capabilityToken == "token-3")
  }

  @Test func retryJitterMsBoundsImmediateRetryDelayAndClampsNegative() throws {
    let jittered = try SockudoClient(
      "app-key",
      options: .init(cluster: "local", retryJitterMs: 250)
    )
    var sawNonZero = false
    for _ in 0..<100 {
      let delay = jittered.reconnectDelay(for: .retry)
      #expect(delay >= 0)
      #expect(delay <= 0.25)
      if delay > 0 { sawNonZero = true }
    }
    #expect(sawNonZero == true)
    #expect(jittered.reconnectDelay(for: .tlsOnly) == 0)

    let negative = try SockudoClient(
      "app-key",
      options: .init(cluster: "local", retryJitterMs: -100)
    )
    #expect(negative.reconnectDelay(for: .retry) == 0)
  }

  @Test func errorFrame4000PlusWhileConnectingAppliesCloseAction() async throws {
    // 1. Fatal 4009 error frame before connection_established tears down and refuses retry.
    let harness1 = FakeSocketHarness()
    let client1 = try harness1.makeClient()
    defer { client1.disconnect() }

    client1.connect()
    let socket1 = try #require(harness1.latestTask)
    socket1.deliverText(protocolErrorFrame(code: 4009, message: "Connection is unauthorized"))
    try await waitUntil { client1.connectionState == .disconnected }
    try await Task.sleep(nanoseconds: 50_000_000)
    #expect(socket1.cancelCount == 1)
    #expect(harness1.tasks.count == 1)

    // 2. 4200 error frame while .connecting (even during .reconnecting) triggers immediate retry.
    let harness2 = FakeSocketHarness()
    let client2 = try harness2.makeClient()
    defer { client2.disconnect() }

    client2.connect()
    let first = try #require(harness2.latestTask)
    first.deliverText(#"{"event":"sockudo:error","data":{"code":"4200","message":"Try again"}}"#)
    try await waitUntil { harness2.tasks.count == 2 }
    #expect(first.cancelCount == 1)

    // 3. 4000 error frame while .connecting switches to TLS and retries.
    let harness3 = FakeSocketHarness()
    let options3 = SockudoClient.Options(
      cluster: "local",
      protocolVersion: 2,
      forceTLS: false,
      wsHost: "127.0.0.1",
      wsPort: 6001,
      wssPort: 6001
    )
    let client3 = try SockudoClient("app-key", options: options3, urlSession: nil) { [weak harness3] _, didClose in
      let task = FakeWebSocketTask(onClose: didClose)
      harness3?.tasks.append(task)
      return task
    }
    defer { client3.disconnect() }

    client3.connect()
    #expect(client3.shouldUseTLS == false)
    let wsSocket = try #require(harness3.latestTask)
    wsSocket.deliverText(protocolErrorFrame(code: 4000, message: "SSL only"))
    try await waitUntil { harness3.tasks.count == 2 }
    #expect(client3.shouldUseTLS == true)
  }

  @Test func initialCapabilityTokenFailureAllowsRetryFromErrorListener() async throws {
    let harness = FakeSocketHarness()
    let callCount = AtomicCounter()
    let options = SockudoClient.Options(
      cluster: "local",
      protocolVersion: 2,
      forceTLS: false,
      enabledTransports: [.ws],
      wsHost: "127.0.0.1",
      wsPort: 6001,
      capabilityToken: .init(provider: { completion in
        let attempt = callCount.next()
        if attempt == 1 {
          completion(.failure(URLError(.timedOut)))
        } else {
          completion(.success("token-\(attempt)"))
        }
      })
    )
    let client = try SockudoClient("app-key", options: options, urlSession: nil) { [weak harness] _, didClose in
      let task = FakeWebSocketTask(onClose: didClose)
      harness?.tasks.append(task)
      return task
    }
    defer { client.disconnect() }

    var stateDuringError: ConnectionState?
    var retried = false
    client.bind("error") { _, _ in
      guard !retried else { return }
      retried = true
      stateDuringError = client.connectionState
      client.connect()
    }

    client.connect()
    try await waitUntil(timeout: 2) { harness.tasks.count == 1 }
    #expect(stateDuringError == .failed)
    #expect(client.connectionState == .connecting)
    #expect(client.config.capabilityToken == "token-2")
  }
}

// swiftlint:enable function_body_length
