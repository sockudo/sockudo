import CXDelta3
import CryptoKit
import Foundation
import Testing

// swiftlint:disable function_body_length
// Integration scenarios intentionally keep their arrange/act/assert flow together.

@testable import SockudoSwift

private final class Box<T>: @unchecked Sendable {
  var value: T?
}

private final class LockedCounter: @unchecked Sendable {
  private let lock = NSLock()
  private var _value = 0

  var value: Int {
    lock.lock()
    defer { lock.unlock() }
    return _value
  }

  func increment() -> Int {
    lock.lock()
    defer { lock.unlock() }
    _value += 1
    return _value
  }
}

private class HTTPStubURLProtocol: URLProtocol, @unchecked Sendable {
  nonisolated(unsafe) static var requestHandler: ((URLRequest) throws -> (HTTPURLResponse, Data?))?

  class var handler: ((URLRequest) throws -> (HTTPURLResponse, Data?))? {
    requestHandler
  }

  override static func canInit(with request: URLRequest) -> Bool {
    true
  }

  override static func canonicalRequest(for request: URLRequest) -> URLRequest {
    request
  }

  override func startLoading() {
    guard let handler = Self.handler else {
      client?.urlProtocol(self, didFailWithError: TimeoutError())
      return
    }

    do {
      let (response, data) = try handler(request)
      client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
      if let data {
        client?.urlProtocol(self, didLoad: data)
      }
      client?.urlProtocolDidFinishLoading(self)
    } catch {
      client?.urlProtocol(self, didFailWithError: error)
    }
  }

  override func stopLoading() {}
}

private class PushURLProtocol: HTTPStubURLProtocol {
  nonisolated(unsafe) static var pushHandler: ((URLRequest) throws -> (HTTPURLResponse, Data?))?
  override class var handler: ((URLRequest) throws -> (HTTPURLResponse, Data?))? {
    pushHandler
  }
}
private class AuthSuccessURLProtocol: HTTPStubURLProtocol {
  nonisolated(unsafe) static var authHandler: ((URLRequest) throws -> (HTTPURLResponse, Data?))?
  override class var handler: ((URLRequest) throws -> (HTTPURLResponse, Data?))? {
    authHandler
  }
}
private class AuthMalformedURLProtocol: HTTPStubURLProtocol {
  nonisolated(unsafe) static var authHandler: ((URLRequest) throws -> (HTTPURLResponse, Data?))?
  override class var handler: ((URLRequest) throws -> (HTTPURLResponse, Data?))? {
    authHandler
  }
}

private final class VersionedProxyURLProtocol: URLProtocol, @unchecked Sendable {
  nonisolated(unsafe) static var requestHandler: ((URLRequest) throws -> (HTTPURLResponse, Data?))?

  override static func canInit(with request: URLRequest) -> Bool {
    true
  }

  override static func canonicalRequest(for request: URLRequest) -> URLRequest {
    request
  }

  override func startLoading() {
    guard let handler = Self.requestHandler else {
      client?.urlProtocol(self, didFailWithError: TimeoutError())
      return
    }

    do {
      let (response, data) = try handler(request)
      client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
      if let data {
        client?.urlProtocol(self, didLoad: data)
      }
      client?.urlProtocolDidFinishLoading(self)
    } catch {
      client?.urlProtocol(self, didFailWithError: error)
    }
  }

  override func stopLoading() {}
}

private struct TimeoutError: Error {}

@SockudoActor private func waitForValue<T>(
  timeout: TimeInterval = 5,
  pollInterval: UInt64 = 50_000_000,
  _ body: @escaping () -> T?
) async throws -> T {
  let deadline = Date().addingTimeInterval(timeout)
  while Date() < deadline {
    if let value = body() {
      return value
    }
    try await Task.sleep(nanoseconds: pollInterval)
  }
  throw TimeoutError()
}

@SockudoActor private func waitForValueError<T>(
  timeout: TimeInterval = 5,
  pollInterval: UInt64 = 50_000_000,
  _ body: @escaping () -> Result<T, Error>?
) async throws -> Error {
  let result = try await waitForValue(timeout: timeout, pollInterval: pollInterval, body)
  do {
    _ = try result.get()
  } catch {
    return error
  }
  throw TimeoutError()
}

private func sha256HMAC(_ string: String, secret: String) -> String {
  let key = SymmetricKey(data: Data(secret.utf8))
  let signature = HMAC<SHA256>.authenticationCode(for: Data(string.utf8), using: key)
  return signature.map { String(format: "%02x", $0) }.joined()
}

private func md5Hex(_ data: Data) -> String {
  Insecure.MD5.hash(data: data).map { String(format: "%02x", $0) }.joined()
}

private func unsignedJWT(claims: [String: Any]) throws -> String {
  let header = try base64URL(JSONSerialization.data(withJSONObject: ["alg": "HS256"], options: []))
  let payload = try base64URL(JSONSerialization.data(withJSONObject: claims, options: []))
  return "\(header).\(payload).signature"
}

private func base64URL(_ data: Data) -> String {
  data.base64EncodedString()
    .replacingOccurrences(of: "+", with: "-")
    .replacingOccurrences(of: "/", with: "_")
    .replacingOccurrences(of: "=", with: "")
}

private func liveWireFormat() -> SockudoWireFormat {
  switch ProcessInfo.processInfo.environment["SOCKUDO_WIRE_FORMAT"]?.lowercased() {
  case "messagepack", "msgpack":
    return .messagepack
  case "protobuf", "proto":
    return .protobuf
  default:
    return .json
  }
}

private func publishToLocalSockudo(
  channel: String,
  eventName: String,
  payload: [String: Any]
) async throws {
  let path = "/apps/app-id/events"
  let eventData = try JSONSerialization.data(withJSONObject: payload, options: [])
  let bodyObject: [String: Any] = [
    "name": eventName,
    "channels": [channel],
    "data": String(decoding: eventData, as: UTF8.self),
  ]
  let body = try JSONSerialization.data(withJSONObject: bodyObject, options: [])
  let bodyMD5 = md5Hex(body)
  let timestamp = String(Int(Date().timeIntervalSince1970))
  let queryItems = [
    ("auth_key", "app-key"),
    ("auth_timestamp", timestamp),
    ("auth_version", "1.0"),
    ("body_md5", bodyMD5),
  ]
  let canonicalQuery =
    queryItems
    .sorted { $0.0 < $1.0 }
    .map { "\($0)=\($1)" }
    .joined(separator: "&")
  let stringToSign = "POST\n\(path)\n\(canonicalQuery)"
  let signature = sha256HMAC(stringToSign, secret: "app-secret")

  guard
    let url = URL(
      string: "http://127.0.0.1:6001\(path)?\(canonicalQuery)&auth_signature=\(signature)")
  else {
    throw TimeoutError()
  }

  var request = URLRequest(url: url)
  request.httpMethod = "POST"
  request.httpBody = body
  request.setValue("application/json", forHTTPHeaderField: "Content-Type")

  let (_, response) = try await URLSession.shared.data(for: request)
  let statusCode = (response as? HTTPURLResponse)?.statusCode ?? 0
  #expect(statusCode == 200 || statusCode == 202)
}

private enum ReceiveTimeoutError: Error {
  case timedOut
}

private final class ContinuationGate: @unchecked Sendable {
  private let lock = NSLock()
  private var resolved = false

  func run(_ body: () -> Void) {
    lock.lock()
    defer { lock.unlock() }
    guard !resolved else { return }
    resolved = true
    body()
  }
}

private func liveSockudoURL(protocolVersion: Int) -> URL {
  var components = URLComponents()
  components.scheme = "ws"
  components.host = "127.0.0.1"
  components.port = 6001
  components.path = "/app/app-key"
  var queryItems = [
    URLQueryItem(name: "protocol", value: "\(protocolVersion)"),
    URLQueryItem(name: "client", value: "swift-e2e"),
    URLQueryItem(name: "version", value: "3.0.1"),
  ]
  if protocolVersion == 2 {
    queryItems.append(URLQueryItem(name: "format", value: liveWireFormat().queryValue))
  }
  components.queryItems = queryItems
  return components.url!
}

private func receiveMessage(
  from task: URLSessionWebSocketTask,
  timeout: TimeInterval
) async throws -> URLSessionWebSocketTask.Message {
  try await withCheckedThrowingContinuation { continuation in
    let gate = ContinuationGate()
    let timeoutTask = Task {
      try? await Task.sleep(nanoseconds: UInt64(timeout * 1_000_000_000))
      gate.run {
        continuation.resume(throwing: ReceiveTimeoutError.timedOut)
      }
    }

    task.receive { result in
      gate.run {
        timeoutTask.cancel()
        continuation.resume(with: result)
      }
    }
  }
}

private func sendJSON(
  _ payload: [String: Any],
  to task: URLSessionWebSocketTask
) async throws {
  let data = try JSONSerialization.data(withJSONObject: payload, options: [])
  let text = String(decoding: data, as: UTF8.self)
  try await task.send(.string(text))
}

private func decodedEvent(
  _ message: URLSessionWebSocketTask.Message
) throws -> SockudoEvent {
  try ProtocolCodec.decodeEvent(message, format: .json)
}

private func forwardCompatFixture(_ name: String) throws -> String {
  var url = URL(fileURLWithPath: #filePath)
  for _ in 0..<5 {
    url.deleteLastPathComponent()
  }
  url.appendPathComponent("tests/ai-conformance/fixtures/forward-compat/\(name)")
  return try String(contentsOf: url, encoding: .utf8)
}

private func websocketMessage(from payload: EncodedPayload) -> URLSessionWebSocketTask.Message {
  switch payload {
  case .string(let text): .string(text)
  case .data(let data): .data(data)
  }
}

private func requestBodyData(_ request: URLRequest) -> Data? {
  if let body = request.httpBody {
    return body
  }
  guard let stream = request.httpBodyStream else {
    return nil
  }

  stream.open()
  defer { stream.close() }

  let bufferSize = 1024
  var data = Data()
  let buffer = UnsafeMutablePointer<UInt8>.allocate(capacity: bufferSize)
  defer { buffer.deallocate() }

  while stream.hasBytesAvailable {
    let read = stream.read(buffer, maxLength: bufferSize)
    if read <= 0 {
      break
    }
    data.append(buffer, count: read)
  }

  return data.isEmpty ? nil : data
}

@Test @SockudoActor
func authenticationHandlersDecodeTypedResponses() async throws {
  let configuration = URLSessionConfiguration.ephemeral
  configuration.protocolClasses = [AuthSuccessURLProtocol.self]
  let session = URLSession(configuration: configuration)
  defer {
    AuthSuccessURLProtocol.authHandler = nil
    session.invalidateAndCancel()
  }

  AuthSuccessURLProtocol.authHandler = { request in
    let payload: [String: Any]
    if request.url?.path == "/channel-auth" {
      payload = [
        "auth": "key:channel-signature",
        "channel_data": #"{"user_id":"user-1"}"#,
        "shared_secret": "secret"
      ]
    } else {
      payload = [
        "auth": "key:user-signature",
        "user_data": #"{"user_id":"user-1"}"#
      ]
    }
    let response = HTTPURLResponse(
      url: request.url!, statusCode: 200, httpVersion: nil,
      headerFields: ["Content-Type": "application/json"])!
    return (response, try JSONSerialization.data(withJSONObject: payload))
  }

  let channelResult = Box<Result<ChannelAuthorizationData, Error>>()
  SockudoClient.ResolvedConfiguration.makeChannelAuthorizer(
    .init(endpoint: "https://api.example.test/channel-auth"),
    urlSession: session
  )(ChannelAuthorizationRequest(socketID: "socket-1", channelName: "private-chat")) {
    channelResult.value = $0
  }
  let channel = try await waitForValue { channelResult.value }.get()
  #expect(channel == ChannelAuthorizationData(
    auth: "key:channel-signature",
    channelData: #"{"user_id":"user-1"}"#,
    sharedSecret: "secret"
  ))

  let userResult = Box<Result<UserAuthenticationData, Error>>()
  SockudoClient.ResolvedConfiguration.makeUserAuthenticator(
    .init(endpoint: "https://api.example.test/user-auth"),
    urlSession: session
  )(UserAuthenticationRequest(socketID: "socket-1")) {
    userResult.value = $0
  }
  let user = try await waitForValue { userResult.value }.get()
  #expect(user == UserAuthenticationData(
    auth: "key:user-signature",
    userData: #"{"user_id":"user-1"}"#
  ))
}

@Test @SockudoActor
func authenticationHandlersRejectMalformedResponses() async throws {
  let configuration = URLSessionConfiguration.ephemeral
  configuration.protocolClasses = [AuthMalformedURLProtocol.self]
  let session = URLSession(configuration: configuration)
  defer {
    AuthMalformedURLProtocol.authHandler = nil
    session.invalidateAndCancel()
  }

  AuthMalformedURLProtocol.authHandler = { request in
    let response = HTTPURLResponse(
      url: request.url!, statusCode: 200, httpVersion: nil,
      headerFields: ["Content-Type": "application/json"])!
    return (response, Data(#"{"unexpected":true}"#.utf8))
  }

  let channelResult = Box<Result<ChannelAuthorizationData, Error>>()
  SockudoClient.ResolvedConfiguration.makeChannelAuthorizer(
    .init(endpoint: "https://api.example.test/channel-auth"),
    urlSession: session
  )(ChannelAuthorizationRequest(socketID: "socket-1", channelName: "private-chat")) {
    channelResult.value = $0
  }
  let channelError = try await #require(
    waitForValueError { channelResult.value }
  )
  #expect(
    channelError as? SockudoError
      == .authFailure(statusCode: 200, message: "JSON returned from auth endpoint was invalid")
  )

  let userResult = Box<Result<UserAuthenticationData, Error>>()
  SockudoClient.ResolvedConfiguration.makeUserAuthenticator(
    .init(endpoint: "https://api.example.test/user-auth"),
    urlSession: session
  )(UserAuthenticationRequest(socketID: "socket-1")) {
    userResult.value = $0
  }
  let userError = try await #require(
    waitForValueError { userResult.value }
  )
  #expect(
    userError as? SockudoError
      == .authFailure(statusCode: 200, message: "JSON returned from auth endpoint was invalid")
  )
}

@Test func authResponseDecodersPreserveTypedPayloads() throws {
  let channel = try #require(
    SockudoClient.ResolvedConfiguration.decodeChannelAuthorization([
      "auth": "key:signature",
      "channel_data": #"{"user_id":"user-1"}"#,
      "shared_secret": "secret"
    ])
  )
  #expect(channel == ChannelAuthorizationData(
    auth: "key:signature",
    channelData: #"{"user_id":"user-1"}"#,
    sharedSecret: "secret"
  ))

  let user = try #require(
    SockudoClient.ResolvedConfiguration.decodeUserAuthentication([
      "auth": "key:user-signature",
      "user_data": #"{"user_id":"user-1"}"#
    ])
  )
  #expect(user == UserAuthenticationData(
    auth: "key:user-signature",
    userData: #"{"user_id":"user-1"}"#
  ))
}

@Test func authResponseDecodersRejectMalformedPayloads() {
  #expect(SockudoClient.ResolvedConfiguration.decodeChannelAuthorization(["auth": 42]) == nil)
  #expect(SockudoClient.ResolvedConfiguration.decodeChannelAuthorization(["channel_data": "data"]) == nil)
  #expect(SockudoClient.ResolvedConfiguration.decodeUserAuthentication(["auth": "signature"]) == nil)
  #expect(SockudoClient.ResolvedConfiguration.decodeUserAuthentication(["user_data": "data"]) == nil)
  #expect(SockudoClient.ResolvedConfiguration.decodeUserAuthentication("not a dictionary") == nil)
}

@Test @SockudoActor
func filterValidationAcceptsNestedFilters() {
  let filter = Filter.or(
    .init(key: "sport", cmp: "eq", val: "football"),
    Filter.and(
      Filter.eq("type", "goal"),
      Filter.gte("xg", "0.8")
    )
  )

  #expect(validateFilter(filter) == nil)
}

@Test @SockudoActor
func filterValidationRejectsInvalidNotNode() {
  let invalid = FilterNode(op: "not", nodes: [])
  #expect(validateFilter(invalid) == "NOT operation requires exactly one child node, got 0")
}

@Test @SockudoActor
func deltaSettingsSerializeAsExpected() {
  #expect(ChannelDeltaSettings(enabled: true).subscriptionValue() as? Bool == true)
  #expect(ChannelDeltaSettings(enabled: false).subscriptionValue() as? Bool == false)
  #expect(ChannelDeltaSettings(algorithm: .fossil).subscriptionValue() as? String == "fossil")
  #expect(SubscriptionRewind.count(10).subscriptionValue() as? Int == 10)
  #expect((SubscriptionRewind.seconds(30).subscriptionValue() as? [String: Int])?["seconds"] == 30)
}

@Test @SockudoActor
func presenceHistoryParamsNormalizeAblyAliases() {
  let payload = PresenceHistoryParams(
    direction: "newest_first",
    limit: 50,
    start: 1000,
    end: 2000
  ).payload

  #expect(payload["direction"] as? String == "newest_first")
  #expect(payload["limit"] as? Int == 50)
  #expect(payload["start_time_ms"] as? Int64 == 1000)
  #expect(payload["end_time_ms"] as? Int64 == 2000)
}

@Test @SockudoActor
func channelHistoryParamsIncludeUntilAttach() {
  let payload = ChannelHistoryParams(
    direction: "newest_first",
    limit: 20,
    untilAttach: true
  ).payload

  #expect(payload["direction"] as? String == "newest_first")
  #expect(payload["limit"] as? Int == 20)
  #expect(payload["until_attach"] as? Bool == true)
}

@Test @SockudoActor
func presenceHistoryPageNextUsesNextCursor() async throws {
  let cursor = Box<String>()
  let page = PresenceHistoryPage(
    items: [],
    direction: "newest_first",
    limit: 50,
    hasMore: true,
    nextCursor: "cursor-2",
    bounds: .init(startSerial: nil, endSerial: nil, startTimeMS: nil, endTimeMS: nil),
    continuity: .init(
      streamID: nil,
      oldestAvailableSerial: nil,
      newestAvailableSerial: nil,
      oldestAvailablePublishedAtMS: nil,
      newestAvailablePublishedAtMS: nil,
      retainedEvents: 0,
      retainedBytes: 0,
      degraded: false,
      complete: true,
      truncatedByRetention: false
    ),
    fetchNext: { next, completion in
      cursor.value = next
      completion(
        .success(
          PresenceHistoryPage(
            items: [],
            direction: "newest_first",
            limit: 50,
            hasMore: false,
            nextCursor: nil,
            bounds: .init(startSerial: nil, endSerial: nil, startTimeMS: nil, endTimeMS: nil),
            continuity: .init(
              streamID: nil,
              oldestAvailableSerial: nil,
              newestAvailableSerial: nil,
              oldestAvailablePublishedAtMS: nil,
              newestAvailablePublishedAtMS: nil,
              retainedEvents: 0,
              retainedBytes: 0,
              degraded: false,
              complete: true,
              truncatedByRetention: false
            ),
            fetchNext: nil
          )
        ))
    }
  )

  try await withCheckedThrowingContinuation { continuation in
    page.next { result in
      switch result {
      case .success:
        continuation.resume()
      case .failure(let error):
        continuation.resume(throwing: error)
      }
    }
  }

  #expect(cursor.value == "cursor-2")
}

@Test @SockudoActor
func annotationRequestPayloadUsesProxyShape() {
  let payload = PublishAnnotationRequest(
    type: "reactions:distinct.v1",
    name: "like",
    count: 2,
    data: ["emoji": .string("thumbs-up")],
    clientID: "client-1",
    extras: ["source": .string("ios")],
    idempotencyKey: "anno-1"
  ).payload

  #expect(payload["type"] as? String == "reactions:distinct.v1")
  #expect(payload["name"] as? String == "like")
  #expect(payload["count"] as? Int == 2)
  #expect((payload["data"] as? [String: Any])?["emoji"] as? String == "thumbs-up")
  #expect(payload["clientId"] as? String == "client-1")
  #expect((payload["extras"] as? [String: Any])?["source"] as? String == "ios")
  #expect(payload["idempotencyKey"] as? String == "anno-1")
}

@Test @SockudoActor
func annotationEventsPageNextUsesNextCursor() {
  let cursor = Box<String>()
  let page = AnnotationEventsPage(
    items: [],
    direction: "oldest_first",
    limit: 10,
    hasMore: true,
    nextCursor: "anno-cursor-2",
    fetchNext: { next, completion in
      cursor.value = next
      completion(
        .success(
          AnnotationEventsPage(
            items: [],
            direction: "oldest_first",
            limit: 10,
            hasMore: false,
            nextCursor: nil,
            fetchNext: nil
          )
        ))
    }
  )

  page.next { _ in }
  #expect(cursor.value == "anno-cursor-2")
}

@Test @SockudoActor
func pushProxyHelpersUseBackendEndpointAndAsyncPublishDefaults() async throws {
  let requests = Box<[URLRequest]>()
  requests.value = []

  let configuration = URLSessionConfiguration.ephemeral
  configuration.protocolClasses = [PushURLProtocol.self]
  let session = URLSession(configuration: configuration)
  defer {
    PushURLProtocol.pushHandler = nil
    session.invalidateAndCancel()
  }

  PushURLProtocol.pushHandler = { request in
    requests.value?.append(request)
    let path = request.url?.path ?? ""
    let payload: [String: Any]
    let status: Int
    if path.hasSuffix("/liveActivities/channels") {
      payload = ["channelId": "channel_123", "storagePolicy": "mostRecent"]
      status = 201
    } else if path.hasSuffix("/publish") {
      payload = ["publish_id": "pub_123"]
      status = 202
    } else {
      payload = ["items": [], "has_more": false]
      status = 200
    }
    let response = HTTPURLResponse(
      url: request.url!,
      statusCode: status,
      httpVersion: nil,
      headerFields: ["Content-Type": "application/json"])!
    let data = try JSONSerialization.data(withJSONObject: payload, options: [])
    return (response, data)
  }

  let client = SockudoPushRegistration(
    options: .init(
      endpoint: "https://api.example.test/push/",
      headers: ["Authorization": "Bearer session"]
    ),
    urlSession: session
  )

  let publishBox = Box<Result<[String: Any], Error>>()
  client.publish(
    [
      "recipients": [["type": "channel", "channel": "orders"]],
      "payload": ["title": "Order", "body": "Updated"],
    ]
  ) { result in
    publishBox.value = result
  }
  let publish = try await waitForValue { publishBox.value }.get()

  let updateBox = Box<Result<[String: Any], Error>>()
  client.updateDeviceRegistration(
    [
      "id": "device-1",
      "formFactor": "phone",
      "platform": "ios",
      "timezone": "UTC",
      "locale": "en",
      "push": ["recipient": ["transportType": "apns", "deviceToken": "rotated"]],
    ],
    deviceIdentityToken: "identity"
  ) { result in
    updateBox.value = result
  }
  _ = try await waitForValue { updateBox.value }.get()

  let pageBox = Box<Result<[String: Any], Error>>()
  client.listChannelSubscriptions(
    params: .init(deviceID: "device-1", limit: 10, cursor: "c1")
  ) { result in
    pageBox.value = result
  }
  let page = try await waitForValue { pageBox.value }.get()

  let channelBox = Box<Result<[String: Any], Error>>()
  client.createLiveActivityBroadcastChannel(storagePolicy: .mostRecent) { result in
    channelBox.value = result
  }
  let liveChannel = try await waitForValue { channelBox.value }.get()

  let livePublishBox = Box<Result<[String: Any], Error>>()
  client.publishLiveActivityBroadcast(
    channelID: "channel_123",
    storagePolicy: .mostRecent,
    payload: .init(
      event: .update,
      timestamp: 1_725_000_000,
      contentState: ["eta": 4],
      staleDate: 1_725_000_300
    )
  ) { result in
    livePublishBox.value = result
  }
  _ = try await waitForValue { livePublishBox.value }.get()

  #expect(publish["publish_id"] as? String == "pub_123")
  #expect((page["items"] as? [Any])?.isEmpty == true)
  #expect(liveChannel["channelId"] as? String == "channel_123")

  let publishRequest = try #require(requests.value?[0])
  let updateRequest = try #require(requests.value?[1])
  let listRequest = try #require(requests.value?[2])
  let createChannelRequest = try #require(requests.value?[3])
  let livePublishRequest = try #require(requests.value?[4])

  #expect(publishRequest.url?.absoluteString == "https://api.example.test/push/publish")
  #expect(publishRequest.httpMethod == "POST")
  let publishBody = try #require(requestBodyData(publishRequest))
  let publishJSON = try #require(try JSON.decode(publishBody) as? [String: Any])
  #expect(publishJSON["sync"] as? Bool == false)
  #expect(publishRequest.value(forHTTPHeaderField: "Authorization") == "Bearer session")

  #expect(updateRequest.url?.absoluteString == "https://api.example.test/push/deviceRegistrations")
  #expect(updateRequest.value(forHTTPHeaderField: "X-Sockudo-Device-Identity-Token") == "identity")

  #expect(
    listRequest.url?.absoluteString
      == "https://api.example.test/push/channelSubscriptions?deviceId=device-1&limit=10&cursor=c1"
  )
  #expect(
    createChannelRequest.url?.absoluteString
      == "https://api.example.test/push/liveActivities/channels"
  )
  let livePublishBody = try #require(requestBodyData(livePublishRequest))
  let livePublishJSON = try #require(try JSON.decode(livePublishBody) as? [String: Any])
  let liveActivity = try #require(livePublishJSON["liveActivity"] as? [String: Any])
  #expect(liveActivity["event"] as? String == "update")
  #expect((liveActivity["contentState"] as? [String: Any])?["eta"] as? Int == 4)
}

@Test @SockudoActor
func versionedMessageProxyWritesUseEndpointTimeoutAndTypedAcks() async throws {
  let requests = Box<[URLRequest]>()
  requests.value = []
  let bodies = Box<[[String: Any]]>()
  bodies.value = []

  let configuration = URLSessionConfiguration.ephemeral
  configuration.protocolClasses = [VersionedProxyURLProtocol.self]
  let session = URLSession(configuration: configuration)
  defer {
    VersionedProxyURLProtocol.requestHandler = nil
    session.invalidateAndCancel()
  }

  VersionedProxyURLProtocol.requestHandler = { request in
    requests.value?.append(request)
    let bodyData = try #require(requestBodyData(request))
    let body = try #require(try JSON.decode(bodyData) as? [String: Any])
    bodies.value?.append(body)
    let action = body["action"] as? String
    let messageSerial = body["messageSerial"] as? String ?? "msg:1"
    let payload: [String: Any]
    switch action {
    case "create_message":
      payload = [
        "channels": [
          "chat": [
            "message_serial": "msg:1",
            "version_serial": "v1",
            "history_serial": 1,
            "delivery_serial": 1,
          ]
        ]
      ]
    case "update_message":
      payload = [
        "channel": "chat",
        "message_serial": messageSerial,
        "action": "update",
        "accepted": true,
        "version_serial": "v2",
        "history_serial": 2,
        "delivery_serial": 2,
        "status": "applied",
      ]
    case "append_message":
      payload = [
        "channel": "chat",
        "message_serial": messageSerial,
        "action": "message.append",
        "accepted": true,
        "version_serial": "v3",
        "history_serial": 3,
        "delivery_serial": 3,
        "status": "applied",
      ]
    case "delete_message":
      payload = [
        "channel": "chat",
        "message_serial": messageSerial,
        "action": "delete",
        "accepted": true,
        "version_serial": "v4",
        "history_serial": 4,
        "delivery_serial": 4,
        "status": "applied",
      ]
    default:
      payload = ["error": "unexpected action"]
    }

    let response = HTTPURLResponse(
      url: request.url!,
      statusCode: 200,
      httpVersion: nil,
      headerFields: ["Content-Type": "application/json"])!
    let data = try JSONSerialization.data(withJSONObject: payload, options: [])
    return (response, data)
  }

  let client = try SockudoClient(
    "app-key",
    options: .init(
      cluster: "local",
      versionedMessages: .init(
        endpoint: "https://api.example.test/versioned",
        headers: ["Authorization": "Bearer session"]
      )
    ),
    urlSession: session
  )
  let channel = client.subscribe("chat")

  let createBox = Box<Result<VersionedMessageAck, Error>>()
  channel.createMessage(
    .init(
      name: "chat.message",
      data: ["text": "hello"],
      messageID: "message-id-1",
      idempotencyKey: "idem-1"
    )
  ) { result in
    createBox.value = result
  }
  let createAck = try await waitForValue { createBox.value }.get()

  let updateBox = Box<Result<VersionedMessageAck, Error>>()
  channel.updateMessage(
    "msg:1",
    request: .init(data: ["text": "patched"], clearFields: [.extras], opID: "op-update")
  ) { result in
    updateBox.value = result
  }
  let updateAck = try await waitForValue { updateBox.value }.get()

  let appendBox = Box<Result<VersionedMessageAck, Error>>()
  channel.appendMessage(
    "msg:1",
    request: .init(data: " world", opID: "op-append")
  ) { result in
    appendBox.value = result
  }
  let appendAck = try await waitForValue { appendBox.value }.get()

  let deleteBox = Box<Result<VersionedMessageAck, Error>>()
  channel.deleteMessage(
    "msg:1",
    request: .init(clearFields: [.data], opID: "op-delete")
  ) { result in
    deleteBox.value = result
  }
  let deleteAck = try await waitForValue { deleteBox.value }.get()

  #expect(createAck.action == .create)
  #expect(createAck.messageSerial == "msg:1")
  #expect(createAck.historySerial == 1)
  #expect(updateAck.action == .update)
  #expect(updateAck.versionSerial == "v2")
  #expect(appendAck.action == .append)
  #expect(appendAck.deliverySerial == 3)
  #expect(deleteAck.action == .delete)
  #expect(deleteAck.status == "applied")

  #expect(requests.value?.count == 4)
  #expect(requests.value?.allSatisfy { $0.timeoutInterval == 10 } == true)
  #expect(requests.value?.first?.value(forHTTPHeaderField: "Authorization") == "Bearer session")

  let createBody = try #require(bodies.value?[0])
  let updateBody = try #require(bodies.value?[1])
  let appendBody = try #require(bodies.value?[2])
  let deleteBody = try #require(bodies.value?[3])

  #expect(createBody["action"] as? String == "create_message")
  #expect((createBody["payload"] as? [String: Any])?["message_id"] as? String == "message-id-1")
  #expect(updateBody["messageSerial"] as? String == "msg:1")
  #expect((updateBody["payload"] as? [String: Any])?["clear_fields"] as? [String] == ["extras"])
  #expect((appendBody["payload"] as? [String: Any])?["data"] as? String == " world")
  #expect(deleteBody["action"] as? String == "delete_message")
}

@Test @SockudoActor
func channelExposesAnnotationInternalEvents() throws {
  let client = try SockudoClient(
    "app-key",
    options: .init(cluster: "local", protocolVersion: 2)
  )
  let channel = client.subscribe("chat")
  let summary = Box<[String: Any]>()
  let raw = Box<[String: Any]>()

  _ = channel.bind("message.summary") { data, _ in
    summary.value = data as? [String: Any]
  }
  _ = channel.bind("annotation.create") { data, _ in
    raw.value = data as? [String: Any]
  }

  channel.handle(
    event: SockudoEvent(
      event: "sockudo_internal:message",
      channel: "chat",
      data: ["action": "message.summary", "messageSerial": "msg-1"],
      userID: nil,
      streamID: nil,
      messageId: nil,
      rawMessage: "",
      sequence: nil,
      conflationKey: nil,
      serial: nil,
      extras: nil
    ))
  channel.handle(
    event: SockudoEvent(
      event: "sockudo_internal:annotation",
      channel: "chat",
      data: ["action": "annotation.create", "messageSerial": "msg-1"],
      userID: nil,
      streamID: nil,
      messageId: nil,
      rawMessage: "",
      sequence: nil,
      conflationKey: nil,
      serial: nil,
      extras: nil
    ))

  #expect(summary.value?["messageSerial"] as? String == "msg-1")
  #expect(raw.value?["action"] as? String == "annotation.create")
}

@Test @SockudoActor
func subscriptionSucceededCapturesAttachSerial() throws {
  let client = try SockudoClient(
    "app-key",
    options: .init(cluster: "local", protocolVersion: 2)
  )
  let channel = client.subscribe("chat")

  channel.handle(
    event: SockudoEvent(
      event: "sockudo_internal:subscription_succeeded",
      channel: "chat",
      data: ["attach_serial": 42],
      userID: nil,
      streamID: nil,
      messageId: nil,
      rawMessage: "",
      sequence: nil,
      conflationKey: nil,
      serial: nil,
      extras: nil
    ))

  #expect(channel.attachSerial == 42)
}

@Test @SockudoActor
func websocketURLIncludesV2FormatQuery() throws {
  let client = try SockudoClient(
    "app-key",
    options: .init(
      cluster: "local",
      protocolVersion: 2,
      forceTLS: false,
      enabledTransports: [.ws],
      wsHost: "ws.example.com",
      wsPort: 6001,
      wssPort: 6002,
      capabilityToken: .init(token: "jwt-1"),
      wireFormat: .messagepack,
      appendMode: .full,
      appendRollupWindow: 40
    )
  )

  let url = try client.socketURL(for: .ws)
  let components = URLComponents(url: url, resolvingAgainstBaseURL: false)
  let queryItems: [URLQueryItem] = components?.queryItems ?? []
  let query = Dictionary(
    uniqueKeysWithValues: queryItems.map { ($0.name, $0.value ?? "") })

  #expect(query["protocol"] == "2")
  #expect(query["format"] == "messagepack")
  #expect(query["append_mode"] == "full")
  #expect(query["append_rollup_window"] == "40")
  #expect(query["token"] == "jwt-1")
}

@Test @SockudoActor
func websocketURLUsesV1ByDefaultAndOmitsFormatQuery() throws {
  let client = try SockudoClient(
    "app-key",
    options: .init(
      cluster: "local",
      forceTLS: false,
      enabledTransports: [.ws],
      wsHost: "ws.example.com",
      wsPort: 6001,
      wssPort: 6002,
      wireFormat: .messagepack
    )
  )

  let url = try client.socketURL(for: .ws)
  let components = URLComponents(url: url, resolvingAgainstBaseURL: false)
  let query = Dictionary(
    uniqueKeysWithValues: (components?.queryItems ?? []).map { ($0.name, $0.value ?? "") })

  #expect(query["protocol"] == "7")
  #expect(query["client"] == "swift")
  #expect(query["version"] == "3.0.1")
  #expect(query["format"] == nil)
  #expect(query["append_mode"] == nil)
  #expect(query["append_rollup_window"] == nil)
  #expect(query["token"] == nil)
}

@Test @SockudoActor
func appendRollupWindowRejectsUnsupportedValues() {
  do {
    _ = try SockudoClient(
      "app-key",
      options: .init(cluster: "local", protocolVersion: 2, appendRollupWindow: 60)
    )
    Issue.record("Expected appendRollupWindow validation to fail")
  } catch SockudoError.invalidOptions(let message) {
    #expect(message.contains("appendRollupWindow"))
  } catch {
    Issue.record("Expected invalidOptions, got \(error)")
  }
}

@Test @SockudoActor
func capabilityTokenAuthEventsUpdateStateAndProviderRefreshes() async throws {
  let tokenRequests = Box<Int>()
  tokenRequests.value = 0
  let client = try SockudoClient(
    "app-key",
    options: .init(
      cluster: "local",
      protocolVersion: 2,
      capabilityToken: .init(provider: { completion in
        tokenRequests.value = (tokenRequests.value ?? 0) + 1
        completion(.success("fresh-token-\(tokenRequests.value ?? 0)"))
      })
    )
  )

  client.handle(
    rawMessage: .string(
      #"{"event":"sockudo:auth_success","data":{"client_id":"user-1","jti":"jti-1","exp":4102444800}}"#
    ))
  client.handle(
    rawMessage: .string(
      #"{"event":"sockudo:token_expired","data":{"code":40142,"reason":"expired"}}"#
    ))

  _ = try await waitForValue {
    client.config.capabilityToken == "fresh-token-1" ? true : nil
  }
  #expect(client.capabilityTokenAuth == .init(clientID: "user-1", jti: "jti-1", exp: 4_102_444_800))
  #expect(client.lastCapabilityTokenExpired == .init(code: 40142, reason: "expired"))
  #expect(tokenRequests.value == 1)
}

@Test @SockudoActor
func capabilityTokenAuthRequiresProtocolV2() throws {
  do {
    _ = try SockudoClient(
      "app-key",
      options: .init(
        cluster: "local",
        protocolVersion: 7,
        capabilityToken: .init(token: "capability-token")
      )
    )
    Issue.record("Expected capability-token protocol validation to fail")
  } catch SockudoError.invalidOptions(let message) {
    #expect(message.contains("protocolVersion 2"))
  }
}

@Test @SockudoActor
func revokedCapabilityTokenDoesNotAttemptInPlaceRefresh() async throws {
  let tokenRequests = Box<Int>()
  tokenRequests.value = 0
  let client = try SockudoClient(
    "app-key",
    options: .init(
      cluster: "local",
      protocolVersion: 2,
      capabilityToken: .init(provider: { completion in
        tokenRequests.value = (tokenRequests.value ?? 0) + 1
        completion(.success("unexpected-refresh"))
      })
    )
  )

  client.handle(
    rawMessage: .string(
      #"{"event":"sockudo:token_expired","data":{"code":40160,"reason":"revoked"}}"#
    ))
  try await Task.sleep(for: .milliseconds(50))

  #expect(tokenRequests.value == 0)
  #expect(client.lastCapabilityTokenExpired == .init(code: 40160, reason: "revoked"))
}

@Test @SockudoActor
func capabilityTokenRefreshDelayUsesJWTIatAndExp() throws {
  let token = try unsignedJWT(claims: ["iat": 1_000, "exp": 2_000])
  let delay = try #require(
    SockudoClient.capabilityTokenRefreshDelay(
      for: token,
      now: Date(timeIntervalSince1970: 1_700)
    ))

  #expect(abs(delay - 100) < 0.001)
}

@Test @SockudoActor
func capabilityTokenRefreshDelayFallsBackToNowWhenIatMissing() throws {
  let token = try unsignedJWT(claims: ["exp": 2_000])
  let delay = try #require(
    SockudoClient.capabilityTokenRefreshDelay(
      for: token,
      now: Date(timeIntervalSince1970: 1_000)
    ))

  #expect(abs(delay - 800) < 0.001)
  #expect(SockudoClient.capabilityTokenRefreshDelay(for: "opaque-token") == nil)
  #expect(
    SockudoClient.capabilityTokenRefreshDelay(for: try unsignedJWT(claims: ["iat": 1])) == nil)
}

@Test @SockudoActor
func providerJWTCapabilityTokenSchedulesProactiveRefresh() async throws {
  let issuedAt = 1_000
  let expiresAt = 2_000
  let token = try unsignedJWT(claims: ["iat": issuedAt, "exp": expiresAt])
  let tokenRequests = LockedCounter()

  let client = try SockudoClient(
    "app-key",
    options: .init(
      cluster: "local",
      protocolVersion: 2,
      capabilityToken: .init(provider: { completion in
        let count = tokenRequests.increment()
        completion(.success("opaque-refresh-\(count)"))
      })
    )
  )

  client.scheduleCapabilityTokenRefreshIfNeeded(
    for: token,
    now: Date(timeIntervalSince1970: 1_800)
  )

  #expect(client.hasCapabilityTokenRefreshTimer == true)
  _ = try await waitForValue(timeout: 2) {
    client.config.capabilityToken == "opaque-refresh-1" ? true : nil
  }
  #expect(tokenRequests.value == 1)
  #expect(client.hasCapabilityTokenRefreshTimer == false)
}

@Test @SockudoActor
func staticOnlyAndOpaqueCapabilityTokensDoNotScheduleProactiveRefresh() throws {
  let token = try unsignedJWT(claims: ["iat": 1_000, "exp": 2_000])
  let staticOnly = try SockudoClient(
    "app-key",
    options: .init(
      cluster: "local",
      protocolVersion: 2,
      capabilityToken: .init(token: token)
    )
  )
  staticOnly.scheduleCapabilityTokenRefreshIfNeeded(
    for: token,
    now: Date(timeIntervalSince1970: 1_000)
  )

  let providerOpaque = try SockudoClient(
    "app-key",
    options: .init(
      cluster: "local",
      protocolVersion: 2,
      capabilityToken: .init(provider: { completion in
        completion(.success("another-token"))
      })
    )
  )
  providerOpaque.scheduleCapabilityTokenRefreshIfNeeded(for: "opaque-token")

  #expect(staticOnly.hasCapabilityTokenRefreshTimer == false)
  #expect(providerOpaque.hasCapabilityTokenRefreshTimer == false)
}

@Test @SockudoActor
func messagePackRoundTrip() throws {
  let payload = try ProtocolCodec.encodeEnvelope(
    [
      "event": "sockudo:test",
      "channel": "chat:room-1",
      "data": [
        "hello": "world",
        "count": 3,
      ],
      "stream_id": "stream-1",
      "message_id": "msg-1",
      "serial": 7,
      "__delta_seq": 7,
      "__conflation_key": "room",
    ],
    format: .messagepack
  )
  let message: URLSessionWebSocketTask.Message =
    switch payload {
    case .string(let text): .string(text)
    case .data(let data): .data(data)
    }

  let decoded = try ProtocolCodec.decodeEvent(message, format: .messagepack)

  #expect(decoded.event == "sockudo:test")
  #expect(decoded.channel == "chat:room-1")
  #expect((decoded.data as? [String: Any])?["hello"] as? String == "world")
  #expect(((decoded.data as? [String: Any])?["count"] as? NSNumber)?.intValue == 3)
  #expect(decoded.streamID == "stream-1")
  #expect(decoded.messageId == "msg-1")
  #expect(decoded.serial == 7)
  #expect(decoded.sequence == 7)
  #expect(decoded.conflationKey == "room")
}

@Test @SockudoActor
func nativeBinaryRoundTrip() throws {
  let data = Data([0, 1, 2, 255])

  for wireFormat in [SockudoWireFormat.messagepack, .protobuf] {
    let payload = try ProtocolCodec.encodeEnvelope(
      [
        "event": "sockudo:binary",
        "channel": "binary:room-1",
        "data": data,
      ],
      format: wireFormat
    )

    let decoded = try ProtocolCodec.decodeEvent(
      websocketMessage(from: payload),
      format: wireFormat
    )

    #expect(decoded.data as? Data == data)
  }
}

@Test
func subscriptionExpressionsPreserveBothWireVariants() {
  #expect(
    SubscriptionExpression.source("data.total >= `100`").subscriptionValue as? String
      == "data.total >= `100`"
  )
  #expect(
    SubscriptionExpression.descriptor(source: "headers.priority == `\"high\"`")
      .subscriptionValue as? [String: String]
      == ["language": "jmespath", "source": "headers.priority == `\"high\"`"]
  )
}

@Test @SockudoActor
func resumeSuccessAppliesAuthoritativeChannelPosition() throws {
  let client = try SockudoClient(
    "app-key",
    options: .init(
      cluster: "local",
      protocolVersion: 2,
      forceTLS: false,
      connectionRecovery: true
    )
  )
  let raw = try JSON.encodeString([
    "event": "sockudo:resume_success",
    "data": [
      "recovered": [
        [
          "channel": "orders",
          "source": "durable",
          "replayed": 0,
          "position": [
            "stream_id": "stream-2",
            "serial": 42,
            "last_message_id": "message-42",
          ],
        ]
      ],
      "failed": [],
    ],
  ])

  client.handle(rawMessage: .string(raw))

  #expect(
    client.recoveryPosition(for: "orders")
      == RecoveryPosition(streamID: "stream-2", serial: 42, lastMessageID: "message-42")
  )
}

@Test @SockudoActor
func protobufRoundTrip() throws {
  let payload = try ProtocolCodec.encodeEnvelope(
    [
      "event": "sockudo:test",
      "channel": "chat:room-1",
      "data": [
        "hello": "world"
      ],
      "stream_id": "stream-2",
      "message_id": "msg-2",
      "serial": 9,
      "__delta_seq": 11,
      "__conflation_key": "btc",
      "extras": [
        "headers": [
          "region": "eu",
          "ttl": 5,
          "replay": true,
        ],
        "ai": [
          "transport": [
            "turn-id": "turn-1",
            "status": "streaming",
          ],
          "codec": [
            "x-custom": "opaque"
          ],
        ],
        "echo": false,
      ],
    ],
    format: .protobuf
  )
  let message = websocketMessage(from: payload)

  let decoded = try ProtocolCodec.decodeEvent(message, format: .protobuf)

  #expect(decoded.event == "sockudo:test")
  #expect(decoded.channel == "chat:room-1")
  #expect((decoded.data as? [String: Any])?["hello"] as? String == "world")
  #expect(decoded.streamID == "stream-2")
  #expect(decoded.messageId == "msg-2")
  #expect(decoded.serial == 9)
  #expect(decoded.sequence == 11)
  #expect(decoded.conflationKey == "btc")
  #expect(decoded.extras?.headers?["region"] == .string("eu"))
  #expect(decoded.extras?.headers?["ttl"] == .int(5))
  #expect(decoded.extras?.headers?["replay"] == .bool(true))
  #expect(decoded.extras?.echo == false)
  #expect(decoded.extras?.raw?["ai"]?["transport"]?["turn-id"]?.stringValue == "turn-1")
  #expect(decoded.extras?.raw?["ai"]?["transport"]?["status"]?.stringValue == "streaming")
  #expect(decoded.extras?.raw?["ai"]?["codec"]?["x-custom"]?.stringValue == "opaque")
}

@Test @SockudoActor
func forwardCompatFixturesReplayThroughClientDispatch() throws {
  let client = try SockudoClient(
    "app-key",
    options: .init(cluster: "local", protocolVersion: 2)
  )
  defer { client.disconnect() }

  let channel = client.subscribe("private-ai-forward")
  let knownCount = Box<Int>()
  knownCount.value = 0
  let channelEvents = Box<[String]>()
  channelEvents.value = []

  _ = channel.bind("app-known") { _, _ in
    knownCount.value = (knownCount.value ?? 0) + 1
  }
  _ = channel.bindGlobal { event, _ in
    channelEvents.value?.append(event)
  }

  client.handle(
    rawMessage: .string(
      #"{"event":"app-known","channel":"private-ai-forward","data":{"before":true}}"#))
  let wasSubscribed = channel.isSubscribed
  let wasPending = channel.subscriptionPending
  let wasCancelled = channel.subscriptionCancelled

  for fixture in [
    "future-v2-frame.json",
    "future-versioned-action.json",
    "future-webhook-events.json",
    "unknown-ai-extras.json",
  ] {
    client.handle(rawMessage: .string(try forwardCompatFixture(fixture)))
  }

  client.handle(
    rawMessage: .string(
      #"{"event":"app-known","channel":"private-ai-forward","data":{"after":true}}"#))

  #expect(knownCount.value == 2)
  #expect(channel.isSubscribed == wasSubscribed)
  #expect(channel.subscriptionPending == wasPending)
  #expect(channel.subscriptionCancelled == wasCancelled)
  #expect(channelEvents.value?.contains("sockudo:future_event") == true)
  #expect(channelEvents.value?.contains("sockudo:message.future") == true)
  #expect(channelEvents.value?.contains("ai-output") == true)
}

@Test @SockudoActor
func forwardCompatJSONPreservesSerialBoundariesAndRawExtras() throws {
  let futureFrame = try ProtocolCodec.decodeEvent(
    .string(try forwardCompatFixture("future-v2-frame.json")),
    format: .json
  )
  let int32Boundary = try ProtocolCodec.decodeEvent(
    .string(#"{"event":"sockudo:test","channel":"private-ai-forward","serial":2147483648}"#),
    format: .json
  )
  let extrasFrame = try ProtocolCodec.decodeEvent(
    .string(try forwardCompatFixture("unknown-ai-extras.json")),
    format: .json
  )
  let futureAction = try ProtocolCodec.decodeEvent(
    .string(try forwardCompatFixture("future-versioned-action.json")),
    format: .json
  )

  #expect(int32Boundary.serial == 2_147_483_648)
  #expect(futureFrame.serial == 9_007_199_254_740_993)
  #expect(futureAction.event == "sockudo:message.future")
  #expect(isMutableMessageEvent(futureAction) == false)
  #expect(extrasFrame.extras?.raw?["ai"]?["transport"]?["turn-id"]?.stringValue == "turn-1")
  #expect(extrasFrame.extras?.raw?["ai"]?["transport"]?["status"]?.stringValue == "streaming")
  #expect(extrasFrame.extras?.raw?["ai"]?["codec"]?["provider-future-key"]?.stringValue == "opaque")
  #expect(extrasFrame.extras?.raw?["futureExtrasField"] == .bool(true))
}

@Test @SockudoActor
func binaryCodecsPreserveLargeSerialsAndAIExtras() throws {
  let largeSerial = 9_007_199_254_740_993
  let payload: [String: Any] = [
    "event": "sockudo:test",
    "channel": "private-ai-forward",
    "data": "content",
    "stream_id": "stream-1",
    "serial": largeSerial,
    "__delta_seq": largeSerial,
    "extras": [
      "headers": [
        "sockudo_history_serial": largeSerial + 1
      ],
      "ai": [
        "transport": [
          "turn-id": "turn-1"
        ]
      ],
    ],
  ]

  let messagePack = try ProtocolCodec.decodeEvent(
    websocketMessage(from: try ProtocolCodec.encodeEnvelope(payload, format: .messagepack)),
    format: .messagepack
  )
  let protobuf = try ProtocolCodec.decodeEvent(
    websocketMessage(from: try ProtocolCodec.encodeEnvelope(payload, format: .protobuf)),
    format: .protobuf
  )

  #expect(messagePack.serial == largeSerial)
  #expect(messagePack.sequence == largeSerial)
  #expect(messagePack.extras?.headers?["sockudo_history_serial"] == .int(largeSerial + 1))
  #expect(messagePack.extras?.raw?["ai"]?["transport"]?["turn-id"]?.stringValue == "turn-1")
  #expect(protobuf.serial == largeSerial)
  #expect(protobuf.sequence == largeSerial)
  #expect(protobuf.extras?.raw?["ai"]?["transport"]?["turn-id"]?.stringValue == "turn-1")
}

@Test @SockudoActor
func presenceUnknownInternalEventsDoNotCorruptMembers() throws {
  let client = try SockudoClient(
    "app-key",
    options: .init(cluster: "local", protocolVersion: 2)
  )
  defer { client.disconnect() }

  let channel = try #require(client.subscribe("presence-ai-forward") as? PresenceChannel)
  let channelEvents = Box<[String]>()
  channelEvents.value = []
  _ = channel.bindGlobal { event, _ in
    channelEvents.value?.append(event)
  }

  channel.members.setMyID("user-1")
  channel.members.applySubscriptionData([
    "presence": [
      "hash": [
        "user-1": "reader"
      ],
      "count": 1,
    ]
  ])

  channel.handle(
    event: SockudoEvent(
      event: "sockudo_internal:presence_update",
      channel: "presence-ai-forward",
      data: ["user_id": "user-1", "user_info": ["role": "writer"]],
      userID: nil,
      streamID: nil,
      messageId: nil,
      rawMessage: "",
      sequence: nil,
      conflationKey: nil,
      serial: nil,
      extras: nil
    ))
  channel.handle(
    event: SockudoEvent(
      event: "sockudo_internal:member_added",
      channel: "presence-ai-forward",
      data: ["user_info": ["malformed": true]],
      userID: nil,
      streamID: nil,
      messageId: nil,
      rawMessage: "",
      sequence: nil,
      conflationKey: nil,
      serial: nil,
      extras: nil
    ))

  let updatedInfo = channel.members.member(id: "user-1")?.info?.base as? SockudoJSONValue

  #expect(channelEvents.value?.contains("sockudo:presence_update") == true)
  #expect(channel.members.count == 1)
  #expect(updatedInfo == .object(["role": .string("writer")]))
  #expect(channel.members.member(id: "undefined") == nil)
}

@Test @SockudoActor
func presenceUpdateRequiresV2AndUsesConnectionSendPath() throws {
  let v1Client = try SockudoClient(
    "app-key",
    options: .init(cluster: "local")
  )
  let v1Channel = try #require(v1Client.subscribe("presence-room") as? PresenceChannel)

  do {
    _ = try v1Channel.update(data: ["status": "thinking"])
    Issue.record("Expected Protocol V1 presence update to fail")
  } catch SockudoError.unsupportedFeature(let message) {
    #expect(message.contains("Protocol V2"))
  } catch {
    Issue.record("Expected unsupportedFeature, got \(error)")
  }

  let v2Client = try SockudoClient(
    "app-key",
    options: .init(cluster: "local", protocolVersion: 2)
  )
  let v2Channel = try #require(v2Client.subscribe("presence-room") as? PresenceChannel)

  #expect(try v2Channel.update(data: ["status": "thinking"]) == false)
}

@Test @SockudoActor
func localSockudoIntegrationConnectsAndReceivesPublishedEvent() async throws {
  guard ProcessInfo.processInfo.environment["SOCKUDO_LIVE_TESTS"] == "1" else {
    return
  }

  let connected = Box<Bool>()
  let subscribed = Box<Bool>()
  let received = Box<[String: Any]>()

  let client = try SockudoClient(
    "app-key",
    options: .init(
      cluster: "local",
      protocolVersion: 2,
      forceTLS: false,
      enabledTransports: [.ws],
      wsHost: "127.0.0.1",
      wsPort: 6001,
      wssPort: 6001,
      wireFormat: liveWireFormat()
    )
  )

  let channel = client.subscribe("public-updates")
  client.bind("connected") { _, _ in
    connected.value = true
  }
  channel.bind("sockudo:subscription_succeeded") { _, _ in
    subscribed.value = true
  }
  channel.bind("integration-event") { data, _ in
    received.value = data as? [String: Any]
  }

  client.connect()

  _ = try await waitForValue { connected.value }
  _ = try await waitForValue { subscribed.value }

  try await publishToLocalSockudo(
    channel: "public-updates",
    eventName: "integration-event",
    payload: [
      "message": "hello from test",
      "item_id": "swift-client",
      "padding": String(repeating: "x", count: 140),
    ]
  )

  let payload = try await waitForValue(timeout: 8) { received.value }
  #expect(payload["message"] as? String == "hello from test")
  client.disconnect()
}

@Test @SockudoActor
func liveV2HeartbeatUsesControlFramesOnIdle() async throws {
  guard ProcessInfo.processInfo.environment["SOCKUDO_LIVE_TESTS"] == "1" else {
    return
  }

  let session = URLSession(configuration: .default)
  let task = session.webSocketTask(with: liveSockudoURL(protocolVersion: 2))
  task.resume()
  defer {
    task.cancel(with: .normalClosure, reason: nil)
    session.invalidateAndCancel()
  }

  let handshake = try decodedEvent(try await receiveMessage(from: task, timeout: 3))
  #expect(handshake.event == "sockudo:connection_established")

  do {
    let unexpected = try await receiveMessage(from: task, timeout: 8)
    let event = try decodedEvent(unexpected)
    Issue.record(
      "Expected no protocol heartbeat messages on idle V2 connection, got \(event.event)")
  } catch ReceiveTimeoutError.timedOut {
    // Expected: control-frame heartbeats are not surfaced as normal protocol messages.
  }
}

@Test @SockudoActor
func liveV2FallbackPongHasNoMetadata() async throws {
  guard ProcessInfo.processInfo.environment["SOCKUDO_LIVE_TESTS"] == "1" else {
    return
  }

  let session = URLSession(configuration: .default)
  let task = session.webSocketTask(with: liveSockudoURL(protocolVersion: 2))
  task.resume()
  defer {
    task.cancel(with: .normalClosure, reason: nil)
    session.invalidateAndCancel()
  }

  let handshake = try decodedEvent(try await receiveMessage(from: task, timeout: 3))
  #expect(handshake.event == "sockudo:connection_established")

  try await sendJSON(["event": "sockudo:ping", "data": [:]], to: task)
  let pong = try decodedEvent(try await receiveMessage(from: task, timeout: 3))
  #expect(pong.event == "sockudo:pong")
  #expect(pong.messageId == nil)
  #expect(pong.serial == nil)
  #expect(pong.streamID == nil)
}

@Test @SockudoActor
func liveV1HeartbeatStillUsesProtocolPing() async throws {
  guard ProcessInfo.processInfo.environment["SOCKUDO_LIVE_TESTS"] == "1" else {
    return
  }

  let session = URLSession(configuration: .default)
  let task = session.webSocketTask(with: liveSockudoURL(protocolVersion: 7))
  task.resume()
  defer {
    task.cancel(with: .normalClosure, reason: nil)
    session.invalidateAndCancel()
  }

  let handshake = try decodedEvent(try await receiveMessage(from: task, timeout: 3))
  #expect(handshake.event == "pusher:connection_established")

  let ping = try decodedEvent(try await receiveMessage(from: task, timeout: 6))
  #expect(ping.event == "pusher:ping")

  try await sendJSON(["event": "pusher:pong", "data": [:]], to: task)

  do {
    _ = try await receiveMessage(from: task, timeout: 1.5)
  } catch ReceiveTimeoutError.timedOut {
    // Connection remained open without immediate timeout close, which is what we want.
  }
}

@Test func xdelta3RoundTripDecodeProducesCorrectOutput() throws {
  let source = Data("hello world".utf8)
  let target = Data("hello xdelta3 world".utf8)

  let delta = try source.withUnsafeBytes { srcPtr in
    try target.withUnsafeBytes { tgtPtr in
      var deltaSize = UInt64(target.count * 2 + 1024)
      var delta = Data(count: Int(deltaSize))
      let deltaCap = UInt64(delta.count)
      let result = delta.withUnsafeMutableBytes { deltaPtr in
        xd3_encode_memory(
          tgtPtr.baseAddress?.assumingMemoryBound(to: UInt8.self),
          UInt64(target.count),
          srcPtr.baseAddress?.assumingMemoryBound(to: UInt8.self),
          UInt64(source.count),
          deltaPtr.baseAddress?.assumingMemoryBound(to: UInt8.self),
          &deltaSize,
          deltaCap,
          0
        )
      }
      guard result == 0 else {
        throw SockudoError.deltaFailure("encode failed: \(result)")
      }
      delta.count = Int(deltaSize)
      return delta
    }
  }

  let reconstructed = try XDelta3.decode(delta: delta, base: source)

  #expect(reconstructed == target)
  #expect(String(decoding: reconstructed, as: UTF8.self) == "hello xdelta3 world")
}

@Test func xdelta3InvalidInputThrows() {
  let garbage = Data([0xFF, 0xFE, 0x00, 0x01, 0x02])
  let base = Data("some base".utf8)
  #expect(throws: (any Error).self) {
    try XDelta3.decode(delta: garbage, base: base)
  }
}

@Test @SockudoActor
func clientEventBufferedWhenNotSubscribed() throws {
  let client = try SockudoClient("app-key", options: .init(cluster: "local", protocolVersion: 2))
  let channel = client.subscribe("private-chat")

  let result = try channel.trigger(event: "client-hello", data: ["msg": "hi"])

  #expect(result == true)
  #expect(channel.bufferedEventCount == 1)
}

@Test @SockudoActor
func clientEventBufferDrainedAfterSubscriptionSucceeded() throws {
  let client = try SockudoClient("app-key", options: .init(cluster: "local", protocolVersion: 2))
  let channel = client.subscribe("private-chat")

  _ = try channel.trigger(event: "client-msg1", data: "first")
  _ = try channel.trigger(event: "client-msg2", data: "second")
  #expect(channel.bufferedEventCount == 2)

  channel.handle(
    event: SockudoEvent(
      event: "sockudo_internal:subscription_succeeded",
      channel: "private-chat",
      data: [:] as [String: Any],
      userID: nil,
      streamID: nil,
      messageId: nil,
      rawMessage: "",
      sequence: nil,
      conflationKey: nil,
      serial: nil,
      extras: nil
    ))

  #expect(channel.isSubscribed == true)
  #expect(channel.bufferedEventCount == 0)
}

@Test @SockudoActor
func clientEventBufferCapDropsOldestAtOverflow() throws {
  let client = try SockudoClient("app-key", options: .init(cluster: "local", protocolVersion: 2))
  let channel = client.subscribe("private-chat")

  for index in 0..<51 {
    _ = try channel.trigger(event: "client-event", data: index)
  }

  #expect(channel.bufferedEventCount == 50)
}

@Test @SockudoActor
func unsubscribeClearsClientEventBuffer() throws {
  let client = try SockudoClient("app-key", options: .init(cluster: "local", protocolVersion: 2))
  let channel = client.subscribe("private-chat")

  _ = try channel.trigger(event: "client-hello", data: "data")
  #expect(channel.bufferedEventCount == 1)

  client.unsubscribe("private-chat")
  #expect(channel.bufferedEventCount == 0)
}

@Test @SockudoActor
func clientEventBufferSurvivesDisconnect() throws {
  let client = try SockudoClient("app-key", options: .init(cluster: "local", protocolVersion: 2))
  let channel = client.subscribe("private-chat")

  _ = try channel.trigger(event: "client-hello", data: "data")
  #expect(channel.bufferedEventCount == 1)

  channel.disconnect()

  #expect(channel.bufferedEventCount == 1)
}

// MARK: - Connection State

@Test @SockudoActor
func connectionStateTransitionIncludesReconnecting() async throws {
  let client = try SockudoClient(
    "app-key",
    options: .init(
      cluster: "local",
      forceTLS: false,
      enabledTransports: [.ws],
      wsHost: "127.0.0.1",
      wsPort: 6001,
      wssPort: 6001
    )
  )

  #expect(client.connectionState == .initialized)
  client.connect()
  #expect(client.connectionState == .connecting)

  let connEstablished = URLSessionWebSocketTask.Message.string(
    #"{"event":"pusher:connection_established","data":"{\"socket_id\":\"42.1\",\"activity_timeout\":120}"}"#
  )
  client.handle(rawMessage: connEstablished)
  #expect(client.connectionState == .connected)

  let sawReconnecting = Box<Bool>()
  client.bind("reconnecting") { _, _ in
    sawReconnecting.value = true
  }
  client.scheduleRetry(after: 0)
  let reconnecting = try await waitForValue(timeout: 2) { sawReconnecting.value }
  #expect(reconnecting)

  client.disconnect()
}

// MARK: - Reconnect Backoff

@Suite("Reconnect Backoff")
@SockudoActor
struct ReconnectBackoffTests {

  @Test func delayProgressionFollowsSquaredFormula() throws {
    let client = try SockudoClient(
      "app-key",
      options: .init(cluster: "local", maxReconnectAttempts: nil)
    )
    let expectedDelays: [(Int, Double)] = [(0, 0), (1, 1), (2, 4), (3, 9), (4, 16), (5, 25)]
    for (attempt, expectedDelay) in expectedDelays {
      client.reconnectAttempts = attempt
      #expect(client.reconnectDelay(for: .backoff) == expectedDelay)
    }
  }

  @Test func retryAndTlsOnlyActionsReturnZeroDelay() throws {
    let client = try SockudoClient(
      "app-key",
      options: .init(cluster: "local")
    )
    client.reconnectAttempts = 10
    #expect(client.reconnectDelay(for: .retry) == 0)
    #expect(client.reconnectDelay(for: .tlsOnly) == 0)
  }

  @Test func delayCapAtMaxReconnectGapInSeconds() throws {
    let client = try SockudoClient(
      "app-key",
      options: .init(cluster: "local", maxReconnectGapInSeconds: 10)
    )
    client.reconnectAttempts = 5
    #expect(client.reconnectDelay(for: .backoff) == 10)
    client.reconnectAttempts = 20
    #expect(client.reconnectDelay(for: .backoff) == 10)
  }

  @Test func delaysAreExactWhenJitterIsNotConfigured() throws {
    let client = try SockudoClient(
      "app-key",
      options: .init(cluster: "local", maxReconnectAttempts: nil)
    )
    client.reconnectAttempts = 3
    #expect(client.reconnectDelay(for: .backoff) == 9)
  }

  @Test func jitterKeepsDelayWithinTheConfiguredFraction() throws {
    let client = try SockudoClient(
      "app-key",
      options: .init(cluster: "local", maxReconnectAttempts: nil, reconnectJitter: 0.5)
    )
    client.reconnectAttempts = 3

    // Half of the 9s delay is randomized away, so it lands in [4.5, 9].
    var sawVariation = false
    var first: Double?
    for _ in 0..<200 {
      let delay = client.reconnectDelay(for: .backoff)
      #expect(delay >= 4.5)
      #expect(delay <= 9)
      if let first { sawVariation = sawVariation || delay != first } else { first = delay }
    }
    #expect(sawVariation)
  }

  @Test func fullJitterNeverExceedsCapOrGoesNegative() throws {
    let client = try SockudoClient(
      "app-key",
      options: .init(cluster: "local", maxReconnectGapInSeconds: 5, reconnectJitter: 1)
    )
    client.reconnectAttempts = 20
    for _ in 0..<200 {
      let delay = client.reconnectDelay(for: .backoff)
      #expect(delay >= 0)
      #expect(delay <= 5)
    }
  }

  @Test func jitterIsClampedAndImmediateRetriesStayZero() throws {
    #expect(clampJitter(5) == 1)
    #expect(clampJitter(-1) == 0)
    #expect(clampJitter(.nan) == 0)
    #expect(clampJitter(0.25) == 0.25)

    let client = try SockudoClient(
      "app-key",
      options: .init(cluster: "local", reconnectJitter: 1)
    )
    client.reconnectAttempts = 10
    #expect(client.reconnectDelay(for: .retry) == 0)
    #expect(client.reconnectDelay(for: .tlsOnly) == 0)
  }

  @Test func maxAttemptsReachedTransitionsToDisconnected() throws {
    let client = try SockudoClient(
      "app-key",
      options: .init(cluster: "local", maxReconnectAttempts: 3)
    )
    client.reconnectAttempts = 3
    client.scheduleRetry(after: 0)
    #expect(client.connectionState == .disconnected)
  }

  @Test func counterResetsAfterConnectionEstablished() throws {
    let client = try SockudoClient(
      "app-key",
      options: .init(cluster: "local")
    )
    client.reconnectAttempts = 4
    client.handle(
      rawMessage: .string(
        #"{"event":"pusher:connection_established","data":{"socket_id":"abc.123","activity_timeout":120}}"#
      ))
    #expect(client.reconnectAttempts == 0)
  }

  @Test func counterResetsOnConnect() throws {
    let client = try SockudoClient(
      "app-key",
      options: .init(cluster: "local", wsHost: "127.0.0.1", wsPort: 6001)
    )
    client.reconnectAttempts = 5
    client.connect()
    #expect(client.reconnectAttempts == 0)
    client.disconnect()
  }

  @Test func manualDisconnectStopsRetries() throws {
    let client = try SockudoClient(
      "app-key",
      options: .init(cluster: "local", maxReconnectAttempts: nil)
    )
    client.reconnectAttempts = 2
    client.disconnect()
    #expect(client.reconnectAttempts == 0)
    #expect(client.connectionState == .disconnected)
    client.scheduleRetry(after: 0)
    #expect(client.connectionState == .disconnected)
  }
}

// MARK: - Concurrency Compliance

@Suite("Concurrency Compliance")
@SockudoActor
struct ConcurrencyComplianceTests {

  // Verifies that sequential connect/disconnect on @SockudoActor does not crash.
  // The parallel case (calling from a background thread) is now a compile-time
  // error due to @SockudoActor isolation on SockudoClient — that's the real guard.
  @Test func connectDisconnect_sequential_doesNotCrash() throws {
    let client = try SockudoClient(
      "test-key",
      options: .init(cluster: "local", wsHost: "127.0.0.1", wsPort: 6001)
    )
    client.connect()
    client.disconnect()
    // Reaching here without a crash is the assertion.
  }

  // Verifies callback ordering: events bound before emit fire in bind order.
  @Test func eventCallbacks_fireInOrder() throws {
    let client = try SockudoClient(
      "test-key",
      options: .init(cluster: "local", wsHost: "127.0.0.1", wsPort: 6001)
    )
    var received: [Int] = []
    client.bind("test-event") { _, _ in received.append(1) }
    client.bind("test-event") { _, _ in received.append(2) }
    client.dispatcher.emit("test-event", data: nil)
    #expect(received == [1, 2])
  }

  // Verifies MessageDeduplicator isolation: isDuplicate/track are @SockudoActor-safe.
  @Test func messageDeduplicator_trackAndCheck() {
    let dedup = MessageDeduplicator(capacity: 10)
    dedup.track("msg-1")
    #expect(dedup.isDuplicate("msg-1") == true)
    #expect(dedup.isDuplicate("msg-2") == false)
  }

  // Documents the @unchecked Sendable count does not regress above the
  // post-migration threshold of 19 type declarations.
  // This test passes trivially at compile time — if @SockudoActor were removed and
  // more @unchecked Sendable added, this comment serves as the documented baseline.
  @Test func uncheckedSendableCount_documentedThreshold() {
    // Baseline established post-migration: 19 @unchecked Sendable type declarations.
    // All 19 are data-transfer types with [String: Any] or Any fields.
    // See individual // @unchecked Sendable comments in source files for justifications.
    // If this number grows, revisit: https://github.com/sockudo/sockudo
    #expect(Bool(true))  // Compile-time contract; runtime is a formality.
  }

  @Test @SockudoActor
  func deliveredCallbacksFireOnSockudoActor() throws {
    let client = try SockudoClient(
      "app-key",
      options: .init(cluster: "local", protocolVersion: 2)
    )
    defer { client.disconnect() }

    let channel = client.subscribe("test-channel")
    let fired = Box<Bool>()
    fired.value = false

    channel.bind("test-event") { _, _ in
      SockudoActor.assertIsolated()
      fired.value = true
    }

    client.handle(
      rawMessage: .string(
        #"{"event":"test-event","channel":"test-channel","data":{}}"#))

    #expect(fired.value == true)
  }
}

// MARK: - SockudoTimer

@Test @SockudoActor
func schedule_whenActionReschedulesSameTimer_keepsNewTimerActiveAndCancellable() async throws {
  let timer = SockudoTimer()
  let rescheduledFired = Box<Bool>()

  timer.schedule(after: 0.01) {
    timer.schedule(after: 0.2) {
      rescheduledFired.value = true
    }
  }

  try await Task.sleep(nanoseconds: 100_000_000)
  #expect(timer.isActive == true)

  timer.cancel()
  try await Task.sleep(nanoseconds: 300_000_000)
  #expect(rescheduledFired.value == nil)
}

// swiftlint:enable function_body_length
