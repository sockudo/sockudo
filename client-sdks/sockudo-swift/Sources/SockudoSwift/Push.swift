import Foundation

public struct PushRegistrationOptions {
  public var endpoint: String
  public var headers: [String: String]
  public var headersProvider: (@Sendable () -> [String: String])?

  public init(
    endpoint: String,
    headers: [String: String] = [:],
    headersProvider: (@Sendable () -> [String: String])? = nil
  ) {
    self.endpoint = endpoint
    self.headers = headers
    self.headersProvider = headersProvider
  }
}

public struct PushCursorParams: Sendable, Equatable {
  public let limit: Int?
  public let cursor: String?

  public init(limit: Int? = nil, cursor: String? = nil) {
    self.limit = limit
    self.cursor = cursor
  }

  var queryItems: [URLQueryItem] {
    var items: [URLQueryItem] = []
    if let limit {
      items.append(URLQueryItem(name: "limit", value: String(limit)))
    }
    if let cursor {
      items.append(URLQueryItem(name: "cursor", value: cursor))
    }
    return items
  }
}

public struct PushSubscriptionParams: Sendable, Equatable {
  public let channel: String?
  public let deviceID: String?
  public let limit: Int?
  public let cursor: String?

  public init(
    channel: String? = nil,
    deviceID: String? = nil,
    limit: Int? = nil,
    cursor: String? = nil
  ) {
    self.channel = channel
    self.deviceID = deviceID
    self.limit = limit
    self.cursor = cursor
  }

  var queryItems: [URLQueryItem] {
    var items: [URLQueryItem] = []
    if let channel {
      items.append(URLQueryItem(name: "channel", value: channel))
    }
    if let deviceID {
      items.append(URLQueryItem(name: "deviceId", value: deviceID))
    }
    if let limit {
      items.append(URLQueryItem(name: "limit", value: String(limit)))
    }
    if let cursor {
      items.append(URLQueryItem(name: "cursor", value: cursor))
    }
    return items
  }
}

public enum ApnsChannelStoragePolicy: String, Sendable {
  case noStorage
  case mostRecent
}

public enum ApnsLiveActivityEvent: String, Sendable {
  case start
  case update
  case end
}

public enum ApnsLiveActivityPriority: String, Sendable {
  /// Broadcast-only priority that minimizes device power impact.
  case lowPower
  case conservePower
  case immediate
}

/// Typed ActivityKit payload accepted by Sockudo's push proxy.
public struct ApnsLiveActivityPayload: @unchecked Sendable {
  public let event: ApnsLiveActivityEvent
  public let timestamp: UInt64
  public let contentState: [String: Any]
  public let attributesType: String?
  public let attributes: [String: Any]?
  public let alert: [String: Any]?
  public let staleDate: UInt64?
  public let dismissalDate: UInt64?
  public let relevanceScore: Double?
  public let inputPushToken: Bool
  public let inputPushChannel: String?
  public let priority: ApnsLiveActivityPriority

  public init(
    event: ApnsLiveActivityEvent,
    timestamp: UInt64 = UInt64(Date().timeIntervalSince1970),
    contentState: [String: Any],
    attributesType: String? = nil,
    attributes: [String: Any]? = nil,
    alert: [String: Any]? = nil,
    staleDate: UInt64? = nil,
    dismissalDate: UInt64? = nil,
    relevanceScore: Double? = nil,
    inputPushToken: Bool = false,
    inputPushChannel: String? = nil,
    priority: ApnsLiveActivityPriority = .conservePower
  ) {
    self.event = event
    self.timestamp = timestamp
    self.contentState = contentState
    self.attributesType = attributesType
    self.attributes = attributes
    self.alert = alert
    self.staleDate = staleDate
    self.dismissalDate = dismissalDate
    self.relevanceScore = relevanceScore
    self.inputPushToken = inputPushToken
    self.inputPushChannel = inputPushChannel
    self.priority = priority
  }

  public var dictionary: [String: Any] {
    var value: [String: Any] = [
      "event": event.rawValue,
      "timestamp": timestamp,
      "contentState": contentState,
      "inputPushToken": inputPushToken,
      "priority": priority.rawValue,
    ]
    value["attributesType"] = attributesType
    value["attributes"] = attributes
    value["alert"] = alert
    value["staleDate"] = staleDate
    value["dismissalDate"] = dismissalDate
    value["relevanceScore"] = relevanceScore
    value["inputPushChannel"] = inputPushChannel
    return value
  }
}

public final class SockudoPushRegistration: Sendable {
  private let endpoint: String
  private let headers: [String: String]
  private let headersProvider: (@Sendable () -> [String: String])?
  private let urlSession: URLSession

  public init(options: PushRegistrationOptions, urlSession: URLSession = .shared) {
    self.endpoint = options.endpoint.replacingOccurrences(
      of: #"/+$"#,
      with: "",
      options: .regularExpression
    )
    self.headers = options.headers
    self.headersProvider = options.headersProvider
    self.urlSession = urlSession
  }

  public func activateDevice(
    _ device: [String: Any],
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    requestObject(method: "POST", path: "/deviceRegistrations", body: device, completion: completion)
  }

  public func updateDeviceRegistration(
    _ device: [String: Any],
    deviceIdentityToken: String,
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    requestObject(
      method: "POST",
      path: "/deviceRegistrations",
      body: device,
      requestHeaders: ["X-Sockudo-Device-Identity-Token": deviceIdentityToken],
      completion: completion
    )
  }

  public func listDeviceRegistrations(
    params: PushCursorParams = .init(),
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    requestObject(
      method: "GET",
      path: "/deviceRegistrations",
      queryItems: params.queryItems,
      completion: completion
    )
  }

  public func getDeviceRegistration(
    deviceID: String,
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    requestObject(
      method: "GET",
      path: "/deviceRegistrations/\(encodePath(deviceID))",
      completion: completion
    )
  }

  public func deleteDeviceRegistration(
    deviceID: String,
    completion: @escaping @Sendable (Result<Void, Error>) -> Void
  ) {
    requestVoid(
      method: "DELETE",
      path: "/deviceRegistrations/\(encodePath(deviceID))",
      completion: completion
    )
  }

  public func upsertChannelSubscription(
    _ subscription: [String: Any],
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    requestObject(method: "POST", path: "/channelSubscriptions", body: subscription, completion: completion)
  }

  public func listChannelSubscriptions(
    params: PushSubscriptionParams = .init(),
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    requestObject(
      method: "GET",
      path: "/channelSubscriptions",
      queryItems: params.queryItems,
      completion: completion
    )
  }

  public func deleteChannelSubscriptions(
    params: PushSubscriptionParams,
    completion: @escaping @Sendable (Result<Void, Error>) -> Void
  ) {
    requestVoid(
      method: "DELETE",
      path: "/channelSubscriptions",
      queryItems: params.queryItems,
      completion: completion
    )
  }

  public func publish(
    _ request: [String: Any],
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    var payload = request
    payload["sync"] = false
    requestObject(method: "POST", path: "/publish", body: payload, completion: completion)
  }

  public func publishLiveActivity(
    activityToken: String,
    payload: ApnsLiveActivityPayload,
    publishID: String? = nil,
    expiresAtMilliseconds: UInt64? = nil,
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    var request: [String: Any] = [
      "recipients": [[
        "type": "recipient",
        "recipient": [
          "transportType": "apnsLiveActivity",
          "activityToken": activityToken,
        ],
      ]],
      "payload": [String: Any](),
      "liveActivity": payload.dictionary,
    ]
    request["publishId"] = publishID
    request["expiresAtMs"] = expiresAtMilliseconds
    publish(request, completion: completion)
  }

  public func publishLiveActivityBroadcast(
    channelID: String,
    storagePolicy: ApnsChannelStoragePolicy = .noStorage,
    payload: ApnsLiveActivityPayload,
    publishID: String? = nil,
    expiresAtMilliseconds: UInt64? = nil,
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    var request: [String: Any] = [
      "recipients": [[
        "type": "recipient",
        "recipient": [
          "transportType": "apnsLiveActivityBroadcast",
          "channelId": channelID,
          "storagePolicy": storagePolicy.rawValue,
        ],
      ]],
      "payload": [String: Any](),
      "liveActivity": payload.dictionary,
    ]
    request["publishId"] = publishID
    request["expiresAtMs"] = expiresAtMilliseconds
    publish(request, completion: completion)
  }

  public func createLiveActivityBroadcastChannel(
    storagePolicy: ApnsChannelStoragePolicy = .noStorage,
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    requestObject(
      method: "POST",
      path: "/liveActivities/channels",
      body: ["storagePolicy": storagePolicy.rawValue],
      completion: completion
    )
  }

  public func getLiveActivityBroadcastChannel(
    channelID: String,
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    requestObject(
      method: "GET",
      path: "/liveActivities/channels/\(encodePath(channelID))",
      completion: completion
    )
  }

  public func listLiveActivityBroadcastChannels(
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    requestObject(
      method: "GET",
      path: "/liveActivities/channels",
      completion: completion
    )
  }

  public func deleteLiveActivityBroadcastChannel(
    channelID: String,
    completion: @escaping @Sendable (Result<Void, Error>) -> Void
  ) {
    requestVoid(
      method: "DELETE",
      path: "/liveActivities/channels/\(encodePath(channelID))",
      completion: completion
    )
  }

  public func publishBatch(
    _ requests: [[String: Any]],
    completion: @escaping @Sendable (Result<Any, Error>) -> Void
  ) {
    let payload = requests.map { request -> [String: Any] in
      var normalized = request
      normalized["sync"] = false
      return normalized
    }
    requestValue(method: "POST", path: "/batch/publish", body: payload, completion: completion)
  }

  public func schedulePublish(
    _ request: [String: Any],
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    publish(request, completion: completion)
  }

  public func getPublishStatus(
    publishID: String,
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    requestObject(
      method: "GET",
      path: "/publish/\(encodePath(publishID))/status",
      completion: completion
    )
  }

  public func cancelScheduledPublish(
    publishID: String,
    completion: @escaping @Sendable (Result<Void, Error>) -> Void
  ) {
    requestVoid(
      method: "DELETE",
      path: "/scheduled/\(encodePath(publishID))",
      completion: completion
    )
  }

  public func postDeliveryStatus(
    _ event: [String: Any],
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    requestObject(method: "POST", path: "/deliveryStatus", body: event, completion: completion)
  }

  private func requestObject(
    method: String,
    path: String,
    body: Any? = nil,
    queryItems: [URLQueryItem] = [],
    requestHeaders: [String: String] = [:],
    completion: @escaping @Sendable (Result<[String: Any], Error>) -> Void
  ) {
    requestValue(
      method: method,
      path: path,
      body: body,
      queryItems: queryItems,
      requestHeaders: requestHeaders
    ) { result in
      completion(
        result.flatMap { value in
          .success(value as? [String: Any] ?? [:])
        })
    }
  }

  private func requestVoid(
    method: String,
    path: String,
    body: Any? = nil,
    queryItems: [URLQueryItem] = [],
    requestHeaders: [String: String] = [:],
    completion: @escaping @Sendable (Result<Void, Error>) -> Void
  ) {
    requestValue(
      method: method,
      path: path,
      body: body,
      queryItems: queryItems,
      requestHeaders: requestHeaders
    ) { result in
      completion(result.map { _ in () })
    }
  }

  // swiftlint:disable:next function_body_length cyclomatic_complexity
  private func requestValue(
    method: String,
    path: String,
    body: Any? = nil,
    queryItems: [URLQueryItem] = [],
    requestHeaders: [String: String] = [:],
    completion: @escaping @Sendable (Result<Any, Error>) -> Void
  ) {
    guard var components = URLComponents(string: "\(endpoint)\(path)") else {
      completion(.failure(SockudoError.invalidURL("Invalid push endpoint \(endpoint)\(path)")))
      return
    }
    if queryItems.isEmpty == false {
      components.queryItems = queryItems
    }
    guard let url = components.url else {
      completion(.failure(SockudoError.invalidURL("Invalid push endpoint \(endpoint)\(path)")))
      return
    }

    do {
      var request = URLRequest(url: url)
      request.httpMethod = method
      if let body {
        request.httpBody = try JSON.encodeData(body)
      }
      request.setValue("application/json", forHTTPHeaderField: "Content-Type")
      for (name, value) in headers.merging(headersProvider?() ?? [:], uniquingKeysWith: { _, new in new }) {
        request.setValue(value, forHTTPHeaderField: name)
      }
      for (name, value) in requestHeaders {
        request.setValue(value, forHTTPHeaderField: name)
      }

      urlSession.dataTask(with: request) { data, response, error in
        Task { @SockudoActor in
          if let error {
            completion(.failure(error))
            return
          }
          let status = (response as? HTTPURLResponse)?.statusCode ?? -1
          guard (200..<300).contains(status) else {
            completion(.failure(SockudoError.invalidOptions("Sockudo push request failed with HTTP \(status)")))
            return
          }
          guard status != 204 else {
            completion(.success([String: Any]()))
            return
          }
          guard let data, data.isEmpty == false else {
            completion(.success([String: Any]()))
            return
          }
          do {
            completion(.success(try JSON.decode(data)))
          } catch {
            completion(.failure(error))
          }
        }
      }.resume()
    } catch {
      completion(.failure(error))
    }
  }

  private func encodePath(_ value: String) -> String {
    var allowed = CharacterSet.alphanumerics
    allowed.insert(charactersIn: "-._~")
    return value.addingPercentEncoding(withAllowedCharacters: allowed) ?? value
  }
}
