import APIota
import Foundation

/// Response returned when every connection subscribed to a channel has been terminated.
public struct TerminateChannelConnectionsResponse: Decodable, Equatable {

  /// Whether the server accepted the request.
  public let ok: Bool

  /// The number of connections closed across the cluster.
  public let closedConnections: Int

  enum CodingKeys: String, CodingKey {
    case ok
    case closedConnections = "closed_connections"
  }
}

/// The app's current connection count across the cluster.
public struct ConnectionCountResponse: Decodable, Equatable {

  /// The number of connections.
  public let connections: Int
}

/// An empty JSON object (`{}`) request body.
struct EmptyJSONBody: Encodable, Equatable {}

/// Closes every connection subscribed to a channel on every node (close code 4009).
struct TerminateChannelConnectionsEndpoint: APIotaCodableEndpoint {
  typealias SuccessResponse = TerminateChannelConnectionsResponse
  typealias ErrorResponse = Data
  typealias Body = EmptyJSONBody

  let encoder: JSONEncoder = JSONEncoder.iso8601Ordered
  let headers: HTTPHeaders? = {
    var headers = APIClient.defaultHeaders
    headers.replaceOrAdd(header: .contentType, value: HTTPMediaType.json.toString())
    return headers
  }()
  let httpBody: EmptyJSONBody? = EmptyJSONBody()
  let httpMethod: HTTPMethod = .POST

  var path: String {
    "/apps/\(options.appId)/channels/\(channel.fullName)/terminate_connections"
  }

  var queryItems: [URLQueryItem]? {
    let authInfo = AuthInfo(
      httpBody: httpBody,
      httpMethod: httpMethod.rawValue,
      path: path,
      key: options.key,
      secret: options.secret)
    return authInfo.queryItems
  }

  /// The channel whose subscribers should be disconnected.
  let channel: Channel

  /// Configuration options which are used when initializing the `URLRequest`.
  let options: SockudoClientOptions
}

/// Fetches the app's current connection count across the cluster.
struct GetConnectionCountEndpoint: APIotaCodableEndpoint {
  typealias SuccessResponse = ConnectionCountResponse
  typealias ErrorResponse = Data
  typealias Body = String

  let encoder: JSONEncoder = JSONEncoder.iso8601Ordered
  let headers: HTTPHeaders? = APIClient.defaultHeaders
  let httpBody: String? = nil
  let httpMethod: HTTPMethod = .GET

  var path: String {
    "/apps/\(options.appId)/connections"
  }

  var queryItems: [URLQueryItem]? {
    let authInfo = AuthInfo(
      httpBody: httpBody,
      httpMethod: httpMethod.rawValue,
      path: path,
      key: options.key,
      secret: options.secret)
    return authInfo.queryItems
  }

  /// Configuration options which are used when initializing the `URLRequest`.
  let options: SockudoClientOptions
}
