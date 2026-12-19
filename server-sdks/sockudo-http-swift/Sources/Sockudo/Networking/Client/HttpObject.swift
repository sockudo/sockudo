import AnyCodable
import APIota
import Foundation

/// Acknowledgement for a committed batch.
public struct ObjectPublishResult: Decodable {
  public let channel: String
  public let messageId: String
  public let objectIds: [String]
}

/// LiveObjects for a single Sockudo channel.
public struct HttpObject {
  let client: APIotaClient
  let options: SockudoClientOptions
  let channel: Channel

  private var route: String { "/apps/\(options.appId)/channels/\(channel.fullName)/object" }

  /// Fetch compact data, or the full typed JSON graph when compact is false.
  public func get(
    path: String? = nil, objectId: String? = nil, compact: Bool = true,
    callback: @escaping (Result<Any, SockudoError>) -> Void
  ) {
    if let objectId, objectId.range(of: "^[A-Za-z0-9_:@-]+$", options: .regularExpression) == nil {
      callback(.failure(.clientSide))
      return
    }
    var query = [URLQueryItem(name: "compact", value: String(compact))]
    if let path { query.append(URLQueryItem(name: "path", value: path)) }
    let endpoint = ObjectEndpoint<AnyCodable>(
      path: route + (objectId.map { "/" + $0 } ?? ""), options: options,
      httpBody: nil, parameters: query)
    client.sendRequest(for: endpoint) { result in
      callback(result.map { $0.value }.mapError { SockudoError(from: $0) })
    }
  }

  /// Send one operation in LiveObjects JSON wire format.
  public func publish(
    _ operation: [String: Any], callback: @escaping (Result<ObjectPublishResult, SockudoError>) -> Void
  ) {
    publish([operation], callback: callback)
  }

  /// Send an atomic batch in LiveObjects JSON wire format.
  public func publish(
    _ operations: [[String: Any]], callback: @escaping (Result<ObjectPublishResult, SockudoError>) -> Void
  ) {
    let endpoint = ObjectEndpoint<ObjectPublishResult>(
      path: route, options: options, httpBody: AnyCodable(operations), parameters: [])
    client.sendRequest(for: endpoint) { result in
      callback(result.mapError { SockudoError(from: $0) })
    }
  }

  /// Compute an object ID for a mapCreate or counterCreate operation.
  public func generateObjectId(_ create: [String: Any]) throws -> (
    objectId: String, initialValue: String, nonce: String
  ) {
    let map = create["mapCreate"] as? [String: Any]
    let counter = create["counterCreate"] as? [String: Any]
    guard (map == nil) != (counter == nil), let body = map ?? counter else {
      throw SockudoError.clientSide
    }
    let kind = map == nil ? "counter" : "map"
    let bytes = try JSONSerialization.data(withJSONObject: body, options: [.sortedKeys])
    let initial = String(decoding: bytes, as: UTF8.self)
    let nonce = Data((0..<12).map { _ in UInt8.random(in: .min ... .max) }).base64EncodedString()
    let digest = CryptoService.sha256Digest(data: Data("\(initial):\(nonce)".utf8))
    let hash = digest.base64EncodedString().replacingOccurrences(of: "+", with: "-")
      .replacingOccurrences(of: "/", with: "_").replacingOccurrences(of: "=", with: "")
    let id = "\(kind):\(hash)@\(Int64(Date().timeIntervalSince1970 * 1000))"
    return (id, initial, nonce)
  }
}

struct ObjectEndpoint<SuccessResponse: Decodable>: APIotaCodableEndpoint {
  typealias ErrorResponse = Data

  let path: String
  let options: SockudoClientOptions
  let httpBody: AnyCodable?
  let parameters: [URLQueryItem]
  let encoder: JSONEncoder = .iso8601Ordered
  var httpMethod: HTTPMethod { httpBody == nil ? .GET : .POST }
  var headers: HTTPHeaders? {
    var headers = APIClient.defaultHeaders
    headers.replaceOrAdd(header: .contentType, value: HTTPMediaType.json.toString())
    return headers
  }
  var queryItems: [URLQueryItem]? {
    AuthInfo(
      httpBody: httpBody, httpMethod: httpMethod.rawValue, path: path,
      key: options.key, secret: options.secret, additionalQueryItems: parameters
    ).queryItems
  }
}
