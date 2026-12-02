import APIota
import XCTest

@testable import Sockudo

final class UserConnectionTests: XCTestCase {
  private let options = TestObjects.ClientOptions.withCustomPort

  func testTerminateUserConnectionsEndpointBuildsCorrectPath() throws {
    let endpoint = TerminateUserConnectionsEndpoint(userId: "user-123", options: options)
    let request = try endpoint.request(baseUrlComponents: baseComponents())

    XCTAssertEqual(request.httpMethod, "POST")
    XCTAssertEqual(request.url?.path, "/apps/123456/users/user-123/terminate_connections")
    XCTAssertNotNil(
      URLComponents(url: request.url!, resolvingAgainstBaseURL: false)?
        .queryItems?
        .first(where: { $0.name == "auth_signature" }))
  }

  func testForceReconnectUserEndpointBuildsCorrectPath() throws {
    let endpoint = ForceReconnectUserEndpoint(userId: "user-456", options: options)
    let request = try endpoint.request(baseUrlComponents: baseComponents())

    XCTAssertEqual(request.httpMethod, "POST")
    XCTAssertEqual(request.url?.path, "/apps/123456/users/user-456/force_reconnect")
    XCTAssertNotNil(
      URLComponents(url: request.url!, resolvingAgainstBaseURL: false)?
        .queryItems?
        .first(where: { $0.name == "auth_signature" }))
  }

  func testTerminateUserConnectionsEndpointIncludesAuthSignature() throws {
    let endpoint = TerminateUserConnectionsEndpoint(userId: "user-123", options: options)
    let request = try endpoint.request(baseUrlComponents: baseComponents())
    let queryItems =
      URLComponents(url: request.url!, resolvingAgainstBaseURL: false)?.queryItems ?? []

    let timestamp = queryItems.first(where: { $0.name == "auth_timestamp" })!.value!
    let expectedToSign = """
      POST
      /apps/123456/users/user-123/terminate_connections
      auth_key=auth_key&auth_timestamp=\(timestamp)&auth_version=1.0
      """
    let expectedSignature = CryptoService.sha256HMAC(
      for: expectedToSign.toData(),
      using: TestObjects.ClientOptions.testSecret.toData()
    ).hexEncodedString()
    XCTAssertEqual(
      queryItems.first(where: { $0.name == "auth_signature" })?.value,
      expectedSignature)
  }

  func testForceReconnectUserEndpointIncludesAuthSignature() throws {
    let endpoint = ForceReconnectUserEndpoint(userId: "user-456", options: options)
    let request = try endpoint.request(baseUrlComponents: baseComponents())
    let queryItems =
      URLComponents(url: request.url!, resolvingAgainstBaseURL: false)?.queryItems ?? []

    let timestamp = queryItems.first(where: { $0.name == "auth_timestamp" })!.value!
    let expectedToSign = """
      POST
      /apps/123456/users/user-456/force_reconnect
      auth_key=auth_key&auth_timestamp=\(timestamp)&auth_version=1.0
      """
    let expectedSignature = CryptoService.sha256HMAC(
      for: expectedToSign.toData(),
      using: TestObjects.ClientOptions.testSecret.toData()
    ).hexEncodedString()
    XCTAssertEqual(
      queryItems.first(where: { $0.name == "auth_signature" })?.value,
      expectedSignature)
  }

  func testTerminateChannelConnectionsEndpointPostsEmptyBodyToChannelPath() throws {
    let endpoint = TerminateChannelConnectionsEndpoint(
      channel: Channel(fullName: "private-room"), options: options)
    let request = try endpoint.request(baseUrlComponents: baseComponents())
    let queryItems =
      URLComponents(url: request.url!, resolvingAgainstBaseURL: false)?.queryItems ?? []

    XCTAssertEqual(request.httpMethod, "POST")
    XCTAssertEqual(request.url?.path, "/apps/123456/channels/private-room/terminate_connections")
    XCTAssertEqual(request.httpBody, Data("{}".utf8))
    XCTAssertEqual(
      queryItems.first(where: { $0.name == "body_md5" })?.value,
      CryptoService.md5Digest(data: Data("{}".utf8)).hexEncodedString())
    XCTAssertNotNil(queryItems.first(where: { $0.name == "auth_signature" }))
  }

  func testTerminateChannelConnectionsResponseDecodes() throws {
    let response = try JSONDecoder().decode(
      TerminateChannelConnectionsResponse.self,
      from: Data(#"{"ok":true,"closed_connections":3}"#.utf8))

    XCTAssertTrue(response.ok)
    XCTAssertEqual(response.closedConnections, 3)
  }

  func testConnectionCountEndpointBuildsCorrectPath() throws {
    let endpoint = GetConnectionCountEndpoint(options: options)
    let request = try endpoint.request(baseUrlComponents: baseComponents())

    XCTAssertEqual(request.httpMethod, "GET")
    XCTAssertEqual(request.url?.path, "/apps/123456/connections")
    XCTAssertNotNil(
      URLComponents(url: request.url!, resolvingAgainstBaseURL: false)?
        .queryItems?
        .first(where: { $0.name == "auth_signature" }))
  }

  func testConnectionCountResponseDecodes() throws {
    let response = try JSONDecoder().decode(
      ConnectionCountResponse.self, from: Data(#"{"connections":42}"#.utf8))

    XCTAssertEqual(response, ConnectionCountResponse(connections: 42))
  }

  private func baseComponents() -> URLComponents {
    var components = URLComponents()
    components.scheme = options.scheme
    components.host = options.host
    components.port = options.port
    return components
  }
}
