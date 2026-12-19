import AnyCodable
import APIota
import XCTest

@testable import Sockudo

final class LiveObjectsTests: XCTestCase {
  func testSignedBatchAndGeneratedId() throws {
    let options = TestObjects.ClientOptions.withCustomPort
    let body: [String: Any] = ["path": "score", "counterCreate": ["count": 5]]
    let endpoint = ObjectEndpoint<ObjectPublishResult>(
      path: "/apps/123456/channels/room/object", options: options,
      httpBody: AnyCodable([body]), parameters: [])
    let request = try endpoint.request(baseUrlComponents: URLComponents(string: "http://localhost")!)
    XCTAssertEqual(request.httpMethod, "POST")
    XCTAssertTrue(request.url?.query?.contains("body_md5=") == true)
    XCTAssertTrue(request.url?.query?.contains("auth_signature=") == true)
    let object = Sockudo(options: options).object(for: Channel(fullName: "room"))
    let id = try object.generateObjectId(body)
    XCTAssertEqual(id.initialValue, #"{"count":5}"#)
    XCTAssertTrue(id.objectId.hasPrefix("counter:"))
  }
}
