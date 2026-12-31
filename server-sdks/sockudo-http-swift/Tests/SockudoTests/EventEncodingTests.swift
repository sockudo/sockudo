import XCTest

@testable import Sockudo

final class EventEncodingTests: XCTestCase {

  func testEventMessageIdIsEncodedInJSON() throws {
    let event = try Event(
      name: "my-event",
      data: TestObjects.Events.eventData,
      channel: TestObjects.Channels.public,
      messageId: "msg-01HX")
    let encodedData = try JSONEncoder().encode(event)
    let json = try XCTUnwrap(JSONSerialization.jsonObject(with: encodedData) as? [String: Any])
    XCTAssertEqual(json["message_id"] as? String, "msg-01HX")
  }
}
