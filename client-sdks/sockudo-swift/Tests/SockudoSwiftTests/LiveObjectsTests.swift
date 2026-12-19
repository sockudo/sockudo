import Testing

@testable import SockudoSwift

@Test @SockudoActor
func liveObjectsBatch() throws {
  var ops = [[String: Any]]()
  let batch = BatchContext([]) { ops.append($0) }
  try batch.set("game", LiveMap(["a.b": LiveCounter()]))
  batch.get("game").get("a.b").increment(2)
  #expect(ops.count == 3)
  #expect(ops[2]["path"] as? String == "game.a\\.b")
  #expect((ops[2]["counterInc"] as? [String: Double])?["number"] == 2)
}
