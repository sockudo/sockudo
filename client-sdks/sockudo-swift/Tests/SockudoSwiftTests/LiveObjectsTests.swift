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

@Test
func liveObjectPatch() {
  let root = ["map": ["entries": ["a/~": 3]]]
  let replace: [String: Any] = ["op": "replace", "path": "/map/entries/a~1~0", "value": 7]
  let missing = ["op": "remove", "path": "/map/entries/missing"]
  #expect(applyObjectPatch(root, [replace, missing]) == nil)
  #expect(root["map"]?["entries"]?["a/~"] == 3)
  let updated = applyObjectPatch(root, [replace])
  let map = updated?["map"] as? [String: [String: Int]]
  #expect(map?["entries"]?["a/~"] == 7)
}
