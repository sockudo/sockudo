import Testing

@testable import SockudoSwift

@Test @SockudoActor
func liveObjectsDisconnectOnChannelRemoval() throws {
  let client = try SockudoClient("key", options: .init(cluster: "local", protocolVersion: 2))
  defer { client.disconnect() }

  let idle = client.subscribe("idle")
  let idleObject = idle.object
  client.unsubscribe("idle")
  #expect(idleObject.state == .disconnected)

  let pending = client.subscribe("pending")
  pending.subscriptionState = .subscribing(cancelled: false)
  let pendingObject = pending.object
  client.unsubscribe("pending")
  #expect(pendingObject.state == .disconnected)
  #expect(pending.subscriptionCancelled)

  let active = client.subscribe("active")
  active.markSubscriptionSucceeded()
  let activeObject = active.object
  client.unsubscribe("active")
  #expect(activeObject.state == .disconnected)
  #expect(!active.isSubscribed)
}

@Test @SockudoActor
func liveObjectsCannotQueueSyncAfterRemoval() async throws {
  let client = try SockudoClient("key", options: .init(cluster: "local", protocolVersion: 2))
  defer { client.disconnect() }
  let channel = client.subscribe("game")
  let object = channel.object
  let off = object.onStateChange { state in
    if state == .syncing {
      client.unsubscribe("game")
      _ = client.subscribe("game")
    }
  }
  defer { off() }
  await #expect(throws: SockudoError.connectionUnavailable) {
    _ = try await object.get()
  }
  #expect(object.state == .disconnected)
  #expect(client.channel(named: "game") !== channel)
}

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
