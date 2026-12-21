import Foundation

private typealias Fields = [String: Any]

public struct LiveMap {
  let entries: [String: Any]
  public init(_ entries: [String: Any] = [:]) { self.entries = entries }
}

public struct LiveCounter {
  let count: Double
  public init(_ count: Double = 0) { self.count = count }
}

private func pathString(_ keys: [String]) -> String {
  keys.map {
    $0.replacingOccurrences(of: "\\", with: "\\\\").replacingOccurrences(of: ".", with: "\\.")
      .replacingOccurrences(of: "*", with: "\\*")
  }.joined(separator: ".")
}

@SockudoActor public final class BatchContext {
  private let keys: [String]
  private let add: (Fields) -> Void

  init(_ keys: [String], add: @escaping ([String: Any]) -> Void) {
    self.keys = keys
    self.add = add
  }

  public func get(_ key: String) -> BatchContext { BatchContext(keys + [key], add: add) }

  private func write(_ kind: String, _ body: Fields) {
    var operation: Fields = keys.isEmpty ? ["objectId": "root"] : ["path": pathString(keys)]
    operation[kind] = body
    add(operation)
  }

  public func set(_ key: String, _ value: Any) throws {
    let data: Fields
    switch value {
    case let counter as LiveCounter:
      get(key).write("counterCreate", ["count": counter.count])
      return
    case let map as LiveMap:
      let child = get(key)
      child.write("mapCreate", ["semantics": 0])
      for (key, value) in map.entries { try child.set(key, value) }
      return
    case let bytes as Data: data = ["bytes": bytes.base64EncodedString()]
    case let text as String: data = ["string": text]
    case let number as NSNumber:
      data = CFGetTypeID(number) == CFBooleanGetTypeID() ? ["boolean": number] : ["number": number]
    default:
      guard JSONSerialization.isValidJSONObject(value) else {
        throw SockudoError.invalidOptions("Unsupported LiveObjects value")
      }
      data = [
        "json": String(decoding: try JSONSerialization.data(withJSONObject: value), as: UTF8.self)
      ]
    }
    write("mapSet", ["key": key, "value": data])
  }

  public func remove(_ key: String) { write("mapRemove", ["key": key]) }
  public func increment(_ amount: Double = 1) { write("counterInc", ["number": amount]) }
  public func decrement(_ amount: Double = 1) { increment(-amount) }
}

@SockudoActor public final class PathObject {
  private let owner: RealtimeObject
  private let keys: [String]

  init(_ owner: RealtimeObject, keys: [String] = []) {
    self.owner = owner
    self.keys = keys
  }

  public func path() -> String { pathString(keys) }
  public func get(_ key: String) -> PathObject { PathObject(owner, keys: keys + [key]) }

  private func entries(_ node: Fields?) -> [String: Fields]? {
    (node?["map"] as? Fields)?["entries"] as? [String: Fields]
  }

  private func resolve(_ root: Fields?) -> Fields? {
    keys.reduce(root) { node, key in entries(node)?[key]?["data"] as? Fields }
  }

  private func compact(_ node: Fields?) -> Any? {
    if let entries = entries(node) {
      return entries.compactMapValues { compact($0["data"] as? Fields) }
    }
    if let bytes = node?["bytes"] as? String { return Data(base64Encoded: bytes) }
    if let json = node?["json"] as? String {
      return try? JSONSerialization.jsonObject(with: Data(json.utf8))
    }
    if let counter = node?["counter"] as? Fields { return (counter["data"] as? Fields)?["number"] }
    return node?["string"] ?? node?["boolean"] ?? node?["number"]
  }

  public func compact() -> Any? { compact(resolve(owner.root)) }
  public func value() -> Any? {
    let node = resolve(owner.root)
    return entries(node) == nil ? compact(node) : nil
  }
  public func size() -> Int? { entries(resolve(owner.root))?.count }

  public func subscribe(_ callback: @escaping @SockudoActor (PathObject) -> Void)
    -> @SockudoActor () -> Void
  {
    let id = UUID()
    owner.listeners[id] = { [self] previous in
      let before = resolve(previous) as NSDictionary?
      let current = resolve(owner.root) as NSDictionary?
      if before != current { callback(self) }
    }
    return { [weak owner] in owner?.listeners[id] = nil }
  }

  public func batch(_ write: (BatchContext) throws -> Void) async throws {
    var ops = [Fields]()
    try write(BatchContext(keys) { ops.append($0) })
    if !ops.isEmpty { try await owner.publish(ops) }
  }

  public func set(_ key: String, _ value: Any) async throws {
    try await batch { try $0.set(key, value) }
  }
  public func remove(_ key: String) async throws { try await batch { $0.remove(key) } }
  public func increment(_ amount: Double = 1) async throws {
    try await batch { $0.increment(amount) }
  }
  public func decrement(_ amount: Double = 1) async throws { try await increment(-amount) }
}

// swiftlint:disable:next cyclomatic_complexity
func applyObjectPatch(_ root: [String: Any], _ edits: [[String: Any]]) -> [String: Any]? {
  var next = root
  for edit in edits {
    guard let path = edit["path"] as? String, path.first == "/" else { return nil }
    var keys = path.dropFirst().split(separator: "/", omittingEmptySubsequences: false).map {
      $0.replacingOccurrences(of: "~1", with: "/").replacingOccurrences(of: "~0", with: "~")
    }
    guard let key = keys.popLast() else { return nil }
    var parents: [(Fields, String)] = []
    var node = next
    for segment in keys {
      guard let child = node[segment] as? Fields else { return nil }
      parents.append((node, segment))
      node = child
    }
    switch edit["op"] as? String {
    case "remove":
      guard node.removeValue(forKey: key) != nil else { return nil }
    case "add", "replace":
      guard let value = edit["value"], edit["op"] as? String == "add" || node[key] != nil else {
        return nil
      }
      node[key] = value
    default: return nil
    }
    while let (parent, segment) = parents.popLast() {
      var updated = parent
      updated[segment] = node
      node = updated
    }
    next = node
  }
  guard (next["map"] as? Fields)?["entries"] is Fields else { return nil }
  return next
}

public enum ObjectSyncState: Sendable { case initialized, syncing, synced, disconnected }

@SockudoActor public final class RealtimeObject {
  private weak var channel: Channel?
  private weak var client: SockudoClient?
  fileprivate var root: Fields?
  fileprivate var listeners: [UUID: (Fields?) -> Void] = [:]
  private var serial: UInt64?
  private var syncing: Task<Void, Error>?
  public private(set) var state: ObjectSyncState = .initialized {
    didSet { if oldValue != state { for callback in states.values { callback(state) } } }
  }
  private var states: [UUID: (ObjectSyncState) -> Void] = [:]
  private var deletions: [UUID: (String) -> Void] = [:]

  public func onStateChange(_ callback: @escaping @SockudoActor (ObjectSyncState) -> Void)
    -> @SockudoActor () -> Void
  {
    let id = UUID()
    states[id] = callback
    return { [weak self] in self?.states[id] = nil }
  }

  public func onDeleted(_ callback: @escaping @SockudoActor (String) -> Void)
    -> @SockudoActor () -> Void
  {
    let id = UUID()
    deletions[id] = callback
    return { [weak self] in self?.deletions[id] = nil }
  }
  private var pending: [String: CheckedContinuation<Void, Error>] = [:]
  private var waiting: [String: UInt64] = [:]
  private var queue: [String: Fields] = [:]

  init(_ channel: Channel) {
    self.channel = channel
    self.client = channel.client
    channel.bind("sockudo:object") { [weak self] data, _ in self?.update(data as? Fields) }
    channel.bind("sockudo:object_sync") { [weak self] data, _ in
      self?.update(data as? Fields)
      self?.receive(data as? Fields)
    }
    channel.bind("sockudo:object_ack") { [weak self] data, _ in self?.receive(data as? Fields) }
    channel.bind("sockudo:subscription_succeeded") { [weak self] _, _ in self?.attach() }
  }

  private func attach() {
    if serial != nil {
      serial = nil
      root = nil
      recover()
    }
    for (id, body) in queue { send(id, body) }
    queue.removeAll()
  }

  private func recover() {
    guard state != .syncing else { return }
    state = .syncing
    Task {
      do { _ = try await get() } catch {
        channel?.dispatcher.emit("sockudo:object_error", data: error)
      }
    }
  }

  func disconnect() {
    root = nil
    state = .disconnected
    for id in pending.keys { finish(id, SockudoError.connectionUnavailable) }
  }

  private func update(_ frame: Fields?) {
    guard let channel, channel.isSubscribed, client?.channel(named: channel.name) === channel else {
      return
    }
    guard let next = (frame?["serial"] as? NSNumber)?.uint64Value, serial == nil || next > serial!
    else { return }
    let before = root
    if let patch = frame?["patch"] as? [Fields] {
      guard let before, (frame?["baseSerial"] as? NSNumber)?.uint64Value == serial,
        let value = applyObjectPatch(before, patch)
      else {
        recover()
        return
      }
      root = value
    } else if let value = frame?["value"] as? Fields {
      root = value
    } else {
      return
    }
    serial = next
    state = .synced
    for id in frame?["deleted"] as? [String] ?? [] where id != "root" {
      for callback in deletions.values { callback(id) }
    }
    for (id, serial) in waiting where serial <= next { finish(id) }
    for callback in listeners.values { callback(before) }
  }

  private func receive(_ frame: Fields?) {
    guard let id = frame?["requestId"] as? String, pending[id] != nil else { return }
    if let error = frame?["error"] as? Fields {
      finish(
        id, SockudoError.messageParseError(error["message"] as? String ?? "Object request failed"))
    } else if let serial, let next = (frame?["serial"] as? NSNumber)?.uint64Value, next > serial {
      waiting[id] = next
    } else {
      finish(id)
    }
  }

  private func finish(_ id: String, _ error: Error? = nil) {
    waiting[id] = nil
    queue[id] = nil
    guard let continuation = pending.removeValue(forKey: id) else { return }
    if let error { continuation.resume(throwing: error) } else { continuation.resume() }
  }

  private func send(_ id: String, _ body: Fields) {
    do {
      guard let channel,
        try channel.client.sendEvent(
          name: body["operations"] == nil ? "sockudo:object_sync" : "sockudo:object", data: body,
          channel: channel.name)
      else { throw SockudoError.connectionUnavailable }
    } catch { finish(id, error) }
  }

  private func request(_ operations: [Fields]?) async throws {
    // A scheduled sync may run after unsubscribe or replacement by a new channel of the same name.
    guard let channel, let client, client.channel(named: channel.name) === channel else {
      throw SockudoError.connectionUnavailable
    }
    guard client.config.protocolVersion == 2, !(channel is EncryptedChannel)
    else {
      throw SockudoError.unsupportedFeature(
        "LiveObjects requires an unencrypted Protocol V2 channel")
    }
    guard pending.count < 256 else { throw SockudoError.connectionUnavailable }
    let id = UUID().uuidString
    var body: Fields = ["requestId": id]
    if let operations { body["operations"] = operations } else { body["delta"] = true }
    let timeout = Task {
      try await Task.sleep(nanoseconds: 15_000_000_000)
      finish(id, URLError(.timedOut))
    }
    defer { timeout.cancel() }
    try await withTaskCancellationHandler {
      try await withCheckedThrowingContinuation { continuation in
        pending[id] = continuation
        if channel.isSubscribed { send(id, body) } else { queue[id] = body }
      }
    } onCancel: {
      Task { @SockudoActor in self.finish(id, CancellationError()) }
    }
  }

  public func get() async throws -> PathObject {
    if let syncing {
      try await syncing.value
    } else if root == nil || state != .synced {
      state = .syncing
      let task = Task { try await request(nil) }
      syncing = task
      defer {
        syncing = nil
        if state == .syncing { state = .disconnected }
      }
      try await withTaskCancellationHandler {
        try await task.value
      } onCancel: {
        task.cancel()
      }
      guard root != nil else {
        throw SockudoError.messageParseError("Invalid object sync response")
      }
      state = .synced
    }
    return PathObject(self)
  }
  public func publish(_ operations: [[String: Any]]) async throws { try await request(operations) }
}
