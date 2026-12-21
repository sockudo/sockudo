part of 'client.dart';

class LiveMap {
  const LiveMap([this.entries = const {}]);
  final Map<String, Object> entries;
}

class LiveCounter {
  const LiveCounter([this.count = 0]);
  final num count;
}

String _objectPath(List<String> keys) => keys
    .map(
      (k) => k
          .replaceAll('\\', r'\\')
          .replaceAll('.', r'\.')
          .replaceAll('*', r'\*'),
    )
    .join('.');

Map<String, Object> _objectLeaf(Object value) => switch (value) {
  Uint8List bytes => {'bytes': base64Encode(bytes)},
  bool b => {'boolean': b},
  String s => {'string': s},
  num n => {'number': n},
  _ => {'json': jsonEncode(value)},
};

Object? _compactObject(dynamic node) {
  if (node == null) return null;
  final entries = node['map']?['entries'];
  if (entries is Map) {
    return {
      for (final e in entries.entries)
        e.key.toString(): _compactObject(e.value['data']),
    };
  }
  if (node['bytes'] != null) return base64Decode(node['bytes']);
  if (node['json'] != null) return jsonDecode(node['json']);
  return node['counter']?['data']?['number'] ??
      node['number'] ??
      node['string'] ??
      node['boolean'];
}

class BatchContext {
  BatchContext._(this._keys, this._ops);
  final List<String> _keys;
  final List<Map<String, Object>> _ops;

  BatchContext get(String key) => BatchContext._([..._keys, key], _ops);
  void _add(String action, Map<String, Object> data) {
    _ops.add({
      if (_keys.isEmpty) 'objectId': 'root' else 'path': _objectPath(_keys),
      action: data,
    });
  }

  void set(String key, Object value) {
    final child = get(key);
    if (value is LiveMap) {
      child._add('mapCreate', {'semantics': 0});
      value.entries.forEach(child.set);
    } else if (value is LiveCounter) {
      child._add('counterCreate', {'count': value.count});
    } else {
      _add('mapSet', {'key': key, 'value': _objectLeaf(value)});
    }
  }

  void remove(String key) => _add('mapRemove', {'key': key});
  void increment([num amount = 1]) => _add('counterInc', {'number': amount});
  void decrement([num amount = 1]) => increment(-amount);
}

class PathObject {
  PathObject._(this._owner, this._keys);
  final RealtimeObject _owner;
  final List<String> _keys;

  String path() => _objectPath(_keys);
  PathObject get(String key) => PathObject._(_owner, [..._keys, key]);

  dynamic _resolve(dynamic root) {
    for (final key in _keys) {
      root = root?['map']?['entries']?[key]?['data'];
    }
    return root;
  }

  Object? compact() => _compactObject(_resolve(_owner._root));
  Object? value() {
    final node = _resolve(_owner._root);
    return node?['map'] == null ? _compactObject(node) : null;
  }

  int? size() => _resolve(_owner._root)?['map']?['entries']?.length;

  void Function() subscribe(void Function(PathObject) callback) {
    void changed(dynamic previous) {
      final before = _resolve(previous);
      final current = _resolve(_owner._root);
      if (!identical(before, current) &&
          jsonEncode(before) != jsonEncode(current)) {
        callback(this);
      }
    }

    _owner._listeners.add(changed);
    return () => _owner._listeners.remove(changed);
  }

  Future<void> batch(void Function(BatchContext) write) async {
    final ops = <Map<String, Object>>[];
    write(BatchContext._(_keys, ops));
    if (ops.isNotEmpty) await _owner.publish(ops);
  }

  Future<void> set(String key, Object value) => batch((b) => b.set(key, value));
  Future<void> remove(String key) => batch((b) => b.remove(key));
  Future<void> increment([num amount = 1]) => batch((b) => b.increment(amount));
  Future<void> decrement([num amount = 1]) => increment(-amount);
}

Map? _objectPatch(Map root, List patch) {
  final next = Map.of(root);
  final copies = Set<Map>.identity();
  for (final change in patch) {
    if (change is! Map) return null;
    final path = change['path'];
    if (path is! String || !path.startsWith('/')) return null;
    final keys = path
        .substring(1)
        .split('/')
        .map((k) => k.replaceAll('~1', '/').replaceAll('~0', '~'))
        .toList();
    final key = keys.removeLast();
    var parent = next;
    for (final k in keys) {
      final child = parent[k];
      if (child is! Map) return null;
      if (!copies.contains(child)) {
        parent[k] = Map.of(child);
        copies.add(parent[k]);
      }
      parent = parent[k];
    }
    final op = change['op'];
    if (op == 'remove') {
      if (!parent.containsKey(key)) return null;
      parent.remove(key);
    } else if (op == 'add' || op == 'replace' && parent.containsKey(key)) {
      if (!change.containsKey('value')) return null;
      parent[key] = change['value'];
    } else {
      return null;
    }
  }
  return next['map'] is Map && next['map']['entries'] is Map ? next : null;
}

enum ObjectSyncState { initialized, syncing, synced, disconnected }

class RealtimeObject {
  RealtimeObject._(this._channel) {
    _channel.bind('sockudo:object', (data, _) => _update(data));
    _channel.bind('sockudo:object_sync', (data, _) {
      _update(data);
      _receive(data);
    });
    _channel.bind('sockudo:object_ack', (data, _) => _receive(data));
    _channel.bind('sockudo:subscription_succeeded', (_, _) {
      if (!_attached.isCompleted) _attached.complete();
      if (_serial != null) {
        _root = null;
        _serial = null;
        unawaited(_resync());
      }
    });
  }

  final SockudoChannel _channel;
  final _listeners = <void Function(dynamic)>{};
  final _pending = <String, Completer<Map>>{};
  final _waiting = <String, Map>{};
  static const _timeout = Duration(seconds: 15);
  Completer<void> _attached = Completer<void>();
  Map? _root;
  BigInt? _serial;
  Future<void>? _sync;
  ObjectSyncState _state = ObjectSyncState.initialized;
  final _states = StreamController<ObjectSyncState>.broadcast();
  final _deleted = StreamController<String>.broadcast();

  ObjectSyncState get state => _state;
  Stream<ObjectSyncState> get stateChanges => _states.stream;
  Stream<String> get deletions => _deleted.stream;

  void _transition(ObjectSyncState next) {
    if (_state == next) return;
    _state = next;
    _states.add(next);
  }

  Future<void> _resync() async {
    try {
      await _synchronize();
    } catch (error) {
      _channel._dispatcher.emit('sockudo:object_error', error);
    }
  }

  void _disconnect() {
    _root = null;
    _transition(ObjectSyncState.disconnected);
    if (!_attached.isCompleted) _attached.complete();
    _attached = Completer<void>();
    for (final pending in _pending.values) {
      if (!pending.isCompleted) {
        pending.completeError(const SockudoException('Channel disconnected'));
      }
    }
  }

  void _update(Map frame) {
    if (!_channel.isSubscribed || _channel.subscriptionCancelled) return;
    final serial = BigInt.tryParse(frame['serial'].toString());
    if (serial == null) return;
    if (_serial != null && serial <= _serial!) return;
    final previous = _root;
    final patch = frame['patch'];
    if (patch is List) {
      final next =
          previous != null &&
              BigInt.tryParse(frame['baseSerial'].toString()) == _serial
          ? _objectPatch(previous, patch)
          : null;
      if (next == null) {
        if (_sync == null) unawaited(_resync());
        return;
      }
      _root = next;
    } else if (frame['value'] is Map) {
      _root = frame['value'];
    } else {
      return;
    }
    _serial = serial;
    _transition(ObjectSyncState.synced);
    if (frame['deleted'] is List) {
      for (final id in frame['deleted']) {
        if (id is String && id != 'root') _deleted.add(id);
      }
    }
    for (final ack in _waiting.values.toList()) {
      _receive(ack);
    }
    for (final listener in _listeners.toList()) {
      listener(previous);
    }
  }

  void _receive(Map data) {
    final id = data['requestId'];
    final pending = _pending[id];
    if (pending == null || pending.isCompleted) return;
    if (data['error'] != null) {
      pending.completeError(SockudoException(data['error']['message']));
    } else if (_serial != null &&
        data['serial'] != null &&
        BigInt.parse(data['serial'].toString()) > _serial!) {
      _waiting[id] = data;
    } else {
      pending.complete(data);
    }
  }

  void _checkCurrent() {
    if (_channel.subscriptionCancelled ||
        !identical(_channel.client.channel(_channel.name), _channel)) {
      throw const SockudoException('Channel disconnected');
    }
  }

  Future<Map> _request(List<Map<String, Object>>? ops) async {
    if (_channel.client.options.protocolVersion != 2 ||
        _channel is EncryptedChannel) {
      throw const SockudoException(
        'LiveObjects requires an unencrypted Protocol V2 channel',
      );
    }
    _checkCurrent();
    if (!_channel.isSubscribed) {
      final attached = _attached;
      await attached.future.timeout(_timeout);
      if (attached != _attached || !_channel.isSubscribed) {
        throw const SockudoException('Channel disconnected');
      }
    }
    if (_pending.length >= 256) {
      throw const SockudoException('Too many pending object requests');
    }
    final id = (++_nextGeneratedMessageId).toString();
    final pending = _pending[id] = Completer<Map>();
    try {
      final sent = _channel.client._sendEvent(
        ops == null ? 'sockudo:object_sync' : 'sockudo:object',
        {'requestId': id, 'operations': ?ops, if (ops == null) 'delta': true},
        _channel.name,
      );
      if (!sent) throw const SockudoException('Object request was not sent');
      return await pending.future.timeout(_timeout);
    } finally {
      _pending.remove(id);
      _waiting.remove(id);
    }
  }

  Future<void> _synchronize() => _sync ??= _fetch();

  Future<void> _fetch() async {
    _transition(ObjectSyncState.syncing);
    try {
      await _request(null);
      if (_root == null) {
        throw const SockudoException('Invalid object sync response');
      }
      _transition(ObjectSyncState.synced);
    } finally {
      _sync = null;
      if (state == ObjectSyncState.syncing) {
        _transition(ObjectSyncState.disconnected);
      }
    }
  }

  Future<PathObject> get() async {
    _checkCurrent();
    if (_root == null || _sync != null || state != ObjectSyncState.synced) {
      await _synchronize();
    }
    return PathObject._(this, []);
  }

  Future<Map> publish(List<Map<String, Object>> operations) =>
      _request(operations);
}
