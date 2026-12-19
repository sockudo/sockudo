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
      if (jsonEncode(_resolve(previous)) !=
          jsonEncode(_resolve(_owner._root))) {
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

  Future<void> _resync() async {
    try {
      await get();
    } catch (error) {
      _channel._dispatcher.emit('sockudo:object_error', error);
    }
  }

  void _disconnect() {
    _root = null;
    _attached = Completer<void>();
    for (final pending in _pending.values) {
      if (!pending.isCompleted) {
        pending.completeError(const SockudoException('Channel disconnected'));
      }
    }
  }

  void _update(Map frame) {
    final serial = BigInt.parse(frame['serial'].toString());
    if (_serial != null && serial <= _serial!) return;
    final previous = _root;
    _serial = serial;
    _root = frame['value'];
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

  Future<Map> _request(List<Map<String, Object>>? ops) async {
    if (_channel.client.options.protocolVersion != 2 ||
        _channel is EncryptedChannel) {
      throw const SockudoException(
        'LiveObjects requires an unencrypted Protocol V2 channel',
      );
    }
    if (!_channel.isSubscribed) await _attached.future.timeout(_timeout);
    if (_pending.length >= 256) {
      throw const SockudoException('Too many pending object requests');
    }
    final id = (++_nextGeneratedMessageId).toString();
    final pending = _pending[id] = Completer<Map>();
    try {
      final sent = _channel.client._sendEvent(
        ops == null ? 'sockudo:object_sync' : 'sockudo:object',
        {'requestId': id, 'operations': ?ops},
        _channel.name,
      );
      if (!sent) throw const SockudoException('Object request was not sent');
      return await pending.future.timeout(_timeout);
    } finally {
      _pending.remove(id);
      _waiting.remove(id);
    }
  }

  Future<PathObject> get() async {
    if (_root == null) await _request(null);
    return PathObject._(this, []);
  }

  Future<Map> publish(List<Map<String, Object>> operations) =>
      _request(operations);
}
