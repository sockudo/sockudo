import 'dart:convert';
import 'dart:io';
import 'package:flutter_test/flutter_test.dart';
import 'package:sockudo_flutter/sockudo_flutter.dart';
import 'package:sockudo_flutter/src/support.dart';

void main() {
  for (final pending in [false, true]) {
    test(
      'unsubscribe interrupts LiveObjects attachment (pending=$pending)',
      () async {
        final client = SockudoClient(
          'key',
          const SockudoOptions(cluster: 'local', protocolVersion: 2),
        );
        addTearDown(client.close);
        final channel = client.subscribe('game')..subscriptionPending = pending;
        final object = channel.object;
        final sync = expectLater(
          object.get().timeout(const Duration(seconds: 1)),
          throwsA(isA<SockudoException>()),
        );
        client.unsubscribe('game');
        expect(object.state, ObjectSyncState.disconnected);
        await sync;
        await expectLater(
          object.get().timeout(const Duration(seconds: 1)),
          throwsA(isA<SockudoException>()),
        );
        client.disconnect();
        expect(client.channel('game'), isNull);
      },
    );
  }

  test('LiveObjects requires V2', () async {
    final client = SockudoClient(
      'key',
      const SockudoOptions(cluster: 'local', protocolVersion: 1),
    );
    final channel = client.subscribe('game');
    expect(channel.object, same(channel.object));
    await expectLater(channel.object.get(), throwsA(isA<SockudoException>()));
  });

  test('synchronizes and waits for the acknowledged snapshot', () async {
    final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    addTearDown(() => server.close(force: true));
    final client = SockudoClient(
      'key',
      SockudoOptions(
        cluster: 'local',
        forceTls: false,
        protocolVersion: 2,
        enabledTransports: const [SockudoTransport.ws],
        wsHost: '127.0.0.1',
        wsPort: server.port,
      ),
    );
    addTearDown(client.close);
    final channel = client.subscribe('game');
    client.connect();
    final ready = channel.object.get();
    final socket = await WebSocketTransformer.upgrade(await server.first);
    addTearDown(() => socket.close());
    void send(String name, Map data) => socket.add(
      jsonEncode({'channel': 'game', 'event': name, 'data': data}),
    );
    socket.listen((raw) {
      final frame = jsonDecode(raw as String);
      final data = frame['data'];
      switch (frame['event']) {
        case 'sockudo:subscribe':
          send('sockudo_internal:subscription_succeeded', {});
        case 'sockudo:object_sync':
          expect(data['delta'], true);
          send('sockudo:object_sync', {
            'requestId': data['requestId'],
            'serial': 1,
            'value': {
              'map': {'entries': {}},
            },
          });
        case 'sockudo:object':
          expect(data['operations'], [
            {
              'path': 'score',
              'counterCreate': {'count': 5},
            },
          ]);
          send('sockudo:object_ack', {
            'requestId': data['requestId'],
            'serial': 2,
          });
          send('sockudo:object', {
            'serial': 2,
            'baseSerial': 1,
            'deleted': ['old'],
            'patch': [
              {
                'op': 'add',
                'path': '/map/entries/score',
                'value': {
                  'data': {
                    'counter': {
                      'data': {'number': 5},
                    },
                  },
                },
              },
              {
                'op': 'add',
                'path': '/map/entries/a~1~0',
                'value': {
                  'data': {'boolean': true},
                },
              },
            ],
          });
      }
    });
    send('sockudo:connection_established', {'socket_id': '1.1'});
    final root = await ready;
    final score = root.get('score');
    final updates = <Object?>[];
    final off = score.subscribe((path) => updates.add(path.value()));
    final deletion = channel.object.deletions.first;
    await root.set('score', const LiveCounter(5));
    expect(await deletion, 'old');
    expect(channel.object.state, ObjectSyncState.synced);
    expect(updates, [5]);
    expect(root.compact(), {'score': 5, 'a/~': true});
    off();
    client.unsubscribe('game');
    expect(channel.object.state, ObjectSyncState.disconnected);
    expect(root.compact(), isNull);
    client.subscribe('game');
    await expectLater(
      score.increment().timeout(const Duration(seconds: 1)),
      throwsA(isA<SockudoException>()),
    );
  });
}
