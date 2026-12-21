'use strict';

// Mocha --file, loaded after the SDK's test/support/modules_helper.js.
// SDK code, assertions and test discovery stay upstream. The Node reporter
// bounds waits only after a confirmed missing Comet endpoint.
const { createRequire } = require('node:module');
const { createServer, connect } = require('node:net');
const { once } = require('node:events');
const { join } = require('node:path');
const upstream = createRequire(join(process.cwd(), 'package.json'));
const { WebSocketServer } = upstream('ws');

define(['globals', 'test/common/modules/client_module'], function (globals, clients) {
  const sandbox = new URL(globals.localSandboxURL);
  if (sandbox.hostname !== '127.0.0.1') throw new Error('Expected the loopback sandbox');
  const transports = globals.testTransports;
  const { AblyHttp, AblyRealtime } = clients;
  const sockets = new Set();
  const blackhole = createServer(track);
  const probe = new WebSocketServer({ noServer: true });
  const listener = require('node:http').createServer();
  listener.on('upgrade', (req, socket, head) => {
    probe.handleUpgrade(req, socket, head, (ws) => ws.close());
  });

  function track(socket) {
    sockets.add(socket);
    socket.on('error', () => socket.destroy());
    socket.on('close', () => sockets.delete(socket));
    return socket;
  }

  // The connectivity tests deliberately set a 1 ms slow-transport timer.
  // Delay only the initial TCP handshake path to the real Sockudo instance.
  // A separate local WS listener handles the SDK's network availability probe.
  let appPort;
  const slow = createServer((socket) => {
    track(socket);
    const port = appPort;
    const timer = setTimeout(() => {
      const app = track(connect(port, '127.0.0.1'));
      socket.on('close', () => app.destroy());
      app.on('close', () => socket.destroy());
      socket.pipe(app).pipe(socket);
    }, 40);
    socket.on('close', () => clearTimeout(timer));
  });

  before(async function () {
    for (const server of [blackhole, listener, slow]) {
      server.listen(0, '127.0.0.1');
      await once(server, 'listening');
    }
  });

  // The connectivity suite also constructs a standalone HTTP requester.
  // Route probes at dispatch so the SDK still parses the original scheme
  // and query, sends a real request and interprets the response itself.
  let restoreProbe;
  beforeEach(function () {
    // The initialization suite inspects all transports compiled into Node.
    // Keep ABLY_TEST_TRANSPORTS active for transport-specific integration tests.
    const test = this.currentTest;
    const suite = test.titlePath()[0];
    if (suite === 'realtime/init') globals.testTransports = null;
    if (suite !== 'realtime/connectivity') return;

    const { _HttpRequester: HttpRequester } = clients.Ably.DefaultPubSubRealtimeClient;
    const platformHttp = Object.getPrototypeOf(new HttpRequester().platformHttp);
    const doUri = platformHttp.doUri;
    restoreProbe = () => {
      platformHttp.doUri = doUri;
    };
    platformHttp.doUri = function (method, uri, ...args) {
      if (uri === 'https://echo.ably.io/respondwith') {
        uri = new URL('/respondwith', sandbox).href;
      } else if (uri === 'https://echo.ably.io') {
        uri = new URL('/missing', sandbox).href;
      } else if (uri === 'https://internet-up.ably-realtime.com/is-the-internet-up.txt') {
        uri = new URL('/is-the-internet-up.txt', sandbox).href;
      } else if (uri === 'https://sandbox.realtime.ably-nonprod.net/time') {
        uri = `http://127.0.0.1:${test.helper.getTestApp().port}/time`;
      }
      return doUri.call(this, method, uri, ...args);
    };
  });
  afterEach(function () {
    globals.testTransports = transports;
    restoreProbe?.();
    restoreProbe = undefined;
  });

  clients.AblyHttp = function (helper, options) {
    if (!['http/init', 'http/fallbacks'].includes(helper.context.suite?.[0])) {
      return AblyHttp(helper, options);
    }
    const app = helper.getTestApp();
    const settings = clients.ablyClientOptions(helper, options);
    // Let the SDK choose its own scheme and ports unless the test supplied
    // them. Preserve the logical host seen by the fallback-order assertions.
    for (const key of ['port', 'tlsPort', 'tls']) {
      if (!(key in (options || {}))) delete settings[key];
    }
    settings.endpoint = options?.endpoint ?? globals.endpoint;
    const client = new clients.Ably.DefaultPubSubHttpClient(settings);
    const request = client.httpRequester.doUri.bind(client.httpRequester);
    client.httpRequester.doUri = function (method, uri, ...args) {
      const url = new URL(uri);
      if (url.hostname === 'sandbox.realtime.ably-nonprod.net') {
        url.protocol = 'http:';
        url.hostname = '127.0.0.1';
        url.port = app.port;
      } else if (url.hostname === helper.unroutableHost) {
        // Use the real request timeout even on hosts that immediately reject
        // unroutable traffic. This local socket accepts bytes and never replies.
        url.hostname = '127.0.0.1';
        url.port = blackhole.address().port;
      } else {
        throw new Error('Unexpected HTTP initialization or fallback destination');
      }
      return request(method, url.href, ...args);
    };
    return client;
  };

  clients.AblyRealtime = function (helper, options) {
    if (helper.context.suite?.[0] === 'realtime/connectivity' && options?.webSocketSlowTimeout === 1) {
      appPort = helper.getTestApp().port;
      options = {
        wsConnectivityCheckUrl: `ws://127.0.0.1:${listener.address().port}/`,
        ...options,
        port: slow.address().port,
      };
    }
    return AblyRealtime(helper, options);
  };

  after(function () {
    Object.assign(clients, { AblyHttp, AblyRealtime });
    for (const socket of sockets) socket.destroy();
    for (const ws of probe.clients) ws.terminate();
    for (const server of [blackhole, listener, slow, probe]) server.close();
  });
});
