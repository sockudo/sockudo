import assert from 'node:assert/strict';
import { channel } from 'node:diagnostics_channel';
import { EventEmitter } from 'node:events';
import test from 'node:test';
import { monitorComet } from './ably-js-comet.cjs';
import { evaluate } from './run-ably-js.mjs';

const file = 'packages/core-impl/test/realtime/liveobjects.test.js';
const pass = {
  file,
  title: 'realtime/liveobjects sync with web_socket binary protocol',
  type: 'test',
  state: 'pass',
};
const comet = {
  ...pass,
  title: 'realtime/liveobjects sync with comet text protocol',
  state: 'fail',
  timedOut: true,
  cometStatus: 404,
};

function run(results, lane = 'node') {
  const failures = results.filter(({ state }) => state === 'fail').length;
  return evaluate(lane, { results, total: results.length, failures }, failures, [file]);
}

test('the default lane retains and reports explicitly named Comet failures', () => {
  const summary = run([pass, comet, { ...pass, state: 'pending' }]);
  assert.equal(summary.blocking, 0);
  assert.equal(summary.failures, 1);
  assert.equal(summary.pending, 1);
  assert.deepEqual(summary.diagnostic, [comet]);
});

test('WebSocket, REST, mixed and unexpected failures always block', () => {
  for (const blocking of [
    { ...pass, state: 'fail' },
    { ...comet, title: 'realtime/liveobjects sync with binary protocol' },
    { ...comet, title: 'realtime/init node_transports' },
    { ...comet, title: 'realtime/transports should retry comet with websocket' },
    { ...comet, file: 'packages/core-impl/test/rest/liveobjects.test.js' },
    { ...comet, cometStatus: undefined },
    { ...comet, cometStatus: 500 },
    { ...comet, timedOut: false },
    { ...comet, uncaught: true },
  ]) {
    assert.equal(run([pass, comet, blocking]).blocking, 1);
  }
  for (const lane of ['websocket', 'liveobjects']) assert.equal(run([pass, comet], lane).blocking, 1);
});

test('Comet must run, and hook failures cannot be classified as unsupported', () => {
  assert.throws(() => run([pass]));
  assert.throws(() => run([pass, { ...comet, state: 'pending' }]));
  assert.throws(() => run([pass, comet, { ...comet, type: 'hook' }]));
});

test('only known Comet fallback failures with a matching HTTP 404 are diagnostic', () => {
  for (const [suite, name, symptom] of [
    ['failure', 'invalid_cred_failure', 'cometDisconnected'],
    ['failure', 'break_transport', 'timedOut'],
    ['transports', 'no_ws_connectivity', 'timedOut'],
    ['transports', 'ws_rejected_immediately', 'timedOut'],
  ]) {
    const fallback = {
      ...comet,
      file: `packages/core-impl/test/realtime/${suite}.test.js`,
      title: `realtime/${suite} ${name}`,
      cometStatus: 404,
      [symptom]: true,
    };
    assert.equal(run([pass, comet, fallback]).blocking, 0);
    assert.equal(run([pass, comet, { ...fallback, cometStatus: 500 }]).blocking, 1);
    assert.equal(run([pass, comet, { ...fallback, [symptom]: false }]).blocking, 1);
    assert.equal(run([pass, comet, { ...fallback, title: fallback.title + '_new' }]).blocking, 1);
    assert.equal(run([pass, fallback], 'websocket').blocking, 1);
  }
});

test('missing files, empty runs, incomplete output and unexpected exits fail closed', () => {
  const report = { results: [pass], failures: 0, total: 1 };
  assert.throws(() => run([], 'websocket'));
  assert.throws(() => evaluate('websocket', report, 0, [file, 'missing.test.js']));
  assert.throws(() => evaluate('websocket', { ...report, total: 2 }, 0, [file]));
  assert.throws(() => evaluate('websocket', report, 1, [file]));
  assert.throws(() => evaluate('websocket', { ...report, failures: 1 }, 1, [file]));
});

function probe(t) {
  const runner = new EventEmitter();
  const status = monitorComet(runner);
  t.after(() => runner.emit('end'));
  return {
    start({ file, title }, limit = 60_000) {
      const deadlines = [];
      const current = {
        file,
        type: 'test',
        fullTitle: () => title,
        timeout(ms) {
          if (ms === undefined) return limit;
          deadlines.push(ms);
        },
      };
      runner.emit('test', current);
      return { deadlines, status: () => status(current), end: () => runner.emit('test end', current) };
    },
    request(path = '/comet/connect?test', host = '127.0.0.1') {
      const request = { host, path };
      channel('http.client.request.start').publish({ request });
      return (statusCode) =>
        channel('http.client.response.finish').publish({ request, response: { statusCode } });
    },
  };
}

test('only the first local Comet 404 shortens a known wait, without hiding later errors', (t) => {
  const { start, request } = probe(t);
  const current = start(comet);
  request('/time')(404);
  request('/comet/connect?test', 'example.org')(404);
  assert.equal(current.status(), undefined);
  assert.deepEqual(current.deadlines, []);
  request()(404);
  request()(404);
  assert.equal(current.status(), 404);
  assert.deepEqual(current.deadlines, [1000]);
  request()(500);
  request()(404);
  assert.equal(current.status(), 500);
  assert.deepEqual(current.deadlines, [1000]);
});

test('late responses cannot change the next test or mask a server error', (t) => {
  const { start, request } = probe(t);
  const first = start(comet);
  const late = request();
  first.end();
  const next = start(comet);
  late(404);
  assert.equal(next.status(), undefined);
  request()(503);
  request()(404);
  assert.equal(next.status(), 503);
  assert.deepEqual(next.deadlines, []);
});

test('keep normal deadlines outside confirmed Comet timeout cases', (t) => {
  const { start, request } = probe(t);
  for (const [test, limit] of [
    [pass],
    [{ ...comet, file: 'packages/core-impl/test/rest/liveobjects.test.js' }],
    [
      {
        file: 'packages/core-impl/test/realtime/failure.test.js',
        title: 'realtime/failure invalid_cred_failure',
      },
    ],
    [
      {
        file: 'packages/core-impl/test/realtime/transports.test.js',
        title: 'realtime/transports no_ws_connectivity_new',
      },
    ],
    [comet, 200],
    [comet, 0],
  ]) {
    const current = start(test, limit);
    request()(404);
    assert.deepEqual(current.deadlines, []);
    current.end();
  }
  const fallback = start({
    file: 'packages/core-impl/test/realtime/transports.test.js',
    title: 'realtime/transports no_ws_connectivity',
  });
  request()(404);
  assert.deepEqual(fallback.deadlines, [1000]);
});
