// Run from the built ably-js checkout, using its WebSocket dependency.
import assert from 'node:assert/strict';
import { createHash, createHmac } from 'node:crypto';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { on } from 'node:events';
import test from 'node:test';

const WebSocket = createRequire(join(process.cwd(), 'package.json'))('ws');
const sandbox = process.env.ABLY_LOCAL_SANDBOX_URL;
assert.match(sandbox, /^http:\/\/127\.0\.0\.1:\d+$/);

test('inband objects enforce metadata access and deliver full state or links', { timeout: 15000 }, async t => {
  const provision = await fetch(sandbox + '/apps', {
    method: 'POST',
    body: JSON.stringify({ keys: [
      {},
      { capability: { '*': ['subscribe'] } },
      { capability: { '*': ['subscribe', 'channel-metadata'] } },
    ] }),
  });
  assert.equal(provision.status, 201);
  const { port, keys, appId } = await provision.json();
  t.after(() => fetch(sandbox + '/apps/' + appId, { method: 'DELETE' }));

  async function attach(index, mode, action = 11) {
    const key = encodeURIComponent(keys[index].keyStr);
    const ws = new WebSocket(`ws://127.0.0.1:${port}/?key=${key}&v=3&format=json`);
    t.after(() => ws.terminate());
    const events = on(ws, 'message', { signal: t.signal });
    async function next() {
      const { value: [data] } = await events.next();
      return JSON.parse(data);
    }
    assert.equal((await next()).action, 4);
    ws.send(JSON.stringify({ action: 10, channel: 'game', params: { objects: mode } }));
    assert.equal((await next()).action, action);
    return async () => {
      const message = await next();
      assert.equal(message.action, 15);
      assert.equal(message.messages[0].name, '[meta]objects');
      return message.messages[0].data;
    };
  }
  await attach(1, 'objects', 9);
  const snapshot = await attach(2, 'objects');
  const notify = await attach(2, 'notification');
  const initial = await snapshot();
  assert.equal(initial.object.objectId, 'root');
  assert.equal(initial.nextCursor, undefined);
  const endpoint = `http://127.0.0.1:${port}/channels/game/object`;
  const auth = index => ({ authorization: 'Basic ' + Buffer.from(keys[index].keyStr).toString('base64') });
  assert.equal((await fetch(endpoint, { headers: auth(1) })).status, 403);
  const write = await fetch(endpoint, {
    method: 'POST',
    headers: { ...auth(0), 'content-type': 'application/json' },
    body: JSON.stringify({ path: 'score', counterCreate: { count: 4 } }),
  });
  assert.equal(write.status, 200);
  assert.deepEqual(await notify(), { link: '/channels/game/object' });
  const first = await snapshot();
  const last = await snapshot();
  assert.equal(first.nextCursor, last.object.objectId);
  assert.equal(first.syncId, last.syncId);
  assert.notEqual(first.syncId, initial.syncId);
  assert.equal(last.nextCursor, undefined);
  assert.equal((first.object.counter || last.object.counter).count, 4);
});

test('object policy applies to both WebSocket codecs before committing a batch', { timeout: 15000 }, async t => {
  const provision = await fetch(sandbox + '/apps', {
    method: 'POST',
    body: JSON.stringify({ sockudoObjectLimits: true }),
  });
  assert.equal(provision.status, 201);
  const { port, keys, appId } = await provision.json();
  t.after(() => fetch(sandbox + '/apps/' + appId, { method: 'DELETE' }));
  const key = keys[0].keyStr;
  const msgpack = createRequire(join(process.cwd(), 'package.json'))('@ably/msgpack-js');
  for (const format of ['json', 'msgpack']) {
    const encode = format === 'json' ? JSON.stringify : msgpack.encode;
    const decode = format === 'json' ? JSON.parse : msgpack.decode;
    const ws = new WebSocket(`ws://127.0.0.1:${port}/?key=${encodeURIComponent(key)}&v=3&format=${format}`);
    t.after(() => ws.terminate());
    const events = on(ws, 'message', { signal: t.signal });
    async function next() {
      const { value: [data] } = await events.next();
      return decode(data);
    }
    const connected = await next();
    assert.equal(connected.connectionDetails.objectsGCGracePeriod, 37000);
    const channel = 'limit-' + format;
    ws.send(encode({ action: 10, channel, flags: 1 << 25 })); // OBJECT_PUBLISH only
    assert.equal((await next()).action, 11);
    const set = (key, string) => ({
      operation: { action: 1, objectId: 'root', mapSet: { key, value: { string } } },
    });
    const first = set('first', 'x'.repeat(500));
    const second = set('second', 'y'.repeat(500));
    ws.send(encode({ action: 19, channel, msgSerial: 0, state: [first, second] }));
    const rejected = await next();
    assert.equal(rejected.action, 2);
    assert.equal(rejected.msgSerial, 0);
    assert.equal(rejected.error.statusCode, 413);
    assert.equal(rejected.error.code, 40009);

    ws.send(encode({ action: 19, channel, msgSerial: 1, state: [set('accepted', 'yes')] }));
    assert.equal((await next()).action, 1);
    const response = await fetch(`http://127.0.0.1:${port}/channels/${channel}/object`, {
      headers: { authorization: 'Basic ' + Buffer.from(key).toString('base64') },
    });
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), { accepted: 'yes' });
  }
});

for (const format of ['json', 'msgpack']) {
  test(`REST object quotas cover batches, aliases and object IDs (${format})`, { timeout: 15000 }, async t => {
    const provision = await fetch(sandbox + '/apps', {
      method: 'POST',
      body: JSON.stringify({ sockudoObjectRateLimits: true }),
    });
    assert.equal(provision.status, 201);
    const { port, keys, appId } = await provision.json();
    t.after(() => fetch(sandbox + '/apps/' + appId, { method: 'DELETE' }));
    const msgpack = createRequire(join(process.cwd(), 'package.json'))('@ably/msgpack-js');
    const encode = format === 'json' ? JSON.stringify : msgpack.encode;
    const endpoint = `http://127.0.0.1:${port}/channels/game/`;
    const headers = {
      authorization: 'Basic ' + Buffer.from(keys[0].keyStr).toString('base64'),
      'content-type': 'application/' + format,
      accept: 'application/json',
    };
    const post = (path, ops) => fetch(endpoint + path, { method: 'POST', headers, body: encode(ops) });
    async function signedNative(method, operation) {
      const body = JSON.stringify(operation);
      const path = `/apps/${appId}/channels/game/object`;
      const query = new URLSearchParams({
        auth_key: keys[0].keyName,
        auth_timestamp: String(Math.floor(Date.now() / 1000)),
        auth_version: '1.0',
      });
      if (body) query.set('body_md5', createHash('md5').update(body).digest('hex'));
      const signature = createHmac('sha256', keys[0].keySecret)
        .update([method, path, query.toString()].join('\n')).digest('hex');
      query.set('auth_signature', signature);
      return fetch(`http://127.0.0.1:${port}${path}?${query}`, {
        method, body, headers: { 'content-type': 'application/json' },
      });
    }
    async function denied(response) {
      assert.equal(response.status, 429);
      assert.ok(Number(response.headers.get('retry-after')) >= 1);
      assert.equal((await response.json()).error.code, 42900);
    }
    const create = { path: 'score', counterCreate: { count: 1 } };
    const increment = { path: 'score', counterInc: { number: 2 } };
    await denied(await post('objects', [create, increment, increment]));
    assert.equal((await post('object', [create, increment])).status, 200);
    await denied(await post('objects', increment));
    assert.equal((await signedNative('POST', increment)).status, 429);
    const read = await fetch(endpoint + 'object/root', { headers });
    assert.equal(read.status, 200);
    assert.deepEqual(await read.json(), { score: 3 });
    await denied(await fetch(endpoint + 'objects', { headers }));
    assert.equal((await signedNative('GET')).status, 429);
    const head = await fetch(endpoint + 'object', { method: 'HEAD', headers });
    assert.equal(head.status, 429);
    assert.ok(Number(head.headers.get('retry-after')) >= 1);
  });
}

test('REST rejects a graph too deep for a fresh sync without committing the batch', { timeout: 15000 }, async t => {
  const provision = await fetch(sandbox + '/apps', { method: 'POST', body: '{}' });
  assert.equal(provision.status, 201);
  const { port, keys, appId } = await provision.json();
  t.after(() => fetch(sandbox + '/apps/' + appId, { method: 'DELETE' }));
  const endpoint = `http://127.0.0.1:${port}/channels/depth/object`;
  const headers = {
    authorization: 'Basic ' + Buffer.from(keys[0].keyStr).toString('base64'),
    'content-type': 'application/json',
  };
  const publish = batch => fetch(endpoint, { method: 'POST', headers, body: JSON.stringify(batch) });
  const maps = Array.from({ length: 32 }, (_, i) => ({
    path: Array(i + 1).fill('child').join('.'),
    mapCreate: {},
    id: 'depth-' + i,
  }));
  assert.equal((await publish(maps)).status, 413);
  assert.deepEqual(await (await fetch(endpoint, { headers })).json(), {});
  assert.equal((await publish(maps.slice(0, -1))).status, 200);
  const snapshot = await fetch(endpoint, { headers });
  assert.equal(snapshot.status, 200);
  let current = await snapshot.json();
  for (let depth = 1; depth < 32; depth++) current = current.child;
  assert.deepEqual(current, {});
});
