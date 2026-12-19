// Run from the built ably-js checkout, using its WebSocket dependency.
import assert from 'node:assert/strict';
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
