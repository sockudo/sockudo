import assert from 'node:assert/strict';
import { app, until } from './cluster.mjs';
import { checkAll, request, workers } from './workload.mjs';

const channel = 'game';
const increment = id => ({ id, path: 'score', counterInc: { number: 1 } });
const counter = value => value.map.entries.score.data.counter.data.number;

// This fixture only edits map entries and counter values, never array indexes.
function applyPatch(value, changes) {
  for (const { op, path, value: replacement } of changes) {
    assert.match(op, /^(add|replace|remove)$/);
    if (!path) {
      assert.notEqual(op, 'remove');
      value = replacement;
      continue;
    }
    assert(path.startsWith('/'));
    const parts = path
      .slice(1)
      .split('/')
      .map(s => s.replaceAll('~1', '/').replaceAll('~0', '~'));
    const key = parts.pop();
    let target = value;
    for (const part of parts) {
      assert(Object.hasOwn(target, part));
      target = target[part];
    }
    if (op !== 'add') assert(Object.hasOwn(target, key));
    if (op === 'remove') delete target[key];
    else
      Object.defineProperty(target, key, {
        value: replacement,
        configurable: true,
        writable: true,
        enumerable: true,
      });
  }
  return value;
}

function watch(node, mode) {
  const ably = mode === 'ably';
  const suffix = ably
    ? '/?v=3&format=json&key=' + encodeURIComponent(app.primaryKey)
    : '/app/' + app.responseKeys[0].keyName + '?protocol=2&format=json&client=load&version=1.0';
  const ws = new WebSocket(node.base.replace('http:', 'ws:') + suffix);
  const send = payload => ws.send(JSON.stringify(payload));
  const result = { syncs: 0, patches: 0, events: 0, serial: 0, score: -1 };
  let syncing,
    error,
    partitioned = false;
  ws.onmessage = event => {
    try {
      const m = JSON.parse(event.data);
      if (ably) {
        if (m.action === 9 && partitioned) {
          assert.equal(m.error.code, 90003);
          result.closed = true;
          return;
        }
        assert.notEqual(m.action, 9, 'Ably object subscription rejected');
        if (m.action === 4) send({ action: 10, channel, flags: 1 << 24 });
        if (m.action === 20) {
          syncing ??= {};
          for (const { object } of m.state) {
            if (object.counter) syncing.score = object.counter.count;
            if (object.objectId === 'root') syncing.root = true;
          }
          if (m.channelSerial.endsWith(':')) {
            assert(syncing.root && Number.isInteger(syncing.score));
            assert(syncing.score >= result.score);
            result.score = syncing.score;
            result.syncs++;
            syncing = undefined;
          }
        }
        if (m.action === 19) {
          assert.equal(syncing, undefined);
          for (const { operation } of m.state) {
            if (operation.action === 5) result.deleted = operation.objectId;
            if (operation.counterInc) result.score += operation.counterInc.number;
          }
          result.events++;
        }
        return;
      }

      if (m.event === 'sockudo:connection_established') {
        send({ event: 'sockudo:subscribe', data: { channel } });
      } else if (m.event === 'sockudo_internal:subscription_succeeded') {
        send({
          event: 'sockudo:object_sync',
          channel,
          data: { requestId: 'snapshot', delta: mode === 'delta' },
        });
      } else if (m.event === 'sockudo:object_sync' || m.event === 'sockudo:object') {
        const data = typeof m.data === 'string' ? JSON.parse(m.data) : m.data;
        assert(data.serial > result.serial, 'native serial must advance');
        if (data.patch) {
          assert.equal(mode, 'delta');
          assert.equal(data.baseSerial, result.serial);
          result.value = applyPatch(result.value, data.patch);
          result.patches++;
        } else {
          result.value = data.value;
          result.syncs++;
        }
        if (data.deleted) [result.deleted] = data.deleted;
        if (data.detached) result.detached = data.detached;
        result.serial = data.serial;
        result.score = counter(result.value);
      } else if (m.event?.includes('error') || m.event === 'sockudo:object_ack') {
        assert.fail('Unexpected ' + m.event);
      }
    } catch (e) {
      error ??= e;
    }
  };
  ws.onerror = () => {
    if (!partitioned) error ??= new Error(mode + ' WebSocket transport failed');
  };
  ws.onclose = () => {
    if (!partitioned) error ??= new Error(mode + ' subscriber closed prematurely');
    result.closed = true;
  };
  result.expectDisconnect = () => {
    partitioned = true;
  };
  result.disconnected = async () => {
    await until(
      mode + ' to disconnect after a partition',
      () => {
        if (error) throw error;
        return result.closed;
      },
      40_000,
    );
    assert.equal(result.score, 51);
  };
  result.wait = async score => {
    await until(
      mode + ' to reach ' + score,
      () => {
        if (error) throw error;
        assert.notEqual(ws.readyState, WebSocket.CLOSED, mode + ' subscriber closed prematurely');
        assert(result.score <= score, mode + ' observed an extra increment');
        return result.score === score;
      },
      40_000,
    );
  };
  result.close = () => ws.close();
  return result;
}

export async function chaos({ a, b, c, start, link }) {
  // Padding makes a single-leaf delta cheaper than a full snapshot.
  const began = performance.now();
  function mark(phase) {
    console.error(`${phase} at ${Math.round(performance.now() - began)} ms`);
  }
  const pad = 'z'.repeat(2048);
  await request(a, channel, true, [
    { path: 'score', counterCreate: { count: 0 } },
    { mapSet: { key: 'pad', value: { string: pad } } },
  ]);
  const full = watch(c, 'full');
  const delta = watch(c, 'delta');
  const ably = watch(c, 'ably');
  async function converged(score) {
    await Promise.all([full.wait(score), delta.wait(score), ably.wait(score)]);
    assert.deepEqual(delta.value, full.value);
    assert.equal(delta.serial, full.serial);
    mark('Observers reached ' + score);
  }
  await converged(0);

  // The failed second operation must roll back the increment and its receipt.
  const first = increment('first');
  await request(a, channel, true, [first, { path: 'missing', counterInc: { number: 1 } }], 404);
  await checkAll([a, b, c], channel, { score: 0, pad });
  await request(b, channel, false, [first, { mapSet: { key: 'team~/name', value: { string: 'blue' } } }]);
  await converged(1);
  assert(Object.hasOwn(delta.value.map.entries, 'team~/name'));
  await request(a, channel, true, [increment('second'), { mapRemove: { key: 'team~/name' } }]);
  await converged(2);
  assert(!Object.hasOwn(delta.value.map.entries, 'team~/name'));
  assert.equal(delta.patches, 2, 'expected serial-checked map and counter patches');

  // Suspend one entire process long enough to overflow its 32-record replay tail.
  const initialSyncs = ably.syncs;
  c.pause();
  try {
    await workers(48, 4, i => request(i % 2 ? a : b, channel, i % 2 === 0, increment('paused-' + i)));
  } finally {
    c.resume();
  }
  await converged(50);
  assert.equal(delta.syncs, 2, 'delta clients need a fresh snapshot after a replay gap');
  assert(ably.syncs > initialSyncs, 'a lost replay prefix requires a complete Ably sync');
  const events = ably.events;
  const final = increment('before-crash');
  const ack = await request(a, channel, false, final);
  await a.crash();
  await converged(51);
  assert.equal(delta.patches, 3, 'patches must resume from the new snapshot');
  assert(ably.events > events, 'Ably must resume operations after sync');
  const restarted = await start();
  assert.deepEqual((await request(restarted, channel, true, final)).serials, ack.serials);
  await checkAll([b, c, restarted], channel, { score: 51, pad });

  // Partition only C's cache link. Neither HTTP API can acknowledge a private copy.
  const previous = [full, delta, ably];
  for (const observer of previous) observer.expectDisconnect();
  mark('Partitioning observer');
  link.partition();
  try {
    await Promise.all(
      [true, false].map(native => request(c, channel, native, increment('partition-' + native), 503)),
    );
    await request(b, channel, true, increment('available'));
    await checkAll([b, restarted], channel, { score: 52, pad });
    await Promise.all(previous.map(observer => observer.disconnected()));
    for (const observer of previous) observer.close();
  } finally {
    link.restore();
    mark('Restoring connectivity');
  }
  await until(
    'cache reconnection',
    async () => {
      const current = await request(c, channel, true, undefined, null);
      if (current === null) return false;
      assert.deepEqual(current, { score: 52, pad });
      return true;
    },
    45_000,
  );
  mark('Reconnecting subscribers');
  const fresh = [watch(c, 'full'), watch(c, 'delta'), watch(c, 'ably')];
  await Promise.all(fresh.map(observer => observer.wait(52)));
  await request(restarted, channel, false, increment('after-reconnect'));
  await Promise.all(fresh.map(observer => observer.wait(53)));
  assert.equal(fresh[1].patches, 1);
  assert.deepEqual(fresh[0].value, fresh[1].value);
  await checkAll([b, c, restarted], channel, { score: 53, pad });
  // No reads or writes after unlinking. The observer timer must collect the
  // detached instance and notify both protocols without an external sweep.
  const created = await request(b, channel, true, { path: 'scratch', mapCreate: {} });
  const [id] = created.objectIds;
  await until('scratch map to arrive', () => fresh[1].value.map.entries.scratch?.data.objectId === id);
  await request(restarted, channel, false, { mapRemove: { key: 'scratch' } });
  await until('detached map to be pinned', () => fresh[1].detached?.[id]?.objectId === id);
  await until('native and Ably collection events', () =>
    fresh[1].deleted === id && fresh[2].deleted === id && !fresh[1].detached?.[id],
  );
  await Promise.all(fresh.map(observer => observer.wait(53)));
  await checkAll([b, c, restarted], channel, { score: 53, pad });
  mark('Orphan collected across both protocols');
  for (const observer of fresh) observer.close();
  return { score: 53, ablySyncs: ably.syncs, nativeSnapshots: full.syncs, deltaPatches: delta.patches };
}
