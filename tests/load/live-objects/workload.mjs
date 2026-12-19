import assert from 'node:assert/strict';
import { createHash, createHmac } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { app } from './cluster.mjs';

export async function request(node, channel, native, operations, expected = 200) {
  const method = operations ? 'POST' : 'GET';
  const body = JSON.stringify(operations);
  const headers = { 'content-type': 'application/json' };
  let path = '/channels/' + channel + '/object';
  if (native) {
    path = '/apps/' + app.appId + path;
    const { keyName, keySecret } = app.responseKeys[0];
    let query = `auth_key=${keyName}&auth_timestamp=${Math.floor(Date.now() / 1000)}&auth_version=1.0`;
    if (body) query += '&body_md5=' + createHash('md5').update(body).digest('hex');
    const signature = createHmac('sha256', keySecret).update([method, path, query].join('\n')).digest('hex');
    path += '?' + query + '&auth_signature=' + signature;
  } else {
    headers.authorization = 'Basic ' + Buffer.from(app.primaryKey).toString('base64');
  }
  const response = await fetch(node.base + path, {
    method,
    headers,
    body,
    signal: AbortSignal.timeout(45_000),
  });
  const result = await response.text();
  if (expected === null && response.status === 503) return null;
  assert.equal(response.status, expected ?? 200, (native ? 'Native ' : 'Ably ') + method + ' on ' + channel);
  return response.ok ? JSON.parse(result) : undefined;
}

export async function checkAll(nodes, channel, expected) {
  await Promise.all(
    nodes.flatMap(node =>
      [true, false].map(async native => {
        assert.deepEqual(await request(node, channel, native), expected);
      }),
    ),
  );
}

export async function workers(count, concurrency, operation) {
  let index = 0;
  await Promise.all(
    Array.from({ length: concurrency }, async () => {
      while (index < count) await operation(index++);
    }),
  );
}

export async function measure(nodes, channels, rounds, concurrency, fields = 0) {
  const count = channels * rounds;
  const name = i => `load-${channels}-${i % channels}`;
  const init = ['score', 'checksum'].map(path => ({ path, counterCreate: { count: 0 } }));
  const padding = Object.fromEntries(
    Array.from({ length: fields }, (_, i) => ['pad-' + i, 'x'.repeat(6144)]),
  );
  await workers(channels, concurrency, async i => {
    await request(nodes[0], name(i), true, init);
    for (const [key, string] of Object.entries(padding)) {
      await request(nodes[1], name(i), false, { mapSet: { key, value: { string } } });
    }
  });

  const durations = [];
  const receipts = new Set();
  let requests = 0,
    retries = 0,
    duplicates = 0;
  const started = performance.now();
  await workers(count, concurrency, async i => {
    const start = performance.now();
    const weight = Math.floor(i / channels) + 1;
    const batch = [
      { id: 's-' + i, path: 'score', counterInc: { number: 1 } },
      { id: 'c-' + i, path: 'checksum', counterInc: { number: weight } },
    ];
    async function send(offset) {
      // A server can return 503 when bounded CAS retries are exhausted.
      // Retry the same IDs on another process and count each attempt.
      for (let attempt = 0; attempt < 12; attempt++) {
        const route = (i % channels) + weight + offset + attempt;
        requests++;
        const ack = await request(nodes[route % nodes.length], name(i), route % 2 === 0, batch, null);
        if (ack) {
          assert.equal(ack.serials.length, 2);
          return ack.serials;
        }
        retries++;
        await sleep(Math.min(200, 5 * 2 ** attempt));
      }
      assert.fail('Client retry budget exhausted');
    }

    // Race a duplicate across protocols and nodes while the first write is outstanding.
    const duplicate = ((i % channels) + weight) % 8 === 0;
    const [serials, retry] = await Promise.all([send(0), duplicate ? send(1) : undefined]);
    durations.push(performance.now() - start);
    if (duplicate) {
      duplicates++;
      assert.deepEqual(retry, serials);
    }
    for (const serial of serials) {
      assert.equal(typeof serial, 'string');
      receipts.add(name(i) + '/' + serial);
    }
  });
  const elapsed = performance.now() - started;
  assert.equal(receipts.size, count * 2, 'distinct operations must have distinct per-channel receipts');
  const counters = { score: rounds, checksum: (rounds * (rounds + 1)) / 2 };
  const expected = { ...padding, ...counters };
  await workers(channels, 4, i => checkAll(nodes, name(i), expected));
  if (fields) {
    // Drop back below the checkpoint threshold after several replay-window rotations.
    const clear = Object.keys(padding).map(key => ({ mapRemove: { key } }));
    await workers(channels, 4, async i => {
      for (const op of clear) await request(nodes[1], name(i), true, op);
      await checkAll(nodes, name(i), counters);
    });
  }
  durations.sort((a, b) => a - b);
  const percentile = p => Number(durations[Math.ceil(p * count) - 1].toFixed(2));
  return {
    channels,
    concurrency,
    paddingKiB: fields * 6,
    batches: count,
    requests,
    duplicates,
    retries,
    durationMs: Math.round(elapsed),
    batchesPerSecond: Math.round((1000 * count) / elapsed),
    operationsPerSecond: Math.round((2000 * count) / elapsed),
    latencyMs: { p50: percentile(0.5), p95: percentile(0.95), p99: percentile(0.99), max: percentile(1) },
  };
}
