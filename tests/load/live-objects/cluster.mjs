import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createConnection, createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { createAppDefinition, renderConfig } from '../../ably-compat/upstream-sandbox.mjs';

export const app = createAppDefinition({});
const host = '127.0.0.1';
const redis = Number(process.env.SOCKUDO_TEST_REDIS_PORT ?? 6379);
assert(Number.isInteger(redis) && redis > 0 && redis <= 65535);
const binary = resolve(process.env.SOCKUDO_BIN ?? 'target/release/sockudo');
const template = readFileSync(new URL('../../../config/config.toml', import.meta.url), 'utf8');

export async function until(description, check, timeout = 15_000) {
  const end = performance.now() + timeout;
  do {
    if (await check()) return;
    await sleep(25);
  } while (performance.now() < end);
  throw new Error('Timed out waiting for ' + description);
}

async function listen(server) {
  server.listen(0, host);
  await once(server, 'listening');
  return server.address().port;
}

// Only the observer's cache goes through the relay. The other processes keep
// their direct connections, and no existing Redis client is disconnected.
async function relay() {
  const clients = new Set();
  let partitioned = false;
  const server = createServer(client => {
    if (partitioned) return client.destroy();
    const upstream = createConnection({ port: redis, host });
    clients.add(client);
    function close() {
      clients.delete(client);
      upstream.destroy();
      client.destroy();
    }
    for (const stream of [client, upstream]) {
      stream.on('error', close);
      stream.on('close', close);
    }
    client.pipe(upstream).pipe(client);
  });
  const port = await listen(server);
  function partition() {
    partitioned = true;
    for (const client of clients) client.destroy();
  }
  return {
    port,
    partition,
    restore() {
      partitioned = false;
    },
    close() {
      partition();
      server.close();
    },
  };
}

export async function withCluster(run) {
  const directory = mkdtempSync(join(tmpdir(), 'sockudo-live-objects-'));
  const children = new Set();
  const link = await relay();
  const cleanup = () => {
    for (const child of children) child.kill('SIGKILL');
    link.close();
    rmSync(directory, { recursive: true, force: true });
  };
  const interrupt = () => process.exit(130);
  process.once('exit', cleanup);
  process.once('SIGINT', interrupt);
  process.once('SIGTERM', interrupt);
  async function start(cachePort = redis) {
    const probe = createServer();
    const port = await listen(probe);
    await new Promise(done => probe.close(done));
    const config = join(directory, port + '.toml');
    const text = renderConfig(template, port, app).replace(
      /\[cache\]\s*driver = "memory"/,
      `[cache]
driver = "redis"
[cache.redis]
prefix = "${app.appId}:"
url_override = "redis://127.0.0.1:${cachePort}/"`,
    );
    assert(text.includes('[cache.redis]'));
    writeFileSync(config, text, { mode: 0o600 });
    const child = spawn(binary, ['--config', config], {
      cwd: directory,
      env: {
        PATH: process.env.PATH,
        TOKIO_WORKER_THREADS: '2',
        DATABASE_REDIS_PORT: String(redis),
        ADAPTER_DRIVER: 'redis',
        AI_TRANSPORT_ENABLED: 'false',
        ANNOTATIONS_ENABLED: 'false',
        HISTORY_ENABLED: 'false',
        LIVE_OBJECTS_ORPHAN_GRACE_SECONDS: '1',
        VERSIONED_MESSAGES_ENABLED: 'false',
        PRESENCE_HISTORY_ENABLED: 'false',
        ADAPTER_FALLBACK_TO_LOCAL: 'false',
      },
      stdio: 'ignore',
    });
    children.add(child);
    child.once('exit', () => children.delete(child));
    await once(child, 'spawn');
    const base = `http://${host}:${port}`;
    await until('Sockudo startup', async () => {
      assert(
        children.has(child),
        'Sockudo stopped before readiness. Check the build features and local Redis port.',
      );
      try {
        const response = await fetch(base + '/time', { signal: AbortSignal.timeout(1000) });
        await response.body?.cancel();
        return response.ok;
      } catch {
        return false;
      }
    });
    return {
      base,
      pause() {
        assert(child.kill('SIGSTOP'));
      },
      resume() {
        assert(child.kill('SIGCONT'));
      },
      async crash() {
        assert(child.kill('SIGKILL'));
        await once(child, 'exit');
      },
    };
  }
  try {
    const a = await start();
    const b = await start();
    const c = await start(link.port);
    await run({ a, b, c, start, link });
  } finally {
    process.off('SIGINT', interrupt);
    process.off('SIGTERM', interrupt);
    process.off('exit', cleanup);
    cleanup();
  }
}
