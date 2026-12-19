import { cpus } from 'node:os';
import { withCluster } from './cluster.mjs';
import { measure } from './workload.mjs';
import { chaos } from './chaos.mjs';

const profile = process.argv[2] ?? 'smoke';
const workloads = {
  smoke: [
    [1, 128, 16],
    [16, 48, 32],
    [2, 48, 4, 12],
  ],
  stress: [
    [1, 384, 24],
    [32, 192, 64],
    [4, 96, 12, 12],
  ],
};
if (!Object.hasOwn(workloads, profile)) throw new Error('Expected the smoke or stress profile');

await withCluster(async cluster => {
  const { a, b, c } = cluster;
  const results = [];
  for (const [channels, rounds, concurrency, fields] of workloads[profile]) {
    const sample = await measure([a, b, c], channels, rounds, concurrency, fields);
    console.error(`${channels} channel(s): ${sample.batchesPerSecond} batches/s, ${sample.retries} retries`);
    results.push(sample);
  }
  const recovery = await chaos(cluster);
  const runtime = { node: process.version, os: process.platform, arch: process.arch, cpu: cpus()[0]?.model };
  console.log(JSON.stringify({ profile, runtime, processes: 3, results, recovery }, null, 2));
});
