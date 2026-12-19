import { spawnSync } from 'node:child_process';
import { appendFileSync, mkdtempSync, readFileSync, readdirSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = 'packages/core-impl/test';
const local = (file) => fileURLToPath(new URL(file, import.meta.url));

function explicitComet(test) {
  return (
    test.type === 'test' &&
    !test.uncaught &&
    test.file?.startsWith(root + '/realtime/') &&
    (/ with comet (binary|text) protocol$/.test(test.title) ||
      /^realtime\/failure (disconnected|channel)_backoff_comet$/.test(test.title))
  );
}

// Four upstream tests also require a working Comet connection without
// naming it in their title. Require the exact failure mode and a real 404
// from Sockudo's missing Comet endpoint. Assertions still fail the lane.
function missingFallback(test) {
  if (test.uncaught || test.cometStatus !== 404) return false;
  if (test.file === root + '/realtime/failure.test.js') {
    if (test.title === 'realtime/failure invalid_cred_failure') return test.cometDisconnected;
    return test.title === 'realtime/failure break_transport' && test.timedOut;
  }
  return (
    test.file === root + '/realtime/transports.test.js' &&
    test.timedOut &&
    ['realtime/transports no_ws_connectivity', 'realtime/transports ws_rejected_immediately'].includes(
      test.title,
    )
  );
}

export function evaluate(lane, report, status, files) {
  const { total, failures, results } = report;
  if (
    !Number.isSafeInteger(total) ||
    total < 1 ||
    !Array.isArray(results) ||
    results.length !== total ||
    !results.some((test) => test.state === 'pass') ||
    results.some(
      (test) => test.type !== 'test' || !test.title || !['pass', 'fail', 'pending'].includes(test.state),
    )
  ) {
    throw new Error('Empty, incomplete or invalid Mocha run, or failed harness hook');
  }
  const failed = results.filter((test) => test.state === 'fail');
  if (failures !== failed.length || status !== Math.min(failures, 255)) {
    throw new Error('Mocha process status and recorded failures disagree');
  }
  const covered = new Set(results.map((test) => test.file));
  for (const file of files) {
    // Upstream declares this suite only when multiple transports are enabled.
    if (lane === 'websocket' && file === root + '/realtime/transports.test.js') continue;
    if (!covered.has(file)) throw new Error('Missing upstream test coverage for ' + file);
  }
  const comet = lane === 'node' ? results.filter(explicitComet) : [];
  if (lane === 'node' && !comet.some((test) => test.state !== 'pending')) {
    throw new Error('No explicit Comet tests executed in the default transport suite');
  }
  const diagnostic = failed.filter(
    (test) =>
      lane === 'node' && ((comet.includes(test) && test.cometStatus === 404) || missingFallback(test)),
  );
  const blocking = failed.length - diagnostic.length;
  const pending = results.filter((test) => test.state === 'pending').length;
  return { total, pending, failures, blocking, diagnostic, comet: comet.length };
}

function run(lane) {
  if (!['node', 'websocket', 'liveobjects'].includes(lane)) throw new Error('Unknown Ably JS lane');
  const focused = lane === 'liveobjects';
  const required = ['rest', 'realtime'].map((suite) => `${root}/${suite}/liveobjects.test.js`);
  if (!focused) {
    for (const name of [
      'rest/init',
      'rest/fallbacks',
      'realtime/init',
      'realtime/connectivity',
      'realtime/transports',
      'realtime/failure',
    ]) {
      required.push(`${root}/${name}.test.js`);
    }
  }
  for (const file of required) {
    if (!statSync(file).size) throw new Error('Empty upstream test file ' + file);
  }
  const files = focused
    ? required
    : ['rest', 'realtime', 'unit'].flatMap((suite) => {
        const dir = join(root, suite);
        const tests = readdirSync(dir).filter((file) => file.endsWith('.test.js'));
        if (!tests.length) throw new Error('No tests in ' + dir);
        return tests.map((file) => join(dir, file));
      });
  const dir = process.env.RUNNER_TEMP || mkdtempSync(join(tmpdir(), 'ably-js-'));
  const report = join(dir, 'ably-js-report.json');
  const env = { ...process.env, SOCKUDO_ABLY_JS_REPORT: report };
  if (lane === 'node') delete env.ABLY_TEST_TRANSPORTS;
  else env.ABLY_TEST_TRANSPORTS = 'web_socket';
  const child = spawnSync(
    process.execPath,
    [
      resolve('node_modules/mocha/bin/mocha'),
      '--exit',
      '--file',
      local('ably-js-local-fixtures.cjs'),
      '--reporter',
      local('ably-js-reporter.cjs'),
      ...(focused ? required : []),
    ],
    { env, stdio: 'inherit' },
  );
  if (child.error) throw child.error;
  if (child.signal) throw new Error('Mocha terminated by ' + child.signal);
  const summary = evaluate(lane, JSON.parse(readFileSync(report, 'utf8')), child.status, files);
  const { total, pending, failures, blocking, diagnostic, comet } = summary;
  const lines = [
    `### Ably JS ${lane}`,
    `${total - pending - failures} passed, ${pending} pending, ${failures} failed, ${blocking} blocking.`,
  ];
  if (lane === 'node') {
    lines.push(
      `Discovered ${comet} explicit Comet tests. Recorded ${diagnostic.length} unsupported Comet or fallback failures.`,
    );
    for (const test of diagnostic) lines.push('- ' + test.title);
  }
  console.log(lines.join('\n'));
  if (process.env.GITHUB_STEP_SUMMARY)
    appendFileSync(process.env.GITHUB_STEP_SUMMARY, lines.join('\n') + '\n');
  if (diagnostic.length)
    console.warn('::warning::Unsupported Comet cases failed. See the Node results and raw report.');
  if (blocking) process.exitCode = 1;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) run(process.argv[2]);
