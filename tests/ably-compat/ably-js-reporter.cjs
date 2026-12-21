'use strict';

const { writeFileSync } = require('node:fs');
const { resolve } = require('node:path');
const { identify, monitorComet } = require('./ably-js-comet.cjs');
const UpstreamReporter = require(resolve('packages/core-impl/test/support/mocha_reporter.js'));

// Keep upstream's console and JUnit output. Collect structured results directly
// from Mocha so that SDK logs and test output cannot be mistaken for results.
module.exports = class CompatibilityReporter extends UpstreamReporter {
  constructor(runner, options) {
    super(runner, options);
    const results = [];
    const cometStatus = process.env.SOCKUDO_ABLY_JS_LANE === 'node' ? monitorComet(runner) : null;
    for (const state of ['pass', 'pending', 'fail']) {
      runner.on(state, (test, error) => {
        results.push({
          state,
          ...identify(test),
          uncaught: Boolean(error?.uncaught),
          cometStatus: cometStatus?.(test),
          durationMs: test.duration,
          timedOut: error?.code === 'ERR_MOCHA_TIMEOUT',
          cometDisconnected:
            error?.message === 'connection state for transports comet should be failed, not disconnected',
        });
      });
    }
    runner.once('end', () => {
      writeFileSync(
        process.env.SOCKUDO_ABLY_JS_REPORT,
        JSON.stringify({
          total: runner.total,
          failures: runner.failures,
          results,
        }),
        { flag: 'wx' },
      );
    });
  }
};
