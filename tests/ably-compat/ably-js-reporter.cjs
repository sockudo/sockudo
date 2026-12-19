'use strict';

const { writeFileSync } = require('node:fs');
const { channel } = require('node:diagnostics_channel');
const { relative, resolve } = require('node:path');
const UpstreamReporter = require(resolve('packages/core-impl/test/support/mocha_reporter.js'));

// Keep upstream's console and JUnit output. Collect structured results directly
// from Mocha so that SDK logs and test output cannot be mistaken for results.
module.exports = class CompatibilityReporter extends UpstreamReporter {
  constructor(runner, options) {
    super(runner, options);
    const results = [];
    // Attribute fallback failures to the actual local HTTP response, without
    // recording headers, credentials, request URLs, or message contents.
    const responses = channel('http.client.response.finish');
    let cometStatus;
    const record = ({ request, response }) => {
      if (
        request.host === '127.0.0.1' &&
        request.path?.startsWith('/comet/connect?') &&
        (cometStatus === undefined || cometStatus === 404)
      ) {
        // A later retry must never hide an unexpected response.
        cometStatus = response.statusCode;
      }
    };
    responses.subscribe(record);
    runner.on('test', () => {
      cometStatus = undefined;
    });
    for (const state of ['pass', 'pending', 'fail']) {
      runner.on(state, (test, error) => {
        results.push({
          state,
          type: test.type,
          title: test.fullTitle(),
          file: test.file && relative(process.cwd(), test.file),
          uncaught: Boolean(error?.uncaught),
          cometStatus,
          timedOut: error?.code === 'ERR_MOCHA_TIMEOUT',
          cometDisconnected:
            error?.message === 'connection state for transports comet should be failed, not disconnected',
        });
      });
    }
    runner.once('end', () => {
      responses.unsubscribe(record);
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
