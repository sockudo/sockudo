'use strict';

const { channel } = require('node:diagnostics_channel');
const { relative } = require('node:path');

const graceMs = 1000;
const root = 'packages/core-impl/test/realtime/';

function explicitComet(test) {
  return (
    test.type === 'test' &&
    !test.uncaught &&
    test.file?.startsWith(root) &&
    (/ with comet (binary|text) protocol$/.test(test.title) ||
      /^realtime\/failure (disconnected|channel)_backoff_comet$/.test(test.title))
  );
}

function requiresCometFallback(test) {
  return (
    (test.file === root + 'failure.test.js' && test.title === 'realtime/failure break_transport') ||
    (test.file === root + 'transports.test.js' &&
      ['realtime/transports no_ws_connectivity', 'realtime/transports ws_rejected_immediately'].includes(
        test.title,
      ))
  );
}

function identify(test) {
  return {
    type: test.type,
    title: test.fullTitle(),
    file: test.file && relative(process.cwd(), test.file),
  };
}

// A delayed response from an earlier test must never change this test's
// deadline or classify its failure. Keep no URLs, credentials or payloads.
function monitorComet(runner) {
  const starts = channel('http.client.request.start');
  const finishes = channel('http.client.response.finish');
  let active;
  let requests;
  let status;
  function track({ request }) {
    if (active && request.host === '127.0.0.1' && request.path?.startsWith('/comet/connect?')) {
      requests.add(request);
    }
  }
  function record({ request, response }) {
    if (!active || !requests.has(request)) return;
    // Never let a retry mask an unexpected response or restart the timer.
    if (status !== undefined && status !== 404) return;
    const first = status === undefined;
    status = response.statusCode;
    if (!first || status !== 404) return;
    const test = identify(active);
    if ((explicitComet(test) || requiresCometFallback(test)) && active.timeout() > graceMs) {
      active.timeout(graceMs);
    }
  }
  starts.subscribe(track);
  finishes.subscribe(record);
  runner.on('test', (test) => {
    active = test;
    requests = new WeakSet();
    status = undefined;
  });
  runner.on('test end', () => {
    active = undefined;
  });
  runner.once('end', () => {
    starts.unsubscribe(track);
    finishes.unsubscribe(record);
  });
  return (test) => (active === test ? status : undefined);
}

function unsupportedComet(test) {
  if (test.type !== 'test' || test.uncaught || test.cometStatus !== 404) return false;
  if (test.file === root + 'failure.test.js' && test.title === 'realtime/failure invalid_cred_failure') {
    return test.cometDisconnected;
  }
  return test.timedOut && (explicitComet(test) || requiresCometFallback(test));
}

module.exports = { explicitComet, identify, monitorComet, unsupportedComet };
