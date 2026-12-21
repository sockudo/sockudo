# Ably Compatibility Smoke And Demo Harness

This harness points the unmodified Ably JavaScript SDKs, and one stock
`@ably/ai-transport` smoke demo, at a local Sockudo server. Ably publishes two
SDK lines: the 2.x `ably` package and the 3.x `@ably/pubsub-device` and
`@ably/pubsub-server` packages. Both are covered; `@ably/ai-transport` 1.0
publishes on a channel from the 3.x packages, so the AI Transport demo builds
its clients with `createRealtimeClient` from `@ably/pubsub-server`.

Required local service:

```bash
PUSH_STORAGE_DRIVER=memory PUSH_QUEUE_DRIVER=memory PUSH_ALLOW_MEMORY_DRIVERS=true \
  cargo run -p sockudo --features "v2,ai-transport,ably-compat,redis,postgres,push" -- \
  --config config/config.toml
```

The push overrides are needed because the default config selects a `mysql` push
store. The default `config/config.toml` app credentials match the harness defaults:
`app-key:app-secret`. AI Transport channels must match `private-ai-`. The Ably
facade is not present unless the server is built with Cargo feature
`ably-compat`.

Environment variables:

| Variable | Default | Purpose |
| --- | --- | --- |
| `ABLY_KEY` | `app-key:app-secret` | Ably SDK key auth value. |
| `ABLY_ENDPOINT` | `127.0.0.1` | Sockudo host exposed through the Ably facade. |
| `ABLY_PORT` | `6001` | Sockudo HTTP/WebSocket port. |
| `ABLY_TLS` | `false` | Set `true` for TLS endpoints. |
| `ABLY_CLIENT_ID` | script-specific | Client identity stamped by the Ably SDK. |
| `ABLY_AGENT_CLIENT_ID` | unset | Agent identity for the stock AIT chat demo. |
| `ABLY_CHANNEL` | generated | Override the test/demo channel. |
| `ABLY_DEMO_PROMPT` | `Say hello from Sockudo AI Transport.` | Prompt text for the stock AIT chat demo. |
| `ABLY_PROTOCOL_RUN_ID` | timestamp | Stable suffix for protocol discovery channels and client IDs. |
| `ABLY_PROTOCOL_TIMEOUT_MS` | `15000` | Per-lane timeout for protocol discovery. |
| `ABLY_PROTOCOL_OUTPUT` | unset | Optional JSON output path for protocol discovery results. |
| `ABLY_PROTOCOL_STRICT` | `0` | Set `1` to fail when optional broader-protocol lanes fail. |
| `ABLY_BROWSER_ORIGIN_PORTS` | `4173,3001,5174` | Allowed localhost origin ports tried by the Chromium discovery lane. |

```bash
cd tests/ably-compat
npm ci
npm run smoke
npm run pubsub:v3
npm run multi-key
npm run protocol:discovery
npm run pubsub:chat
npm run ait:mutable
npm run ait:recovery
npm run ait:chat
```

Repository-level commands:

```bash
make ably-compat-test
make ably-protocol-discovery
make ably-ai-transport-test
make ably-ai-demo
```

`npm run smoke` verifies that the Ably SDK connects, attaches, subscribes,
publishes, receives the same message, reads history, and detaches.

`npm run pubsub:v3` does the same across the Ably 3.x clients: a
`@ably/pubsub-device` client and a `@ably/pubsub-server` realtime client exchange
messages on one channel, and a `@ably/pubsub-server` HTTP client publishes and
reads history.

`npm run multi-key` consumes the generated six-key conformance fixture. It
proves that a capability-scoped key can publish and enter presence while the
primary key observes the same live delivery, history, and presence state, and
that a subscribe-only key cannot publish. Generate the fixture by provisioning
the upstream `ably-common` test app through the local sandbox, which starts a
dedicated Sockudo for it (`test-app-setup.json` ships in an `ably-js` checkout
under `packages/core-impl/test/common/ably-common/test-resources/`):

```bash
node tests/ably-compat/upstream-sandbox.mjs --sockudo-bin target/debug/sockudo \
  --config config/config.toml --listen 127.0.0.1:9080 &
jq .post_apps <ably-js>/packages/core-impl/test/common/ably-common/test-resources/test-app-setup.json |
  curl -s -X POST -H 'content-type: application/json' --data @- \
    http://127.0.0.1:9080/apps > /tmp/ably-test-app.json
cd tests/ably-compat
ABLY_TEST_APP_FILE=/tmp/ably-test-app.json \
  ABLY_PORT="$(jq -r .port /tmp/ably-test-app.json)" npm run multi-key
```

`npm run protocol:discovery` probes a broader stock `ably` SDK surface and emits
a machine-readable scorecard. The required lane is the JSON Realtime Pub/Sub
baseline already covered by the compatibility claim. Optional lanes currently
cover REST time, REST publish/history in JSON and MsgPack, Realtime presence,
token requests, token capability enforcement, Realtime MsgPack Pub/Sub, and
Chromium browser Pub/Sub/history. Optional failures are reported as gaps unless
`ABLY_PROTOCOL_STRICT=1` is set.

`make ably-protocol-discovery` installs the Playwright Chromium browser before
running the discovery script. On minimal Linux CI images, install the Playwright
system dependencies first or run `npx playwright install --with-deps chromium`
in the job setup.

`npm run pubsub:chat` verifies plain Ably Pub/Sub chat behavior with two
separate stock Ably Realtime clients on a normal `chat:` channel. Alice publishes,
Bob receives, Bob replies, Alice receives, and history contains both messages.

`npm run demo:pubsub-chat` starts a browser chat demo at
`http://127.0.0.1:4173/`. Open it in two tabs with different client IDs to test
live chat over Sockudo's Ably-compatible Pub/Sub subset.

The mutable AI Transport harness uses the stock Ably Realtime mutable-message
methods that the Ably AI Transport encoder calls: `appendMessage`,
`updateMessage`, `deleteMessage`, `getMessage`, `getMessageVersions`, and
`history`.

The stock AI Transport chat demo uses `@ably/ai-transport@0.11.0` and the
`@ably/ai-transport/vercel` codec against Sockudo, over Pub/Sub 3.x clients
from `@ably/pubsub-server`. A client and an agent each
create a transport on one channel. The client sends a Vercel-style user message,
the agent receives it and pipes text chunks back, and the client asserts that it
received the whole reply.

The recovery harness captures an Ably SDK recovery key during a streamed AI
response, publishes additional append mutations while that client is offline,
then starts a new SDK instance with `recover` and verifies that only the missed
append fragments are replayed and the final aggregate view is complete.

## Spec-derived LiveObjects tests

The [Ably JavaScript SDK](https://github.com/ably/ably-js) has a TypeScript
Unified Test Suite (UTS) alongside the JavaScript REST and realtime suites.
Use a disposable checkout with its submodules initialized. After building
Sockudo with `ably-compat`, run the following from the Sockudo repository root.

```bash
ably_js="$PWD/.upstream/ably-js"
(cd "$ably_js" && npm ci --ignore-scripts && npm run build:node && npm run build:push &&
  npm run build:liveobjects && npm run build:packages)
node tests/ably-compat/upstream-sandbox.mjs \
  --sockudo-bin target/debug/sockudo --config config/config.toml \
  --ws-package-root "$ably_js" --listen 127.0.0.1:9080 &
sandbox_pid=$!
trap 'kill "$sandbox_pid" 2>/dev/null || true' EXIT
curl --retry 20 --retry-connrefused --retry-delay 1 -fsS http://127.0.0.1:9080/
export ABLY_LOCAL_SANDBOX_URL=http://127.0.0.1:9080
repo="$PWD"
(cd "$ably_js" && node --test "$repo/tests/ably-compat/liveobjects-inband.mjs")
(cd "$ably_js" && CI=true node "$repo/tests/ably-compat/run-ably-js.mjs" liveobjects)
bash tests/ably-compat/run-liveobjects-uts.sh "$ably_js"

# Exercise the SDK's complete WebSocket configuration.
(cd "$ably_js" && CI=true node "$repo/tests/ably-compat/run-ably-js.mjs" websocket)

# The complete Node lane keeps the upstream default transports and discovery.
(cd "$ably_js" && CI=true node "$repo/tests/ably-compat/run-ably-js.mjs" node)
```

Use Node.js 20 for the Mocha lanes. The local fixture lets initialization
tests inspect the SDK's full Node transport list and original TLS defaults.
For HTTP initialization and fallback checks it routes the logical sandbox
host to the provisioned Sockudo process at request dispatch. A loopback
socket that never replies reproduces an unreachable HTTP host. Tests that
set the WebSocket slow timer to 1 ms use a delayed connection to Sockudo
and a separate local connectivity probe. In `realtime/connectivity`, the SDK
parses each original probe URL and sends its query parameters to loopback.
The sandbox serves the availability check and the echo service's HTTP 200,
500 and missing-page responses. The plain `/time` probe goes to Sockudo.

The Node lane runs every upstream test and records outcomes and durations in
`ably-js-report.json`. Sockudo does not implement Comet. Waiting for the SDK
to retry a missing endpoint can otherwise take 60–120 seconds per case.

Only in this lane, the first HTTP 404 from a loopback `/comet/connect` request
started by the current test gives Mocha one second to finish these cases.

- Explicit Comet binary, text and backoff variants.
- `realtime/transports no_ws_connectivity`,
  `realtime/transports ws_rejected_immediately` and `realtime/failure break_transport`.

Retries cannot restart the timer. Shorter and disabled timeouts stay unchanged.
Only timeouts backed by that 404 count as unsupported. One other case,
`realtime/failure invalid_cred_failure`, keeps its normal deadline and requires
both a 404 and the exact upstream Comet disconnect error. Other assertion
failures, unexpected HTTP responses and uncaught errors still block CI.

The WebSocket and focused LiveObjects lanes fail for every failed test.
All lanes reject incomplete runs, missing required files, hook failures and
unexpected process exits. Upstream pending tests stay visible.

The UTS runner applies a temporary patch to three test helpers. It routes app
provisioning, SDK connections, the unit tests' real `/time` calls, and fault
proxy targets to loopback. It runs every `objects/**/*.test.ts` file with the
upstream protocol variants and restores the helpers on exit. A missing unit,
integration, or proxy directory or incompatible patch fails the run. The test
bodies, expected values, and SDK implementation stay unchanged.

The upstream helper can download and checksum its pinned `ably/uts-proxy`
binary. Its control port defaults to 9100, configurable with
`PROXY_CONTROL_PORT`. Use an isolated test runner because the stock proxy
binds its listeners on all interfaces. For local-only listeners, start a
loopback-bound build of the same proxy version before running the suite.
