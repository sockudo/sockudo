#!/usr/bin/env bash
# Run from the Sockudo checkout against an already-running upstream-sandbox.mjs.
set -euo pipefail

patch_file="$(cd "$(dirname "$0")" && pwd)/ably-js-local-objects-uts.patch"
cd "${1:?pass the built ably-js checkout directory}"
: "${ABLY_LOCAL_SANDBOX_URL:?set the local sandbox URL}"
if [[ ! "$ABLY_LOCAL_SANDBOX_URL" =~ ^http://127\.0\.0\.1:[0-9]+$ ]]; then
  echo "The UTS provisioner must be on loopback" >&2
  exit 1
fi

export TSX_TSCONFIG_PATH=packages/core-impl/test/uts/tsconfig.json
export PROXY_CONTROL_PORT="${PROXY_CONTROL_PORT:-9100}"
if [[ ! "$PROXY_CONTROL_PORT" =~ ^[0-9]{1,5}$ ]]; then
  echo "Invalid local proxy port" >&2
  exit 1
fi
export PROXY_CONTROL_HOST="http://127.0.0.1:${PROXY_CONTROL_PORT}"
objects=packages/core-impl/test/uts/objects
for group in unit integration integration/proxy; do
  if ! compgen -G "$objects/$group/*.test.ts" >/dev/null; then
    echo "Missing LiveObjects UTS cases in $group" >&2
    exit 1
  fi
done

# Unit sockets are mocked. SDK object ID generation still queries a real /time.
# Keep that fixture independent of the per-suite integration app lifetimes.
app_id=''
cleanup() {
  if [[ -n "$app_id" ]]; then
    curl -fsS -X DELETE "$ABLY_LOCAL_SANDBOX_URL/apps/$app_id" >/dev/null || true
  fi
  git apply --reverse "$patch_file"
}
git apply --check "$patch_file"
git apply "$patch_file"
trap cleanup EXIT
fixture="$(curl -fsS -X POST -H 'content-type: application/json' --data '{}' \
  "$ABLY_LOCAL_SANDBOX_URL/apps" | node -pe '
    const {appId,port} = JSON.parse(require("fs").readFileSync(0));
    if (!/^app-[a-zA-Z0-9_-]+$/.test(appId) || !Number.isInteger(port)) process.exit(1);
    appId + " " + port
  ')"
read -r app_id SOCKUDO_UTS_TIME_PORT <<< "$fixture"
export SOCKUDO_UTS_TIME_PORT

./node_modules/.bin/mocha --no-config --exit --require tsx/cjs "$objects/**/*.test.ts"
