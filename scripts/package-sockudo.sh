#!/usr/bin/env bash
# Build the same standalone package for CI, manual publishes and tagged releases.
set -euo pipefail
cd "$(dirname "$0")/.."
case "${1:-}" in
  ""|--publish) ;;
  *) echo "Usage: $0 [--publish]" >&2; exit 2 ;;
esac

# Build outside the checkout so Cargo cannot inherit workspace paths or rustflags.
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
RUSTUP_TOOLCHAIN=$(rustup show active-toolchain | cut -d' ' -f1)
export RUSTUP_TOOLCHAIN
cargo run --locked -p package-sockudo -- "$stage/sockudo"
cd "$stage/sockudo"

if [[ ${1:-} == --publish ]]; then
  CARGO_REGISTRY_TOKEN="${CRATES_IO_TOKEN:?missing crates.io token}" \
    cargo publish --locked -p sockudo --registry crates-io
else
  cargo package --locked -p sockudo --registry crates-io
fi
