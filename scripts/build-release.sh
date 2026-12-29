#!/bin/sh
# Static Linux binaries into dist/.  usage: build-release.sh [target...]
# Needs: rustup targets, cargo-zigbuild, and zig (on PATH or `pip install ziglang` in harness/.venv).
set -eu
cd "$(dirname "$0")/.."

[ -x "${CARGO_ZIGBUILD_ZIG_PATH:-}" ] || { [ -x harness/bin/zig ] && export CARGO_ZIGBUILD_ZIG_PATH="$PWD/harness/bin/zig"; } || true
[ $# -gt 0 ] || set -- x86_64-unknown-linux-musl aarch64-unknown-linux-musl armv7-unknown-linux-musleabihf

# Panic messages carry source paths: without this they would name the directories of whoever built.
export RUSTFLAGS="${RUSTFLAGS:-} --remap-path-prefix=$HOME=/home --remap-path-prefix=$PWD=/src"

mkdir -p dist
for target in "$@"; do
  cargo zigbuild --release --locked --target "$target" -p zlyva-server
  cp "target/$target/release/zlyva" "dist/zlyva-linux-${target%%-*}"
done
cp deploy/install.sh dist/
(cd dist && shasum -a 256 zlyva-linux-* install.sh > SHA256SUMS && ls -l)
