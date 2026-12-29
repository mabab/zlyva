#!/bin/sh
# Runs bench.py inside a Linux container: every seeder gets its own loopback address and memory
# and CPU are read from /proc.  usage: bench-linux.sh [path to a linux/arm64 or amd64 torrserver]
set -eu
cd "$(dirname "$0")/.."
arch=$(docker info --format '{{.Architecture}}')
case "$arch" in
  aarch64|arm64) target=aarch64-unknown-linux-musl ;;
  *) target=x86_64-unknown-linux-musl ;;
esac
bin="target/$target/release/zlyva"
[ -x "$bin" ] || { echo "build $bin first (scripts/build-release.sh)" >&2; exit 1; }
docker build -q -t zlyva-bench -f harness/Dockerfile.bench harness >/dev/null
set -- "${1:-}"
extra=""
args=""
if [ -n "$1" ]; then
  extra="-v $1:/opt/torrserver:ro"
  args="--torrserver /opt/torrserver"
fi
# Options for bench.py itself, e.g. BENCH_ARGS=--disk
args="$args ${BENCH_ARGS:-}"
# shellcheck disable=SC2086
docker run --rm --cap-add NET_ADMIN -e BENCH_ADDRESSES=1 -v "$PWD/harness:/harness:ro" -v "$PWD/$bin:/opt/zlyva:ro" $extra \
  -e ZLYVA_BIN=/opt/zlyva -e PYTHONDONTWRITEBYTECODE=1 zlyva-bench sh -c \
  'for i in $(seq 2 20); do ip addr add 10.77.0.$i/32 dev lo; done; exec python /harness/bench.py "$@"' sh $args
