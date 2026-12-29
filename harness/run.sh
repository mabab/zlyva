#!/bin/sh
# Every check that is not a `cargo test` (test_install.sh needs Docker, see `install`).
#   run.sh setup    python environment for the harness (once)
#   run.sh e2e      end to end: foreign seeders (libtorrent, anacrolix), tracker, HTTP API
#   run.sh utp      the same over uTP, and attacks on the uTP port
#   run.sh bench [linux/TORRSERVER]   seek latency, memory and CPU, optionally against TorrServer
#   run.sh perf     raw throughput
#   run.sh demo     a local server on :8095 with generated films, to click through by hand
#   run.sh install  deploy/install.sh on a fresh Debian with systemd (needs Docker and dist/)
set -eu
cd "$(dirname "$0")/.."
venv=harness/.venv
py="$venv/bin/python"

case "${1:-}" in
  setup)
    python3 -m venv "$venv"
    "$venv/bin/pip" install -q libtorrent ziglang
    ;;
  e2e)
    cargo build --release
    "$py" harness/test_e2e.py
    "$py" harness/test_remux.py
    ;;
  utp)
    cargo build --release
    "$py" harness/test_utp.py
    "$py" harness/test_hostile_utp.py
    ;;
  bench)
    if [ -n "${2:-}" ]; then
      harness/bench-linux.sh "$2"
    else
      cargo build --release
      "$py" harness/bench.py
    fi
    ;;
  perf)
    cargo build --release
    "$py" harness/perf.py 1024 2048
    "$py" harness/perf.py 256 64
    ;;
  demo)
    cargo build --release
    exec "$py" harness/demo.py
    ;;
  install)
    exec harness/test_install.sh
    ;;
  *)
    sed -n '2,10p' "$0" >&2
    exit 2
    ;;
esac
