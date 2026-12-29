#!/bin/sh
# Runs deploy/install.sh on a fresh Debian with systemd, in a throwaway container. The container
# is privileged, because systemd needs it; it runs nothing but this repository's installer.
set -eu
cd "$(dirname "$0")/.."
[ -f dist/install.sh ] || { echo "run scripts/build-release.sh first" >&2; exit 1; }
image=zlyva-systemd
printf 'FROM debian:trixie-slim\nRUN apt-get update && apt-get install -y --no-install-recommends systemd systemd-sysv && rm -rf /var/lib/apt/lists/*\nCMD ["/sbin/init"]\n' |
  docker build -q -t $image - >/dev/null
box=$(docker run -d --privileged --cgroupns=host --tmpfs /run --tmpfs /run/lock -v /sys/fs/cgroup:/sys/fs/cgroup:rw $image)
trap 'docker rm -f "$box" >/dev/null' EXIT
sleep 3
docker cp dist "$box:/opt/release"
in_box() { docker exec "$box" sh -euc "$1"; }
pass() { echo "PASS $*"; }

in_box '/opt/release/install.sh --auth tv:secret --peer-port 52741 --cache-dir /srv/cache'
in_box 'systemctl is-enabled zlyva && systemctl is-active zlyva' >/dev/null
in_box 'stat -c %U "/proc/$(systemctl show -p MainPID --value zlyva)" | grep -qx zlyva'
in_box '/usr/local/bin/zlyva --check'
pass "installed, enabled, runs as its own user and answers"

[ "$(in_box 'systemctl show -p ProtectSystem --value zlyva')" = strict ]
[ "$(in_box 'stat -c %a /etc/zlyva.env')" = 600 ]
in_box 'test ! -e /etc/systemd/system/zlyva.service.d'
in_box 'stat -c %U /srv/cache | grep -qx zlyva'
pass "file system sandbox on, password file private, cache directory owned by the service"

in_box '/opt/release/install.sh --port 8095' >/dev/null
in_box 'grep -q "^ZLYVA_AUTH=tv:secret$" /etc/zlyva.env && grep -q "^ZLYVA_PEER_PORT=52741$" /etc/zlyva.env'
in_box '/usr/local/bin/zlyva --check --listen 0.0.0.0:8095'
pass "running it again changes the port and keeps the password and peer port"

in_box '/opt/release/install.sh' >/dev/null
in_box '/usr/local/bin/zlyva --check --listen 0.0.0.0:8095'
in_box 'grep -q "^ReadWritePaths=/srv/cache$" /etc/systemd/system/zlyva.service'
pass "an upgrade without arguments keeps the port and the cache directory"

in_box '/opt/release/install.sh --uninstall'
in_box '! systemctl is-active zlyva && test ! -e /usr/local/bin/zlyva && test ! -e /etc/systemd/system/zlyva.service && test -d /var/lib/zlyva'
pass "uninstall removes the service and keeps the data"
