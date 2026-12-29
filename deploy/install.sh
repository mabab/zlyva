#!/bin/sh
# Installs Zlyva as a systemd service, or removes it.
#   sudo ./install.sh [--port 8090] [--peer-port N] [--auth user:password] [--cache-dir DIR]
#                     [--binary PATH]
#   sudo ./install.sh --uninstall          the data in /var/lib/zlyva is kept
set -eu

name=zlyva
bin=/usr/local/bin/$name
unit=/etc/systemd/system/$name.service
environment=/etc/$name.env
data=/var/lib/$name
port= peer_port= auth= cache_dir= source= uninstall=

fail() { echo "install: $*" >&2; exit 1; }

while [ $# -gt 0 ]; do
  case "$1" in
    --uninstall) uninstall=1 ;;
    --port) port=${2:?}; shift ;;
    --peer-port) peer_port=${2:?}; shift ;;
    --auth) auth=${2:?}; shift ;;
    --cache-dir) cache_dir=${2:?}; shift ;;
    --binary) source=${2:?}; shift ;;
    --help|-h) sed -n '2,5p' "$0"; exit 0 ;;
    *) fail "unknown option $1" ;;
  esac
  shift
done

[ "$(id -u)" = 0 ] || fail "run as root (sudo)"
command -v systemctl >/dev/null || fail "this system has no systemd; use the container image instead"

if [ -n "$uninstall" ]; then
  systemctl disable --now $name >/dev/null 2>&1 || true
  rm -rf "$unit" "$unit.d" "$bin" "$environment"
  systemctl daemon-reload
  echo "Removed. The list of torrents and the cache stay in $data."
  exit 0
fi

case "$(uname -m)" in
  x86_64|amd64) arch=x86_64 ;;
  aarch64|arm64) arch=aarch64 ;;
  armv7*|armv8l) arch=armv7 ;;
  *) fail "no build for $(uname -m)" ;;
esac
here=$(cd "$(dirname "$0")" && pwd)
if [ -z "$source" ]; then
  for candidate in "$here/$name-linux-$arch" "$here/../dist/$name-linux-$arch"; do
    [ -f "$candidate" ] && source=$candidate && break
  done
fi
[ -f "$source" ] || fail "no binary for $arch next to this script; pass --binary PATH"

id -u $name >/dev/null 2>&1 ||
  useradd --system --no-create-home --home-dir "$data" --shell /usr/sbin/nologin $name

install -m 755 "$source" "$bin.new" && mv "$bin.new" "$bin"
"$bin" --version >/dev/null || fail "the binary does not run on this machine"

# Keep what an earlier run set up unless it is given again.
previous() { sed -n "s/^ZLYVA_$1=//p" "$environment" 2>/dev/null | tail -n 1; }
[ -n "$auth" ] || auth=$(previous AUTH)
[ -n "$peer_port" ] || peer_port=$(previous PEER_PORT)
[ -n "$port" ] || port=$(previous LISTEN | sed 's/.*://')
[ -n "$port" ] || port=8090
[ -n "$cache_dir" ] || cache_dir=$(sed -n 's/^ReadWritePaths=//p' "$unit" 2>/dev/null | tail -n 1)
umask 077
{
  echo "ZLYVA_LISTEN=0.0.0.0:$port"
  [ -z "$peer_port" ] || echo "ZLYVA_PEER_PORT=$peer_port"
  [ -z "$auth" ] || echo "ZLYVA_AUTH=$auth"
} > "$environment"
umask 022

writable=
if [ -n "$cache_dir" ]; then
  mkdir -p "$cache_dir"
  chown $name: "$cache_dir"
  writable="ReadWritePaths=$cache_dir"
fi

cat > "$unit" <<UNIT
[Unit]
Description=Zlyva torrent streaming server
Wants=network-online.target
After=network-online.target

[Service]
ExecStart=$bin --data $data
EnvironmentFile=$environment
User=$name
Group=$name
StateDirectory=$name
StateDirectoryMode=0750
UMask=0077
Restart=on-failure
RestartSec=2
LimitNOFILE=8192

NoNewPrivileges=yes
CapabilityBoundingSet=
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectControlGroups=yes
RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX
RestrictNamespaces=yes
RestrictSUIDSGID=yes
LockPersonality=yes
SystemCallArchitectures=native
SystemCallFilter=@system-service
$writable

[Install]
WantedBy=multi-user.target
UNIT
rm -rf "$unit.d"

answering() {
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    "$bin" --check --listen "0.0.0.0:$port" 2>/dev/null && return 0
    sleep 1
  done
  return 1
}

systemctl daemon-reload
systemctl enable $name >/dev/null 2>&1
systemctl restart $name
if ! answering; then
  # Unprivileged containers (LXC without nesting) refuse the namespaces the sandbox needs.
  if journalctl -u $name -n 20 --no-pager 2>/dev/null | grep -q 'NAMESPACE'; then
    mkdir -p "$unit.d"
    cat > "$unit.d/no-namespaces.conf" <<DROPIN
[Service]
ProtectSystem=no
ProtectHome=no
PrivateTmp=no
PrivateDevices=no
ProtectKernelTunables=no
ProtectKernelModules=no
ProtectControlGroups=no
ReadWritePaths=
DROPIN
    systemctl daemon-reload
    systemctl reset-failed $name 2>/dev/null || true
    systemctl restart $name
    echo "Note: this system does not allow the file-system sandbox, so it is off." >&2
  fi
  answering || { journalctl -u $name -n 20 --no-pager >&2 || true; fail "the service does not answer"; }
fi

address=$( (hostname -I 2>/dev/null || true) | awk '{print $1}')
echo "Злива працює: http://${address:-localhost}:$port"
command -v ffmpeg >/dev/null || echo "Для звуку AC-3 та DTS у браузері встановіть ffmpeg (apt install ffmpeg)."
[ -n "$auth" ] || echo "Пароль не задано: не відкривайте порт $port в інтернет (або запустіть з --auth)."
