"""A private swarm on localhost: an HTTP tracker, libtorrent seeders and the server under test."""

import hashlib
import json
import os
import shutil
import socket
import struct
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import libtorrent as lt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Tracker:
    """Answers announces with every other peer it has heard of for that torrent."""

    def __init__(self):
        peers = self.peers = {}
        # (info hash, port, event) of every announce heard.
        log = self.log = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                query = urllib.parse.urlparse(self.path).query
                raw = dict(p.split("=", 1) for p in query.split("&") if "=" in p)
                info_hash = urllib.parse.unquote_to_bytes(raw.get("info_hash", ""))
                port = int(raw.get("port", 0))
                swarm = peers.setdefault(info_hash, set())
                log.append((info_hash.hex(), port, raw.get("event", "")))
                me = ("127.0.0.1", port)
                others = [p for p in swarm if p != me]
                if raw.get("event") == "stopped":
                    swarm.discard(me)
                else:
                    swarm.add(me)
                compact = b"".join(socket.inet_aton(ip) + struct.pack(">H", p) for ip, p in others if ":" not in ip)
                compact6 = b"".join(socket.inet_pton(socket.AF_INET6, ip) + struct.pack(">H", p)
                                    for ip, p in others if ":" in ip)
                body = lt.bencode({b"interval": 60, b"peers": compact, b"peers6": compact6})
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        class Quiet(ThreadingHTTPServer):
            def handle_error(self, request, client_address):
                pass  # the server under test may exit before reading a "stopped" reply

        self.server = Quiet(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/announce"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()


def wait_free(port, limit=10):
    deadline = time.time() + limit
    while True:
        with socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                probe.bind(("127.0.0.1", port))
                return
            except OSError:
                if time.time() > deadline:
                    raise RuntimeError(f"port {port} is in use") from None
        time.sleep(0.2)


def make_torrent(path, tracker, piece_size=0, private=False):
    """Returns (.torrent bytes, info hash hex)."""
    files = lt.file_storage()
    lt.add_files(files, path)
    creator = lt.create_torrent(files, piece_size, flags=lt.create_torrent.v1_only)
    creator.add_tracker(tracker)
    if private:
        creator.set_priv(True)
    lt.set_piece_hashes(creator, os.path.dirname(path))
    data = lt.bencode(creator.generate())
    info = lt.torrent_info(lt.bdecode(data))
    return data, str(info.info_hashes().v1)


# libtorrent's `peer_info::utp_socket`; the Python bindings leave this one flag out.
UTP_PEER = 1 << 17


class Seeder:
    """A libtorrent session seeding one torrent, optionally slowed down or forcing encryption."""

    def __init__(self, torrent, content_dir, rate=0, encryption="enabled", tracker=True, transport="tcp",
                 host="127.0.0.1"):
        self.port = free_port()
        policy = {"enabled": lt.enc_policy.enabled, "forced": lt.enc_policy.forced,
                  "disabled": lt.enc_policy.disabled}[encryption]
        settings = {
            "listen_interfaces": f"[{host}]:{self.port}" if ":" in host else f"{host}:{self.port}",
            "enable_dht": False,
            "enable_lsd": False,
            "enable_upnp": False,
            "enable_natpmp": False,
            "enable_outgoing_utp": transport != "tcp",
            "enable_incoming_utp": transport != "tcp",
            "enable_outgoing_tcp": transport != "utp",
            "enable_incoming_tcp": transport != "utp",
            "allow_multiple_connections_per_ip": True,
            "out_enc_policy": policy,
            "in_enc_policy": policy,
            "upload_rate_limit": rate,
            "unchoke_slots_limit": 50,
            "alert_mask": 0,
        }
        if encryption == "forced":
            settings["allowed_enc_level"] = lt.enc_level.rc4
        self.session = lt.session(settings)
        if rate:
            # Rate limits skip local peers unless every address is put in the global class.
            everything = lt.ip_filter()
            everything.add_rule("0.0.0.0", "255.255.255.255", 1 << int(lt.session.global_peer_class_id))
            self.session.set_peer_class_filter(everything)
        info = lt.torrent_info(lt.bdecode(torrent))
        params = lt.add_torrent_params()
        params.ti = info
        params.save_path = content_dir
        params.flags |= lt.torrent_flags.seed_mode
        params.flags &= ~lt.torrent_flags.auto_managed
        params.flags &= ~lt.torrent_flags.paused
        if not tracker:
            params.trackers = []
        self.handle = self.session.add_torrent(params)

    def uploaded(self):
        return self.handle.status().total_payload_upload

    def transports(self):
        """How the connected peers reach us: a set of "tcp" and "utp"."""
        return {"utp" if p.flags & UTP_PEER else "tcp" for p in self.handle.get_peer_info()}

    def close(self):
        self.session.remove_torrent(self.handle)
        del self.session


class Server:
    """The server under test, or any TorrServer-compatible one."""

    def __init__(self, binary, args=(), env=None, data=None, argv=None, port=None):
        self.port = port or free_port()
        if port:
            # Never mistake a server left over from before for the one started here.
            wait_free(port)
        self.data = data or tempfile.mkdtemp(prefix="zlyva-test-")
        self.url = f"http://127.0.0.1:{self.port}"
        self.log_path = os.path.join(self.data, "server.log")
        argv = argv or [binary, "--listen", f"127.0.0.1:{self.port}", "--data", self.data, "--no-dht",
                        "--no-default-trackers", "--log", "debug", *args]
        self.log = open(self.log_path, "ab")
        self.process = subprocess.Popen(argv, stdout=self.log, stderr=subprocess.STDOUT,
                                        env={**os.environ, **(env or {})})
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                urllib.request.urlopen(self.url + "/echo", timeout=1).read()
                return
            except (urllib.error.URLError, ConnectionError, TimeoutError):
                if self.process.poll() is not None:
                    break
                time.sleep(0.05)
        raise RuntimeError("server did not start:\n" + open(self.log_path).read()[-3000:])

    def request(self, path, body=None, headers=None, method=None, timeout=60):
        data = json.dumps(body).encode() if isinstance(body, dict) else body
        headers = dict(headers or {})
        if isinstance(body, dict):
            headers.setdefault("Content-Type", "application/json")
        request = urllib.request.Request(self.url + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.status, dict(response.headers), response.read()
        except urllib.error.HTTPError as e:
            return e.code, dict(e.headers), e.read()

    def api(self, path, body):
        status, _, data = self.request(path, body)
        if status != 200:
            raise RuntimeError(f"{path} {body} -> {status} {data[:200]!r}")
        return json.loads(data) if data else None

    def upload(self, torrent, save=True, title=""):
        boundary = "----harness"
        parts = [f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="a.torrent"\r\n'
                 f"Content-Type: application/x-bittorrent\r\n\r\n".encode() + torrent + b"\r\n"]
        for name, value in (("save", "true" if save else ""), ("title", title)):
            if value:
                parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n'
                             f"{value}\r\n".encode())
        body = b"".join(parts) + f"--{boundary}--\r\n".encode()
        status, _, data = self.request("/torrent/upload", body,
                                       {"Content-Type": f"multipart/form-data; boundary={boundary}"})
        assert status == 200, (status, data)
        return json.loads(data)

    def stream_url(self, info_hash, index):
        return f"/stream/file?link={info_hash}&index={index}&play"

    def read(self, info_hash, index, start, end=None, timeout=60):
        """Bytes [start, end) and the time to the first of them."""
        rng = f"bytes={start}-" + ("" if end is None else str(end - 1))
        request = urllib.request.Request(self.url + self.stream_url(info_hash, index), headers={"Range": rng})
        began = time.time()
        with urllib.request.urlopen(request, timeout=timeout) as response:
            first = response.read(1)
            latency = time.time() - began
            return first + response.read(), latency

    def rss(self):
        if os.path.exists("/proc/self/status"):
            for line in open(f"/proc/{self.process.pid}/status"):
                if line.startswith("VmRSS"):
                    return int(line.split()[1]) * 1024
        out = subprocess.run(["ps", "-o", "rss=", "-p", str(self.process.pid)], capture_output=True, text=True)
        return int(out.stdout.strip() or 0) * 1024

    def cpu_seconds(self):
        if os.path.exists("/proc/self/stat"):
            fields = open(f"/proc/{self.process.pid}/stat").read().rsplit(")", 1)[1].split()
            return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
        out = subprocess.run(["ps", "-o", "time=", "-p", str(self.process.pid)], capture_output=True, text=True)
        total = 0.0
        for part in out.stdout.strip().split(":"):
            total = total * 60 + float(part)
        return total

    def stop(self, keep=False):
        self.process.terminate()
        try:
            self.process.wait(10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            raise RuntimeError("server did not stop within 10 s")
        finally:
            self.log.close()
            if not keep:
                shutil.rmtree(self.data, ignore_errors=True)


def binary():
    path = os.environ.get("ZLYVA_BIN", os.path.join(ROOT, "target", "release", "zlyva"))
    if not os.path.exists(path):
        raise SystemExit(f"{path} is missing: run `cargo build --release` first")
    return path


def random_file(path, size, seed=1):
    """Deterministic, incompressible content."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        done = 0
        counter = 0
        while done < size:
            block = hashlib.shake_128(f"{seed}:{counter}".encode()).digest(min(1 << 20, size - done))
            f.write(block)
            done += len(block)
            counter += 1
    return path
