"""uTP (BEP 29) against libtorrent, the implementation behind qBittorrent and Deluge: both
directions, encrypted and not, next to TCP, and under a flood of garbage datagrams."""

import os
import heapq
import random
import shutil
import socket
import subprocess
import tempfile
import threading
import time

import libtorrent as lt

from swarm import UTP_PEER, Seeder, Server, Tracker, binary, free_port, make_torrent, random_file
from test_e2e import MB, RESULTS, AnacrolixSeeder, check


class Film:
    def __init__(self, root, tracker, name="Film.mkv", size=40 * MB, seed=21):
        self.dir = os.path.join(root, f"content-{seed}")
        self.path = random_file(os.path.join(self.dir, name), size, seed)
        self.data = open(self.path, "rb").read()
        self.torrent, self.hash = make_torrent(self.path, tracker.url, piece_size=MB)


def fetch(server, seeder, film, tracker, host="127.0.0.1", timeout=60):
    """Uploads the torrent and reads the whole file while watching how we are connected."""
    tracker.peers[bytes.fromhex(film.hash)] = {(host, seeder.port)}
    server.upload(film.torrent)
    seen = set()
    done = threading.Event()

    def watch():
        while not done.wait(0.02):
            seen.update(seeder.transports())

    watcher = threading.Thread(target=watch)
    watcher.start()
    try:
        began = time.time()
        got, first = server.read(film.hash, 1, 0, None, timeout=timeout)
        took = time.time() - began
    finally:
        done.set()
        watcher.join()
    assert got == film.data, f"{len(got)} of {len(film.data)} bytes, or damaged"
    return seen, len(got) / took / MB


@check("downloads from a peer that only speaks uTP")
def utp_only(film, tracker):
    seeder = Seeder(film.torrent, film.dir, transport="utp")
    server = Server(binary())
    try:
        seen, speed = fetch(server, seeder, film, tracker, timeout=30)
        assert seen == {"utp"}, seen
        return f"{len(film.data) // MB} MB at {speed:.0f} MB/s"
    finally:
        server.stop()
        seeder.close()


@check("protocol encryption works over uTP too")
def utp_encrypted(film, tracker):
    seeder = Seeder(film.torrent, film.dir, transport="utp", encryption="forced")
    server = Server(binary())
    try:
        seen, speed = fetch(server, seeder, film, tracker, timeout=30)
        assert seen == {"utp"}, seen
        return f"{speed:.0f} MB/s"
    finally:
        server.stop()
        seeder.close()


@check("uTP over IPv6")
def utp_ipv6(film, tracker):
    seeder = Seeder(film.torrent, film.dir, transport="utp", host="::1")
    server = Server(binary())
    try:
        seen, speed = fetch(server, seeder, film, tracker, host="::1", timeout=30)
        assert seen == {"utp"}, seen
        return f"{speed:.0f} MB/s"
    finally:
        server.stop()
        seeder.close()


@check("a peer offering both is reached over TCP")
def prefers_tcp(film, tracker):
    seeder = Seeder(film.torrent, film.dir, transport="both")
    server = Server(binary())
    try:
        seen, _ = fetch(server, seeder, film, tracker)
        assert seen == {"tcp"}, seen
    finally:
        server.stop()
        seeder.close()


def peers_after(server, film, seconds):
    time.sleep(seconds)
    return server.api("/torrents", {"action": "get", "hash": film.hash}).get("active_peers", 0)


@check("DisableUTP and DisableTCP are obeyed, without a restart")
def switches(film, tracker):
    server = Server(binary())
    try:
        settings = server.api("/settings", {"action": "get"})
        assert settings["DisableUTP"] is False, "uTP should be on unless switched off"
        for off, transport in (("DisableUTP", "utp"), ("DisableTCP", "tcp")):
            server.api("/settings", {"action": "set", "sets": {**settings, off: True}})
            seeder = Seeder(film.torrent, film.dir, transport=transport)
            tracker.peers[bytes.fromhex(film.hash)] = {("127.0.0.1", seeder.port)}
            try:
                server.upload(film.torrent)
                assert peers_after(server, film, 6) == 0, f"{off} still connected over {transport}"
            finally:
                server.api("/torrents", {"action": "rem", "hash": film.hash})
                seeder.close()
        server.api("/settings", {"action": "set", "sets": {**settings, "DisableTCP": True}})
        seeder = Seeder(film.torrent, film.dir, transport="both")
        try:
            seen, _ = fetch(server, seeder, film, tracker, timeout=30)
            assert seen == {"utp"}, seen
        finally:
            seeder.close()
    finally:
        server.stop()


class Leecher:
    """A libtorrent client that dials us over uTP and downloads what we have."""

    def __init__(self, film):
        self.save = tempfile.mkdtemp(prefix="zlyva-leech-")
        self.session = lt.session({
            "listen_interfaces": f"127.0.0.1:{free_port()}",
            "enable_dht": False, "enable_lsd": False, "enable_upnp": False, "enable_natpmp": False,
            "enable_outgoing_tcp": False, "enable_incoming_tcp": False,
            "enable_outgoing_utp": True, "enable_incoming_utp": True,
            "allow_multiple_connections_per_ip": True, "alert_mask": 0,
        })
        params = lt.add_torrent_params()
        params.ti = lt.torrent_info(lt.bdecode(film.torrent))
        params.save_path = self.save
        params.trackers = []
        self.handle = self.session.add_torrent(params)
        self.name = os.path.basename(film.path)

    def download(self, port, limit=40):
        transports = set()
        deadline = time.time() + limit
        while not self.handle.status().is_seeding:
            assert time.time() < deadline, f"{self.handle.status().progress:.0%} after {limit} s"
            if not self.handle.status().num_peers:
                self.handle.connect_peer(("127.0.0.1", port))
            transports.update("utp" if p.flags & UTP_PEER else "tcp"
                              for p in self.handle.get_peer_info())
            time.sleep(0.05)
        self.session.pause()
        with open(os.path.join(self.save, self.name), "rb") as f:
            return transports, f.read()

    def close(self):
        self.session.remove_torrent(self.handle)
        del self.session
        shutil.rmtree(self.save, ignore_errors=True)


@check("accepts incoming uTP and uploads over it")
def upload(film, tracker):
    seeder = Seeder(film.torrent, film.dir)
    peer_port = free_port()
    server = Server(binary(), args=["--peer-port", str(peer_port)])
    leecher = None
    try:
        fetch(server, seeder, film, tracker)
        seeder.close()
        tracker.peers.clear()
        leecher = Leecher(film)
        began = time.time()
        transports, got = leecher.download(peer_port)
        assert got == film.data
        assert transports == {"utp"}, transports
        return f"{len(got) / (time.time() - began) / MB:.0f} MB/s to the other client"
    finally:
        server.stop()
        if leecher:
            leecher.close()


class BadPath:
    """A UDP path to `server_port` with delay, jitter, loss and a small MTU. Over the MTU, what
    `server_port` sends is always lost, as we forbid fragmentation. What the other side sends is
    lost the first time only: libtorrent forbids it for size probes and allows it on a resend."""

    def __init__(self, server_port, delay=0.04, jitter=0.01, loss=0.01, mtu=65536):
        self.server = ("127.0.0.1", server_port)
        self.delay, self.jitter, self.loss, self.mtu = delay, jitter, loss, mtu
        self.rng = random.Random(3)
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        for option in (socket.SO_RCVBUF, socket.SO_SNDBUF):
            self.socket.setsockopt(socket.SOL_SOCKET, option, 4 * MB)
        self.socket.bind(("127.0.0.1", 0))
        self.port = self.socket.getsockname()[1]
        self.socket.settimeout(0.002)
        self.lost = self.too_big = self.ours_too_big = self.carried = 0
        self.probed = set()
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.run)
        self.thread.start()

    def run(self):
        queue, client, order = [], None, 0
        while not self.stop.is_set():
            try:
                data, source = self.socket.recvfrom(65536)
            except (socket.timeout, OSError):
                data = None
            if data is not None:
                if source != self.server:
                    client = source
                target = client if source == self.server else self.server
                key = (source, data[16:18])
                if len(data) > self.mtu and (source == self.server or key not in self.probed):
                    self.probed.add(key)
                    self.too_big += 1
                    self.ours_too_big += source == self.server
                elif self.rng.random() < self.loss:
                    self.lost += 1
                elif target:
                    order += 1
                    due = time.time() + self.delay + self.rng.random() * self.jitter
                    heapq.heappush(queue, (due, order, data, target))
            while queue and queue[0][0] <= time.time():
                _, _, data, target = heapq.heappop(queue)
                try:
                    self.socket.sendto(data, target)
                    self.carried += 1
                except OSError:
                    pass

    def close(self):
        self.stop.set()
        self.thread.join()
        self.socket.close()


@check("a slow path that loses and reorders")
def bad_path(film, tracker):
    seeder = Seeder(film.torrent, film.dir, transport="utp", tracker=False)
    path = BadPath(seeder.port)
    server = Server(binary())
    try:
        tracker.peers[bytes.fromhex(film.hash)] = {("127.0.0.1", path.port)}
        server.upload(film.torrent)
        began = time.time()
        got, first = server.read(film.hash, 1, 0, 8 * MB, timeout=90)
        took = time.time() - began
        assert got == film.data[:8 * MB]
        return (f"8 MB over 80 ms, 1% loss: {len(got) / took / MB:.1f} MB/s, first byte {first:.1f} s "
                f"({path.lost} lost)")
    finally:
        server.stop()
        seeder.close()
        path.close()


@check("uploads over a path that silently drops datagrams over 1300 bytes")
def narrow_path(film, tracker):
    seeder = Seeder(film.torrent, film.dir)
    peer_port = free_port()
    server = Server(binary(), args=["--peer-port", str(peer_port)])
    path = leecher = None
    try:
        fetch(server, seeder, film, tracker)
        seeder.close()
        tracker.peers.clear()
        path = BadPath(peer_port, delay=0.01, jitter=0.0, loss=0.0, mtu=1300)
        leecher = Leecher(film)
        began = time.time()
        _, got = leecher.download(path.port, limit=60)
        assert got == film.data
        assert not path.ours_too_big, f"{path.ours_too_big} of our datagrams did not fit"
        return f"{len(got) / (time.time() - began) / MB:.1f} MB/s through 1300 B"
    finally:
        server.stop()
        if leecher:
            leecher.close()
        if path:
            path.close()


@check("an anacrolix seeder over uTP (libutp, the original implementation)")
def libutp(film, tracker):
    if not shutil.which("go"):
        return "skipped: no Go toolchain"
    subprocess.run(["go", "build", "-o", "seeder", "."], cwd=AnacrolixSeeder.DIR, check=True)
    torrent_path = os.path.join(film.dir, "film.torrent")
    with open(torrent_path, "wb") as out:
        out.write(film.torrent)
    for require_encryption in (False, True):
        seeder = AnacrolixSeeder(torrent_path, film.dir, require_encryption, utp=True)
        tracker.peers[bytes.fromhex(film.hash)] = {("127.0.0.1", seeder.port)}
        server = Server(binary())
        try:
            server.upload(film.torrent)
            got, _ = server.read(film.hash, 1, 0, None, timeout=60)
            assert got == film.data, len(got)
        finally:
            server.stop()
            seeder.close()


def garbage(rng, seen_ids):
    """Datagrams that look like uTP closely enough to get past the first checks."""
    kind = rng.randrange(5)
    if rng.random() < 0.05:
        return rng.randbytes(rng.randrange(0, 1500))
    head = bytearray([(kind << 4) | 1, rng.choice([0, 0, 1, 2, 3, 255])])
    head += rng.choice(seen_ids or [rng.randrange(65536)]).to_bytes(2, "big")
    head += rng.randbytes(8)
    head += rng.choice([0, 1, 1400, 1 << 20, 0xFFFFFFFF]).to_bytes(4, "big")
    head += rng.randbytes(4)
    for _ in range(rng.choice([0, 0, 1, 3, 40])):
        length = rng.choice([0, 1, 4, 8, 32, 255])
        head += bytes([rng.choice([0, 1, 2, 3]), length]) + rng.randbytes(length)
    if kind == 0:
        head += rng.randbytes(rng.choice([0, 1, 100, 1400]))
    return bytes(head[:rng.randrange(1, len(head) + 1)] if rng.random() < 0.1 else head)


@check("a flood of garbage datagrams neither stops the server nor grows it")
def flood(film, tracker):
    peer_port = free_port()
    server = Server(binary(), args=["--peer-port", str(peer_port), "--log", "warn"])
    seeder = Seeder(film.torrent, film.dir, transport="utp", rate=4 * MB)
    stop = threading.Event()
    sent = [0]

    def blast():
        rng = random.Random(5)
        sockets = [socket.socket(socket.AF_INET, socket.SOCK_DGRAM) for _ in range(8)]
        for s in sockets:
            s.connect(("127.0.0.1", peer_port))
            s.setblocking(False)
        ids = [0, 1, 65535]
        while not stop.is_set():
            for _ in range(200):
                try:
                    rng.choice(sockets).send(garbage(rng, ids))
                    sent[0] += 1
                except OSError:
                    pass
            time.sleep(0.005)
        for s in sockets:
            s.close()

    try:
        before = server.rss()
        attacker = threading.Thread(target=blast)
        attacker.start()
        try:
            seen, speed = fetch(server, seeder, film, tracker, timeout=90)
        finally:
            stop.set()
            attacker.join()
        assert server.process.poll() is None, "the server died"
        grown = server.rss() - before
        assert grown < 100 * MB, f"{grown // MB} MB"
        assert server.request("/echo")[0] == 200
        return f"{sent[0]} datagrams, +{grown // MB} MB, download at {speed:.1f} MB/s"
    finally:
        server.stop()
        seeder.close()


@check("DHT still answers on the port it shares with uTP")
def dht_ping(film, tracker):
    peer_port = free_port()
    server = Server(binary(), args=["--peer-port", str(peer_port)])
    server.stop(keep=True)
    # With the DHT on (and no torrents, so nothing is sent to public nodes).
    argv = [binary(), "--listen", f"127.0.0.1:{server.port}", "--data", server.data, "--peer-port", str(peer_port),
            "--no-default-trackers"]
    server = Server(None, data=server.data, argv=argv, port=server.port)
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.settimeout(3)
            s.sendto(b"d1:ad2:id20:aaaaaaaaaaaaaaaaaaaae1:q4:ping1:t2:xy1:y1:qe", ("127.0.0.1", peer_port))
            reply = s.recv(1024)
        assert b"1:t2:xy1:y1:re" in reply, reply
    finally:
        server.stop()


def main():
    root = tempfile.mkdtemp(prefix="zlyva-utp-")
    tracker = Tracker()
    try:
        film = Film(root, tracker)
        utp_only(film, tracker)
        utp_encrypted(film, tracker)
        utp_ipv6(film, tracker)
        prefers_tcp(film, tracker)
        switches(film, tracker)
        upload(film, tracker)
        flood(film, tracker)
        dht_ping(film, tracker)
        bad_path(film, tracker)
        narrow_path(film, tracker)
        libutp(film, tracker)
    finally:
        tracker.close()
        shutil.rmtree(root, ignore_errors=True)
    failed = [n for ok, n in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} passed")
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
