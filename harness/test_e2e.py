"""End to end over real sockets: foreign seeders (libtorrent), a tracker, the HTTP API."""

import functools
import hashlib
import http.client
import json
import os
import random
import re
import shutil
import socket
import struct
import subprocess
import tempfile
import threading
import time
import traceback
import urllib.parse
import urllib.request

import libtorrent as lt

from shaped import ShapedSeeder
from swarm import Seeder, Server, Tracker, binary, free_port, make_torrent, random_file

MB = 1 << 20
RESULTS = []


def check(name):
    def wrap(f):
        @functools.wraps(f)
        def run(*args):
            began = time.time()
            try:
                note = f(*args) or ""
                RESULTS.append((True, name))
                print(f"PASS {name} ({time.time() - began:.1f}s) {note}", flush=True)
            except Exception:
                RESULTS.append((False, name))
                print(f"FAIL {name}\n{traceback.format_exc()}", flush=True)
        return run
    return wrap


class Content:
    def __init__(self, root):
        self.dir = os.path.join(root, "content")
        folder = os.path.join(self.dir, "Show S01")
        # Names that exercise TorrServer's ordering, a tiny file and a multi-file layout.
        self.files = {
            "Show S01/Show.E2.mkv": random_file(os.path.join(folder, "Show.E2.mkv"), 90 * MB + 12345, 2),
            "Show S01/Show.E10.mkv": random_file(os.path.join(folder, "Show.E10.mkv"), 30 * MB + 7, 10),
            "Show S01/Show.E2.ukr.srt": random_file(os.path.join(folder, "Show.E2.ukr.srt"), 5000, 3),
        }
        self.folder = folder
        self.data = {k: open(v, "rb").read() for k, v in self.files.items()}


@check("upload, file list in TorrServer order, byte-exact ranges")
def basic(content, tracker, server):
    torrent, info_hash = make_torrent(content.folder, tracker.url)
    seeder = Seeder(torrent, content.dir)
    try:
        status = server.upload(torrent, title="Шоу")
        assert status["hash"] == info_hash, status
        assert status["title"] == "Шоу"
        paths = [f["path"] for f in status["file_stats"]]
        assert paths == ["Show S01/Show.E2.mkv", "Show S01/Show.E2.ukr.srt", "Show S01/Show.E10.mkv"], paths
        rng = random.Random(7)
        began = time.time()
        for _ in range(40):
            stat = rng.choice(status["file_stats"])
            data = content.data[stat["path"]]
            start = rng.randrange(len(data))
            end = min(len(data), start + rng.randrange(1, 2 * MB))
            got, _ = server.read(info_hash, stat["id"], start, end)
            assert got == data[start:end], (stat["path"], start, end, len(got))
        # Suffix range and HEAD.
        e10 = content.data["Show S01/Show.E10.mkv"]
        code, headers, got = server.request(server.stream_url(info_hash, 3), headers={"Range": "bytes=-1000"})
        assert code == 206 and got == e10[-1000:], code
        code, headers, got = server.request(server.stream_url(info_hash, 3), method="HEAD")
        assert code == 200 and int(headers["content-length"]) == len(e10) and got == b""
        code, _, _ = server.request(server.stream_url(info_hash, 3), headers={"Range": f"bytes={len(e10)}-"})
        assert code == 416
        return f"40 random ranges in {time.time() - began:.1f}s"
    finally:
        server.api("/torrents", {"action": "rem", "hash": info_hash})
        seeder.close()


@check("whole file is identical and faster than any film needs")
def whole(content, tracker, server):
    torrent, info_hash = make_torrent(content.folder, tracker.url)
    seeder = Seeder(torrent, content.dir)
    try:
        server.upload(torrent)
        data = content.data["Show S01/Show.E2.mkv"]
        began = time.time()
        got, first = server.read(info_hash, 1, 0, timeout=120)
        seconds = time.time() - began
        assert hashlib.sha1(got).digest() == hashlib.sha1(data).digest(), len(got)
        return f"{len(data) / MB / seconds:.0f} MB/s, first byte {first * 1000:.0f} ms"
    finally:
        server.api("/torrents", {"action": "rem", "hash": info_hash})
        seeder.close()


@check("magnet: metadata from a peer, seeder that demands encryption")
def magnet_encrypted(content, tracker, server):
    torrent, info_hash = make_torrent(content.folder, tracker.url)
    seeder = Seeder(torrent, content.dir, encryption="forced")
    try:
        link = f"magnet:?xt=urn:btih:{info_hash}&tr={urllib.parse.quote(tracker.url)}"
        added = server.api("/torrents", {"action": "add", "link": link, "save_to_db": True})
        assert added["hash"] == info_hash
        deadline = time.time() + 20
        while "file_stats" not in (status := server.api("/torrents", {"action": "get", "hash": info_hash})):
            assert time.time() < deadline, status
            time.sleep(0.1)
        data = content.data["Show S01/Show.E10.mkv"]
        got, _ = server.read(info_hash, 3, 1000, 3 * MB)
        assert got == data[1000:3 * MB]
    finally:
        server.api("/torrents", {"action": "rem", "hash": info_hash})
        seeder.close()


@check("plaintext-only seeder, private torrent")
def plaintext(content, tracker, server):
    torrent, info_hash = make_torrent(content.folder, tracker.url, private=True)
    seeder = Seeder(torrent, content.dir, encryption="disabled")
    try:
        server.upload(torrent)
        data = content.data["Show S01/Show.E10.mkv"]
        got, _ = server.read(info_hash, 3, 5 * MB, 7 * MB)
        assert got == data[5 * MB:7 * MB]
    finally:
        server.api("/torrents", {"action": "rem", "hash": info_hash})
        seeder.close()


@check("memory stays within the cache while scrubbing; seeks are quick on a slow swarm")
def seek(content, tracker):
    big_dir = os.path.join(content.dir, "big")
    path = random_file(os.path.join(big_dir, "Film.mkv"), 600 * MB, 42)
    torrent, info_hash = make_torrent(path, tracker.url, piece_size=2 * MB)
    # Three peers of 4 MB/s each: far slower than the disk, as on a real link.
    seeders = [Seeder(torrent, big_dir, rate=4 * MB) for _ in range(3)]
    server = Server(binary(), args=["--cache", "64M"])
    try:
        server.upload(torrent)
        stop = threading.Event()
        peak = [0]

        def watch():
            while not stop.is_set():
                cache = server.api("/cache", {"action": "get", "hash": info_hash})
                peak[0] = max(peak[0], cache["Filled"])
                time.sleep(0.05)

        watcher = threading.Thread(target=watch)
        watcher.start()
        film = open(path, "rb")
        rng = random.Random(3)
        latencies = []
        # A player holds one connection, reads for a while, then jumps.
        for _ in range(20):
            start = rng.randrange(0, 590 * MB)
            got, latency = server.read(info_hash, 1, start, start + 4 * MB)
            film.seek(start)
            assert got == film.read(4 * MB), start
            latencies.append(latency)
        stop.set()
        watcher.join()
        latencies.sort()
        median, worst = latencies[10], latencies[-1]
        assert peak[0] <= 64 * MB + 2 * MB, f"cache peaked at {peak[0] / MB:.0f} MB"
        assert median < 1.5, latencies
        rss = server.rss()
        return (f"seek median {median * 1000:.0f} ms, worst {worst * 1000:.0f} ms; "
                f"cache peak {peak[0] / MB:.0f} MB; RSS {rss / MB:.0f} MB")
    finally:
        server.stop()
        for s in seeders:
            s.close()


@check("with a disk cache, read-ahead reaches far past memory and nothing is fetched twice")
def read_ahead(content, tracker):
    ahead_dir = os.path.join(content.dir, "ahead")
    path = random_file(os.path.join(ahead_dir, "Film.mkv"), 300 * MB, 17)
    torrent, info_hash = make_torrent(path, tracker.url, piece_size=2 * MB)
    seeders = [Seeder(torrent, ahead_dir, rate=16 * MB) for _ in range(3)]
    server = Server(binary(), args=["--memory-limit", "32M"])
    try:
        settings = server.api("/settings", {"action": "get"})
        server.api("/settings", {"action": "set", "sets": {**settings, "UseDisk": True, "CacheSize": 160 * MB}})
        server.upload(torrent)
        cache_dir = os.path.join(server.data, "cache", info_hash)

        def on_disk():
            try:
                return sum(os.path.getsize(os.path.join(cache_dir, n)) for n in os.listdir(cache_dir))
            except FileNotFoundError:
                return 0

        # A paused player: it took the beginning and keeps the response open.
        paused = socket.create_connection(("127.0.0.1", server.port))
        paused.sendall(f"GET {server.stream_url(info_hash, 1)} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n".encode())
        assert paused.recv(12) == b"HTTP/1.1 200"
        deadline = time.time() + 30
        while on_disk() < 130 * MB and time.time() < deadline:
            time.sleep(0.25)
        time.sleep(2)
        ahead = on_disk()
        filled = server.api("/cache", {"action": "get", "hash": info_hash})["Filled"]
        assert 130 * MB <= ahead <= 166 * MB, f"{ahead / MB:.0f} MB on disk while paused"
        rss = server.rss()
        paused.close()

        sent = sum(x.uploaded() for x in seeders)
        data = open(path, "rb").read()
        got, _ = server.read(info_hash, 1, 0, timeout=120)
        assert got == data, len(got)
        total = sum(x.uploaded() for x in seeders)
        assert total <= 345 * MB, f"seeders sent {total / MB:.0f} MB for a 300 MB film ({sent / MB:.0f} before reading)"
        return f"{ahead / MB:.0f} MB ahead on disk, {filled / MB:.0f} MB counted, RSS {rss / MB:.0f} MB, {total / MB:.0f} MB downloaded"
    finally:
        server.stop()
        for s in seeders:
            s.close()


@check("the list survives a restart, unsaved torrents do not; disk cache is reused")
def restart(content, tracker):
    torrent, info_hash = make_torrent(content.folder, tracker.url)
    other = random_file(os.path.join(content.dir, "solo.bin"), 3 * MB, 5)
    other_torrent, other_hash = make_torrent(other, tracker.url)
    data_dir = tempfile.mkdtemp(prefix="zlyva-restart-")
    seeder = Seeder(torrent, content.dir)
    server = Server(binary(), data=data_dir)
    try:
        settings = server.api("/settings", {"action": "get"})
        server.api("/settings", {"action": "set", "sets": {**settings, "UseDisk": True, "CacheSize": 1 << 30}})
        server.upload(torrent, save=True, title="kept")
        server.upload(other_torrent, save=False)
        data = content.data["Show S01/Show.E10.mkv"]
        got, _ = server.read(info_hash, 3, 0, 10 * MB)
        assert got == data[:10 * MB]
        time.sleep(0.5)
        server.stop(keep=True)
        seeder.close()  # nobody to download from any more

        server = Server(binary(), data=data_dir)
        listed = {t["hash"]: t for t in server.api("/torrents", {"action": "list"})}
        assert info_hash in listed and other_hash not in listed, list(listed)
        assert listed[info_hash]["title"] == "kept" and len(listed[info_hash]["file_stats"]) == 3
        got, latency = server.read(info_hash, 3, 0, 10 * MB, timeout=20)
        assert got == data[:10 * MB]
        assert os.stat(os.path.join(data_dir, "db.json")).st_mode & 0o077 == 0, "db.json is readable by others"
        # A paused player holds its response open; stopping must not wait for it.
        paused = socket.create_connection(("127.0.0.1", server.port))
        paused.sendall(f"GET {server.stream_url(info_hash, 3)} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n".encode())
        assert paused.recv(12) == b"HTTP/1.1 200"
        time.sleep(0.3)
        return f"10 MB from disk with no seeders, first byte {latency * 1000:.0f} ms"
    finally:
        server.stop()
        shutil.rmtree(data_dir, ignore_errors=True)


@check("peers that hung up on an idle torrent are dialled again as soon as playback starts")
def redial(content, tracker):
    path = random_file(os.path.join(content.dir, "redial.bin"), 4 * MB, 11)
    torrent, info_hash = make_torrent(path, tracker.url)
    seeder = ShapedSeeder(torrent, path, 4_000_000, 0.02)
    tracker.peers[bytes.fromhex(info_hash)] = {("127.0.0.1", seeder.port)}
    server = Server(binary())
    try:
        server.upload(torrent)
        began = time.time()
        while not seeder.writers and time.time() - began < 10:
            time.sleep(0.05)
        assert seeder.writers, "never connected"
        time.sleep(0.5)
        seeder.hang_up()
        time.sleep(1)
        got, latency = server.read(info_hash, 1, 0, MB, timeout=40)
        assert got == open(path, "rb").read(MB)
        assert latency < 3, latency
        return f"first byte {latency * 1000:.0f} ms"
    finally:
        server.stop()
        seeder.close()


@check("security: foreign origins, rebinding hosts, password, passkeys, no shutdown")
def security(content, tracker):
    torrent, info_hash = make_torrent(content.folder, tracker.url + "?passkey=SECRET123")
    server = Server(binary(), args=["--auth", "u:p"])
    try:
        auth = {"Authorization": "Basic dTpw"}
        assert server.request("/torrents", {"action": "list"})[0] == 401
        assert server.request("/torrents", {"action": "list"}, auth)[0] == 200
        assert server.request("/torrents", {"action": "list"}, {**auth, "Origin": "https://evil.example"})[0] == 403
        assert server.request("/torrents", {"action": "list"}, {**auth, "Host": "evil.example"})[0] == 403
        assert server.request("/", headers=auth)[0] == 200
        assert server.request("/shutdown", headers=auth)[0] == 404
        # What a torrent naming this server as its tracker would send.
        announce = "/torrents?info_hash=%01&peer_id=%02&port=1"
        assert server.request(announce, headers=auth)[0] == 403
        assert server.request("/stream/x?link=" + "a" * 40 + "&play")[0] == 401, "unknown torrent needs auth"
        cross = {**auth, "Sec-Fetch-Site": "cross-site"}
        assert server.request("/stream/x?link=" + "b" * 40 + "&stat", headers=cross)[0] == 403
        # Managing with the password:
        boundary = "x"
        body = (f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="a.torrent"\r\n\r\n'.encode()
                + torrent + f"\r\n--{boundary}--\r\n".encode())
        code, _, data = server.request("/torrent/upload", body,
                                       {**auth, "Content-Type": f"multipart/form-data; boundary={boundary}"})
        assert code == 200, (code, data)
        # A player without credentials may play what is already there.
        code, _, _ = server.request(server.stream_url(info_hash, 3), method="HEAD")
        assert code == 200, code
        time.sleep(0.5)
        for path, request in (("/torrents", {"action": "list"}), ("/torrents", {"action": "get", "hash": info_hash})):
            answer = server.request(path, request, auth)[2]
            assert b"SECRET123" not in answer, answer
        assert b"SECRET123" not in open(server.log_path, "rb").read(), "passkey in the log"
    finally:
        server.stop()


class AnacrolixSeeder:
    """The library under TorrServer, built from harness/anacrolix."""

    DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "anacrolix")

    def __init__(self, torrent_path, content_dir, require_encryption, utp=False):
        self.port = free_port()
        args = [os.path.join(self.DIR, "seeder"), "-torrent", torrent_path, "-dir", content_dir,
                "-port", str(self.port)] + (["-require-encryption"] if require_encryption else []) + (["-utp"] if utp else [])
        self.process = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        assert self.process.stdout.readline().strip() == "ready", "seeder did not start"

    def close(self):
        self.process.kill()
        self.process.wait()


@check("an anacrolix seeder (the library TorrServer is built on), plain and encrypted")
def anacrolix(content, tracker, root):
    if not shutil.which("go"):
        return "skipped: no Go toolchain"
    subprocess.run(["go", "build", "-o", "seeder", "."], cwd=AnacrolixSeeder.DIR, check=True)
    for piece, require_encryption in ((256 << 10, False), (512 << 10, True)):
        torrent, info_hash = make_torrent(content.folder, tracker.url, piece_size=piece)
        torrent_path = os.path.join(root, f"anacrolix-{piece}.torrent")
        with open(torrent_path, "wb") as out:
            out.write(torrent)
        seeder = AnacrolixSeeder(torrent_path, content.dir, require_encryption)
        tracker.peers[bytes.fromhex(info_hash)] = {("127.0.0.1", seeder.port)}
        server = Server(binary())
        try:
            server.upload(torrent)
            got, _ = server.read(info_hash, 3, 0, None)
            assert got == content.data["Show S01/Show.E10.mkv"], len(got)
        finally:
            server.stop()
            seeder.close()


@check("a seeder sending damaged data is banned and no damaged download looks complete")
def damaged(content, tracker):
    path = content.files["Show S01/Show.E10.mkv"]
    data = content.data["Show S01/Show.E10.mkv"]
    torrent, info_hash = make_torrent(path, tracker.url, piece_size=MB)
    bad = ShapedSeeder(torrent, path, 8 * MB, 0.02, corrupt=True)
    # A different address, or banning one would ban both.
    good = ShapedSeeder(torrent, path, 4 * MB, 0.05, "::1")
    tracker.peers[bytes.fromhex(info_hash)] = {("127.0.0.1", bad.port), ("::1", good.port)}
    server = Server(binary())
    try:
        server.upload(torrent)
        cut, got = 0, None
        for _ in range(12):
            try:
                got, _ = server.read(info_hash, 1, 0, len(data))
            except (http.client.IncompleteRead, ConnectionError):
                cut += 1
                continue
            if len(got) == len(data):
                break
            cut += 1
        assert got is not None and len(got) == len(data), (cut, got and len(got))
        assert got == data, "a download that looked complete was damaged"
        return f"{cut} downloads cut off before a clean one"
    finally:
        server.stop()
        bad.close()
        good.close()


class RawPeer:
    """A peer that says exactly what the test tells it to."""

    def __init__(self, sock, info_hash, name=b"-XX0000-000000000001", dialled=False):
        self.socket = sock
        self.socket.settimeout(5)
        hello = b"\x13BitTorrent protocol" + bytes([0, 0, 0, 0, 0, 0x10, 0, 0]) + bytes.fromhex(info_hash) + name
        if dialled:
            self.socket.sendall(hello)
        theirs = b""
        while len(theirs) < 68:
            theirs += self.socket.recv(68 - len(theirs))
        if not dialled:
            self.socket.sendall(hello)
        self.buffer = b""

    def send(self, body):
        self.socket.sendall(struct.pack(">I", len(body)) + body)

    def offer_metadata(self, size):
        self.send(b"\x14\x00d1:md11:ut_metadatai1ee13:metadata_sizei%dee" % size)

    def wait_for_request(self):
        while b"8:msg_typei0e" not in self.buffer:
            self.buffer += self.socket.recv(4096)

    def send_metadata(self, total, data, piece=0):
        self.send(b"\x14\x01d8:msg_typei1e5:piecei%de10:total_sizei%dee" % (piece, total) + data)

    def requested(self, within):
        """The metadata piece asked for next, if one is asked for in time."""
        deadline = time.time() + within
        while True:
            found = re.search(rb"8:msg_typei0e5:piecei(\d+)e", self.buffer)
            if found:
                self.buffer = self.buffer[found.end():]
                return int(found[1])
            self.socket.settimeout(max(deadline - time.time(), 0.01))
            try:
                data = self.socket.recv(4096)
            except (socket.timeout, ConnectionError):
                return None
            finally:
                self.socket.settimeout(5)
            if not data:
                return None
            self.buffer += data

    def hung_up(self, within=5):
        deadline = time.time() + within
        while time.time() < deadline:
            try:
                if not self.socket.recv(4096):
                    return True
            except socket.timeout:
                break
            except ConnectionError:
                return True
        return False


@check("peers that lie about the metadata cannot take the server down")
def hostile_metadata():
    info_hash = "aa" * 20
    peer_port = free_port()
    server = Server(binary(), args=["--peer-port", str(peer_port)])
    try:
        server.api("/torrents", {"action": "add", "link": f"magnet:?xt=urn:btih:{info_hash}"})
        first, second = (RawPeer(socket.create_connection(("127.0.0.1", peer_port)), info_hash,
                                 b"-XX0000-00000000000%d" % n, dialled=True) for n in (1, 2))
        for peer in (first, second):
            peer.offer_metadata(100)
        for peer in (first, second):
            peer.wait_for_request()
        first.send_metadata(100, b"x" * 100)  # fails its hash, so everything starts over
        time.sleep(0.5)
        second.send_metadata(0, b"")  # an answer to the question asked before that
        time.sleep(1)
        assert server.process.poll() is None, "the server died:\n" + open(server.log_path).read()[-2000:]
        server.api("/torrents", {"action": "list"})
    finally:
        server.stop()


@check("a liar among those giving the metadata is found out")
def metadata_liar():
    info_hash = "bb" * 20
    peer_port = free_port()
    server = Server(binary(), args=["--peer-port", str(peer_port)])
    try:
        server.api("/torrents", {"action": "add", "link": f"magnet:?xt=urn:btih:{info_hash}"})
        peers = [RawPeer(socket.create_connection(("127.0.0.1", peer_port)), info_hash,
                         b"-XX0000-00000000000%d" % n, dialled=True) for n in (1, 2)]
        size, garbage = 32768, b"x" * 16384
        for peer in peers:
            peer.offer_metadata(size)
        asked = [peer.requested(5) for peer in peers]
        first, second = peers
        first.send_metadata(size, garbage, asked[0])
        # It is also asked for what the second is slow to send.
        assert first.requested(5) is not None
        second.send_metadata(size, garbage, asked[1])  # together they fail the hash
        again = [(peer, piece) for peer in peers if (piece := peer.requested(1.5)) is not None]
        assert len(again) == 1, f"{len(again)} peers asked at once after a wrong result"
        source, piece = again[0]
        source.send_metadata(size, garbage, piece)
        source.send_metadata(size, garbage, source.requested(5))
        assert source.hung_up(), "a peer that alone gave wrong metadata was kept"
        other = peers[1 - peers.index(source)]
        assert other.requested(5) is not None, "the other peer was not asked instead"
    finally:
        server.stop()


@check("a magnet that turns out private stops using the open trackers")
def private_magnet(content):
    own, public = Tracker(), Tracker()
    path = random_file(os.path.join(content.dir, "private.bin"), 3 * MB, 23)
    torrent, info_hash = make_torrent(path, own.url, private=True)
    info = lt.bencode(lt.bdecode(torrent)[b"info"])
    # A peer that only the open tracker knows of.
    stranger = socket.socket()
    stranger.bind(("127.0.0.1", 0))
    stranger.listen()
    stranger.settimeout(10)
    public.peers[bytes.fromhex(info_hash)] = {("127.0.0.1", stranger.getsockname()[1])}
    data = tempfile.mkdtemp(prefix="zlyva-private-")
    with open(os.path.join(data, "settings.json"), "w") as out:
        json.dump({"DefaultTrackers": public.url, "RetrackersMode": 1}, out)
    port, peer_port = free_port(), free_port()
    server = Server(None, data=data, port=port, argv=[
        binary(), "--listen", f"127.0.0.1:{port}", "--data", data, "--peer-port", str(peer_port),
        "--no-dht", "--log", "debug"])
    try:
        server.api("/torrents", {"action": "add", "link": f"magnet:?xt=urn:btih:{info_hash}&tr={own.url}"})
        found = RawPeer(stranger.accept()[0], info_hash, b"-XX0000-000000000002")
        giver = RawPeer(socket.create_connection(("127.0.0.1", peer_port)), info_hash, dialled=True)
        giver.offer_metadata(len(info))
        giver.wait_for_request()
        giver.send_metadata(len(info), info)
        assert found.hung_up(), "still connected to a peer from an open tracker"
        heard = len(public.log)
        time.sleep(63)  # past the shortest interval a tracker may ask for
        server.stop()
        assert len(public.log) == heard, f"the open tracker heard more: {public.log[heard:]}"
        assert any(event == "stopped" for _, _, event in own.log), own.log
    finally:
        if server.process.poll() is None:
            server.stop()
        stranger.close()
        own.close()
        public.close()
        shutil.rmtree(data, ignore_errors=True)


def main():
    root = tempfile.mkdtemp(prefix="zlyva-e2e-")
    tracker = Tracker()
    try:
        content = Content(root)
        server = Server(binary())
        try:
            basic(content, tracker, server)
            whole(content, tracker, server)
            magnet_encrypted(content, tracker, server)
            plaintext(content, tracker, server)
        finally:
            server.stop(keep=not all(ok for ok, _ in RESULTS))
            if not all(ok for ok, _ in RESULTS):
                print("server log:", server.log_path)
        anacrolix(content, tracker, root)
        damaged(content, tracker)
        seek(content, tracker)
        read_ahead(content, tracker)
        restart(content, tracker)
        redial(content, tracker)
        security(content, tracker)
        hostile_metadata()
        metadata_liar()
        private_magnet(content)
    finally:
        tracker.close()
        shutil.rmtree(root, ignore_errors=True)
    failed = [n for ok, n in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} passed")
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
