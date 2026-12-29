#!/usr/bin/env python3
"""The peer port against peers that mean harm: a uTP client written here, byte by byte.

Everything stays on this machine.
"""

import os
import random
import shutil
import socket
import struct
import tempfile
import threading
import time
import urllib.request

import test_utp as utp
from swarm import Seeder, Server, Tracker, free_port
from test_e2e import MB, RESULTS, check

DATA, FIN, STATE, RESET, SYN = range(5)


def packet(kind, connection, seq, ack, window, payload=b"", sack=None):
    head = struct.pack(">BBHIIIHH", (kind << 4) | 1, 1 if sack is not None else 0, connection & 0xFFFF,
                       int(time.time() * 1e6) & 0xFFFFFFFF, 0, window, seq & 0xFFFF, ack & 0xFFFF)
    if sack is not None:
        head += bytes([0, len(sack)]) + sack
    return head + payload


def parse(data):
    first, extension, _, _, _, _, seq, _ = struct.unpack(">BBHIIIHH", data[:20])
    return {"kind": first >> 4, "seq": seq, "payload": data[20:] if extension == 0 else b""}


class Conn:
    def __init__(self, port, window=1 << 20):
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.settimeout(1)
        self.address = ("127.0.0.1", port)
        self.connection, self.seq = random.randrange(65536), 1
        # Sent again if unanswered, as clients do: a datagram can be lost when hundreds open at once.
        for attempt in range(5):
            self.socket.sendto(packet(SYN, self.connection, self.seq, 0, window), self.address)
            try:
                self.first = parse(self.socket.recv(2048))["seq"]
                break
            except socket.timeout:
                if attempt == 4:
                    raise
        self.ack = (self.first - 1) & 0xFFFF

    def send(self, kind, ack=None, window=0, payload=b"", sack=None):
        seq = self.seq + 1
        if kind in (DATA, FIN):
            self.seq += 1
        self.socket.sendto(packet(kind, self.connection + 1, seq, self.ack if ack is None else ack, window,
                                  payload, sack), self.address)


class World:
    """A server that has one torrent and knows its peer port."""

    def __init__(self, film):
        self.port = free_port()
        self.hash = film.hash
        self.server = Server(utp.binary(), args=["--peer-port", str(self.port), "--log", "warn"])
        self.server.upload(film.torrent)
        time.sleep(0.3)

    def handshake(self):
        return (b"\x13BitTorrent protocol" + bytes([0, 0, 0, 0, 0, 0x10, 0, 4]) + bytes.fromhex(self.hash)
                + b"-XX0001-" + os.urandom(12))

    def answers_utp(self):
        try:
            peer = Conn(self.port)
            peer.send(DATA, window=1 << 20, payload=self.handshake())
            for _ in range(5):
                if parse(peer.socket.recv(2048))["kind"] == DATA:
                    peer.send(RESET)
                    return True
        except OSError:
            pass
        return False


def message(body):
    return struct.pack(">I", len(body)) + body


@check("acknowledging what was never sent does not bring the server down")
def bad_acks(film, tracker):
    world = World(film)
    try:
        # The failure needs our sequence numbers to be about to wrap.
        for _ in range(3000):
            peer = Conn(world.port)
            if 63800 <= peer.first <= 65500:
                break
            peer.send(RESET)
        peer.send(DATA, window=1, payload=world.handshake() + message(b"\x14\x00d1:md11:ut_metadatai2eee"))
        time.sleep(0.05)
        for _ in range(4):
            peer.send(DATA, window=1, payload=message(b"\x14\x01d8:msg_typei0e5:piecei0ee") * 4)
        for i in range(6000):
            peer.send(STATE, window=1 + i % 2)
            time.sleep(0.0001)
        base = peer.first - 1
        for ack, sack in ((1000, None), (2000, None), (2000, b"\x07\0\0\0")):
            peer.send(STATE, ack=base + ack, window=0, sack=sack)
            time.sleep(0.05)
        time.sleep(1)
        assert world.server.process.poll() is None, "the server exited"
        assert world.answers_utp()
    finally:
        world.server.stop()


@check("abandoned connections are freed, so they cannot use up uTP")
def abandoned(film, tracker):
    world = World(film)

    def abandon():
        peer = Conn(world.port, window=50)
        peer.send(DATA, window=50, payload=os.urandom(96))
        for _ in range(6):
            got = parse(peer.socket.recv(2048))
            if got["kind"] == DATA:
                break
        else:
            return
        for _ in range(2):
            peer.send(DATA, ack=got["seq"] - 1, window=0, payload=os.urandom(500))
        time.sleep(0.003)
        peer.send(STATE, ack=got["seq"] + 200, window=0)

    try:
        assert world.answers_utp()
        for _ in range(700):
            try:
                abandon()
            except OSError:
                break
        began = time.time()
        while not world.answers_utp():
            assert time.time() - began < 45, "uTP still refused 45 s after the attack"
            time.sleep(2)
        return f"answers again after {time.time() - began:.0f} s"
    finally:
        world.server.stop()


@check("a flood of connection requests leaves incoming TCP alone")
def syn_flood(film, tracker):
    world = World(film)

    def tcp_answers():
        try:
            with socket.create_connection(("127.0.0.1", world.port), timeout=2) as peer:
                peer.settimeout(2)
                peer.sendall(world.handshake())
                return peer.recv(68)[:1] == b"\x13"
        except OSError:
            return False

    stop = threading.Event()

    def flood():
        sockets = [socket.socket(socket.AF_INET, socket.SOCK_DGRAM) for _ in range(200)]
        for one in sockets:
            one.setblocking(False)
        while not stop.is_set():
            try:
                random.choice(sockets).sendto(packet(SYN, random.randrange(65536), 1, 0, 0),
                                              ("127.0.0.1", world.port))
            except OSError:
                pass
            time.sleep(1 / 600)

    thread = threading.Thread(target=flood)
    try:
        thread.start()
        time.sleep(2)
        accepted = 0
        for _ in range(50):
            accepted += tcp_answers()
            time.sleep(0.05)
        assert accepted >= 48, f"only {accepted}/50 TCP peers got in"
        return f"{accepted}/50 TCP peers accepted"
    finally:
        stop.set()
        thread.join()
        world.server.stop()


@check("strangers cannot pin much memory with data that has gaps")
def gaps(film, tracker):
    world = World(film)
    try:
        before = world.server.rss()
        peers = []
        for _ in range(192):
            peer = Conn(world.port)
            peer.send(DATA, payload=b"\0")
            peers.append(peer)
        junk = os.urandom(9100)
        peak = before
        for k in range(740):
            for peer in peers:
                try:
                    peer.socket.sendto(packet(DATA, peer.connection + 1, 4 + k, peer.ack, 0, junk), peer.address)
                except OSError:
                    time.sleep(0.001)
            if k % 20 == 0:
                peak = max(peak, world.server.rss())
                time.sleep(0.01)
        grown = (max(peak, world.server.rss()) - before) / MB
        assert grown < 64, f"grew by {grown:.0f} MB"
        return f"+{grown:.0f} MB for 192 strangers"
    finally:
        world.server.stop()


@check("switching uTP off in the middle of a film does not stall it")
def switch_off_mid_play(film, tracker):
    seeder = Seeder(film.torrent, film.dir, transport="both", rate=2 * MB)
    server = Server(utp.binary())
    try:
        settings = server.api("/settings", {"action": "get"})
        server.api("/settings", {"action": "set", "sets": {**settings, "DisableTCP": True}})
        tracker.peers[bytes.fromhex(film.hash)] = {("127.0.0.1", seeder.port)}
        server.upload(film.torrent)
        stream = urllib.request.urlopen(server.url + server.stream_url(film.hash, 1), timeout=120)
        read = len(stream.read(4 * MB))
        server.api("/settings", {"action": "set", "sets": {**settings, "DisableUTP": True}})
        worst = 0
        while read < 20 * MB:
            began = time.time()
            got = stream.read(256 * 1024)
            assert got
            read += len(got)
            worst = max(worst, time.time() - began)
        assert worst < 5, f"stalled for {worst:.0f} s"
        assert seeder.transports() == {"tcp"}, seeder.transports()
        return f"longest pause {worst:.1f} s"
    finally:
        server.stop()
        seeder.close()


def main(only):
    root = tempfile.mkdtemp(prefix="zlyva-hostile-")
    tracker = Tracker()
    film = utp.Film(root, tracker)
    checks = [bad_acks, abandoned, syn_flood, gaps, switch_off_mid_play]
    try:
        for one in checks:
            if not only or one.__name__ in only:
                one(film, tracker)
    finally:
        tracker.close()
        shutil.rmtree(root, ignore_errors=True)
    passed = sum(ok for ok, _ in RESULTS)
    print(f"{passed}/{len(RESULTS)} passed", flush=True)
    return 0 if passed == len(RESULTS) else 1


if __name__ == "__main__":
    import sys

    raise SystemExit(main(sys.argv[1:]))
