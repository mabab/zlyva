"""Seek latency, memory and CPU on a shaped swarm, for this server and for TorrServer.

    bench.py                      this server
    bench.py --torrserver PATH    both, same swarm, same film, same seeks
    bench.py --disk               with a disk cache, as on a home server
"""

import argparse
import os
import random
import shutil
import statistics
import tempfile
import threading
import time
import urllib.request

from shaped import ShapedSeeder
from swarm import Server, Tracker, binary, free_port, make_torrent, random_file

MB = 1 << 20
CACHE = 96 * MB
DISK_CACHE = 384 * MB  # smaller than the film, so that old data has to make room
PLAYBACK = 60 * MB
PLAYBACK_RATE = 6 * MB  # a second of a heavy 1080p release, and then some


def start(kind, path, disk):
    if kind == "zlyva":
        server = Server(binary(), args=["--log", "info", "--ffmpeg", "off"] + ([] if disk else ["--cache", str(CACHE)]))
        if disk:
            settings = server.api("/settings", {"action": "get"})
            server.api("/settings", {"action": "set", "sets": {**settings, "UseDisk": True, "CacheSize": DISK_CACHE}})
        return server
    port = free_port()
    data = tempfile.mkdtemp(prefix="torrserver-")
    server = Server(None, data=data, port=port, argv=[path, "--port", str(port), "--ip", "127.0.0.1", "--path", data])
    settings = server.api("/settings", {"action": "get"})
    server.api("/settings", {"action": "set", "sets": {
        **settings, "CacheSize": CACHE, "DisableDHT": True, "DisableUTP": True, "ConnectionsLimit": 80,
        "DisableUPNP": True, "RetrackersMode": 0,
        **({"UseDisk": True, "CacheSize": DISK_CACHE, "TorrentsSavePath": tempfile.mkdtemp(dir=data)} if disk else {})}})
    time.sleep(1)
    return server


def seek_time(server, info_hash, offset, length=2 * MB):
    """Seconds until the first byte and until `length` bytes, over a fresh request."""
    request = urllib.request.Request(server.url + server.stream_url(info_hash, 1),
                                     headers={"Range": f"bytes={offset}-"})
    began = time.time()
    with urllib.request.urlopen(request, timeout=60) as response:
        first_byte = response.read(1)
        first = time.time() - began
        got = first_byte
        while len(got) < length:
            got += response.read(length - len(got))
    return first, time.time() - began, got


def watch_memory(server, peak, stop):
    while not stop.wait(0.2):
        peak[0] = max(peak[0], server.rss())


def play(server, info_hash, offset):
    """Reads at the pace of a player."""
    request = urllib.request.Request(server.url + server.stream_url(info_hash, 1),
                                     headers={"Range": f"bytes={offset}-"})
    began, got = time.time(), 0
    with urllib.request.urlopen(request, timeout=60) as response:
        while got < PLAYBACK:
            got += len(response.read(MB))
            time.sleep(max(0, began + got / PLAYBACK_RATE - time.time()))


def run(kind, path, torrent, info_hash, film, scenario, offsets, disk):
    print("  ..", kind, flush=True)
    name, peers, rate, rtt = scenario
    # In the container every seeder has a private address of its own, as real peers do (TorrServer
    # will not talk to loopback peers). Elsewhere they share 127.0.0.1.
    hosts = [f"10.77.0.{2 + i}" if os.environ.get("BENCH_ADDRESSES") else "127.0.0.1" for i in range(peers)]
    seeders = [ShapedSeeder(torrent, film, rate * MB / (1 + i), rtt / 1000, hosts[i]) for i in range(peers)]
    tracker = Tracker.current
    tracker.peers.clear()
    for s in seeders:
        tracker.peers.setdefault(bytes.fromhex(info_hash), set()).add((s.host, s.port))
    server = start(kind, path, disk)
    content = open(film, "rb")
    peak, stop = [0], threading.Event()
    watcher = threading.Thread(target=watch_memory, args=(server, peak, stop))
    watcher.start()
    try:
        began = time.time()
        server.upload(torrent, save=False)
        seek_time(server, info_hash, 0)
        start_latency = time.time() - began
        firsts, fills = [], []
        for offset in offsets:
            first, filled, got = seek_time(server, info_hash, offset)
            content.seek(offset)
            assert got == content.read(len(got)), f"wrong bytes at {offset}"
            firsts.append(first)
            fills.append(filled)
        play(server, info_hash, 100 * MB)
        time.sleep(3 + (DISK_CACHE if disk else CACHE) / MB / 4)  # let the read-ahead fill, then nothing should happen
        cpu_before = server.cpu_seconds()
        time.sleep(5)
        idle_cpu = (server.cpu_seconds() - cpu_before) / 5 * 100
        return {
            "start": start_latency,
            "seek": statistics.median(firsts),
            "seek_p90": sorted(firsts)[int(len(firsts) * 0.9) - 1],
            "fill": statistics.median(fills),
            "rss": server.rss() / MB,
            "peak": peak[0] / MB,
            "cpu": server.cpu_seconds(),
            "idle_cpu": idle_cpu,
            "downloaded": sum(s.sent for s in seeders) / MB,
        }
    finally:
        stop.set()
        watcher.join()
        content.close()
        server.stop()
        for s in seeders:
            s.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--torrserver")
    parser.add_argument("--seeks", type=int, default=12)
    parser.add_argument("--disk", action="store_true")
    args = parser.parse_args()
    root = tempfile.mkdtemp(prefix="zlyva-bench-")
    Tracker.current = tracker = Tracker()
    film = random_file(f"{root}/film/Film.mkv", 700 * MB, 9)
    torrent, info_hash = make_torrent(film, tracker.url, piece_size=4 * MB)
    rng = random.Random(11)
    offsets = [rng.randrange(16, 680) * MB + rng.randrange(MB) for _ in range(args.seeks)]
    # name, peers, fastest peer MB/s (the others get 1/2, 1/3, ...), round trip ms
    scenarios = [("few fast peers", 4, 4, 40), ("many slow peers", 12, 1.5, 120)]
    servers = [("zlyva", None)] + ([("torrserver", args.torrserver)] if args.torrserver else [])
    try:
        for scenario in scenarios:
            print(f"\n{scenario[0]}: {scenario[1]} peers, up to {scenario[2]} MB/s each, RTT {scenario[3]} ms")
            for kind, path in servers:
                r = run(kind, path, torrent, info_hash, film, scenario, offsets, args.disk)
                print(f"  {kind:11} start {r['start']:5.2f} s | seek first byte median {r['seek']:5.2f} s, "
                      f"p90 {r['seek_p90']:5.2f} s | 2 MB after seek {r['fill']:5.2f} s | RSS {r['rss']:4.0f} MB, peak {r['peak']:4.0f} | "
                      f"CPU {r['cpu']:5.1f} s, idle {r['idle_cpu']:4.1f}% | downloaded {r['downloaded']:5.0f} MB")
    finally:
        tracker.close()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
