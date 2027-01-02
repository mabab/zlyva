"""A heavy film on an uneven swarm: how long a player waits when the swarm is fast enough.

Peers differ 80 times in speed and change it every few seconds, as in a real swarm; together they
give about a third more than the film needs. A reader takes the film at its own pace with the
64 MB buffer of a TV player.

    heavy.py [--piece MB] [--seconds N] [--binary PATH]
"""

import argparse
import os
import random
import shutil
import tempfile
import threading
import time
import urllib.request

from shaped import ShapedSeeder
from swarm import Server, Tracker, binary, make_torrent, random_file

MB = 1 << 20
RATES = [2.4, 1.8, 1.4, 1.1, 0.9, 0.7, 0.6, 0.5, 0.4, 0.4, 0.3, 0.2, 0.1, 0.05, 0.03]  # MB/s
MOODS = [1.5, 1.3, 1.0, 1.0, 0.5, 0.05]
BUFFER = 64 * MB
TRACE = os.environ.get("TRACE")


def moody(seeders, seed, stop):
    dice = random.Random(seed)
    while not stop.wait(3):
        for s, rate in zip(seeders, RATES):
            s.rate = max(rate * dice.choice(MOODS), 0.01) * MB


def watch(server, info_hash, offset, pace, seconds):
    got, stop, slow = [0], threading.Event(), []
    request = urllib.request.Request(server.url + server.stream_url(info_hash, 1), headers={"Range": f"bytes={offset}-"})
    response = urllib.request.urlopen(request, timeout=60)
    began, played, last = time.time(), 0.0, time.time()
    loaded = server.api("/torrents", {"action": "get", "hash": info_hash}).get("loaded_size", 0)

    def read():
        while not stop.is_set():
            if got[0] - played > BUFFER:
                time.sleep(0.01)
                continue
            at = time.time()
            data = response.read1(256 << 10)
            if not data:
                return
            if time.time() - at > 0.7:
                slow.append(round(time.time() - at, 1))
            got[0] += len(data)

    thread = threading.Thread(target=read, daemon=True)
    thread.start()
    playing, start, stalls, since = False, None, [], began
    noted = 0
    while time.time() - began < seconds:
        time.sleep(0.02)
        if TRACE and time.time() - noted > 1:
            noted = time.time()
            pieces = server.api("/cache", {"action": "get", "hash": info_hash})["Pieces"]
            size = server.piece
            first = (offset + got[0]) // size
            state = server.api("/torrents", {"action": "get", "hash": info_hash})
            held = [round(100 * pieces.get(str(first + k), {}).get("Size", 0) / size) for k in range(8)]
            print(f"     {noted - began:4.1f}s {'plays' if playing else 'WAITS'} delivered {got[0] / MB:5.1f} (in piece {100 * ((offset + got[0]) % size) // size} %), "
                  f"fetched {(state.get('loaded_size', 0) - loaded) / MB:5.1f} at {state.get('download_speed', 0) / MB:4.1f}, pieces from here {held}, peers {state.get('active_peers')}", flush=True)
        now = time.time()
        if playing:
            played += (now - last) * pace
            if played >= got[0]:
                played, playing, since = float(got[0]), False, now
        elif got[0] - played >= pace * (1.5 if start is None else 5):
            playing = True
            if start is None:
                start = now - began
            else:
                stalls.append(round(now - since, 1))
        last = now
    if not playing:
        stalls.append(round(time.time() - since, 1))
    stop.set()
    thread.join(10)
    response.close()
    loaded = server.api("/torrents", {"action": "get", "hash": info_hash}).get("loaded_size", 0) - loaded
    print(f"   start {start or seconds:5.1f} s, stops {len(stalls)} for {sum(stalls):5.1f} s {stalls}, longest read {max(slow, default=0)} s, "
          f"reads over 0.7 s {len(slow)}, fetched {loaded / seconds / MB:.1f} MB/s", flush=True)
    return start or seconds, sum(stalls)


def main():
    args = argparse.ArgumentParser()
    args.add_argument("--piece", type=int, default=16)
    args.add_argument("--seconds", type=int, default=20)
    args.add_argument("--pace", type=float, default=7.5)
    args.add_argument("--binary", default="")
    args.add_argument("--forgets", type=int, default=0, help="one request in N is never answered")
    args.add_argument("--seed", type=int, default=7)
    args = args.parse_args()
    root = tempfile.mkdtemp(prefix="zlyva-heavy-")
    film = os.path.join(root, "film.mkv")
    random_file(film, 2048 * MB)
    tracker = Tracker()
    torrent, info_hash = make_torrent(film, tracker.url, args.piece * MB)
    seeders = [ShapedSeeder(torrent, film, rate * MB, 0.06, forgets=args.forgets) for rate in RATES]
    tracker.peers[bytes.fromhex(info_hash)] = {(s.host, s.port) for s in seeders}
    stop = threading.Event()
    threading.Thread(target=moody, args=(seeders, args.seed, stop), daemon=True).start()
    server = Server(args.binary or binary(), args=["--log", "info", "--ffmpeg", "off", "--memory-limit", "512M"])
    server.piece = args.piece * MB
    try:
        settings = server.api("/settings", {"action": "get"})
        server.api("/settings", {"action": "set", "sets": {**settings, "UseDisk": True, "CacheSize": 4096 * MB}})
        server.upload(torrent, save=False)
        time.sleep(3)
        totals = [watch(server, info_hash, at * MB + 1000000, args.pace * MB, args.seconds) for at in (600, 1100, 1600)]
        useful = server.api("/torrents", {"action": "get", "hash": info_hash})["loaded_size"]
        twice = sum(s.sent for s in seeders) / useful * 100 - 100
        print(f"{args.piece} MB pieces, {twice:.1f} % sent in vain: start {sum(t[0] for t in totals) / 3:.1f} s, stopped {sum(t[1] for t in totals):.1f} s")
    finally:
        stop.set()
        server.stop()
        for s in seeders:
            s.close()
        tracker.close()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
