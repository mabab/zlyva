"""Throughput and CPU cost: one unlimited seeder, sequential read of a large file."""

import shutil
import sys
import tempfile
import time
import urllib.request

from swarm import Seeder, Server, Tracker, binary, make_torrent, random_file

MB = 1 << 20


def main():
    size = int(sys.argv[1]) * MB if len(sys.argv) > 1 else 1024 * MB
    piece = int(sys.argv[2]) * 1024 if len(sys.argv) > 2 else 2 * MB
    root = tempfile.mkdtemp(prefix="zlyva-perf-")
    tracker = Tracker()
    path = random_file(f"{root}/film/Film.mkv", size)
    torrent, info_hash = make_torrent(path, tracker.url, piece_size=piece)
    seeder = Seeder(torrent, f"{root}/film")
    server = Server(binary(), args=["--cache", "128M", "--log", "debug"])
    try:
        server.upload(torrent)
        server.read(info_hash, 1, 0, MB)
        time.sleep(1)
        cpu = server.cpu_seconds()
        began = time.time()
        done, marks = 0, []
        with urllib.request.urlopen(server.url + server.stream_url(info_hash, 1)) as response:
            while chunk := response.read(MB):
                done += len(chunk)
                marks.append(time.time() - began)
        seconds = time.time() - began
        used = server.cpu_seconds() - cpu
        quarter = len(marks) // 4
        print(f"{done / MB:.0f} MB in {seconds:.2f} s = {done / MB / seconds:.0f} MB/s "
              f"(first quarter {quarter / marks[quarter]:.0f}, last quarter "
              f"{quarter / (marks[-1] - marks[-quarter - 1]):.0f}); CPU {used:.2f} s = "
              f"{used * 1000 / (done / MB):.1f} ms/MB; RSS {server.rss() / MB:.0f} MB")
    finally:
        server.stop()
        seeder.close()
        tracker.close()
        shutil.rmtree(root, ignore_errors=True)


main()
