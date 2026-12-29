"""A running server with a few films of our own making, to click through by hand.

    harness/run.sh demo

Everything is local: a test tracker, seeders with the speed and ping of peers on the internet (a
few slow ones for a film, libtorrent for the series) and generated pictures with the time burned in, so that a jump can be checked by eye.
"""

import os
import signal
import sys
import time

from shaped import ShapedSeeder
from swarm import Seeder, Server, Tracker, binary, make_torrent
from test_remux import MEDIA, ffmpeg, lavfi

DEMO = os.path.join(MEDIA, "demo")


def subtitles(path, seconds, text):
    stamp = lambda s: f"00:{s // 60:02}:{s % 60:02},000"
    with open(path, "w") as out:
        for i, start in enumerate(range(2, seconds - 4, 5), 1):
            out.write(f"{i}\n{stamp(start)} --> {stamp(start + 4)}\n{text} на {start // 60}:{start % 60:02}\n"
                      f"<i>другий рядок, щоб бачити перенесення</i>\n\n")


def video(size, seconds, codec="h264"):
    source = lavfi(f"testsrc2=size={size}:rate=24000/1001:duration={seconds}")
    encoder = {
        "h264": ["-c:v", "libx264", "-preset", "veryfast", "-crf", "23", "-g", "96", "-bf", "3"],
        "hevc": ["-c:v", "libx265", "-preset", "ultrafast", "-tag:v", "hvc1", "-x265-params",
                 "log-level=error:keyint=96"],
    }[codec]
    return source, [*encoder, "-pix_fmt", "yuv420p"]


def tone(hz, seconds):
    # A beep every second says at a glance whether sound follows the picture.
    return lavfi(f"sine=frequency={hz}:beep_factor=4:sample_rate=48000:duration={seconds}")


def film(path, size, seconds, codec="h264", audio=(("aac", "ukr", "Дубляж"),), subs=False):
    if os.path.exists(path):
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    source, encoder = video(size, seconds, codec)
    inputs, maps, options = [*source], ["-map", "0:v"], [*encoder]
    for n, (kind, language, title) in enumerate(audio):
        inputs += tone(440 + 220 * n, seconds)
        maps += ["-map", f"{n + 1}:a"]
        options += [f"-c:a:{n}", kind, f"-b:a:{n}", "192k", f"-metadata:s:a:{n}", f"language={language}",
                    f"-metadata:s:a:{n}", f"title={title}"]
    if subs:
        for n, (language, text) in enumerate((("ukr", "Український субтитр"), ("eng", "English subtitle"))):
            srt = f"{path}.{language}.srt"
            subtitles(srt, seconds, text)
            inputs += ["-i", srt]
            maps += ["-map", f"{len(audio) + 1 + n}:s"]
            options += [f"-metadata:s:s:{n}", f"language={language}"]
        options += ["-c:s", "srt"]
    ffmpeg(*inputs, *maps, *options, "-ac", "2", path)
    if subs:
        for language in ("ukr", "eng"):
            os.remove(f"{path}.{language}.srt")


def make_demo():
    long_film = os.path.join(DEMO, "Тіні забутих злив (2024) 1080p WEB-DL.mkv")
    film(long_film, "1920x1080", 600, audio=(("aac", "ukr", "Дубляж"), ("ac3", "eng", "Original")), subs=True)
    series = os.path.join(DEMO, "Краплі.S01.720p.WEB-DL")
    for episode in (1, 2, 3):
        film(os.path.join(series, f"Краплі.S01E{episode:02}.720p.mkv"), "1280x720", 90, subs=True)
    hevc = os.path.join(DEMO, "Після грози (2025) 1080p HEVC.mkv")
    film(hevc, "1920x1080", 120, codec="hevc", audio=(("eac3", "ukr", "Дубляж"),))
    plain = os.path.join(DEMO, "Короткий метр.mp4")
    if not os.path.exists(plain):
        source, encoder = video("1280x720", 45)
        ffmpeg(*source, *tone(440, 45), *encoder, "-c:a", "aac", "-movflags", "+faststart", plain)
    return [long_film, series, hevc, plain]


def main():
    port = int(os.environ.get("ZLYVA_DEMO_PORT", "8095"))
    paths = make_demo()
    tracker = Tracker()
    server = Server(binary(), port=port)
    seeders = []
    server.api("/settings", {"action": "set", "sets": {"CacheSize": 128 * 1024 * 1024}})
    for path in paths:
        torrent, info_hash = make_torrent(path, tracker.url)
        if os.path.isdir(path):
            seeders.append(Seeder(torrent, DEMO, rate=6_000_000))
        else:
            # Four peers at 1.5 MB/s, 40 ms away.
            peers = [ShapedSeeder(torrent, path, 1_500_000, 0.04) for _ in range(4)]
            tracker.peers[bytes.fromhex(info_hash)] = {("127.0.0.1", p.port) for p in peers}
            seeders.extend(peers)
        server.upload(torrent)
    print(f"ready: {server.url}  (log: {server.log_path})", flush=True)

    def finish(*_):
        server.stop()
        for seeder in seeders:
            seeder.close()
        tracker.close()
        sys.exit(0)

    signal.signal(signal.SIGTERM, finish)
    signal.signal(signal.SIGINT, finish)
    while server.process.poll() is None:
        time.sleep(1)
    print("the server stopped", flush=True)
    sys.exit(1)


if __name__ == "__main__":
    main()
