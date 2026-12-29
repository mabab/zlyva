"""Repackaging checked against the originals with ffprobe: every packet, every timestamp."""

import json
import os
import shutil
import subprocess
import tempfile
import time

from swarm import Seeder, Server, Tracker, binary, make_torrent

HERE = os.path.dirname(os.path.abspath(__file__))
MEDIA = os.path.join(HERE, "media")
SRT = """1
00:00:01,000 --> 00:00:04,000
Перший рядок субтитрів

2
00:00:12,500 --> 00:00:15,000
<i>Другий</i> рядок
"""


def ffmpeg(*args):
    subprocess.run(["ffmpeg", "-v", "error", "-y", *args], check=True)


def lavfi(spec):
    return ["-f", "lavfi", "-i", spec]


def make_media():
    """Small files covering the codecs releases use, B-frames and open GOPs included."""
    os.makedirs(MEDIA, exist_ok=True)
    subs = os.path.join(MEDIA, "subs.srt")
    with open(subs, "w") as out:
        out.write(SRT)
    video = lambda size, rate, seconds: lavfi(f"testsrc2=size={size}:rate={rate}:duration={seconds}")
    tone = lambda hz, seconds: lavfi(f"sine=frequency={hz}:sample_rate=48000:duration={seconds}")
    recipes = {
        "h264": [*video("1280x720", "24000/1001", 30), *tone(440, 30), *tone(880, 30), "-i", subs,
                 "-map", "0:v", "-map", "1:a", "-map", "2:a", "-map", "3:s",
                 "-c:v", "libx264", "-preset", "veryfast", "-bf", "3", "-g", "48", "-pix_fmt", "yuv420p",
                 "-c:a:0", "aac", "-b:a:0", "128k", "-c:a:1", "ac3", "-b:a:1", "192k", "-c:s", "srt",
                 "-metadata:s:a:0", "language=ukr", "-metadata:s:a:0", "title=Дубляж",
                 "-metadata:s:a:1", "language=eng", "-metadata:s:s:0", "language=ukr"],
        "hevc": [*video("960x540", 25, 20), *tone(330, 20), "-map", "0:v", "-map", "1:a",
                 "-c:v", "libx265", "-preset", "ultrafast", "-x265-params",
                 "log-level=error:keyint=50:bframes=4:open-gop=1", "-pix_fmt", "yuv420p",
                 "-c:a", "eac3", "-b:a", "384k", "-ac", "6"],
        "av1": [*video("640x360", 30, 20), *tone(550, 20), "-map", "0:v", "-map", "1:a", "-map", "1:a",
                "-c:v", "libsvtav1", "-preset", "12", "-g", "60", "-c:a:0", "libopus", "-c:a:1", "flac"],
        # Eight seconds without sound in the middle, as a badly cut release has.
        "gap": [*video("640x360", 25, 20), *tone(660, 20), "-map", "0:v", "-map", "1:a",
                "-c:v", "libx264", "-preset", "veryfast", "-g", "50", "-pix_fmt", "yuv420p",
                "-af", "aselect='lt(t,6)+gte(t,14)'", "-c:a", "ac3", "-b:a", "192k"],
    }
    paths = {}
    for name, recipe in recipes.items():
        paths[name] = os.path.join(MEDIA, "hevc-surround.mkv" if name == "hevc" else f"{name}.mkv")
        if not os.path.exists(paths[name]):
            ffmpeg(*recipe, paths[name])
    return paths


def packets(path, stream):
    """(presentation time, size, is key) of every packet of one stream."""
    out = subprocess.run(
        ["ffprobe", "-v", "error", "-select_streams", stream, "-show_packets",
         "-show_entries", "packet=pts_time,size,flags", "-of", "json", path],
        check=True, capture_output=True, text=True).stdout
    return [(float(p["pts_time"]), int(p["size"]), p["flags"][0] == "K") for p in json.loads(out)["packets"]]


def decode_errors(path):
    result = subprocess.run(["ffmpeg", "-v", "error", "-i", path, "-f", "null", "-"],
                            capture_output=True, text=True)
    return result.stderr.strip() or (result.returncode and f"exit {result.returncode}") or ""


def fetch(server, path):
    code, _, body = server.request(path)
    assert code == 200, (path, code, body[:200])
    return body


def check_file(server, name, path, info_hash, root):
    base = f"/remux/{info_hash}/1"
    began = time.time()
    info = json.loads(fetch(server, base))
    prepared = time.time() - began
    duration = info["duration"]
    assert info["parts"][0] == 0 and info["parts"] == sorted(info["parts"]), info["parts"]
    report = []
    tracks = [(info["video"], "v:0")] + [(a, f"a:{i}") for i, a in enumerate(info["audio"])]
    for track, stream in tracks:
        assert track["mime"], (name, stream, track["codec"])
        out = os.path.join(root, f"{name}-{track['track']}.mp4")
        with open(out, "wb") as file:
            file.write(fetch(server, f"{base}/init?track={track['track']}"))
            for part in range(len(info["parts"])):
                file.write(fetch(server, f"{base}/segment?track={track['track']}&part={part}"))
        original, repackaged = packets(path, stream), packets(out, stream[0] + ":0")
        label = f"{name} {track['codec']}"
        assert len(repackaged) == len(original), (label, len(original), len(repackaged))
        assert [p[1] for p in repackaged] == [p[1] for p in original], f"{label}: sample sizes differ"
        # Timestamps may move by the container's millisecond rounding, never more. ffmpeg shifts
        # everything by the reordering delay when composition offsets are negative (as CMAF
        # allows and browsers read correctly), so the shift is taken out: it must be constant.
        shift = original[0][0] - repackaged[0][0]
        assert abs(shift) < 0.25, (label, shift)
        worst = max(abs(a[0] - b[0] - shift) for a, b in zip(original, repackaged))
        limit = 0.0015 if stream[0] == "v" else 0.03
        assert worst <= limit, (label, f"timestamps off by up to {worst:.4f}s")
        if stream[0] == "v":
            assert [p[2] for p in repackaged] == [p[2] for p in original], f"{label}: keyframe flags differ"
        errors = decode_errors(out)
        assert not errors, (label, errors[:400])
        report.append(f"{track['codec']} {len(original)}p ±{worst * 1000:.1f}ms")
    assert abs(duration - max(p[0] for p in packets(path, "v:0"))) < 0.2, duration
    return info, f"prepared in {prepared:.2f}s, {len(info['parts'])} parts: " + ", ".join(report)


def check_subtitles(server, info, info_hash):
    base = f"/remux/{info_hash}/1"
    track = info["subtitles"][0]["track"]
    cues = []
    for part in range(len(info["parts"])):
        cues += json.loads(fetch(server, f"{base}/cues?track={track}&part={part}"))
    assert [c["text"] for c in cues] == ["Перший рядок субтитрів", "<i>Другий</i> рядок"], cues
    assert abs(cues[1]["start"] - 12.5) < 0.01 and abs(cues[1]["end"] - 15) < 0.01, cues


def check_surround(server, info, info_hash, root):
    """5.1 sound stays 5.1 through the conversion."""
    track = info["audio"][0]["track"]
    status, _, converted = server.request(f"/remux/{info_hash}/1/audio?track={track}&from=5")
    out = os.path.join(root, "surround.mp4")
    with open(out, "wb") as file:
        file.write(converted)
    stream = json.loads(subprocess.run(
        ["ffprobe", "-v", "error", "-show_streams", "-of", "json", out],
        capture_output=True, check=True, text=True).stdout)["streams"][0]
    assert status == 200 and stream["codec_name"] == "aac", (status, stream["codec_name"])
    assert stream["channels"] == 6 and stream["channel_layout"] == "5.1" and not decode_errors(out), stream


def check_gap(server, info, info_hash, root):
    """A hole in the source stays a hole, so the sound after it stays with its picture."""
    track = info["audio"][0]["track"]
    status, headers, converted = server.request(f"/remux/{info_hash}/1/audio?track={track}&from=0")
    assert status == 200 and float(headers["x-start"]) < 0.1, (status, headers["x-start"])
    out = os.path.join(root, "gap.mp4")
    with open(out, "wb") as file:
        file.write(converted)
    log = subprocess.run(["ffmpeg", "-i", out, "-af", "silencedetect=n=-50dB:d=1", "-f", "null", "-"],
                         capture_output=True, check=True, text=True).stderr
    edges = [float(line.split(":")[1].split("|")[0]) for line in log.splitlines() if "silence_" in line]
    assert len(edges) == 2 and abs(edges[0] - 6) < 0.3 and abs(edges[1] - 14) < 0.3, edges


def main():
    paths = make_media()
    root = tempfile.mkdtemp(prefix="zlyva-remux-")
    tracker = Tracker()
    server = Server(binary())
    seeders, failed = [], 0
    try:
        for name, path in paths.items():
            torrent, info_hash = make_torrent(path, tracker.url)
            seeders.append(Seeder(torrent, MEDIA))
            server.upload(torrent)
            try:
                info, note = check_file(server, name, path, info_hash, root)
                if name == "h264":
                    check_subtitles(server, info, info_hash)
                if name == "hevc":
                    check_surround(server, info, info_hash, root)
                if name == "gap":
                    check_gap(server, info, info_hash, root)
                print(f"PASS {name}: {note}", flush=True)
            except Exception as error:
                failed += 1
                print(f"FAIL {name}: {error}", flush=True)

        # A release folder: the film and a subtitle file in an old Cyrillic encoding.
        folder = os.path.join(root, "release", "Film 2026")
        os.makedirs(folder)
        shutil.copy(paths["h264"], os.path.join(folder, "Film.mkv"))
        with open(os.path.join(folder, "Film.ukr.srt"), "wb") as out:
            out.write(SRT.replace("і", "i").encode("cp1251"))
        torrent, info_hash = make_torrent(folder, tracker.url)
        seeders.append(Seeder(torrent, os.path.join(root, "release")))
        status = server.upload(torrent)
        ids = {f["path"].rsplit("/", 1)[1]: f["id"] for f in status["file_stats"]}
        info = json.loads(fetch(server, f"/remux/{info_hash}/{ids['Film.mkv']}"))
        assert [e["file"] for e in info["external"]] == [ids["Film.ukr.srt"]], info["external"]
        cues = json.loads(fetch(server, f"/remux/{info_hash}/{ids['Film.ukr.srt']}/cues?track=0"))
        assert cues[0]["text"] == "Перший рядок субтитрiв", cues
        beside = json.loads(fetch(server, f"/remux/{info_hash}/{ids['Film.mkv']}/external"))
        assert beside["external"] == info["external"] and beside["length"] == info["length"], beside

        # Audio conversion, from the middle of the film.
        ac3 = info["audio"][1]["track"]
        status_code, headers, converted = server.request(f"/remux/{info_hash}/{ids['Film.mkv']}/audio?track={ac3}&from=12")
        start = float(headers["x-start"])
        assert status_code == 200 and 11.5 < start <= 12, (status_code, start)
        out = os.path.join(root, "converted.mp4")
        with open(out, "wb") as file:
            file.write(converted)
        got = packets(out, "a:0")
        seconds = got[-1][0] - got[0][0]
        assert abs(seconds - (30 - start)) < 0.4 and not decode_errors(out), (seconds, decode_errors(out))
        print(f"PASS release folder: external cp1251 subtitles; AC-3 converted to AAC ({seconds:.1f}s from {start:.2f}s)")

        for bad in (f"/remux/{info_hash}/99", f"/remux/{info_hash}/{ids['Film.mkv']}/segment?track=1&part=999",
                    f"/remux/{info_hash}/{ids['Film.mkv']}/init?track=77", f"/remux/{'a' * 40}/1"):
            code = server.request(bad)[0]
            assert code == 404, (bad, code)
        code = server.request(f"/remux/{info_hash}/{ids['Film.ukr.srt']}")[0]
        assert code == 415, code
        print("PASS wrong requests are refused")

        # What only the converter can play: the studio formats of disc rips.
        studio = os.path.join(MEDIA, "studio.mkv")
        if not os.path.exists(studio):
            ffmpeg(*lavfi("testsrc2=size=320x180:rate=25:duration=8"),
                   *lavfi("sine=frequency=440:sample_rate=48000:duration=8"),
                   "-map", "0:v", "-map", "1:a", "-map", "1:a", "-map", "1:a", "-map", "1:a",
                   "-c:v", "libx264", "-preset", "veryfast", "-strict", "-2", "-ac", "2",
                   "-c:a:0", "dca", "-c:a:1", "truehd", "-c:a:2", "pcm_s24le", "-c:a:3", "libmp3lame", studio)
        torrent, info_hash = make_torrent(studio, tracker.url)
        seeders.append(Seeder(torrent, MEDIA))
        server.upload(torrent)
        info = json.loads(fetch(server, f"/remux/{info_hash}/1"))
        done = []
        for audio in info["audio"]:
            converted = fetch(server, f"/remux/{info_hash}/1/audio?track={audio['track']}&from=0")
            out = os.path.join(root, "studio.mp4")
            with open(out, "wb") as file:
                file.write(converted)
            got = packets(out, "a:0")
            assert abs(got[-1][0] - got[0][0] - 8) < 0.4 and not decode_errors(out), (audio["codec"], got[-1])
            done.append(audio["codec"])
        print("PASS converted to AAC: " + ", ".join(done))
    finally:
        if failed:
            print(open(server.log_path).read()[-3000:])
        server.stop()
        for seeder in seeders:
            seeder.close()
        tracker.close()
        shutil.rmtree(root, ignore_errors=True)
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
