# Zlyva

[Українською](README.uk.md)

A self-hosted torrent streaming server and a TorrServer alternative: it plays a film from a torrent
while it is still downloading. It speaks the TorrServer MatriX HTTP API, so TV apps, Lampa and other
TorrServer clients work with it unchanged. [Website](https://mabab.github.io/zlyva/).

One static binary of 5 to 6 MB, written in Rust with its own BitTorrent engine.

*Zlyva* (Злива) is Ukrainian for a downpour: a film gathers from many drops, pours where you are
looking (a seek moves the whole download at once) and does not pool (what you have watched leaves
memory first).

![Library](docs/img/library.png)

| Film page | Player |
|---|---|
| ![Film page](docs/img/film.png) | ![Player](docs/img/player.png) |

This is a young project with one author and one household of real use. TorrServer has years of it.
Read [what is missing](#what-is-missing) before you switch.

## Install

Every [release](https://github.com/mabab/zlyva/releases/latest) has static Linux binaries for
x86-64, arm64 and armv7, the installer and their checksums.

### Linux with systemd

```bash
arch=x86_64   # or aarch64, armv7
base=https://github.com/mabab/zlyva/releases/latest/download
curl -fsSLO "$base/zlyva-linux-$arch" -fsSLO "$base/install.sh" -fsSLO "$base/SHA256SUMS"
sha256sum -c --ignore-missing SHA256SUMS
sudo sh install.sh --auth tv:choose-a-password
```

The installer creates a separate user and a sandboxed service and checks that the server answers.
Running it again updates the binary and keeps the password. `--uninstall` removes the service and
keeps the data in `/var/lib/zlyva`. Other options: `--port`, `--peer-port`, `--cache-dir`.

### Docker

Put the release binaries into `dist/` of a checkout (or build them, see below), then:

```bash
docker build -t zlyva .
```

```bash
docker run -d --name zlyva -p 8090:8090 -v zlyva:/data zlyva
```

The image with ffmpeg is about 120 MB; `--target slim` gives the 5 MB image without it. To take
TorrServer's place in `docker compose`, see [deploy/docker-compose.yml](deploy/docker-compose.yml).

### From source

Needs Rust, `cargo-zigbuild` and zig:

```bash
scripts/build-release.sh
```

## Use

Open `http://your-server:8090`: add a magnet link, an info hash or a `.torrent` file, then watch in
the browser or take the link for an external player (M3U). The web interface is in Ukrainian.

In the browser an MKV file is not transcoded: the server only repackages it, the picture is the
original one. Sound that browsers cannot decode (AC-3, E-AC-3, DTS) is converted by `ffmpeg` when
it is installed.

Player keys: space pauses, arrows seek 10 s and change volume, J/L 30 s, 0–9 jump to a tenth of the
film, C subtitles, `-` `=` their size, `[` `]` their delay, `,` `.` speed, I statistics, F full
screen, N next episode, Esc back. On a phone a tap shows the controls and a double tap at the side
seeks 10 s.

## Options

Every option can also be set as the environment variable `ZLYVA_<NAME>`.

| Option | Meaning | Default |
|---|---|---|
| `--listen` | HTTP address | `0.0.0.0:8090` |
| `--data` | settings, torrent list and disk cache | `./zlyva-data` |
| `--cache` | memory cache, until changed in the settings | `256M` |
| `--memory-limit` | ceiling for the memory cache | none |
| `--peer-port` | port for incoming peers, TCP and UDP (uTP, DHT) | any |
| `--auth user:password` | require a password | off |
| `--allow-host` | names the server is opened by, besides IP addresses | none |
| `--allow-origin` | a web page elsewhere that may call the server | none |
| `--ffmpeg` | path to ffmpeg, or `off` | from `PATH` |
| `--no-dht`, `--no-default-trackers` | do not look for peers there | off |

Do not expose port 8090 to the internet without a password.

A torrent cannot send the server after things on your network. A tracker of your own at home has to
be named by an IP address or a local name (`nas`, `tracker.lan`) and end in `/announce`; a public
domain name that resolves into your network is refused.

With the disk cache on (settings `UseDisk` and `TorrentsSavePath`) the server reads far ahead onto
disk and keeps at most 64 MB of pieces in memory.

## Compared with TorrServer

Checked against TorrServer MatriX (source at commit 608b05e, December 2026). TorrServer is the
project that made this way of watching popular, and Zlyva copies its API on purpose.

### Measured

One 700 MB film, 12 random seeks and ten seconds of playback, in a Linux container on arm64, the median of three runs. "Seek" is the median time to the first byte after a jump.

| Swarm | Cache | Server | Start | Seek | 2 MB after seek | Memory, after / peak | CPU | Downloaded |
|---|---|---|---|---|---|---|---|---|
| 4 peers, 4 to 1 MB/s, 40 ms | 96 MB in memory | Zlyva | 0.58 s | 0.05 s | 0.31 s | 24 / 101 MB | 2.3 s | 127 MB |
| 4 peers, 4 to 1 MB/s, 40 ms | 96 MB in memory | TorrServer | 0.56 s | 0.47 s | 0.81 s | 52 / 143 MB | 2.2 s | 160 MB |
| 12 peers, 1.5 to 0.1 MB/s, 120 ms | 96 MB in memory | Zlyva | 1.08 s | 0.13 s | 0.74 s | 24 / 96 MB | 4.4 s | 123 MB |
| 12 peers, 1.5 to 0.1 MB/s, 120 ms | 96 MB in memory | TorrServer | 2.41 s | 1.25 s | 3.13 s | 46 / 141 MB | 2.7 s | 97 MB |
| 4 peers, 4 to 1 MB/s, 40 ms | 384 MB on disk | Zlyva | 0.60 s | 0.05 s | 0.29 s | 24 / 73 MB | 2.7 s | 123 MB |
| 4 peers, 4 to 1 MB/s, 40 ms | 384 MB on disk | TorrServer | 0.63 s | 0.44 s | 0.78 s | 39 / 66 MB | 2.3 s | 161 MB |
| 12 peers, 1.5 to 0.1 MB/s, 120 ms | 384 MB on disk | Zlyva | 1.16 s | 0.14 s | 0.72 s | 23 / 72 MB | 4.4 s | 121 MB |
| 12 peers, 1.5 to 0.1 MB/s, 120 ms | 384 MB on disk | TorrServer | 2.14 s | 1.01 s | 2.49 s | 27 / 67 MB | 3.2 s | 99 MB |

Seeking is where the difference is. TorrServer's numbers on the slow swarm also vary a lot between runs (seek 0.5 to 1.6 s), while Zlyva's stay within a few percent. After playback Zlyva gives memory back and holds about 24 MB against 27 to 52 MB; its peak is lower with the cache in memory and a little higher with it on disk. It downloads less than TorrServer on the fast swarm and more on the slow one. CPU is not on Zlyva's side: it spends about 15 to 55 % more per downloaded megabyte, up to two seconds over the whole test. The test is mostly seeking, with ten seconds of playback; through a long watch Zlyva fetches as far ahead as its cache allows.

`harness/bench.py` runs both servers against the same synthetic swarm, so you can repeat it. These
are not public torrents: the peers never choke or leave.

### Behaviour

| | Zlyva | TorrServer |
|---|---|---|
| Saving settings | applies to running torrents | drops every torrent and reconnects |
| Web pages on other sites calling the API | refused unless allowed | allowed (CORS for any origin, private network included) |
| `GET /shutdown` | does not exist | exists; open to anyone while the password is off |
| Tracker passkeys in the torrent list | redacted | `torrs_hash` encodes the tracker URLs |
| Connections per torrent, idle disconnect (defaults) | 80, 300 s | 25, 30 s |
| MKV in a browser | built in, picture untouched | needs a GStreamer build |
| Password | off by default | off by default |

### Where TorrServer is better

DLNA, tracker search, a Telegram bot, FUSE mounting, full video transcoding through GStreamer,
posters from TMDB, builds for Windows, macOS, FreeBSD and routers, and far more time in real use.

## What is missing

Everything in the list above, plus torrents of BitTorrent v2 only. Safari, iOS and TV browsers have
not been tried with the built-in player.

## Peers

Zlyva connects over TCP and uTP (the same protocol over UDP, for peers that cannot be reached over
TCP) and accepts both. It tries TCP first and adds uTP when TCP has not answered within half a
second, was refused, or did not get as far as the handshake. Either can be switched off in the
settings without a restart.

uTP here does not yield to other traffic the way LEDBAT clients do: it shares the link as TCP does.
The uTP library is a patched copy, and [what was fixed](vendor/librqbit-utp/PATCHES.md) is listed.

## Development

```bash
harness/run.sh setup
```

```bash
harness/run.sh e2e
```

`cargo test` runs the unit tests. `harness/` has end-to-end tests against libtorrent and anacrolix
seeders, the same over uTP on slow and narrow links, attacks on the uTP port, a demo server with
generated films, benchmarks and an installer test on a clean Debian. Requirements, decisions and
tasks are in [openspec/](openspec/).

`crates/android` is a JNI shell for running the same server inside an Android app
(`scripts/build-android.sh`).

## License

[MIT](LICENSE). `vendor/librqbit-utp` is a patched copy of librqbit-utp under
[Apache-2.0](vendor/librqbit-utp/LICENSE).
