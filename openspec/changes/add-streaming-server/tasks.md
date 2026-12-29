## 1. Engine

- [x] 1.1 Metadata: bencode, `.torrent`, info dictionary, magnet (`cargo test -p zlyva-engine`)
  - Verified: `cargo test`: passes
- [x] 1.2 Trackers HTTP/UDP and DHT lookup (`cargo test -p zlyva-engine`)
  - Verified: `cargo test` (HTTP and UDP parsing, DHT messages); HTTP announces in the end-to-end run. No lookup against the public DHT was made
- [x] 1.3 Peer protocol, fast extension, ut_metadata, ut_pex, MSE (`cargo test -p zlyva-engine`)
  - Verified: `harness/run.sh e2e`: metadata from a peer, forced encryption
- [x] 1.4 Bounded piece cache with optional disk tier (`cargo test -p zlyva-engine store`)
  - Verified: `cargo test`; cache peak equals the budget in the end-to-end scrubbing test
- [x] 1.5 Cursor-driven picker with duplicate requests and cancel on seek (`cargo test -p zlyva-engine picker`)
  - Verified: `cargo test`
- [x] 1.6 Interoperability with libtorrent and anacrolix seeders, plain and encrypted (`harness/run.sh e2e`)
  - Verified: `harness/run.sh e2e`: libtorrent and anacrolix, plain and encrypted
- [x] 1.7 uTP beside TCP, sharing the UDP port with the DHT (`harness/.venv/bin/python harness/test_utp.py`)
  - Verified: `test_utp.py` 11 of 11 on macOS and on the arm64 Linux binary (the anacrolix case only on macOS):
    libtorrent over IPv4 and IPv6, plain and encrypted, both directions, a delayed, lossy, reordering path and a
    1300-byte one
  - Verified on the public swarm of Sintel, the WebTorrent test film (2026-12-29): metadata 0.4 s, first byte 0.2 s,
    seeks 0.07-0.32 s, all 123 MB in 13 s with no bad piece; over uTP alone 8 MB in 5 s. 10-30% of connections are
    uTP, but six pairs of 40 s runs showed no gain in the number of peers (38 with uTP, 43 without, within the
    spread), and dial times that were shortened afterwards
- [x] 1.8 Hostile uTP traffic is contained (`harness/.venv/bin/python harness/test_hostile_utp.py`, `cargo test`)
  - Verified: an independent review in two passes, each finding reproduced before its fix except the
    reserve of streams for outgoing connections; 5 of 5 attacks on macOS and on the arm64 Linux binary; `cargo test`
    on both (one dial-time test runs on Linux only); the library's 76 own tests

## 2. Server

- [x] 2.1 TorrServer-compatible API and range streaming (`harness/run.sh e2e`)
  - Verified: `harness/run.sh e2e`
- [x] 2.2 Security rules and redaction (`cargo test -p zlyva-server`)
  - Verified: `cargo test`, plus the security case in `harness/run.sh e2e`
- [x] 2.3 Seek latency, memory and CPU measured against TorrServer (`harness/run.sh bench`)
  - Verified: `harness/run.sh bench <linux torrserver>`; numbers in design.md

## 3. Browser playback

- [x] 3.1 Matroska demuxer and fragmented-MP4 muxer (`cargo test -p zlyva-media`; output checked with ffprobe)
  - Verified: `harness/.venv/bin/python harness/test_remux.py`: H.264, HEVC, AV1, AAC, AC-3, E-AC-3, Opus, FLAC; packet counts, sizes and timestamps equal the originals
- [x] 3.2 Segment, subtitle and audio-conversion endpoints (`harness/run.sh e2e`)
  - Verified: same test: segments, embedded and cp1251 subtitles, AC-3 conversion
- [x] 3.3 Web interface and player, checked in a real browser (screenshots, seek, track switch)
  - Verified: Chromium at 1280x800 and 375x812 against `harness/run.sh demo`: MKV, HEVC with converted E-AC-3,
    direct MP4, series with auto-advance, resume, end of film, subtitles, track switch, add, delete, settings.
    Safari, iOS and a TV browser were not tried

## 4. Deployment

- [x] 4.1 Static binaries for x86-64 and arm64, container image (`scripts/build-release.sh`)
  - Verified: x86-64, arm64 and armv7 binaries start and answer (x86-64 and armv7 under emulation); both image
    targets built and smoke-tested on arm64
- [x] 4.2 Installer tested on a fresh Debian with systemd (`harness/run.sh install`)
  - Verified: install, rerun and uninstall pass in a privileged Debian trixie container. The fallback for
    unprivileged LXC was not exercised
- [x] 4.3 Android library, loaded by an Android TV app
  - Verified: `scripts/build-android.sh`; on an Android 15 emulator the server inside an app loads, answers on
    loopback and streams byte-exact. No real TV or USB drive
- [x] 4.4 README in English and Ukrainian
  - Verified: `README.md`, `README.uk.md`

## Workflow follow-up

- Running it on a live server and on a real TV.
