## Context

See `proposal.md` — Why. The server replaces TorrServer MatriX for clients that stay as they are: a media service
(`POST /torrents` add/get, then `/stream/…&play` handed to a player) and an Android TV app (`/torrent/upload`,
`/torrents` get/drop/rem, `/cache`, `/settings`, `/stream`).

Faults to remove, from the record of one home installation and TorrServer's issue tracker:

| # | Fault seen with TorrServer | Source | Answer |
|---|---|---|---|
| 1 | RSS 625–657 MB on a 2 GB TV; Android killed it | home record | One byte budget counting every buffer; no garbage collector |
| 2 | RAM cache overshoots on torrents with very many pieces | TorrServer #968 | Eviction works on the cached set only; a piece is not started if it does not fit |
| 3 | Preload is a share of the cache: 8 GB cache → 4 GB before the first frame | home record | Playback never waits; preload capped in bytes |
| 4 | Disk cache stalls: 0 MB/s with 35 peers, `rem`/`add` hang, 1.8 busy cores idle | home record | Disk I/O off the torrent's task; errors fall back to memory |
| 5 | Deadlocks, nil-map panics, hanging list endpoint | #832, #1022 | One task owns each torrent's state; no lock ordering; `forbid(unsafe_code)` |
| 6 | Auth off by default, `GET /shutdown`, `Access-Control-Allow-Origin: *` | review of the home setup | See `server-security` |
| 7 | Saving settings drops every torrent | home record | Settings apply live |
| 8 | 25 connections stuttered a 1080p film | home record | 80 by default, adaptive request queues |
| 9 | 30 s idle disconnect loses peers between episodes | home record | 300 s by default |
| 10 | CPU keeps burning after playback | #183, #585 | Idle torrents are stopped; no polling loops |
| 11 | A browser cannot play most releases | home record | Repackaging MKV to fragmented MP4 |
| 12 | Tracker passkeys readable in the torrent list | home record | Announce URLs redacted everywhere |

## Goals / Non-Goals

**Goals:** seek latency bounded by the network, not by the server; predictable memory; a drop-in image swap.

**Non-Goals:** DLNA, tracker search (the media service already searches), Telegram bot, FUSE, WebTorrent, BitTorrent v2-only
torrents, video transcoding.

## Decisions

### Own engine instead of `librqbit` or `anacrolix/torrent`
Both are built around downloading files to disk. The two things that decide streaming quality — a bounded cache and
block-level deadline scheduling — would have to be forced into someone else's piece picker. Cost: interoperability
is ours to prove, so `harness/` tests against libtorrent (the qBittorrent engine) and anacrolix (TorrServer's).

### Rust rather than Go
No collector means memory is what we allocate, which matters on a 2 GB TV, and the library embeds into an Android
app without a second runtime.

### One task per torrent
Peers, the piece cache, the picker and open readers belong to a single task and talk to it by messages. Network
I/O, hashing and disk I/O happen elsewhere. This removes the class of deadlocks and map races TorrServer has.

The task's state is split by concern, each part owning its own data and tested without a torrent around it: the
metadata exchange (who claims what, whom to ask, what a wrong answer costs), the address book (whom to dial, when,
and whom never), the block senders (who is to blame for a damaged piece), discovery (trackers and DHT) and the disk
tier (files, reads and writes under way, this torrent's part of the room). The parts decide nothing about each
other; the torrent passes their answers on.

### Scheduling
Every open range is a *cursor*. From the cursors the picker derives an ordered list of wanted pieces: **urgent**
(the next few MB of each cursor), **edges** (head and tail of a file just opened) and **read-ahead** (up to the cache
budget). Urgent blocks go one by one to whichever peer will deliver them first, in the order the player needs them,
and no peer is given more than about half a second of its own speed: more would strand data a player waits for
behind a peer that turns out slow. A block is also asked from a second peer when the first would deliver it too
late. When a player is
stopped, the next 2 MB it needs go before any work further ahead: a block held by a peer that has slowed down is moved
to a fast one, which drops what it has queued for later. A request unanswered for two seconds counts as stuck, since
some peers silently skip one. Without this, a film of 16 MB pieces near the speed of the line kept stopping on a few
missing blocks (`harness/heavy.py`). A jump to a new position cancels outstanding requests that are no longer urgent. Only one `Have` set per peer
is announced short of "everything": a cache smaller than the torrent must not make seeders take us for a seeder.

Read-ahead reaches the whole cache only once a reader has stayed ten seconds without a jump, paused or playing; before
that, and after the last reader has closed, it is 16 MB (more for large pieces), so that scrubbing and leaving do not
fetch what nobody will watch. A request that goes on where an earlier one stood keeps its ten seconds. Fifteen seconds
after the last reader left, memory is cut to those 16 MB around the place it stopped; a disk cache keeps everything.
Within the first ten seconds after a jump, a network that drops leaves only those 16 MB to play from.

### uTP beside TCP
Some peers can be reached only over uTP (BEP 29), mostly those behind routers that drop incoming TCP. One UDP socket
on the peer port carries uTP and the DHT: a bencoded message starts with `d`, which no uTP header can. TCP is tried
first; uTP joins after half a second, at once when TCP is refused, and alone when TCP connected but no handshake
survived, or has not finished after four seconds (a provider that cuts or swallows BitTorrent over TCP). Both can be
switched off without a restart: connections of that kind are closed and their peers dialled the other way.

The waits come from a real swarm. Most addresses there never answer, so uTP must not make such a dial longer than TCP
alone takes (5 s), and after a refused TCP connection it almost never succeeds, so it gets only 1.5 s there.

The protocol itself is `librqbit-utp`, the library rqbit uses, rather than our own: a congestion-controlled
transport is a project of its own to get right. Measuring it against libtorrent and then attacking it found defects,
fixed in a local copy (`vendor/librqbit-utp/PATCHES.md`) until upstream has them: among others it reported its own
idle time as path delay, and one remote peer could stop the server. Its search for the path's packet size is switched
off and datagrams are 1280 bytes, which practically every path carries: simpler than a correct search, at the cost of
some throughput on Ethernet. Congestion control is CUBIC, not LEDBAT, so these connections share the link as TCP does
instead of yielding to it.

A UDP source address is easily forged, so incoming uTP has admission places of its own and takes one only after the
peer has sent data, which needs our answer to have reached it. What a connection may hold past a gap in its data is
earned by delivering, so strangers cannot use up the memory set aside for it. Sending never waits and, apart from a
SYN that cannot leave, never fails: one socket serves every connection, and a datagram that cannot leave is one more
lost datagram.

### Serving before verification
A piece can be 16 MB and its hash covers all of it, so waiting for the hash makes a seek as slow as a whole piece.
A waiting reader therefore gets each block as it lands (`ResponsiveMode`, on by default as in TorrServer). The
difference from TorrServer is what happens when the hash then fails: the response is cut off short of its length,
the sender is identified (alone: banned at once; among several: the piece is fetched again from one peer and the
blocks compared), and nothing damaged can end up looking like a complete download.

### Measurements
`harness/bench.py` (with `--disk` for the disk cache) against TorrServer built from source at commit 608b05e.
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

These are synthetic swarms: peers never choke or leave, and the figures say nothing about a particular public
torrent.

### Cache
One budget for the whole server, split between torrents being played. Eviction: pieces behind the cursors first
(keeping a small rewind buffer), then those farthest ahead. Optional disk tier: one file per verified piece, named
by index, verified again on first use after a restart. File names from torrents are never used as paths.

All file work of the disk tier runs on two threads of its own behind bounded queues, one writing and removing, one
reading back: a player does not wait behind writes to a slow disk. A disk that hangs costs the cache: a write that
does not fit is retried when there is room again, and a piece not read back within a few seconds is fetched from
peers. With the tier on, memory protects only 16 MB ahead of a reader, the rest being for pieces on their way to
disk: otherwise the download ran at a fraction of what the disk could take.

### Layout
```
crates/engine   BitTorrent: metadata, trackers, DHT, peer protocol and extensions, MSE, cache, picker
crates/media    Matroska demuxer, fragmented-MP4 muxer, segment planning, subtitles (no I/O of its own)
crates/server   HTTP API, range streaming, repackaging endpoints, web interface, settings and state
crates/android  JNI shell around crates/server for an Android app
harness/        test swarm with foreign seeders, trackers, shaping, benchmarks against TorrServer
```

### Browser playback
Video frames are copied, never re-encoded. Segments follow keyframes from the Matroska index, so a seek fetches
only the pieces of one segment. A segment is demuxed and sent while its bytes arrive: it goes out as several
fragments, cut only where every picture of a fragment is shown before all later ones, so the first of them leaves
after a fraction of the segment. In a measured run this took the first fragment from about 1.2 s to 0.3 s.

A jump made on the timeline or with the digit keys to a place the browser does not hold goes to the nearest
keyframe: the picture appears as soon as that frame is decoded, instead of after everything since the last one has
arrived. The time shown over the pointer and the handle while dragging are that same keyframe, so the handle does
not move after it is released.

Audio the browser cannot decode goes through an external `ffmpeg` if present. The server demuxes that one track
itself and feeds it to ffmpeg over a pipe as a minimal Matroska stream, so the frames keep their timestamps: a gap
in the source becomes silence instead of moving everything after it. Letting ffmpeg open the film over HTTP made every seek read
the index at the end and probe the streams again, 5 to 6 s in the demo; with the pipe it is under 1 s. The response
says in `x-start` which moment its first frame belongs to.

The Android shell will ship without a converter: players on the TV decode these formats themselves.

Subtitles of an embedded track are read per segment, and the player asks only for segments the video has brought or
is bringing, so they cost no extra download.

### Peers that hang up while nothing plays
An idle torrent has nothing to ask for and peers drop it. The first reader that opens dials those peers again at
once; without that, playback waited out a pause of 20 s or more.

### Embedding rather than shipping a second Android app
A TV app that depends on a separately installed TorrServe needs a second install and an adb script to configure it.
A library inside the app removes both. The same code runs as the server binary.

In an app the server listens on `127.0.0.1` on a port of its own and is built with unwinding panics, so that one broken
torrent cannot end the app.

## Risks / Trade-offs

- [A young BitTorrent engine meets clients we have not seen] → interop tests against two foreign engines; the
  TorrServer image stays available for rollback.
- [Unverified data reaches the player] → at worst a glitch in the picture from one bad peer, once; turning
  `ResponsiveMode` off restores verify-first at the price of slower seeks.
- [A patched copy of the uTP library drifts from upstream] → the fixes have tests in `crates/engine/src/net.rs` and
  `harness/test_hostile_utp.py` that fail without them, so an upgrade shows which are still needed.
- [Forged SYNs fill the incoming uTP connections while the flood lasts] → each is given up after 3 s; TCP and
  outgoing connections are not affected.
- [uTP without LEDBAT takes its share of a busy home link] → `DisableUTP` turns it off; TCP does the same today.
- [Android may stop background processes] → an app whose player covers it runs the server in a foreground service.

## Migration Plan

1. Build the image, run it next to TorrServer on another port, point one client at it.
2. Swap the compose service image; the saved list can be carried over from TorrServer's database.
3. Rollback: restore the previous compose file — TorrServer's data is untouched.
