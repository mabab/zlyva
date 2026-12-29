## Why

TorrServer has failed in ways a home user feels: it was killed for using
657 MB on a 2 GB TV, stalled with its disk cache, needs careful tuning (a 4 GB preload that looks like "the film
does not start"), leaves authentication off and needs a separate GStreamer build to repackage video for browsers. See `design.md` for the full list
with sources.

## What Changes

- A new streaming server, `zlyva` («Злива»), in Rust with its own BitTorrent engine built around playback.
- The name (Ukrainian for downpour) states the behaviour: a film gathers from many drops, pours where the viewer
  looks (a seek moves the whole download at once) and does not pool (watched data leaves memory first; failures do
  not stop the flow).
- Drop-in compatibility with the TorrServer MatriX API that media services, TV apps and Lampa use.
- One global cache budget; playback never waits for a preload.
- Secure defaults: no shutdown endpoint, public web pages refused, optional password, passkeys never exposed.
- A built-in web player that plays MKV releases by repackaging them, video untouched.
- Two ways to run it: a static binary / container on a home server, and a library inside an Android app.

## Capabilities

### New Capabilities

- `torrent-streaming`: adding torrents and reading any byte range of their files while they download.
- `torrserver-compatibility`: the HTTP API existing clients already speak.
- `server-security`: who may call what, and what is never disclosed.
- `web-player`: the built-in interface and browser playback.
- `deployment`: installing on a server and embedding in the TV app.

### Modified Capabilities

None — this is a new project.

## Impact

- New code only.
- On a server that runs TorrServer the change is an image swap; rollback is the previous image (see `design.md`).
