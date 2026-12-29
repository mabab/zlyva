## ADDED Requirements

### Requirement: Existing clients work unchanged
The server SHALL implement `/echo`, `/torrents` (add, get, set, list, rem, drop, wipe), `/torrent/upload`,
`/stream` with `link`, `index`, `play`, `m3u`, `stat`, `preload` and `save`, `/play/{hash}/{id}`, `/playlist`,
`/playlistall/all.m3u`, `/cache`, `/settings` (get, set, def) and `/viewed`, with the field names TorrServer
MatriX uses.

#### Scenario: The media service starts an episode
- **WHEN** it posts `add` with a link and polls `get` until `file_stats` is filled
- **THEN** every file has a 1-based `id`, a `path` and a `length`, ordered as TorrServer orders them
- **AND** `/stream/<name>?link=<hash>&index=<id>&play` returns that file

#### Scenario: an Android TV app uploads a tracker file without saving it
- **WHEN** a `.torrent` is posted to `/torrent/upload` without `save`
- **THEN** the hash is returned and the torrent is not written to the server's list

### Requirement: Settings apply without stopping playback
`/settings set` SHALL apply to running torrents and SHALL NOT interrupt an open stream.

#### Scenario: Changing the upload limit during a film
- **WHEN** the upload limit is changed while a stream is open
- **THEN** the stream continues and the new limit is in force

### Requirement: Preload is bounded
A preload SHALL fetch at most 64 MB regardless of the cache size, and playback SHALL never wait for it.

#### Scenario: Large cache
- **GIVEN** an 8 GB cache and a preload setting of 50 %
- **WHEN** a preload is requested
- **THEN** it completes after at most 64 MB
