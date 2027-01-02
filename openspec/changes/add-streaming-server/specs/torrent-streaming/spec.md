## ADDED Requirements

### Requirement: Torrents are added from any form a home setup uses
The server SHALL accept a magnet link, a bare info hash, the bytes of a `.torrent` file and an `http(s)` URL of a
`.torrent` file, and SHALL obtain missing metadata from peers.

#### Scenario: Magnet without metadata
- **GIVEN** a swarm that has the torrent
- **WHEN** a magnet link with only the info hash and a tracker is added
- **THEN** the file list is available once a peer has sent the metadata
- **AND** metadata that does not match the info hash is rejected

### Requirement: Peers are reached over TCP and uTP
The server SHALL connect to peers and accept them over TCP and over uTP (BEP 29) on the same port number, prefer
TCP, and apply `DisableTCP` and `DisableUTP` without a restart. The DHT SHALL keep working on the shared UDP port.

#### Scenario: A peer reachable only by uTP
- **WHEN** a peer does not answer TCP but answers uTP
- **THEN** the film is downloaded from it, with protocol encryption if the peer demands it

#### Scenario: An address that does not answer
- **WHEN** an address answers neither TCP nor uTP
- **THEN** it is given up no later than it would be with uTP switched off

#### Scenario: A peer offering both
- **WHEN** a peer completes a handshake over TCP
- **THEN** no uTP connection to it is kept

#### Scenario: TCP connects but the handshake does not survive
- **WHEN** a TCP connection to a peer is cut before the handshake completes, or stays silent for four seconds
- **THEN** the peer is tried over uTP

#### Scenario: A peer connects to us over uTP
- **WHEN** a client dials the peer port over uTP
- **THEN** it is accepted and served like a TCP peer

#### Scenario: A path narrower than Ethernet
- **WHEN** data is sent over uTP through a path that drops datagrams over 1300 bytes
- **THEN** all of it arrives

#### Scenario: uTP switched off during playback
- **WHEN** `DisableUTP` is turned on while a film is downloaded over uTP from a peer that also offers TCP
- **THEN** the download continues over TCP within seconds

### Requirement: Hostile uTP traffic is contained
The server SHALL NOT exit, stop serving TCP, or grow without bound because of anything sent to its UDP port, and
SHALL NOT answer a single SYN with more bytes than it received.

#### Scenario: Forged acknowledgements
- **WHEN** a peer acknowledges packets that were never sent
- **THEN** the server keeps running and accepts other peers

#### Scenario: A flood of connection requests
- **WHEN** SYNs arrive faster than they are given up
- **THEN** incoming and outgoing TCP and outgoing uTP keep working

#### Scenario: Data with gaps from strangers
- **WHEN** many peers send data that cannot be delivered yet
- **THEN** memory held for it stays within a fixed total

### Requirement: Any byte range is served while the torrent downloads
The server SHALL answer a range request for a file as soon as the data at the start of the range has arrived, and a
response that completes SHALL carry exactly the bytes of the original file. With `ResponsiveMode` on (the default, as
in TorrServer) a waiting reader is given each block as it arrives, before its piece can be verified.

#### Scenario: Playback from the start
- **WHEN** a player requests a file from byte 0
- **THEN** data starts flowing without waiting for any preload

#### Scenario: Damaged data with responsive mode off
- **WHEN** a peer sends data that fails the piece hash
- **THEN** that data is never served and the piece is fetched again

#### Scenario: Damaged data already sent to a waiting reader
- **GIVEN** responsive mode is on
- **WHEN** a piece that a response already took blocks from fails its hash
- **THEN** that response is cut off before its declared length, so it cannot pass for a complete download

#### Scenario: Finding the culprit
- **WHEN** a failed piece came from one address
- **THEN** that address is banned at once
- **AND** when it came from several, the piece is fetched again from one peer alone, the blocks are compared with the
  intact copy, and only the addresses that sent different bytes are banned

### Requirement: Seeking redirects the download at once
On a request for a new position the server SHALL give that position priority over everything requested before.
On the local test swarms of `harness/` the first byte after a seek into uncached data SHALL arrive within 1.5 s, and on the shaped swarm of `harness/bench.py` its median SHALL stay under 0.3 s.

#### Scenario: Seek while downloading ahead
- **GIVEN** a stream whose read-ahead is being downloaded
- **WHEN** the player asks for a position far away
- **THEN** outstanding requests for the old position are cancelled and the new position is fetched first

#### Scenario: A player that pauses
- **WHEN** a player stays ten seconds at a place without a jump, reading or not
- **THEN** the download goes on ahead of it until the cache is full

#### Scenario: A player that has just jumped, or has left
- **WHEN** a player has been at a place for under ten seconds, or has closed its last request
- **THEN** no more than 16 MB, or four pieces if larger, is fetched ahead of where it is

#### Scenario: Playback starts on a torrent whose peers hung up while it was idle
- **WHEN** a stream opens and no peer is connected any more
- **THEN** the known peers are dialled again at once

#### Scenario: A slow peer holds the needed block
- **WHEN** the block at the playback position is queued at a slow peer and a faster peer has it
- **THEN** the block is also asked from the faster peer

#### Scenario: A peer never answers a request
- **WHEN** a player is stopped on a block whose request has been unanswered for two seconds
- **THEN** the block is asked from another peer that has it, before work further ahead

#### Scenario: Only a slow peer has the needed piece
- **WHEN** no faster peer has the piece a player is stopped in
- **THEN** it is asked from the slow peer before anything further ahead

#### Scenario: A peer refuses a piece it advertises
- **WHEN** a peer rejects a request for a piece it said it has, while not choking us
- **THEN** that piece is not asked of it again for a few seconds, and another holder delivers it

#### Scenario: An upload limit is set
- **WHEN** a low upload speed limit is in force and peers download from the server
- **THEN** the download speed for the viewer is not reduced by the limit

### Requirement: Memory stays within one budget
All torrent data held in memory SHALL stay within the configured cache size plus one piece per active torrent,
however many torrents, peers and seeks there are. Data already watched SHALL be dropped before data still ahead.
Idle torrents SHALL use no CPU for downloading.

#### Scenario: Fast scrubbing on a large torrent
- **WHEN** a player seeks twenty times across a file much larger than the cache
- **THEN** cached bytes never exceed the budget

#### Scenario: A preload that cannot finish
- **WHEN** a preload gains no data for two minutes
- **THEN** it is given up and the torrent may stop as idle

#### Scenario: Nobody is watching
- **WHEN** no request has read a torrent for the idle timeout
- **THEN** its peers are disconnected and its memory is freed

### Requirement: A disk cache survives restarts and disk faults
With a disk cache enabled the server SHALL reuse pieces after a restart only after verifying them, and SHALL keep
streaming from memory when the disk fails.

#### Scenario: The disk hangs
- **WHEN** reads or writes of the cache directory stop returning
- **THEN** pieces come from peers and other torrents keep playing

#### Scenario: Disk write errors
- **WHEN** the cache directory stops accepting writes
- **THEN** playback continues from memory and the failure is logged once, not per piece

#### Scenario: A torrent is removed with its data
- **WHEN** a torrent is removed while some of its pieces still wait to be written to disk
- **THEN** none of its data remains or reappears on disk

### Requirement: Private torrents stay private
For a torrent with the private flag the server SHALL find peers only through its trackers.

#### Scenario: Private tracker release
- **WHEN** a private torrent is played
- **THEN** no DHT lookup and no peer exchange happens for it
