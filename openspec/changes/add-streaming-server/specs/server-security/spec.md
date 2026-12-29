## ADDED Requirements

### Requirement: Web pages cannot drive the server
The server SHALL refuse state-changing requests whose `Origin` is a public web site, SHALL refuse requests whose
`Host` is a public domain it was not told about, and SHALL have no endpoint that stops the process.

#### Scenario: A page on the internet tries to add a torrent
- **WHEN** a request arrives with `Origin: https://example.com`
- **THEN** it is refused

#### Scenario: DNS rebinding
- **WHEN** a request arrives with `Host: attacker.example`
- **THEN** it is refused

#### Scenario: A web page tries the same with an image or video address
- **WHEN** a browser asks `GET /stream` to add, save or fetch something without showing that it comes from this
  server or a page on the local network
- **THEN** it is refused, because browsers send no `Origin` with such requests

#### Scenario: A public page on a tailnet
- **WHEN** a request's `Origin` is a `*.ts.net` page other than the server's own
- **THEN** it is refused unless that origin was allowed

#### Scenario: Local clients
- **WHEN** a request has no `Origin`, or comes from a page on a private-network address
- **THEN** it is served

### Requirement: Optional password
With accounts configured, management endpoints SHALL require HTTP Basic authentication, and a stream of an
already added torrent SHALL remain playable by players that cannot send credentials.

#### Scenario: Unauthenticated management call
- **WHEN** `/torrents` is called without credentials on a server with accounts
- **THEN** the answer is 401

### Requirement: Secrets are never disclosed
Announce URLs SHALL never appear in full in logs, API answers or playlists.

#### Scenario: Tracker failure on a private torrent
- **WHEN** an announce to a URL carrying a passkey fails
- **THEN** the log line shows only the tracker's scheme and host

### Requirement: Untrusted input cannot crash or exhaust the server
Malformed data from peers, trackers, torrent files, container files and HTTP clients SHALL be rejected with an
error without ending the process.

#### Scenario: Hostile peer messages
- **WHEN** a peer sends an oversized or truncated message
- **THEN** that peer is disconnected and other peers continue

### Requirement: Strangers cannot make the server call its neighbours
Addresses named by torrents, magnet links, trackers and peers SHALL NOT be used to reach link-local addresses, or to
make requests of services on the server's machine or network. A cache directory SHALL lose only what the server wrote
there.

#### Scenario: A torrent names a local service as its tracker
- **WHEN** a tracker URL points at this machine or a private network and is not an announce address, or redirects
  somewhere without the announce in it
- **THEN** no request is made, and a request shaped like an announce that does reach this server is refused

#### Scenario: A peer list points at a system service
- **WHEN** the DHT, peer exchange or a default tracker names a port below 1024
- **THEN** it is not dialled

#### Scenario: A stranger's name or redirect leads inside
- **WHEN** a tracker name anyone can register resolves into the local network, or a `.torrent` link to the outside
  world redirects back into it
- **THEN** no request is made

#### Scenario: The cache directory holds other things
- **WHEN** a torrent's folder there holds anything besides piece files
- **THEN** sweeping, rescanning and removing take the piece files only
