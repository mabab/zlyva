## ADDED Requirements

### Requirement: One command installs it on a Linux server
A release SHALL be a single statically linked binary for x86-64 and arm64 with an installer that creates a
hardened systemd service, and a container image built from that binary.

#### Scenario: Fresh Debian
- **WHEN** the installer is run as root on a fresh system
- **THEN** the service is enabled, running as an unprivileged user and answering `/echo`

#### Scenario: Removal
- **WHEN** the installer is run with `--uninstall`
- **THEN** the service and binary are removed and the data directory is kept

### Requirement: Embeddable in the TV app
The engine and server SHALL build as an Android native library that an Android TV app starts itself, listening only on the
loopback interface, so no separate TorrServe app is needed.

#### Scenario: Playback on a TV without TorrServe
- **WHEN** an Android TV app starts a torrent release
- **THEN** its own embedded server streams it to the external player

#### Scenario: The player is in the foreground
- **WHEN** the external player covers an Android TV app
- **THEN** the embedded server keeps serving the stream
