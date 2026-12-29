## ADDED Requirements

### Requirement: A self-contained interface
The server SHALL serve a web interface in Ukrainian that loads nothing from the internet, adds torrents by link or
file, lists them with live statistics and lists their video files in episode order.

#### Scenario: No internet on the viewing device
- **WHEN** the interface is opened on a LAN without internet access
- **THEN** it renders and works completely

### Requirement: Browser playback without re-encoding video
The server SHALL play MP4 and WebM files directly and MKV files by repackaging them on the fly, leaving the video
stream byte-identical. Audio a browser cannot decode SHALL be converted only when a converter is installed, and the
interface SHALL say so when it is not.

#### Scenario: MKV release with two audio tracks
- **WHEN** an MKV with H.264 video and two audio tracks is opened in the browser
- **THEN** it plays, the track can be switched, and seeking to any point works

#### Scenario: Seeking in a film whose audio is converted
- **WHEN** the viewer jumps to another place while a converted audio track is selected
- **THEN** picture and sound continue from there, in step

#### Scenario: A gap in the converted track
- **WHEN** the source audio has a stretch with no frames
- **THEN** the converted audio is silent there and what follows stays with its picture

#### Scenario: Data for the browser turns out damaged
- **WHEN** a piece behind a segment, subtitle lines or converted sound fails its check
- **THEN** the reply fails or is cut short, so the browser does not keep it as complete, and nothing learnt from it is remembered

#### Scenario: Surround sound
- **WHEN** a 5.1 track has to be converted
- **THEN** the converted track has 5.1 channels

#### Scenario: Unsupported audio without a converter
- **WHEN** a file has only DTS audio and no converter is installed
- **THEN** the interface offers to open the stream in an external player

### Requirement: Timeline shows what is ready
The player's timeline SHALL show which parts of the file are cached and SHALL resume at the saved position.

#### Scenario: Reopening a film
- **WHEN** a film watched halfway is opened again
- **THEN** it offers to continue from that position

### Requirement: The player keeps the viewer in control
Controls used with a pointer SHALL NOT take over the keyboard. A failed request SHALL be retried without covering a
picture that is still playing. The next episode SHALL start by itself only while the viewer stays at the end.

#### Scenario: Space after clicking a button
- **WHEN** a button is clicked and Space is pressed
- **THEN** playback pauses or resumes

#### Scenario: A segment request fails once
- **WHEN** the server answers one segment request with an error while seconds are still buffered
- **THEN** playback goes on and the request is repeated

#### Scenario: Rewinding during the countdown
- **WHEN** an episode has ended and the viewer jumps back before the next one starts
- **THEN** the next one does not start

### Requirement: Subtitles keep their meaning
Text subtitles SHALL keep italics, bold and placement at the top of the picture, SHALL be resizable and shiftable
in time, and SHALL be offered for MP4 and WebM files that have them beside.

#### Scenario: A sign translated at the top
- **WHEN** an ASS line is marked for the top of the picture
- **THEN** it is shown at the top, apart from the dialogue
