//! Matroska and WebM: track list, keyframe index and the frames of one stretch of the file.
//! Input comes from strangers, so every size is checked before it is believed.

use crate::ebml::{self, Elements};
use bytes::{Buf, Bytes, BytesMut};
use std::future::Future;

const EBML_HEAD: u32 = 0x1a45dfa3;
const SEGMENT: u32 = 0x18538067;
const SEEK_HEAD: u32 = 0x114d9b74;
const SEEK: u32 = 0x4dbb;
const SEEK_ID: u32 = 0x53ab;
const SEEK_POSITION: u32 = 0x53ac;
const INFO: u32 = 0x1549a966;
const TIMESTAMP_SCALE: u32 = 0x2ad7b1;
const DURATION: u32 = 0x4489;
const TRACKS: u32 = 0x1654ae6b;
const TRACK_ENTRY: u32 = 0xae;
const CUES: u32 = 0x1c53bb6b;
const CUE_POINT: u32 = 0xbb;
const CUE_TIME: u32 = 0xb3;
const CUE_TRACK_POSITIONS: u32 = 0xb7;
const CUE_TRACK: u32 = 0xf7;
const CUE_CLUSTER_POSITION: u32 = 0xf1;
const CLUSTER: u32 = 0x1f43b675;
const CLUSTER_TIMESTAMP: u32 = 0xe7;
const SIMPLE_BLOCK: u32 = 0xa3;
const BLOCK_GROUP: u32 = 0xa0;
const BLOCK: u32 = 0xa1;
const BLOCK_DURATION: u32 = 0x9b;
const REFERENCE_BLOCK: u32 = 0xfb;

/// Index and track elements larger than this are refused.
const MAX_MASTER: u64 = 32 << 20;
/// One stretch between two keyframes.
const MAX_STRETCH: u64 = 256 << 20;
const MAX_BLOCK: u64 = 32 << 20;
/// An element id and size are never longer.
const MAX_HEADER: usize = 12;
const READ_STEP: u64 = 256 << 10;

/// Where the bytes of the file come from.
pub trait Source {
    /// Exactly `length` bytes at `offset`, or fewer only at the end of the file.
    fn read(&mut self, offset: u64, length: usize) -> impl Future<Output = std::io::Result<Bytes>> + Send;

    /// Whatever is there at `offset` first, at most `length` bytes; empty only at the end.
    fn read_some(&mut self, offset: u64, length: usize) -> impl Future<Output = std::io::Result<Bytes>> + Send {
        self.read(offset, length)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("not a Matroska file")]
    NotMatroska,
    #[error("the file is damaged: {0}")]
    Damaged(&'static str),
    #[error("the file has no keyframe index")]
    NoIndex,
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Video,
    Audio,
    Subtitle,
    Other,
}

#[derive(Debug, Clone)]
pub struct Track {
    pub number: u64,
    pub kind: Kind,
    /// Matroska codec ID, e.g. `V_MPEG4/ISO/AVC`.
    pub codec: String,
    pub private: Bytes,
    pub language: String,
    pub name: String,
    pub default: bool,
    pub forced: bool,
    pub width: u32,
    pub height: u32,
    /// Sample rate of audio, in Hz.
    pub rate: f64,
    pub channels: u32,
    /// Bits per sample of uncompressed audio.
    pub bits: u32,
    /// Nanoseconds per frame, if the file says.
    pub default_duration: Option<u64>,
    /// Bytes removed from the start of every frame by "header stripping" compression.
    pub stripped: Bytes,
    /// The frames are compressed or encrypted in a way we do not undo.
    pub unreadable: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cue {
    /// In timestamp ticks.
    pub time: u64,
    /// Absolute position of the cluster in the file.
    pub cluster: u64,
}

#[derive(Debug, Clone)]
pub struct Movie {
    /// Nanoseconds per tick.
    pub scale: u64,
    /// Seconds.
    pub duration: f64,
    pub tracks: Vec<Track>,
    /// Keyframes of the video track, ascending.
    pub cues: Vec<Cue>,
    /// Where the last cluster-bearing part of the file ends.
    pub end: u64,
}

/// A stretch of the movie between two keyframes: the unit that is repackaged and seeked to.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Part {
    pub start: Cue,
    /// The keyframe that starts the next part, if there is one.
    pub next: Option<Cue>,
}

#[derive(Debug, Clone)]
pub struct Frame {
    pub track: u64,
    /// Presentation time in ticks.
    pub time: i64,
    /// In ticks, when the container says.
    pub duration: Option<u64>,
    pub key: bool,
    pub data: Bytes,
}

impl Movie {
    pub fn video(&self) -> Option<&Track> {
        self.tracks.iter().find(|t| t.kind == Kind::Video)
    }

    pub fn seconds(&self, ticks: i64) -> f64 {
        ticks as f64 * self.scale as f64 / 1e9
    }

    /// Reads the headers and the keyframe index. `size` is the length of the file.
    pub async fn open(source: &mut impl Source, size: u64) -> Result<Movie, Error> {
        let start = source.read(0, 64).await?;
        let (id, head_size, head_len) = ebml::header(&start).ok_or(Error::NotMatroska)?;
        if id != EBML_HEAD || head_size > 4096 {
            return Err(Error::NotMatroska);
        }
        let segment_at = head_len as u64 + head_size;
        let segment = source.read(segment_at, 16).await?;
        let (id, segment_size, segment_head) = ebml::header(&segment).ok_or(Error::NotMatroska)?;
        if id != SEGMENT {
            return Err(Error::NotMatroska);
        }
        let data_at = segment_at + segment_head as u64;
        let end = data_at.saturating_add(segment_size).min(size);

        let mut movie = Movie { scale: 1_000_000, duration: 0.0, tracks: Vec::new(), cues: Vec::new(), end };
        let mut positions = Vec::new();
        let (mut info, mut tracks, mut cues) = (None, None, None);

        // Top level elements up to the first cluster.
        let mut at = data_at;
        while at < end {
            let peek = source.read(at, 16).await?;
            let Some((id, size, head)) = ebml::header(&peek) else { break };
            if id == CLUSTER {
                break;
            }
            if matches!(id, SEEK_HEAD | INFO | TRACKS | CUES) {
                let body = read_master(source, at + head as u64, size).await?;
                match id {
                    SEEK_HEAD => positions.extend(seek_positions(&body, data_at)),
                    INFO => info = Some(body),
                    TRACKS => tracks = Some(body),
                    _ => cues = Some(body),
                }
            }
            at = at.saturating_add(head as u64).saturating_add(size);
        }
        // Whatever sits behind the clusters is found through the seek head.
        for (wanted, position) in positions {
            let slot = match wanted {
                INFO => &mut info,
                TRACKS => &mut tracks,
                CUES => &mut cues,
                _ => continue,
            };
            if slot.is_some() || position >= end {
                continue;
            }
            let peek = source.read(position, 16).await?;
            if let Some((id, size, head)) = ebml::header(&peek) {
                if id == wanted {
                    *slot = Some(read_master(source, position + head as u64, size).await?);
                }
            }
        }

        let info = info.ok_or(Error::Damaged("no segment information"))?;
        let mut ticks = 0.0;
        for (id, body) in Elements::new(&info) {
            match id {
                TIMESTAMP_SCALE => movie.scale = ebml::uint(body).clamp(1, 1_000_000_000),
                DURATION => ticks = ebml::float(body),
                _ => {}
            }
        }
        movie.duration = (ticks * movie.scale as f64 / 1e9).max(0.0);
        let tracks = tracks.ok_or(Error::Damaged("no tracks"))?;
        movie.tracks = Elements::new(&tracks)
            .filter(|(id, _)| *id == TRACK_ENTRY)
            .map(|(_, body)| parse_track(body))
            .take(64)
            .collect();
        let video = movie.video().map(|t| t.number).ok_or(Error::Damaged("no video track"))?;
        let cues = cues.ok_or(Error::NoIndex)?;
        movie.cues = parse_cues(&cues, video, data_at, end);
        if movie.cues.is_empty() {
            return Err(Error::NoIndex);
        }
        Ok(movie)
    }

    /// Splits the movie at keyframes into parts of at least `seconds`.
    pub fn parts(&self, seconds: f64) -> Vec<Part> {
        let shortest = (seconds * 1e9 / self.scale as f64) as u64;
        let mut starts: Vec<Cue> = Vec::new();
        for &cue in &self.cues {
            match starts.last() {
                Some(last) if cue.time < last.time + shortest => {}
                _ => starts.push(cue),
            }
        }
        starts
            .iter()
            .enumerate()
            .map(|(i, &start)| Part { start, next: starts.get(i + 1).copied() })
            .collect()
    }

    /// The frames of the given tracks in one part, in file (decode) order. Parts cut the file
    /// at the video keyframe blocks, so that every frame is in exactly one of them.
    pub async fn frames(&self, source: &mut impl Source, part: Part, tracks: &[u64]) -> Result<Vec<Frame>, Error> {
        let mut reader = self.read_part(part, tracks)?;
        let mut frames = Vec::new();
        while let Some(batch) = reader.next(source).await? {
            frames.extend(batch);
        }
        Ok(frames)
    }

    /// The same frames, handed over as the file is read, so that the start of a part can be
    /// played while its end is still on the way.
    pub fn read_part(&self, part: Part, tracks: &[u64]) -> Result<FrameReader, Error> {
        let video = self.video().map(|t| t.number).ok_or(Error::Damaged("no video track"))?;
        let from = part.start.cluster;
        if from >= self.end {
            return Err(Error::Damaged("the index points past the end of the file"));
        }
        Ok(FrameReader {
            video,
            tracks: self
                .tracks
                .iter()
                .filter(|t| tracks.contains(&t.number))
                .map(|t| Wanted {
                    number: t.number,
                    // Laced frames share one timestamp; they are spread by their nominal length.
                    lace: t.default_duration.unwrap_or(0) / self.scale,
                    stripped: t.stripped.clone(),
                })
                .collect(),
            first_time: part.start.time as i64,
            next_time: part.next.map(|c| c.time as i64),
            from,
            position: from,
            end: self.end,
            buffer: BytesMut::new(),
            base: 0,
            // The first part also takes whatever precedes the first indexed keyframe.
            started: self.cues.first() == Some(&part.start),
            finished: false,
        })
    }
}

struct Wanted {
    number: u64,
    lace: u64,
    stripped: Bytes,
}

/// Walks the clusters from one keyframe to the next, block by block.
pub struct FrameReader {
    video: u64,
    tracks: Vec<Wanted>,
    first_time: i64,
    next_time: Option<i64>,
    from: u64,
    /// Where the next read starts; `buffer` holds what precedes it and is not parsed yet.
    position: u64,
    end: u64,
    buffer: BytesMut,
    /// The timestamp of the current cluster.
    base: i64,
    started: bool,
    finished: bool,
}

impl FrameReader {
    /// The next frames of the part, or `None` when it has no more.
    pub async fn next(&mut self, source: &mut impl Source) -> Result<Option<Vec<Frame>>, Error> {
        let mut frames = Vec::new();
        loop {
            self.parse(&mut frames)?;
            if !frames.is_empty() {
                return Ok(Some(frames));
            }
            if self.finished || self.position >= self.end {
                return Ok(None);
            }
            if self.position - self.from > MAX_STRETCH {
                return Err(Error::Damaged("keyframes are too far apart"));
            }
            let wanted = (self.end - self.position).min(READ_STEP);
            let data = source.read_some(self.position, wanted as usize).await?;
            if data.is_empty() {
                self.finished = true;
            }
            self.position += data.len() as u64;
            self.buffer.extend_from_slice(&data);
        }
    }

    /// Takes every complete element out of the buffer.
    fn parse(&mut self, frames: &mut Vec<Frame>) -> Result<(), Error> {
        while !self.finished && !self.buffer.is_empty() {
            let Some((id, size, head)) = ebml::header(&self.buffer) else {
                if self.buffer.len() >= MAX_HEADER {
                    return Err(Error::Damaged("unreadable element in a cluster"));
                }
                break;
            };
            match id {
                // Step inside; its children follow.
                CLUSTER => self.buffer.advance(head),
                CLUSTER_TIMESTAMP | SIMPLE_BLOCK | BLOCK_GROUP => {
                    if size > MAX_BLOCK {
                        return Err(Error::Damaged("a block is implausibly large"));
                    }
                    let length = head + size as usize;
                    if self.buffer.len() < length {
                        break;
                    }
                    let element = self.buffer.split_to(length).freeze();
                    self.element(id, element.slice(head..), frames);
                }
                // Anything else is stepped over, read or not.
                _ => {
                    let length = (head as u64).saturating_add(size);
                    if size == ebml::UNKNOWN {
                        return Err(Error::Damaged("an element of unknown size"));
                    }
                    if length <= self.buffer.len() as u64 {
                        self.buffer.advance(length as usize);
                    } else {
                        self.position = self.position.saturating_add(length - self.buffer.len() as u64);
                        self.buffer.clear();
                    }
                }
            }
        }
        Ok(())
    }

    fn element(&mut self, id: u32, body: Bytes, frames: &mut Vec<Frame>) {
        let (block, group) = match id {
            CLUSTER_TIMESTAMP => {
                self.base = ebml::uint(&body) as i64;
                return;
            }
            SIMPLE_BLOCK => (&body[..], None),
            _ => match Elements::new(&body).find(|(id, _)| *id == BLOCK) {
                Some((_, block)) => (block, Some(&body[..])),
                None => return,
            },
        };
        let Some(parsed) = parse_block(block) else { return };
        let time = self.base + parsed.relative as i64;
        let (key, duration) = match group {
            Some(group) => {
                let mut key = true;
                let mut duration = None;
                for (id, value) in Elements::new(group) {
                    match id {
                        REFERENCE_BLOCK => key = false,
                        BLOCK_DURATION => duration = Some(ebml::uint(value)),
                        _ => {}
                    }
                }
                (key, duration)
            }
            None => (parsed.flags & 0x80 != 0, None),
        };
        if parsed.track == self.video && key {
            if self.next_time.is_some_and(|t| time >= t) {
                self.finished = true;
                return;
            }
            self.started |= time >= self.first_time;
        }
        if !self.started {
            return;
        }
        let Some(track) = self.tracks.iter().find(|t| t.number == parsed.track) else { return };
        for (i, payload) in parsed.frames.into_iter().enumerate() {
            let data = if track.stripped.is_empty() {
                body.slice_ref(payload)
            } else {
                Bytes::from([&track.stripped[..], payload].concat())
            };
            let time = time + (i as u64 * track.lace) as i64;
            frames.push(Frame { track: parsed.track, time, duration, key, data });
        }
    }
}

struct Block<'a> {
    track: u64,
    relative: i16,
    flags: u8,
    frames: Vec<&'a [u8]>,
}

fn parse_block(data: &[u8]) -> Option<Block<'_>> {
    let (track, length) = ebml::vint(data)?;
    let relative = i16::from_be_bytes([*data.get(length)?, *data.get(length + 1)?]);
    let flags = *data.get(length + 2)?;
    let mut rest = data.get(length + 3..)?;
    let lacing = (flags >> 1) & 3;
    if lacing == 0 {
        return Some(Block { track, relative, flags, frames: vec![rest] });
    }
    let count = *rest.first()? as usize + 1;
    rest = &rest[1..];
    let mut sizes = Vec::with_capacity(count);
    match lacing {
        // Xiph: each size as a run of 255s and a remainder.
        1 => {
            for _ in 0..count - 1 {
                let mut size = 0usize;
                loop {
                    let byte = *rest.first()?;
                    rest = &rest[1..];
                    size += byte as usize;
                    if byte != 255 {
                        break;
                    }
                }
                sizes.push(size);
            }
        }
        // EBML: the first size, then signed differences.
        3 => {
            let (first, used) = ebml::vint(rest)?;
            rest = &rest[used..];
            let mut size = i64::try_from(first).ok()?;
            sizes.push(usize::try_from(size).ok()?);
            for _ in 1..count - 1 {
                let (delta, used) = ebml::signed_vint(rest)?;
                rest = &rest[used..];
                size = size.checked_add(delta)?;
                sizes.push(usize::try_from(size).ok()?);
            }
        }
        // Fixed: all the same.
        _ => {
            if rest.len() % count != 0 {
                return None;
            }
            sizes = vec![rest.len() / count; count - 1];
        }
    }
    let mut frames = Vec::with_capacity(count);
    for size in sizes {
        frames.push(rest.get(..size)?);
        rest = &rest[size..];
    }
    frames.push(rest);
    Some(Block { track, relative, flags, frames })
}

async fn read_master(source: &mut impl Source, at: u64, size: u64) -> Result<Bytes, Error> {
    if size > MAX_MASTER {
        return Err(Error::Damaged("an index is implausibly large"));
    }
    let body = source.read(at, size as usize).await?;
    if body.len() as u64 != size {
        return Err(Error::Damaged("the file ends inside an index"));
    }
    Ok(body)
}

fn seek_positions(body: &[u8], data_at: u64) -> Vec<(u32, u64)> {
    Elements::new(body)
        .filter(|(id, _)| *id == SEEK)
        .filter_map(|(_, seek)| {
            let (mut wanted, mut position) = (None, None);
            for (id, value) in Elements::new(seek) {
                match id {
                    SEEK_ID => wanted = ebml::id(value).map(|(id, _)| id),
                    SEEK_POSITION => position = data_at.checked_add(ebml::uint(value)),
                    _ => {}
                }
            }
            Some((wanted?, position?))
        })
        .take(64)
        .collect()
}

fn parse_track(body: &[u8]) -> Track {
    let mut track = Track {
        number: 0,
        kind: Kind::Other,
        codec: String::new(),
        private: Bytes::new(),
        language: "eng".into(),
        name: String::new(),
        default: true,
        forced: false,
        width: 0,
        height: 0,
        rate: 8000.0,
        channels: 1,
        bits: 0,
        default_duration: None,
        stripped: Bytes::new(),
        unreadable: false,
    };
    let mut ietf = None;
    for (id, value) in Elements::new(body) {
        match id {
            0xd7 => track.number = ebml::uint(value),
            0x83 => {
                track.kind = match ebml::uint(value) {
                    1 => Kind::Video,
                    2 => Kind::Audio,
                    0x11 => Kind::Subtitle,
                    _ => Kind::Other,
                }
            }
            0x86 => track.codec = ebml::text(value),
            0x63a2 => track.private = Bytes::copy_from_slice(value),
            0x22b59c => track.language = ebml::text(value),
            0x22b59d => ietf = Some(ebml::text(value)),
            0x536e => track.name = ebml::text(value),
            0x88 => track.default = ebml::uint(value) != 0,
            0x55aa => track.forced = ebml::uint(value) != 0,
            0x23e383 => track.default_duration = Some(ebml::uint(value)),
            0xe0 => {
                for (id, value) in Elements::new(value) {
                    match id {
                        0xb0 => track.width = ebml::uint(value) as u32,
                        0xba => track.height = ebml::uint(value) as u32,
                        _ => {}
                    }
                }
            }
            0xe1 => {
                for (id, value) in Elements::new(value) {
                    match id {
                        0xb5 => track.rate = ebml::float(value),
                        0x9f => track.channels = ebml::uint(value) as u32,
                        0x6264 => track.bits = ebml::uint(value) as u32,
                        _ => {}
                    }
                }
            }
            0x6d80 => parse_encodings(value, &mut track),
            _ => {}
        }
    }
    if let Some(tag) = ietf {
        track.language = tag;
    }
    track
}

fn parse_encodings(body: &[u8], track: &mut Track) {
    for (_, encoding) in Elements::new(body).filter(|(id, _)| *id == 0x6240) {
        let (mut algorithm, mut settings, mut encrypted, mut scope) = (0, &[][..], false, 1);
        for (id, value) in Elements::new(encoding) {
            match id {
                0x5032 => scope = ebml::uint(value),
                0x5033 => encrypted = ebml::uint(value) != 0,
                0x5034 => {
                    for (id, value) in Elements::new(value) {
                        match id {
                            0x4254 => algorithm = ebml::uint(value),
                            0x4255 => settings = value,
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
        }
        if encrypted || (scope & 1 != 0 && algorithm != 3) {
            track.unreadable = true;
        } else if scope & 1 != 0 && settings.len() <= 1024 {
            track.stripped = Bytes::copy_from_slice(settings);
        }
    }
}

fn parse_cues(body: &[u8], video: u64, data_at: u64, end: u64) -> Vec<Cue> {
    let mut cues: Vec<Cue> = Elements::new(body)
        .filter(|(id, _)| *id == CUE_POINT)
        .filter_map(|(_, point)| {
            let mut time = None;
            let mut cluster = None;
            for (id, value) in Elements::new(point) {
                match id {
                    CUE_TIME => time = Some(ebml::uint(value)),
                    CUE_TRACK_POSITIONS => {
                        let mut track = 0;
                        let mut position = None;
                        for (id, value) in Elements::new(value) {
                            match id {
                                CUE_TRACK => track = ebml::uint(value),
                                CUE_CLUSTER_POSITION => position = data_at.checked_add(ebml::uint(value)),
                                _ => {}
                            }
                        }
                        if track == video {
                            cluster = position;
                        }
                    }
                    _ => {}
                }
            }
            Some(Cue { time: time?, cluster: cluster.filter(|&c| c < end)? })
        })
        .collect();
    cues.sort_by_key(|c| c.time);
    cues.dedup_by_key(|c| c.time);
    cues
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_lacing() {
        // Track 1, time 2, key frame.
        let plain = parse_block(&[0x81, 0, 2, 0x80, 9, 9]).unwrap();
        assert_eq!((plain.track, plain.relative, plain.frames.len()), (1, 2, 1));
        let xiph = parse_block(&[0x81, 0, 0, 0x02, 2, 1, 2, 7, 8, 8, 9]).unwrap();
        assert_eq!(xiph.frames, [&[7u8][..], &[8, 8], &[9]]);
        let fixed = parse_block(&[0x81, 0, 0, 0x04, 1, 1, 2, 3, 4]).unwrap();
        assert_eq!(fixed.frames, [&[1u8, 2][..], &[3, 4]]);
        // Sizes 2, then +1, then the rest.
        let ebml = parse_block(&[0x81, 0, 0, 0x06, 2, 0x82, 0xc0, 1, 1, 2, 2, 2, 3]).unwrap();
        assert_eq!(ebml.frames, [&[1u8, 1][..], &[2, 2, 2], &[3]]);
        assert!(parse_block(&[0x81, 0, 0, 0x02, 2, 200, 200, 1]).is_none());
    }
}
