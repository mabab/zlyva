//! Fragmented MP4 as Media Source Extensions want it: one initialisation segment, then one
//! fragment per part of the movie. Video and audio samples are copied byte for byte.

use crate::mkv::{Frame, Kind, Movie, Track};
use bytes::Bytes;

const VIDEO_TIMESCALE: u32 = 90_000;

#[derive(Debug, thiserror::Error)]
#[error("{0} cannot be put into MP4")]
pub struct Unsupported(pub String);

/// How one track is described in MP4.
#[derive(Debug, Clone)]
pub struct Codec {
    /// The `codecs=` value a browser is asked about.
    pub mime: String,
    pub video: bool,
    pub timescale: u32,
    /// Samples per audio frame; 0 for video.
    pub frame_samples: u32,
    /// Time of the track's very first audio frame, in ticks. Sets the grid on which all the
    /// others lie, which undoes the container's rounding of their timestamps.
    pub origin: Option<i64>,
    entry: Vec<u8>,
}

/// Describes `track`. Some audio formats can only be described from a frame of theirs.
pub fn codec(track: &Track, first_frame: Option<&[u8]>) -> Result<Codec, Unsupported> {
    let unsupported = || Unsupported(track.codec.clone());
    if track.unreadable {
        return Err(unsupported());
    }
    let private = &track.private[..];
    if track.kind == Kind::Video {
        let (kind, config, mime): (&[u8; 4], &[u8; 4], String) = match track.codec.as_str() {
            "V_MPEG4/ISO/AVC" if private.len() >= 7 => (
                b"avc1",
                b"avcC",
                format!("avc1.{:02x}{:02x}{:02x}", private[1], private[2], private[3]),
            ),
            "V_MPEGH/ISO/HEVC" if private.len() >= 23 => (b"hvc1", b"hvcC", hevc_mime(private)),
            "V_AV1" if private.len() >= 4 => {
                let (profile, level) = (private[1] >> 5, private[1] & 31);
                let tier = if private[2] & 0x80 != 0 { 'H' } else { 'M' };
                let depth = match (private[2] & 0x40 != 0, private[2] & 0x20 != 0) {
                    (false, _) => 8,
                    (true, false) => 10,
                    (true, true) => 12,
                };
                (b"av01", b"av1C", format!("av01.{profile}.{level:02}{tier}.{depth:02}"))
            }
            _ => return Err(unsupported()),
        };
        let mut entry = Vec::new();
        boxed(&mut entry, kind, |out| {
            out.extend([0; 6]);
            out.extend(1u16.to_be_bytes());
            out.extend([0; 16]);
            out.extend((track.width as u16).to_be_bytes());
            out.extend((track.height as u16).to_be_bytes());
            out.extend(0x0048_0000u32.to_be_bytes());
            out.extend(0x0048_0000u32.to_be_bytes());
            out.extend([0; 4]);
            out.extend(1u16.to_be_bytes());
            out.extend([0; 32]);
            out.extend(24u16.to_be_bytes());
            out.extend(0xffffu16.to_be_bytes());
            boxed(out, config, |out| out.extend_from_slice(private));
        });
        return Ok(Codec { mime, video: true, timescale: VIDEO_TIMESCALE, frame_samples: 0, origin: None, entry });
    }

    let mut rate = track.rate.clamp(8000.0, 192_000.0) as u32;
    let mut channels = track.channels.clamp(1, 16) as u16;
    let id = track.codec.as_str();
    let (kind, mime, samples, config): (&[u8; 4], String, u32, Vec<u8>) = if id.starts_with("A_AAC") {
        let asc = if private.len() >= 2 { private.to_vec() } else { aac_config(rate, channels) };
        let (object, core_rate) = parse_aac_config(&asc).ok_or_else(unsupported)?;
        rate = core_rate;
        (b"mp4a", format!("mp4a.40.{object}"), 1024, esds(0x40, &asc))
    } else if id == "A_AC3" {
        let header = first_frame.and_then(parse_ac3).ok_or_else(unsupported)?;
        let mut config = Vec::new();
        boxed(&mut config, b"dac3", |out| out.extend_from_slice(&header));
        (b"ac-3", "ac-3".into(), 1536, config)
    } else if id == "A_EAC3" {
        let (header, samples) = first_frame.and_then(parse_eac3).ok_or_else(unsupported)?;
        let mut config = Vec::new();
        boxed(&mut config, b"dec3", |out| out.extend_from_slice(&header));
        (b"ec-3", "ec-3".into(), samples, config)
    } else if id == "A_OPUS" && private.len() >= 19 && private.starts_with(b"OpusHead") {
        rate = 48_000;
        channels = private[9] as u16;
        let samples = first_frame.map_or(960, opus_samples);
        let mut config = Vec::new();
        boxed(&mut config, b"dOps", |out| {
            out.push(0);
            out.push(private[9]);
            out.extend(u16::from_le_bytes([private[10], private[11]]).to_be_bytes());
            out.extend(u32::from_le_bytes([private[12], private[13], private[14], private[15]]).to_be_bytes());
            out.extend(i16::from_le_bytes([private[16], private[17]]).to_be_bytes());
            out.extend_from_slice(&private[18..]);
        });
        (b"Opus", "opus".into(), samples, config)
    } else if id == "A_FLAC" && private.len() >= 42 && private.starts_with(b"fLaC") {
        // STREAMINFO follows the marker and its 4 byte header.
        let samples = u16::from_be_bytes([private[8], private[9]]) as u32;
        let mut config = Vec::new();
        full_box(&mut config, b"dfLa", 0, 0, |out| out.extend_from_slice(&private[4..]));
        (b"fLaC", "flac".into(), samples, config)
    } else if id == "A_MPEG/L3" {
        let samples = if rate >= 32_000 { 1152 } else { 576 };
        (b"mp4a", "mp4a.6b".into(), samples, esds(0x6b, &[]))
    } else {
        return Err(unsupported());
    };
    let mut entry = Vec::new();
    boxed(&mut entry, kind, |out| {
        out.extend([0; 6]);
        out.extend(1u16.to_be_bytes());
        out.extend([0; 8]);
        out.extend(channels.to_be_bytes());
        out.extend(16u16.to_be_bytes());
        out.extend([0; 4]);
        out.extend((rate.min(0xffff) << 16).to_be_bytes());
        out.extend_from_slice(&config);
    });
    Ok(Codec { mime, video: false, timescale: rate, frame_samples: samples, origin: None, entry })
}

fn hevc_mime(config: &[u8]) -> String {
    let space = ["", "A", "B", "C"][(config[1] >> 6) as usize];
    let profile = config[1] & 31;
    let compatibility = u32::from_be_bytes([config[2], config[3], config[4], config[5]]).reverse_bits();
    let tier = if config[1] & 0x20 != 0 { 'H' } else { 'L' };
    let mut mime = format!("hvc1.{space}{profile}.{compatibility:X}.{tier}{}", config[12]);
    let mut constraints = config[6..12].to_vec();
    while constraints.last() == Some(&0) {
        constraints.pop();
    }
    for byte in constraints {
        mime.push_str(&format!(".{byte:X}"));
    }
    mime
}

const AAC_RATES: [u32; 13] = [
    96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000, 7350,
];

fn aac_config(rate: u32, channels: u16) -> Vec<u8> {
    let index = AAC_RATES.iter().position(|&r| r == rate).unwrap_or(3) as u16;
    let value = (2u16 << 11) | (index << 7) | ((channels.min(7)) << 3);
    value.to_be_bytes().to_vec()
}

struct Bits<'a> {
    data: &'a [u8],
    at: usize,
}

impl Bits<'_> {
    fn take(&mut self, count: usize) -> Option<u32> {
        let mut value = 0;
        for _ in 0..count {
            let byte = *self.data.get(self.at / 8)?;
            value = (value << 1) | ((byte >> (7 - self.at % 8)) & 1) as u32;
            self.at += 1;
        }
        Some(value)
    }
}

/// Object type and core sampling rate of an AudioSpecificConfig.
fn parse_aac_config(data: &[u8]) -> Option<(u32, u32)> {
    let mut bits = Bits { data, at: 0 };
    let mut object = bits.take(5)?;
    if object == 31 {
        object = 32 + bits.take(6)?;
    }
    let index = bits.take(4)?;
    let rate = if index == 15 { bits.take(24)? } else { *AAC_RATES.get(index as usize)? };
    (rate > 0).then_some((object, rate))
}

/// The body of a `dac3` box, from the header of an AC-3 frame.
fn parse_ac3(frame: &[u8]) -> Option<[u8; 3]> {
    let mut bits = Bits { data: frame, at: 0 };
    if bits.take(16)? != 0x0b77 {
        return None;
    }
    bits.take(16)?;
    let fscod = bits.take(2)?;
    let frmsizecod = bits.take(6)?;
    let bsid = bits.take(5)?;
    let bsmod = bits.take(3)?;
    let acmod = bits.take(3)?;
    if acmod & 1 != 0 && acmod != 1 {
        bits.take(2)?;
    }
    if acmod & 4 != 0 {
        bits.take(2)?;
    }
    if acmod == 2 {
        bits.take(2)?;
    }
    let lfeon = bits.take(1)?;
    let value = (fscod << 22) | (bsid << 17) | (bsmod << 14) | (acmod << 11) | (lfeon << 10) | ((frmsizecod >> 1) << 5);
    let bytes = value.to_be_bytes();
    Some([bytes[1], bytes[2], bytes[3]])
}

/// The body of a `dec3` box for the main substream, and the samples per frame.
fn parse_eac3(frame: &[u8]) -> Option<([u8; 5], u32)> {
    let mut bits = Bits { data: frame, at: 0 };
    if bits.take(16)? != 0x0b77 {
        return None;
    }
    bits.take(2)?;
    bits.take(3)?;
    let size = (bits.take(11)? + 1) * 2;
    let fscod = bits.take(2)?;
    let (rate, blocks) = if fscod == 3 {
        let rate = [24000, 22050, 16000, 48000][bits.take(2)? as usize];
        (rate, 6)
    } else {
        let code = bits.take(2)?;
        ([48000, 44100, 32000][fscod as usize], [1, 2, 3, 6][code as usize])
    };
    let acmod = bits.take(3)?;
    let lfeon = bits.take(1)?;
    let bsid = bits.take(5)?;
    let samples = blocks * 256;
    let kbps = (size * 8 * rate / samples / 1000).min(0x1fff);
    let value: u64 = ((kbps as u64) << 27)
        // one independent substream (count - 1 = 0)
        | ((fscod as u64) << 22)
        | ((bsid as u64) << 17)
        | ((acmod as u64) << 9)
        | ((lfeon as u64) << 8);
    let bytes = value.to_be_bytes();
    Some(([bytes[3], bytes[4], bytes[5], bytes[6], bytes[7]], samples))
}

/// Samples at 48 kHz in an Opus packet, from its table of contents byte.
fn opus_samples(packet: &[u8]) -> u32 {
    let Some(&toc) = packet.first() else { return 960 };
    let config = toc >> 3;
    let frame = match config {
        0..=11 => [480, 960, 1920, 2880][(config % 4) as usize],
        12..=15 => [480, 960][(config % 2) as usize],
        _ => [120, 240, 480, 960][(config % 4) as usize],
    };
    let count = match toc & 3 {
        0 => 1,
        1 | 2 => 2,
        _ => packet.get(1).map_or(1, |b| (b & 63) as u32),
    };
    frame * count.max(1)
}

fn esds(object: u8, config: &[u8]) -> Vec<u8> {
    fn descriptor(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        let length = body.len() as u32;
        for shift in [21, 14, 7] {
            out.push(0x80 | ((length >> shift) & 0x7f) as u8);
        }
        out.push((length & 0x7f) as u8);
        out.extend_from_slice(body);
        out
    }
    let mut decoder = vec![object, 0x15, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    if !config.is_empty() {
        decoder.extend(descriptor(5, config));
    }
    let mut stream = vec![0, 0, 0];
    stream.extend(descriptor(4, &decoder));
    stream.extend(descriptor(6, &[2]));
    let mut out = Vec::new();
    full_box(&mut out, b"esds", 0, 0, |out| out.extend(descriptor(3, &stream)));
    out
}

fn boxed(out: &mut Vec<u8>, kind: &[u8; 4], body: impl FnOnce(&mut Vec<u8>)) {
    let start = out.len();
    out.extend([0; 4]);
    out.extend_from_slice(kind);
    body(out);
    let size = (out.len() - start) as u32;
    out[start..start + 4].copy_from_slice(&size.to_be_bytes());
}

fn full_box(out: &mut Vec<u8>, kind: &[u8; 4], version: u8, flags: u32, body: impl FnOnce(&mut Vec<u8>)) {
    boxed(out, kind, |out| {
        out.extend(((version as u32) << 24 | flags).to_be_bytes());
        body(out);
    });
}

fn matrix(out: &mut Vec<u8>) {
    for value in [0x0001_0000u32, 0, 0, 0, 0x0001_0000, 0, 0, 0, 0x4000_0000] {
        out.extend(value.to_be_bytes());
    }
}

/// `ftyp` and `moov` for the tracks, which get the IDs 1, 2 and so on.
pub fn init_segment(track: &Track, codec: &Codec, seconds: f64) -> Bytes {
    let mut out = Vec::new();
    boxed(&mut out, b"ftyp", |out| {
        out.extend_from_slice(b"iso5");
        out.extend(1u32.to_be_bytes());
        out.extend_from_slice(b"iso5iso6mp41");
    });
    let duration = (seconds * 1000.0) as u32;
    boxed(&mut out, b"moov", |out| {
        full_box(out, b"mvhd", 0, 0, |out| {
            out.extend([0; 8]);
            out.extend(1000u32.to_be_bytes());
            out.extend(duration.to_be_bytes());
            out.extend(0x0001_0000u32.to_be_bytes());
            out.extend(0x0100u16.to_be_bytes());
            out.extend([0; 10]);
            matrix(out);
            out.extend([0; 24]);
            out.extend(2u32.to_be_bytes()); // next track id
        });
        boxed(out, b"trak", |out| {
            full_box(out, b"tkhd", 0, 7, |out| {
                out.extend([0; 8]);
                out.extend(1u32.to_be_bytes()); // track id
                out.extend([0; 4]);
                out.extend(duration.to_be_bytes());
                out.extend([0; 8]);
                out.extend([0; 4]);
                out.extend(if codec.video { [0, 0] } else { [1, 0] });
                out.extend([0; 2]);
                matrix(out);
                let (w, h) = if codec.video { (track.width, track.height) } else { (0, 0) };
                out.extend((w << 16).to_be_bytes());
                out.extend((h << 16).to_be_bytes());
            });
            boxed(out, b"mdia", |out| {
                full_box(out, b"mdhd", 0, 0, |out| {
                    out.extend([0; 8]);
                    out.extend(codec.timescale.to_be_bytes());
                    out.extend(((seconds * codec.timescale as f64) as u32).to_be_bytes());
                    out.extend(language(&track.language).to_be_bytes());
                    out.extend([0; 2]);
                });
                full_box(out, b"hdlr", 0, 0, |out| {
                    out.extend([0; 4]);
                    out.extend_from_slice(if codec.video { b"vide" } else { b"soun" });
                    out.extend([0; 13]);
                });
                boxed(out, b"minf", |out| {
                    if codec.video {
                        full_box(out, b"vmhd", 0, 1, |out| out.extend([0; 8]));
                    } else {
                        full_box(out, b"smhd", 0, 0, |out| out.extend([0; 4]));
                    }
                    boxed(out, b"dinf", |out| {
                        full_box(out, b"dref", 0, 0, |out| {
                            out.extend(1u32.to_be_bytes());
                            full_box(out, b"url ", 0, 1, |_| {});
                        });
                    });
                    boxed(out, b"stbl", |out| {
                        full_box(out, b"stsd", 0, 0, |out| {
                            out.extend(1u32.to_be_bytes());
                            out.extend_from_slice(&codec.entry);
                        });
                        full_box(out, b"stts", 0, 0, |out| out.extend([0; 4]));
                        full_box(out, b"stsc", 0, 0, |out| out.extend([0; 4]));
                        full_box(out, b"stsz", 0, 0, |out| out.extend([0; 8]));
                        full_box(out, b"stco", 0, 0, |out| out.extend([0; 4]));
                    });
                });
            });
        });
        boxed(out, b"mvex", |out| {
            full_box(out, b"mehd", 0, 0, |out| out.extend(duration.to_be_bytes()));
            full_box(out, b"trex", 0, 0, |out| {
                out.extend(1u32.to_be_bytes()); // track id
                out.extend(1u32.to_be_bytes());
                out.extend([0; 12]);
            });
        });
    });
    out.into()
}

/// Three letters packed as MP4 does it.
fn language(tag: &str) -> u16 {
    let code: Vec<u8> = tag.bytes().take(3).filter(u8::is_ascii_lowercase).collect();
    let code = if code.len() == 3 { code } else { b"und".to_vec() };
    code.iter().fold(0, |v, &c| (v << 5) | (c - 0x60) as u16)
}

struct Sample<'a> {
    duration: u32,
    offset: i32,
    key: bool,
    data: &'a [u8],
}

struct Run<'a> {
    base: u64,
    samples: Vec<Sample<'a>>,
}

fn video_run<'a>(movie: &Movie, track: &Track, frames: &[&'a Frame], next: Option<u64>) -> Run<'a> {
    let scale = |ticks: i64| (ticks.max(0) as i128 * movie.scale as i128 * VIDEO_TIMESCALE as i128 / 1_000_000_000) as i64;
    let presented: Vec<i64> = frames.iter().map(|f| scale(f.time)).collect();
    // Frames are stored in decode order. Giving them the sorted presentation times as decode
    // times keeps those increasing and leaves the difference as the composition offset.
    let mut decoded = presented.clone();
    decoded.sort_unstable();
    // The usual frame length here, for the last frame and for files that do not say.
    let mut steps: Vec<i64> = decoded.windows(2).map(|w| w[1] - w[0]).collect();
    steps.sort_unstable();
    let usual = steps.get(steps.len() / 2).copied().unwrap_or_else(|| {
        track
            .default_duration
            .map_or(3750, |d| (d as i128 * VIDEO_TIMESCALE as i128 / 1_000_000_000) as i64)
    });
    let samples = frames
        .iter()
        .enumerate()
        .map(|(i, frame)| {
            let end = decoded.get(i + 1).copied().unwrap_or_else(|| {
                // Up to the next keyframe, so that parts join exactly. In an open GOP the
                // next part starts with pictures shown before its keyframe: do not cover them.
                next.map(|t| scale(t as i64))
                    .filter(|&t| t - decoded[i] <= usual + usual / 2)
                    .unwrap_or(decoded[i] + usual)
            });
            Sample {
                duration: (end - decoded[i]).clamp(0, u32::MAX as i64) as u32,
                offset: (presented[i] - decoded[i]).clamp(i32::MIN as i64, i32::MAX as i64) as i32,
                key: frame.key,
                data: &frame.data,
            }
        })
        .collect();
    Run { base: decoded.first().copied().unwrap_or(0) as u64, samples }
}

fn audio_run<'a>(movie: &Movie, codec: &Codec, frames: &[&'a Frame]) -> Run<'a> {
    let samples = |ticks: i64| movie.seconds(ticks).max(0.0) * codec.timescale as f64;
    let mut base = frames.first().map_or(0.0, |f| samples(f.time));
    // Fragments of a track must continue one another to the sample, or the browser trims the
    // overlaps and the sound clicks. A frame's own timestamp is only good to a millisecond.
    if let (Some(origin), true) = (codec.origin, codec.frame_samples > 0) {
        let step = f64::from(codec.frame_samples);
        let on_grid = samples(origin) + ((base - samples(origin)) / step).round() * step;
        if (on_grid - base).abs() <= f64::from(codec.timescale) * 0.0015 {
            base = on_grid.max(0.0);
        }
    }
    Run {
        base: base.round() as u64,
        samples: frames
            .iter()
            .map(|f| Sample { duration: codec.frame_samples, offset: 0, key: true, data: &f.data })
            .collect(),
    }
}

/// Frames of one fragment at least, and frames looked at beyond it: a browser takes video in
/// decoding order, and no codec shows a picture more than 16 frames out of that order.
const FRAGMENT: usize = 8;
const REORDER: usize = 16;

/// How many of the frames gathered so far can already be written as a fragment of their own:
/// for video, a run all shown before anything that follows it.
pub fn ready_frames(frames: &[Frame], video: bool) -> usize {
    if !video {
        return if frames.len() >= REORDER { frames.len() } else { 0 };
    }
    if frames.len() < FRAGMENT + REORDER {
        return 0;
    }
    let mut later = vec![i64::MAX; frames.len() + 1];
    for (i, frame) in frames.iter().enumerate().rev() {
        later[i] = later[i + 1].min(frame.time);
    }
    let mut latest = i64::MIN;
    let mut ready = 0;
    for count in 1..=frames.len() - REORDER {
        latest = latest.max(frames[count - 1].time);
        if count >= FRAGMENT && latest < later[count] {
            ready = count;
        }
    }
    ready
}

/// `moof` and `mdat` with the frames of one part. `next` is the time of the keyframe that
/// starts the following part.
pub fn media_segment(
    movie: &Movie,
    track: &Track,
    codec: &Codec,
    frames: &[Frame],
    next: Option<u64>,
    sequence: u32,
) -> Bytes {
    let own: Vec<&Frame> = frames.iter().filter(|f| f.track == track.number).collect();
    let run = (!own.is_empty()).then(|| {
        if codec.video {
            video_run(movie, track, &own, next)
        } else {
            audio_run(movie, codec, &own)
        }
    });

    let mut out = Vec::new();
    let mut offset_field = 0;
    boxed(&mut out, b"moof", |out| {
        full_box(out, b"mfhd", 0, 0, |out| out.extend(sequence.to_be_bytes()));
        let Some(run) = &run else { return };
        boxed(out, b"traf", |out| {
            full_box(out, b"tfhd", 0, 0x02_0000, |out| out.extend(1u32.to_be_bytes()));
            full_box(out, b"tfdt", 1, 0, |out| out.extend(run.base.to_be_bytes()));
            full_box(out, b"trun", 1, 0x000f01, |out| {
                out.extend((run.samples.len() as u32).to_be_bytes());
                offset_field = out.len();
                out.extend([0; 4]);
                for sample in &run.samples {
                    out.extend(sample.duration.to_be_bytes());
                    out.extend((sample.data.len() as u32).to_be_bytes());
                    let flags: u32 = if sample.key { 0x0200_0000 } else { 0x0101_0000 };
                    out.extend(flags.to_be_bytes());
                    out.extend(sample.offset.to_be_bytes());
                }
            });
        });
    });
    let samples = run.as_ref().map_or(&[][..], |r| &r.samples[..]);
    // Sample data follows the moof and the 8 byte mdat header.
    let data = out.len() + 8;
    if run.is_some() {
        out[offset_field..offset_field + 4].copy_from_slice(&(data as i32).to_be_bytes());
    }
    out.reserve(8 + samples.iter().map(|s| s.data.len()).sum::<usize>());
    boxed(&mut out, b"mdat", |out| {
        for sample in samples {
            out.extend_from_slice(sample.data);
        }
    });
    out.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fragments_never_split_reordered_pictures() {
        let frame = |time| Frame { track: 1, time, duration: None, key: false, data: Bytes::new() };
        // Decode order of an I and then groups of P B B: 0, 3 1 2, 6 4 5, ...
        let mut frames = vec![frame(0)];
        for group in 0..12 {
            frames.extend([3, 1, 2].map(|n| frame(group * 3 + n)));
        }
        let count = ready_frames(&frames, true);
        assert!(count >= FRAGMENT && count <= frames.len() - REORDER);
        let shown_last = frames[..count].iter().map(|f| f.time).max().unwrap();
        assert!(frames[count..].iter().all(|f| f.time > shown_last));
        assert_eq!(ready_frames(&frames[..10], true), 0);
        assert_eq!(ready_frames(&frames[..20], false), 20);
    }

    #[test]
    fn codec_strings_and_audio_headers() {
        // Main profile, level 120, as x265 writes it.
        let mut hevc = vec![0u8; 23];
        hevc[1] = 0x01;
        hevc[2..6].copy_from_slice(&[0x60, 0, 0, 0]);
        hevc[6] = 0x90;
        hevc[12] = 120;
        assert_eq!(hevc_mime(&hevc), "hvc1.1.6.L120.90");
        assert_eq!(parse_aac_config(&[0x12, 0x10]), Some((2, 44100)));
        assert_eq!(parse_aac_config(&aac_config(48000, 2)), Some((2, 48000)));
        // 48 kHz, 384 kbit/s, 5.1.
        assert_eq!(parse_ac3(&[0x0b, 0x77, 0, 0, 0x1c, 0x40, 0xe1, 0x00]), Some([0x10, 0x3d, 0xc0]));
        assert_eq!(language("ukr"), (21 << 10) | (11 << 5) | 18);
    }
}
