//! The smallest Matroska stream that carries one audio track with its timestamps, for feeding a
//! converter through a pipe. Bare codec frames would lose them: a gap in the source would then
//! move every sound after it earlier than its picture.

use crate::{Frame, Track};

const EBML: u32 = 0x1A45_DFA3;
const SEGMENT: u32 = 0x1853_8067;
const INFO: u32 = 0x1549_A966;
const TRACKS: u32 = 0x1654_AE6B;
const CLUSTER: u32 = 0x1F43_B675;
/// A block's time is a signed 16-bit offset from its cluster's.
const CLUSTER_SPAN: i64 = 30_000;

fn id_bytes(id: u32, out: &mut Vec<u8>) {
    let skip = id.leading_zeros() as usize / 8;
    out.extend_from_slice(&id.to_be_bytes()[skip..]);
}

/// Sizes are always written eight bytes wide: simple, and nothing here is big enough to matter.
fn element(id: u32, body: &[u8], out: &mut Vec<u8>) {
    id_bytes(id, out);
    out.extend_from_slice(&((1u64 << 56) | body.len() as u64).to_be_bytes());
    out.extend_from_slice(body);
}

fn uint(id: u32, value: u64, out: &mut Vec<u8>) {
    element(id, &value.to_be_bytes(), out);
}

/// Everything before the first cluster. `scale` is nanoseconds per tick.
pub fn header(track: &Track, scale: u64) -> Vec<u8> {
    let mut out = Vec::new();
    let mut ebml = Vec::new();
    element(0x4282, b"matroska", &mut ebml);
    uint(0x4287, 4, &mut ebml);
    uint(0x4285, 2, &mut ebml);
    element(EBML, &ebml, &mut out);

    // The segment has no known size: it ends where the stream does.
    id_bytes(SEGMENT, &mut out);
    out.extend_from_slice(&[0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);

    let mut info = Vec::new();
    uint(0x2A_D7B1, scale, &mut info);
    element(INFO, &info, &mut out);

    let mut audio = Vec::new();
    if track.rate > 0.0 {
        element(0xB5, &track.rate.to_be_bytes(), &mut audio);
    }
    uint(0x9F, track.channels.max(1) as u64, &mut audio);
    if track.bits > 0 {
        uint(0x6264, track.bits as u64, &mut audio);
    }
    let mut entry = Vec::new();
    uint(0xD7, 1, &mut entry);
    uint(0x73C5, 1, &mut entry);
    uint(0x83, 2, &mut entry);
    element(0x86, track.codec.as_bytes(), &mut entry);
    if !track.private.is_empty() {
        element(0x63A2, &track.private, &mut entry);
    }
    element(0xE1, &audio, &mut entry);
    let mut tracks = Vec::new();
    element(0xAE, &entry, &mut tracks);
    element(TRACKS, &tracks, &mut out);
    out
}

/// The frames as clusters, their times counted from `origin` ticks.
pub fn clusters(frames: &[Frame], origin: i64) -> Vec<u8> {
    let mut out = Vec::new();
    let mut body = Vec::new();
    let mut base = None;
    let mut rest = frames;
    while let Some(first) = rest.first() {
        let time = (first.time - origin).max(0);
        // Frames laced together in the source share one time, and are laced together again.
        let count = rest.iter().take(256).take_while(|f| f.time == first.time).count();
        let (block, later) = rest.split_at(count);
        rest = later;
        if base.is_some_and(|b: i64| (time - b).abs() > CLUSTER_SPAN) {
            element(CLUSTER, &body, &mut out);
            body.clear();
            base = None;
        }
        let base = *base.get_or_insert_with(|| {
            uint(0xE7, time as u64, &mut body);
            time
        });
        let mut data = vec![0x81];
        data.extend_from_slice(&((time - base) as i16).to_be_bytes());
        if count == 1 {
            data.push(0x80);
        } else {
            // Xiph lacing: every size but the last as a run of 255s and a remainder.
            data.push(0x80 | 0x02);
            data.push((count - 1) as u8);
            for frame in &block[..count - 1] {
                let mut size = frame.data.len();
                while size >= 255 {
                    data.push(255);
                    size -= 255;
                }
                data.push(size as u8);
            }
        }
        for frame in block {
            data.extend_from_slice(&frame.data);
        }
        element(0xA3, &data, &mut body);
    }
    if !body.is_empty() {
        element(CLUSTER, &body, &mut out);
    }
    out
}
