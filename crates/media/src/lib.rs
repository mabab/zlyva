//! Turning Matroska files into something a browser plays, without re-encoding: demuxing,
//! fragmented MP4 and subtitles. No I/O of its own.

#![forbid(unsafe_code)]

mod ebml;
pub mod mka;
pub mod mkv;
pub mod mp4;
pub mod subtitles;

pub use mkv::{Error, Frame, FrameReader, Kind, Movie, Part, Source, Track};
