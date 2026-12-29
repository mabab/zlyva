//! Range requests over a torrent file.

use crate::app::{App, Failure};
use axum::body::Body;
use axum::http::{header, HeaderMap, Method, Response, StatusCode};
use bytes::Bytes;
use std::sync::Arc;
use std::time::Duration;
use zlyva_engine::metainfo::Info;
use zlyva_engine::session::{FileReader, Handle};

/// How long a request waits for metadata from peers.
const METADATA_WAIT: Duration = Duration::from_secs(90);
const CHUNK: usize = 512 * 1024;

pub fn content_type(name: &str) -> &'static str {
    let extension = name.rsplit_once('.').map_or("", |x| x.1).to_ascii_lowercase();
    match extension.as_str() {
        "mkv" => "video/x-matroska",
        "mp4" | "m4v" => "video/mp4",
        "webm" => "video/webm",
        "avi" => "video/x-msvideo",
        "mov" => "video/quicktime",
        "ts" | "m2ts" => "video/mp2t",
        "mpg" | "mpeg" => "video/mpeg",
        "wmv" => "video/x-ms-wmv",
        "flv" => "video/x-flv",
        "mp3" => "audio/mpeg",
        "m4a" => "audio/mp4",
        "flac" => "audio/flac",
        "ogg" | "opus" => "audio/ogg",
        "aac" => "audio/aac",
        "ac3" => "audio/ac3",
        "dts" => "audio/vnd.dts",
        "mka" => "audio/x-matroska",
        "srt" => "application/x-subrip; charset=utf-8",
        "vtt" => "text/vtt; charset=utf-8",
        "ass" | "ssa" => "text/x-ssa; charset=utf-8",
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "nfo" | "txt" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

#[derive(Debug, PartialEq)]
pub enum Range {
    Whole,
    /// Inclusive start, exclusive end.
    Part(u64, u64),
    Unsatisfiable,
}

/// One `bytes=` range. Anything more elaborate is answered with the whole file, as HTTP allows.
pub fn parse_range(value: Option<&str>, length: u64) -> Range {
    let Some(spec) = value.and_then(|v| v.strip_prefix("bytes=")) else {
        return Range::Whole;
    };
    let Some((from, to)) = spec.trim().split_once('-') else {
        return Range::Whole;
    };
    if length == 0 {
        return Range::Unsatisfiable;
    }
    match (from.trim(), to.trim()) {
        ("", suffix) => match suffix.parse::<u64>() {
            Ok(0) => Range::Unsatisfiable,
            Ok(n) => Range::Part(length.saturating_sub(n), length),
            Err(_) => Range::Whole,
        },
        (from, to) => {
            let Ok(from) = from.parse::<u64>() else { return Range::Whole };
            let end = match to {
                "" => length,
                to => match to.parse::<u64>() {
                    Ok(to) if to >= from => to.saturating_add(1).min(length),
                    _ => return Range::Whole,
                },
            };
            if from >= length {
                Range::Unsatisfiable
            } else {
                Range::Part(from, end)
            }
        }
    }
}

fn body(reader: FileReader, from: u64, to: u64) -> Body {
    let stream = futures_util::stream::try_unfold((reader, from), move |(reader, position)| async move {
        if position >= to {
            return Ok(None);
        }
        let max = (to - position).min(CHUNK as u64) as usize;
        let data: Bytes = reader.read(position, max).await.map_err(std::io::Error::other)?;
        if data.is_empty() {
            return Ok(None);
        }
        let next = position + data.len() as u64;
        // Held back until everything sent unverified has passed: a response that carried
        // damaged data must end short of its declared length.
        if next >= to {
            reader.confirm().await.map_err(std::io::Error::other)?;
        }
        Ok::<_, std::io::Error>(Some((data, (reader, next))))
    });
    Body::from_stream(stream)
}

/// The torrent's file list, waiting for a peer to send it if need be.
pub async fn metadata(handle: &Handle) -> Result<Arc<Info>, Failure> {
    tokio::time::timeout(METADATA_WAIT, handle.wait_info())
        .await
        .ok()
        .flatten()
        .ok_or_else(|| Failure(503, "no peer has sent the torrent's metadata yet".into()))
}

/// Serves file `file` (0-based) of a running torrent.
pub async fn serve(
    app: &Arc<App>,
    handle: Handle,
    info: &Info,
    file: usize,
    method: &Method,
    headers: &HeaderMap,
) -> Result<Response<Body>, Failure> {
    let entry = info.files.get(file).ok_or_else(|| Failure(404, "no such file".into()))?;
    let length = entry.length;
    let range = parse_range(headers.get(header::RANGE).and_then(|v| v.to_str().ok()), length);
    let mut response = Response::builder()
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_TYPE, content_type(entry.name()))
        .header(header::ETAG, format!("\"{}-{}\"", info.info_hash, file + 1))
        .header(header::CACHE_CONTROL, "no-store")
        .header("transferMode.dlna.org", "Streaming")
        .header("contentFeatures.dlna.org", "DLNA.ORG_OP=01;DLNA.ORG_CI=0");
    let (from, to) = match range {
        Range::Whole => (0, length),
        Range::Part(from, to) => {
            response = response
                .status(StatusCode::PARTIAL_CONTENT)
                .header(header::CONTENT_RANGE, format!("bytes {from}-{}/{length}", to - 1));
            (from, to)
        }
        Range::Unsatisfiable => {
            return Ok(response
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(header::CONTENT_RANGE, format!("bytes */{length}"))
                .body(Body::empty())
                .expect("valid headers"));
        }
    };
    response = response.header(header::CONTENT_LENGTH, to - from);
    if method == Method::HEAD {
        return Ok(response.body(Body::empty()).expect("valid headers"));
    }
    let reader = handle.open(file).await?;
    app.db.set_viewed(info.info_hash, file + 1);
    Ok(response.body(body(reader, from, to)).expect("valid headers"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges() {
        // Nothing of an empty file can be asked for.
        assert_eq!(parse_range(Some("bytes=-10"), 0), Range::Unsatisfiable);
        assert_eq!(parse_range(Some("bytes=0-"), 0), Range::Unsatisfiable);
        let r = |v: &str| parse_range(Some(v), 100);
        assert_eq!(parse_range(None, 100), Range::Whole);
        assert_eq!(r("bytes=0-"), Range::Part(0, 100));
        assert_eq!(r("bytes=10-19"), Range::Part(10, 20));
        assert_eq!(r("bytes=90-1000"), Range::Part(90, 100));
        assert_eq!(r("bytes=-10"), Range::Part(90, 100));
        assert_eq!(r("bytes=-1000"), Range::Part(0, 100));
        assert_eq!(r("bytes=100-"), Range::Unsatisfiable);
        assert_eq!(r("bytes=5-2"), Range::Whole);
        assert_eq!(r("bytes=0-1,5-9"), Range::Whole);
        assert_eq!(r("lines=1-2"), Range::Whole);
    }
}
