//! Playing Matroska in a browser: the file is read through the engine like by any other player
//! and handed out as fragmented MP4, one track at a time, for Media Source Extensions.

use crate::app::{App, Failure};
use crate::stream;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{header, Response};
use axum::routing::get;
use axum::{Json, Router};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::json;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::OnceCell;
use zlyva_engine::metainfo::Info;
use zlyva_engine::session::{FileReader, Handle};
use zlyva_engine::InfoHash;
use zlyva_media::mp4::{self, Codec};
use zlyva_media::{mka, subtitles, Frame, FrameReader, Kind, Movie, Part, Source, Track};

/// Keyframe stretches are merged up to at least this long.
const PART_SECONDS: f64 = 4.0;
/// Prepared films kept, so that each segment does not parse the file again.
const PREPARED: usize = 8;
const MAX_SUBTITLE_FILE: u64 = 8 << 20;

struct Film {
    movie: Movie,
    parts: Vec<Part>,
    /// Track number and how to put it into MP4, for the video and audio tracks.
    codecs: Vec<(u64, Option<Codec>)>,
}

impl Film {
    fn track(&self, number: u64) -> Result<&Track, Failure> {
        self.movie
            .tracks
            .iter()
            .find(|t| t.number == number)
            .ok_or_else(|| Failure(404, "no such track".into()))
    }

    fn codec(&self, number: u64) -> Result<&Codec, Failure> {
        self.codecs
            .iter()
            .find(|c| c.0 == number)
            .and_then(|c| c.1.as_ref())
            .ok_or_else(|| Failure(415, "this track cannot be played in a browser".into()))
    }

    fn part(&self, index: usize) -> Result<Part, Failure> {
        self.parts.get(index).copied().ok_or_else(|| Failure(404, "past the end".into()))
    }
}

type Key = (InfoHash, usize);

/// The most recently used films, newest last.
#[derive(Default)]
pub struct Films(Mutex<Vec<(Key, Arc<OnceCell<Arc<Film>>>)>>);

impl Films {
    fn slot(&self, key: Key) -> Arc<OnceCell<Arc<Film>>> {
        let mut films = self.0.lock().unwrap();
        let slot = match films.iter().position(|f| f.0 == key) {
            Some(at) => films.remove(at).1,
            None => Arc::new(OnceCell::new()),
        };
        if films.len() >= PREPARED {
            films.remove(0);
        }
        films.push((key, slot.clone()));
        slot
    }
}

struct Reader(FileReader);

impl Source for Reader {
    async fn read(&mut self, offset: u64, length: usize) -> std::io::Result<Bytes> {
        let end = offset.saturating_add(length as u64).min(self.0.length());
        let mut out = BytesMut::with_capacity(end.saturating_sub(offset) as usize);
        let mut position = offset;
        while position < end {
            let data = self
                .0
                .read(position, (end - position) as usize)
                .await
                .map_err(std::io::Error::other)?;
            if data.is_empty() {
                break;
            }
            position += data.len() as u64;
            out.extend_from_slice(&data);
        }
        Ok(out.freeze())
    }

    async fn read_some(&mut self, offset: u64, length: usize) -> std::io::Result<Bytes> {
        let left = self.0.length().saturating_sub(offset);
        let length = (length as u64).min(left) as usize;
        if length == 0 {
            return Ok(Bytes::new());
        }
        self.0.read(offset, length).await.map_err(std::io::Error::other)
    }
}

fn media_failure(error: zlyva_media::Error) -> Failure {
    let status = if matches!(error, zlyva_media::Error::Io(_)) { 503 } else { 415 };
    Failure(status, error.to_string())
}

struct Target {
    handle: Handle,
    info: Arc<Info>,
    hash: InfoHash,
    /// 0-based.
    file: usize,
}

async fn target(app: &Arc<App>, hash: &str, index: usize) -> Result<Target, Failure> {
    let hash = InfoHash::parse(hash).ok_or_else(|| Failure(400, "bad info hash".into()))?;
    let handle = app.activate(hash).ok_or_else(Failure::missing)?;
    let info = stream::metadata(&handle).await?;
    let file = index
        .checked_sub(1)
        .filter(|&f| f < info.files.len())
        .ok_or_else(|| Failure(404, "no such file".into()))?;
    Ok(Target { handle, info, hash, file })
}

async fn reader(target: &Target, file: usize) -> Result<Reader, Failure> {
    target
        .handle
        .open(file)
        .await
        .map(Reader)
        .map_err(|e| Failure(503, e.to_string()))
}

async fn film(app: &Arc<App>, target: &Target) -> Result<Arc<Film>, Failure> {
    let slot = app.films.slot((target.hash, target.file));
    slot.get_or_try_init(|| async {
        let mut source = reader(target, target.file).await?;
        let movie = Movie::open(&mut source, target.info.files[target.file].length)
            .await
            .map_err(media_failure)?;
        let parts = movie.parts(PART_SECONDS);
        // Some audio formats are described by their first frame, not by the file header.
        let audio: Vec<u64> = movie.tracks.iter().filter(|t| t.kind == Kind::Audio).map(|t| t.number).collect();
        let mut first: Vec<Frame> = Vec::new();
        let mut start = movie.read_part(parts[0], &audio).map_err(media_failure)?;
        while !audio.iter().all(|&n| first.iter().any(|f| f.track == n)) {
            match start.next(&mut source).await.map_err(media_failure)? {
                Some(frames) => first.extend(frames),
                None => break,
            }
        }
        let codecs = movie
            .tracks
            .iter()
            .filter(|t| matches!(t.kind, Kind::Video | Kind::Audio))
            .map(|t| {
                let frame = first.iter().find(|f| f.track == t.number);
                let mut codec = mp4::codec(t, frame.map(|f| &f.data[..])).ok();
                if let (Some(codec), Some(frame)) = (codec.as_mut(), frame) {
                    codec.origin = Some(frame.time);
                }
                (t.number, codec)
            })
            .collect();
        // What is learnt here is kept for good, so it must not come from a damaged piece.
        source.0.confirm().await?;
        Ok(Arc::new(Film { movie, parts, codecs }))
    })
    .await
    .cloned()
}

fn is_subtitle(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    [".srt", ".ass", ".ssa", ".vtt"].iter().any(|e| lower.ends_with(e))
}

/// Subtitle files that belong to the video: named after it, wherever the release put them.
fn external_subtitles(info: &Info, file: usize) -> Vec<serde_json::Value> {
    let name = info.files[file].name();
    let stem = name.rsplit_once('.').map_or(name, |x| x.0).to_lowercase();
    let alone = info.files.iter().filter(|f| crate::stream::content_type(f.name()).starts_with("video/")).count() == 1;
    info.files
        .iter()
        .enumerate()
        .filter(|(_, f)| is_subtitle(f.name()) && f.length <= MAX_SUBTITLE_FILE)
        .filter(|(_, f)| alone || f.name().to_lowercase().starts_with(&stem))
        .take(16)
        .map(|(i, f)| {
            // The folder often says the language: "Subs/ukr/Film.srt".
            let mut label: Vec<&str> = f.path.rsplit('/').take(2).collect();
            label.reverse();
            json!({ "file": i + 1, "name": label.join("/") })
        })
        .collect()
}

async fn describe(
    State(app): State<Arc<App>>,
    Path((hash, index)): Path<(String, usize)>,
) -> Result<Json<serde_json::Value>, Failure> {
    let target = target(&app, &hash, index).await?;
    let film = film(&app, &target).await?;
    let movie = &film.movie;
    let mime = |number: u64| {
        film.codec(number).ok().map(|c| {
            let kind = if c.video { "video" } else { "audio" };
            format!("{kind}/mp4; codecs=\"{}\"", c.mime)
        })
    };
    let track = |t: &Track| {
        json!({
            "track": t.number,
            "language": t.language,
            "name": t.name,
            "default": t.default,
            "forced": t.forced,
            "codec": t.codec,
            "channels": t.channels,
            "mime": mime(t.number),
            "convertible": t.kind == Kind::Audio && convertible(t),
        })
    };
    let video = movie.video().ok_or_else(|| Failure(415, "no video track".into()))?;
    let audio: Vec<_> = movie.tracks.iter().filter(|t| t.kind == Kind::Audio).map(track).collect();
    let text: Vec<_> = movie
        .tracks
        .iter()
        .filter(|t| t.kind == Kind::Subtitle && !t.unreadable)
        .filter(|t| matches!(t.codec.as_str(), "S_TEXT/UTF8" | "S_TEXT/ASS" | "S_TEXT/SSA"))
        .map(track)
        .collect();
    let entry = &target.info.files[target.file];
    Ok(Json(json!({
        // Where the file lies in the torrent, to draw what is cached on the timeline.
        "offset": entry.offset,
        "length": entry.length,
        "duration": movie.duration,
        "video": {
            "track": video.number,
            "mime": mime(video.number),
            "codec": video.codec,
            "width": video.width,
            "height": video.height,
        },
        "audio": audio,
        "subtitles": text,
        "external": external_subtitles(&target.info, target.file),
        "parts": film.parts.iter().map(|p| movie.seconds(p.start.time as i64)).collect::<Vec<_>>(),
        // A jump to one of these starts at once; to anywhere else, the pictures since the last
        // one have to arrive and be decoded first.
        "keyframes": movie.cues.iter().map(|c| movie.seconds(c.time as i64)).collect::<Vec<_>>(),
        "convert": app.ffmpeg.is_some(),
    })))
}

/// Subtitle files of a video that is played as it is, and where it lies in the torrent.
async fn external(
    State(app): State<Arc<App>>,
    Path((hash, index)): Path<(String, usize)>,
) -> Result<Json<serde_json::Value>, Failure> {
    let target = target(&app, &hash, index).await?;
    let entry = &target.info.files[target.file];
    Ok(Json(json!({
        "offset": entry.offset,
        "length": entry.length,
        "external": external_subtitles(&target.info, target.file),
    })))
}

#[derive(Deserialize)]
struct TrackQuery {
    track: u64,
    #[serde(default)]
    part: usize,
    #[serde(default)]
    from: f64,
}

fn mp4_response(video: bool, body: impl Into<Body>) -> Response<Body> {
    Response::builder()
        .header(header::CONTENT_TYPE, if video { "video/mp4" } else { "audio/mp4" })
        .header(header::CACHE_CONTROL, "private, max-age=600")
        .body(body.into())
        .expect("valid headers")
}

async fn init(
    State(app): State<Arc<App>>,
    Path((hash, index)): Path<(String, usize)>,
    Query(query): Query<TrackQuery>,
) -> Result<Response<Body>, Failure> {
    let target = target(&app, &hash, index).await?;
    let film = film(&app, &target).await?;
    let (track, codec) = (film.track(query.track)?, film.codec(query.track)?);
    let body = mp4::init_segment(track, codec, film.movie.duration);
    Ok(mp4_response(codec.video, body))
}

/// The fragments of one part, made as its bytes arrive from the torrent.
struct Repackaging {
    film: Arc<Film>,
    track: u64,
    part: Part,
    frames: FrameReader,
    source: Reader,
    pending: Vec<Frame>,
    sequence: u32,
    done: bool,
}

impl Repackaging {
    async fn fragment(&mut self) -> Result<Option<Bytes>, zlyva_media::Error> {
        while !self.done {
            let video = self.film.codec(self.track).is_ok_and(|c| c.video);
            let (count, next) = match self.frames.next(&mut self.source).await? {
                Some(batch) => {
                    self.pending.extend(batch);
                    let count = mp4::ready_frames(&self.pending, video);
                    if count == 0 {
                        continue;
                    }
                    // Where the following fragment begins to be shown.
                    let next = self.pending[count..].iter().map(|f| f.time).min();
                    (count, next.map(|t| t.max(0) as u64))
                }
                None => {
                    // Before the last fragment: what was read unverified has to have passed.
                    self.source.0.confirm().await.map_err(std::io::Error::other)?;
                    self.done = true;
                    (self.pending.len(), self.part.next.map(|n| n.time))
                }
            };
            if count == 0 {
                break;
            }
            let (Ok(track), Ok(codec)) = (self.film.track(self.track), self.film.codec(self.track)) else {
                break;
            };
            let rest = self.pending.split_off(count);
            let body = mp4::media_segment(&self.film.movie, track, codec, &self.pending, next, self.sequence);
            self.pending = rest;
            self.sequence += 1;
            return Ok(Some(body));
        }
        Ok(None)
    }
}

async fn segment(
    State(app): State<Arc<App>>,
    Path((hash, index)): Path<(String, usize)>,
    Query(query): Query<TrackQuery>,
) -> Result<Response<Body>, Failure> {
    let target = target(&app, &hash, index).await?;
    let film = film(&app, &target).await?;
    let video = film.codec(query.track)?.video;
    let part = film.part(query.part)?;
    let frames = film.movie.read_part(part, &[query.track]).map_err(media_failure)?;
    let mut repackaging = Repackaging {
        track: query.track,
        part,
        frames,
        source: reader(&target, target.file).await?,
        pending: Vec::new(),
        sequence: (query.part as u32).wrapping_mul(1000) + 1,
        done: false,
        film,
    };
    // The first fragment is made before answering, so that a failure can still be reported.
    let first = repackaging.fragment().await.map_err(media_failure)?;
    app.db.set_viewed(target.hash, target.file + 1);
    let rest = futures_util::stream::try_unfold(repackaging, |mut repackaging| async move {
        let fragment = repackaging.fragment().await.map_err(std::io::Error::other)?;
        Ok::<_, std::io::Error>(fragment.map(|f| (f, repackaging)))
    });
    let body = futures_util::stream::iter(first.map(Ok::<_, std::io::Error>)).chain(rest);
    Ok(mp4_response(video, Body::from_stream(body)))
}

fn cues_json(cues: impl IntoIterator<Item = subtitles::Cue>) -> Json<serde_json::Value> {
    Json(serde_json::Value::Array(
        cues.into_iter()
            .map(|c| json!({ "start": c.start, "end": c.end, "text": c.text, "top": c.top }))
            .collect(),
    ))
}

/// Embedded subtitles of one part, or a whole subtitle file when `track` is 0.
async fn cues(
    State(app): State<Arc<App>>,
    Path((hash, index)): Path<(String, usize)>,
    Query(query): Query<TrackQuery>,
) -> Result<Json<serde_json::Value>, Failure> {
    let target = target(&app, &hash, index).await?;
    if query.track == 0 {
        let entry = &target.info.files[target.file];
        if !is_subtitle(entry.name()) || entry.length > MAX_SUBTITLE_FILE {
            return Err(Failure(415, "not a subtitle file".into()));
        }
        let mut source = reader(&target, target.file).await?;
        let data = source
            .read(0, entry.length as usize)
            .await
            .map_err(|e| Failure(503, e.to_string()))?;
        source.0.confirm().await?;
        let lower = entry.name().to_ascii_lowercase();
        // A whole file takes a while to parse; the two async workers have streaming to do.
        let parsed = tokio::task::spawn_blocking(move || {
            let text = subtitles::decode(&data);
            if lower.ends_with(".ass") || lower.ends_with(".ssa") {
                subtitles::parse_ass(&text)
            } else {
                subtitles::parse_srt(&text)
            }
        })
        .await
        .map_err(|e| Failure(500, e.to_string()))?;
        return Ok(cues_json(parsed));
    }
    let film = film(&app, &target).await?;
    let track = film.track(query.track)?;
    let part = film.part(query.part)?;
    let mut source = reader(&target, target.file).await?;
    let frames = film
        .movie
        .frames(&mut source, part, &[track.number])
        .await
        .map_err(media_failure)?;
    source.0.confirm().await?;
    let movie = &film.movie;
    Ok(cues_json(frames.iter().filter_map(|f| {
        let start = movie.seconds(f.time);
        let end = start + f.duration.map_or(4.0, |d| movie.seconds(d as i64));
        subtitles::block_text(&track.codec, &f.data).map(|(text, top)| subtitles::Cue { start, end, text, top })
    })))
}

/// Whether ffmpeg can be given this track's frames to decode.
fn convertible(track: &Track) -> bool {
    let codec = track.codec.as_str();
    !track.unreadable
        && (matches!(codec, "A_EAC3" | "A_TRUEHD" | "A_MLP" | "A_FLAC")
            || ["A_AC3", "A_DTS", "A_MPEG/L"].iter().any(|c| codec.starts_with(c))
            || (codec == "A_PCM/INT/LIT" && matches!(track.bits, 16 | 24 | 32)))
}

/// Stops the task that feeds the converter when its response is dropped.
struct Feeding(tokio::task::JoinHandle<std::io::Result<()>>);

impl Drop for Feeding {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// An audio track the browser cannot decode, converted to AAC by ffmpeg from about `from`
/// seconds on; the `x-start` header says where exactly. ffmpeg gets the track's frames over a
/// pipe: it opens nothing, and does not have to find its own way through the file.
async fn converted(
    State(app): State<Arc<App>>,
    Path((hash, index)): Path<(String, usize)>,
    Query(query): Query<TrackQuery>,
) -> Result<Response<Body>, Failure> {
    let ffmpeg = app.ffmpeg.clone().ok_or_else(|| Failure(501, "ffmpeg is not installed".into()))?;
    let target = target(&app, &hash, index).await?;
    let film = film(&app, &target).await?;
    let track = film.track(query.track)?;
    if track.kind != Kind::Audio || !convertible(track) {
        return Err(Failure(415, "this track cannot be converted".into()));
    }
    let (number, channels) = (track.number, track.channels);
    let movie = &film.movie;
    let from = if query.from.is_finite() { query.from.clamp(0.0, movie.duration) } else { 0.0 };

    // Sound and picture are interleaved loosely, so look from a little before.
    let mut at = film
        .parts
        .partition_point(|p| movie.seconds(p.start.time as i64) <= from - 1.0)
        .saturating_sub(1);
    let mut source = reader(&target, target.file).await?;
    let mut frames = movie.read_part(film.part(at)?, &[number]).map_err(media_failure)?;
    let mut pending: Vec<Frame> = Vec::new();
    while pending.is_empty() {
        match frames.next(&mut source).await.map_err(media_failure)? {
            Some(batch) => pending.extend(batch.into_iter().filter(|f| movie.seconds(f.time) >= from - 0.2)),
            None => {
                at += 1;
                let Some(&part) = film.parts.get(at) else { break };
                frames = movie.read_part(part, &[number]).map_err(media_failure)?;
            }
        }
    }
    let start = pending.first().map_or(from, |f| movie.seconds(f.time).max(0.0));
    // Timestamps in the pipe count from the first frame.
    let origin = pending.first().map_or(0, |f| f.time.max(0));
    let header = mka::header(track, movie.scale);

    let bitrate = if channels > 2 { "384k" } else { "192k" };
    let mut child = tokio::process::Command::new(ffmpeg)
        .args(["-loglevel", "error", "-probesize", "32k", "-analyzeduration", "0", "-f", "matroska"])
        .args(["-i", "pipe:0", "-map", "0:a:0", "-c:a", "aac", "-b:a", bitrate])
        // Surround stays surround: the viewer's device knows better how to mix it down. The
        // named layouts are the ones every decoder takes; more than six channels become 5.1.
        // Gaps in the source are filled with silence, so that what follows stays in step.
        .args(["-af", "aresample=async=1,aformat=channel_layouts=mono|stereo|5.1"])
        .args(["-f", "mp4", "-movflags", "frag_keyframe+empty_moov+default_base_moof"])
        .args(["-frag_duration", "250000", "-flush_packets", "1", "pipe:1"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| Failure(501, "ffmpeg cannot be started".into()))?;
    let mut input = child.stdin.take().expect("piped");
    let output = child.stdout.take().expect("piped");
    let film = film.clone();
    // The pipe holds the feeder back to the speed at which the player takes the sound.
    let feeding = Feeding(tokio::spawn(async move {
        input.write_all(&header).await?;
        loop {
            input.write_all(&mka::clusters(&pending, origin)).await?;
            match frames.next(&mut source).await.map_err(std::io::Error::other)? {
                Some(batch) => pending = batch,
                None => {
                    at += 1;
                    let Some(&part) = film.parts.get(at) else {
                        return source.0.confirm().await.map_err(std::io::Error::other);
                    };
                    frames = film.movie.read_part(part, &[number]).map_err(std::io::Error::other)?;
                    pending.clear();
                }
            }
        }
    }));
    // The child lives as long as the response: when the player goes away it is killed.
    let stream = futures_util::stream::try_unfold((output, child, feeding), |(mut output, child, mut feeding)| async move {
        let mut chunk = BytesMut::with_capacity(64 * 1024);
        if output.read_buf(&mut chunk).await? == 0 {
            // A source that failed must not pass for the end of the film.
            (&mut feeding.0).await.map_err(std::io::Error::other)??;
            return Ok::<_, std::io::Error>(None);
        }
        Ok(Some((chunk.freeze(), (output, child, feeding))))
    });
    Ok(Response::builder()
        .header(header::CONTENT_TYPE, "audio/mp4")
        .header(header::CACHE_CONTROL, "no-store")
        .header("x-start", format!("{start:.3}"))
        .body(Body::from_stream(stream))
        .expect("valid headers"))
}

pub fn routes() -> Router<Arc<App>> {
    Router::new()
        .route("/remux/{hash}/{file}", get(describe))
        .route("/remux/{hash}/{file}/init", get(init))
        .route("/remux/{hash}/{file}/segment", get(segment))
        .route("/remux/{hash}/{file}/cues", get(cues))
        .route("/remux/{hash}/{file}/audio", get(converted))
        .route("/remux/{hash}/{file}/external", get(external))
}
