//! The TorrServer MatriX HTTP API.

use crate::db::Position;
use crate::app::{from_torrent_file, App, Failure, Incoming, Labels};
use crate::settings::Settings;
use crate::stream;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Multipart, Path, RawQuery, State};
use axum::http::{header, HeaderMap, Method, Response};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use zlyva_engine::metainfo::Info;
use zlyva_engine::InfoHash;

type Shared = State<Arc<App>>;

/// What may stay unescaped in one path segment of a stream URL.
const SEGMENT: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'.').remove(b'_').remove(b'~');

pub fn routes() -> Router<Arc<App>> {
    Router::new()
        .route("/echo", get(echo))
        .route("/torrents", post(torrents))
        .route("/torrent/upload", post(upload).layer(DefaultBodyLimit::max(64 << 20)))
        .route("/stream", get(stream_root))
        .route("/stream/{*name}", get(stream_root))
        .route("/play/{hash}/{id}", get(play))
        .route("/playlist", get(playlist))
        .route("/playlist/{*name}", get(playlist))
        .route("/playlistall/all.m3u", get(playlist_all))
        .route("/cache", post(cache))
        .route("/settings", post(settings))
        .route("/viewed", post(viewed))
        .route("/position", post(position))
}

async fn echo() -> &'static str {
    // Clients look for "MatriX" to decide which API to speak.
    concat!("MatriX.zlyva-", env!("CARGO_PKG_VERSION"))
}

fn hash_of(value: &str) -> Result<InfoHash, Failure> {
    InfoHash::parse(value).ok_or_else(|| Failure::bad("bad hash"))
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct TorrentsRequest {
    action: String,
    link: String,
    hash: String,
    title: String,
    poster: String,
    category: String,
    data: String,
    save_to_db: bool,
}

impl TorrentsRequest {
    fn labels(&self) -> Labels {
        Labels {
            title: self.title.clone(),
            poster: self.poster.clone(),
            category: self.category.clone(),
            data: self.data.clone(),
        }
    }
}

async fn torrents(State(app): Shared, Json(request): Json<TorrentsRequest>) -> Result<Response<Body>, Failure> {
    let done = || Ok(Response::new(Body::empty()));
    match request.action.as_str() {
        "add" => {
            let incoming = app.resolve(&request.link).await?;
            let hash = incoming.info_hash;
            app.add(incoming, request.labels(), request.save_to_db);
            Ok(Json(app.status(hash).await.ok_or_else(Failure::missing)?).into_response())
        }
        "get" => {
            let hash = hash_of(&request.hash)?;
            Ok(Json(app.status(hash).await.ok_or_else(Failure::missing)?).into_response())
        }
        "list" => {
            let mut all = Vec::new();
            for hash in app.listed() {
                all.extend(app.status(hash).await);
            }
            Ok(Json(all).into_response())
        }
        "set" => {
            let hash = hash_of(&request.hash)?;
            let found = app.db.update(hash, |r| {
                r.title = request.title.clone();
                r.poster = request.poster.clone();
                r.category = request.category.clone();
                r.data = request.data.clone();
            });
            if !found {
                return Err(Failure::missing());
            }
            done()
        }
        "rem" => {
            app.remove(hash_of(&request.hash)?).await;
            done()
        }
        "drop" => {
            app.drop_torrent(hash_of(&request.hash)?).await;
            done()
        }
        "wipe" => {
            for hash in app.listed() {
                app.remove(hash).await;
            }
            done()
        }
        _ => Err(Failure::bad("unknown action")),
    }
}

async fn upload(State(app): Shared, mut form: Multipart) -> Result<Response<Body>, Failure> {
    let mut fields: HashMap<String, String> = HashMap::new();
    let mut files = Vec::new();
    while let Some(field) = form.next_field().await.map_err(|e| Failure::bad(e.to_string()))? {
        let name = field.name().unwrap_or_default().to_string();
        if field.file_name().is_some() {
            let data = field.bytes().await.map_err(|e| Failure::bad(e.to_string()))?;
            files.push(from_torrent_file(data)?);
        } else {
            let text = field.text().await.map_err(|e| Failure::bad(e.to_string()))?;
            fields.insert(name, text);
        }
        if files.len() > 100 {
            return Err(Failure::bad("too many files"));
        }
    }
    let mut take = |k: &str| fields.remove(k).unwrap_or_default();
    let save = !matches!(take("save").as_str(), "" | "false" | "0");
    let labels = Labels {
        title: take("title"),
        poster: take("poster"),
        category: take("category"),
        data: take("data"),
    };
    let mut statuses = Vec::new();
    for incoming in files {
        let hash = incoming.info_hash;
        app.add(incoming, labels.clone(), save);
        statuses.extend(app.status(hash).await);
    }
    match statuses.len() {
        0 => Err(Failure::bad("no .torrent file in the request")),
        1 => Ok(Json(statuses.remove(0)).into_response()),
        _ => Ok(Json(statuses).into_response()),
    }
}

/// The query of `/stream`: values, and flags given without one (`&play`).
fn query_map(query: Option<String>) -> HashMap<String, String> {
    url::form_urlencoded::parse(query.unwrap_or_default().as_bytes())
        .into_owned()
        .collect()
}

async fn stream_root(
    State(app): Shared,
    method: Method,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
) -> Result<Response<Body>, Failure> {
    stream_request(app, method, headers, query_map(query)).await
}

/// The 0-based file a request names, by TorrServer's 1-based `index`.
fn file_index(info: &Info, index: Option<&String>) -> Result<usize, Failure> {
    if info.files.len() == 1 {
        return Ok(0);
    }
    index
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&i| i >= 1 && i <= info.files.len())
        .map(|i| i - 1)
        .ok_or_else(|| Failure::bad("the torrent has several files: give a valid index"))
}

async fn stream_request(
    app: Arc<App>,
    method: Method,
    headers: HeaderMap,
    query: HashMap<String, String>,
) -> Result<Response<Body>, Failure> {
    let has = |k: &str| query.contains_key(k);
    let value = |k: &str| query.get(k).cloned().unwrap_or_default();
    let link = value("link");
    if link.is_empty() {
        return Err(Failure::bad("link is required"));
    }
    let labels = Labels {
        title: value("title"),
        poster: value("poster"),
        category: value("category"),
        data: String::new(),
    };
    // A bare hash of a torrent we know starts it from what we have; anything else is added.
    let known = InfoHash::parse(&link).filter(|&h| app.known(h) && !has("save"));
    let (hash, handle) = match known {
        Some(hash) => (hash, app.activate(hash).ok_or_else(Failure::missing)?),
        None => {
            let incoming: Incoming = app.resolve(&link).await?;
            let hash = incoming.info_hash;
            (hash, app.add(incoming, labels, has("save")))
        }
    };

    let info = || stream::metadata(&handle);

    if has("m3u") {
        let info = info().await?;
        return Ok(playlist_response(&info.name, playlist_body(&app, &headers, &info, has("fromlast"))));
    }
    if has("preload") {
        let info = info().await?;
        let file = file_index(&info, query.get("index"))?;
        handle.preload(file, app.settings().preload_bytes());
        if !has("play") {
            app.wait_preload(&handle, Duration::from_secs(180)).await;
        }
    }
    if has("play") {
        let info = info().await?;
        let file = file_index(&info, query.get("index"))?;
        return stream::serve(&app, handle, &info, file, &method, &headers).await;
    }
    if has("stat") {
        info().await?;
    }
    Ok(Json(app.status(hash).await.ok_or_else(Failure::missing)?).into_response())
}

async fn play(
    State(app): Shared,
    Path((hash, id)): Path<(String, String)>,
    method: Method,
    headers: HeaderMap,
) -> Result<Response<Body>, Failure> {
    let hash = hash_of(&hash)?;
    let handle = app.activate(hash).ok_or_else(Failure::missing)?;
    let info = stream::metadata(&handle).await?;
    let file = file_index(&info, Some(&id))?;
    stream::serve(&app, handle, &info, file, &method, &headers).await
}

fn is_media(name: &str) -> bool {
    let kind = stream::content_type(name);
    kind.starts_with("video/") || kind.starts_with("audio/")
}

fn base_url(headers: &HeaderMap) -> String {
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .filter(|h| !h.contains(['/', '\r', '\n', ' ']))
        .unwrap_or("127.0.0.1:8090");
    format!("http://{host}")
}

/// Playlist entries for the media files of a torrent, external audio and subtitles that share
/// a video's name attached to it.
fn playlist_body(app: &App, headers: &HeaderMap, info: &Info, from_last: bool) -> String {
    let base = base_url(headers);
    let url = |index: usize| {
        let name = utf8_percent_encode(info.files[index].name(), SEGMENT);
        format!("{base}/stream/{name}?link={}&index={}&play", info.info_hash, index + 1)
    };
    let stem = |name: &str| name.rsplit_once('.').map_or(name.to_string(), |x| x.0.to_ascii_lowercase());
    let videos: Vec<usize> = (0..info.files.len())
        .filter(|&i| stream::content_type(info.files[i].name()).starts_with("video/"))
        .collect();
    let listed: Vec<usize> = if videos.is_empty() {
        (0..info.files.len()).filter(|&i| is_media(info.files[i].name())).collect()
    } else {
        videos.clone()
    };
    let last = app
        .db
        .viewed(Some(info.info_hash))
        .into_iter()
        .map(|(_, f)| f)
        .max()
        .filter(|_| from_last);
    let mut out = String::new();
    for index in listed {
        if last.is_some_and(|l| index + 1 < l) {
            continue;
        }
        let name = info.files[index].name();
        out.push_str(&format!("#EXTINF:0,{name}\n"));
        if !videos.is_empty() {
            let base_name = stem(name);
            for (other, file) in info.files.iter().enumerate() {
                let kind = stream::content_type(file.name());
                let attached = kind.starts_with("audio/") || kind.contains("subrip") || kind.contains("ssa");
                if attached && stem(file.name()).starts_with(&base_name) {
                    out.push_str(&format!("#EXTVLCOPT:input-slave={}\n", url(other)));
                }
            }
        }
        out.push_str(&url(index));
        out.push('\n');
    }
    out
}

fn playlist_response(name: &str, body: String) -> Response<Body> {
    let file = utf8_percent_encode(name, SEGMENT);
    (
        [
            (header::CONTENT_TYPE, "audio/x-mpegurl; charset=utf-8".to_string()),
            (header::CONTENT_DISPOSITION, format!("attachment; filename*=UTF-8''{file}.m3u")),
        ],
        format!("#EXTM3U\n{body}"),
    )
        .into_response()
}

async fn playlist(
    State(app): Shared,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
) -> Result<Response<Body>, Failure> {
    let query = query_map(query);
    let hash = hash_of(query.get("hash").map_or("", String::as_str))?;
    let info = app.info(hash).ok_or_else(Failure::missing)?;
    let body = playlist_body(&app, &headers, &info, query.contains_key("fromlast"));
    Ok(playlist_response(&info.name, body))
}

async fn playlist_all(State(app): Shared, headers: HeaderMap) -> Response<Body> {
    let mut body = String::new();
    for hash in app.listed() {
        if let Some(info) = app.info(hash) {
            body.push_str(&playlist_body(&app, &headers, &info, false));
        }
    }
    playlist_response("all", body)
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ActionRequest {
    action: String,
    hash: String,
    file_index: usize,
    sets: Value,
}

async fn cache(State(app): Shared, Json(request): Json<ActionRequest>) -> Result<Json<Value>, Failure> {
    let hash = hash_of(&request.hash)?;
    let status = app.status(hash).await.ok_or_else(Failure::missing)?;
    let map = match app.session.get(hash) {
        Some(h) => h.cache_map().await.unwrap_or_default(),
        None => Default::default(),
    };
    let pieces: serde_json::Map<String, Value> = map
        .pieces
        .iter()
        .map(|p| {
            let value = json!({
                "Id": p.index,
                "Length": p.length,
                "Size": p.downloaded,
                "Completed": p.completed,
                "Priority": p.priority,
            });
            (p.index.to_string(), value)
        })
        .collect();
    let readers: Vec<Value> = map
        .streams
        .iter()
        .map(|s| json!({"Start": s.start_piece, "End": s.end_piece, "Reader": s.piece}))
        .collect();
    Ok(Json(json!({
        "Hash": hash.to_string(),
        "Capacity": map.capacity,
        "Filled": map.filled,
        "PiecesLength": map.piece_length,
        "PiecesCount": map.piece_count,
        "Torrent": status,
        "Pieces": pieces,
        "Readers": readers,
    })))
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct PositionRequest {
    action: String,
    hash: String,
    file_index: usize,
    seconds: f64,
    duration: f64,
}

/// Where the web player left off.
async fn position(State(app): Shared, Json(request): Json<PositionRequest>) -> Result<Json<Value>, Failure> {
    let hash = hash_of(&request.hash)?;
    if !app.known(hash) {
        return Err(Failure::missing());
    }
    match request.action.as_str() {
        "set" => {
            let valid = |v: f64| v.is_finite() && (0.0..1e7).contains(&v);
            if request.file_index == 0 || request.file_index > 100_000 || !valid(request.seconds) || !valid(request.duration) {
                return Err(Failure::bad("invalid position"));
            }
            app.db.set_position(
                hash,
                request.file_index,
                Position { seconds: request.seconds, duration: request.duration },
            );
            Ok(Json(Value::Null))
        }
        "get" => Ok(Json(match app.db.position(hash, request.file_index) {
            Some(p) => json!({ "seconds": p.seconds, "duration": p.duration }),
            None => Value::Null,
        })),
        _ => Err(Failure::bad("unknown action")),
    }
}

async fn settings(State(app): Shared, Json(request): Json<ActionRequest>) -> Result<Response<Body>, Failure> {
    match request.action.as_str() {
        "get" => Ok(Json(app.settings()).into_response()),
        "set" => {
            let merged = app
                .settings()
                .merged(&request.sets)
                .ok_or_else(|| Failure::bad("invalid settings"))?;
            app.apply_settings(merged);
            Ok(Response::new(Body::empty()))
        }
        "def" => {
            app.apply_settings(Settings::default());
            Ok(Response::new(Body::empty()))
        }
        _ => Err(Failure::bad("unknown action")),
    }
}

async fn viewed(State(app): Shared, Json(request): Json<ActionRequest>) -> Result<Response<Body>, Failure> {
    match request.action.as_str() {
        "set" => {
            app.db.set_viewed(hash_of(&request.hash)?, request.file_index);
            Ok(Response::new(Body::empty()))
        }
        "rem" => {
            app.db.clear_viewed(hash_of(&request.hash)?, request.file_index);
            Ok(Response::new(Body::empty()))
        }
        "list" => {
            let hash = match request.hash.as_str() {
                "" => None,
                h => Some(hash_of(h)?),
            };
            let list: Vec<Value> = app
                .db
                .viewed(hash)
                .into_iter()
                .map(|(hash, file_index)| json!({"hash": hash, "file_index": file_index}))
                .collect();
            Ok(Json(list).into_response())
        }
        _ => Err(Failure::bad("unknown action")),
    }
}
