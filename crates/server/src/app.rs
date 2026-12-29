//! Server state and the operations on torrents that several endpoints share.

use crate::db::{Db, Record};
use crate::security::Rules;
use crate::settings::Settings;
use bytes::Bytes;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use zlyva_engine::guard;
use zlyva_engine::metainfo::{self, Info};
use zlyva_engine::session::{Config, Handle, Session};
use zlyva_engine::torrent::{Source, Stats};
use zlyva_engine::InfoHash;

/// Unsaved torrents remembered after they stop, so a player can come back to them with their
/// trackers and metadata intact.
const REMEMBERED: usize = 64;
const MAX_TORRENT_FILE: usize = 16 << 20;

#[derive(Debug)]
pub struct Failure(pub u16, pub String);

impl Failure {
    pub fn bad(message: impl Into<String>) -> Failure {
        Failure(400, message.into())
    }

    pub fn missing() -> Failure {
        Failure(404, "torrent not found".into())
    }
}

impl From<zlyva_engine::torrent::ReadError> for Failure {
    fn from(e: zlyva_engine::torrent::ReadError) -> Failure {
        Failure(503, e.to_string())
    }
}

impl axum::response::IntoResponse for Failure {
    fn into_response(self) -> axum::response::Response {
        let status = axum::http::StatusCode::from_u16(self.0).unwrap_or(axum::http::StatusCode::BAD_REQUEST);
        (status, self.1).into_response()
    }
}

/// An address written into the link itself is never looked up.
fn refuse_off_limits(url: &url::Url) -> Result<(), Failure> {
    let host = url.host_str().unwrap_or("").trim_start_matches('[').trim_end_matches(']');
    if host.parse().is_ok_and(guard::off_limits) {
        return Err(Failure::bad("this address is not allowed"));
    }
    Ok(())
}

/// A torrent as it was added, before the engine knows more.
#[derive(Default)]
pub struct Incoming {
    pub info_hash: InfoHash,
    pub info: Option<Arc<Info>>,
    pub name: Option<String>,
    pub trackers: Vec<String>,
    pub peers: Vec<std::net::SocketAddr>,
}

impl From<metainfo::Magnet> for Incoming {
    fn from(magnet: metainfo::Magnet) -> Incoming {
        Incoming {
            info_hash: magnet.info_hash,
            info: None,
            name: magnet.name,
            trackers: magnet.trackers,
            peers: magnet.peers,
        }
    }
}

#[derive(Default, Clone)]
pub struct Labels {
    pub title: String,
    pub poster: String,
    pub category: String,
    pub data: String,
}

/// What the list shows about a torrent's content.
struct Listing {
    name: String,
    size: u64,
    files: Vec<(String, u64)>,
}

impl Listing {
    fn of(info: &Info) -> Arc<Listing> {
        Arc::new(Listing {
            name: info.name.clone(),
            size: info.total_length,
            files: info.files.iter().map(|f| (f.path.clone(), f.length)).collect(),
        })
    }
}

#[derive(Clone)]
struct Remembered {
    record: Record,
    info: Option<Arc<Info>>,
    used: u64,
}

/// Clients for `.torrent` links, by where the link leads.
pub struct Downloads {
    pub home: reqwest::Client,
    pub outside: reqwest::Client,
}

pub struct App {
    pub session: Arc<Session>,
    pub db: Db,
    pub settings: RwLock<Settings>,
    pub rules: Rules,
    pub memory_limit: Option<u64>,
    /// Command line switch that keeps the open trackers out whatever the settings say.
    pub no_default_trackers: bool,
    pub ffmpeg: Option<std::path::PathBuf>,
    pub downloads: Downloads,
    pub films: crate::remux::Films,
    recent: Mutex<(HashMap<InfoHash, Remembered>, u64)>,
    /// Of saved torrents that are not running.
    listings: Mutex<HashMap<InfoHash, Arc<Listing>>>,
}

fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs() as i64)
}

impl App {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        session: Arc<Session>,
        db: Db,
        settings: Settings,
        rules: Rules,
        memory_limit: Option<u64>,
        no_default_trackers: bool,
        ffmpeg: Option<std::path::PathBuf>,
        downloads: Downloads,
    ) -> App {
        App {
            session,
            db,
            settings: RwLock::new(settings),
            rules,
            memory_limit,
            no_default_trackers,
            ffmpeg,
            downloads,
            films: Default::default(),
            recent: Mutex::new((HashMap::new(), 0)),
            listings: Default::default(),
        }
    }

    pub fn settings(&self) -> Settings {
        self.settings.read().unwrap().clone()
    }

    pub fn apply_settings(&self, settings: Settings) {
        let mut config: Config = (*self.session.config()).clone();
        settings.apply(&mut config, self.db.dir(), self.memory_limit);
        if self.no_default_trackers {
            config.default_trackers.clear();
        }
        self.db.save_settings(&settings);
        self.session.set_config(config);
        *self.settings.write().unwrap() = settings;
    }

    pub fn known(&self, hash: InfoHash) -> bool {
        self.session.get(hash).is_some()
            || self.db.get(hash).is_some()
            || self.recent.lock().unwrap().0.contains_key(&hash)
    }

    pub fn record(&self, hash: InfoHash) -> Option<Record> {
        self.db
            .get(hash)
            .or_else(|| self.recent.lock().unwrap().0.get(&hash).map(|r| r.record.clone()))
    }

    /// The metadata of a torrent, running or not.
    pub fn info(&self, hash: InfoHash) -> Option<Arc<Info>> {
        if let Some(info) = self.session.get(hash).and_then(|h| h.info()) {
            return Some(info);
        }
        if let Some(info) = self.recent.lock().unwrap().0.get(&hash).and_then(|r| r.info.clone()) {
            return Some(info);
        }
        let raw = self.db.load_info(hash)?;
        Info::parse(raw.into(), Some(hash)).ok()
    }

    fn listing(&self, hash: InfoHash) -> Option<Arc<Listing>> {
        if let Some(info) = self.session.get(hash).and_then(|h| h.info()) {
            return Some(Listing::of(&info));
        }
        if let Some(listing) = self.listings.lock().unwrap().get(&hash) {
            return Some(listing.clone());
        }
        let listing = Listing::of(&*self.info(hash)?);
        self.listings.lock().unwrap().insert(hash, listing.clone());
        Some(listing)
    }

    fn remember(&self, hash: InfoHash, record: Record, info: Option<Arc<Info>>) {
        let mut recent = self.recent.lock().unwrap();
        recent.1 += 1;
        let used = recent.1;
        recent.0.insert(hash, Remembered { record, info, used });
        while recent.0.len() > REMEMBERED {
            let oldest = recent.0.iter().min_by_key(|(_, r)| r.used).map(|(h, _)| *h);
            match oldest {
                Some(h) => recent.0.remove(&h),
                None => break,
            };
        }
    }

    /// Parses a link the way TorrServer accepts it: magnet, bare hash or the URL of a
    /// `.torrent` file (which may redirect to a magnet link).
    pub async fn resolve(&self, link: &str) -> Result<Incoming, Failure> {
        let link = link.trim();
        if link.starts_with("http://") || link.starts_with("https://") {
            return self.fetch(link).await;
        }
        let magnet = metainfo::parse_magnet(link).map_err(|e| Failure::bad(e.to_string()))?;
        Ok(magnet.into())
    }

    async fn fetch(&self, link: &str) -> Result<Incoming, Failure> {
        let mut url = url::Url::parse(link).map_err(|_| Failure::bad("bad link"))?;
        // A link to the outside world may not be redirected back in; one to home may.
        let mut at_home = guard::leads_inside(&url).await;
        // Redirects are followed by hand: trackers answer some links with a magnet URI.
        for _ in 0..6 {
            refuse_off_limits(&url)?;
            if !at_home && guard::names_inside(&url) {
                return Err(Failure::bad("this address is not allowed"));
            }
            // The URL often carries a passkey: errors must not repeat it.
            let client = if at_home { &self.downloads.home } else { &self.downloads.outside };
            let mut response = client
                .get(url.clone())
                .send()
                .await
                .map_err(|_| Failure::bad("cannot download the .torrent file"))?;
            at_home = guard::still_home(at_home, response.remote_addr());
            if response.status().is_redirection() {
                let next = response
                    .headers()
                    .get(reqwest::header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .ok_or_else(|| Failure::bad("redirect without a target"))?;
                if next.starts_with("magnet:") {
                    let magnet = metainfo::parse_magnet(next).map_err(|e| Failure::bad(e.to_string()))?;
                    return Ok(magnet.into());
                }
                url = url.join(next).map_err(|_| Failure::bad("bad redirect"))?;
                if !matches!(url.scheme(), "http" | "https") {
                    return Err(Failure::bad("bad redirect"));
                }
                continue;
            }
            if !response.status().is_success() {
                return Err(Failure::bad(format!("the .torrent URL answered {}", response.status().as_u16())));
            }
            let mut data = Vec::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|_| Failure::bad("cannot download the .torrent file"))?
            {
                if data.len() + chunk.len() > MAX_TORRENT_FILE {
                    return Err(Failure::bad(".torrent file too large"));
                }
                data.extend_from_slice(&chunk);
            }
            return from_torrent_file(data.into());
        }
        Err(Failure::bad("too many redirects"))
    }

    /// Starts (or refreshes) a torrent with its labels, saving it to the list if asked.
    pub fn add(self: &Arc<Self>, incoming: Incoming, labels: Labels, save: bool) -> Handle {
        let hash = incoming.info_hash;
        let existing = self.record(hash);
        let mut record = existing.clone().unwrap_or_else(|| Record { timestamp: now(), ..Record::default() });
        for (field, value) in [
            (&mut record.title, labels.title),
            (&mut record.poster, labels.poster),
            (&mut record.category, labels.category),
            (&mut record.data, labels.data),
        ] {
            if !value.is_empty() {
                *field = value;
            }
        }
        for t in &incoming.trackers {
            if !record.trackers.contains(t) && record.trackers.len() < metainfo::MAX_TRACKERS {
                record.trackers.push(t.clone());
            }
        }
        let info = incoming.info.or_else(|| self.info(hash));
        if record.name.is_empty() {
            record.name = info
                .as_ref()
                .map(|i| i.name.clone())
                .or(incoming.name)
                .unwrap_or_default();
        }
        if let Some(info) = &info {
            record.size = info.total_length;
        }
        let saved = save || self.db.get(hash).is_some();
        if saved {
            self.db.put(hash, record.clone());
            if let Some(info) = &info {
                self.db.save_info(hash, &info.raw);
            }
        }
        self.remember(hash, record.clone(), info.clone());

        let handle = self.session.add(Source {
            info_hash: hash,
            info: info.clone(),
            name: Some(record.name.clone()).filter(|n| !n.is_empty()),
            trackers: record.trackers,
            peers: incoming.peers,
        });
        if info.is_none() {
            self.keep_metadata(handle.clone());
        }
        handle
    }

    /// Once the metadata arrives from peers, keeps it so it is never fetched again.
    fn keep_metadata(self: &Arc<Self>, handle: Handle) {
        let app = Arc::downgrade(self);
        tokio::spawn(async move {
            let Some(info) = handle.wait_info().await else { return };
            let Some(app) = app.upgrade() else { return };
            let hash = info.info_hash;
            let fill = |r: &mut Record| {
                r.name = info.name.clone();
                r.size = info.total_length;
            };
            if app.db.update(hash, fill) {
                app.db.save_info(hash, &info.raw);
            }
            let mut recent = app.recent.lock().unwrap();
            if let Some(r) = recent.0.get_mut(&hash) {
                fill(&mut r.record);
                r.info = Some(info.clone());
            }
            drop(recent);
        });
    }

    /// The running torrent, started again from what we know if it has stopped.
    pub fn activate(self: &Arc<Self>, hash: InfoHash) -> Option<Handle> {
        if let Some(handle) = self.session.get(hash) {
            return Some(handle);
        }
        if !self.known(hash) {
            return None;
        }
        let incoming = Incoming { info_hash: hash, ..Incoming::default() };
        Some(self.add(incoming, Labels::default(), false))
    }

    pub async fn remove(&self, hash: InfoHash) {
        self.recent.lock().unwrap().0.remove(&hash);
        self.listings.lock().unwrap().remove(&hash);
        self.db.remove(hash);
        self.session.remove(hash, true).await;
    }

    pub async fn drop_torrent(&self, hash: InfoHash) {
        let delete = self.settings().remove_cache_on_drop;
        self.session.remove(hash, delete).await;
    }

    /// Hashes of everything in the list: saved torrents and running ones.
    pub fn listed(&self) -> Vec<InfoHash> {
        let mut all: Vec<(i64, InfoHash)> = self.db.all().into_iter().map(|(h, r)| (r.timestamp, h)).collect();
        for handle in self.session.list() {
            let hash = handle.info_hash();
            if !all.iter().any(|x| x.1 == hash) {
                all.push((self.record(hash).map_or(0, |r| r.timestamp), hash));
            }
        }
        all.sort_by(|a, b| b.cmp(a));
        all.into_iter().map(|x| x.1).collect()
    }

    /// The `TorrentStatus` object of the TorrServer API.
    pub async fn status(&self, hash: InfoHash) -> Option<Value> {
        let handle = self.session.get(hash);
        let record = self.record(hash);
        let stats = match &handle {
            Some(h) => h.stats().await,
            None => None,
        };
        if stats.is_none() && record.is_none() {
            return None;
        }
        let running = stats.is_some();
        let record = record.unwrap_or_default();
        let s: Stats = stats.unwrap_or_default();
        let info = self.listing(hash);
        let (stat, stat_string) = match (running, &info) {
            (false, _) => (5, "Torrent in db"),
            (true, None) => (1, "Torrent getting info"),
            (true, Some(_)) if s.preload_size > s.preloaded_bytes => (2, "Torrent preload"),
            (true, Some(_)) => (3, "Torrent working"),
        };
        let files: Vec<Value> = info
            .as_ref()
            .map(|i| {
                i.files
                    .iter()
                    .enumerate()
                    .map(|(n, (path, length))| json!({"id": n + 1, "path": path, "length": length}))
                    .collect()
            })
            .unwrap_or_default();
        let name = info.as_ref().map_or(record.name.clone(), |i| i.name.clone());
        let size = info.as_ref().map_or(record.size, |i| i.size);
        let mut out = json!({
            "title": if record.title.is_empty() { name.clone() } else { record.title },
            "poster": record.poster,
            "category": record.category,
            "data": record.data,
            "timestamp": record.timestamp,
            "name": name,
            "hash": hash.to_string(),
            "stat": stat,
            "stat_string": stat_string,
            "torrent_size": size,
            "loaded_size": s.downloaded,
            "preloaded_bytes": s.preloaded_bytes,
            "preload_size": s.preload_size,
            "download_speed": s.download_speed,
            "upload_speed": s.upload_speed,
            "total_peers": s.peers_known,
            "pending_peers": s.peers_pending,
            "active_peers": s.peers_active,
            "half_open_peers": s.half_open,
            "connected_seeders": s.seeders,
            "bytes_read_data": s.downloaded,
            "bytes_read_useful_data": s.downloaded,
            "bytes_written_data": s.uploaded,
            "chunks_read": s.blocks_read,
            "pieces_dirtied_good": s.pieces_good,
            "pieces_dirtied_bad": s.pieces_bad,
        });
        if !files.is_empty() {
            out["file_stats"] = Value::Array(files);
        }
        Some(out)
    }

    /// Waits until a preload has finished, the torrent stops or `limit` passes.
    pub async fn wait_preload(&self, handle: &Handle, limit: Duration) {
        let deadline = tokio::time::Instant::now() + limit;
        // The command that starts the preload is processed before this first look at it.
        while tokio::time::Instant::now() < deadline {
            match handle.stats().await {
                Some(s) if s.preload_size > s.preloaded_bytes => {}
                Some(_) if handle.info().is_none() => {}
                _ => return,
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

pub fn from_torrent_file(data: Bytes) -> Result<Incoming, Failure> {
    let file = metainfo::parse_torrent(data).map_err(|e| Failure::bad(e.to_string()))?;
    Ok(Incoming {
        info_hash: file.info.info_hash,
        name: Some(file.info.name.clone()),
        info: Some(file.info),
        trackers: file.trackers,
        peers: Vec::new(),
    })
}
