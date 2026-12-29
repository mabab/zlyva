//! What survives a restart: saved torrents, watched marks and settings. Everything is written
//! whole and renamed into place, readable only by the server's user, because announce URLs
//! carry private-tracker passkeys.

use crate::settings::Settings;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Mutex};
use zlyva_engine::InfoHash;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Record {
    pub title: String,
    pub poster: String,
    pub category: String,
    pub data: String,
    /// Unix seconds when added.
    pub timestamp: i64,
    pub name: String,
    pub size: u64,
    pub trackers: Vec<String>,
}

/// Where a viewer stopped in one file.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct Position {
    pub seconds: f64,
    pub duration: f64,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct Contents {
    torrents: BTreeMap<String, Record>,
    viewed: BTreeMap<String, BTreeSet<usize>>,
    /// Keyed by `<hash>/<file id>`.
    positions: BTreeMap<String, Position>,
    dht_nodes: Vec<String>,
}

enum Change {
    File(PathBuf, Vec<u8>),
    Remove(PathBuf),
    /// Answered when everything asked before it is done.
    Flush(mpsc::Sender<()>),
}

pub struct Db {
    dir: PathBuf,
    contents: Mutex<Contents>,
    /// The thread doing the writes ends when this is dropped.
    writes: mpsc::Sender<Change>,
}

/// Does the writes in order; of several versions of one file waiting, only the last is written.
fn writer(queue: mpsc::Receiver<Change>) {
    while let Ok(first) = queue.recv() {
        let mut waiting = vec![first];
        waiting.extend(queue.try_iter());
        let mut later = std::collections::HashSet::new();
        let mut keep: Vec<Change> = waiting
            .into_iter()
            .rev()
            .filter(|w| match w {
                Change::File(path, _) | Change::Remove(path) => later.insert(path.clone()),
                Change::Flush(_) => true,
            })
            .collect();
        keep.reverse();
        for write in keep {
            match write {
                Change::File(path, data) => {
                    if let Err(e) = write_private(&path, &data) {
                        tracing::error!(file = %path.display(), error = %e, "cannot save");
                    }
                }
                Change::Remove(path) => {
                    let _ = std::fs::remove_file(path);
                }
                Change::Flush(done) => {
                    let _ = done.send(());
                }
            }
        }
    }
}

/// Everything asked for is on disk before the database is gone.
impl Drop for Db {
    fn drop(&mut self) {
        self.flush();
    }
}

fn write_private(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let temporary = path.with_extension("tmp");
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&temporary)?;
    file.write_all(data)?;
    file.sync_all()?;
    std::fs::rename(temporary, path)
}

/// Reads a JSON file; a damaged one is set aside rather than silently overwritten.
fn read_json<T: Default + serde::de::DeserializeOwned>(path: &Path) -> std::io::Result<T> {
    let data = match std::fs::read(path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(T::default()),
        Err(e) => return Err(e),
    };
    match serde_json::from_slice(&data) {
        Ok(v) => Ok(v),
        Err(e) => {
            tracing::error!(file = %path.display(), error = %e, "file is damaged; kept aside as .bad");
            std::fs::rename(path, path.with_extension("bad"))?;
            Ok(T::default())
        }
    }
}

impl Db {
    pub fn open(dir: &Path) -> std::io::Result<Db> {
        std::fs::create_dir_all(dir.join("torrents"))?;
        let contents = read_json(&dir.join("db.json"))?;
        let (writes, queue) = mpsc::channel();
        std::thread::Builder::new().name("db".into()).spawn(move || writer(queue))?;
        Ok(Db { dir: dir.to_path_buf(), contents: Mutex::new(contents), writes })
    }

    fn submit(&self, change: Change) {
        let _ = self.writes.send(change);
    }

    /// Waits for the writes asked so far, but not for ever: the disk may hang.
    pub fn flush(&self) {
        let (done, finished) = mpsc::channel();
        self.submit(Change::Flush(done));
        let _ = finished.recv_timeout(std::time::Duration::from_secs(5));
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn change<R>(&self, f: impl FnOnce(&mut Contents) -> R) -> R {
        let mut contents = self.contents.lock().unwrap();
        let out = f(&mut contents);
        let data = serde_json::to_vec_pretty(&*contents).expect("plain data");
        // Queued under the lock, so versions cannot overtake one another.
        self.submit(Change::File(self.dir.join("db.json"), data));
        out
    }

    pub fn get(&self, hash: InfoHash) -> Option<Record> {
        self.contents.lock().unwrap().torrents.get(&hash.to_string()).cloned()
    }

    pub fn all(&self) -> Vec<(InfoHash, Record)> {
        self.contents
            .lock()
            .unwrap()
            .torrents
            .iter()
            .filter_map(|(h, r)| Some((InfoHash::parse(h)?, r.clone())))
            .collect()
    }

    pub fn put(&self, hash: InfoHash, record: Record) {
        self.change(|c| c.torrents.insert(hash.to_string(), record));
    }

    pub fn update(&self, hash: InfoHash, f: impl FnOnce(&mut Record)) -> bool {
        if !self.contents.lock().unwrap().torrents.contains_key(&hash.to_string()) {
            return false;
        }
        self.change(|c| {
            if let Some(r) = c.torrents.get_mut(&hash.to_string()) {
                f(r);
            }
        });
        true
    }

    pub fn remove(&self, hash: InfoHash) {
        let key = hash.to_string();
        self.change(|c| {
            c.torrents.remove(&key);
            c.positions.retain(|k, _| !k.starts_with(&key));
        });
        self.submit(Change::Remove(self.info_path(hash)));
    }

    fn info_path(&self, hash: InfoHash) -> PathBuf {
        self.dir.join("torrents").join(format!("{hash}.info"))
    }

    /// The raw info dictionary, so a restart needs no metadata from peers.
    pub fn save_info(&self, hash: InfoHash, raw: &[u8]) {
        self.submit(Change::File(self.info_path(hash), raw.to_vec()));
    }

    pub fn load_info(&self, hash: InfoHash) -> Option<Vec<u8>> {
        std::fs::read(self.info_path(hash)).ok()
    }

    pub fn viewed(&self, hash: Option<InfoHash>) -> Vec<(String, usize)> {
        let wanted = hash.map(|h| h.to_string());
        self.contents
            .lock()
            .unwrap()
            .viewed
            .iter()
            .filter(|(h, _)| wanted.as_ref().is_none_or(|w| w == *h))
            .flat_map(|(h, files)| files.iter().map(move |&f| (h.clone(), f)))
            .collect()
    }

    pub fn set_viewed(&self, hash: InfoHash, file: usize) {
        let key = hash.to_string();
        if self.contents.lock().unwrap().viewed.get(&key).is_some_and(|s| s.contains(&file)) {
            return;
        }
        self.change(|c| c.viewed.entry(key).or_default().insert(file));
    }

    /// File 0 clears the whole torrent.
    pub fn clear_viewed(&self, hash: InfoHash, file: usize) {
        let key = hash.to_string();
        self.change(|c| {
            if file == 0 {
                c.viewed.remove(&key);
            } else if let Some(files) = c.viewed.get_mut(&key) {
                files.remove(&file);
            }
        });
    }

    pub fn position(&self, hash: InfoHash, file: usize) -> Option<Position> {
        self.contents.lock().unwrap().positions.get(&format!("{hash}/{file}")).copied()
    }

    pub fn set_position(&self, hash: InfoHash, file: usize, position: Position) {
        self.change(|c| {
            // Bounded: the web player is the only writer, but it must not grow for ever.
            if c.positions.len() >= 5000 {
                let first = c.positions.keys().next().cloned();
                if let Some(k) = first {
                    c.positions.remove(&k);
                }
            }
            c.positions.insert(format!("{hash}/{file}"), position);
        });
    }

    pub fn dht_nodes(&self) -> Vec<std::net::SocketAddrV4> {
        self.contents.lock().unwrap().dht_nodes.iter().filter_map(|s| s.parse().ok()).collect()
    }

    pub fn set_dht_nodes(&self, nodes: Vec<std::net::SocketAddrV4>) {
        if !nodes.is_empty() {
            self.change(|c| c.dht_nodes = nodes.iter().map(ToString::to_string).collect());
        }
    }

    pub fn load_settings(&self) -> std::io::Result<Option<Settings>> {
        let path = self.dir.join("settings.json");
        read_json::<Option<Settings>>(&path)
    }

    pub fn save_settings(&self, settings: &Settings) {
        let data = serde_json::to_vec_pretty(settings).expect("plain data");
        if let Err(e) = write_private(&self.dir.join("settings.json"), &data) {
            tracing::error!(error = %e, "cannot save settings");
        }
    }
}
