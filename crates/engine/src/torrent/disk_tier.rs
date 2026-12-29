//! A torrent's pieces on disk: the files, the reads and writes under way, and this torrent's
//! part of the room. Which piece is worth keeping is the torrent's decision.

use super::pieces::sha1_of;
use super::Internal;
use crate::metainfo::Info;
use crate::session::Shared;
use crate::store::{Disk, Store};
use crate::InfoHash;
use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;

/// A piece not read back from disk in this time is fetched from peers instead.
const PATIENCE: Duration = Duration::from_secs(5);

pub(super) struct DiskTier {
    hash: InfoHash,
    shared: Arc<Shared>,
    done: mpsc::UnboundedSender<Internal>,
    loading: HashMap<u32, Instant>,
    writing: HashSet<u32>,
    /// A write failed: nothing more is written, though what is there may still be read.
    broken: bool,
    was_off: bool,
    /// Bytes this torrent has added to the server-wide count.
    counted: u64,
}

impl DiskTier {
    pub fn new(hash: InfoHash, shared: Arc<Shared>, done: mpsc::UnboundedSender<Internal>) -> DiskTier {
        DiskTier {
            hash,
            shared,
            done,
            loading: HashMap::new(),
            writing: HashSet::new(),
            broken: false,
            was_off: false,
            counted: 0,
        }
    }

    fn folder(&self) -> Option<PathBuf> {
        let config = self.shared.config();
        config.cache_dir.as_ref().map(|d| d.join(self.hash.to_string()))
    }

    /// The folder to write to, if pieces are to be written at all.
    fn writable(&self) -> Option<PathBuf> {
        if self.shared.config().disk_cache_size == 0 || self.broken {
            return None;
        }
        self.folder()
    }

    pub fn on(&self) -> bool {
        self.writable().is_some()
    }

    /// This torrent's part of the allowance while it is one of those being watched.
    pub fn share(&self) -> u64 {
        self.shared.config().disk_cache_size / (self.shared.active.load(Ordering::Relaxed) as u64).max(1)
    }

    /// What this torrent may keep. One that nobody reads keeps only what the others leave.
    pub fn limit(&self, active: bool) -> u64 {
        if active {
            return self.share();
        }
        let others = self.shared.disk_used.load(Ordering::Relaxed).saturating_sub(self.counted);
        self.shared.config().disk_cache_size.saturating_sub(others)
    }

    /// Keeps the server-wide count in step: this torrent now holds `bytes`.
    pub fn account(&mut self, bytes: u64) {
        if bytes > self.counted {
            self.shared.disk_used.fetch_add(bytes - self.counted, Ordering::Relaxed);
        } else {
            self.shared.disk_used.fetch_sub(self.counted - bytes, Ordering::Relaxed);
        }
        self.counted = bytes;
    }

    /// Looks for pieces left by an earlier run; answers with `Internal::DiskScanned`. Names
    /// are piece numbers: nothing from the torrent ever becomes a path.
    pub fn scan(&self, info: Arc<Info>) {
        let Some(folder) = self.writable() else { return };
        let done = self.done.clone();
        self.shared.disk.submit(0, move || {
            let Ok(entries) = std::fs::read_dir(&folder) else { return };
            let mut found = Vec::new();
            for entry in entries.flatten() {
                let index = entry.file_name().to_str().and_then(|n| n.parse::<u32>().ok());
                match index {
                    Some(i)
                        if i < info.piece_count()
                            && entry.metadata().is_ok_and(|m| m.len() == info.piece_size(i) as u64) =>
                    {
                        found.push(i)
                    }
                    _ if crate::disk::piece_file(&entry) => {
                        let _ = std::fs::remove_file(entry.path());
                    }
                    _ => {}
                }
            }
            let _ = done.send(Internal::DiskScanned(found));
        });
    }

    /// Queues a write; answers with `Internal::DiskWritten`. A disk that is behind refuses,
    /// and then `writing` stays false.
    pub fn write(&mut self, piece: u32, data: Bytes) {
        let Some(folder) = self.writable() else { return };
        if !self.writing.insert(piece) {
            return;
        }
        let done = self.done.clone();
        let queued = self.shared.disk.submit(data.len(), move || {
            let write = || {
                std::fs::create_dir_all(&folder)?;
                let temporary = folder.join(format!("{piece}.part"));
                std::fs::write(&temporary, &data)?;
                std::fs::rename(&temporary, folder.join(piece.to_string()))
            };
            let result: std::io::Result<()> = write();
            if let Err(e) = &result {
                tracing::debug!(error = %e, "disk cache write failed");
            }
            let _ = done.send(Internal::DiskWritten { piece, ok: result.is_ok() });
        });
        if !queued {
            self.writing.remove(&piece);
        }
    }

    pub fn writing(&self, piece: u32) -> bool {
        self.writing.contains(&piece)
    }

    pub fn writes_under_way(&self) -> usize {
        self.writing.len()
    }

    /// A write is over. False if it failed.
    pub fn written(&mut self, piece: u32, ok: bool) -> bool {
        self.writing.remove(&piece);
        if !ok && !self.broken {
            self.broken = true;
            tracing::warn!(torrent = %self.hash, "disk cache is not writable, continuing in memory only");
        }
        ok
    }

    /// Queues reading a piece back; answers with `Internal::DiskLoaded`, without data if the
    /// file is not the piece. False if there is no disk to read from.
    pub fn read(&mut self, piece: u32, expected: [u8; 20]) -> bool {
        // A disk that could not be written to may still be readable.
        let Some(folder) = self.folder() else { return false };
        let done = self.done.clone();
        let queued = self.shared.disk.read(move || {
            let data = std::fs::read(folder.join(piece.to_string())).ok().filter(|d| sha1_of(d) == expected);
            let _ = done.send(Internal::DiskLoaded { piece, data });
        });
        if queued {
            self.loading.insert(piece, Instant::now());
        }
        queued
    }

    pub fn reading(&self, piece: u32) -> bool {
        self.loading.contains_key(&piece)
    }

    /// A read is over. False if it had been given up on.
    pub fn loaded(&mut self, piece: u32) -> bool {
        self.loading.remove(&piece).is_some()
    }

    /// Gives up on reads of a disk that hangs.
    pub fn overdue(&mut self, now: Instant) -> Vec<u32> {
        let late: Vec<u32> = self
            .loading
            .iter()
            .filter(|(_, &since)| now.duration_since(since) > PATIENCE)
            .map(|(&p, _)| p)
            .collect();
        for piece in &late {
            self.loading.remove(piece);
        }
        late
    }

    /// Whether the disk cache is switched off, and whether it was since the last call.
    pub fn switched(&mut self) -> (bool, bool) {
        let off = self.shared.config().cache_dir.is_none();
        (off, std::mem::replace(&mut self.was_off, off))
    }

    /// Deletes the pieces used longest ago so that `incoming` more bytes fit in `limit`.
    pub fn shrink(&self, store: &mut Store, incoming: u64, limit: u64, keep: impl Fn(u32) -> bool) {
        let Some(folder) = self.writable() else { return };
        if store.disk_bytes() + incoming <= limit {
            return;
        }
        let mut saved: Vec<(u64, u32)> = store.saved().filter(|&p| !keep(p)).map(|p| (store.used(p), p)).collect();
        saved.sort_unstable();
        let mut removed = Vec::new();
        for (_, piece) in saved {
            // Free a few extra so this scan is not repeated for every piece.
            if store.disk_bytes() + incoming <= limit - limit / 32 {
                break;
            }
            store.set_disk(piece, Disk::None);
            removed.push(folder.join(piece.to_string()));
        }
        self.shared.disk.queue(move || {
            for path in removed {
                let _ = std::fs::remove_file(path);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bencode::{self, Value};
    use crate::session::{Config, Session};

    const PIECE: usize = 32 * 1024;

    fn piece(i: u32) -> Vec<u8> {
        vec![i as u8 + 1; PIECE]
    }

    fn film(pieces: u32) -> Arc<Info> {
        let hashes: Vec<u8> = (0..pieces).flat_map(|i| sha1_of(&piece(i))).collect();
        let raw = bencode::dict([
            ("length", Value::Int(pieces as i64 * PIECE as i64)),
            ("name", bencode::bytes(b"film.mkv")),
            ("piece length", Value::Int(PIECE as i64)),
            ("pieces", bencode::bytes(&hashes)),
        ]);
        Info::parse(raw.encode().into(), None).unwrap()
    }

    struct Bench {
        tier: DiskTier,
        answers: mpsc::UnboundedReceiver<Internal>,
        session: Arc<Session>,
        root: PathBuf,
        info: Arc<Info>,
    }

    async fn bench(name: &str) -> Bench {
        let root = std::env::temp_dir().join(format!("zlyva-tier-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let session = Session::start(Config {
            disk_cache_size: 1 << 20,
            cache_dir: Some(root.clone()),
            dht: false,
            utp: false,
            default_trackers: Vec::new(),
            ..Config::default()
        })
        .await
        .unwrap();
        let info = film(8);
        let (done, answers) = mpsc::unbounded_channel();
        let tier = DiskTier::new(info.info_hash, session.shared.clone(), done);
        Bench { tier, answers, session, root, info }
    }

    impl Drop for Bench {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    impl Bench {
        async fn save(&mut self, i: u32) {
            self.tier.write(i, piece(i).into());
            assert!(self.tier.writing(i));
            let Some(Internal::DiskWritten { piece, ok }) = self.answers.recv().await else { panic!("no answer") };
            assert!(self.tier.written(piece, ok) && piece == i);
        }

        async fn back(&mut self, i: u32) -> Option<Vec<u8>> {
            assert!(self.tier.read(i, self.info.pieces[i as usize]));
            let Some(Internal::DiskLoaded { piece, data }) = self.answers.recv().await else { panic!("no answer") };
            assert!(self.tier.loaded(piece) && piece == i);
            data
        }

        fn file(&self, i: u32) -> PathBuf {
            self.root.join(self.info.info_hash.to_string()).join(i.to_string())
        }
    }

    #[tokio::test]
    async fn a_piece_comes_back_as_written_and_a_damaged_one_does_not() {
        let mut bench = bench("back").await;
        bench.save(2).await;
        assert_eq!(bench.back(2).await, Some(piece(2)));
        std::fs::write(bench.file(2), vec![0; PIECE]).unwrap();
        assert_eq!(bench.back(2).await, None);
    }

    #[tokio::test]
    async fn what_was_used_longest_ago_makes_room_and_what_is_wanted_stays() {
        let mut bench = bench("room").await;
        let mut store = Store::new(bench.info.clone());
        for i in 0..4 {
            bench.save(i).await;
            store.found_on_disk(i);
        }
        let limit = 4 * PIECE as u64;
        bench.tier.shrink(&mut store, PIECE as u64, limit, |p| p == 0);
        assert!(store.disk(0) != Disk::None && store.disk(1) == Disk::None);
        assert!(store.disk_bytes() + PIECE as u64 <= limit);
        // A read queued behind the deletion sees it done.
        bench.save(7).await;
        assert!(bench.file(0).exists() && !bench.file(1).exists());
    }

    #[tokio::test]
    async fn after_a_failed_write_nothing_more_is_written() {
        let mut bench = bench("broken").await;
        std::fs::create_dir_all(&bench.root).unwrap();
        // A file where the torrent's folder should be.
        std::fs::write(bench.root.join(bench.info.info_hash.to_string()), "").unwrap();
        bench.tier.write(0, piece(0).into());
        let Some(Internal::DiskWritten { piece: written, ok }) = bench.answers.recv().await else { panic!("no answer") };
        assert!(!bench.tier.written(written, ok));
        assert!(!bench.tier.on());
        bench.tier.write(1, piece(1).into());
        assert!(!bench.tier.writing(1));
    }

    #[tokio::test]
    async fn the_server_wide_count_follows_and_a_torrent_nobody_reads_gets_what_is_left() {
        let mut bench = bench("count").await;
        let shared = bench.session.shared.clone();
        let others = shared.disk_used.load(Ordering::Relaxed);
        bench.tier.account(300);
        bench.tier.account(100);
        assert_eq!(shared.disk_used.load(Ordering::Relaxed), others + 100);
        shared.disk_used.fetch_add(1000, Ordering::Relaxed);
        assert_eq!(bench.tier.limit(false), (1 << 20) - others - 1000);
        bench.tier.account(0);
        shared.disk_used.fetch_sub(1000, Ordering::Relaxed);
    }
}
