//! The engine as its users see it: a set of running torrents sharing one configuration, one
//! memory budget, one listening port and one DHT node.

use crate::dht::{self, Dht};
use crate::disk;
use crate::metainfo::Info;
use crate::net::{Acceptor, Net, Opened, Stream};
use crate::peer;
use crate::torrent::{CacheMap, Command, ReadError, Source, Stats, Torrent};
use crate::InfoHash;
use bytes::Bytes;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use std::collections::HashMap;
use std::net::{SocketAddr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch, Semaphore};
use tokio::time::{timeout, Instant};

/// Open trackers added to public torrents. None of them is used for private ones.
pub const DEFAULT_TRACKERS: &[&str] = &[
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.tracker.cl:1337/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://open.demonii.com:1337/announce",
    "udp://exodus.desync.com:6969/announce",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Encryption {
    /// Offer encryption, fall back to plaintext.
    #[default]
    Prefer,
    Require,
}

#[derive(Debug, Clone)]
pub struct Config {
    /// Torrent data held in memory, for the whole engine.
    pub cache_size: u64,
    /// Torrent data kept on disk; 0 turns the disk tier off.
    pub disk_cache_size: u64,
    pub cache_dir: Option<PathBuf>,
    /// Connections per torrent.
    pub max_connections: usize,
    pub upload: bool,
    /// Bytes per second; 0 = unlimited.
    pub upload_limit: u64,
    pub download_limit: u64,
    pub idle_timeout: Duration,
    pub encryption: Encryption,
    /// Reach peers over TCP, over uTP, or both.
    pub tcp: bool,
    pub utp: bool,
    pub pex: bool,
    /// Serve a waiting reader each block as it arrives, before the piece can be verified. A
    /// piece that then fails its hash cuts the reader off.
    pub responsive: bool,
    pub default_trackers: Vec<String>,
    /// Read at start only.
    pub listen_port: u16,
    /// Read at start only.
    pub dht: bool,
    pub dht_nodes: Vec<SocketAddrV4>,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            cache_size: 256 << 20,
            disk_cache_size: 0,
            cache_dir: None,
            max_connections: 80,
            upload: true,
            upload_limit: 0,
            download_limit: 0,
            idle_timeout: Duration::from_secs(300),
            encryption: Encryption::Prefer,
            tcp: true,
            utp: true,
            pex: true,
            responsive: true,
            default_trackers: DEFAULT_TRACKERS.iter().map(|s| s.to_string()).collect(),
            listen_port: 0,
            dht: true,
            dht_nodes: Vec::new(),
        }
    }
}

/// A token bucket in bytes per second.
pub struct Limiter {
    rate: AtomicU64,
    bucket: Mutex<(f64, Instant)>,
}

impl Limiter {
    pub fn new(rate: u64) -> Limiter {
        Limiter { rate: AtomicU64::new(rate), bucket: Mutex::new((0.0, Instant::now())) }
    }

    pub fn set_rate(&self, rate: u64) {
        self.rate.store(rate, Ordering::Relaxed);
    }

    fn refill(&self, rate: u64, bucket: &mut (f64, Instant)) {
        let now = Instant::now();
        let burst = (rate as f64 / 2.0).max(64.0 * 1024.0);
        bucket.0 = (bucket.0 + now.duration_since(bucket.1).as_secs_f64() * rate as f64).min(burst);
        bucket.1 = now;
    }

    /// Pays for `bytes`, or says how long to wait before asking again.
    pub fn try_acquire(&self, bytes: u64) -> Result<(), Duration> {
        let rate = self.rate.load(Ordering::Relaxed);
        if rate == 0 {
            return Ok(());
        }
        let mut bucket = self.bucket.lock().unwrap();
        self.refill(rate, &mut bucket);
        if bucket.0 > 0.0 {
            bucket.0 -= bytes as f64;
            return Ok(());
        }
        Err(Duration::from_secs_f64((-bucket.0 / rate as f64).clamp(0.001, 1.0)))
    }

    pub fn limited(&self) -> bool {
        self.rate.load(Ordering::Relaxed) != 0
    }

    /// Takes bytes without waiting, possibly going into debt.
    pub fn spend(&self, bytes: u64) {
        self.bucket.lock().unwrap().0 -= bytes as f64;
    }

    /// How many of `count` units of `unit` bytes fit now.
    pub fn take_up_to(&self, count: u64, unit: u64) -> u64 {
        let rate = self.rate.load(Ordering::Relaxed);
        if rate == 0 {
            return count;
        }
        let mut bucket = self.bucket.lock().unwrap();
        self.refill(rate, &mut bucket);
        let allowed = ((bucket.0 / unit as f64).floor().max(0.0) as u64).min(count);
        bucket.0 -= (allowed * unit) as f64;
        allowed
    }
}

/// What every torrent task can see.
pub(crate) struct Shared {
    config: watch::Receiver<Arc<Config>>,
    pub peer_id: [u8; 20],
    /// Tracker `key`: identifies us across address changes.
    pub key: u32,
    pub listen_port: u16,
    pub net: Arc<Net>,
    pub client: reqwest::Client,
    pub dht: Option<Arc<Dht>>,
    pub cache_used: AtomicU64,
    /// Bytes the running torrents hold on disk.
    pub disk_used: AtomicU64,
    /// Torrents being played or preloaded; they share the cache.
    pub active: AtomicU32,
    pub upload_limiter: Arc<Limiter>,
    pub download_limiter: Limiter,
    pub disk: crate::disk::DiskThread,
}

impl Shared {
    pub fn config(&self) -> Arc<Config> {
        self.config.borrow().clone()
    }
}

/// A running torrent.
#[derive(Clone)]
pub struct Handle {
    info_hash: InfoHash,
    commands: mpsc::UnboundedSender<Command>,
    info: watch::Receiver<Option<Arc<Info>>>,
    reader_ids: Arc<AtomicU64>,
}

impl Handle {
    pub fn info_hash(&self) -> InfoHash {
        self.info_hash
    }

    pub fn info(&self) -> Option<Arc<Info>> {
        self.info.borrow().clone()
    }

    /// Waits for the metadata; `None` if the torrent stops first.
    pub async fn wait_info(&self) -> Option<Arc<Info>> {
        let mut info = self.info.clone();
        let value = info.wait_for(Option::is_some).await.ok()?;
        value.clone()
    }

    pub fn is_running(&self) -> bool {
        !self.commands.is_closed()
    }

    /// Opens file `file` (index into [`Info::files`]) for reading, waiting for metadata.
    pub async fn open(&self, file: usize) -> Result<FileReader, ReadError> {
        self.wait_info().await.ok_or(ReadError::Stopped)?;
        let id = self.reader_ids.fetch_add(1, Ordering::Relaxed);
        let (reply, answer) = oneshot::channel();
        let _ = self.commands.send(Command::Open { file, id, reply });
        let length = answer.await.map_err(|_| ReadError::Stopped)??;
        Ok(FileReader { commands: self.commands.clone(), id, length })
    }

    /// Fetches the start (and index) of a file before anybody asks for it.
    pub fn preload(&self, file: usize, bytes: u64) {
        let _ = self.commands.send(Command::Preload { file, bytes });
    }

    pub fn add_peers(&self, peers: Vec<SocketAddr>) {
        if !peers.is_empty() {
            let _ = self.commands.send(Command::AddPeers(peers));
        }
    }

    pub fn add_trackers(&self, trackers: Vec<String>) {
        if !trackers.is_empty() {
            let _ = self.commands.send(Command::AddTrackers(trackers));
        }
    }

    pub async fn stats(&self) -> Option<Stats> {
        let (reply, answer) = oneshot::channel();
        self.commands.send(Command::Stats(reply)).ok()?;
        answer.await.ok()
    }

    pub async fn cache_map(&self) -> Option<CacheMap> {
        let (reply, answer) = oneshot::channel();
        self.commands.send(Command::Cache(reply)).ok()?;
        answer.await.ok()
    }

    /// Stops the torrent and waits until it has let go of everything.
    pub async fn stop(&self) {
        let _ = self.commands.send(Command::Stop);
        self.commands.closed().await;
    }
}

/// One open stream of a file. Its read position is what the engine downloads around.
pub struct FileReader {
    commands: mpsc::UnboundedSender<Command>,
    id: u64,
    length: u64,
}

impl FileReader {
    pub fn length(&self) -> u64 {
        self.length
    }

    /// Returns at most `max` bytes starting at `position`, waiting for them if needed. Empty
    /// means end of file.
    pub async fn read(&self, position: u64, max: usize) -> Result<Bytes, ReadError> {
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(Command::Read { id: self.id, position, max, reply })
            .map_err(|_| ReadError::Stopped)?;
        answer.await.map_err(|_| ReadError::Stopped)?
    }

    /// Returns once everything this reader was given has passed its hash, or fails if some of it
    /// did not. A response calls this before it sends its last bytes.
    pub async fn confirm(&self) -> Result<(), ReadError> {
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(Command::Confirm { id: self.id, reply })
            .map_err(|_| ReadError::Stopped)?;
        answer.await.map_err(|_| ReadError::Stopped)?
    }
}

impl Drop for FileReader {
    fn drop(&mut self) {
        let _ = self.commands.send(Command::Close { id: self.id });
    }
}

pub struct Session {
    config: watch::Sender<Arc<Config>>,
    pub(crate) shared: Arc<Shared>,
    torrents: Mutex<HashMap<InfoHash, Handle>>,
    reader_ids: Arc<AtomicU64>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl Drop for Session {
    fn drop(&mut self) {
        for task in self.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
    }
}

/// TLS with bundled root certificates: works in an empty container and on Android without
/// platform glue.
pub fn tls_config() -> std::io::Result<rustls::ClientConfig> {
    // ring rather than aws-lc: it cross-compiles to every target we ship without a C toolchain
    // of its own, and trackers do not need post-quantum key exchange.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let roots = rustls::RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() };
    Ok(rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(std::io::Error::other)?
        .with_root_certificates(roots)
        .with_no_client_auth())
}

pub(crate) fn http_client() -> std::io::Result<reqwest::Client> {
    reqwest::Client::builder()
        .tls_backend_preconfigured(tls_config()?)
        .user_agent(concat!("zlyva/", env!("CARGO_PKG_VERSION")))
        .timeout(Duration::from_secs(20))
        .dns_resolver(crate::guard::OutsideResolver)
        .default_headers(HeaderMap::from_iter([(
            HeaderName::from_static(crate::guard::ANNOUNCE_HEADER),
            HeaderValue::from_static("1"),
        )]))
        .redirect(reqwest::redirect::Policy::custom(|attempt| {
            let to = attempt.url();
            // A tracker that moved keeps the question in the address. Anything else is not an
            // announce, and could be aimed at whatever answers there.
            let announce = to.query().is_some_and(crate::guard::announce_shaped);
            if attempt.previous().len() < 5 && announce && crate::guard::tracker_allowed(to) {
                attempt.follow()
            } else {
                attempt.error("refused redirect")
            }
        }))
        .build()
        .map_err(std::io::Error::other)
}

impl Session {
    pub async fn start(config: Config) -> std::io::Result<Arc<Session>> {
        let Opened { net, listener, port, dht } = Net::open(config.listen_port, config.utp).await?;
        let dht = dht.filter(|_| config.dht).map(|(socket, datagrams)| {
            Dht::start(socket, datagrams, dht::BOOTSTRAP.iter().map(|s| s.to_string()).collect(), &config.dht_nodes)
        });
        let net = Arc::new(net);
        let upload_limiter = Arc::new(Limiter::new(config.upload_limit));
        let download_limiter = Limiter::new(config.download_limit);
        let (config_tx, config_rx) = watch::channel(Arc::new(config));
        let shared = Arc::new(Shared {
            config: config_rx,
            peer_id: crate::new_peer_id(),
            key: rand::random(),
            listen_port: port,
            net: net.clone(),
            client: http_client()?,
            dht,
            cache_used: AtomicU64::new(0),
            disk_used: AtomicU64::new(0),
            active: AtomicU32::new(0),
            upload_limiter,
            download_limiter,
            disk: crate::disk::DiskThread::start()?,
        });
        let session = Arc::new(Session {
            config: config_tx,
            shared,
            torrents: Mutex::new(HashMap::new()),
            reader_ids: Arc::new(AtomicU64::new(1)),
            tasks: Mutex::new(Vec::new()),
        });
        // Bounds the handshakes in progress, so a flood of connections cannot pile up. Each way
        // in has its own places: a UDP source is easily forged, and must not crowd out TCP.
        let places = || Arc::new(Semaphore::new(64));
        let mut tasks = vec![
            tokio::spawn(accept_tcp(listener, places(), Arc::downgrade(&session))),
            tokio::spawn(janitor(Arc::downgrade(&session))),
        ];
        let slots = places();
        for acceptor in net.acceptors() {
            tasks.push(tokio::spawn(accept_utp(acceptor, slots.clone(), Arc::downgrade(&session))));
        }
        session.tasks.lock().unwrap().extend(tasks);
        Ok(session)
    }

    pub fn listen_port(&self) -> u16 {
        self.shared.listen_port
    }

    /// DHT contacts worth keeping for the next start.
    pub fn dht_nodes(&self) -> Vec<SocketAddrV4> {
        self.shared.dht.as_ref().map(|d| d.nodes()).unwrap_or_default()
    }

    pub fn config(&self) -> Arc<Config> {
        self.shared.config()
    }

    /// Applies new settings to everything that is running, without stopping any of it.
    pub fn set_config(&self, config: Config) {
        self.shared.upload_limiter.set_rate(config.upload_limit);
        self.shared.download_limiter.set_rate(config.download_limit);
        self.shared.net.set_utp(config.utp);
        self.config.send_replace(Arc::new(config));
    }

    /// Starts a torrent, or gives the running one the new trackers and peers.
    pub fn add(&self, source: Source) -> Handle {
        let mut torrents = self.torrents.lock().unwrap();
        torrents.retain(|_, h| h.is_running());
        if let Some(existing) = torrents.get(&source.info_hash) {
            if let Some(info) = source.info {
                let _ = existing.commands.send(Command::SetInfo(info));
            }
            existing.add_trackers(source.trackers);
            existing.add_peers(source.peers);
            return existing.clone();
        }
        let (commands, receiver) = mpsc::unbounded_channel();
        let (info_tx, info) = watch::channel(None);
        let handle = Handle {
            info_hash: source.info_hash,
            commands,
            info,
            reader_ids: self.reader_ids.clone(),
        };
        torrents.insert(source.info_hash, handle.clone());
        let torrent = Torrent::new(source, self.shared.clone(), receiver, info_tx);
        tokio::spawn(torrent.run());
        handle
    }

    pub fn get(&self, info_hash: InfoHash) -> Option<Handle> {
        self.torrents
            .lock()
            .unwrap()
            .get(&info_hash)
            .filter(|h| h.is_running())
            .cloned()
    }

    pub fn list(&self) -> Vec<Handle> {
        self.torrents
            .lock()
            .unwrap()
            .values()
            .filter(|h| h.is_running())
            .cloned()
            .collect()
    }

    /// Stops a torrent and, with `delete_data`, removes what it cached on disk.
    pub async fn remove(&self, info_hash: InfoHash, delete_data: bool) {
        let handle = self.torrents.lock().unwrap().remove(&info_hash);
        if let Some(handle) = handle {
            handle.stop().await;
        }
        if delete_data {
            if let Some(dir) = &self.config().cache_dir {
                let dir = dir.join(info_hash.to_string());
                // After the writes already queued, which would bring the directory back.
                let (done, removed) = oneshot::channel();
                self.shared.disk.queue(move || {
                    disk::remove_pieces(&dir);
                    let _ = done.send(());
                });
                let _ = timeout(Duration::from_secs(10), removed).await;
            }
        }
    }

    pub async fn shutdown(&self) {
        let all: Vec<Handle> = self.torrents.lock().unwrap().drain().map(|(_, h)| h).collect();
        for handle in all {
            handle.stop().await;
        }
    }
}

async fn accept_tcp(listener: TcpListener, slots: Arc<Semaphore>, session: Weak<Session>) {
    loop {
        let (stream, addr) = match listener.accept().await {
            Ok(x) => x,
            Err(e) => {
                tracing::debug!(error = %e, "accept failed");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let Some(session) = session.upgrade() else { return };
        if !session.config().tcp {
            continue;
        }
        if let Ok(stream) = Stream::tcp(stream) {
            admit(&session, &slots, stream, addr);
        }
    }
}

/// How long an incoming uTP connection has to say something.
const FIRST_WORDS: Duration = Duration::from_secs(5);

async fn accept_utp(acceptor: Acceptor, slots: Arc<Semaphore>, session: Weak<Session>) {
    // It fails only when the socket is gone.
    while let Ok((stream, addr)) = acceptor.accept().await {
        let slots = slots.clone();
        let session = session.clone();
        // How many of these wait at once is bounded by the connections the socket keeps.
        tokio::spawn(async move {
            // Anyone can send a SYN in another's name; only a peer that got our answer can
            // send data, and until then it takes no place.
            let Some(stream) = stream.spoken(FIRST_WORDS).await else { return };
            let Some(session) = session.upgrade() else { return };
            admit(&session, &slots, stream, addr);
        });
    }
}

/// Hands an incoming connection to the torrent it asks for.
fn admit(session: &Arc<Session>, slots: &Arc<Semaphore>, stream: Stream, addr: SocketAddr) {
    let Ok(slot) = slots.clone().try_acquire_owned() else { return };
    let known: Vec<InfoHash> = session.list().iter().map(Handle::info_hash).collect();
    let encryption = session.config().encryption;
    let session = Arc::downgrade(session);
    tokio::spawn(async move {
        let _slot = slot;
        let Ok(link) = peer::accept(stream, known, encryption).await else { return };
        let Some(handle) = session.upgrade().and_then(|s| s.get(link.handshake.info_hash)) else {
            return;
        };
        let _ = handle.commands.send(Command::Incoming { addr, link: Box::new(link) });
    });
}

/// Keeps the disk tier within its limit across torrents that are not running: the ones
/// written to longest ago go first.
fn sweep_disk(root: &Path, limit: u64, running: &[InfoHash]) {
    let Ok(entries) = std::fs::read_dir(root) else { return };
    let mut total = 0;
    let mut idle = Vec::new();
    for entry in entries.flatten() {
        // Only directories we made ourselves (named by info hash) are ever touched.
        let Some(hash) = entry.file_name().to_str().and_then(InfoHash::parse) else {
            continue;
        };
        if !entry.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        let size = disk::pieces_size(&entry.path());
        total += size;
        if size > 0 && !running.contains(&hash) {
            let modified = entry.metadata().and_then(|m| m.modified()).ok();
            idle.push((modified, size, entry.path()));
        }
    }
    idle.sort_by_key(|x| x.0);
    for (_, size, path) in idle {
        if total <= limit {
            break;
        }
        disk::remove_pieces(&path);
        total -= size - disk::pieces_size(&path);
    }
}

async fn janitor(session: Weak<Session>) {
    loop {
        let Some(s) = session.upgrade() else { return };
        let config = s.config();
        let running: Vec<InfoHash> = s.list().iter().map(Handle::info_hash).collect();
        if let (Some(dir), true) = (config.cache_dir.clone(), config.disk_cache_size > 0) {
            let limit = config.disk_cache_size;
            s.shared.disk.queue(move || sweep_disk(&dir, limit, &running));
        }
        drop(s);
        // Torrents that have stopped leave files that only this removes.
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sweeping_removes_only_what_the_disk_tier_wrote() {
        let root = std::env::temp_dir().join(format!("zlyva-sweep-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        // A write cut short by a power cut leaves `.part` behind.
        let cache = root.join("a".repeat(40));
        let someone = root.join("b".repeat(40));
        for dir in [&cache, &someone] {
            std::fs::create_dir_all(dir).unwrap();
            std::fs::write(dir.join("0"), vec![0; 1000]).unwrap();
            std::fs::write(dir.join("1.part"), vec![0; 1000]).unwrap();
        }
        std::fs::write(someone.join("notes.txt"), "mine").unwrap();
        sweep_disk(&root, 0, &[]);
        assert!(!cache.exists());
        assert!(someone.join("notes.txt").exists());
        assert!(!someone.join("0").exists() && !someone.join("1.part").exists());
        let _ = std::fs::remove_dir_all(&root);
    }
}
