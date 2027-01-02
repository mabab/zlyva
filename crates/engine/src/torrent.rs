//! One running torrent. A single task owns its peers, pieces and open streams; everything
//! else talks to it through messages, so there is no shared state to lock or to race on.

mod addresses;
mod choke;
mod discovery;
mod disk_tier;
mod metadata;
mod pieces;
mod senders;
mod swarm;

use crate::metainfo::Info;
use crate::peer::{self, Link};
use crate::picker::{Cursor, PeerKey, Requests, Want};
use crate::session::Shared;
use crate::store::Store;
use crate::InfoHash;
use bytes::Bytes;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

const TICK: Duration = Duration::from_millis(250);
/// A stream that has not read for this long, and is not waiting, is considered idle.
const STREAM_IDLE: Duration = Duration::from_secs(3);
/// Fetched ahead of a position nothing is known about yet, and of one nobody watches any more.
const FRESH_AHEAD: u64 = 16 << 20;
/// A player that has stayed this long without a jump is fetched ahead as far as the cache goes.
/// Until then the next jump would most likely throw it away.
const SETTLED_AFTER: Duration = Duration::from_secs(10);
/// How long after the last reader left its memory is kept whole.
const GONE_AFTER: Duration = Duration::from_secs(15);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ReadError {
    #[error("the torrent was stopped")]
    Stopped,
    #[error("no such file")]
    NoSuchFile,
    #[error("a piece already sent turned out to be damaged")]
    Corrupt,
}

/// What a torrent is started with.
#[derive(Default)]
pub struct Source {
    pub info_hash: InfoHash,
    /// Present when we have the `.torrent`; otherwise it is fetched from peers.
    pub info: Option<Arc<Info>>,
    pub name: Option<String>,
    pub trackers: Vec<String>,
    pub peers: Vec<SocketAddr>,
}

#[derive(Debug, Clone, Default)]
pub struct Stats {
    pub downloaded: u64,
    pub uploaded: u64,
    pub download_speed: f64,
    pub upload_speed: f64,
    pub peers_known: usize,
    pub peers_pending: usize,
    pub peers_active: usize,
    pub half_open: usize,
    pub seeders: usize,
    pub blocks_read: u64,
    pub pieces_good: u64,
    pub pieces_bad: u64,
    pub preload_size: u64,
    pub preloaded_bytes: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct PieceState {
    pub index: u32,
    pub length: u32,
    pub downloaded: u64,
    pub completed: bool,
    /// 0 = not wanted, higher = sooner.
    pub priority: u8,
}

#[derive(Debug, Clone, Copy)]
pub struct StreamState {
    pub start_piece: u32,
    pub end_piece: u32,
    pub piece: u32,
}

#[derive(Debug, Clone, Default)]
pub struct CacheMap {
    pub capacity: u64,
    pub filled: u64,
    pub piece_length: u32,
    pub piece_count: u32,
    pub pieces: Vec<PieceState>,
    pub streams: Vec<StreamState>,
}

pub(crate) enum Command {
    Open { file: usize, id: u64, reply: oneshot::Sender<Result<u64, ReadError>> },
    Read { id: u64, position: u64, max: usize, reply: oneshot::Sender<Result<Bytes, ReadError>> },
    Close { id: u64 },
    Confirm { id: u64, reply: oneshot::Sender<Result<(), ReadError>> },
    Preload { file: usize, bytes: u64 },
    AddPeers(Vec<SocketAddr>),
    AddTrackers(Vec<String>),
    SetInfo(Arc<Info>),
    Incoming { addr: SocketAddr, link: Box<Link> },
    Stats(oneshot::Sender<Stats>),
    Cache(oneshot::Sender<CacheMap>),
    Stop,
}

/// Results of work done off the torrent's task.
pub(crate) enum Internal {
    Verified { piece: u32, data: Vec<u8>, ok: bool },
    DiskWritten { piece: u32, ok: bool },
    DiskLoaded { piece: u32, data: Option<Vec<u8>> },
    DiskScanned(Vec<u32>),
    Peers { peers: Vec<SocketAddr>, open: bool },
}

/// Bytes per second, smoothed over one-second windows.
#[derive(Default, Clone, Copy)]
struct Rate {
    window: u64,
    value: f64,
    /// The last second alone.
    last: f64,
}

impl Rate {
    fn add(&mut self, n: u64) {
        self.window += n;
    }

    fn roll(&mut self, seconds: f64) {
        let now = self.window as f64 / seconds;
        self.last = now;
        self.value = if now > self.value { (self.value + now) / 2.0 } else { self.value * 0.7 + now * 0.3 };
        if self.value < 1.0 {
            self.value = 0.0;
        }
        self.window = 0;
    }
}

struct Stream {
    file: usize,
    /// Absolute offset in the torrent of the next byte to serve.
    position: u64,
    /// When the reading without a jump began.
    run_began: Instant,
    end: u64,
    last_read: Instant,
    waiting: Option<(u64, usize, oneshot::Sender<Result<Bytes, ReadError>>)>,
    /// Pieces this reader got data from before they were verified.
    unverified: Vec<u32>,
    /// A response waiting to send its last bytes until those pieces have passed.
    confirm: Option<oneshot::Sender<Result<(), ReadError>>>,
    damaged: bool,
}

/// A part of the torrent fetched ahead of need: file edges and preloads.
struct Edge {
    from: u64,
    to: u64,
    preload: bool,
}

pub(crate) struct Torrent {
    hash: InfoHash,
    name: String,
    shared: Arc<Shared>,
    commands: mpsc::UnboundedReceiver<Command>,
    internal_tx: mpsc::UnboundedSender<Internal>,
    internal: mpsc::UnboundedReceiver<Internal>,
    peer_events_tx: mpsc::Sender<(PeerKey, peer::Event)>,
    peer_events: mpsc::Receiver<(PeerKey, peer::Event)>,
    info_tx: watch::Sender<Option<Arc<Info>>>,

    store: Option<Store>,
    metadata: metadata::Exchange,

    peers: HashMap<PeerKey, swarm::Peer>,
    next_peer: PeerKey,
    addresses: addresses::Addresses,
    senders: senders::Senders,
    discovery: discovery::Discovery,
    /// The tasks of the connections.
    background: tokio::task::JoinSet<()>,

    requests: Requests,
    streams: BTreeMap<u64, Stream>,
    /// Where reading stopped when the last stream closed: keeps read-ahead going.
    ghost: Option<(u64, u64)>,
    /// When the last reader closed; `None` while somebody reads and before anybody did.
    left: Option<Instant>,
    /// Where the reader closed last stopped, and when its run began: the next request of the
    /// same player takes it from there.
    stopped: Option<(u64, Instant)>,
    edges: Vec<Edge>,
    edge_files: HashSet<usize>,
    preload_waiting: Vec<(usize, u64)>,
    /// Bytes the preload had when it last moved, and when that was.
    preload_moved: (u64, Instant),
    wanted: Vec<Want>,
    urgent: HashSet<u32>,
    wanted_stale: bool,
    needs_schedule: bool,
    /// When fast peers were last turned to what a player is stopped on.
    rescued: Option<Instant>,

    disk: disk_tier::DiskTier,

    counted_ram: u64,
    counted_active: bool,
    last_active: Instant,
    last_second: Instant,
    ticks: u64,
    down: Rate,
    up: Rate,
    downloaded: u64,
    uploaded: u64,
    blocks_read: u64,
    pieces_good: u64,
    pieces_bad: u64,
    stopping: bool,
}

impl Torrent {
    pub(crate) fn new(
        source: Source,
        shared: Arc<Shared>,
        commands: mpsc::UnboundedReceiver<Command>,
        info_tx: watch::Sender<Option<Arc<Info>>>,
    ) -> Torrent {
        let (internal_tx, internal) = mpsc::unbounded_channel();
        let (peer_events_tx, peer_events) = mpsc::channel(256);
        let now = Instant::now();
        let disk = disk_tier::DiskTier::new(source.info_hash, shared.clone(), internal_tx.clone());
        let discovery =
            discovery::Discovery::new(source.info_hash, shared.clone(), internal_tx.clone(), source.trackers);
        let mut torrent = Torrent {
            hash: source.info_hash,
            name: source.name.unwrap_or_else(|| source.info_hash.to_string()),
            shared,
            commands,
            internal_tx,
            internal,
            peer_events_tx,
            peer_events,
            info_tx,
            store: None,
            metadata: metadata::Exchange::default(),
            peers: HashMap::new(),
            next_peer: 1,
            addresses: addresses::Addresses::default(),
            senders: senders::Senders::default(),
            discovery,
            background: tokio::task::JoinSet::new(),
            requests: Requests::default(),
            streams: BTreeMap::new(),
            ghost: None,
            left: None,
            stopped: None,
            edges: Vec::new(),
            edge_files: HashSet::new(),
            preload_waiting: Vec::new(),
            preload_moved: (0, Instant::now()),
            wanted: Vec::new(),
            urgent: HashSet::new(),
            wanted_stale: true,
            needs_schedule: false,
            rescued: None,
            disk,
            counted_ram: 0,
            counted_active: false,
            last_active: now,
            last_second: now,
            ticks: 0,
            down: Rate::default(),
            up: Rate::default(),
            downloaded: 0,
            uploaded: 0,
            blocks_read: 0,
            pieces_good: 0,
            pieces_bad: 0,
            stopping: false,
        };
        torrent.add_addresses(source.peers, false);
        if let Some(info) = source.info {
            torrent.set_info(info);
        }
        torrent
    }

    pub(crate) async fn run(mut self) {
        self.start_discovery();
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        while !self.stopping {
            tokio::select! {
                command = self.commands.recv() => match command {
                    Some(command) => self.on_command(command),
                    None => break,
                },
                Some((key, event)) = self.peer_events.recv() => {
                    self.on_peer_event(key, event);
                    // Drain a batch before scheduling once.
                    for _ in 0..128 {
                        let Ok((key, event)) = self.peer_events.try_recv() else { break };
                        self.on_peer_event(key, event);
                    }
                }
                Some(result) = self.internal.recv() => self.on_internal(result),
                _ = tick.tick() => self.on_tick(),
            }
            if std::mem::take(&mut self.needs_schedule) {
                self.schedule();
            }
            self.account();
        }
        self.shut_down();
    }

    fn shut_down(&mut self) {
        for (_, stream) in std::mem::take(&mut self.streams) {
            if let Some((_, _, reply)) = stream.waiting {
                let _ = reply.send(Err(ReadError::Stopped));
            }
        }
        let downloaded = self.downloaded;
        let left = self.length().map_or(1 << 30, |length| length.saturating_sub(downloaded));
        self.discovery.stop(discovery::Progress { uploaded: self.uploaded, downloaded, left });
        self.background.abort_all();
        self.peers.clear();
        self.shared.cache_used.fetch_sub(self.counted_ram, Ordering::Relaxed);
        self.counted_ram = 0;
        self.disk.account(0);
        if std::mem::take(&mut self.counted_active) {
            self.shared.active.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Keeps the server-wide counters in step with this torrent.
    fn account(&mut self) {
        let now = self.store.as_ref().map_or(0, Store::ram_bytes);
        if now > self.counted_ram {
            self.shared.cache_used.fetch_add(now - self.counted_ram, Ordering::Relaxed);
        } else {
            self.shared.cache_used.fetch_sub(self.counted_ram - now, Ordering::Relaxed);
        }
        self.counted_ram = now;
        self.disk.account(self.store.as_ref().map_or(0, Store::disk_bytes));
        let active = !self.streams.is_empty() || self.edges.iter().any(|e| e.preload);
        if active != self.counted_active {
            self.counted_active = active;
            if active {
                self.shared.active.fetch_add(1, Ordering::Relaxed);
            } else {
                self.shared.active.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    fn on_command(&mut self, command: Command) {
        match command {
            Command::Open { file, id, reply } => {
                let _ = reply.send(self.open_stream(file, id));
            }
            Command::Read { id, position, max, reply } => self.read(id, position, max, reply),
            Command::Close { id } => self.close_stream(id),
            Command::Confirm { id, reply } => self.confirm(id, reply),
            Command::Preload { file, bytes } => {
                if self.store.is_some() {
                    self.preload(file, bytes);
                } else {
                    self.preload_waiting.push((file, bytes));
                }
                self.last_active = Instant::now();
            }
            Command::SetInfo(info) => {
                if self.store.is_none() && info.info_hash == self.hash {
                    if info.private {
                        self.go_private();
                    }
                    self.metadata.reset();
                    self.set_info(info);
                }
            }
            Command::AddPeers(peers) => {
                self.add_addresses(peers, false);
                self.connect_more();
            }
            Command::AddTrackers(trackers) => {
                let length = self.length();
                self.discovery.add(trackers, length);
            }
            Command::Incoming { addr, link } => self.on_incoming(addr, *link),
            Command::Stats(reply) => {
                let _ = reply.send(self.stats());
            }
            Command::Cache(reply) => {
                let _ = reply.send(self.cache_map());
            }
            Command::Stop => self.stopping = true,
        }
    }

    fn on_internal(&mut self, result: Internal) {
        match result {
            Internal::Verified { piece, data, ok } => self.on_verified(piece, data, ok),
            Internal::DiskWritten { piece, ok } => self.on_disk_written(piece, ok),
            Internal::DiskLoaded { piece, data } => self.on_disk_loaded(piece, data),
            Internal::DiskScanned(pieces) => self.on_disk_scanned(pieces),
            Internal::Peers { peers, open } => {
                self.add_addresses(peers, open);
                self.connect_more();
            }
        }
    }

    fn on_tick(&mut self) {
        self.ticks += 1;
        let now = Instant::now();
        let seconds = now.duration_since(self.last_second).as_secs_f64();
        if seconds >= 1.0 {
            self.last_second = now;
            self.down.roll(seconds);
            self.up.roll(seconds);
            for p in self.peers.values_mut() {
                p.roll(seconds);
            }
        }
        if self.ticks % 4 == 0 {
            self.expire_preload(now);
            self.check_disk(now);
            self.tend_disk();
        }
        if !self.streams.is_empty() || self.edges.iter().any(|e| e.preload) {
            self.last_active = now;
        } else if now.duration_since(self.last_active) > self.shared.config().idle_timeout {
            tracing::debug!(torrent = %self.hash, "idle, stopping");
            self.stopping = true;
            return;
        }
        self.expire_requests();
        self.drop_switched_off();
        self.drop_useless_peers();
        self.connect_more();
        if self.ticks % 40 == 1 {
            self.choke_round();
        }
        if self.ticks % 240 == 120 {
            self.exchange_peers();
        }
        // Stream idleness and the cache allowance change with time alone.
        if self.ticks % 4 == 0 {
            self.wanted_stale = true;
            self.trim();
        }
        self.needs_schedule = true;
    }

    fn stats(&self) -> Stats {
        let (preload_size, preloaded) = self.preload_progress();
        Stats {
            downloaded: self.downloaded,
            uploaded: self.uploaded,
            download_speed: self.down.value,
            upload_speed: self.up.value,
            peers_known: self.addresses.known(),
            peers_pending: self.addresses.not_connected(),
            peers_active: self.peers.values().filter(|p| p.connected()).count(),
            half_open: self.peers.values().filter(|p| !p.connected()).count(),
            seeders: self.peers.values().filter(|p| p.has.complete()).count(),
            blocks_read: self.blocks_read,
            pieces_good: self.pieces_good,
            pieces_bad: self.pieces_bad,
            preload_size,
            preloaded_bytes: preloaded,
        }
    }

    fn cache_map(&self) -> CacheMap {
        let capacity = self.shared.config().cache_size;
        let Some(store) = &self.store else {
            return CacheMap { capacity, ..CacheMap::default() };
        };
        let info = store.info();
        let mut pieces: BTreeMap<u32, PieceState> = BTreeMap::new();
        for index in store.resident().chain(store.saved()) {
            pieces.insert(
                index,
                PieceState {
                    index,
                    length: info.piece_size(index),
                    downloaded: store.received_bytes(index),
                    completed: store.has(index),
                    priority: 0,
                },
            );
        }
        for want in &self.wanted {
            if let Some(p) = pieces.get_mut(&want.piece) {
                p.priority = match want.class {
                    crate::picker::Class::Urgent => 3,
                    crate::picker::Class::Edge => 2,
                    crate::picker::Class::Ahead => 1,
                };
            }
        }
        let streams = self
            .streams
            .values()
            .map(|s| {
                let entry = &info.files[s.file];
                let last = (entry.offset + entry.length).max(1) - 1;
                StreamState {
                    start_piece: info.piece_of(entry.offset),
                    end_piece: info.piece_of(last),
                    piece: info.piece_of(s.position.min(last)),
                }
            })
            .collect();
        CacheMap {
            capacity,
            filled: store.ram_bytes() + store.disk_bytes(),
            piece_length: info.piece_length,
            piece_count: info.piece_count(),
            pieces: pieces.into_values().collect(),
            streams,
        }
    }

    /// [`FRESH_AHEAD`], or enough pieces to keep several in flight when they are large.
    fn fresh_ahead(&self) -> u64 {
        let piece = self.store.as_ref().map_or(0, |s| s.info().piece_length as u64);
        FRESH_AHEAD.max(4 * piece)
    }

    /// Cursors for the picker: streams that are waiting or reading first, newest first.
    fn cursors(&self) -> Vec<Cursor> {
        let now = Instant::now();
        let fresh = self.fresh_ahead();
        let mut streams: Vec<(&u64, &Stream)> = self.streams.iter().collect();
        streams.sort_by_key(|(id, s)| (s.waiting.is_none(), u64::MAX - **id));
        let mut out: Vec<Cursor> = streams
            .into_iter()
            .map(|(_, s)| Cursor {
                position: s.position,
                end: s.end,
                live: s.waiting.is_some() || now.duration_since(s.last_read) < STREAM_IDLE,
                window: if now.duration_since(s.run_began) < SETTLED_AFTER { fresh } else { u64::MAX },
            })
            .collect();
        if out.is_empty() {
            if let Some((position, end)) = self.ghost {
                out.push(Cursor { position, end, live: false, window: fresh });
            }
        }
        out
    }
}
