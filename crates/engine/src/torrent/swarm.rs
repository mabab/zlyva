//! Peers: finding them, connecting, their messages, metadata and peer exchange.

use super::{pieces::sha1_of as sha1, Internal, Rate, Torrent, MAX_CANDIDATES};
use crate::bencode::{self, Value};
use crate::metainfo::{Info, MAX_METADATA};
use crate::net::Ways;
use crate::peer::{self, Channels, Event, Link};
use crate::picker::{Bitfield, PeerKey};
use crate::tracker::{self, Announce};
use crate::wire::{BlockRequest, ExtHandshake, Handshake, Message, MetadataMessage, BLOCK, EXT_METADATA, EXT_PEX, METADATA_CHUNK};
use bytes::{BufMut, Bytes, BytesMut};
use std::collections::{HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use tokio::time::Instant;

const MAX_HALF_OPEN: usize = 40;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(25);
/// Queued uploads per peer.
const UPLOAD_QUEUE: usize = 64;
/// Protocol messages waiting to be written to one peer. Ours stay far below this; only a peer
/// that keeps asking and never reads can fill it.
const CONTROL_QUEUE: usize = 2048;
/// Cancelled requests whose blocks are still accepted when they arrive after all.
const REMEMBERED_CANCELS: usize = 512;
/// How long a piece a peer refused to send is not asked of it again.
const REFUSAL: Duration = Duration::from_secs(3);
/// Incoming connections from one address.
const PER_ADDRESS: usize = 3;
const PEX_ADDED: usize = 50;
/// Largest block a peer may ask us for.
const MAX_REQUEST: u32 = 128 * 1024;

pub(super) struct Peer {
    addr: SocketAddr,
    pub control: mpsc::Sender<Message>,
    uploads: mpsc::Sender<Message>,
    task: AbortHandle,
    handshake: Option<Handshake>,
    incoming: bool,
    pub has: Bitfield,
    /// What the peer told us before we knew how many pieces there are.
    early_bitfield: Option<Bytes>,
    early_haves: Vec<u32>,
    early_have_all: bool,
    pub choking_us: bool,
    we_interested: bool,
    pub we_choke: bool,
    pub they_interested: bool,
    pub allowed_fast: HashSet<u32>,
    pub inflight: VecDeque<(BlockRequest, Instant)>,
    pub down: Rate,
    pub up: Rate,
    pub last_block: Instant,
    /// This address in the torrent's list of block senders.
    pub source: u32,
    pub utp: bool,
    /// Queue depth while still ramping up.
    ramp: usize,
    ramping: bool,
    ramp_rate: f64,
    /// Pieces we have told this peer we have.
    told_have: Bitfield,
    since: Instant,
    ext: ExtHandshake,
    metadata_request: Option<(usize, Instant)>,
    no_metadata: bool,
    told: HashSet<SocketAddr>,
    cancelled: VecDeque<(u32, u32)>,
    refused: Vec<(u32, Instant)>,
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Peer {
    pub fn connected(&self) -> bool {
        self.handshake.is_some()
    }

    /// How many requests to keep outstanding. While the peer keeps getting faster the queue
    /// grows with every block received (doubling each round trip); afterwards it holds about a
    /// second of the peer's speed, so it never runs dry but a slow peer is not buried.
    pub fn queue_depth(&self) -> usize {
        let limit = self.ext.reqq.unwrap_or(250).clamp(1, 500) as usize;
        let wanted = if self.ramping {
            self.ramp
        } else {
            (self.down.value / BLOCK as f64) as usize + 4
        };
        wanted.clamp(8, 500).min(limit)
    }

    /// Bytes per second, estimated from the first blocks until a full second has been measured.
    pub fn speed(&self) -> f64 {
        if self.down.value > 0.0 || self.down.window == 0 {
            self.down.value
        } else {
            self.down.window as f64 / self.since.elapsed().as_secs_f64().max(0.05)
        }
    }

    /// Too slow to be trusted with data a player is waiting for. A newcomer gets two seconds to
    /// show what it can do.
    pub fn slow(&self, best: f64) -> bool {
        let speed = self.speed();
        best > 64.0 * 1024.0
            && speed < best / 8.0
            && (speed > 0.0 || self.since.elapsed() > Duration::from_secs(2))
    }

    /// Urgent blocks this peer may have queued: about half a second of its speed. Committing
    /// more would leave data a player waits for stuck behind a peer that turns out slow.
    pub fn urgent_depth(&self) -> usize {
        ((self.speed() * 0.5 / BLOCK as f64) as usize).clamp(4, self.queue_depth().max(4))
    }

    pub fn received(&mut self, bytes: u64) {
        self.down.add(bytes);
        self.last_block = Instant::now();
        if self.ramping {
            self.ramp = (self.ramp + 1).min(500);
        }
    }

    /// Once a second. Speed is only measured while there is something to deliver: an idle peer
    /// is not a slow one.
    pub fn roll(&mut self, seconds: f64) {
        self.up.roll(seconds);
        if self.inflight.is_empty() && self.down.window == 0 {
            return;
        }
        self.down.roll(seconds);
        if self.ramping && self.down.value > 0.0 {
            self.ramping = self.down.value > self.ramp_rate * 1.15;
            self.ramp_rate = self.down.value;
        }
    }

    pub fn send_request(&mut self, request: BlockRequest, now: Instant) {
        if self.inflight.is_empty() {
            self.last_block = now;
        }
        let _ = self.control.try_send(Message::Request(request));
        self.inflight.push_back((request, now));
    }

    /// Notes that a request is withdrawn: its block may still be on the way.
    pub fn forget_request(&mut self, request: BlockRequest) {
        if self.cancelled.len() == REMEMBERED_CANCELS {
            self.cancelled.pop_front();
        }
        self.cancelled.push_back((request.index, request.begin));
    }

    pub fn cancel(&mut self, request: BlockRequest) {
        self.forget_request(request);
        let _ = self.control.try_send(Message::Cancel(request));
    }

    /// Whether we asked this peer for the block: nothing else is let into a piece.
    pub fn take_asked(&mut self, index: u32, begin: u32) -> bool {
        if let Some(at) = self.inflight.iter().position(|(r, _)| r.index == index && r.begin == begin) {
            self.inflight.remove(at);
            return true;
        }
        let at = self.cancelled.iter().position(|&c| c == (index, begin));
        at.and_then(|at| self.cancelled.remove(at)).is_some()
    }

    /// Seconds until `request`, already in the queue, should arrive.
    pub fn eta_of(&self, request: &BlockRequest) -> f64 {
        let position = self
            .inflight
            .iter()
            .position(|(r, _)| r == request)
            .unwrap_or(self.inflight.len());
        // A peer that has gone quiet cannot be trusted with an estimate from its past speed.
        if self.last_block.elapsed() > Duration::from_secs(3) {
            return f64::INFINITY;
        }
        (position + 1) as f64 * BLOCK as f64 / self.speed().max(16.0 * 1024.0)
    }
}

/// An address we know of.
pub(super) struct Candidate {
    pub peer: Option<PeerKey>,
    /// Known only from the DHT, peer exchange or a tracker we added ourselves.
    open: bool,
    failures: u8,
    not_before: Instant,
}

#[derive(Default)]
pub(super) struct Metadata {
    size: usize,
    chunks: Vec<Option<Bytes>>,
    contributors: HashSet<PeerKey>,
    progressed: Option<Instant>,
    started: Option<Instant>,
}

/// Longer than any real metadata takes; a peer can keep the 20 s rule happy for hours.
const METADATA_DEADLINE: Duration = Duration::from_secs(120);

impl Metadata {
    fn overdue(&self) -> bool {
        self.started.is_some_and(|at| at.elapsed() > METADATA_DEADLINE)
    }
}

/// The size whose attempt was last dropped gives any other one a turn.
fn worth_collecting(size: usize, slow: Option<usize>, mut offered: impl Iterator<Item = usize>) -> bool {
    slow != Some(size) || !offered.any(|other| other != size)
}

/// Whether there is something to try in place of what is being collected: another size, or
/// another peer than `sole`, the only one being asked. Without that, slow is better than
/// starting over.
fn better_offered(size: usize, sole: Option<PeerKey>, mut offers: impl Iterator<Item = (PeerKey, usize)>) -> bool {
    offers.any(|(key, other)| other != size || sole.is_some_and(|sole| sole != key))
}

/// Applies a later handshake of the same peer, which only says what changed. A peer gets one
/// claim about the metadata size: with a new one each time it could hold the attempt for good.
/// False if it claims another.
fn keeps_its_word(before: &ExtHandshake, now: &mut ExtHandshake) -> bool {
    now.ut_metadata = now.ut_metadata.or(before.ut_metadata);
    now.ut_pex = now.ut_pex.or(before.ut_pex);
    now.reqq = now.reqq.or(before.reqq);
    let same = !matches!((before.metadata_size, now.metadata_size), (Some(a), Some(b)) if a != b);
    now.metadata_size = before.metadata_size.or(now.metadata_size);
    same
}

fn routable(addr: &SocketAddr) -> bool {
    let ip = addr.ip();
    addr.port() != 0 && !ip.is_unspecified() && !ip.is_multicast() && !crate::guard::off_limits(ip)
}

impl Torrent {
    /// `open` marks addresses that do not come from the torrent's own trackers or its link.
    pub(super) fn add_candidates(&mut self, peers: Vec<SocketAddr>, open: bool) {
        // Answers from an open source can still be on their way when the torrent turns out private.
        if open && self.private() {
            return;
        }
        let now = Instant::now();
        for addr in peers {
            // Nothing that strangers name may lead us to a system service.
            if !routable(&addr) || (open && addr.port() < 1024) || self.banned.contains(&addr.ip()) {
                continue;
            }
            if self.candidates.len() >= MAX_CANDIDATES {
                self.candidates.retain(|_, c| c.peer.is_some() || c.failures == 0);
                if self.candidates.len() >= MAX_CANDIDATES {
                    break;
                }
            }
            let candidate = self
                .candidates
                .entry(addr)
                .or_insert(Candidate { peer: None, failures: 0, not_before: now, open });
            candidate.open &= open;
        }
    }

    /// Someone started playing: whoever hung up while there was nothing to fetch is dialled
    /// again at once instead of after the pause between attempts.
    pub(super) fn wake_candidates(&mut self) {
        let now = Instant::now();
        let waiting = self.candidates.values_mut().filter(|c| c.peer.is_none() && c.failures == 0);
        waiting.for_each(|c| c.not_before = c.not_before.min(now));
        self.connect_more();
    }

    fn private(&self) -> bool {
        self.store.as_ref().is_some_and(|s| s.info().private)
    }

    fn channels(&self) -> (mpsc::Sender<Message>, mpsc::Sender<Message>, Channels) {
        let (control, control_rx) = mpsc::channel(CONTROL_QUEUE);
        let (uploads, uploads_rx) = mpsc::channel(UPLOAD_QUEUE);
        let channels = Channels {
            events: self.peer_events_tx.clone(),
            control: control_rx,
            uploads: uploads_rx,
            upload_limiter: self.shared.upload_limiter.clone(),
        };
        (control, uploads, channels)
    }

    fn hello(&self) -> Handshake {
        Handshake {
            info_hash: self.hash,
            peer_id: self.shared.peer_id,
            extended: true,
            fast: true,
            dht: self.shared.dht.is_some() && !self.private(),
        }
    }

    fn insert_peer(
        &mut self,
        addr: SocketAddr,
        control: mpsc::Sender<Message>,
        uploads: mpsc::Sender<Message>,
        task: AbortHandle,
        incoming: bool,
    ) -> PeerKey {
        let key = self.next_peer;
        self.next_peer += 1;
        let now = Instant::now();
        let pieces = self.store.as_ref().map_or(0, |s| s.info().piece_count());
        let ip = addr.ip();
        let source = self.senders.iter().position(|&s| s == ip).unwrap_or_else(|| {
            self.senders.push(ip);
            self.senders.len() - 1
        }) as u32;
        self.peers.insert(
            key,
            Peer {
                addr,
                control,
                uploads,
                task,
                handshake: None,
                incoming,
                utp: false,
                has: Bitfield::new(pieces),
                early_bitfield: None,
                early_haves: Vec::new(),
                early_have_all: false,
                choking_us: true,
                we_interested: false,
                we_choke: true,
                they_interested: false,
                allowed_fast: HashSet::new(),
                inflight: VecDeque::new(),
                down: Rate::default(),
                up: Rate::default(),
                last_block: now,
                source,
                ramp: 16,
                ramping: true,
                ramp_rate: 0.0,
                told_have: Bitfield::new(pieces),
                since: now,
                ext: ExtHandshake::default(),
                metadata_request: None,
                no_metadata: false,
                told: HashSet::new(),
                cancelled: VecDeque::new(),
                refused: Vec::new(),
            },
        );
        key
    }

    /// Whether this torrent currently has a use for new peers.
    fn hungry(&mut self) -> bool {
        if self.store.is_none() || !self.streams.is_empty() || self.ghost.is_some() {
            return true;
        }
        self.rebuild_wanted();
        !self.wanted.is_empty() || self.edges.is_empty()
    }

    /// Closes connections of a kind that has been switched off. Their peers are dialled again
    /// at once, the other way.
    pub(super) fn drop_switched_off(&mut self) {
        let config = self.shared.config();
        let gone: Vec<(PeerKey, SocketAddr)> = self
            .peers
            .iter()
            .filter(|(_, p)| p.connected() && !if p.utp { config.utp } else { config.tcp })
            .map(|(&key, p)| (key, p.addr))
            .collect();
        for (key, addr) in gone {
            self.remove_peer(key, false);
            if let Some(c) = self.candidates.get_mut(&addr) {
                c.not_before = Instant::now();
                c.failures = 0;
            }
        }
    }

    pub(super) fn connect_more(&mut self) {
        let limit = self.shared.config().max_connections;
        // At least half of the places are ours to dial from, however many call in.
        let incoming = self.peers.values().filter(|p| p.incoming).count().min(limit / 2);
        let limit = limit - incoming;
        let mut outgoing = self.peers.values().filter(|p| !p.incoming).count();
        let mut half_open = self.peers.values().filter(|p| !p.incoming && !p.connected()).count();
        if outgoing >= limit || half_open >= MAX_HALF_OPEN || !self.hungry() {
            return;
        }
        let now = Instant::now();
        let mut eligible: Vec<(u8, SocketAddr)> = self
            .candidates
            .iter()
            .filter(|(_, c)| c.peer.is_none() && c.not_before <= now)
            .map(|(&a, c)| (c.failures, a))
            .collect();
        eligible.sort_by_key(|(failures, _)| *failures);
        let config = self.shared.config();
        let (encryption, ways) = (config.encryption, Ways { tcp: config.tcp, utp: config.utp });
        for (_, addr) in eligible {
            if outgoing >= limit || half_open >= MAX_HALF_OPEN {
                break;
            }
            outgoing += 1;
            let (control, uploads, channels) = self.channels();
            let key = self.next_peer;
            let hello = self.hello();
            let net = self.shared.net.clone();
            let task = self.background.spawn(peer::outgoing(key, net, addr, hello, encryption, ways, channels));
            self.insert_peer(addr, control, uploads, task, false);
            if let Some(c) = self.candidates.get_mut(&addr) {
                c.peer = Some(key);
            }
            half_open += 1;
        }
        // Finished connection tasks leave entries behind until collected.
        while self.background.try_join_next().is_some() {}
    }

    pub(super) fn on_incoming(&mut self, addr: SocketAddr, link: Link) {
        let limit = self.shared.config().max_connections;
        let incoming = self.peers.values().filter(|p| p.incoming);
        let same = incoming.clone().filter(|p| p.addr.ip() == addr.ip()).count();
        if self.banned.contains(&addr.ip()) || incoming.count() >= (limit / 2).max(1) || same >= PER_ADDRESS {
            return;
        }
        let (control, uploads, channels) = self.channels();
        let key = self.next_peer;
        let task = self.background.spawn(peer::run(key, link, Some(self.hello()), channels));
        self.insert_peer(addr, control, uploads, task, true);
    }

    fn remove_peer(&mut self, key: PeerKey, penalise: bool) {
        let Some(peer) = self.peers.remove(&key) else { return };
        for (r, _) in &peer.inflight {
            self.requests.remove(key, r.index, r.begin / BLOCK);
        }
        self.requests.peer_gone(key);
        if let Some(c) = self.candidates.get_mut(&peer.addr) {
            if c.peer == Some(key) {
                c.peer = None;
                let useful = peer.down.value > 0.0 || peer.up.value > 0.0;
                if !peer.connected() || penalise {
                    c.failures = c.failures.saturating_add(1);
                } else if useful {
                    c.failures = 0;
                }
                let wait = if peer.connected() && useful { 5 } else { 20 * (c.failures as u64 + 1).pow(2) };
                c.not_before = Instant::now() + Duration::from_secs(wait);
                if c.failures >= 5 {
                    self.candidates.remove(&peer.addr);
                }
            }
        }
        self.needs_schedule = true;
    }

    /// The peer broke the protocol.
    pub(super) fn drop_peer(&mut self, key: PeerKey) {
        self.remove_peer(key, true);
    }

    fn ban(&mut self, ip: IpAddr) {
        self.banned.insert(ip);
        let keys: Vec<PeerKey> = self.peers.iter().filter(|(_, p)| p.addr.ip() == ip).map(|(&k, _)| k).collect();
        for key in keys {
            self.remove_peer(key, true);
        }
        self.candidates.retain(|a, _| a.ip() != ip);
    }

    /// Tells peers about a new piece. Pieces leave a cache that is smaller than the torrent,
    /// but a `Have` cannot be taken back: announcing every one would make seeders take us for
    /// a seeder and hang up.
    pub(super) fn announce_piece(&mut self, piece: u32) {
        let Some(store) = &self.store else { return };
        let config = self.shared.config();
        let fits = store.info().total_length <= config.cache_size.max(config.disk_cache_size);
        // Those still connecting learn of it from the bitfield, which has to come first.
        for peer in self.peers.values_mut().filter(|p| p.handshake.is_some()) {
            if peer.told_have.get(piece) || (!fits && peer.told_have.count() + 1 >= peer.told_have.len()) {
                continue;
            }
            peer.told_have.set(piece);
            let _ = peer.control.try_send(Message::Have(piece));
        }
    }

    /// A piece did not match its hash. Whoever sent all of it is guilty. With several senders
    /// they cannot be told apart yet: their blocks are remembered, to be compared once the
    /// piece arrives intact, and it is fetched again from one peer alone.
    pub(super) fn blame(&mut self, piece: u32, senders: &[u32], data: &[u8]) {
        let Some(&first) = senders.first() else { return };
        if senders.iter().all(|&s| self.senders[s as usize] == self.senders[first as usize]) {
            self.suspects.remove(&piece);
            self.requests.release(piece);
            return self.convict(self.senders[first as usize]);
        }
        self.requests.make_exclusive(piece);
        let blocks = data.chunks(BLOCK as usize).zip(senders);
        self.suspects
            .insert(piece, blocks.map(|(block, &s)| (self.senders[s as usize], sha1(block))).collect());
    }

    /// The piece arrived intact: whoever had sent something else for one of its blocks lied.
    pub(super) fn settle_suspects(&mut self, piece: u32, data: &[u8]) {
        self.requests.release(piece);
        let Some(records) = self.suspects.remove(&piece) else { return };
        let mut guilty: Vec<IpAddr> = records
            .iter()
            .zip(data.chunks(BLOCK as usize))
            .filter(|((_, sent), good)| *sent != sha1(good))
            .map(|((ip, _), _)| *ip)
            .collect();
        guilty.sort_unstable();
        guilty.dedup();
        for ip in guilty {
            self.convict(ip);
        }
    }

    fn convict(&mut self, ip: IpAddr) {
        tracing::info!(torrent = %self.hash, "banning a peer that sends corrupt data");
        self.ban(ip);
    }

    pub(super) fn on_peer_event(&mut self, key: PeerKey, event: Event) {
        if !self.peers.contains_key(&key) {
            return;
        }
        match event {
            Event::Connected(handshake, utp) => {
                if let Some(peer) = self.peers.get_mut(&key) {
                    peer.utp = utp;
                }
                self.on_connected(key, handshake)
            }
            Event::Message(message) => self.on_message(key, message),
            Event::Closed => self.remove_peer(key, false),
        }
    }

    fn on_connected(&mut self, key: PeerKey, handshake: Handshake) {
        let duplicate = self.peers.iter().any(|(&k, p)| {
            k != key && p.handshake.is_some_and(|h| h.peer_id == handshake.peer_id)
        });
        if handshake.peer_id == self.shared.peer_id || duplicate {
            let myself = handshake.peer_id == self.shared.peer_id;
            let addr = self.peers[&key].addr;
            self.remove_peer(key, true);
            if myself {
                self.candidates.remove(&addr);
            }
            return;
        }
        let private = self.private();
        let metadata_size = self.store.as_ref().map(|s| s.info().raw.len());
        let pieces = self.pieces_bitfield();
        let port = self.shared.listen_port;
        let dht_port = self.shared.dht.as_ref().map(|d| d.local_port());
        let Some(peer) = self.peers.get_mut(&key) else { return };
        peer.handshake = Some(handshake);
        peer.since = Instant::now();
        peer.last_block = Instant::now();
        if handshake.extended {
            let payload = ExtHandshake::encode(metadata_size, port, !private);
            let _ = peer.control.try_send(Message::Extended { id: 0, payload });
        }
        match pieces {
            Some(bits) => {
                if let Some(told) = Bitfield::from_wire(&bits, peer.told_have.len()) {
                    peer.told_have = told;
                }
                let _ = peer.control.try_send(Message::Bitfield(bits));
            }
            None if handshake.fast => {
                let _ = peer.control.try_send(Message::HaveNone);
            }
            None => {}
        }
        if let (true, false, Some(port)) = (handshake.dht, private, dht_port) {
            let _ = peer.control.try_send(Message::Port(port));
        }
    }

    /// Our verified pieces in wire form, or `None` if there are none.
    fn pieces_bitfield(&self) -> Option<Bytes> {
        let store = self.store.as_ref()?;
        let mut held = store.resident().chain(store.saved()).filter(|&p| store.verified(p)).peekable();
        held.peek()?;
        let mut bits = BytesMut::new();
        bits.put_bytes(0, store.info().piece_count().div_ceil(8) as usize);
        for p in held {
            bits[(p / 8) as usize] |= 0x80 >> (p % 8);
        }
        Some(bits.freeze())
    }

    /// Applies what peers said before the metadata arrived.
    pub(super) fn on_metadata_for_peers(&mut self) {
        let Some(store) = &self.store else { return };
        let count = store.info().piece_count();
        for peer in self.peers.values_mut() {
            peer.told_have = Bitfield::new(count);
            peer.has = match peer.early_bitfield.take().and_then(|b| Bitfield::from_wire(&b, count)) {
                _ if peer.early_have_all => Bitfield::full(count),
                Some(bits) => bits,
                None => Bitfield::new(count),
            };
            for piece in peer.early_haves.drain(..) {
                peer.has.set(piece);
            }
        }
        let interested: Vec<PeerKey> = self.peers.keys().copied().collect();
        for key in interested {
            self.update_interest(key);
        }
    }

    fn update_interest(&mut self, key: PeerKey) {
        if let Some(p) = self.peers.get_mut(&key) {
            if !p.we_interested && !p.has.is_empty() {
                p.we_interested = true;
                let _ = p.control.try_send(Message::Interested);
            }
        }
    }

    fn on_message(&mut self, key: PeerKey, message: Message) {
        let count = self.store.as_ref().map(|s| s.info().piece_count());
        let Some(peer) = self.peers.get_mut(&key) else { return };
        let fast = peer.handshake.is_some_and(|h| h.fast);
        match message {
            Message::KeepAlive | Message::Suggest(_) | Message::Cancel(_) | Message::Port(_) => {}
            Message::Choke => {
                peer.choking_us = true;
                // Without the fast extension a choke silently discards our queue.
                if !fast {
                    for (r, _) in std::mem::take(&mut peer.inflight) {
                        peer.forget_request(r);
                        self.requests.remove(key, r.index, r.begin / BLOCK);
                    }
                }
                self.needs_schedule = true;
            }
            Message::Unchoke => {
                peer.choking_us = false;
                peer.last_block = Instant::now();
                self.needs_schedule = true;
            }
            Message::Interested => {
                peer.they_interested = true;
                // Do not leave a newcomer waiting for the next choke round if slots are free.
                self.unchoke_if_free(key);
            }
            Message::NotInterested => peer.they_interested = false,
            Message::Have(i) => {
                match count {
                    Some(_) => peer.has.set(i),
                    None if peer.early_haves.len() < 1 << 16 => peer.early_haves.push(i),
                    None => {}
                }
                self.update_interest(key);
                self.needs_schedule = true;
            }
            Message::Bitfield(bytes) => {
                match count {
                    Some(n) => match Bitfield::from_wire(&bytes, n) {
                        Some(bits) => peer.has = bits,
                        None => return self.remove_peer(key, true),
                    },
                    None => peer.early_bitfield = Some(bytes),
                }
                self.update_interest(key);
                self.needs_schedule = true;
            }
            Message::HaveAll => {
                match count {
                    Some(n) => peer.has = Bitfield::full(n),
                    None => peer.early_have_all = true,
                }
                self.update_interest(key);
                self.needs_schedule = true;
            }
            Message::HaveNone => {}
            Message::AllowedFast(i) => {
                if peer.allowed_fast.len() < 1024 {
                    peer.allowed_fast.insert(i);
                    self.needs_schedule = true;
                }
            }
            Message::Reject(r) => {
                if let Some(at) = peer.inflight.iter().position(|(x, _)| *x == r) {
                    peer.inflight.remove(at);
                    self.requests.remove(key, r.index, r.begin / BLOCK);
                    // A choke rejects everything queued; that says nothing about the piece.
                    if !peer.choking_us && peer.has.get(r.index) {
                        peer.has.clear(r.index);
                        peer.refused.push((r.index, Instant::now()));
                    }
                }
                // A peer that rejects while unchoked does not want to serve this now.
                if !peer.choking_us {
                    peer.allowed_fast.remove(&r.index);
                }
                self.needs_schedule = true;
            }
            Message::Piece { index, begin, data } => self.on_block(key, index, begin, data),
            Message::Request(r) => self.on_request(key, r),
            Message::Extended { id, payload } => self.on_extended(key, id, payload),
        }
    }

    fn on_request(&mut self, key: PeerKey, r: BlockRequest) {
        let upload = self.shared.config().upload;
        let Some(peer) = self.peers.get_mut(&key) else { return };
        let data = self.store.as_ref().and_then(|s| {
            if r.index >= s.info().piece_count() || r.length == 0 || r.length > MAX_REQUEST {
                return None;
            }
            let data = s.get(r.index)?;
            let end = r.begin.checked_add(r.length)? as usize;
            (end <= data.len()).then(|| Bytes::copy_from_slice(&data[r.begin as usize..end]))
        });
        let sent = match data {
            Some(data) if upload && !peer.we_choke => {
                let n = data.len() as u64;
                let ok = peer
                    .uploads
                    .try_send(Message::Piece { index: r.index, begin: r.begin, data })
                    .is_ok();
                if ok {
                    peer.up.add(n);
                    self.up.add(n);
                    self.uploaded += n;
                }
                ok
            }
            _ => false,
        };
        if !sent && peer.handshake.is_some_and(|h| h.fast) && peer.control.try_send(Message::Reject(r)).is_err() {
            self.remove_peer(key, true);
        }
    }

    fn on_extended(&mut self, key: PeerKey, id: u8, payload: Bytes) {
        match id {
            0 => {
                let Some(mut ext) = ExtHandshake::parse(payload) else { return };
                let Some(peer) = self.peers.get_mut(&key) else { return };
                if !keeps_its_word(&peer.ext, &mut ext) {
                    peer.no_metadata = true;
                }
                peer.ext = ext;
                self.request_metadata(key);
            }
            EXT_METADATA => self.on_metadata_message(key, payload),
            EXT_PEX => self.on_pex(payload),
            _ => {}
        }
    }

    // ---- metadata (BEP 9) ----

    fn request_metadata(&mut self, key: PeerKey) {
        if self.store.is_some() {
            return;
        }
        // Start over when whoever set the size is gone or nothing has arrived for a while.
        let wanted = self.metadata.size;
        let served = self.peers.values().any(|p| !p.no_metadata && p.ext.ut_metadata.is_some() && p.ext.metadata_size == Some(wanted));
        let stale = self.metadata.progressed.is_some_and(|at| at.elapsed() > Duration::from_secs(20));
        let sole = self.metadata_source.filter(|_| self.metadata_doubted);
        let overdue = self.metadata.overdue() && better_offered(wanted, sole, self.metadata_offers());
        if wanted != 0 && (!served || stale || overdue) {
            self.metadata_slow = Some(self.forget_metadata().size);
            // Asked alone and still not done: someone else's turn.
            if let Some(sole) = sole.filter(|_| overdue) {
                self.remove_peer(sole, true);
            }
        }
        let Some(peer) = self.peers.get(&key) else { return };
        let (Some(_), Some(size)) = (peer.ext.ut_metadata, peer.ext.metadata_size) else {
            return;
        };
        if peer.no_metadata || peer.metadata_request.is_some() || size == 0 || size > MAX_METADATA {
            return;
        }
        if self.metadata.size == 0 {
            if !worth_collecting(size, self.metadata_slow, self.metadata_offers().map(|(_, offered)| offered)) {
                return;
            }
            self.metadata.started = Some(Instant::now());
            self.metadata.size = size;
            self.metadata.chunks = vec![None; size.div_ceil(METADATA_CHUNK)];
            self.metadata.progressed = Some(Instant::now());
        }
        if size != self.metadata.size {
            return;
        }
        // Several peers together gave a wrong result: take all of it from one, so a liar shows.
        if self.metadata_doubted {
            let busy = |source: PeerKey| self.peers.get(&source).is_some_and(|p| !p.no_metadata);
            if self.metadata_source.is_some_and(|source| source != key && busy(source)) {
                return;
            }
            self.metadata_source = Some(key);
        }
        // Prefer a chunk nobody is fetching.
        let busy: HashSet<usize> = self
            .peers
            .values()
            .filter_map(|p| p.metadata_request.map(|(i, _)| i))
            .collect();
        let missing = |i: &usize| self.metadata.chunks[*i].is_none();
        let chunk = (0..self.metadata.chunks.len())
            .filter(missing)
            .find(|i| !busy.contains(i))
            .or_else(|| (0..self.metadata.chunks.len()).find(missing));
        let Some(chunk) = chunk else { return };
        let peer = self.peers.get_mut(&key).expect("present");
        let id = peer.ext.ut_metadata.expect("checked above");
        peer.metadata_request = Some((chunk, Instant::now()));
        let _ = peer.control.try_send(Message::Extended { id, payload: MetadataMessage::Request(chunk).encode() });
    }

    /// The peers that can be asked for metadata, with the size each one claims.
    fn metadata_offers(&self) -> impl Iterator<Item = (PeerKey, usize)> + '_ {
        self.peers
            .iter()
            .filter(|(_, p)| !p.no_metadata && p.ext.ut_metadata.is_some())
            .filter_map(|(&key, p)| Some((key, p.ext.metadata_size.filter(|&s| s > 0 && s <= MAX_METADATA)?)))
    }

    /// Drops what has been collected. Answers to questions already asked no longer apply.
    fn forget_metadata(&mut self) -> Metadata {
        for p in self.peers.values_mut() {
            p.metadata_request = None;
        }
        self.metadata_source = None;
        std::mem::take(&mut self.metadata)
    }

    fn on_metadata_message(&mut self, key: PeerKey, payload: Bytes) {
        let Some(message) = MetadataMessage::parse(payload) else { return };
        match message {
            MetadataMessage::Request(piece) => {
                let info = self.store.as_ref().map(|s| s.info().clone());
                let Some(peer) = self.peers.get_mut(&key) else { return };
                let Some(id) = peer.ext.ut_metadata else { return };
                let reply = match info {
                    Some(info) if piece < info.raw.len().div_ceil(METADATA_CHUNK) => {
                        let from = piece * METADATA_CHUNK;
                        let to = (from + METADATA_CHUNK).min(info.raw.len());
                        MetadataMessage::Data { piece, total: info.raw.len(), data: info.raw.slice(from..to) }
                    }
                    _ => MetadataMessage::Reject(piece),
                };
                // Through the bounded queue: a flood of requests must not grow without limit.
                let _ = peer.uploads.try_send(Message::Extended { id, payload: reply.encode() });
            }
            MetadataMessage::Reject(_) => {
                if let Some(peer) = self.peers.get_mut(&key) {
                    peer.metadata_request = None;
                    peer.no_metadata = true;
                }
            }
            MetadataMessage::Data { piece, total, data } => {
                let Some(peer) = self.peers.get_mut(&key) else { return };
                if peer.metadata_request.map(|(i, _)| i) != Some(piece) {
                    return;
                }
                peer.metadata_request = None;
                let expected = self
                    .metadata
                    .size
                    .saturating_sub(piece * METADATA_CHUNK)
                    .min(METADATA_CHUNK);
                if self.store.is_some() {
                    return;
                }
                if total != self.metadata.size || data.len() != expected {
                    peer.no_metadata = true;
                    return;
                }
                let Some(slot) = self.metadata.chunks.get_mut(piece) else { return };
                *slot = Some(Bytes::copy_from_slice(&data));
                self.metadata.progressed = Some(Instant::now());
                self.metadata.contributors.insert(key);
                if self.metadata.chunks.iter().all(Option::is_some) {
                    self.finish_metadata();
                } else {
                    self.request_metadata(key);
                }
            }
        }
    }

    fn finish_metadata(&mut self) {
        let metadata = self.forget_metadata();
        let mut raw = BytesMut::with_capacity(metadata.size);
        for chunk in metadata.chunks.iter().flatten() {
            raw.extend_from_slice(chunk);
        }
        match Info::parse(raw.freeze(), Some(self.hash)) {
            Ok(info) => {
                if info.private {
                    self.go_private();
                }
                self.set_info(info);
            }
            Err(e) => {
                tracing::debug!(torrent = %self.hash, error = %e, "received metadata is wrong");
                let contributors: Vec<PeerKey> = metadata.contributors.into_iter().collect();
                if contributors.len() == 1 {
                    self.remove_peer(contributors[0], true);
                } else {
                    self.metadata_doubted = true;
                }
                let keys: Vec<PeerKey> = self.peers.keys().copied().collect();
                for key in keys {
                    self.request_metadata(key);
                }
            }
        }
    }

    // ---- peer exchange (BEP 11) ----

    fn on_pex(&mut self, payload: Bytes) {
        if self.private() || !self.shared.config().pex {
            return;
        }
        let Ok(v) = bencode::decode(payload) else { return };
        let mut peers = Vec::new();
        if let Some(added) = v.get("added").and_then(Value::bytes) {
            tracker::parse_compact(added, &mut peers);
        }
        if let Some(added) = v.get("added6").and_then(Value::bytes) {
            tracker::parse_compact6(added, &mut peers);
        }
        peers.truncate(100);
        self.add_candidates(peers, true);
    }

    pub(super) fn exchange_peers(&mut self) {
        if self.private() || !self.shared.config().pex {
            return;
        }
        // Only addresses that accepted a connection from us are worth passing on.
        let dialled: Vec<SocketAddr> = self
            .peers
            .values()
            .filter(|p| p.connected() && !p.incoming && p.addr.is_ipv4())
            .map(|p| p.addr)
            .collect();
        for peer in self.peers.values_mut() {
            let Some(id) = peer.ext.ut_pex else { continue };
            let fresh: Vec<SocketAddr> = dialled
                .iter()
                .filter(|&&a| a != peer.addr && !peer.told.contains(&a))
                .take(PEX_ADDED)
                .copied()
                .collect();
            if fresh.is_empty() {
                continue;
            }
            let mut added = Vec::with_capacity(fresh.len() * 6);
            for addr in &fresh {
                if let IpAddr::V4(ip) = addr.ip() {
                    added.extend_from_slice(&ip.octets());
                    added.extend_from_slice(&addr.port().to_be_bytes());
                }
            }
            peer.told.extend(fresh.iter().copied());
            let flags = vec![0u8; added.len() / 6];
            let message = bencode::dict([("added", bencode::bytes(&added)), ("added.f", bencode::bytes(&flags))]);
            let _ = peer.control.try_send(Message::Extended { id, payload: message.encode().into() });
        }
    }

    // ---- upkeep ----

    pub(super) fn expire_requests(&mut self) {
        let now = Instant::now();
        let mut dead = Vec::new();
        let mut idle_metadata = Vec::new();
        for (&key, peer) in &mut self.peers {
            let has = &mut peer.has;
            peer.refused.retain(|&(piece, at)| {
                let wait = now.duration_since(at) < REFUSAL;
                if !wait {
                    has.set(piece);
                }
                wait
            });
            while peer.inflight.front().is_some_and(|(_, at)| now.duration_since(*at) > REQUEST_TIMEOUT) {
                let (r, _) = peer.inflight.pop_front().expect("present");
                peer.cancel(r);
                self.requests.remove(key, r.index, r.begin / BLOCK);
            }
            if !peer.inflight.is_empty() && now.duration_since(peer.last_block) > Duration::from_secs(40) {
                dead.push(key);
            }
            if peer.metadata_request.is_some_and(|(_, at)| now.duration_since(at) > Duration::from_secs(10)) {
                peer.metadata_request = None;
                idle_metadata.push(key);
            }
        }
        for key in dead {
            self.remove_peer(key, true);
        }
        for key in idle_metadata {
            if let Some(p) = self.peers.get_mut(&key) {
                p.no_metadata = true;
            }
        }
        if self.store.is_none() && self.ticks % 8 == 0 {
            let keys: Vec<PeerKey> = self.peers.keys().copied().collect();
            for key in keys {
                self.request_metadata(key);
            }
        }
    }

    /// When all slots are taken and there are others to try, lets go of one that gives us
    /// nothing.
    pub(super) fn drop_useless_peers(&mut self) {
        let limit = self.shared.config().max_connections;
        if self.ticks % 40 != 0 {
            return;
        }
        if self.peers.values().filter(|p| p.incoming).count() >= (limit / 2).max(1) {
            let idle: Vec<PeerKey> = self
                .peers
                .iter()
                .filter(|(_, p)| p.incoming && !p.they_interested && p.down.value == 0.0 && p.up.value == 0.0)
                .filter(|(_, p)| p.since.elapsed() > Duration::from_secs(30))
                .map(|(&k, _)| k)
                .collect();
            for key in idle {
                self.remove_peer(key, false);
            }
        }
        if self.peers.len() < limit / 2 {
            return;
        }
        if !self.candidates.values().any(|c| c.peer.is_none() && c.failures == 0) {
            return;
        }
        let victim = self
            .peers
            .iter()
            .filter(|(_, p)| p.connected() && p.since.elapsed() > Duration::from_secs(30))
            .filter(|(_, p)| p.down.value == 0.0 && p.up.value == 0.0)
            .max_by_key(|(_, p)| (p.choking_us, p.last_block.elapsed()))
            .map(|(&k, _)| k);
        if let Some(key) = victim {
            self.remove_peer(key, true);
        }
    }

    // ---- discovery ----

    pub(super) fn start_discovery(&mut self) {
        for t in self.trackers.clone() {
            self.spawn_announcer(t, false);
        }
        if !self.private() {
            for t in self.shared.config().default_trackers.clone() {
                if !self.trackers.contains(&t) {
                    let task = self.spawn_announcer(t.clone(), true);
                    self.open_trackers.push((t.clone(), task));
                    self.trackers.push(t);
                }
            }
        }
        self.start_dht();
        self.connect_more();
    }

    /// `open`: a tracker we added ourselves, which anybody may announce to.
    pub(super) fn spawn_announcer(&mut self, url: String, open: bool) -> tokio::task::AbortHandle {
        let shared = self.shared.clone();
        let found = self.internal_tx.clone();
        let announce = Announce {
            info_hash: self.hash,
            peer_id: shared.peer_id,
            port: shared.listen_port,
            uploaded: 0,
            downloaded: 0,
            // Unknown before the metadata; anything non-zero means "not a seeder".
            left: self.store.as_ref().map_or(1 << 30, |s| s.info().total_length),
            event: tracker::Event::Started,
            numwant: 100,
            key: shared.key,
        };
        self.announced = true;
        self.background.spawn(async move {
            let mut announce = announce;
            let mut failures = 0u32;
            loop {
                let wait = match tracker::announce(&shared.client, &url, &announce).await {
                    Ok(response) => {
                        failures = 0;
                        announce.event = tracker::Event::None;
                        if found.send(Internal::Peers { peers: response.peers, open }).is_err() {
                            return;
                        }
                        response.interval.clamp(Duration::from_secs(60), Duration::from_secs(1800))
                    }
                    Err(e) => {
                        failures += 1;
                        tracing::debug!(tracker = %crate::redact_url(&url), error = %e, "announce failed");
                        Duration::from_secs((5u64 << failures.min(8)).min(900))
                    }
                };
                tokio::time::sleep(wait).await;
            }
        })
    }

    pub(super) fn announce_stopped(&mut self) {
        if !std::mem::take(&mut self.announced) {
            return;
        }
        let announce = Announce {
            info_hash: self.hash,
            peer_id: self.shared.peer_id,
            port: self.shared.listen_port,
            uploaded: self.uploaded,
            downloaded: self.downloaded,
            left: self
                .store
                .as_ref()
                .map_or(1 << 30, |s| s.info().total_length.saturating_sub(self.downloaded)),
            event: tracker::Event::Stopped,
            numwant: 0,
            key: self.shared.key,
        };
        for url in self.trackers.clone() {
            let client = self.shared.client.clone();
            tokio::spawn(async move {
                let _ = tracker::announce(&client, &url, &announce).await;
            });
        }
    }

    fn start_dht(&mut self) {
        let Some(dht) = self.shared.dht.clone() else { return };
        if self.private() {
            return;
        }
        let found = self.internal_tx.clone();
        let hash = self.hash;
        let port = self.shared.listen_port;
        let (peers_tx, mut peers_rx) = mpsc::unbounded_channel();
        let forward = found.clone();
        self.dht_tasks.push(self.background.spawn(async move {
            while let Some(peers) = peers_rx.recv().await {
                if forward.send(Internal::Peers { peers, open: true }).is_err() {
                    return;
                }
            }
        }));
        let shared = self.shared.clone();
        self.dht_tasks.push(self.background.spawn(async move {
            let mut round = 0u32;
            loop {
                let answered = dht.get_peers(hash, port, peers_tx.clone()).await;
                round += 1;
                // Look again soon while the swarm is still being found.
                let wait = if answered == 0 {
                    15
                } else if round < 3 || shared.active.load(Ordering::Relaxed) > 0 && round < 8 {
                    45
                } else {
                    300
                };
                tokio::time::sleep(Duration::from_secs(wait)).await;
            }
        }));
    }

    /// The metadata says private: nothing that was found by asking the world may stay.
    pub(super) fn go_private(&mut self) {
        self.stop_dht();
        for (url, task) in std::mem::take(&mut self.open_trackers) {
            task.abort();
            self.trackers.retain(|t| *t != url);
        }
        let open: Vec<(SocketAddr, Option<PeerKey>)> =
            self.candidates.iter().filter(|(_, c)| c.open).map(|(&a, c)| (a, c.peer)).collect();
        for (addr, peer) in open {
            if let Some(key) = peer {
                self.remove_peer(key, false);
            }
            self.candidates.remove(&addr);
        }
    }

    pub(super) fn stop_dht(&mut self) {
        for task in self.dht_tasks.drain(..) {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_size_that_ran_out_of_time_waits_for_one_other_try() {
        assert!(worth_collecting(30_000, Some(16 << 20), [16 << 20, 30_000].into_iter()));
        assert!(!worth_collecting(16 << 20, Some(16 << 20), [16 << 20, 30_000].into_iter()));
        // Nothing else to try.
        assert!(worth_collecting(16 << 20, Some(16 << 20), [16 << 20].into_iter()));
        // Only the last one waits: invented sizes cannot shut the true one out for good.
        assert!(worth_collecting(30_000, Some(40_000), [30_000, 40_000].into_iter()));
    }

    #[test]
    fn a_peer_gets_one_claim_about_the_metadata() {
        let claim = |ut_metadata, metadata_size| ExtHandshake { ut_metadata, metadata_size, ..ExtHandshake::default() };
        let mut later = claim(None, None);
        assert!(keeps_its_word(&claim(Some(3), Some(500)), &mut later));
        assert_eq!((later.ut_metadata, later.metadata_size), (Some(3), Some(500)));
        let mut other = claim(Some(3), Some(900));
        assert!(!keeps_its_word(&claim(Some(3), Some(500)), &mut other));
        assert_eq!(other.metadata_size, Some(500));
        // One that had nothing to say yet may say it later.
        let mut first = claim(Some(3), Some(500));
        assert!(keeps_its_word(&claim(Some(3), None), &mut first));
        assert_eq!(first.metadata_size, Some(500));
    }

    #[test]
    fn slow_metadata_is_dropped_only_for_something_better() {
        // A slow peer that is all there is gets to finish.
        assert!(!better_offered(500, None, [(1, 500)].into_iter()));
        // Peers with the same size are asked alongside: nothing is gained by starting over.
        assert!(!better_offered(500, None, [(1, 500), (2, 500)].into_iter()));
        // Unless only one is being asked, to tell who lies.
        assert!(better_offered(500, Some(1), [(1, 500), (2, 500)].into_iter()));
        assert!(!better_offered(500, Some(1), [(1, 500)].into_iter()));
        // Another size altogether.
        assert!(better_offered(500, None, [(1, 500), (3, 900)].into_iter()));

        let long_ago = Instant::now().checked_sub(METADATA_DEADLINE * 2);
        let fed_just_now = Metadata { started: long_ago, progressed: Some(Instant::now()), ..Metadata::default() };
        assert!(long_ago.is_none() || fed_just_now.overdue());
        assert!(!Metadata { started: Some(Instant::now()), ..Metadata::default() }.overdue());
    }
}
