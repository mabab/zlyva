//! Peers: connecting, their messages, metadata and peer exchange.

use super::addresses::Ended;
use super::senders::Damage;
use super::{metadata, Rate, Torrent};
use crate::bencode::{self, Value};
use crate::net::Ways;
use crate::peer::{self, Channels, Event, Link};
use crate::picker::{Bitfield, PeerKey};
use crate::tracker;
use crate::wire::{BlockRequest, ExtHandshake, Handshake, Message, MetadataMessage, BLOCK, EXT_METADATA, EXT_PEX};
use bytes::{BufMut, Bytes, BytesMut};
use std::collections::{HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use tokio::time::Instant;

const MAX_HALF_OPEN: usize = 40;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(25);
/// A queue holds about a second of work. A request out for longer than this was passed over or is
/// stuck: it may never be answered, whatever else the peer sends.
const OVERDUE: Duration = Duration::from_secs(2);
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
        if self.inflight.get(position).is_some_and(|(_, at)| at.elapsed() > OVERDUE) {
            return f64::INFINITY;
        }
        // A peer that has gone quiet cannot be trusted with an estimate from its past speed.
        if self.last_block.elapsed() > Duration::from_secs(3) {
            return f64::INFINITY;
        }
        // A peer that has just slowed down still looks fast on average.
        let speed = if self.down.value > 0.0 { self.down.value.min(self.down.last * 1.2) } else { self.speed() };
        let pace = BLOCK as f64 / speed.max(16.0 * 1024.0);
        // Its speed is measured over seconds. Silent for much longer than a block takes, it has
        // slowed down since: expect the next one no sooner than it has already taken.
        let silent = self.last_block.elapsed().as_secs_f64();
        let pace = if silent > 4.0 * pace + 0.25 { silent } else { pace };
        (position + 1) as f64 * pace
    }
}

/// Fills in what a later handshake of the same peer leaves out: it only says what changed.
fn keep(before: &ExtHandshake, now: &mut ExtHandshake) {
    now.ut_metadata = now.ut_metadata.or(before.ut_metadata);
    now.ut_pex = now.ut_pex.or(before.ut_pex);
    now.reqq = now.reqq.or(before.reqq);
}

impl Torrent {
    /// See `Addresses::add`.
    pub(super) fn add_addresses(&mut self, addrs: Vec<SocketAddr>, open: bool) {
        let private = self.private();
        self.addresses.add(addrs, open, private, Instant::now());
    }

    /// Someone started playing: whoever hung up while there was nothing to fetch is dialled
    /// again at once instead of after the pause between attempts.
    pub(super) fn wake_addresses(&mut self) {
        self.addresses.wake(Instant::now());
        self.connect_more();
    }

    pub(super) fn private(&self) -> bool {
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
        let source = self.senders.number(addr.ip());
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
            self.addresses.retry_now(addr, Instant::now());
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
        let due = self.addresses.due(Instant::now());
        let config = self.shared.config();
        let (encryption, ways) = (config.encryption, Ways { tcp: config.tcp, utp: config.utp });
        for addr in due {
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
            self.addresses.dialled(addr, key);
            half_open += 1;
        }
        // Finished connection tasks leave entries behind until collected.
        while self.background.try_join_next().is_some() {}
    }

    pub(super) fn on_incoming(&mut self, addr: SocketAddr, link: Link) {
        let limit = self.shared.config().max_connections;
        let incoming = self.peers.values().filter(|p| p.incoming);
        let same = incoming.clone().filter(|p| p.addr.ip() == addr.ip()).count();
        if self.addresses.is_banned(addr.ip()) || incoming.count() >= (limit / 2).max(1) || same >= PER_ADDRESS {
            return;
        }
        let (control, uploads, channels) = self.channels();
        let key = self.next_peer;
        let task = self.background.spawn(peer::run(key, link, Some(self.hello()), channels));
        self.insert_peer(addr, control, uploads, task, true);
    }

    fn remove_peer(&mut self, key: PeerKey, penalise: bool) {
        let Some(peer) = self.peers.remove(&key) else { return };
        self.metadata.gone(key);
        for (r, _) in &peer.inflight {
            self.requests.remove(key, r.index, r.begin / BLOCK);
        }
        self.requests.peer_gone(key);
        let useful = peer.down.value > 0.0 || peer.up.value > 0.0;
        let ended = Ended { connected: peer.connected(), useful, penalise };
        self.addresses.released(peer.addr, key, ended, Instant::now());
        self.needs_schedule = true;
    }

    /// The peer broke the protocol.
    pub(super) fn drop_peer(&mut self, key: PeerKey) {
        self.remove_peer(key, true);
    }

    fn ban(&mut self, ip: IpAddr) {
        self.addresses.ban(ip);
        let keys: Vec<PeerKey> = self.peers.iter().filter(|(_, p)| p.addr.ip() == ip).map(|(&k, _)| k).collect();
        for key in keys {
            self.remove_peer(key, true);
        }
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
        match self.senders.failed(piece, senders, data) {
            Damage::Nothing => {}
            Damage::Guilty(ip) => {
                self.requests.release(piece);
                self.convict(ip);
            }
            Damage::Unclear => self.requests.make_exclusive(piece),
        }
    }

    /// The piece arrived intact: whoever had sent something else for one of its blocks lied.
    pub(super) fn settle_suspects(&mut self, piece: u32, data: &[u8]) {
        self.requests.release(piece);
        for ip in self.senders.passed(piece, data) {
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
                self.addresses.forget(addr);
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
                self.metadata.handshake(key, ext.ut_metadata.is_some(), ext.metadata_size);
                keep(&peer.ext, &mut ext);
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
        let ask = self.metadata.ask(key, Instant::now());
        if let Some(late) = ask.drop {
            self.remove_peer(late, true);
        }
        let Some(chunk) = ask.chunk else { return };
        let Some(peer) = self.peers.get(&key) else { return };
        let Some(id) = peer.ext.ut_metadata else { return };
        let _ = peer.control.try_send(Message::Extended { id, payload: MetadataMessage::Request(chunk).encode() });
    }

    fn request_metadata_from_all(&mut self) {
        let keys: Vec<PeerKey> = self.peers.keys().copied().collect();
        for key in keys {
            self.request_metadata(key);
        }
    }

    fn on_metadata_message(&mut self, key: PeerKey, payload: Bytes) {
        let Some(message) = MetadataMessage::parse(payload) else { return };
        match message {
            MetadataMessage::Request(chunk) => {
                let info = self.store.as_ref().map(|s| s.info().clone());
                let Some(peer) = self.peers.get_mut(&key) else { return };
                let Some(id) = peer.ext.ut_metadata else { return };
                let reply = metadata::reply(info.as_deref(), chunk);
                // Through the bounded queue: a flood of requests must not grow without limit.
                let _ = peer.uploads.try_send(Message::Extended { id, payload: reply.encode() });
            }
            MetadataMessage::Reject(_) => self.metadata.rejected(key),
            MetadataMessage::Data { piece, total, data } => {
                if self.store.is_some() {
                    return;
                }
                match self.metadata.received(key, piece, total, &data, self.hash, Instant::now()) {
                    metadata::Received::Ignored => {}
                    metadata::Received::More => self.request_metadata(key),
                    metadata::Received::Whole(info) => {
                        if info.private {
                            self.go_private();
                        }
                        self.set_info(info);
                    }
                    metadata::Received::Wrong { drop } => {
                        if let Some(liar) = drop {
                            self.remove_peer(liar, true);
                        }
                        self.request_metadata_from_all();
                    }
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
        self.add_addresses(peers, true);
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
        }
        for key in dead {
            self.remove_peer(key, true);
        }
        self.metadata.expire(now);
        if self.store.is_none() && self.ticks % 8 == 0 {
            self.request_metadata_from_all();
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
        if !self.addresses.any_fresh() {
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
        let private = self.private();
        let length = self.length();
        self.discovery.start(private, length);
        self.connect_more();
    }

    pub(super) fn length(&self) -> Option<u64> {
        self.store.as_ref().map(|s| s.info().total_length)
    }

    /// The metadata says private: nothing that was found by asking the world may stay.
    pub(super) fn go_private(&mut self) {
        self.discovery.go_private();
        for key in self.addresses.forget_open() {
            self.remove_peer(key, false);
        }
    }
}
