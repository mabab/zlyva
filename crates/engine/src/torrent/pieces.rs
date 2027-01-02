//! Streams, the wanted list, the cache budget and what goes to disk and comes back.

use super::{Edge, Internal, ReadError, Stream, Torrent, FRESH_AHEAD, GONE_AFTER};
use crate::metainfo::Info;
use crate::picker::{self, Class, Lane, PeerKey, PeerView, Rescuer, Want, MAX_DUPLICATES, RACE_BYTES, TAIL_BYTES, URGENT_BYTES};
use crate::store::{Disk, Store, Written};
use crate::wire::{BlockRequest, BLOCK};
use bytes::Bytes;
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;

/// Head of a file fetched when it is first opened.
const HEAD_BYTES: u64 = 2 << 20;
/// Files smaller than this are subtitles and the like: no point fetching their tail.
const INDEXED_FILE: u64 = 16 << 20;
/// How much is kept behind a reader for short jumps back.
const MAX_BACK: u64 = 64 << 20;
const MAX_CHUNK: usize = 1 << 20;
/// How far ahead of a player pieces are read back from disk.
const PREFETCH: u64 = 8 << 20;
/// How often fast peers may be turned to what a player is stopped on, and how late that must be.
const RESCUE_EVERY: Duration = Duration::from_millis(250);
const LATE: f64 = 0.3;
/// A preload that gains nothing for this long is given up.
const PRELOAD_PATIENCE: Duration = Duration::from_secs(120);

impl Stream {
    fn note_unverified(&mut self, piece: u32) {
        if !self.unverified.contains(&piece) {
            self.unverified.push(piece);
        }
    }
}

pub(super) fn sha1_of(data: &[u8]) -> [u8; 20] {
    Sha1::digest(data).into()
}

impl Torrent {
    /// What is wanted has changed: rank it again and hand out requests.
    pub(super) fn replan(&mut self) {
        self.wanted_stale = true;
        self.needs_schedule = true;
    }

    pub(super) fn set_info(&mut self, info: Arc<Info>) {
        self.name = info.name.clone();
        self.store = Some(Store::new(info.clone()));
        self.info_tx.send_replace(Some(info));
        self.scan_disk();
        self.on_metadata_for_peers();
        for (file, bytes) in std::mem::take(&mut self.preload_waiting) {
            self.preload(file, bytes);
        }
        self.replan();
    }

    fn file_bounds(&self, file: usize) -> Option<(u64, u64)> {
        let info = self.store.as_ref()?.info();
        let entry = info.files.get(file)?;
        Some((entry.offset, entry.offset + entry.length))
    }

    pub(super) fn open_stream(&mut self, file: usize, id: u64) -> Result<u64, ReadError> {
        let (from, to) = self.file_bounds(file).ok_or(ReadError::NoSuchFile)?;
        self.ghost = None;
        self.left = None;
        self.streams.insert(
            id,
            Stream {
                file,
                position: from,
                run_began: Instant::now(),
                end: to,
                last_read: Instant::now(),
                waiting: None,
                unverified: Vec::new(),
                confirm: None,
                damaged: false,
            },
        );
        self.last_active = Instant::now();
        if self.edge_files.insert(file) && to - from >= INDEXED_FILE {
            // Players read the start and the index at the end before anything else.
            self.edges.push(Edge { from, to: from + HEAD_BYTES, preload: false });
            self.edges.push(Edge { from: to - TAIL_BYTES, to, preload: false });
        }
        if self.streams.len() == 1 {
            self.wake_addresses();
        }
        // A new position is only known at the first read; do not fetch from the start before.
        Ok(to - from)
    }

    pub(super) fn close_stream(&mut self, id: u64) {
        let Some(stream) = self.streams.remove(&id) else { return };
        self.stopped = Some((stream.position, stream.run_began));
        if self.streams.is_empty() {
            self.left = Some(Instant::now());
            if stream.position < stream.end {
                self.ghost = Some((stream.position, stream.end));
            }
        }
        self.replan();
        self.last_active = Instant::now();
    }

    pub(super) fn read(
        &mut self,
        id: u64,
        position: u64,
        max: usize,
        reply: oneshot::Sender<Result<Bytes, ReadError>>,
    ) {
        let Some(stream) = self.streams.get(&id) else {
            let _ = reply.send(Err(ReadError::Stopped));
            return;
        };
        if stream.damaged {
            let _ = reply.send(Err(ReadError::Corrupt));
            return;
        }
        let file = stream.file;
        let Some((from, to)) = self.file_bounds(file) else {
            let _ = reply.send(Err(ReadError::NoSuchFile));
            return;
        };
        let absolute = from.saturating_add(position);
        if absolute >= to {
            let _ = reply.send(Ok(Bytes::new()));
            return;
        }
        let Some(info) = self.store.as_ref().map(|s| s.info().clone()) else {
            return;
        };
        let since = self.run_of(absolute);
        let stream = self.streams.get_mut(&id).expect("checked above");
        let old = stream.position;
        if absolute != old {
            stream.run_began = since;
        }
        stream.position = absolute;
        stream.last_read = Instant::now();
        stream.waiting = None;
        if info.piece_of(old) != info.piece_of(absolute) {
            self.replan();
        }
        match self.serve(absolute, to, max) {
            Some((data, verified)) => {
                let stream = self.streams.get_mut(&id).expect("checked above");
                stream.position = absolute + data.len() as u64;
                if info.piece_of(stream.position.min(to - 1)) != info.piece_of(absolute) {
                    self.wanted_stale = true;
                    self.needs_schedule = true;
                }
                if !verified {
                    stream.note_unverified(info.piece_of(absolute));
                }
                let _ = reply.send(Ok(data));
            }
            None => {
                self.streams.get_mut(&id).expect("checked above").waiting = Some((absolute, max, reply));
                self.replan();
                self.preempt(info.piece_of(absolute));
            }
        }
    }

    /// When the run that a read at `absolute` continues began: that of a reader, open or just
    /// closed, standing close to it, or now if there is none.
    fn run_of(&self, absolute: u64) -> Instant {
        let open = self.streams.values().map(|s| (s.position, s.run_began));
        open.chain(self.stopped)
            .filter(|&(at, _)| absolute.abs_diff(at) <= FRESH_AHEAD / 2)
            .map(|(_, since)| since)
            .min()
            .unwrap_or_else(Instant::now)
    }

    /// Data at `absolute` if it is in memory, and whether it has been verified. Starts loading
    /// it if it is only on disk.
    fn serve(&mut self, absolute: u64, end: u64, max: usize) -> Option<(Bytes, bool)> {
        let responsive = self.shared.config().responsive;
        let store = self.store.as_mut()?;
        let info = store.info().clone();
        let piece = info.piece_of(absolute);
        let piece_start = piece as u64 * info.piece_length as u64;
        let start = (absolute - piece_start) as usize;
        let limit = |available: usize| {
            available
                .min(max.clamp(1, MAX_CHUNK))
                .min((end - absolute).min(usize::MAX as u64) as usize)
        };
        if let Some(data) = store.get(piece) {
            // A copy: a stalled client would otherwise keep the whole evicted piece alive.
            let out = Bytes::copy_from_slice(&data[start..start + limit(data.len() - start)]);
            store.touch(piece);
            // Read what comes next back from disk before it is asked for.
            let ahead = info.piece_of((absolute + PREFETCH).min(end.saturating_sub(1)));
            for next in piece + 1..=ahead.max((piece + 1).min(info.piece_count() - 1)) {
                self.load_from_disk(next);
            }
            return Some((out, true));
        }
        if responsive {
            if let Some(data) = store.partial(piece, start) {
                return Some((Bytes::copy_from_slice(&data[..limit(data.len())]), false));
            }
        }
        self.load_from_disk(piece);
        None
    }

    /// Hands data to the readers waiting in `piece`, as far as it can be served.
    pub(super) fn wake_streams(&mut self, piece: u32) {
        let Some(info) = self.store.as_ref().map(|s| s.info().clone()) else { return };
        let ids: Vec<u64> = self
            .streams
            .iter()
            .filter(|(_, s)| s.waiting.as_ref().is_some_and(|w| info.piece_of(w.0) == piece))
            .map(|(&id, _)| id)
            .collect();
        for id in ids {
            let Some((absolute, max, reply)) = self.streams.get_mut(&id).and_then(|s| s.waiting.take()) else {
                continue;
            };
            let end = self.streams[&id].end;
            match self.serve(absolute, end, max) {
                Some((data, verified)) => {
                    let stream = self.streams.get_mut(&id).expect("present");
                    stream.position = absolute + data.len() as u64;
                    stream.last_read = Instant::now();
                    if !verified {
                        stream.note_unverified(piece);
                    }
                    let _ = reply.send(Ok(data));
                }
                None => {
                    self.streams.get_mut(&id).expect("present").waiting = Some((absolute, max, reply));
                }
            }
        }
    }

    /// A piece failed its hash after readers were given parts of it: they are cut off, so that
    /// nothing damaged passes for a complete download.
    fn fail_readers_of(&mut self, piece: u32) {
        for stream in self.streams.values_mut() {
            if stream.unverified.contains(&piece) {
                stream.damaged = true;
                if let Some((_, _, reply)) = stream.waiting.take() {
                    let _ = reply.send(Err(ReadError::Corrupt));
                }
                if let Some(reply) = stream.confirm.take() {
                    let _ = reply.send(Err(ReadError::Corrupt));
                }
            }
        }
    }

    /// A reader is blocked on a piece nobody is fetching: clear the queues of less urgent work
    /// so it is the next thing every peer sends.
    fn preempt(&mut self, piece: u32) {
        self.rebuild_wanted();
        let Some(store) = &self.store else { return };
        if !store.missing(piece) || (0..store.blocks(piece)).any(|b| !self.requests.holders(piece, b).is_empty()) {
            return;
        }
        let keep: HashSet<u32> = self
            .wanted
            .iter()
            .filter(|w| w.class != Class::Ahead)
            .map(|w| w.piece)
            .collect();
        for (&key, peer) in &mut self.peers {
            let requests = &mut self.requests;
            let dropped: Vec<BlockRequest> = peer.inflight.iter().map(|(r, _)| *r).filter(|r| !keep.contains(&r.index)).collect();
            peer.inflight.retain(|(r, _)| keep.contains(&r.index));
            for r in dropped {
                peer.cancel(r);
                requests.remove(key, r.index, r.begin / BLOCK);
            }
        }
    }

    pub(super) fn preload(&mut self, file: usize, bytes: u64) {
        let Some((from, to)) = self.file_bounds(file) else { return };
        if bytes == 0 || to == from {
            return;
        }
        // Somebody is about to play it: keep what it holds, as before anybody left.
        self.left = None;
        self.edges.retain(|e| !e.preload);
        self.preload_moved = (0, Instant::now());
        self.edges.push(Edge { from, to: from.saturating_add(bytes).min(to), preload: true });
        if to - from >= INDEXED_FILE {
            self.edges.push(Edge { from: to - TAIL_BYTES, to, preload: true });
        }
        self.replan();
    }

    pub(super) fn expire_preload(&mut self, now: Instant) {
        let (size, have) = self.preload_progress();
        if size == 0 || have > self.preload_moved.0 {
            self.preload_moved = (have, now);
        } else if now.duration_since(self.preload_moved.1) > PRELOAD_PATIENCE {
            tracing::debug!(torrent = %self.hash, "preload is not moving, giving it up");
            self.edges.retain(|e| !e.preload);
            self.wanted_stale = true;
        }
    }

    pub(super) fn confirm(&mut self, id: u64, reply: oneshot::Sender<Result<(), ReadError>>) {
        let Some(stream) = self.streams.get_mut(&id) else {
            let _ = reply.send(Err(ReadError::Stopped));
            return;
        };
        if stream.damaged {
            let _ = reply.send(Err(ReadError::Corrupt));
        } else if stream.unverified.is_empty() {
            let _ = reply.send(Ok(()));
        } else {
            stream.confirm = Some(reply);
            self.replan();
        }
    }

    /// Total and received bytes of the preload in progress.
    pub(super) fn preload_progress(&self) -> (u64, u64) {
        let Some(store) = &self.store else { return (0, 0) };
        let info = store.info();
        let (mut size, mut have) = (0, 0);
        for edge in self.edges.iter().filter(|e| e.preload) {
            for piece in info.piece_of(edge.from)..=info.piece_of(edge.to - 1) {
                size += info.piece_size(piece) as u64;
                have += store.received_bytes(piece);
            }
        }
        (size, have)
    }

    /// Memory this torrent may use now.
    pub(super) fn allowance(&self) -> u64 {
        let limit = self.shared.config().cache_size;
        let active = self.shared.active.load(Ordering::Relaxed) as u64;
        if self.streams.is_empty() && !self.edges.iter().any(|e| e.preload) {
            // Nobody reads this one: keep what it has only while others do not need the room.
            if active != 0 {
                0
            } else if self.left.is_some_and(|at| at.elapsed() > GONE_AFTER) {
                // The player is gone: keep enough around where it stopped to come back to.
                limit.min(self.fresh_ahead())
            } else {
                limit
            }
        } else {
            limit / active.max(1)
        }
    }

    fn ahead_budget(&self, allowance: u64, piece_length: u64) -> (u64, u64) {
        let back = (allowance / 8).min(MAX_BACK);
        let ahead = allowance.saturating_sub(back + 2 * piece_length).max(URGENT_BYTES);
        (ahead, back)
    }

    /// How far past its readers to fetch. With a disk tier every verified piece goes there, so
    /// the window is what the disk allows and memory only holds what is being worked on. A
    /// torrent nobody is reading fills no more than memory.
    fn reach(&self, piece_length: u64) -> u64 {
        let (in_memory, _) = self.ahead_budget(self.allowance(), piece_length);
        if self.streams.is_empty() || !self.disk.on() {
            return in_memory;
        }
        let share = self.disk.share();
        // The rest is for what was just watched.
        in_memory.max(share.saturating_sub(share / 16 + 2 * piece_length))
    }

    /// Shortens a preload to what memory holds at once, the pieces of the file's end included.
    fn fit_preload(&mut self) {
        let Some(length) = self.store.as_ref().map(|s| s.info().piece_length as u64) else { return };
        let allowance = self.allowance();
        let mut preload = self.edges.iter_mut().filter(|e| e.preload);
        let Some(head) = preload.next() else { return };
        let tail: u64 = preload.map(|e| (e.to - 1) / length - e.from / length + 1).sum();
        let room = (allowance / length).saturating_sub(tail).max(1);
        head.to = head.to.min((head.from / length + room) * length);
    }

    pub(super) fn rebuild_wanted(&mut self) {
        if !std::mem::take(&mut self.wanted_stale) {
            return;
        }
        if !self.disk.on() {
            self.fit_preload();
        }
        let Some(store) = &self.store else { return };
        let info = store.info().clone();
        let done = |e: &Edge| (info.piece_of(e.from)..=info.piece_of(e.to - 1)).all(|p| store.has(p));
        let finished_preload = self.edges.iter().filter(|e| e.preload).all(done);
        self.edges.retain(|e| if e.preload { !finished_preload } else { !done(e) });

        let ahead = self.reach(info.piece_length as u64);
        let cursors = self.cursors();
        let mut edges: Vec<(u64, u64)> = self.edges.iter().map(|e| (e.from, e.to)).collect();
        // A response held back until its pieces pass still needs them, though its cursor is past.
        for stream in self.streams.values().filter(|s| s.confirm.is_some()) {
            edges.extend(stream.unverified.iter().map(|&p| {
                let start = p as u64 * info.piece_length as u64;
                (start, start + info.piece_size(p) as u64)
            }));
        }
        let mut wanted = picker::wanted(&info, &cursors, &edges, ahead, |p| store.missing(p));
        self.urgent = wanted
            .iter()
            .filter(|w| w.class == Class::Urgent)
            .map(|w| w.piece)
            .collect();
        wanted.retain(|w| store.missing(w.piece));
        self.wanted = wanted;
    }

    /// Resident pieces that may be dropped, best victim first. Each comes with the class of
    /// request that may push it out.
    fn eviction_order(&self) -> VecDeque<(u32, u8)> {
        let Some(store) = &self.store else { return VecDeque::new() };
        let info = store.info();
        let allowance = self.allowance();
        let (ahead, back) = self.ahead_budget(allowance, info.piece_length as u64);
        let cursors = self.cursors();
        let mut share = ahead / cursors.len().max(1) as u64;
        let piece_length = info.piece_length as u64;
        let on_disk_tier = self.disk.on();
        if on_disk_tier {
            // What is on disk can be read back. Memory is needed for the pieces on their way
            // there: holding on to all of it would slow the download to a trickle.
            share = share.min(2 * PREFETCH);
        }
        let waiting: HashSet<u32> = self
            .streams
            .values()
            .filter_map(|s| s.waiting.as_ref().map(|w| info.piece_of(w.0)))
            .collect();
        let edge_pieces: HashSet<u32> = self
            .edge_files
            .iter()
            .filter_map(|&f| info.files.get(f))
            .filter(|f| f.length >= INDEXED_FILE)
            .flat_map(|f| {
                [
                    info.piece_of(f.offset),
                    info.piece_of(f.offset + f.length - 1),
                ]
            })
            .collect();

        let mut order: Vec<(u8, u64, u32)> = Vec::new();
        for piece in store.resident() {
            if store.is_partial(piece) || store.is_verifying(piece) || waiting.contains(&piece) {
                continue;
            }
            let start = piece as u64 * piece_length;
            let end = start + info.piece_size(piece) as u64;
            // How this piece relates to the nearest cursor.
            let mut rank = 1u8;
            let mut distance = u64::MAX - store.used(piece);
            for c in &cursors {
                if end > c.position && start < c.position.saturating_add(share.max(URGENT_BYTES)) {
                    let d = start.saturating_sub(c.position);
                    if rank < 4 || d < distance {
                        rank = 4;
                        distance = d;
                    }
                } else if end <= c.position && c.position - end < back && rank < 3 {
                    rank = 3;
                    distance = c.position - end;
                }
            }
            if rank == 1 && cursors.iter().all(|c| end <= c.position) && !cursors.is_empty() {
                rank = 0;
                distance = cursors.iter().map(|c| c.position - end).min().unwrap_or(0);
            }
            // Read ahead onto disk and too far to be needed from memory soon: the farthest of
            // these make room first. One not yet written stays, which slows the download to
            // what the disk can take.
            if rank == 1 && on_disk_tier && cursors.iter().any(|c| start >= c.position) {
                if store.disk(piece) == Disk::Saved {
                    distance = cursors.iter().filter_map(|c| start.checked_sub(c.position)).min().unwrap_or(0);
                } else {
                    rank = 2;
                    distance = 0;
                }
            }
            if rank < 3 && edge_pieces.contains(&piece) {
                rank = 2;
                distance = 0;
            }
            if self.urgent.contains(&piece) {
                continue;
            }
            order.push((rank, distance, piece));
        }
        // Lowest rank first; within a rank the farthest goes first.
        order.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
        order.into_iter().map(|(rank, _, piece)| (piece, rank)).collect()
    }

    /// Brings the torrent back within its allowance, e.g. after a seek or when another torrent
    /// starts playing.
    pub(super) fn trim(&mut self) {
        self.rebuild_wanted();
        let allowance = self.allowance();
        let Some(store) = &mut self.store else { return };
        let over = |store: &Store| store.ram_bytes() > allowance;
        // Half-assembled pieces nobody wants any more cost memory and will not complete.
        let wanted: HashSet<u32> = self.wanted.iter().map(|w| w.piece).collect();
        // Readers were given parts of these: dropping one would leave what they got unchecked.
        let relied: HashSet<u32> = self.streams.values().flat_map(|s| s.unverified.iter().copied()).collect();
        let stale: Vec<u32> = store
            .resident()
            .filter(|&p| store.is_partial(p) && !wanted.contains(&p) && !relied.contains(&p))
            .collect();
        for piece in stale {
            self.drop_partial(piece);
        }
        if !self.store.as_ref().is_some_and(over) {
            return;
        }
        let order = self.eviction_order();
        let store = self.store.as_mut().expect("present");
        for (piece, _) in order {
            if !over(store) {
                break;
            }
            store.evict(piece);
        }
        // Still too much: give up partial pieces, the least important first.
        let partials: Vec<u32> = self
            .wanted
            .iter()
            .rev()
            .filter(|w| w.class != Class::Urgent)
            .map(|w| w.piece)
            .collect();
        for piece in partials {
            if !self.store.as_ref().is_some_and(over) {
                break;
            }
            self.drop_partial(piece);
        }
    }

    fn drop_partial(&mut self, piece: u32) {
        // Checked only if it is completed: see `trim`.
        if self.streams.values().any(|s| s.unverified.contains(&piece)) {
            return;
        }
        let Some(store) = &mut self.store else { return };
        if !store.is_partial(piece) {
            return;
        }
        store.evict(piece);
        self.requests.forget_piece(piece);
        for peer in self.peers.values_mut() {
            let dropped: Vec<BlockRequest> = peer.inflight.iter().map(|(r, _)| *r).filter(|r| r.index == piece).collect();
            peer.inflight.retain(|(r, _)| r.index != piece);
            for r in dropped {
                peer.cancel(r);
            }
        }
    }

    /// A player is stopped and the blocks it needs next sit with peers that have slowed down. A
    /// piece of many megabytes is full of such holes, and a fast peer would get to them only after
    /// the second of work it has queued: it drops that work and sends them first.
    fn rescue(&mut self, blocking: &HashMap<u32, u32>) {
        let now = Instant::now();
        if blocking.is_empty() || self.rescued.is_some_and(|at| now.duration_since(at) < RESCUE_EVERY) {
            return;
        }
        let Some(store) = &self.store else { return };
        let best = self.peers.values().filter(|p| !p.choking_us).map(|p| p.speed()).fold(0.0, f64::max);
        let mut orders: Vec<(PeerKey, u32, u32)> = Vec::new();
        for (&piece, &first) in blocking.iter().filter(|(&p, _)| store.is_partial(p)) {
            let window = first..store.blocks(piece).min(first + (RACE_BYTES / BLOCK as u64) as u32);
            let late: Vec<(u32, f64, Vec<PeerKey>)> = window
                .clone()
                .filter(|&b| !store.block_received(piece, b))
                .filter_map(|b| {
                    let holders = self.requests.holders(piece, b);
                    let request = store.request(piece, b);
                    let eta = holders
                        .iter()
                        .map(|h| self.peers.get(h).map_or(f64::INFINITY, |p| p.eta_of(&request)))
                        .fold(f64::INFINITY, f64::min);
                    (!holders.is_empty() && holders.len() < MAX_DUPLICATES && eta > LATE).then(|| (b, eta, holders.to_vec()))
                })
                .collect();
            if late.is_empty() {
                continue;
            }
            let needed = |r: &BlockRequest| r.index == piece && window.contains(&(r.begin / BLOCK));
            let mut rescuers: Vec<Rescuer> = self
                .peers
                .iter()
                .filter(|(&k, p)| {
                    p.connected() && p.has.get(piece) && !p.choking_us && p.speed() >= best / 4.0 && self.requests.may(piece, k)
                })
                .map(|(&key, p)| {
                    let pace = BLOCK as f64 / p.speed().max(16.0 * 1024.0);
                    let coming = (0.1 / pace) as usize;
                    let ahead = p.inflight.iter().enumerate().filter(|(i, (r, _))| *i < coming || needed(r)).count();
                    Rescuer { key, pace, ahead }
                })
                .collect();
            let given = picker::rescue(&late, &mut rescuers);
            let turned: HashSet<PeerKey> = given.iter().map(|g| g.0).collect();
            for key in turned {
                let peer = self.peers.get_mut(&key).expect("present");
                let coming = (0.1 * peer.speed() / BLOCK as f64) as usize;
                let (keep, dropped): (Vec<_>, Vec<_>) =
                    std::mem::take(&mut peer.inflight).into_iter().enumerate().partition(|(i, (r, _))| *i < coming || needed(r));
                peer.inflight = keep.into_iter().map(|(_, r)| r).collect();
                for (_, (r, _)) in dropped {
                    peer.cancel(r);
                    self.requests.remove(key, r.index, r.begin / BLOCK);
                }
            }
            orders.extend(given.into_iter().map(|(key, block)| (key, piece, block)));
        }
        if orders.is_empty() {
            return;
        }
        self.rescued = Some(now);
        for (key, piece, block) in orders {
            self.requests.add(piece, store.blocks(piece), block, key);
            self.peers.get_mut(&key).expect("present").send_request(store.request(piece, block), now);
        }
    }

    /// Hands out block requests to every peer with room in its queue.
    pub(super) fn schedule(&mut self) {
        if self.store.is_none() {
            return;
        }
        self.rebuild_wanted();
        if self.wanted.is_empty() {
            return;
        }
        // Pieces a player is stopped in, with the first block it needs.
        let blocking: HashMap<u32, u32> = {
            let info = self.store.as_ref().expect("checked above").info();
            let mut blocking = HashMap::new();
            for (absolute, _, _) in self.streams.values().filter_map(|s| s.waiting.as_ref()) {
                let block = ((absolute % info.piece_length as u64) / BLOCK as u64) as u32;
                let first = blocking.entry(info.piece_of(*absolute)).or_insert(block);
                *first = block.min(*first);
            }
            blocking
        };
        self.rescue(&blocking);
        let allowance = self.allowance();
        let limit = self.shared.config().cache_size;
        let others = self.shared.cache_used.load(Ordering::Relaxed).saturating_sub(self.counted_ram);
        // Ranking the cache for eviction is only worth it once it is nearly full.
        let store = self.store.as_ref().expect("checked above");
        let headroom = 8 * store.info().piece_length as u64;
        let full = store.ram_bytes() + headroom > allowance || others + store.ram_bytes() + headroom > limit;
        let mut victims = if full { self.eviction_order() } else { VecDeque::new() };

        let mut reserve = |store: &mut Store, want: Want| {
            let size = store.info().piece_size(want.piece) as u64;
            let top_rank = match want.class {
                Class::Urgent => 4,
                Class::Edge => 3,
                Class::Ahead => 1,
            };
            while store.ram_bytes() + size > allowance || others + store.ram_bytes() + size > limit {
                match victims.front() {
                    Some(&(victim, rank)) if rank <= top_rank => {
                        victims.pop_front();
                        store.evict(victim);
                    }
                    _ => break,
                }
            }
            // What a reader is about to need is fetched even when the cache is tiny.
            if want.class != Class::Urgent && store.ram_bytes() + size > allowance {
                return false;
            }
            store.open(want.piece);
            true
        };

        let best = self
            .peers
            .values()
            .filter(|p| !p.choking_us)
            .map(|p| p.speed())
            .fold(0.0, f64::max);
        let fast_exists = best > 64.0 * 1024.0;
        let download = &self.shared.download_limiter;
        let limited = download.limited();

        // Urgent blocks first, spread over everybody at once.
        let mut lanes: Vec<Lane> = self
            .peers
            .iter()
            .filter(|(_, p)| p.connected() && !p.has.is_empty())
            .map(|(&key, p)| Lane {
                key,
                has: &p.has,
                choked: p.choking_us,
                allowed_fast: &p.allowed_fast,
                slow: p.slow(best),
                queued: p.inflight.len(),
                depth: p.urgent_depth(),
                rate: p.speed(),
            })
            .collect();
        let covered: HashSet<u32> = self
            .wanted
            .iter()
            .take_while(|w| w.class == Class::Urgent)
            .map(|w| w.piece)
            .filter(|&piece| {
                lanes.iter().any(|l| !l.slow && l.has.get(piece) && (!l.choked || l.allowed_fast.contains(&piece)))
            })
            .collect();
        let store = self.store.as_mut().expect("checked above");
        let urgent = self
            .requests
            .assign_urgent(&mut lanes, &self.wanted, &blocking, store, fast_exists, &mut reserve);
        drop(lanes);
        let now = Instant::now();
        for (key, request) in urgent {
            if let Some(peer) = self.peers.get_mut(&key) {
                // Urgent requests are asked for even over the rate limit, but count against it.
                if limited {
                    download.spend(request.length as u64);
                }
                peer.send_request(request, now);
            }
        }

        let mut order: Vec<(PeerKey, f64)> = self
            .peers
            .iter()
            .filter(|(_, p)| p.connected() && !p.has.is_empty())
            .map(|(&k, p)| (k, p.speed()))
            .collect();
        order.sort_by(|a, b| b.1.total_cmp(&a.1));
        for (key, rate) in order {
            let peer = &self.peers[&key];
            let depth = peer.queue_depth();
            let free = depth.saturating_sub(peer.inflight.len());
            // Refill in batches: a message per freed slot would be all overhead.
            if free == 0 || (free < depth / 8 && !peer.inflight.is_empty()) {
                continue;
            }
            // While downloads are rate limited, ask only for what the limit allows.
            let free = download.take_up_to(free as u64, BLOCK as u64) as usize;
            let view = PeerView {
                key,
                has: &peer.has,
                choked: peer.choking_us,
                allowed_fast: &peer.allowed_fast,
                slow: peer.slow(best),
                eta: (peer.inflight.len() + 1) as f64 * BLOCK as f64 / rate.max(32.0 * 1024.0),
                blocking: &blocking,
                covered: &covered,
            };
            let peers = &self.peers;
            let store = self.store.as_mut().expect("checked above");
            let holder_eta = |holder: PeerKey, request: BlockRequest| {
                peers.get(&holder).map_or(f64::INFINITY, |p| p.eta_of(&request))
            };
            let requests = self
                .requests
                .assign(&view, &self.wanted, store, free, fast_exists, &mut reserve, holder_eta);
            let now = Instant::now();
            let peer = self.peers.get_mut(&key).expect("present");
            for request in requests {
                peer.send_request(request, now);
            }
        }
    }

    pub(super) fn on_block(&mut self, key: PeerKey, piece: u32, begin: u32, data: Bytes) {
        let Some(peer) = self.peers.get_mut(&key) else { return };
        if !peer.take_asked(piece, begin) {
            return;
        }
        peer.received(data.len() as u64);
        let source = peer.source;
        self.down.add(data.len() as u64);
        self.blocks_read += 1;
        self.needs_schedule = true;
        let Some(store) = &mut self.store else { return };
        match store.write_block(piece, begin, &data, source) {
            Written::Invalid => {
                self.requests.remove(key, piece, begin / BLOCK);
                return self.drop_peer(key);
            }
            Written::Unwanted => {}
            written => {
                self.downloaded += data.len() as u64;
                if self.shared.config().responsive {
                    self.wake_streams(piece);
                }
                if written == Written::Completed {
                    self.verify(piece);
                }
            }
        }
        // Tell the others we asked that they need not send it.
        let length = data.len() as u32;
        for other in self.requests.received(key, piece, begin / BLOCK) {
            if let Some(p) = self.peers.get_mut(&other) {
                let request = BlockRequest { index: piece, begin, length };
                if let Some(at) = p.inflight.iter().position(|(r, _)| *r == request) {
                    p.inflight.remove(at);
                    p.cancel(request);
                }
            }
        }
    }

    fn verify(&mut self, piece: u32) {
        let Some(store) = &mut self.store else { return };
        let expected = store.info().pieces[piece as usize];
        let Some(data) = store.take_for_verification(piece) else { return };
        let done = self.internal_tx.clone();
        tokio::task::spawn_blocking(move || {
            let ok = sha1_of(&data) == expected;
            let _ = done.send(Internal::Verified { piece, data, ok });
        });
    }

    pub(super) fn on_verified(&mut self, piece: u32, data: Vec<u8>, ok: bool) {
        let Some(store) = &mut self.store else { return };
        if ok {
            let data = Bytes::from(data);
            store.verification_passed(piece, data.clone());
            self.pieces_good += 1;
            self.requests.forget_piece(piece);
            self.settle_suspects(piece, &data);
            self.announce_piece(piece);
            self.save_to_disk(piece, data);
            self.wanted.retain(|w| w.piece != piece);
            for stream in self.streams.values_mut() {
                stream.unverified.retain(|&p| p != piece);
                if stream.unverified.is_empty() {
                    if let Some(reply) = stream.confirm.take() {
                        let _ = reply.send(Ok(()));
                    }
                }
            }
            self.wake_streams(piece);
        } else {
            let senders = store.verification_failed(piece);
            self.pieces_bad += 1;
            tracing::debug!(torrent = %self.hash, piece, "hash mismatch");
            self.requests.forget_piece(piece);
            self.blame(piece, &senders, &data);
            self.fail_readers_of(piece);
        }
        self.replan();
    }

    // ---- disk ----

    /// Looks for pieces left by an earlier run.
    fn scan_disk(&mut self) {
        let Some(store) = &self.store else { return };
        self.disk.scan(store.info().clone());
    }

    pub(super) fn on_disk_scanned(&mut self, pieces: Vec<u32>) {
        for piece in pieces {
            // Peers may have started on it meanwhile; the disk copy is the cheaper one.
            self.drop_partial(piece);
            if let Some(store) = &mut self.store {
                store.found_on_disk(piece);
            }
            self.wake_streams(piece);
        }
        self.replan();
    }

    /// Forgets disk copies that cannot be had: the tier was switched off, or the disk hangs.
    pub(super) fn check_disk(&mut self, now: Instant) {
        let (off, was_off) = self.disk.switched();
        // Files from before the disk cache was switched off still take up their room.
        if was_off && !off {
            self.scan_disk();
        }
        let mut lost = self.disk.overdue(now);
        if let Some(store) = &mut self.store {
            if off {
                lost.extend(store.saved());
            }
            if lost.is_empty() {
                return;
            }
            for &piece in &lost {
                store.set_disk(piece, Disk::None);
            }
            self.replan();
        }
    }

    /// Catches up with the disk: writes what was left out and gives up what is over the limit.
    pub(super) fn tend_disk(&mut self) {
        if !self.disk.on() {
            return;
        }
        self.shrink_disk(0);
        self.save_pending();
    }

    fn save_to_disk(&mut self, piece: u32, data: Bytes) {
        if !self.disk.on() {
            return;
        }
        self.shrink_disk(data.len() as u64);
        // If the disk is behind, this piece stays in memory only.
        self.disk.write(piece, data);
    }

    pub(super) fn on_disk_written(&mut self, piece: u32, ok: bool) {
        if !self.disk.written(piece, ok) {
            return;
        }
        // The write may land late: the piece has left memory since and is being fetched again.
        // The disk copy saves that, unless a reader was handed parts which only this can check.
        let relied = self.streams.values().any(|s| s.unverified.contains(&piece));
        if let Some(store) = &mut self.store {
            if !(relied && store.is_partial(piece)) {
                self.drop_partial(piece);
                if let Some(store) = &mut self.store {
                    store.set_disk(piece, Disk::Saved);
                }
                self.wake_streams(piece);
                self.wanted_stale = true;
                self.needs_schedule = true;
            }
        }
        self.save_pending();
    }

    /// Writes the pieces the disk had no room for when they arrived, the next to be played first.
    fn save_pending(&mut self) {
        if !self.disk.on() {
            return;
        }
        let Some(store) = &self.store else { return };
        let piece_length = store.info().piece_length as u64;
        let cursors = self.cursors();
        let mut pending: Vec<(u64, u32)> = store
            .resident()
            .filter(|&p| store.disk(p) == Disk::None && store.get(p).is_some() && !self.disk.writing(p))
            .map(|p| {
                let start = p as u64 * piece_length;
                let distance = cursors.iter().map(|c| start.wrapping_sub(c.position)).min();
                (distance.unwrap_or(start), p)
            })
            .collect();
        pending.sort_unstable();
        let limit = self.disk_limit();
        for (distance, piece) in pending {
            let Some(store) = &self.store else { return };
            // What a reader is coming to may push older data out. Anything else only fills room
            // that is free, or it would be written back as soon as it had been given up.
            let coming = !cursors.is_empty() && distance < limit;
            let after = store.disk_bytes() + (self.disk.writes_under_way() as u64 + 1) * piece_length;
            if !coming && after > limit {
                continue;
            }
            let Some(data) = store.get(piece).cloned() else { continue };
            self.save_to_disk(piece, data);
            if !self.disk.writing(piece) {
                break;
            }
        }
    }

    fn disk_limit(&self) -> u64 {
        self.disk.limit(self.counted_active || !self.streams.is_empty())
    }

    /// Makes room on disk for `incoming` more bytes.
    fn shrink_disk(&mut self, incoming: u64) {
        let limit = self.disk_limit();
        let Some(length) = self.store.as_ref().map(|s| s.info().piece_length as u64) else { return };
        // What the readers are coming to is not what has to go.
        let cursors = self.cursors();
        let reach = self.reach(length) / cursors.len().max(1) as u64;
        let urgent = &self.urgent;
        let keep = |piece: u32| {
            let start = piece as u64 * length;
            urgent.contains(&piece)
                || cursors.iter().any(|c| start + length > c.position && start < c.position.saturating_add(reach))
        };
        let Some(store) = &mut self.store else { return };
        self.disk.shrink(store, incoming, limit, keep);
    }

    fn load_from_disk(&mut self, piece: u32) {
        let Some(store) = &mut self.store else { return };
        if store.disk(piece) == Disk::None || store.get(piece).is_some() || self.disk.reading(piece) {
            return;
        }
        if !self.disk.read(piece, store.info().pieces[piece as usize]) {
            // No disk to read from: fetch it from peers.
            store.set_disk(piece, Disk::None);
            self.replan();
        }
    }

    pub(super) fn on_disk_loaded(&mut self, piece: u32, data: Option<Vec<u8>>) {
        if !self.disk.loaded(piece) {
            return;
        }
        let allowance = self.allowance();
        match data {
            Some(data) => {
                let Some(store) = &mut self.store else { return };
                store.loaded(piece, data.into());
                if store.ram_bytes() > allowance {
                    for (victim, _) in self.eviction_order() {
                        let store = self.store.as_mut().expect("present");
                        if store.ram_bytes() <= allowance {
                            break;
                        }
                        if victim != piece {
                            store.evict(victim);
                        }
                    }
                }
                self.wake_streams(piece);
            }
            None => {
                if let Some(store) = &mut self.store {
                    store.set_disk(piece, Disk::None);
                }
                self.replan();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bencode::{self, Value};
    use crate::session::{Config, Session};
    use crate::torrent::Source;
    use std::path::PathBuf;

    const MB: u64 = 1 << 20;

    fn content(i: u32, len: usize) -> Vec<u8> {
        vec![i as u8 + 1; len]
    }

    fn info(count: u32, piece: u32, private: bool) -> Arc<Info> {
        let hashes: Vec<u8> = (0..count).flat_map(|i| sha1_of(&content(i, piece as usize))).collect();
        let raw = bencode::dict([
            ("length", Value::Int(count as i64 * piece as i64)),
            ("name", bencode::bytes(b"film.mkv")),
            ("piece length", Value::Int(piece as i64)),
            ("pieces", bencode::bytes(&hashes)),
            ("private", Value::Int(private as i64)),
        ]);
        Info::parse(raw.encode().into(), None).unwrap()
    }

    /// A torrent driven by hand, with no network around it.
    struct Bench {
        _session: Arc<Session>,
        torrent: Torrent,
        dir: PathBuf,
    }

    impl Drop for Bench {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    async fn bench(tag: &str, count: u32, piece: u32, ram: u64, disk: u64) -> Bench {
        bench_of(info(count, piece, false), tag, ram, disk).await
    }

    async fn bench_of(info: Arc<Info>, tag: &str, ram: u64, disk: u64) -> Bench {
        let dir = std::env::temp_dir().join(format!("zlyva-pieces-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let session = Session::start(Config {
            cache_size: ram,
            disk_cache_size: disk,
            cache_dir: Some(dir.clone()),
            dht: false,
            utp: false,
            default_trackers: Vec::new(),
            ..Config::default()
        })
        .await
        .unwrap();
        let (_, commands) = tokio::sync::mpsc::unbounded_channel();
        let (info_tx, _) = tokio::sync::watch::channel(None);
        let source = Source { info_hash: info.info_hash, info: Some(info), ..Source::default() };
        let torrent = Torrent::new(source, session.shared.clone(), commands, info_tx);
        let mut bench = Bench { _session: session, torrent, dir };
        bench.drive(Duration::from_millis(200)).await;
        bench
    }

    impl Bench {
        /// As if a peer had sent all of it.
        fn arrive(&mut self, piece: u32) {
            let store = self.torrent.store.as_mut().unwrap();
            let data = content(piece, store.info().piece_size(piece) as usize);
            store.open(piece);
            for (block, chunk) in data.chunks(BLOCK as usize).enumerate() {
                store.write_block(piece, block as u32 * BLOCK, chunk, 0);
            }
            let whole = store.take_for_verification(piece).unwrap();
            self.torrent.on_verified(piece, whole, true);
        }

        async fn drive(&mut self, time: Duration) {
            let end = Instant::now() + time;
            while Instant::now() < end {
                self.torrent.on_tick();
                self.torrent.schedule();
                self.torrent.account();
                while let Ok(Some(event)) =
                    tokio::time::timeout(Duration::from_millis(50), self.torrent.internal.recv()).await
                {
                    self.torrent.on_internal(event);
                }
            }
        }

        /// Keeps the disk busy until the sender is used.
        fn stall_disk(&self) -> std::sync::mpsc::Sender<()> {
            let (release, stalled) = std::sync::mpsc::channel::<()>();
            self.torrent.shared.disk.queue(move || {
                let _ = stalled.recv_timeout(Duration::from_secs(30));
            });
            release
        }

        fn start_reading(&mut self) -> oneshot::Receiver<Result<Bytes, ReadError>> {
            self.torrent.open_stream(0, 1).unwrap();
            let (reply, answer) = oneshot::channel();
            self.torrent.read(1, 0, 1000, reply);
            answer
        }
    }

    #[tokio::test]
    async fn pieces_the_disk_had_no_room_for_are_written_later() {
        let mut bench = bench("retry", 100, 2 << 20, 96 * MB, 400 * MB).await;
        let release = bench.stall_disk();
        let _answer = bench.start_reading();
        for piece in 30..70 {
            bench.arrive(piece);
        }
        release.send(()).unwrap();
        bench.drive(Duration::from_secs(3)).await;
        let store = bench.torrent.store.as_ref().unwrap();
        let unsaved: Vec<u32> = store.resident().filter(|&p| store.disk(p) == Disk::None).collect();
        assert!(unsaved.is_empty(), "never written: {unsaved:?}");
    }

    #[tokio::test]
    async fn a_write_that_lands_late_answers_the_waiting_reader() {
        let mut bench = bench("late", 8, 32768, 64 * MB, 64 * MB).await;
        let release = bench.stall_disk();
        bench.arrive(0);
        bench.torrent.store.as_mut().unwrap().evict(0);
        let mut answer = bench.start_reading();
        bench.torrent.store.as_mut().unwrap().open(0);
        bench.drive(Duration::from_millis(200)).await;
        release.send(()).unwrap();
        bench.drive(Duration::from_secs(2)).await;
        assert!(answer.try_recv().is_ok(), "still waiting although the piece is on disk");
    }

    #[tokio::test]
    async fn reading_back_does_not_wait_behind_writes() {
        let mut bench = bench("reads", 64, 1 << 20, 64 * MB, 64 * MB).await;
        for piece in 0..12 {
            bench.arrive(piece);
        }
        bench.drive(Duration::from_millis(500)).await;
        for piece in 0..12 {
            bench.torrent.store.as_mut().unwrap().evict(piece);
        }
        // The writer is stuck with work still ahead of it.
        let release = bench.stall_disk();
        let mut answer = bench.start_reading();
        bench.drive(Duration::from_millis(500)).await;
        assert!(answer.try_recv().is_ok(), "the read sat behind the write queue");
        let store = bench.torrent.store.as_ref().unwrap();
        let ahead: Vec<u32> = (0..12).filter(|&p| store.get(p).is_some()).collect();
        assert!(ahead.len() >= 8, "only {ahead:?} were read back ahead of the player");
        drop(release);
    }

    #[tokio::test]
    async fn memory_leaves_room_for_what_is_on_its_way_to_disk() {
        let mut bench = bench("room", 200, 1 << 20, 64 * MB, 400 * MB).await;
        let _answer = bench.start_reading();
        for piece in 0..50 {
            bench.arrive(piece);
            bench.drive(Duration::from_millis(10)).await;
        }
        bench.drive(Duration::from_secs(1)).await;
        // What a download further ahead may push out of memory, having it on disk.
        let free = bench.torrent.eviction_order().iter().filter(|&&(_, rank)| rank <= 1).count();
        assert!(free >= 24, "only {free} MB of 64 can make room for the download");
    }

    #[tokio::test]
    async fn files_on_disk_are_counted_again_when_the_disk_cache_comes_back_on() {
        let mut bench = bench("again", 16, 1 << 20, 64 * MB, 64 * MB).await;
        for piece in 0..4 {
            bench.arrive(piece);
        }
        bench.drive(Duration::from_millis(500)).await;
        let on = (*bench._session.config()).clone();
        bench._session.set_config(Config { cache_dir: None, ..on.clone() });
        bench.drive(Duration::from_millis(1500)).await;
        for piece in 0..4 {
            bench.torrent.store.as_mut().unwrap().evict(piece);
        }
        bench._session.set_config(on);
        bench.drive(Duration::from_millis(1500)).await;
        assert_eq!(bench.torrent.store.as_ref().unwrap().disk_bytes(), 4 * MB);
    }

    #[tokio::test]
    async fn files_that_are_not_pieces_are_left_alone() {
        let film = info(4, 1 << 20, false);
        let hash = film.info_hash.to_string();
        let dir = std::env::temp_dir().join(format!("zlyva-pieces-foreign-{}", std::process::id()));
        let folder = dir.join(&hash);
        let mine = folder.join("notes.txt");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(&mine, "mine").unwrap();
        std::fs::write(folder.join("2"), "short").unwrap();
        let session = Session::start(Config {
            cache_size: 64 * MB,
            disk_cache_size: 64 * MB,
            cache_dir: Some(dir.clone()),
            dht: false,
            utp: false,
            default_trackers: Vec::new(),
            ..Config::default()
        })
        .await
        .unwrap();
        let (_, commands) = tokio::sync::mpsc::unbounded_channel();
        let (info_tx, _) = tokio::sync::watch::channel(None);
        let source = Source { info_hash: film.info_hash, info: Some(film.clone()), ..Source::default() };
        let _torrent = Torrent::new(source, session.shared.clone(), commands, info_tx);
        tokio::time::sleep(Duration::from_millis(200)).await;
        // Starting the torrent reads the folder; a damaged piece goes, the rest stays.
        assert!(mine.exists(), "starting removed it");
        assert!(!folder.join("2").exists());
        session.remove(film.info_hash, true).await;
        assert!(mine.exists(), "removing the torrent removed it");
        let _ = std::fs::remove_dir_all(&dir);
    }

    impl Bench {
        /// A player takes these pieces one after another, each as it arrives.
        fn watch(&mut self, id: u64, pieces: std::ops::Range<u64>) {
            for piece in pieces {
                self.arrive(piece as u32);
                let (reply, _answer) = oneshot::channel();
                self.torrent.read(id, piece * MB, MB as usize, reply);
            }
        }

        fn jump(&mut self, id: u64, piece: u64) {
            self.torrent.open_stream(0, id).unwrap();
            let (reply, _answer) = oneshot::channel();
            self.torrent.read(id, piece * MB, MB as usize, reply);
        }

        /// As if the reader had been at it for a minute.
        fn stayed(&mut self, id: u64) {
            self.torrent.streams.get_mut(&id).unwrap().run_began -= Duration::from_secs(60);
        }

        /// The last piece that would be fetched ahead of the readers.
        fn furthest(&mut self) -> u64 {
            self.torrent.wanted_stale = true;
            self.torrent.rebuild_wanted();
            let ahead = self.torrent.wanted.iter().filter(|w| w.class != Class::Edge);
            ahead.map(|w| w.piece as u64).max().unwrap_or(0)
        }
    }

    #[tokio::test]
    async fn read_ahead_is_short_until_a_player_stays_somewhere() {
        let mut bench = bench("stays", 200, 1 << 20, 128 * MB, 0).await;
        bench.jump(1, 50);
        assert!(bench.furthest() < 70, "a fresh position fetches to piece {}", bench.furthest());
        bench.stayed(1);
        assert!(bench.furthest() > 100, "a paused player gets only to piece {}", bench.furthest());
    }

    #[tokio::test]
    async fn a_player_asking_in_chunks_keeps_its_read_ahead() {
        let mut bench = bench("chunks", 200, 1 << 20, 128 * MB, 0).await;
        bench.jump(1, 50);
        bench.watch(1, 50..62);
        bench.stayed(1);
        bench.torrent.close_stream(1);
        bench.jump(2, 62);
        assert!(bench.furthest() > 100, "the next chunk starts over: {}", bench.furthest());
    }

    #[tokio::test]
    async fn only_a_little_is_fetched_after_the_player_leaves() {
        let mut bench = bench("left", 200, 1 << 20, 128 * MB, 0).await;
        bench.jump(1, 50);
        bench.watch(1, 50..70);
        bench.stayed(1);
        bench.torrent.close_stream(1);
        assert!(bench.furthest() < 90, "nobody watches, yet piece {} is wanted", bench.furthest());
    }

    #[tokio::test]
    async fn a_preload_asked_for_after_the_player_left_is_not_thrown_away() {
        let mut bench = bench("again", 200, 1 << 20, 128 * MB, 0).await;
        bench.jump(1, 100);
        bench.watch(1, 100..140);
        bench.torrent.close_stream(1);
        bench.torrent.left = Some(Instant::now() - Duration::from_secs(60));
        bench.torrent.preload(0, 4 * MB);
        for piece in [0, 1, 2, 3, 199] {
            bench.arrive(piece);
        }
        bench.torrent.wanted_stale = true;
        bench.torrent.trim();
        let store = bench.torrent.store.as_ref().unwrap();
        assert!((0..4).all(|p| store.get(p).is_some()), "the preload was dropped as soon as it was done");
    }

    #[tokio::test]
    async fn memory_is_given_back_a_while_after_the_player_left() {
        let mut bench = bench("back", 200, 1 << 20, 128 * MB, 0).await;
        bench.jump(1, 0);
        bench.watch(1, 0..60);
        bench.torrent.close_stream(1);
        let held = |b: &Bench| b.torrent.store.as_ref().unwrap().ram_bytes();
        bench.torrent.trim();
        assert!(held(&bench) >= 60 * MB, "a player that reconnects at once finds it all");
        bench.torrent.left = Some(Instant::now() - Duration::from_secs(60));
        bench.torrent.trim();
        assert!(held(&bench) <= 16 * MB, "{} MB still held", held(&bench) / MB);
        let store = bench.torrent.store.as_ref().unwrap();
        assert!(store.get(59).is_some(), "where the player stopped is kept");
    }

    #[tokio::test]
    async fn a_preload_never_asks_for_more_than_memory_holds() {
        // With no disk to take the rest, pieces pushed out would be fetched again and again.
        for (piece, ram) in [(4 << 20, 64 * MB), (16 << 20, 64 * MB), (4 << 20, 32 * MB)] {
            let mut bench = bench("preload", 40, piece, ram, 0).await;
            bench.torrent.preload(0, 64 * MB);
            bench.torrent.trim();
            let (size, _) = bench.torrent.preload_progress();
            assert!(size > 0 && size <= ram, "{} MB wanted at once in {} MB", size / MB, ram / MB);
        }
        // A disk takes what memory cannot.
        let mut bench = bench("preload-disk", 40, 4 << 20, 32 * MB, 400 * MB).await;
        bench.torrent.preload(0, 64 * MB);
        bench.torrent.trim();
        assert!(bench.torrent.preload_progress().0 > 64 * MB);
    }

    #[tokio::test]
    async fn a_private_torrent_takes_no_address_found_openly() {
        let mut bench = bench_of(info(4, 1 << 20, true), "private", 64 * MB, 64 * MB).await;
        let found: std::net::SocketAddr = "10.1.2.3:6881".parse().unwrap();
        // An answer that was already on its way when the open sources were cut off.
        bench.torrent.add_addresses(vec![found], true);
        assert!(!bench.torrent.addresses.contains(found));
        bench.torrent.add_addresses(vec![found], false);
        assert!(bench.torrent.addresses.contains(found));
    }

    #[tokio::test]
    async fn idle_torrents_give_their_disk_space_to_the_one_being_watched() {
        let mut bench = bench("budget", 64, 1 << 20, 64 * MB, 32 * MB).await;
        // Another torrent filled the rest of the allowance.
        bench.torrent.shared.disk_used.fetch_add(30 * MB, Ordering::Relaxed);
        for piece in 0..16 {
            bench.arrive(piece);
            bench.drive(Duration::from_millis(30)).await;
        }
        bench.drive(Duration::from_millis(600)).await;
        let held = bench.torrent.store.as_ref().unwrap().disk_bytes();
        assert!(held <= 2 * MB, "{} MB held by a torrent nobody watches", held / MB);
    }
}
