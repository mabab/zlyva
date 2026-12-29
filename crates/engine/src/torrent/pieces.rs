//! Streams, the wanted list, the cache budget and the disk tier.

use super::{Edge, Internal, ReadError, Stream, Torrent};
use crate::metainfo::Info;
use crate::picker::{self, Class, Lane, PeerKey, PeerView, Want, TAIL_BYTES, URGENT_BYTES};
use crate::store::{Disk, Store, Written};
use crate::wire::{BlockRequest, BLOCK};
use bytes::Bytes;
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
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
/// A piece not read back from disk in this time is fetched from peers instead.
const DISK_PATIENCE: Duration = Duration::from_secs(5);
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
        self.streams.insert(
            id,
            Stream {
                file,
                position: from,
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
            self.wake_candidates();
        }
        // A new position is only known at the first read; do not fetch from the start before.
        Ok(to - from)
    }

    pub(super) fn close_stream(&mut self, id: u64) {
        let Some(stream) = self.streams.remove(&id) else { return };
        if self.streams.is_empty() && stream.position < stream.end {
            self.ghost = Some((stream.position, stream.end));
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
        let stream = self.streams.get_mut(&id).expect("checked above");
        let old = stream.position;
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
            if active == 0 {
                limit
            } else {
                0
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

    /// This torrent's part of the disk tier.
    fn disk_share(&self) -> u64 {
        self.shared.config().disk_cache_size / (self.shared.active.load(Ordering::Relaxed) as u64).max(1)
    }

    /// How far past its readers to fetch. With a disk tier every verified piece goes there, so
    /// the window is what the disk allows and memory only holds what is being worked on. A
    /// torrent nobody is reading fills no more than memory.
    fn reach(&self, piece_length: u64) -> u64 {
        let (in_memory, _) = self.ahead_budget(self.allowance(), piece_length);
        if self.streams.is_empty() || self.disk_dir().is_none() {
            return in_memory;
        }
        let share = self.disk_share();
        // The rest is for what was just watched.
        in_memory.max(share.saturating_sub(share / 16 + 2 * piece_length))
    }

    pub(super) fn rebuild_wanted(&mut self) {
        if !std::mem::take(&mut self.wanted_stale) {
            return;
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
        let on_disk_tier = self.disk_dir().is_some();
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

    /// Hands out block requests to every peer with room in its queue.
    pub(super) fn schedule(&mut self) {
        if self.store.is_none() {
            return;
        }
        self.rebuild_wanted();
        if self.wanted.is_empty() {
            return;
        }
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

    // ---- disk tier ----

    fn disk_dir(&self) -> Option<PathBuf> {
        let config = self.shared.config();
        if config.disk_cache_size == 0 || self.disk_broken {
            return None;
        }
        config.cache_dir.as_ref().map(|d| d.join(self.hash.to_string()))
    }

    /// Looks for pieces left by an earlier run. Names are piece numbers: nothing from the
    /// torrent ever becomes a path.
    fn scan_disk(&mut self) {
        let Some(dir) = self.disk_dir() else { return };
        let Some(store) = &self.store else { return };
        let info = store.info().clone();
        let done = self.internal_tx.clone();
        self.shared.disk.submit(0, move || {
            let Ok(entries) = std::fs::read_dir(&dir) else { return };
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
        let off = self.shared.config().cache_dir.is_none();
        // Files from before the disk cache was switched off still take up their room.
        if std::mem::replace(&mut self.disk_off, off) && !off {
            self.scan_disk();
        }
        let mut lost: Vec<u32> = self
            .loading
            .iter()
            .filter(|(_, &since)| now.duration_since(since) > DISK_PATIENCE)
            .map(|(&p, _)| p)
            .collect();
        for piece in &lost {
            self.loading.remove(piece);
        }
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
        if self.disk_dir().is_none() {
            return;
        }
        self.shrink_disk(0);
        self.save_pending();
    }

    fn save_to_disk(&mut self, piece: u32, data: Bytes) {
        let Some(dir) = self.disk_dir() else { return };
        self.shrink_disk(data.len() as u64);
        if !self.writing.insert(piece) {
            return;
        }
        let done = self.internal_tx.clone();
        let queued = self.shared.disk.submit(data.len(), move || {
            let write = || {
                std::fs::create_dir_all(&dir)?;
                let temporary = dir.join(format!("{piece}.part"));
                std::fs::write(&temporary, &data)?;
                std::fs::rename(&temporary, dir.join(piece.to_string()))
            };
            let result: std::io::Result<()> = write();
            if let Err(e) = &result {
                tracing::debug!(error = %e, "disk cache write failed");
            }
            let _ = done.send(Internal::DiskWritten { piece, ok: result.is_ok() });
        });
        if !queued {
            // The disk is behind: this piece stays in memory only.
            self.writing.remove(&piece);
        }
    }

    pub(super) fn on_disk_written(&mut self, piece: u32, ok: bool) {
        self.writing.remove(&piece);
        if !ok {
            if !self.disk_broken {
                self.disk_broken = true;
                tracing::warn!(torrent = %self.hash, "disk cache is not writable, continuing in memory only");
            }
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
        if self.disk_dir().is_none() {
            return;
        }
        let Some(store) = &self.store else { return };
        let piece_length = store.info().piece_length as u64;
        let cursors = self.cursors();
        let mut pending: Vec<(u64, u32)> = store
            .resident()
            .filter(|&p| store.disk(p) == Disk::None && store.get(p).is_some() && !self.writing.contains(&p))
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
            let after = store.disk_bytes() + (self.writing.len() as u64 + 1) * piece_length;
            if !coming && after > limit {
                continue;
            }
            let Some(data) = store.get(piece).cloned() else { continue };
            self.save_to_disk(piece, data);
            if !self.writing.contains(&piece) {
                break;
            }
        }
    }

    /// What this torrent may keep on disk. One that nobody reads keeps only what the others
    /// leave of the allowance.
    fn disk_limit(&self) -> u64 {
        if self.counted_active || !self.streams.is_empty() {
            return self.disk_share();
        }
        let others = self.shared.disk_used.load(Ordering::Relaxed).saturating_sub(self.counted_disk);
        self.shared.config().disk_cache_size.saturating_sub(others)
    }

    /// Deletes the oldest pieces on disk so that `incoming` more bytes fit.
    fn shrink_disk(&mut self, incoming: u64) {
        let limit = self.disk_limit();
        let Some(dir) = self.disk_dir() else { return };
        let Some(length) = self.store.as_ref().map(|s| s.info().piece_length as u64) else { return };
        // What the readers are coming to is not what has to go.
        let cursors = self.cursors();
        let reach = self.reach(length) / cursors.len().max(1) as u64;
        let coming = |piece: u32| {
            let start = piece as u64 * length;
            cursors.iter().any(|c| start + length > c.position && start < c.position.saturating_add(reach))
        };
        let Some(store) = &mut self.store else { return };
        if store.disk_bytes() + incoming <= limit {
            return;
        }
        let mut saved: Vec<(u64, u32)> = store
            .saved()
            .filter(|&p| !coming(p) && !self.urgent.contains(&p))
            .map(|p| (store.used(p), p))
            .collect();
        saved.sort_unstable();
        let mut removed = Vec::new();
        for (_, piece) in saved {
            // Free a few extra so this scan is not repeated for every piece.
            if store.disk_bytes() + incoming <= limit - limit / 32 {
                break;
            }
            store.set_disk(piece, Disk::None);
            removed.push(dir.join(piece.to_string()));
        }
        self.shared.disk.queue(move || {
            for path in removed {
                let _ = std::fs::remove_file(path);
            }
        });
    }

    fn load_from_disk(&mut self, piece: u32) {
        // A disk that could not be written to may still be readable.
        let config = self.shared.config();
        let dir = config.cache_dir.as_ref().map(|d| d.join(self.hash.to_string()));
        let Some(store) = &mut self.store else { return };
        if store.disk(piece) == Disk::None || store.get(piece).is_some() || self.loading.contains_key(&piece) {
            return;
        }
        let expected = store.info().pieces[piece as usize];
        let done = self.internal_tx.clone();
        let queued = dir.is_some_and(|dir| {
            self.shared.disk.read(move || {
                let data = std::fs::read(dir.join(piece.to_string()))
                    .ok()
                    .filter(|d| sha1_of(d) == expected);
                let _ = done.send(Internal::DiskLoaded { piece, data });
            })
        });
        if queued {
            self.loading.insert(piece, Instant::now());
        } else {
            // No disk to read from: fetch it from peers.
            store.set_disk(piece, Disk::None);
            self.replan();
        }
    }

    pub(super) fn on_disk_loaded(&mut self, piece: u32, data: Option<Vec<u8>>) {
        if self.loading.remove(&piece).is_none() {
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

    #[tokio::test]
    async fn a_private_torrent_takes_no_address_found_openly() {
        let mut bench = bench_of(info(4, 1 << 20, true), "private", 64 * MB, 64 * MB).await;
        let found: std::net::SocketAddr = "10.1.2.3:6881".parse().unwrap();
        // An answer that was already on its way when the open sources were cut off.
        bench.torrent.add_candidates(vec![found], true);
        assert!(!bench.torrent.candidates.contains_key(&found));
        bench.torrent.add_candidates(vec![found], false);
        assert!(bench.torrent.candidates.contains_key(&found));
    }

    #[tokio::test]
    async fn open_sources_cannot_point_us_at_system_services() {
        let mut bench = bench("ports", 4, 1 << 20, 64 * MB, 64 * MB).await;
        let addr = |a: &str| a.parse::<std::net::SocketAddr>().unwrap();
        let bad = [addr("10.1.2.3:22"), addr("127.0.0.1:631"), addr("169.254.169.254:6881")];
        bench.torrent.add_candidates(bad.to_vec(), true);
        assert!(bench.torrent.candidates.is_empty(), "{:?}", bench.torrent.candidates.keys());
        bench.torrent.add_candidates(vec![addr("10.1.2.3:6881")], true);
        assert_eq!(bench.torrent.candidates.len(), 1);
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
