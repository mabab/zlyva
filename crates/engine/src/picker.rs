//! Which block to ask from which peer. This decides how long a seek takes.
//!
//! Every open stream is a cursor. Cursors turn into an ordered list of wanted pieces
//! ([`wanted`]); [`Requests::assign`] hands their blocks to a peer with free queue slots, and
//! asks for an urgent block a second time when its holder would deliver it too late.

use crate::metainfo::Info;
use crate::store::Store;
use crate::wire::BlockRequest;
use std::collections::{HashMap, HashSet};

pub type PeerKey = u64;

/// Bytes after a cursor that must arrive as soon as possible.
pub const URGENT_BYTES: u64 = 4 << 20;
/// Tail of a video file fetched early: players read the container index there first.
pub const TAIL_BYTES: u64 = 1 << 20;
/// Most peers one block is asked from.
pub const MAX_DUPLICATES: usize = 3;
/// How much past the point where a player is stopped is raced before anything else is asked for.
pub const RACE_BYTES: u64 = 2 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Class {
    /// A stream is about to need it.
    Urgent,
    /// Head or tail of a file that was just opened.
    Edge,
    /// Read-ahead.
    Ahead,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Want {
    pub piece: u32,
    pub class: Class,
}

/// A position in the torrent's byte stream that data flows from.
#[derive(Debug, Clone, Copy)]
pub struct Cursor {
    pub position: u64,
    /// End of the file being read (exclusive).
    pub end: u64,
    /// False once its stream has closed: it then only keeps read-ahead going.
    pub live: bool,
    /// How many bytes past the position are worth fetching.
    pub window: u64,
}

/// Read-ahead entries listed at once: enough to fill every queue, few enough to rebuild often.
fn ahead_limit(piece_length: u64) -> usize {
    ((256 << 20) / piece_length).clamp(256, 4096) as usize
}

/// Wanted pieces, most wanted first. `ahead_bytes` is the memory available for read-ahead,
/// shared by the cursors. `edges` are byte ranges to fetch early. Urgent pieces are all
/// listed, held or not (they must not be evicted); of the rest only those still `missing`.
pub fn wanted(
    info: &Info,
    cursors: &[Cursor],
    edges: &[(u64, u64)],
    ahead_bytes: u64,
    missing: impl Fn(u32) -> bool,
) -> Vec<Want> {
    let piece_len = info.piece_length as u64;
    let mut urgent: Vec<Vec<u32>> = Vec::new();
    let mut ahead: Vec<Vec<u32>> = Vec::new();
    let share = ahead_bytes / cursors.len().max(1) as u64;
    // Urgent pieces cannot be evicted, so many readers share what may be tied up like that.
    let urgent_bytes = (ahead_bytes / 2 / cursors.len().max(1) as u64).clamp(piece_len.min(URGENT_BYTES), URGENT_BYTES);
    for c in cursors {
        if c.position >= c.end {
            continue;
        }
        let first = info.piece_of(c.position);
        let urgent_end = (c.position + urgent_bytes).min(c.end);
        // At least one piece beyond the current one, so a reader never waits at a boundary.
        let urgent_last = info
            .piece_of(urgent_end - 1)
            .max(info.piece_of((c.position + piece_len).min(c.end - 1)));
        let ahead_end = c.position.saturating_add(share.min(c.window)).min(c.end);
        let ahead_last = info.piece_of(ahead_end.max(c.position + 1) - 1);
        if c.live {
            urgent.push((first..=urgent_last).collect());
        } else {
            ahead.push((first..=urgent_last).collect());
        }
        ahead.push((urgent_last + 1..=ahead_last).collect());
    }

    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let interleave = |lists: &[Vec<u32>], class: Class, out: &mut Vec<Want>, seen: &mut HashSet<u32>| {
        let longest = lists.iter().map(Vec::len).max().unwrap_or(0);
        let mut left = if class == Class::Ahead { ahead_limit(piece_len) } else { usize::MAX };
        for k in 0..longest {
            for list in lists {
                if let Some(&piece) = list.get(k) {
                    if (class == Class::Urgent || missing(piece)) && seen.insert(piece) {
                        out.push(Want { piece, class });
                        left -= 1;
                        if left == 0 {
                            return;
                        }
                    }
                }
            }
        }
    };
    interleave(&urgent, Class::Urgent, &mut out, &mut seen);
    for &(from, to) in edges {
        if from < to {
            for piece in info.piece_of(from)..=info.piece_of(to - 1) {
                if missing(piece) && seen.insert(piece) {
                    out.push(Want { piece, class: Class::Edge });
                }
            }
        }
    }
    interleave(&ahead, Class::Ahead, &mut out, &mut seen);
    out
}

/// A peer's set of pieces.
#[derive(Debug, Clone, Default)]
pub struct Bitfield {
    words: Vec<u64>,
    len: u32,
    count: u32,
}

impl Bitfield {
    pub fn new(len: u32) -> Bitfield {
        Bitfield { words: vec![0; len.div_ceil(64) as usize], len, count: 0 }
    }

    /// From the wire form (most significant bit first).
    pub fn from_wire(bytes: &[u8], len: u32) -> Option<Bitfield> {
        if bytes.len() != len.div_ceil(8) as usize {
            return None;
        }
        let mut out = Bitfield::new(len);
        for i in 0..len {
            if bytes[(i / 8) as usize] & (0x80 >> (i % 8)) != 0 {
                out.set(i);
            }
        }
        Some(out)
    }

    pub fn full(len: u32) -> Bitfield {
        let mut out = Bitfield::new(len);
        for i in 0..len {
            out.set(i);
        }
        out
    }

    pub fn len(&self) -> u32 {
        self.len
    }

    /// How many pieces are set.
    pub fn count(&self) -> u32 {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn complete(&self) -> bool {
        self.len > 0 && self.count == self.len
    }

    pub fn get(&self, i: u32) -> bool {
        i < self.len && self.words[(i / 64) as usize] & (1 << (i % 64)) != 0
    }

    pub fn set(&mut self, i: u32) {
        if i < self.len && !self.get(i) {
            self.words[(i / 64) as usize] |= 1 << (i % 64);
            self.count += 1;
        }
    }

    pub fn clear(&mut self, i: u32) {
        if self.get(i) {
            self.words[(i / 64) as usize] &= !(1 << (i % 64));
            self.count -= 1;
        }
    }
}

/// What the picker needs to know about the peer it is filling.
pub struct PeerView<'a> {
    pub key: PeerKey,
    pub has: &'a Bitfield,
    /// The peer is choking us: only `allowed_fast` pieces may be asked for.
    pub choked: bool,
    pub allowed_fast: &'a HashSet<u32>,
    /// Much slower than the best peers: keep it away from urgent blocks.
    pub slow: bool,
    /// Seconds until a request sent now would be answered.
    pub eta: f64,
    /// Pieces a player is stopped in right now, with the first block it needs.
    pub blocking: &'a HashMap<u32, u32>,
    /// Urgent pieces that a peer faster than a slow one can deliver.
    pub covered: &'a HashSet<u32>,
}

/// A peer as seen by [`Requests::assign_urgent`].
pub struct Lane<'a> {
    pub key: PeerKey,
    pub has: &'a Bitfield,
    pub choked: bool,
    pub allowed_fast: &'a HashSet<u32>,
    pub slow: bool,
    /// Requests already queued at this peer.
    pub queued: usize,
    /// How many it may have queued.
    pub depth: usize,
    /// Bytes per second.
    pub rate: f64,
}

/// A peer that could step in for a late one; see [`rescue`].
pub struct Rescuer {
    pub key: PeerKey,
    /// Seconds it needs for a block.
    pub pace: f64,
    /// Blocks it will send first whatever we do: on their way, or needed just as much.
    pub ahead: usize,
}

/// Who should send the blocks a player is stopped on in place of holders that are late. `late` are
/// the blocks in the order they are needed, each with the seconds until it is expected and those
/// already asked for it. A block changes hands when that at least halves the wait.
pub fn rescue(late: &[(u32, f64, Vec<PeerKey>)], rescuers: &mut [Rescuer]) -> Vec<(PeerKey, u32)> {
    let mut out = Vec::new();
    for (block, eta, holders) in late {
        let arrival = |r: &Rescuer| (r.ahead + 1) as f64 * r.pace;
        let best = rescuers
            .iter_mut()
            .filter(|r| !holders.contains(&r.key))
            .min_by(|a, b| arrival(a).total_cmp(&arrival(b)));
        if let Some(r) = best {
            if arrival(r) < eta * 0.5 {
                r.ahead += 1;
                out.push((r.key, *block));
            }
        }
    }
    out
}

/// Blocks asked for and not yet received.
#[derive(Default)]
pub struct Requests {
    pieces: HashMap<u32, Vec<Vec<PeerKey>>>,
    /// Pieces to be fetched from a single peer, and that peer once chosen. A piece that failed
    /// its hash with several senders is fetched again this way, so that the next failure has
    /// one culprit.
    exclusive: HashMap<u32, Option<PeerKey>>,
}

impl Requests {
    pub fn holders(&self, piece: u32, block: u32) -> &[PeerKey] {
        self.pieces
            .get(&piece)
            .and_then(|b| b.get(block as usize))
            .map_or(&[], Vec::as_slice)
    }

    pub fn make_exclusive(&mut self, piece: u32) {
        self.exclusive.insert(piece, None);
    }

    /// The piece arrived intact: anybody may send it next time.
    pub fn release(&mut self, piece: u32) {
        self.exclusive.remove(&piece);
    }

    pub fn may(&self, piece: u32, peer: PeerKey) -> bool {
        self.exclusive
            .get(&piece)
            .is_none_or(|owner| owner.is_none_or(|o| o == peer))
    }

    /// The peer is gone: what it was to send alone is open to others.
    pub fn peer_gone(&mut self, peer: PeerKey) {
        for owner in self.exclusive.values_mut() {
            if *owner == Some(peer) {
                *owner = None;
            }
        }
    }

    /// Nothing of the piece is on order any more: whoever had it alone loses that claim.
    fn unclaim(&mut self, piece: u32) {
        if let Some(owner) = self.exclusive.get_mut(&piece) {
            *owner = None;
        }
    }

    /// Blocks of `piece` somebody has been asked for.
    fn held_blocks(&self, piece: u32) -> u32 {
        self.pieces
            .get(&piece)
            .map_or(0, |b| b.iter().filter(|h| !h.is_empty()).count() as u32)
    }

    /// Spreads the urgent blocks over all peers so that each block goes to the one that will
    /// deliver it first. Filling one peer's queue at a time would leave a whole piece waiting
    /// on a single connection.
    pub fn assign_urgent(
        &mut self,
        lanes: &mut [Lane],
        wanted: &[Want],
        blocking: &HashMap<u32, u32>,
        store: &mut Store,
        fast_peers: bool,
        mut reserve: impl FnMut(&mut Store, Want) -> bool,
    ) -> Vec<(PeerKey, BlockRequest)> {
        let mut out = Vec::new();
        for &want in wanted.iter().take_while(|w| w.class == Class::Urgent) {
            let piece = want.piece;
            if !store.missing(piece) || self.held_blocks(piece) >= store.blocks_left(piece) {
                continue;
            }
            let holds = |l: &Lane| l.has.get(piece) && (!l.choked || l.allowed_fast.contains(&piece));
            // Slow peers stay out only while a faster one has this piece.
            let faster = fast_peers && lanes.iter().any(|l| !l.slow && holds(l));
            // Nobody else may send a piece claimed for one peer, however slow that peer is now.
            let owner = self.exclusive.get(&piece).copied().flatten();
            let usable = |l: &Lane| holds(l) && (!(l.slow && faster) || owner == Some(l.key)) && l.queued < l.depth;
            if !lanes.iter().any(usable) || (!store.is_partial(piece) && !reserve(store, want)) {
                continue;
            }
            let blocks = store.blocks(piece);
            // From where the player stands, so the data it is stopped on comes first.
            let first = blocking.get(&piece).copied().unwrap_or(0).min(blocks);
            for block in (first..blocks).chain(0..first) {
                if store.block_received(piece, block) || !self.holders(piece, block).is_empty() {
                    continue;
                }
                let eta = |l: &Lane| (l.queued + 1) as f64 / l.rate.max(32.0 * 1024.0);
                let Some(lane) = lanes
                    .iter_mut()
                    .filter(|l| usable(l) && self.may(piece, l.key))
                    .min_by(|a, b| eta(a).total_cmp(&eta(b)))
                else {
                    break;
                };
                lane.queued += 1;
                let request = store.request(piece, block);
                self.add(piece, blocks, block, lane.key);
                out.push((lane.key, request));
            }
        }
        out
    }

    pub fn add(&mut self, piece: u32, blocks: u32, block: u32, peer: PeerKey) {
        let entry = self
            .pieces
            .entry(piece)
            .or_insert_with(|| vec![Vec::new(); blocks as usize]);
        entry[block as usize].push(peer);
        if let Some(owner) = self.exclusive.get_mut(&piece) {
            owner.get_or_insert(peer);
        }
    }

    pub fn remove(&mut self, peer: PeerKey, piece: u32, block: u32) {
        if let Some(blocks) = self.pieces.get_mut(&piece) {
            if let Some(holders) = blocks.get_mut(block as usize) {
                holders.retain(|&p| p != peer);
            }
            if blocks.iter().all(Vec::is_empty) {
                self.pieces.remove(&piece);
                self.unclaim(piece);
            }
        }
    }

    /// The block arrived: forget it and say who else had been asked, so they can be told to
    /// cancel.
    pub fn received(&mut self, from: PeerKey, piece: u32, block: u32) -> Vec<PeerKey> {
        let Some(blocks) = self.pieces.get_mut(&piece) else {
            return Vec::new();
        };
        let others = blocks
            .get_mut(block as usize)
            .map(std::mem::take)
            .unwrap_or_default()
            .into_iter()
            .filter(|&p| p != from)
            .collect();
        if blocks.iter().all(Vec::is_empty) {
            self.pieces.remove(&piece);
        }
        others
    }

    pub fn forget_piece(&mut self, piece: u32) {
        self.pieces.remove(&piece);
        self.unclaim(piece);
    }

    /// Asks `peer` too for urgent blocks whose holder is slow. Where a player is stopped they are
    /// raced in the order it needs them; elsewhere from the end of the piece, so that the holder
    /// (who delivers from the start) and we meet in the middle. `stopped`: only the next
    /// [`RACE_BYTES`] of the pieces a player is stopped in.
    #[allow(clippy::too_many_arguments)]
    fn race(
        &mut self,
        peer: &PeerView,
        wanted: &[Want],
        store: &Store,
        slots: usize,
        stopped: bool,
        holder_eta: &impl Fn(PeerKey, BlockRequest) -> f64,
        out: &mut Vec<BlockRequest>,
    ) {
        for want in wanted.iter().take_while(|w| w.class == Class::Urgent) {
            let piece = want.piece;
            let may_ask = peer.has.get(piece) && (!peer.choked || peer.allowed_fast.contains(&piece));
            if !store.is_partial(piece) || !may_ask || !self.may(piece, peer.key) {
                continue;
            }
            let blocks = store.blocks(piece);
            let first = peer.blocking.get(&piece).map(|&f| f.min(blocks));
            // While a player waits, a tenth of a second is worth a wasted block.
            let patience = if first.is_some() { 0.08 } else { 0.4 };
            let order: Box<dyn Iterator<Item = u32>> = match first {
                Some(first) if stopped => Box::new(first..blocks.min(first + (RACE_BYTES / crate::wire::BLOCK as u64) as u32)),
                None if stopped => continue,
                Some(first) => Box::new((first..blocks).chain(0..first)),
                None => Box::new((0..blocks).rev()),
            };
            for block in order {
                let holders = self.holders(piece, block);
                if store.block_received(piece, block)
                    || holders.is_empty()
                    || holders.len() >= MAX_DUPLICATES
                    || holders.contains(&peer.key)
                {
                    continue;
                }
                let request = store.request(piece, block);
                let best = holders
                    .iter()
                    .map(|&h| holder_eta(h, request))
                    .fold(f64::INFINITY, f64::min);
                // Worth it only when we are clearly faster and the wait is noticeable.
                if best > patience && peer.eta < best * 0.6 {
                    out.push(request);
                    self.add(piece, blocks, block, peer.key);
                    if out.len() == slots {
                        return;
                    }
                }
            }
        }
    }

    /// Picks up to `slots` blocks for `peer`. `reserve` makes room in the cache for a new
    /// piece (and opens it), or says there is none. `holder_eta` estimates when a current
    /// holder will deliver a block.
    #[allow(clippy::too_many_arguments)]
    pub fn assign(
        &mut self,
        peer: &PeerView,
        wanted: &[Want],
        store: &mut Store,
        slots: usize,
        fast_peers: bool,
        mut reserve: impl FnMut(&mut Store, Want) -> bool,
        holder_eta: impl Fn(PeerKey, BlockRequest) -> f64,
    ) -> Vec<BlockRequest> {
        let mut out = Vec::new();
        if slots == 0 {
            return out;
        }
        let may_ask = |piece: u32| peer.has.get(piece) && (!peer.choked || peer.allowed_fast.contains(&piece));

        // 0. What a player is stopped on, if its holder is late. Work further ahead always fills the
        // queue, so what comes after it would never be raced.
        self.race(peer, wanted, store, slots, true, &holder_eta, &mut out);
        if out.len() == slots {
            return out;
        }

        // 1. Blocks nobody has been asked for, in order of importance.
        for &want in wanted {
            let piece = want.piece;
            if !store.missing(piece)
                || !may_ask(piece)
                || !self.may(piece, peer.key)
                || self.held_blocks(piece) >= store.blocks_left(piece)
            {
                continue;
            }
            if want.class == Class::Urgent {
                // Urgent blocks are handed out by `assign_urgent`. While some are still waiting
                // for a peer like this one, its queue must not fill up with less urgent work. A
                // slow peer is like this one only for pieces no faster peer has.
                let claimed = self.exclusive.get(&piece).copied().flatten() == Some(peer.key);
                if peer.slow && fast_peers && peer.covered.contains(&piece) && !claimed {
                    continue;
                }
                break;
            }
            if !store.is_partial(piece) && !reserve(store, want) {
                continue;
            }
            let blocks = store.blocks(piece);
            for block in 0..blocks {
                if store.block_received(piece, block) || !self.holders(piece, block).is_empty() {
                    continue;
                }
                out.push(store.request(piece, block));
                self.add(piece, blocks, block, peer.key);
                if out.len() == slots {
                    return out;
                }
            }
        }

        // 2. Urgent blocks that are waiting behind a slow peer.
        self.race(peer, wanted, store, slots, false, &holder_eta, &mut out);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::BLOCK;
    use crate::bencode::{self, Value};
    use std::sync::Arc;

    fn info(total: u64, piece: u32) -> Arc<Info> {
        let raw = bencode::dict([
            ("length", Value::Int(total as i64)),
            ("name", bencode::bytes(b"film.mkv")),
            ("piece length", Value::Int(piece as i64)),
            (
                "pieces",
                bencode::bytes(&vec![0; total.div_ceil(piece as u64) as usize * 20]),
            ),
        ]);
        Info::parse(raw.encode().into(), None).unwrap()
    }

    fn cursor(position: u64, end: u64) -> Cursor {
        Cursor { position, end, live: true, window: u64::MAX }
    }

    fn pieces(w: &[Want], class: Class) -> Vec<u32> {
        w.iter().filter(|w| w.class == class).map(|w| w.piece).collect()
    }

    #[test]
    fn a_cursor_fetches_no_further_than_its_window() {
        let info = info(100 << 20, 1 << 20);
        let near = Cursor { window: 8 << 20, ..cursor(10 << 20, 100 << 20) };
        let w = wanted(&info, &[near], &[], 64 << 20, |_| true);
        assert_eq!(pieces(&w, Class::Ahead), (14..=17).collect::<Vec<_>>());
    }

    #[test]
    fn urgent_first_then_edges_then_read_ahead() {
        let info = info(100 << 20, 1 << 20);
        let w = wanted(
            &info,
            &[cursor(10 << 20, 100 << 20)],
            &[(99 << 20, 100 << 20)],
            12 << 20,
            |_| true,
        );
        assert_eq!(pieces(&w, Class::Urgent), [10, 11, 12, 13]);
        assert_eq!(pieces(&w, Class::Edge), [99]);
        assert_eq!(pieces(&w, Class::Ahead), (14..=21).collect::<Vec<_>>());
    }

    #[test]
    fn huge_pieces_still_look_one_ahead_and_two_cursors_share_fairly() {
        let big = info(1 << 30, 16 << 20);
        let w = wanted(&big, &[cursor(1, 1 << 30)], &[], 0, |_| true);
        assert_eq!(pieces(&w, Class::Urgent), [0, 1]);

        let info = info(100 << 20, 1 << 20);
        let w = wanted(&info, &[cursor(0, 100 << 20), cursor(50 << 20, 100 << 20)], &[], 0, |_| true);
        assert_eq!(pieces(&w, Class::Urgent)[..4], [0, 50, 1, 51]);
    }

    fn view<'a>(key: u64, has: &'a Bitfield, fast: &'a HashSet<u32>, eta: f64) -> PeerView<'a> {
        // Borrowed for the whole test run.
        static NOBODY: std::sync::LazyLock<HashMap<u32, u32>> = std::sync::LazyLock::new(HashMap::new);
        static NONE: std::sync::LazyLock<HashSet<u32>> = std::sync::LazyLock::new(HashSet::new);
        PeerView { key, has, choked: false, allowed_fast: fast, slow: false, eta, blocking: &NOBODY, covered: &NONE }
    }

    fn reserve(store: &mut Store, want: Want) -> bool {
        store.open(want.piece);
        true
    }

    #[test]
    fn a_slow_holder_gets_its_urgent_blocks_duplicated_and_nobody_else_does() {
        let info = info(8 << 20, 32 << 10);
        let mut store = Store::new(info.clone());
        let mut requests = Requests::default();
        let has = Bitfield::full(info.piece_count());
        let none = HashSet::new();
        let want = [Want { piece: 0, class: Class::Urgent }];

        let mut lanes = [Lane {
            key: 1,
            has: &has,
            choked: false,
            allowed_fast: &none,
            slow: false,
            queued: 0,
            depth: 10,
            rate: 1e5,
        }];
        let at = HashMap::new();
        let a: Vec<BlockRequest> = requests
            .assign_urgent(&mut lanes, &want, &at, &mut store, false, reserve)
            .into_iter()
            .map(|(_, r)| r)
            .collect();
        assert_eq!(a.len(), 2);
        // A holder that answers quickly is left alone.
        let b = requests.assign(&view(2, &has, &none, 0.05), &want, &mut store, 10, false, reserve, |_, _| 0.2);
        assert!(b.is_empty());
        // A slow holder is raced.
        let b = requests.assign(&view(2, &has, &none, 0.05), &want, &mut store, 10, false, reserve, |_, _| 5.0);
        assert_eq!(b, a.iter().rev().copied().collect::<Vec<_>>());
        assert_eq!(requests.received(2, 0, 0), [1]);
    }

    #[test]
    fn late_blocks_go_to_whoever_delivers_them_soonest() {
        let peer = |key, pace, ahead| Rescuer { key, pace, ahead };
        let late = [(3, 1.0, vec![1]), (4, 1.1, vec![1]), (5, 1.2, vec![1, 2]), (6, 0.1, vec![1])];
        let got = rescue(&late, &mut [peer(1, 0.001, 0), peer(2, 0.01, 2), peer(3, 0.02, 5)]);
        // 2 is the quickest, except for the block it holds itself. Block 6 comes soon by itself.
        assert_eq!(got, [(2, 3), (2, 4), (3, 5)]);
    }

    #[test]
    fn what_a_player_is_stopped_on_is_raced_before_work_further_ahead() {
        let info = info(8 << 20, 512 << 10);
        let mut store = Store::new(info.clone());
        let mut requests = Requests::default();
        let (has, none) = (Bitfield::full(info.piece_count()), HashSet::new());
        let want = [Want { piece: 0, class: Class::Urgent }, Want { piece: 1, class: Class::Ahead }];
        let lane = |key| Lane { key, has: &has, choked: false, allowed_fast: &none, slow: false, queued: 0, depth: 64, rate: 1e5 };
        requests.assign_urgent(&mut [lane(1)], &want, &HashMap::new(), &mut store, false, reserve);
        // Piece 1 alone would fill these slots.
        let at = HashMap::from([(0, 20)]);
        let mut fast = view(2, &has, &none, 0.5);
        let got = requests.assign(&fast, &want, &mut store, 4, false, reserve, |_, _| 5.0);
        assert!(got.iter().all(|r| r.index == 1), "nobody is stopped: {got:?}");
        fast.blocking = &at;
        let got = requests.assign(&fast, &want, &mut store, 4, false, reserve, |_, _| 5.0);
        assert_eq!(got.iter().map(|r| (r.index, r.begin / BLOCK)).collect::<Vec<_>>(), [(0, 20), (0, 21), (0, 22), (0, 23)]);
        // A holder that is on time is left alone.
        let got = requests.assign(&fast, &want, &mut store, 4, false, reserve, |_, _| 0.6);
        assert!(got.iter().all(|r| r.index == 1), "{got:?}");
    }

    #[test]
    fn other_work_waits_for_unassigned_urgent_blocks_except_at_slow_peers() {
        let info = info(8 << 20, 32 << 10);
        let mut store = Store::new(info.clone());
        let mut requests = Requests::default();
        let has = Bitfield::full(info.piece_count());
        let none = HashSet::new();
        let want = [
            Want { piece: 0, class: Class::Urgent },
            Want { piece: 1, class: Class::Ahead },
        ];
        // A peer that could take the urgent blocks gets nothing else first.
        let fast = view(1, &has, &none, 0.1);
        assert!(requests.assign(&fast, &want, &mut store, 10, true, reserve, |_, _| 0.0).is_empty());

        let mut slow = view(2, &has, &none, 3.0);
        slow.slow = true;
        // Nobody faster has piece 0: the slow peer's queue is not filled with what can wait.
        assert!(requests.assign(&slow, &want, &mut store, 10, true, reserve, |_, _| 0.0).is_empty());
        // Somebody does: the slow peer works further ahead.
        let covered = HashSet::from([0]);
        slow.covered = &covered;
        let got = requests.assign(&slow, &want, &mut store, 10, true, reserve, |_, _| 0.0);
        assert!(got.iter().all(|r| r.index == 1) && got.len() == 2);
    }

    #[test]
    fn a_claimed_piece_is_asked_from_its_owner_even_when_slow() {
        let mut store = Store::new(info(8 << 20, 32 << 10));
        let mut requests = Requests::default();
        requests.make_exclusive(0);
        let (has, none) = (Bitfield::full(256), HashSet::new());
        let lane = |key, slow| Lane { key, has: &has, choked: false, allowed_fast: &none, slow, queued: 0, depth: 1, rate: 1e5 };
        let want = [Want { piece: 0, class: Class::Urgent }];
        let first = requests.assign_urgent(&mut [lane(1, false)], &want, &HashMap::new(), &mut store, true, reserve);
        assert_eq!(first.len(), 1);
        let next = requests.assign_urgent(&mut [lane(1, true), lane(2, false)], &want, &HashMap::new(), &mut store, true, reserve);
        assert_eq!(next.iter().map(|r| r.0).collect::<Vec<_>>(), [1]);
    }

    #[test]
    fn a_choked_peer_is_asked_only_for_allowed_pieces() {
        let info = info(8 << 20, 32 << 10);
        let mut store = Store::new(info.clone());
        let mut requests = Requests::default();
        let has = Bitfield::full(info.piece_count());
        let allowed = HashSet::from([1]);
        let want = [
            Want { piece: 0, class: Class::Ahead },
            Want { piece: 1, class: Class::Ahead },
        ];
        let mut choked = view(1, &has, &allowed, 0.1);
        choked.choked = true;
        let got = requests.assign(&choked, &want, &mut store, 10, false, reserve, |_, _| 0.0);
        assert!(got.iter().all(|r| r.index == 1) && got.len() == 2);
    }

    #[test]
    fn urgent_blocks_are_split_by_speed_and_a_slow_peer_gets_none() {
        let info = info(8 << 20, 512 << 10);
        let mut store = Store::new(info.clone());
        let mut requests = Requests::default();
        let has = Bitfield::full(info.piece_count());
        let none = HashSet::new();
        let lane = |key, rate: f64, slow| Lane {
            key,
            has: &has,
            choked: false,
            allowed_fast: &none,
            slow,
            queued: 0,
            depth: 64,
            rate,
        };
        let mut lanes = [lane(1, 3e6, false), lane(2, 1e6, false), lane(3, 1e4, true)];
        let want = [Want { piece: 0, class: Class::Urgent }];
        let at = HashMap::from([(0, 20)]);
        let got = requests.assign_urgent(&mut lanes, &want, &at, &mut store, true, reserve);
        assert_eq!(got[0].1.begin, 20 * BLOCK, "starts where the player waits");
        let count = |k| got.iter().filter(|(p, _)| *p == k).count();
        assert_eq!((count(1), count(2), count(3)), (24, 8, 0));
    }

    #[test]
    fn a_piece_being_retried_comes_from_one_peer() {
        let info = info(8 << 20, 512 << 10);
        let mut store = Store::new(info.clone());
        let mut requests = Requests::default();
        requests.make_exclusive(0);
        let has = Bitfield::full(info.piece_count());
        let none = HashSet::new();
        let lane = |key, rate: f64| Lane {
            key,
            has: &has,
            choked: false,
            allowed_fast: &none,
            slow: false,
            queued: 0,
            depth: 64,
            rate,
        };
        let mut lanes = [lane(1, 1e6), lane(2, 3e6)];
        let want = [Want { piece: 0, class: Class::Urgent }];
        let got = requests.assign_urgent(&mut lanes, &want, &HashMap::new(), &mut store, false, reserve);
        assert_eq!(got.len(), 32);
        assert!(got.iter().all(|(peer, _)| *peer == 2));
        // Nobody else races it either, and it is free again once the owner is gone.
        let other = view(1, &has, &none, 0.01);
        assert!(requests.assign(&other, &want, &mut store, 10, false, reserve, |_, _| 9.0).is_empty());
        requests.forget_piece(0);
        assert!(requests.may(0, 1));
    }

    #[test]
    fn bitfields() {
        let b = Bitfield::from_wire(&[0b1010_0000], 3).unwrap();
        assert!(b.get(0) && !b.get(1) && b.get(2) && !b.complete());
        assert!(Bitfield::from_wire(&[0, 0], 3).is_none());
        assert!(Bitfield::full(65).complete());
    }
}
