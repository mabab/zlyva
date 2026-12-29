//! Fetching the info dictionary from peers (BEP 9). This knows who claims what and whom to ask
//! for which chunk; sending the questions and dropping peers is the torrent's job.

use crate::metainfo::{Info, MAX_METADATA};
use crate::picker::PeerKey;
use crate::wire::{MetadataMessage, METADATA_CHUNK};
use crate::InfoHash;
use bytes::{Bytes, BytesMut};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// A question not answered in this time will not be.
const REQUEST_PATIENCE: Duration = Duration::from_secs(10);
/// An attempt that gains nothing for this long starts over.
const STALL: Duration = Duration::from_secs(20);
/// Longer than any real metadata takes; a peer can keep the 20 s rule happy for hours.
const DEADLINE: Duration = Duration::from_secs(120);

/// What one peer said and was asked.
#[derive(Default)]
struct Source {
    serves: bool,
    /// The size it claimed. A peer gets one claim: with a new one each time it could hold the
    /// attempt for good.
    size: Option<usize>,
    /// It refused, fell silent or contradicted itself.
    useless: bool,
    asked: Option<(usize, Instant)>,
}

impl Source {
    /// The size it can be asked for, if it can be asked at all.
    fn offer(&self) -> Option<usize> {
        self.size.filter(|&s| self.serves && !self.useless && s > 0 && s <= MAX_METADATA)
    }
}

/// The dictionary being put together, all of one claimed size.
struct Attempt {
    size: usize,
    chunks: Vec<Option<Bytes>>,
    contributors: HashSet<PeerKey>,
    started: Instant,
    progressed: Instant,
}

#[derive(Default)]
pub(super) struct Exchange {
    sources: HashMap<PeerKey, Source>,
    attempt: Option<Attempt>,
    /// Several peers together gave a wrong result: from then on one is asked alone, so that a
    /// liar shows.
    doubted: bool,
    sole: Option<PeerKey>,
    /// The size whose attempt was last dropped.
    slow: Option<usize>,
}

/// What to do for a peer that could be asked.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Ask {
    pub chunk: Option<usize>,
    /// A peer asked alone that did not finish: someone else's turn.
    pub drop: Option<PeerKey>,
}

/// What a chunk led to.
pub(super) enum Received {
    Ignored,
    /// Ask the sender for more.
    More,
    Whole(Arc<Info>),
    /// All of it arrived and it is not this torrent's. Ask everybody again, without `drop`.
    Wrong { drop: Option<PeerKey> },
}

impl Exchange {
    /// A handshake of the peer, the first or a later one. Later ones only say what changed.
    pub fn handshake(&mut self, key: PeerKey, serves: bool, size: Option<usize>) {
        let source = self.sources.entry(key).or_default();
        source.serves |= serves;
        match (source.size, size) {
            (Some(first), Some(now)) if first != now => source.useless = true,
            (None, _) => source.size = size,
            _ => {}
        }
    }

    pub fn gone(&mut self, key: PeerKey) {
        self.sources.remove(&key);
    }

    /// The metadata came from elsewhere.
    pub fn reset(&mut self) {
        self.attempt = None;
    }

    pub fn ask(&mut self, key: PeerKey, now: Instant) -> Ask {
        let mut ask = Ask::default();
        if let Some(attempt) = &self.attempt {
            let size = attempt.size;
            let served = self.sources.values().any(|s| s.offer() == Some(size));
            let stale = now.duration_since(attempt.progressed) > STALL;
            let sole = self.sole.filter(|_| self.doubted);
            // Without something better to try, slow is better than starting over.
            let better = self.sources.iter().any(|(&k, s)| {
                s.offer().is_some_and(|other| other != size || sole.is_some_and(|sole| sole != k))
            });
            let overdue = now.duration_since(attempt.started) > DEADLINE && better;
            if !served || stale || overdue {
                self.forget();
                self.slow = Some(size);
                if let Some(sole) = sole.filter(|_| overdue) {
                    self.sources.remove(&sole);
                    ask.drop = Some(sole);
                }
            }
        }
        ask.chunk = self.choose(key, now);
        ask
    }

    fn choose(&mut self, key: PeerKey, now: Instant) -> Option<usize> {
        let source = self.sources.get(&key)?;
        let size = source.offer().filter(|_| source.asked.is_none())?;
        if self.attempt.is_none() {
            // The size dropped last gives any other one a turn.
            let other_on_offer = self.sources.values().filter_map(Source::offer).any(|other| other != size);
            if self.slow == Some(size) && other_on_offer {
                return None;
            }
            self.attempt = Some(Attempt {
                size,
                chunks: vec![None; size.div_ceil(METADATA_CHUNK)],
                contributors: HashSet::new(),
                started: now,
                progressed: now,
            });
        }
        let attempt = self.attempt.as_ref().filter(|a| a.size == size)?;
        if self.doubted {
            let busy = |sole: PeerKey| self.sources.get(&sole).is_some_and(|s| !s.useless);
            if self.sole.is_some_and(|sole| sole != key && busy(sole)) {
                return None;
            }
            self.sole = Some(key);
        }
        // Prefer a chunk nobody is fetching.
        let taken: HashSet<usize> = self.sources.values().filter_map(|s| s.asked.map(|(i, _)| i)).collect();
        let missing = |i: &usize| attempt.chunks[*i].is_none();
        let chunk = (0..attempt.chunks.len())
            .filter(missing)
            .find(|i| !taken.contains(i))
            .or_else(|| (0..attempt.chunks.len()).find(missing))?;
        self.sources.get_mut(&key)?.asked = Some((chunk, now));
        Some(chunk)
    }

    /// Drops what has been collected. Answers to questions already asked no longer apply.
    fn forget(&mut self) -> Option<Attempt> {
        for source in self.sources.values_mut() {
            source.asked = None;
        }
        self.sole = None;
        self.attempt.take()
    }

    pub fn rejected(&mut self, key: PeerKey) {
        if let Some(source) = self.sources.get_mut(&key) {
            source.asked = None;
            source.useless = true;
        }
    }

    /// Gives up on questions that have gone unanswered.
    pub fn expire(&mut self, now: Instant) {
        for source in self.sources.values_mut() {
            if source.asked.is_some_and(|(_, at)| now.duration_since(at) > REQUEST_PATIENCE) {
                source.asked = None;
                source.useless = true;
            }
        }
    }

    pub fn received(&mut self, key: PeerKey, chunk: usize, total: usize, data: &[u8], hash: InfoHash, now: Instant) -> Received {
        let Some(source) = self.sources.get_mut(&key) else { return Received::Ignored };
        if source.asked.map(|(i, _)| i) != Some(chunk) {
            return Received::Ignored;
        }
        source.asked = None;
        let Some(attempt) = &mut self.attempt else { return Received::Ignored };
        let expected = attempt.size.saturating_sub(chunk * METADATA_CHUNK).min(METADATA_CHUNK);
        if total != attempt.size || data.len() != expected {
            source.useless = true;
            return Received::Ignored;
        }
        let Some(slot) = attempt.chunks.get_mut(chunk) else { return Received::Ignored };
        *slot = Some(Bytes::copy_from_slice(data));
        attempt.progressed = now;
        attempt.contributors.insert(key);
        if attempt.chunks.iter().any(Option::is_none) {
            return Received::More;
        }
        self.finish(hash)
    }

    fn finish(&mut self, hash: InfoHash) -> Received {
        let Some(attempt) = self.forget() else { return Received::Ignored };
        let mut raw = BytesMut::with_capacity(attempt.size);
        for chunk in attempt.chunks.iter().flatten() {
            raw.extend_from_slice(chunk);
        }
        match Info::parse(raw.freeze(), Some(hash)) {
            Ok(info) => Received::Whole(info),
            Err(e) => {
                tracing::debug!(torrent = %hash, error = %e, "received metadata is wrong");
                let contributors: Vec<PeerKey> = attempt.contributors.into_iter().collect();
                let drop = match contributors[..] {
                    [only] => Some(only),
                    _ => {
                        self.doubted = true;
                        None
                    }
                };
                if let Some(only) = drop {
                    self.sources.remove(&only);
                }
                Received::Wrong { drop }
            }
        }
    }
}

/// The reply to a peer that asks us for a chunk.
pub(super) fn reply(info: Option<&Info>, chunk: usize) -> MetadataMessage {
    match info {
        Some(info) if chunk < info.raw.len().div_ceil(METADATA_CHUNK) => {
            let from = chunk * METADATA_CHUNK;
            let to = (from + METADATA_CHUNK).min(info.raw.len());
            MetadataMessage::Data { piece: chunk, total: info.raw.len(), data: info.raw.slice(from..to) }
        }
        _ => MetadataMessage::Reject(chunk),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bencode::{self, Value};

    /// A dictionary of more than one chunk.
    fn film() -> Arc<Info> {
        let pieces = vec![7u8; 1000 * 20];
        let raw = bencode::dict([
            ("length", Value::Int(1000 * 32768)),
            ("name", bencode::bytes(b"film.mkv")),
            ("piece length", Value::Int(32768)),
            ("pieces", bencode::bytes(&pieces)),
        ]);
        Info::parse(raw.encode().into(), None).unwrap()
    }

    fn chunk_of(info: &Info, chunk: usize) -> &[u8] {
        let from = chunk * METADATA_CHUNK;
        &info.raw[from..(from + METADATA_CHUNK).min(info.raw.len())]
    }

    struct Swarm {
        info: Arc<Info>,
        exchange: Exchange,
        now: Instant,
    }

    impl Swarm {
        fn new(peers: &[PeerKey]) -> Swarm {
            let info = film();
            assert_eq!(info.raw.len().div_ceil(METADATA_CHUNK), 2);
            let mut swarm = Swarm { exchange: Exchange::default(), now: Instant::now(), info };
            for &key in peers {
                swarm.exchange.handshake(key, true, Some(swarm.info.raw.len()));
            }
            swarm
        }

        fn ask(&mut self, key: PeerKey) -> Ask {
            self.exchange.ask(key, self.now)
        }

        fn send(&mut self, key: PeerKey, chunk: usize, honest: bool) -> Received {
            let good = chunk_of(&self.info, chunk).to_vec();
            let data = if honest { good } else { vec![0; good.len()] };
            self.exchange.received(key, chunk, self.info.raw.len(), &data, self.info.info_hash, self.now)
        }

        fn wait(&mut self, seconds: u64) {
            self.now += Duration::from_secs(seconds);
        }
    }

    #[test]
    fn two_peers_bring_one_chunk_each() {
        let mut swarm = Swarm::new(&[1, 2]);
        assert_eq!(swarm.ask(1).chunk, Some(0));
        assert_eq!(swarm.ask(2).chunk, Some(1));
        assert!(matches!(swarm.send(1, 0, true), Received::More));
        assert!(matches!(swarm.send(2, 1, true), Received::Whole(_)));
    }

    #[test]
    fn a_wrong_result_of_several_is_fetched_again_from_one_and_a_lone_liar_goes() {
        let mut swarm = Swarm::new(&[1, 2]);
        swarm.ask(1);
        swarm.ask(2);
        swarm.send(1, 0, true);
        assert!(matches!(swarm.send(2, 1, false), Received::Wrong { drop: None }));
        assert_eq!(swarm.ask(2).chunk, Some(0));
        assert_eq!(swarm.ask(1).chunk, None, "asked alongside the one on trial");
        swarm.send(2, 0, false);
        swarm.ask(2);
        assert!(matches!(swarm.send(2, 1, false), Received::Wrong { drop: Some(2) }));
        assert_eq!(swarm.ask(1).chunk, Some(0));
    }

    #[test]
    fn a_silent_peer_is_not_asked_again() {
        let mut swarm = Swarm::new(&[1]);
        swarm.ask(1);
        swarm.wait(11);
        swarm.exchange.expire(swarm.now);
        assert_eq!(swarm.ask(1), Ask::default());
    }

    #[test]
    fn a_slow_peer_that_is_all_there_is_gets_to_finish() {
        let mut swarm = Swarm::new(&[1]);
        swarm.ask(1);
        swarm.wait(121);
        swarm.exchange.attempt.as_mut().unwrap().progressed = swarm.now;
        assert_eq!(swarm.ask(1), Ask::default());
        assert!(matches!(swarm.send(1, 0, true), Received::More), "what it had sent was thrown away");
    }

    #[test]
    fn an_attempt_that_gains_nothing_starts_over() {
        let mut swarm = Swarm::new(&[1]);
        swarm.ask(1);
        swarm.wait(21);
        assert_eq!(swarm.ask(1).chunk, Some(0));
        assert!(matches!(swarm.send(1, 0, true), Received::More));
    }

    #[test]
    fn one_on_trial_that_never_finishes_is_dropped_for_another() {
        let mut swarm = Swarm::new(&[1, 2]);
        swarm.exchange.doubted = true;
        assert_eq!(swarm.ask(1).chunk, Some(0));
        swarm.wait(121);
        swarm.exchange.attempt.as_mut().unwrap().progressed = swarm.now;
        assert_eq!(swarm.ask(2), Ask { chunk: Some(0), drop: Some(1) });
    }

    #[test]
    fn an_endless_peer_gives_way_to_another_size_and_cannot_take_the_slot_back() {
        let mut swarm = Swarm::new(&[1]);
        let honest = swarm.info.raw.len();
        swarm.exchange.sources.clear();
        swarm.exchange.handshake(1, true, Some(16 << 20));
        swarm.exchange.handshake(2, true, Some(honest));
        assert_eq!(swarm.ask(1).chunk, Some(0));
        swarm.wait(121);
        // The first is still "gaining", so only the deadline can end this.
        swarm.exchange.attempt.as_mut().unwrap().progressed = swarm.now;
        assert_eq!(swarm.ask(1).chunk, None);
        assert_eq!(swarm.ask(2).chunk, Some(0));
    }

    #[test]
    fn a_peer_that_claims_another_size_is_not_asked() {
        let mut swarm = Swarm::new(&[1]);
        swarm.exchange.handshake(1, false, Some(5000));
        assert_eq!(swarm.ask(1), Ask::default());
        // One that had nothing to say yet may say it later.
        swarm.exchange.handshake(2, true, None);
        swarm.exchange.handshake(2, false, Some(swarm.info.raw.len()));
        assert_eq!(swarm.ask(2).chunk, Some(0));
    }

    #[test]
    fn answers_nobody_asked_for_are_ignored() {
        let mut swarm = Swarm::new(&[1]);
        assert!(matches!(swarm.send(1, 0, true), Received::Ignored));
        swarm.ask(1);
        assert!(matches!(swarm.send(1, 1, true), Received::Ignored));
    }
}
