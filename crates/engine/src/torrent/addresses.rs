//! The addresses of a torrent's peers: which may be dialled, when, and which never again.

use crate::picker::PeerKey;
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;
use tokio::time::Instant;

/// Tracker and DHT peers beyond this are not remembered.
const MAX_KNOWN: usize = 2000;
/// An address that failed this often in a row is forgotten.
const FAILURES: u8 = 5;

struct Address {
    peer: Option<PeerKey>,
    /// Known only from the DHT, peer exchange or a tracker we added ourselves.
    open: bool,
    failures: u8,
    not_before: Instant,
}

/// How a connection ended.
pub(super) struct Ended {
    pub connected: bool,
    /// Data went one way or the other.
    pub useful: bool,
    /// It broke the protocol, or was given up on.
    pub penalise: bool,
}

#[derive(Default)]
pub(super) struct Addresses {
    known: HashMap<SocketAddr, Address>,
    banned: HashSet<IpAddr>,
}

fn routable(addr: &SocketAddr) -> bool {
    let ip = addr.ip();
    addr.port() != 0 && !ip.is_unspecified() && !ip.is_multicast() && !crate::guard::off_limits(ip)
}

impl Addresses {
    /// `open` marks addresses that do not come from the torrent's own trackers or its link; a
    /// `private` torrent takes none of those, though answers may still be on their way.
    pub fn add(&mut self, addrs: Vec<SocketAddr>, open: bool, private: bool, now: Instant) {
        if open && private {
            return;
        }
        for addr in addrs {
            // Nothing that strangers name may lead us to a system service.
            if !routable(&addr) || (open && addr.port() < 1024) || self.is_banned(addr.ip()) {
                continue;
            }
            if self.known.len() >= MAX_KNOWN {
                self.known.retain(|_, a| a.peer.is_some() || a.failures == 0);
                if self.known.len() >= MAX_KNOWN {
                    break;
                }
            }
            let address = self.known.entry(addr).or_insert(Address { peer: None, open, failures: 0, not_before: now });
            address.open &= open;
        }
    }

    /// Those that may be dialled now, the ones that have failed least first.
    pub fn due(&self, now: Instant) -> Vec<SocketAddr> {
        let mut due: Vec<(u8, SocketAddr)> = self
            .known
            .iter()
            .filter(|(_, a)| a.peer.is_none() && a.not_before <= now)
            .map(|(&addr, a)| (a.failures, addr))
            .collect();
        due.sort_by_key(|(failures, _)| *failures);
        due.into_iter().map(|(_, addr)| addr).collect()
    }

    pub fn dialled(&mut self, addr: SocketAddr, key: PeerKey) {
        if let Some(address) = self.known.get_mut(&addr) {
            address.peer = Some(key);
        }
    }

    /// The connection `key` to `addr` is over: when to try again, if at all.
    pub fn released(&mut self, addr: SocketAddr, key: PeerKey, ended: Ended, now: Instant) {
        let Some(address) = self.known.get_mut(&addr) else { return };
        if address.peer != Some(key) {
            return;
        }
        address.peer = None;
        if !ended.connected || ended.penalise {
            address.failures = address.failures.saturating_add(1);
        } else if ended.useful {
            address.failures = 0;
        }
        let wait = if ended.connected && ended.useful { 5 } else { 20 * (address.failures as u64 + 1).pow(2) };
        address.not_before = now + Duration::from_secs(wait);
        if address.failures >= FAILURES {
            self.known.remove(&addr);
        }
    }

    /// Whoever only hung up is due again at once.
    pub fn wake(&mut self, now: Instant) {
        let waiting = self.known.values_mut().filter(|a| a.peer.is_none() && a.failures == 0);
        waiting.for_each(|a| a.not_before = a.not_before.min(now));
    }

    /// Due again at once, with a clean record.
    pub fn retry_now(&mut self, addr: SocketAddr, now: Instant) {
        if let Some(address) = self.known.get_mut(&addr) {
            address.not_before = now;
            address.failures = 0;
        }
    }

    pub fn forget(&mut self, addr: SocketAddr) {
        self.known.remove(&addr);
    }

    /// Never again. Connections already open are the caller's to close.
    pub fn ban(&mut self, ip: IpAddr) {
        self.banned.insert(ip);
        self.known.retain(|a, _| a.ip() != ip);
    }

    pub fn is_banned(&self, ip: IpAddr) -> bool {
        self.banned.contains(&ip)
    }

    /// Forgets everything that was found by asking the world, and names the connections made
    /// to such addresses.
    pub fn forget_open(&mut self) -> Vec<PeerKey> {
        let keys = self.known.values().filter(|a| a.open).filter_map(|a| a.peer).collect();
        self.known.retain(|_, a| !a.open);
        keys
    }

    pub fn known(&self) -> usize {
        self.known.len()
    }

    pub fn not_connected(&self) -> usize {
        self.known.values().filter(|a| a.peer.is_none()).count()
    }

    /// Whether there is someone who has not been tried, or never failed.
    pub fn any_fresh(&self) -> bool {
        self.known.values().any(|a| a.peer.is_none() && a.failures == 0)
    }

    #[cfg(test)]
    pub fn contains(&self, addr: SocketAddr) -> bool {
        self.known.contains_key(&addr)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(a: &str) -> SocketAddr {
        a.parse().unwrap()
    }

    fn lost() -> Ended {
        Ended { connected: false, useful: false, penalise: false }
    }

    #[test]
    fn open_sources_cannot_point_us_at_system_services() {
        let mut book = Addresses::default();
        let now = Instant::now();
        let bad = ["10.1.2.3:22", "127.0.0.1:631", "169.254.169.254:6881", "224.0.0.1:6881", "10.0.0.1:0"];
        book.add(bad.map(addr).to_vec(), true, false, now);
        assert_eq!(book.known(), 0);
        book.add(vec![addr("10.1.2.3:6881")], true, false, now);
        assert_eq!(book.due(now), [addr("10.1.2.3:6881")]);
    }

    #[test]
    fn a_private_torrent_takes_and_keeps_nothing_found_openly() {
        let mut book = Addresses::default();
        let now = Instant::now();
        book.add(vec![addr("10.0.0.1:6881")], true, true, now);
        assert_eq!(book.known(), 0);
        // Found openly before anyone knew, and one the torrent's own tracker named too.
        book.add(vec![addr("10.0.0.2:6881"), addr("10.0.0.3:6881")], true, false, now);
        book.add(vec![addr("10.0.0.3:6881")], false, false, now);
        book.dialled(addr("10.0.0.2:6881"), 7);
        assert_eq!(book.forget_open(), [7]);
        assert!(!book.contains(addr("10.0.0.2:6881")) && book.contains(addr("10.0.0.3:6881")));
    }

    #[test]
    fn failures_push_an_address_back_and_at_last_out() {
        let mut book = Addresses::default();
        let mut now = Instant::now();
        let one = addr("10.0.0.1:6881");
        book.add(vec![one], false, false, now);
        for key in 1..5 {
            book.dialled(one, key);
            assert!(book.due(now).is_empty());
            book.released(one, key, lost(), now);
            assert!(book.due(now).is_empty() && !book.any_fresh());
            now += Duration::from_secs(20 * (key + 1).pow(2));
            assert_eq!(book.due(now), [one]);
        }
        book.dialled(one, 5);
        book.released(one, 5, lost(), now);
        assert!(!book.contains(one));
    }

    #[test]
    fn a_useful_peer_is_soon_due_again_and_a_banned_one_never() {
        let mut book = Addresses::default();
        let now = Instant::now();
        let one = addr("10.0.0.1:6881");
        book.add(vec![one], false, false, now);
        book.dialled(one, 1);
        // News of a connection that was replaced changes nothing.
        book.released(one, 2, lost(), now);
        assert_eq!(book.not_connected(), 0);
        book.released(one, 1, Ended { connected: true, useful: true, penalise: false }, now);
        assert_eq!(book.due(now + Duration::from_secs(5)), [one]);
        book.wake(now);
        assert_eq!(book.due(now), [one]);
        book.ban(one.ip());
        book.add(vec![one], false, false, now);
        assert!(book.is_banned(one.ip()) && book.known() == 0);
    }
}
