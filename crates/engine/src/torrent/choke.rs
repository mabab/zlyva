//! Who we upload to. Peers that give us data get served first, plus one picked at random so
//! newcomers can prove themselves.

use super::Torrent;
use crate::picker::PeerKey;
use crate::wire::Message;

const REGULAR_SLOTS: usize = 4;
const SLOTS: usize = REGULAR_SLOTS + 1;

impl Torrent {
    fn set_choke(&mut self, key: PeerKey, choke: bool) {
        if let Some(p) = self.peers.get_mut(&key) {
            if p.we_choke != choke {
                p.we_choke = choke;
                let _ = p.control.try_send(if choke { Message::Choke } else { Message::Unchoke });
            }
        }
    }

    pub(super) fn unchoke_if_free(&mut self, key: PeerKey) {
        if !self.shared.config().upload {
            return;
        }
        if self.peers.values().filter(|p| !p.we_choke).count() < SLOTS {
            self.set_choke(key, false);
        }
    }

    pub(super) fn choke_round(&mut self) {
        let upload = self.shared.config().upload;
        let mut interested: Vec<(f64, PeerKey)> = self
            .peers
            .iter()
            .filter(|(_, p)| upload && p.connected() && p.they_interested)
            .map(|(&k, p)| (p.down.value.max(p.up.value / 4.0), k))
            .collect();
        interested.sort_by(|a, b| b.0.total_cmp(&a.0));
        let mut unchoked: Vec<PeerKey> = interested.iter().take(REGULAR_SLOTS).map(|x| x.1).collect();
        let rest = interested.len().saturating_sub(REGULAR_SLOTS);
        if rest > 0 {
            unchoked.push(interested[REGULAR_SLOTS + rand::random::<u32>() as usize % rest].1);
        }
        let all: Vec<PeerKey> = self.peers.keys().copied().collect();
        for key in all {
            self.set_choke(key, !unchoked.contains(&key));
        }
    }
}
