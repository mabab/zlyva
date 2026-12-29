//! Who sent which data, so that a piece failing its hash can be laid at somebody's door.

use super::pieces::sha1_of;
use crate::wire::BLOCK;
use std::collections::HashMap;
use std::net::IpAddr;

#[derive(Default)]
pub(super) struct Senders {
    /// Addresses blocks have come from; a block's sender is an index here, so that it outlives
    /// the connection.
    addresses: Vec<IpAddr>,
    /// Blocks of pieces that failed their hash with several senders, to be compared with an
    /// intact copy.
    suspects: HashMap<u32, Vec<(IpAddr, [u8; 20])>>,
}

/// What a damaged piece tells.
#[derive(Debug, PartialEq)]
pub(super) enum Damage {
    Nothing,
    /// One address sent all of it.
    Guilty(IpAddr),
    /// Several did and cannot be told apart yet.
    Unclear,
}

impl Senders {
    /// The number blocks from this address are marked with.
    pub fn number(&mut self, ip: IpAddr) -> u32 {
        let known = self.addresses.iter().position(|&a| a == ip);
        known.unwrap_or_else(|| {
            self.addresses.push(ip);
            self.addresses.len() - 1
        }) as u32
    }

    /// `numbers` are those of the senders, block by block.
    pub fn failed(&mut self, piece: u32, numbers: &[u32], data: &[u8]) -> Damage {
        let Some(&first) = numbers.first() else { return Damage::Nothing };
        let first = self.addresses[first as usize];
        if numbers.iter().all(|&n| self.addresses[n as usize] == first) {
            self.suspects.remove(&piece);
            return Damage::Guilty(first);
        }
        let blocks = data.chunks(BLOCK as usize).zip(numbers);
        let record = blocks.map(|(block, &n)| (self.addresses[n as usize], sha1_of(block))).collect();
        self.suspects.insert(piece, record);
        Damage::Unclear
    }

    /// The piece arrived intact: these had sent something else for one of its blocks.
    pub fn passed(&mut self, piece: u32, data: &[u8]) -> Vec<IpAddr> {
        let Some(records) = self.suspects.remove(&piece) else { return Vec::new() };
        let mut guilty: Vec<IpAddr> = records
            .iter()
            .zip(data.chunks(BLOCK as usize))
            .filter(|((_, sent), good)| *sent != sha1_of(good))
            .map(|((ip, _), _)| *ip)
            .collect();
        guilty.sort_unstable();
        guilty.dedup();
        guilty
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lone_sender_is_guilty_at_once_and_one_of_several_once_the_piece_arrives_intact() {
        let mut senders = Senders::default();
        let (honest, liar): (IpAddr, IpAddr) = ("10.0.0.1".parse().unwrap(), "10.0.0.2".parse().unwrap());
        let (a, b) = (senders.number(honest), senders.number(liar));
        assert_eq!(senders.number(honest), a);
        let block = BLOCK as usize;
        let good = vec![1u8; 2 * block];
        let mut bad = good.clone();
        bad[block..].fill(2);
        assert_eq!(senders.failed(0, &[b, b], &bad), Damage::Guilty(liar));
        assert_eq!(senders.failed(1, &[a, b], &bad), Damage::Unclear);
        assert_eq!(senders.passed(1, &good), [liar]);
        assert!(senders.passed(1, &good).is_empty());
        assert_eq!(senders.failed(2, &[], &bad), Damage::Nothing);
    }
}
