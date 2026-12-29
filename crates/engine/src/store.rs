//! Piece data: what is held in memory (and on the optional disk tier), and how much of the
//! budget it takes. Every byte of torrent data the engine keeps is accounted here.

use crate::metainfo::Info;
use crate::wire::{BlockRequest, BLOCK};
use bytes::Bytes;
use std::collections::BTreeSet;
use std::sync::Arc;

pub struct Partial {
    pub buf: Vec<u8>,
    pub received: Vec<bool>,
    left: u32,
    /// Where each block came from, for blaming a failed hash.
    senders: Vec<u32>,
}

enum Slot {
    Empty,
    Partial(Box<Partial>),
    /// The buffer is with the hashing task.
    Verifying(Vec<u32>),
    /// Verified. `None` when the data is only on disk.
    Ready(Option<Bytes>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disk {
    None,
    /// A file left by an earlier run; checked before first use.
    Unverified,
    Saved,
}

struct Piece {
    slot: Slot,
    disk: Disk,
    used: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Written {
    Stored,
    /// That was the last missing block: verify the piece.
    Completed,
    /// Already had it, or the piece is not being assembled.
    Unwanted,
    /// Offset or length do not match a block of this piece.
    Invalid,
}

pub struct Store {
    info: Arc<Info>,
    pieces: Vec<Piece>,
    /// Pieces that take memory, so eviction never scans the whole torrent.
    resident: BTreeSet<u32>,
    on_disk: BTreeSet<u32>,
    ram: u64,
    disk_bytes: u64,
    clock: u64,
}

impl Store {
    pub fn new(info: Arc<Info>) -> Store {
        let pieces = (0..info.piece_count())
            .map(|_| Piece { slot: Slot::Empty, disk: Disk::None, used: 0 })
            .collect();
        Store {
            info,
            pieces,
            resident: BTreeSet::new(),
            on_disk: BTreeSet::new(),
            ram: 0,
            disk_bytes: 0,
            clock: 0,
        }
    }

    pub fn info(&self) -> &Arc<Info> {
        &self.info
    }

    pub fn ram_bytes(&self) -> u64 {
        self.ram
    }

    pub fn disk_bytes(&self) -> u64 {
        self.disk_bytes
    }

    pub fn blocks(&self, index: u32) -> u32 {
        self.info.piece_size(index).div_ceil(BLOCK)
    }

    /// Blocks of a missing piece that have not arrived.
    pub fn blocks_left(&self, index: u32) -> u32 {
        match &self.pieces[index as usize].slot {
            Slot::Partial(p) => p.left,
            _ => self.blocks(index),
        }
    }

    pub fn request(&self, index: u32, block: u32) -> BlockRequest {
        BlockRequest { index, begin: block * BLOCK, length: self.block_length(index, block) }
    }

    pub fn block_length(&self, index: u32, block: u32) -> u32 {
        (self.info.piece_size(index) - block * BLOCK).min(BLOCK)
    }

    /// Verified, whether in memory or on disk.
    pub fn has(&self, index: u32) -> bool {
        let p = &self.pieces[index as usize];
        matches!(p.slot, Slot::Ready(_)) || p.disk != Disk::None
    }

    /// Verified and therefore safe to announce and upload.
    pub fn verified(&self, index: u32) -> bool {
        matches!(self.pieces[index as usize].slot, Slot::Ready(_)) || self.pieces[index as usize].disk == Disk::Saved
    }

    pub fn disk(&self, index: u32) -> Disk {
        self.pieces[index as usize].disk
    }

    pub fn is_partial(&self, index: u32) -> bool {
        matches!(self.pieces[index as usize].slot, Slot::Partial(_))
    }

    pub fn is_verifying(&self, index: u32) -> bool {
        matches!(self.pieces[index as usize].slot, Slot::Verifying(_))
    }

    /// Whether blocks of this piece still have to be fetched.
    pub fn missing(&self, index: u32) -> bool {
        !self.has(index) && !self.is_verifying(index)
    }

    pub fn block_received(&self, index: u32, block: u32) -> bool {
        match &self.pieces[index as usize].slot {
            Slot::Partial(p) => p.received[block as usize],
            Slot::Empty => self.pieces[index as usize].disk != Disk::None,
            _ => true,
        }
    }

    /// Bytes received towards piece `index`.
    pub fn received_bytes(&self, index: u32) -> u64 {
        match &self.pieces[index as usize].slot {
            Slot::Partial(p) => p
                .received
                .iter()
                .enumerate()
                .filter(|(_, r)| **r)
                .map(|(b, _)| self.block_length(index, b as u32) as u64)
                .sum(),
            _ if self.has(index) => self.info.piece_size(index) as u64,
            _ => 0,
        }
    }

    pub fn resident(&self) -> impl Iterator<Item = u32> + '_ {
        self.resident.iter().copied()
    }

    pub fn saved(&self) -> impl Iterator<Item = u32> + '_ {
        self.on_disk.iter().copied()
    }

    pub fn used(&self, index: u32) -> u64 {
        self.pieces[index as usize].used
    }

    pub fn touch(&mut self, index: u32) {
        self.clock += 1;
        self.pieces[index as usize].used = self.clock;
    }

    /// Starts assembling a piece. The caller has made room in the budget.
    pub fn open(&mut self, index: u32) {
        if self.is_partial(index) || !self.missing(index) {
            return;
        }
        let size = self.info.piece_size(index);
        let blocks = self.blocks(index);
        self.ram += size as u64;
        self.resident.insert(index);
        self.pieces[index as usize].slot = Slot::Partial(Box::new(Partial {
            buf: vec![0; size as usize],
            received: vec![false; blocks as usize],
            left: blocks,
            senders: vec![0; blocks as usize],
        }));
        self.touch(index);
    }

    pub fn write_block(&mut self, index: u32, begin: u32, data: &[u8], sender: u32) -> Written {
        if index >= self.info.piece_count() || begin % BLOCK != 0 {
            return Written::Invalid;
        }
        let block = begin / BLOCK;
        if block >= self.blocks(index) || data.len() != self.block_length(index, block) as usize {
            return Written::Invalid;
        }
        let Slot::Partial(p) = &mut self.pieces[index as usize].slot else {
            return Written::Unwanted;
        };
        if p.received[block as usize] {
            return Written::Unwanted;
        }
        p.buf[begin as usize..begin as usize + data.len()].copy_from_slice(data);
        p.received[block as usize] = true;
        p.left -= 1;
        p.senders[block as usize] = sender;
        if p.left == 0 {
            Written::Completed
        } else {
            Written::Stored
        }
    }

    /// Hands the assembled buffer to the hashing task.
    pub fn take_for_verification(&mut self, index: u32) -> Option<Vec<u8>> {
        let slot = &mut self.pieces[index as usize].slot;
        match std::mem::replace(slot, Slot::Empty) {
            Slot::Partial(p) => {
                *slot = Slot::Verifying(p.senders);
                Some(p.buf)
            }
            other => {
                *slot = other;
                None
            }
        }
    }

    /// The hash matched.
    pub fn verification_passed(&mut self, index: u32, data: Bytes) {
        if self.is_verifying(index) {
            self.pieces[index as usize].slot = Slot::Ready(Some(data));
            self.touch(index);
        }
    }

    /// The hash did not match: the data is gone. Returns the sender of each block.
    pub fn verification_failed(&mut self, index: u32) -> Vec<u32> {
        let slot = &mut self.pieces[index as usize].slot;
        match std::mem::replace(slot, Slot::Empty) {
            Slot::Verifying(senders) => {
                self.ram -= self.info.piece_size(index) as u64;
                self.resident.remove(&index);
                senders
            }
            other => {
                *slot = other;
                Vec::new()
            }
        }
    }

    /// What has arrived of a piece still being assembled, from `offset` up to the first block
    /// that has not. Not verified yet.
    pub fn partial(&self, index: u32, offset: usize) -> Option<&[u8]> {
        let Slot::Partial(p) = &self.pieces[index as usize].slot else {
            return None;
        };
        let block = BLOCK as usize;
        let first = offset / block;
        let ready = p.received.get(first..)?.iter().take_while(|&&r| r).count();
        let end = ((first + ready) * block).min(p.buf.len());
        (end > offset).then(|| &p.buf[offset..end])
    }

    pub fn get(&self, index: u32) -> Option<&Bytes> {
        match &self.pieces[index as usize].slot {
            Slot::Ready(Some(data)) => Some(data),
            _ => None,
        }
    }

    /// A piece read back from disk and checked.
    pub fn loaded(&mut self, index: u32, data: Bytes) {
        let size = self.info.piece_size(index) as u64;
        let p = &mut self.pieces[index as usize];
        if p.disk == Disk::None {
            return;
        }
        p.disk = Disk::Saved;
        if !matches!(p.slot, Slot::Ready(Some(_))) {
            if matches!(p.slot, Slot::Partial(_)) {
                self.ram -= size;
            }
            p.slot = Slot::Ready(Some(data));
            self.ram += size;
            self.resident.insert(index);
        }
        self.touch(index);
    }

    /// Drops the in-memory copy (or the half-assembled buffer). A disk copy stays.
    pub fn evict(&mut self, index: u32) {
        let size = self.info.piece_size(index) as u64;
        let p = &mut self.pieces[index as usize];
        match p.slot {
            // The hashing task owns the buffer; it is released when the verdict arrives.
            Slot::Verifying(_) | Slot::Empty => return,
            Slot::Ready(None) => return,
            Slot::Ready(Some(_)) if p.disk == Disk::Saved => p.slot = Slot::Ready(None),
            Slot::Ready(Some(_)) | Slot::Partial(_) => p.slot = Slot::Empty,
        }
        self.ram -= size;
        self.resident.remove(&index);
    }

    pub fn set_disk(&mut self, index: u32, state: Disk) {
        let size = self.info.piece_size(index) as u64;
        let p = &mut self.pieces[index as usize];
        let was = p.disk != Disk::None;
        p.disk = state;
        if state == Disk::None {
            if matches!(p.slot, Slot::Ready(None)) {
                p.slot = Slot::Empty;
            }
            if was {
                self.on_disk.remove(&index);
                self.disk_bytes -= size;
            }
        } else if !was {
            self.on_disk.insert(index);
            self.disk_bytes += size;
        }
    }

    /// A file for this piece was found on disk. Ignored unless nothing of it is in memory.
    pub fn found_on_disk(&mut self, index: u32) {
        if matches!(self.pieces[index as usize].slot, Slot::Empty) && self.pieces[index as usize].disk == Disk::None {
            self.set_disk(index, Disk::Unverified);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bencode::{self, Value};

    pub(crate) fn info(total: u64, piece: u32) -> Arc<Info> {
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

    #[test]
    fn a_piece_can_be_read_as_far_as_it_has_arrived() {
        let block = BLOCK as usize;
        let mut store = Store::new(info(100_000, 65_536));
        store.open(0);
        assert_eq!(store.partial(0, 0), None);
        store.write_block(0, 0, &vec![1; block], 1);
        store.write_block(0, 2 * BLOCK, &vec![3; block], 1);
        assert_eq!(store.partial(0, 10).map(<[u8]>::len), Some(block - 10));
        assert_eq!(store.partial(0, block), None);
        assert_eq!(store.partial(0, 2 * block + 1).map(<[u8]>::len), Some(block - 1));
        store.write_block(0, BLOCK, &vec![2; block], 1);
        assert_eq!(store.partial(0, 0).map(<[u8]>::len), Some(3 * block));
    }

    #[test]
    fn loading_over_a_half_assembled_piece_counts_it_once() {
        let mut s = Store::new(info(65536, 32768));
        s.open(0);
        s.set_disk(0, Disk::Saved);
        s.loaded(0, vec![0; 32768].into());
        s.evict(0);
        assert_eq!(s.ram_bytes(), 0);
    }

    #[test]
    fn memory_follows_the_life_of_a_piece() {
        let mut s = Store::new(info(100_000, 32 * 1024));
        s.open(0);
        assert_eq!(s.ram_bytes(), 32768);
        assert_eq!(s.write_block(0, 0, &[1; 16384], 1), Written::Stored);
        assert_eq!(s.write_block(0, 0, &[1; 16384], 2), Written::Unwanted);
        assert_eq!(s.write_block(0, 5, &[1; 16384], 2), Written::Invalid);
        assert_eq!(s.write_block(0, 16384, &[1; 10], 2), Written::Invalid);
        assert_eq!(s.write_block(0, 16384, &[2; 16384], 2), Written::Completed);
        let buf = s.take_for_verification(0).unwrap();
        s.evict(0); // ignored while hashing
        assert_eq!(s.ram_bytes(), 32768);
        assert_eq!(s.verification_failed(0), [1, 2]);
        assert_eq!(s.ram_bytes(), 0);
        s.open(0);
        s.write_block(0, 0, &buf[..16384], 1);
        s.write_block(0, 16384, &buf[16384..], 1);
        let buf = s.take_for_verification(0).unwrap();
        s.verification_passed(0, buf.into());
        assert!(s.has(0) && s.get(0).is_some());
        s.set_disk(0, Disk::Saved);
        s.evict(0);
        assert!(s.has(0) && s.get(0).is_none());
        assert_eq!((s.ram_bytes(), s.disk_bytes()), (0, 32768));
        s.set_disk(0, Disk::None);
        assert!(!s.has(0));
        // the last piece is short
        s.open(3);
        assert_eq!(s.ram_bytes(), 100_000 - 3 * 32768);
    }
}
