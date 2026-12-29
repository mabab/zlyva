//! BitTorrent engine built for one job: playing a file while it downloads.
#![forbid(unsafe_code)]

mod bencode;
mod dht;
mod disk;
pub mod guard;
pub mod metainfo;
mod mse;
mod net;
mod picker;
pub mod session;
mod store;
pub mod torrent;
mod tracker;
mod wire;

mod peer;

use std::fmt;

#[derive(Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct InfoHash(pub [u8; 20]);

impl InfoHash {
    /// Accepts 40 hex digits or 32 base32 characters.
    pub fn parse(s: &str) -> Option<InfoHash> {
        let s = s.trim().as_bytes();
        let mut out = [0u8; 20];
        match s.len() {
            40 => {
                for (i, pair) in s.chunks_exact(2).enumerate() {
                    let hi = (pair[0] as char).to_digit(16)?;
                    let lo = (pair[1] as char).to_digit(16)?;
                    out[i] = (hi * 16 + lo) as u8;
                }
            }
            32 => {
                let (mut acc, mut bits, mut i) = (0u32, 0u32, 0usize);
                for &c in s {
                    let v = match c.to_ascii_uppercase() {
                        c @ b'A'..=b'Z' => c - b'A',
                        c @ b'2'..=b'7' => c - b'2' + 26,
                        _ => return None,
                    };
                    acc = (acc << 5) | v as u32;
                    bits += 5;
                    if bits >= 8 {
                        bits -= 8;
                        out[i] = (acc >> bits) as u8;
                        i += 1;
                    }
                }
            }
            _ => return None,
        }
        Some(InfoHash(out))
    }
}

impl fmt::Display for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Our peer id: client code `ZL`, version 0.1, then random characters.
pub fn new_peer_id() -> [u8; 20] {
    let mut id = *b"-ZL0100-............";
    const CHARS: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let random: [u8; 12] = rand::random();
    for (c, r) in id[8..].iter_mut().zip(random) {
        *c = CHARS[r as usize % CHARS.len()];
    }
    id
}

/// Removes anything secret (private-tracker passkeys live in the path and query) from an
/// announce URL before it is logged or shown.
pub fn redact_url(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(u) => {
            let port = u.port().map(|p| format!(":{p}")).unwrap_or_default();
            format!("{}://{}{port}/…", u.scheme(), u.host_str().unwrap_or("?"))
        }
        Err(_) => "…".to_string(),
    }
}
