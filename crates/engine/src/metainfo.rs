//! `.torrent` files, info dictionaries received from peers, and magnet links (BEP 3, 9, 12,
//! 27, 47).

use crate::bencode::{self, Value};
use crate::InfoHash;
use bytes::Bytes;
use sha1::{Digest, Sha1};
use std::net::SocketAddr;
use std::sync::Arc;

/// Largest piece size accepted. Real torrents stop at 16–32 MiB; a bigger value would let a
/// hostile torrent make us allocate without bound.
pub const MAX_PIECE_LENGTH: u64 = 64 << 20;
/// Trackers kept for one torrent, wherever they come from.
pub const MAX_TRACKERS: usize = 64;
/// Largest `.torrent` / info dictionary accepted.
pub const MAX_METADATA: usize = 16 << 20;
/// Bounds on the file list: far beyond any film or series, small enough to hold in memory.
const MAX_FILES: usize = 50_000;
const MAX_PATH_BYTES: usize = 4 << 20;
const MAX_DEPTH: usize = 32;
const MAX_NAME: usize = 255;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("torrent file: {0}")]
    Invalid(&'static str),
    #[error("torrent file: {0}")]
    Bencode(#[from] bencode::Error),
    #[error("magnet link: {0}")]
    Magnet(&'static str),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    /// Path inside the torrent, `/`-separated, starting with the torrent name. Only used for
    /// display and matching — never as a filesystem path.
    pub path: String,
    pub length: u64,
    /// Position of the file's first byte in the torrent's byte stream.
    pub offset: u64,
}

impl FileEntry {
    pub fn name(&self) -> &str {
        self.path.rsplit('/').next().unwrap_or(&self.path)
    }
}

/// Everything known once the info dictionary is in hand.
#[derive(Debug)]
pub struct Info {
    pub info_hash: InfoHash,
    pub name: String,
    pub piece_length: u32,
    pub pieces: Vec<[u8; 20]>,
    pub total_length: u64,
    /// Files a player can ask for, in TorrServer's order (file id = index + 1). Padding
    /// files are left out.
    pub files: Vec<FileEntry>,
    pub private: bool,
    /// The raw info dictionary, served to other peers through `ut_metadata`.
    pub raw: Bytes,
}

impl Info {
    pub fn piece_count(&self) -> u32 {
        self.pieces.len() as u32
    }

    /// Length of piece `index` (the last one is usually shorter).
    pub fn piece_size(&self, index: u32) -> u32 {
        let start = index as u64 * self.piece_length as u64;
        (self.total_length - start).min(self.piece_length as u64) as u32
    }

    pub fn piece_of(&self, offset: u64) -> u32 {
        (offset / self.piece_length as u64) as u32
    }

    /// Parses an info dictionary and checks it against `expected` when given.
    pub fn parse(raw: Bytes, expected: Option<InfoHash>) -> Result<Arc<Info>, Error> {
        if raw.len() > MAX_METADATA {
            return Err(Error::Invalid("info dictionary too large"));
        }
        let info_hash = InfoHash(Sha1::digest(&raw).into());
        if expected.is_some_and(|h| h != info_hash) {
            return Err(Error::Invalid("info hash does not match"));
        }
        let v = bencode::decode(raw.clone())?;

        let name = text(v.get("name.utf-8").or_else(|| v.get("name")))
            .map(|s| clean_component(&s))
            .filter(|s| !s.is_empty())
            .ok_or(Error::Invalid("no name"))?;
        let piece_length = v
            .get("piece length")
            .and_then(Value::int)
            .filter(|&n| n >= 1024 && n as u64 <= MAX_PIECE_LENGTH)
            .ok_or(Error::Invalid("bad piece length"))? as u32;
        let hashes = v
            .get("pieces")
            .and_then(Value::bytes)
            .filter(|b| !b.is_empty() && b.len() % 20 == 0)
            .ok_or(Error::Invalid("no v1 piece hashes (BitTorrent v2-only is not supported)"))?;
        let pieces: Vec<[u8; 20]> = hashes
            .chunks_exact(20)
            .map(|c| c.try_into().unwrap())
            .collect();

        let mut files = Vec::new();
        let mut total = 0u64;
        match v.get("files").and_then(Value::list) {
            Some(list) => {
                if list.len() > MAX_FILES {
                    return Err(Error::Invalid("too many files"));
                }
                let mut path_bytes = 0;
                for f in list {
                    let length = file_length(f)?;
                    let parts = f
                        .get("path.utf-8")
                        .or_else(|| f.get("path"))
                        .and_then(Value::list)
                        .ok_or(Error::Invalid("file without a path"))?;
                    if parts.len() > MAX_DEPTH {
                        return Err(Error::Invalid("path too deep"));
                    }
                    let mut path = name.clone();
                    for part in parts {
                        let part = clean_component(
                            &text(Some(part)).ok_or(Error::Invalid("bad path component"))?,
                        );
                        if !part.is_empty() {
                            path.push('/');
                            path.push_str(&part);
                        }
                    }
                    path_bytes += path.len();
                    if path_bytes > MAX_PATH_BYTES {
                        return Err(Error::Invalid("file list too large"));
                    }
                    let padding = f
                        .get("attr")
                        .and_then(Value::bytes)
                        .is_some_and(|a| a.contains(&b'p'));
                    if !padding {
                        files.push(FileEntry {
                            path,
                            length,
                            offset: total,
                        });
                    }
                    total = total.checked_add(length).ok_or(Error::Invalid("too large"))?;
                }
            }
            None => {
                total = file_length(&v)?;
                files.push(FileEntry {
                    path: name.clone(),
                    length: total,
                    offset: 0,
                });
            }
        }
        let expected_pieces = total.div_ceil(piece_length as u64);
        if total == 0 || expected_pieces != pieces.len() as u64 {
            return Err(Error::Invalid("piece count does not match file sizes"));
        }
        files.sort_by(|a, b| torrserver_order(&a.path, &b.path));

        Ok(Arc::new(Info {
            info_hash,
            name,
            piece_length,
            pieces,
            total_length: total,
            files,
            private: v.get("private").and_then(Value::int) == Some(1),
            raw,
        }))
    }
}

fn file_length(v: &Value) -> Result<u64, Error> {
    v.get("length")
        .and_then(Value::int)
        .and_then(|n| u64::try_from(n).ok())
        .filter(|&n| n < 1 << 50)
        .ok_or(Error::Invalid("bad file length"))
}

fn text(v: Option<&Value>) -> Option<String> {
    v.and_then(Value::bytes)
        .map(|b| String::from_utf8_lossy(b).into_owned())
}

/// Drops separators, `.`/`..` and control characters from one path component, and cuts it to
/// the longest name a file system takes.
fn clean_component(s: &str) -> String {
    let mut s: String = s
        .chars()
        .filter(|c| !c.is_control())
        .map(|c| if c == '/' || c == '\\' { '_' } else { c })
        .collect();
    s.truncate(s.floor_char_boundary(MAX_NAME));
    if s == "." || s == ".." {
        String::new()
    } else {
        s
    }
}

/// Port of TorrServer's `utils.CompareStrings`: numbers that follow a common prefix are
/// compared by value, so file ids match TorrServer's.
pub fn torrserver_order(a: &str, b: &str) -> std::cmp::Ordering {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let mut prefix = a.iter().zip(b).take_while(|(x, y)| x == y).count();
    while prefix > 0 && a[prefix - 1].is_ascii_digit() {
        prefix -= 1;
    }
    let (ra, rb) = (&a[prefix..], &b[prefix..]);
    let number = |s: &[u8]| -> Option<i64> {
        let n = s.iter().take_while(|c| c.is_ascii_digit()).count();
        std::str::from_utf8(&s[..n]).ok()?.parse().ok()
    };
    match (number(ra), number(rb)) {
        (Some(x), Some(y)) if x != y => x.cmp(&y),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        _ => ra.cmp(rb),
    }
}

/// What a `.torrent` file carries besides the info dictionary.
#[derive(Debug)]
pub struct TorrentFile {
    pub info: Arc<Info>,
    /// Announce URLs, tier order preserved, duplicates removed.
    pub trackers: Vec<String>,
}

pub fn parse_torrent(data: Bytes) -> Result<TorrentFile, Error> {
    if data.len() > MAX_METADATA {
        return Err(Error::Invalid("file too large"));
    }
    let v = bencode::decode(data.clone())?;
    let raw = bencode::raw_entry(&data, "info").ok_or(Error::Invalid("no info dictionary"))?;
    let info = Info::parse(raw, None)?;
    let mut trackers = Vec::new();
    let tiers = v.get("announce-list").and_then(Value::list).unwrap_or(&[]);
    for tracker in tiers
        .iter()
        .flat_map(|t| t.list().unwrap_or(&[]))
        .chain(v.get("announce"))
    {
        push_unique(&mut trackers, tracker.str());
    }
    Ok(TorrentFile { info, trackers })
}

fn push_unique(list: &mut Vec<String>, url: Option<&str>) {
    if let Some(url) = url {
        let url = url.trim();
        if !url.is_empty() && !list.iter().any(|u| u == url) && list.len() < MAX_TRACKERS {
            list.push(url.to_string());
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct Magnet {
    pub info_hash: InfoHash,
    pub name: Option<String>,
    pub trackers: Vec<String>,
    /// `x.pe` peers (BEP 9).
    pub peers: Vec<SocketAddr>,
}

/// Parses `magnet:?…` or a bare 40-hex / 32-base32 info hash.
pub fn parse_magnet(link: &str) -> Result<Magnet, Error> {
    let link = link.trim();
    if let Some(info_hash) = InfoHash::parse(link) {
        return Ok(Magnet {
            info_hash,
            ..Default::default()
        });
    }
    let query = link
        .strip_prefix("magnet:?")
        .ok_or(Error::Magnet("not a magnet link or info hash"))?;
    let mut magnet = Magnet::default();
    let mut hash = None;
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        // `xt.1`, `tr.2` are numbered repeats; `x.pe` is a key of its own.
        let key = match &*key {
            "x.pe" => "x.pe",
            k => k.split('.').next().unwrap_or(k),
        };
        match key {
            "xt" => {
                if let Some(h) = value.strip_prefix("urn:btih:") {
                    hash = InfoHash::parse(h).or(hash);
                }
            }
            "dn" => magnet.name = Some(value.chars().filter(|c| !c.is_control()).collect()),
            "tr" => push_unique(&mut magnet.trackers, Some(&value)),
            "x.pe" => {
                if let Ok(addr) = value.parse() {
                    magnet.peers.push(addr);
                }
            }
            _ => {}
        }
    }
    magnet.info_hash = hash.ok_or(Error::Magnet("no BitTorrent v1 info hash"))?;
    Ok(magnet)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info_bytes(files: &[(&str, u64)], piece: u64) -> Bytes {
        let total: u64 = files.iter().map(|f| f.1).sum();
        let list = files
            .iter()
            .map(|(path, len)| {
                bencode::dict([
                    ("length", Value::Int(*len as i64)),
                    (
                        "path",
                        Value::List(path.split('/').map(|p| bencode::bytes(p.as_bytes())).collect()),
                    ),
                ])
            })
            .collect();
        bencode::dict([
            ("files", Value::List(list)),
            ("name", bencode::bytes(b"Show")),
            ("piece length", Value::Int(piece as i64)),
            (
                "pieces",
                bencode::bytes(&vec![0u8; total.div_ceil(piece) as usize * 20]),
            ),
        ])
        .encode()
        .into()
    }

    #[test]
    fn files_are_ordered_like_torrserver_and_offsets_follow_the_torrent() {
        let info = Info::parse(
            info_bytes(&[("E10.mkv", 3000), ("E2.mkv", 5000), ("../E1.mkv", 100)], 1024),
            None,
        )
        .unwrap();
        let paths: Vec<_> = info.files.iter().map(|f| (f.path.as_str(), f.offset)).collect();
        assert_eq!(
            paths,
            [("Show/E1.mkv", 8000), ("Show/E2.mkv", 3000), ("Show/E10.mkv", 0)]
        );
        assert_eq!(info.piece_count(), 8);
        assert_eq!(info.piece_size(7), 8100 - 7 * 1024);
    }

    #[test]
    fn wrong_hash_and_piece_count_are_rejected() {
        let raw = info_bytes(&[("a", 4096)], 1024);
        assert!(Info::parse(raw.clone(), Some(InfoHash([1; 20]))).is_err());
        let mut v = bencode::decode(raw).unwrap();
        if let Value::Dict(d) = &mut v {
            d.insert(Bytes::from_static(b"pieces"), bencode::bytes(&[0u8; 20]));
        }
        assert!(Info::parse(v.encode().into(), None).is_err());
    }

    #[test]
    fn names_that_would_eat_memory_are_refused() {
        let long = "n".repeat(100_000);
        let files: Vec<(&str, u64)> = vec![(&long, 1); 20_000];
        assert!(Info::parse(info_bytes(&files, 1024), None).is_err());
        let info = Info::parse(info_bytes(&[(&long, 10)], 1024), None).unwrap();
        assert_eq!(info.files[0].path.len(), "Show/".len() + MAX_NAME);
    }

    #[test]
    fn magnets() {
        let m = parse_magnet(
            "magnet:?xt=urn:btih:08ada5a7a6183aae1e09d831df6748d566095a10&dn=Sintel&tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337&x.pe=127.0.0.1:5000",
        )
        .unwrap();
        assert_eq!(m.info_hash.to_string(), "08ada5a7a6183aae1e09d831df6748d566095a10");
        assert_eq!(m.name.as_deref(), Some("Sintel"));
        assert_eq!(m.trackers, ["udp://tracker.opentrackr.org:1337"]);
        assert_eq!(m.peers.len(), 1);
        // base32 form of the same hash
        let b = parse_magnet("magnet:?xt=urn:btih:BCW2LJ5GDA5K4HQJ3AY56Z2I2VTASWQQ").unwrap();
        assert_eq!(b.info_hash, m.info_hash);
        assert!(parse_magnet("http://example.com").is_err());
    }
}
