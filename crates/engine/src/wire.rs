//! Peer wire protocol: BEP 3 messages, fast extension (BEP 6), extension protocol (BEP 10),
//! `ut_metadata` (BEP 9) and `ut_pex` (BEP 11).

use crate::bencode::{self, Value};
use crate::InfoHash;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt};

/// Block size everybody uses; larger requests are refused by most clients.
pub const BLOCK: u32 = 16 * 1024;
/// Largest message accepted: a bitfield for two million pieces still fits.
const MAX_MESSAGE: usize = 512 * 1024;
pub const HANDSHAKE_LEN: usize = 68;
pub const PROTOCOL: &[u8; 20] = b"\x13BitTorrent protocol";

/// Our ids for the extension messages we understand.
pub const EXT_METADATA: u8 = 1;
pub const EXT_PEX: u8 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockRequest {
    pub index: u32,
    pub begin: u32,
    pub length: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Message {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    Bitfield(Bytes),
    Request(BlockRequest),
    Piece { index: u32, begin: u32, data: Bytes },
    Cancel(BlockRequest),
    Port(u16),
    Suggest(u32),
    HaveAll,
    HaveNone,
    Reject(BlockRequest),
    AllowedFast(u32),
    Extended { id: u8, payload: Bytes },
}

#[derive(Debug, Clone, Copy)]
pub struct Handshake {
    pub info_hash: InfoHash,
    pub peer_id: [u8; 20],
    pub extended: bool,
    pub fast: bool,
    pub dht: bool,
}

impl Handshake {
    pub fn encode(&self) -> [u8; HANDSHAKE_LEN] {
        let mut out = [0u8; HANDSHAKE_LEN];
        out[..20].copy_from_slice(PROTOCOL);
        if self.extended {
            out[25] |= 0x10;
        }
        if self.fast {
            out[27] |= 0x04;
        }
        if self.dht {
            out[27] |= 0x01;
        }
        out[28..48].copy_from_slice(&self.info_hash.0);
        out[48..68].copy_from_slice(&self.peer_id);
        out
    }

    pub fn decode(data: &[u8; HANDSHAKE_LEN]) -> io::Result<Handshake> {
        if &data[..20] != PROTOCOL {
            return Err(invalid("not the BitTorrent protocol"));
        }
        Ok(Handshake {
            info_hash: InfoHash(data[28..48].try_into().unwrap()),
            peer_id: data[48..68].try_into().unwrap(),
            extended: data[25] & 0x10 != 0,
            fast: data[27] & 0x04 != 0,
            dht: data[27] & 0x01 != 0,
        })
    }
}

fn invalid(what: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

/// Reads one message. `buf` is reused between calls; piece payloads are split off it without
/// copying.
pub async fn read_message<R: AsyncRead + Unpin>(r: &mut R, buf: &mut BytesMut) -> io::Result<Message> {
    fill(r, buf, 4).await?;
    let len = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
    if len > MAX_MESSAGE {
        return Err(invalid("message too long"));
    }
    buf.advance(4);
    if len == 0 {
        return Ok(Message::KeepAlive);
    }
    fill(r, buf, len).await?;
    let body = buf.split_to(len).freeze();
    decode(body)
}

async fn fill<R: AsyncRead + Unpin>(r: &mut R, buf: &mut BytesMut, want: usize) -> io::Result<()> {
    while buf.len() < want {
        // Read well past the current message so one system call brings several blocks.
        buf.reserve((want - buf.len()).max(64 * 1024));
        if r.read_buf(buf).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    Ok(())
}

pub fn decode(mut body: Bytes) -> io::Result<Message> {
    let id = body.get_u8();
    let need = |n: usize, body: &Bytes| {
        if body.len() == n {
            Ok(())
        } else {
            Err(invalid("wrong message length"))
        }
    };
    let request = |mut b: Bytes| BlockRequest {
        index: b.get_u32(),
        begin: b.get_u32(),
        length: b.get_u32(),
    };
    Ok(match id {
        0 => Message::Choke,
        1 => Message::Unchoke,
        2 => Message::Interested,
        3 => Message::NotInterested,
        4 => {
            need(4, &body)?;
            Message::Have(body.get_u32())
        }
        5 => Message::Bitfield(body),
        6 => {
            need(12, &body)?;
            Message::Request(request(body))
        }
        7 => {
            if body.len() < 8 {
                return Err(invalid("short piece message"));
            }
            let index = body.get_u32();
            let begin = body.get_u32();
            Message::Piece { index, begin, data: body }
        }
        8 => {
            need(12, &body)?;
            Message::Cancel(request(body))
        }
        9 => {
            need(2, &body)?;
            Message::Port(body.get_u16())
        }
        13 => {
            need(4, &body)?;
            Message::Suggest(body.get_u32())
        }
        14 => Message::HaveAll,
        15 => Message::HaveNone,
        16 => {
            need(12, &body)?;
            Message::Reject(request(body))
        }
        17 => {
            need(4, &body)?;
            Message::AllowedFast(body.get_u32())
        }
        20 => {
            if body.is_empty() {
                return Err(invalid("empty extension message"));
            }
            let id = body.get_u8();
            Message::Extended { id, payload: body }
        }
        // Unknown messages (e.g. BEP 52 hashes) are ignored rather than fatal.
        _ => Message::KeepAlive,
    })
}

pub fn encode(msg: &Message, out: &mut BytesMut) {
    let start = out.len();
    out.put_u32(0);
    let request = |out: &mut BytesMut, id: u8, r: &BlockRequest| {
        out.put_u8(id);
        out.put_u32(r.index);
        out.put_u32(r.begin);
        out.put_u32(r.length);
    };
    match msg {
        Message::KeepAlive => {}
        Message::Choke => out.put_u8(0),
        Message::Unchoke => out.put_u8(1),
        Message::Interested => out.put_u8(2),
        Message::NotInterested => out.put_u8(3),
        Message::Have(i) => {
            out.put_u8(4);
            out.put_u32(*i);
        }
        Message::Bitfield(b) => {
            out.put_u8(5);
            out.put_slice(b);
        }
        Message::Request(r) => request(out, 6, r),
        Message::Piece { index, begin, data } => {
            out.put_u8(7);
            out.put_u32(*index);
            out.put_u32(*begin);
            out.put_slice(data);
        }
        Message::Cancel(r) => request(out, 8, r),
        Message::Port(p) => {
            out.put_u8(9);
            out.put_u16(*p);
        }
        Message::Suggest(i) => {
            out.put_u8(13);
            out.put_u32(*i);
        }
        Message::HaveAll => out.put_u8(14),
        Message::HaveNone => out.put_u8(15),
        Message::Reject(r) => request(out, 16, r),
        Message::AllowedFast(i) => {
            out.put_u8(17);
            out.put_u32(*i);
        }
        Message::Extended { id, payload } => {
            out.put_u8(20);
            out.put_u8(*id);
            out.put_slice(payload);
        }
    }
    let len = (out.len() - start - 4) as u32;
    out[start..start + 4].copy_from_slice(&len.to_be_bytes());
}

/// The BEP 10 handshake dictionary.
#[derive(Debug, Default, Clone)]
pub struct ExtHandshake {
    pub ut_metadata: Option<u8>,
    pub ut_pex: Option<u8>,
    pub metadata_size: Option<usize>,
    /// How many requests the peer will queue.
    pub reqq: Option<u32>,
}

impl ExtHandshake {
    pub fn parse(payload: Bytes) -> Option<ExtHandshake> {
        let (v, _) = bencode::decode_prefix(payload).ok()?;
        let id = |name: &str| {
            v.get("m")?
                .get(name)?
                .int()
                .and_then(|n| u8::try_from(n).ok())
                .filter(|&n| n != 0)
        };
        Some(ExtHandshake {
            ut_metadata: id("ut_metadata"),
            ut_pex: id("ut_pex"),
            metadata_size: v
                .get("metadata_size")
                .and_then(Value::int)
                .and_then(|n| usize::try_from(n).ok()),
            reqq: v.get("reqq").and_then(Value::int).and_then(|n| u32::try_from(n).ok()),
        })
    }

    pub fn encode(metadata_size: Option<usize>, port: u16, pex: bool) -> Bytes {
        let mut m = vec![("ut_metadata", Value::Int(EXT_METADATA as i64))];
        if pex {
            m.push(("ut_pex", Value::Int(EXT_PEX as i64)));
        }
        let version = concat!("zlyva ", env!("CARGO_PKG_VERSION"));
        let mut d = vec![
            ("m", bencode::dict(m)),
            ("reqq", Value::Int(500)),
            ("v", bencode::bytes(version.as_bytes())),
        ];
        if port != 0 {
            d.push(("p", Value::Int(port as i64)));
        }
        if let Some(n) = metadata_size {
            d.push(("metadata_size", Value::Int(n as i64)));
        }
        bencode::dict(d).encode().into()
    }
}

/// Size of one `ut_metadata` chunk.
pub const METADATA_CHUNK: usize = 16 * 1024;

#[derive(Debug)]
pub enum MetadataMessage {
    Request(usize),
    Data { piece: usize, total: usize, data: Bytes },
    Reject(usize),
}

impl MetadataMessage {
    pub fn parse(payload: Bytes) -> Option<MetadataMessage> {
        let (v, used) = bencode::decode_prefix(payload.clone()).ok()?;
        let piece = usize::try_from(v.get("piece")?.int()?).ok()?;
        match v.get("msg_type")?.int()? {
            0 => Some(MetadataMessage::Request(piece)),
            1 => Some(MetadataMessage::Data {
                piece,
                total: usize::try_from(v.get("total_size")?.int()?).ok()?,
                data: payload.slice(used..),
            }),
            2 => Some(MetadataMessage::Reject(piece)),
            _ => None,
        }
    }

    pub fn encode(&self) -> Bytes {
        let (kind, piece, extra) = match self {
            MetadataMessage::Request(p) => (0, *p, None),
            MetadataMessage::Data { piece, total, data } => (1, *piece, Some((*total, data))),
            MetadataMessage::Reject(p) => (2, *p, None),
        };
        let mut out = bencode::dict([("msg_type", Value::Int(kind)), ("piece", Value::Int(piece as i64))]);
        if let (Value::Dict(d), Some((total, _))) = (&mut out, extra) {
            d.insert(Bytes::from_static(b"total_size"), Value::Int(total as i64));
        }
        let mut bytes = out.encode();
        if let Some((_, data)) = extra {
            bytes.extend_from_slice(data);
        }
        bytes.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn messages_round_trip_through_a_stream() {
        let req = BlockRequest { index: 7, begin: 16384, length: 16384 };
        let messages = [
            Message::KeepAlive,
            Message::Unchoke,
            Message::Have(3),
            Message::Request(req),
            Message::Piece { index: 1, begin: 0, data: Bytes::from_static(b"abc") },
            Message::Reject(req),
            Message::Extended { id: 1, payload: Bytes::from_static(b"de") },
        ];
        let mut out = BytesMut::new();
        for m in &messages {
            encode(m, &mut out);
        }
        let mut reader = &out[..];
        let mut buf = BytesMut::new();
        for m in &messages {
            assert_eq!(&read_message(&mut reader, &mut buf).await.unwrap(), m);
        }
        assert!(read_message(&mut reader, &mut buf).await.is_err());
    }

    #[test]
    fn oversized_and_malformed_messages_are_errors() {
        assert!(decode(Bytes::from_static(&[4, 0, 0])).is_err());
        assert!(decode(Bytes::from_static(&[6, 0])).is_err());
        let data = MetadataMessage::Data { piece: 2, total: 40, data: Bytes::from_static(b"xyz") };
        match MetadataMessage::parse(data.encode()) {
            Some(MetadataMessage::Data { piece: 2, total: 40, data }) => assert_eq!(&data[..], b"xyz"),
            other => panic!("{other:?}"),
        }
    }
}
