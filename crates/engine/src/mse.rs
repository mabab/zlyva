//! Message Stream Encryption (the "protocol encryption" most clients speak). It hides the
//! BitTorrent handshake from traffic shapers and lets us talk to peers that require it; it is
//! not a security boundary.

use crate::InfoHash;
use bytes::BytesMut;
use num_bigint::BigUint;
use sha1::{Digest, Sha1};
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

/// The 768-bit prime every implementation uses.
const PRIME: &[u8] = b"FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563";
const KEY_LEN: usize = 96;
const VC: [u8; 8] = [0; 8];
const CRYPTO_PLAIN: u32 = 1;
const CRYPTO_RC4: u32 = 2;
const MAX_PAD: usize = 512;

/// RC4 with the first 1024 bytes of key stream thrown away, as the protocol requires.
#[derive(Clone)]
pub struct Rc4 {
    s: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    fn new(key: &[u8]) -> Rc4 {
        let mut s: [u8; 256] = std::array::from_fn(|i| i as u8);
        let mut j = 0u8;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        Rc4 { s, i: 0, j: 0 }
    }

    fn keyed(key: &[u8]) -> Rc4 {
        let mut c = Rc4::new(key);
        c.apply(&mut [0u8; 1024]);
        c
    }

    pub fn apply(&mut self, data: &mut [u8]) {
        for byte in data {
            self.i = self.i.wrapping_add(1);
            self.j = self.j.wrapping_add(self.s[self.i as usize]);
            self.s.swap(self.i as usize, self.j as usize);
            let k = self.s[self.i as usize].wrapping_add(self.s[self.j as usize]);
            *byte ^= self.s[k as usize];
        }
    }
}

/// The read half of a connection: serves bytes already received, then the socket, decrypting
/// when the peers agreed on RC4.
pub struct Reader<R> {
    inner: R,
    cipher: Option<Rc4>,
    /// Plaintext left over from the handshake.
    pending: BytesMut,
}

impl<R> Reader<R> {
    pub fn plain(inner: R, pending: BytesMut) -> Reader<R> {
        Reader { inner, cipher: None, pending }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for Reader<R> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if !self.pending.is_empty() {
            let n = self.pending.len().min(buf.remaining());
            let chunk = self.pending.split_to(n);
            buf.put_slice(&chunk);
            return Poll::Ready(Ok(()));
        }
        let before = buf.filled().len();
        let this = &mut *self;
        std::task::ready!(Pin::new(&mut this.inner).poll_read(cx, buf))?;
        if let Some(c) = &mut this.cipher {
            c.apply(&mut buf.filled_mut()[before..]);
        }
        Poll::Ready(Ok(()))
    }
}

/// The write half: encrypts the caller's buffer in place before sending it.
pub struct Writer<W> {
    inner: W,
    cipher: Option<Rc4>,
}

impl<W: AsyncWrite + Unpin> Writer<W> {
    pub fn plain(inner: W) -> Writer<W> {
        Writer { inner, cipher: None }
    }

    /// Sends and empties `buf`.
    pub async fn send(&mut self, buf: &mut BytesMut) -> io::Result<()> {
        if let Some(c) = &mut self.cipher {
            c.apply(buf);
        }
        self.inner.write_all(buf).await?;
        buf.clear();
        Ok(())
    }
}

fn hash(parts: &[&[u8]]) -> [u8; 20] {
    let mut h = Sha1::new();
    for p in parts {
        h.update(p);
    }
    h.finalize().into()
}

fn prime() -> BigUint {
    BigUint::parse_bytes(PRIME, 16).expect("constant")
}

fn fixed(n: &BigUint) -> [u8; KEY_LEN] {
    let bytes = n.to_bytes_be();
    let mut out = [0u8; KEY_LEN];
    out[KEY_LEN - bytes.len()..].copy_from_slice(&bytes);
    out
}

fn key_pair() -> (BigUint, [u8; KEY_LEN]) {
    let secret: [u8; 20] = rand::random();
    let private = BigUint::from_bytes_be(&secret);
    let public = BigUint::from(2u8).modpow(&private, &prime());
    (private, fixed(&public))
}

fn shared_secret(their_public: &[u8], private: &BigUint) -> [u8; KEY_LEN] {
    fixed(&BigUint::from_bytes_be(their_public).modpow(private, &prime()))
}

fn padding() -> Vec<u8> {
    let len = rand::random::<u16>() as usize % 96;
    let mut pad = vec![0u8; len];
    for chunk in pad.chunks_mut(32) {
        let r: [u8; 32] = rand::random();
        chunk.copy_from_slice(&r[..chunk.len()]);
    }
    pad
}

fn bad(what: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

async fn read_at_least<R: AsyncRead + Unpin>(r: &mut R, buf: &mut BytesMut, want: usize) -> io::Result<()> {
    while buf.len() < want {
        buf.reserve((want - buf.len()).max(1024));
        if r.read_buf(buf).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    Ok(())
}

/// Scans for `pattern` in the next `window` bytes of the stream and drops everything up to and
/// including it.
async fn skip_past<R: AsyncRead + Unpin>(
    r: &mut R,
    buf: &mut BytesMut,
    pattern: &[u8],
    window: usize,
) -> io::Result<()> {
    loop {
        if let Some(at) = memchr::memmem::find(buf, pattern) {
            let _ = buf.split_to(at + pattern.len());
            return Ok(());
        }
        if buf.len() > window + pattern.len() {
            return Err(bad("encryption handshake out of sync"));
        }
        let have = buf.len();
        read_at_least(r, buf, have + 1).await?;
    }
}

/// Initiator side. `payload` (our BitTorrent handshake) travels encrypted with the third
/// message.
pub async fn connect<R, W>(
    mut read: R,
    mut write: W,
    info_hash: InfoHash,
    payload: &[u8],
    require: bool,
) -> io::Result<(Reader<R>, Writer<W>)>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let (private, public) = key_pair();
    let mut first = public.to_vec();
    first.extend(padding());
    write.write_all(&first).await?;

    let mut buf = BytesMut::with_capacity(2048);
    read_at_least(&mut read, &mut buf, KEY_LEN).await?;
    let s = shared_secret(&buf.split_to(KEY_LEN), &private);
    let mut out_cipher = Rc4::keyed(&hash(&[b"keyA", &s, &info_hash.0]));
    let mut in_cipher = Rc4::keyed(&hash(&[b"keyB", &s, &info_hash.0]));

    let mut third = hash(&[b"req1", &s]).to_vec();
    let req2 = hash(&[b"req2", &info_hash.0]);
    let req3 = hash(&[b"req3", &s]);
    third.extend(req2.iter().zip(req3).map(|(a, b)| a ^ b));
    let mut sealed = VC.to_vec();
    let offered = if require { CRYPTO_RC4 } else { CRYPTO_PLAIN | CRYPTO_RC4 };
    sealed.extend(offered.to_be_bytes());
    sealed.extend(0u16.to_be_bytes()); // PadC
    sealed.extend((payload.len() as u16).to_be_bytes());
    sealed.extend_from_slice(payload);
    out_cipher.apply(&mut sealed);
    third.extend(sealed);
    write.write_all(&third).await?;

    // The answer starts with VC encrypted by the other side, somewhere after their padding.
    let mut expected_vc = VC;
    in_cipher.clone().apply(&mut expected_vc);
    skip_past(&mut read, &mut buf, &expected_vc, MAX_PAD).await?;
    in_cipher.apply(&mut expected_vc);
    read_at_least(&mut read, &mut buf, 6).await?;
    let mut head = buf.split_to(6);
    in_cipher.apply(&mut head);
    let select = u32::from_be_bytes(head[..4].try_into().unwrap());
    let pad = u16::from_be_bytes(head[4..6].try_into().unwrap()) as usize;
    if pad > MAX_PAD {
        return Err(bad("oversized padding"));
    }
    read_at_least(&mut read, &mut buf, pad).await?;
    in_cipher.apply(&mut buf.split_to(pad));

    let (in_cipher, out_cipher) = match select {
        CRYPTO_RC4 => (Some(in_cipher), Some(out_cipher)),
        CRYPTO_PLAIN if !require => (None, None),
        _ => return Err(bad("peer chose a cipher we did not offer")),
    };
    let mut pending = buf;
    let mut in_cipher = in_cipher;
    if let Some(c) = &mut in_cipher {
        c.apply(&mut pending);
    }
    Ok((
        Reader { inner: read, cipher: in_cipher, pending },
        Writer { inner: write, cipher: out_cipher },
    ))
}

/// Receiver side. `seen` holds what was already read from the socket (the start of the peer's
/// public key). Returns the streams, positioned at the BitTorrent handshake, and the torrent
/// the peer asked for.
/// The cipher for the rest of the connection, out of those the caller offers.
fn choose(provide: u32, require: bool) -> Option<u32> {
    if provide & CRYPTO_RC4 != 0 {
        Some(CRYPTO_RC4)
    } else if provide & CRYPTO_PLAIN != 0 && !require {
        Some(CRYPTO_PLAIN)
    } else {
        None
    }
}

pub async fn accept<R, W>(
    mut read: R,
    mut write: W,
    seen: BytesMut,
    known: &[InfoHash],
    require: bool,
) -> io::Result<(Reader<R>, Writer<W>, InfoHash)>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut buf = seen;
    read_at_least(&mut read, &mut buf, KEY_LEN).await?;
    let (private, public) = key_pair();
    let s = shared_secret(&buf.split_to(KEY_LEN), &private);
    let mut second = public.to_vec();
    second.extend(padding());
    write.write_all(&second).await?;

    skip_past(&mut read, &mut buf, &hash(&[b"req1", &s]), MAX_PAD).await?;
    read_at_least(&mut read, &mut buf, 20).await?;
    let got = buf.split_to(20);
    let req3 = hash(&[b"req3", &s]);
    let info_hash = known
        .iter()
        .copied()
        .find(|h| {
            let req2 = hash(&[b"req2", &h.0]);
            req2.iter().zip(req3).map(|(a, b)| a ^ b).eq(got.iter().copied())
        })
        .ok_or_else(|| bad("encrypted connection for an unknown torrent"))?;
    let mut in_cipher = Rc4::keyed(&hash(&[b"keyA", &s, &info_hash.0]));
    let mut out_cipher = Rc4::keyed(&hash(&[b"keyB", &s, &info_hash.0]));

    read_at_least(&mut read, &mut buf, 14).await?;
    let mut head = buf.split_to(14);
    in_cipher.apply(&mut head);
    if head[..8] != VC {
        return Err(bad("bad verification constant"));
    }
    let provide = u32::from_be_bytes(head[8..12].try_into().unwrap());
    let pad = u16::from_be_bytes(head[12..14].try_into().unwrap()) as usize;
    if pad > MAX_PAD {
        return Err(bad("oversized padding"));
    }
    read_at_least(&mut read, &mut buf, pad + 2).await?;
    let mut rest = buf.split_to(pad + 2);
    in_cipher.apply(&mut rest);
    let initial = u16::from_be_bytes(rest[pad..].try_into().unwrap()) as usize;
    read_at_least(&mut read, &mut buf, initial).await?;
    let mut payload = buf.split_to(initial);
    in_cipher.apply(&mut payload);

    let Some(select) = choose(provide, require) else {
        return Err(bad("peer offers no cipher we accept"));
    };
    let mut reply = VC.to_vec();
    reply.extend(select.to_be_bytes());
    reply.extend(0u16.to_be_bytes());
    out_cipher.apply(&mut reply);
    write.write_all(&reply).await?;

    let (in_cipher, out_cipher) = if select == CRYPTO_RC4 {
        (Some(in_cipher), Some(out_cipher))
    } else {
        (None, None)
    };
    // What followed the initial payload is in the negotiated cipher.
    let mut tail = buf;
    let mut in_cipher = in_cipher;
    if let Some(c) = &mut in_cipher {
        c.apply(&mut tail);
    }
    payload.unsplit(tail);
    Ok((
        Reader { inner: read, cipher: in_cipher, pending: payload },
        Writer { inner: write, cipher: out_cipher },
        info_hash,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The other side of `connect`, choosing `select` whatever was offered.
    async fn answer<R, W>(mut read: R, mut write: W, info_hash: InfoHash, select: u32) -> u32
    where
        R: AsyncRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        let mut buf = BytesMut::new();
        read_at_least(&mut read, &mut buf, KEY_LEN).await.unwrap();
        let (private, public) = key_pair();
        let s = shared_secret(&buf.split_to(KEY_LEN), &private);
        write.write_all(&public).await.unwrap();
        skip_past(&mut read, &mut buf, &hash(&[b"req1", &s]), MAX_PAD).await.unwrap();
        read_at_least(&mut read, &mut buf, 20 + VC.len() + 4).await.unwrap();
        let mut theirs = Rc4::keyed(&hash(&[b"keyA", &s, &info_hash.0]));
        let mut sealed = buf.split_to(20 + VC.len() + 4).split_off(20);
        theirs.apply(&mut sealed);
        let offered = u32::from_be_bytes(sealed[VC.len()..].try_into().unwrap());
        let mut out = Rc4::keyed(&hash(&[b"keyB", &s, &info_hash.0]));
        let mut reply = VC.to_vec();
        reply.extend(select.to_be_bytes());
        reply.extend(0u16.to_be_bytes());
        out.apply(&mut reply);
        write.write_all(&reply).await.unwrap();
        offered
    }

    #[tokio::test]
    async fn requiring_encryption_holds_for_connections_we_open() {
        let hash = InfoHash([7; 20]);
        for (require, select, offers, connects) in [
            (true, CRYPTO_PLAIN, CRYPTO_RC4, false),
            (true, CRYPTO_RC4, CRYPTO_RC4, true),
            (false, CRYPTO_PLAIN, CRYPTO_PLAIN | CRYPTO_RC4, true),
        ] {
            let (a, b) = tokio::io::duplex(65536);
            let (ar, aw) = tokio::io::split(a);
            let (br, bw) = tokio::io::split(b);
            let (offered, result) = tokio::join!(answer(br, bw, hash, select), connect(ar, aw, hash, b"hi", require));
            assert_eq!((offered, result.is_ok()), (offers, connects), "require {require}, selected {select}");
        }
    }

    #[test]
    fn requiring_encryption_refuses_a_peer_that_offers_only_plaintext() {
        assert_eq!(choose(CRYPTO_PLAIN | CRYPTO_RC4, true), Some(CRYPTO_RC4));
        assert_eq!(choose(CRYPTO_PLAIN, false), Some(CRYPTO_PLAIN));
        assert_eq!(choose(CRYPTO_PLAIN, true), None);
        assert_eq!(choose(0, false), None);
    }

    #[test]
    fn rc4_matches_the_published_vector() {
        let mut data = *b"Plaintext";
        Rc4::new(b"Key").apply(&mut data);
        assert_eq!(data, [0xbb, 0xf3, 0x16, 0xe8, 0xd9, 0x40, 0xaf, 0x0a, 0xd3]);
    }

    #[tokio::test]
    async fn both_sides_complete_the_handshake_and_talk() {
        let hash = InfoHash([7; 20]);
        for _ in 0..8 {
            let (a, b) = tokio::io::duplex(4096);
            let (ar, aw) = tokio::io::split(a);
            let (br, bw) = tokio::io::split(b);
            let initiator = async move {
                let (mut r, mut w) = connect(ar, aw, hash, b"hello from A", false).await.unwrap();
                w.send(&mut BytesMut::from(&b" and more"[..])).await.unwrap();
                let mut reply = [0u8; 9];
                r.read_exact(&mut reply).await.unwrap();
                assert_eq!(&reply, b"hi from B");
            };
            let receiver = async move {
                let (mut r, mut w, got) = accept(br, bw, BytesMut::new(), &[InfoHash([1; 20]), hash], false).await.unwrap();
                assert_eq!(got, hash);
                let mut first = [0u8; 21];
                r.read_exact(&mut first).await.unwrap();
                assert_eq!(&first, b"hello from A and more");
                w.send(&mut BytesMut::from(&b"hi from B"[..])).await.unwrap();
            };
            tokio::join!(initiator, receiver);
        }
    }
}
