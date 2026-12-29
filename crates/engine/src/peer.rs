//! One peer connection: dialling, the handshakes, and moving messages between the socket and
//! the torrent's task. All protocol decisions live in the torrent.

use crate::mse;
use crate::net::{Net, Stream, Ways};
use crate::picker::PeerKey;
use crate::session::{Encryption, Limiter};
use crate::wire::{self, Handshake, Message, HANDSHAKE_LEN};
use crate::InfoHash;
use bytes::BytesMut;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::sync::{mpsc, Notify};
use tokio::time::{timeout, Instant};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(8);
/// A TCP connection that has not finished its handshake after this long gets uTP tried beside it.
const TCP_PATIENCE: Duration = Duration::from_secs(4);
/// A peer that says nothing for this long is gone (keep-alives come every two minutes).
const SILENCE_LIMIT: Duration = Duration::from_secs(150);
const KEEPALIVE: Duration = Duration::from_secs(90);

pub type Reader = mse::Reader<Box<dyn AsyncRead + Send + Unpin>>;
pub type Writer = mse::Writer<Box<dyn AsyncWrite + Send + Unpin>>;

pub enum Event {
    /// The flag says the connection is over uTP.
    Connected(Handshake, bool),
    Message(Message),
    Closed,
}

/// The torrent's side of a connection.
pub struct Channels {
    pub events: mpsc::Sender<(PeerKey, Event)>,
    /// Small protocol messages; always sent before queued uploads.
    pub control: mpsc::Receiver<Message>,
    /// `Piece` messages, bounded so a slow peer cannot pile up memory.
    pub uploads: mpsc::Receiver<Message>,
    pub upload_limiter: Arc<Limiter>,
}

/// An established, handshaken connection.
pub struct Link {
    pub reader: Reader,
    pub writer: Writer,
    pub handshake: Handshake,
    pub utp: bool,
}

async fn read_handshake(reader: &mut Reader) -> io::Result<Handshake> {
    let mut data = [0u8; HANDSHAKE_LEN];
    reader.read_exact(&mut data).await?;
    Handshake::decode(&data)
}

/// Both handshakes over a fresh connection, or `None` if the other end would not have them.
async fn handshake(stream: Stream, hello: &Handshake, encrypted: bool, require: bool) -> Option<Link> {
    let Stream { read: r, write: w, utp } = stream;
    let shake = async {
        let (mut reader, writer) = if encrypted {
            mse::connect(r, w, hello.info_hash, &hello.encode(), require).await?
        } else {
            let mut writer = mse::Writer::plain(w);
            writer.send(&mut BytesMut::from(&hello.encode()[..])).await?;
            (mse::Reader::plain(r, BytesMut::new()), writer)
        };
        let handshake = read_handshake(&mut reader).await?;
        if handshake.info_hash != hello.info_hash {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "peer serves another torrent"));
        }
        Ok::<_, io::Error>(Link { reader, writer, handshake, utp })
    };
    timeout(HANDSHAKE_TIMEOUT, shake).await.ok().and_then(Result::ok)
}

/// Tries each way of talking over the way of connecting that answers. The flag says that TCP
/// did answer, and `reached` is told the moment it does.
async fn try_ways(
    net: &Net,
    addr: SocketAddr,
    hello: &Handshake,
    encryption: Encryption,
    mut ways: Ways,
    reached: &Notify,
) -> (Option<Link>, bool) {
    let attempts: &[bool] = match encryption {
        Encryption::Prefer => &[true, false],
        Encryption::Require => &[true],
    };
    let mut over_tcp = false;
    for &encrypted in attempts {
        // Nobody there: trying another way of talking is pointless.
        let Ok(stream) = net.connect(addr, ways).await else { break };
        ways = Ways { tcp: !stream.utp, utp: stream.utp };
        over_tcp = !stream.utp;
        if over_tcp {
            reached.notify_one();
        }
        if let Some(link) = handshake(stream, hello, encrypted, encryption == Encryption::Require).await {
            return (Some(link), over_tcp);
        }
    }
    (None, over_tcp)
}

async fn dial(net: &Net, addr: SocketAddr, hello: &Handshake, encryption: Encryption, ways: Ways) -> Option<Link> {
    let reached = Notify::new();
    if !(ways.tcp && ways.utp) {
        return try_ways(net, addr, hello, encryption, ways, &reached).await.0;
    }
    // Something in between may be cutting BitTorrent over TCP, which uTP gets past. It may
    // close the connection, or swallow what is sent and leave it open.
    let usual = try_ways(net, addr, hello, encryption, ways, &reached);
    let unused = Notify::new();
    let around =
        async { try_ways(net, addr, hello, encryption, Ways { tcp: false, utp: true }, &unused).await.0 };
    // An address that does not even take the connection gets no second attempt: the usual one
    // has tried uTP already.
    let patience = async {
        reached.notified().await;
        tokio::time::sleep(TCP_PATIENCE).await;
    };
    tokio::pin!(usual);
    tokio::select! {
        (link, over_tcp) = &mut usual => return match link {
            None if over_tcp => around.await,
            link => link,
        },
        _ = patience => {}
    }
    tokio::pin!(around);
    tokio::select! {
        (link, _) = &mut usual => match link {
            Some(link) => Some(link),
            None => around.await,
        },
        link = &mut around => match link {
            Some(link) => Some(link),
            None => usual.await.0,
        },
    }
}

/// Reads an incoming connection far enough to know which torrent it wants.
pub async fn accept(stream: Stream, known: Vec<InfoHash>, encryption: Encryption) -> io::Result<Link> {
    let shake = async {
        let Stream { read: mut r, write: w, utp } = stream;
        let mut seen = BytesMut::with_capacity(HANDSHAKE_LEN);
        while seen.len() < 20 {
            if r.read_buf(&mut seen).await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        if &seen[..20] == wire::PROTOCOL {
            if encryption == Encryption::Require {
                return Err(io::Error::new(io::ErrorKind::PermissionDenied, "plaintext refused"));
            }
            let mut reader = mse::Reader::plain(r, seen);
            let handshake = read_handshake(&mut reader).await?;
            Ok(Link { reader, writer: mse::Writer::plain(w), handshake, utp })
        } else {
            let (mut reader, writer, info_hash) = mse::accept(r, w, seen, &known, encryption == Encryption::Require).await?;
            let handshake = read_handshake(&mut reader).await?;
            if handshake.info_hash != info_hash {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "handshake mismatch"));
            }
            Ok(Link { reader, writer, handshake, utp })
        }
    };
    timeout(HANDSHAKE_TIMEOUT, shake)
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}

/// Dials a peer and runs the connection until it dies.
pub async fn outgoing(
    key: PeerKey,
    net: Arc<Net>,
    addr: SocketAddr,
    hello: Handshake,
    encryption: Encryption,
    ways: Ways,
    channels: Channels,
) {
    match dial(&net, addr, &hello, encryption, ways).await {
        Some(link) => run(key, link, None, channels).await,
        None => {
            let _ = channels.events.send((key, Event::Closed)).await;
        }
    }
}

/// Runs an established connection. `reply` is our handshake when the peer dialled us.
pub async fn run(key: PeerKey, link: Link, reply: Option<Handshake>, channels: Channels) {
    let Channels { events, mut control, mut uploads, upload_limiter } = channels;
    let Link { mut reader, mut writer, handshake, utp } = link;
    if let Some(hello) = reply {
        if writer.send(&mut BytesMut::from(&hello.encode()[..])).await.is_err() {
            let _ = events.send((key, Event::Closed)).await;
            return;
        }
    }
    if events.send((key, Event::Connected(handshake, utp))).await.is_err() {
        return;
    }

    let read = async {
        let mut buf = BytesMut::with_capacity(32 * 1024);
        loop {
            match timeout(SILENCE_LIMIT, wire::read_message(&mut reader, &mut buf)).await {
                Ok(Ok(Message::KeepAlive)) => {}
                Ok(Ok(message)) => {
                    if events.send((key, Event::Message(message))).await.is_err() {
                        break;
                    }
                }
                _ => break,
            }
        }
    };

    let write = async {
        let mut out = BytesMut::with_capacity(1024);
        let mut last = Instant::now();
        // An upload waiting for its allowance, and when to ask again. Requests, cancels and the
        // rest go out meanwhile.
        let mut owed: Option<(Message, Instant)> = None;
        loop {
            tokio::select! {
                biased;
                message = control.recv() => {
                    let Some(message) = message else { break };
                    wire::encode(&message, &mut out);
                    // Batch whatever else is waiting into one write.
                    while let Ok(more) = control.try_recv() {
                        wire::encode(&more, &mut out);
                    }
                }
                upload = uploads.recv(), if owed.is_none() => {
                    let Some(upload) = upload else { break };
                    owed = Some((upload, Instant::now()));
                    continue;
                }
                _ = tokio::time::sleep_until(owed.as_ref().map_or(last, |o| o.1)), if owed.is_some() => {
                    let Some((upload, at)) = owed.as_mut() else { continue };
                    let cost = match upload {
                        Message::Piece { data, .. } => data.len() as u64,
                        _ => 0,
                    };
                    if let Err(wait) = upload_limiter.try_acquire(cost) {
                        *at = Instant::now() + wait;
                        continue;
                    }
                    wire::encode(upload, &mut out);
                    owed = None;
                }
                _ = tokio::time::sleep_until(last + KEEPALIVE) => {
                    wire::encode(&Message::KeepAlive, &mut out);
                }
            }
            if timeout(SILENCE_LIMIT, writer.send(&mut out)).await.map_or(true, |r| r.is_err()) {
                break;
            }
            last = Instant::now();
        }
    };

    tokio::select! {
        _ = read => {}
        _ = write => {}
    }
    let _ = events.send((key, Event::Closed)).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    const HASH: InfoHash = InfoHash([7; 20]);

    fn hello(id: u8) -> Handshake {
        Handshake { info_hash: HASH, peer_id: [id; 20], extended: true, fast: true, dht: false }
    }

    /// Something between us and the peer lets TCP connect and then cuts BitTorrent off.
    #[tokio::test]
    async fn utp_is_tried_when_tcp_connects_but_no_handshake_survives() {
        let server = Net::open(0, true).await.unwrap();
        let client = Net::open(0, true).await.unwrap();
        let listener = server.listener;
        tokio::spawn(async move { while listener.accept().await.is_ok() {} });
        let acceptor = server.net.acceptors().next().unwrap();
        tokio::spawn(async move {
            let (stream, _) = acceptor.accept().await.unwrap();
            let mut link = accept(stream, vec![HASH], Encryption::Prefer).await.unwrap();
            link.writer.send(&mut BytesMut::from(&hello(2).encode()[..])).await.unwrap();
            tokio::time::sleep(Duration::from_secs(30)).await;
        });
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port));
        let both = Ways { tcp: true, utp: true };
        let link = dial(&client.net, addr, &hello(1), Encryption::Prefer, both).await;
        assert_eq!(link.expect("gave up after TCP").handshake.peer_id, [2; 20]);
    }

    /// A provider that lets the TCP connection open and then swallows what is sent over it.
    #[tokio::test]
    async fn tcp_that_goes_silent_does_not_hold_up_utp() {
        let server = Net::open(0, true).await.unwrap();
        let client = Net::open(0, true).await.unwrap();
        let listener = server.listener;
        tokio::spawn(async move {
            let mut kept = vec![];
            while let Ok(connection) = listener.accept().await {
                kept.push(connection);
            }
        });
        let acceptor = server.net.acceptors().next().unwrap();
        tokio::spawn(async move {
            let (stream, _) = acceptor.accept().await.unwrap();
            let mut link = accept(stream, vec![HASH], Encryption::Prefer).await.unwrap();
            link.writer.send(&mut BytesMut::from(&hello(2).encode()[..])).await.unwrap();
            tokio::time::sleep(Duration::from_secs(30)).await;
        });
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, server.port));
        let began = Instant::now();
        let both = Ways { tcp: true, utp: true };
        let link = dial(&client.net, addr, &hello(1), Encryption::Prefer, both).await;
        assert!(link.is_some(), "gave up");
        assert!(began.elapsed() < Duration::from_secs(11), "took {:?}", began.elapsed());
    }

    /// An address that answers nothing: its queue of TCP connections is full and its UDP port
    /// is mute. Only Linux leaves such a connection unanswered on the loopback.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_dead_address_is_given_up_after_one_connect_timeout() {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let addr = listener.local_addr().unwrap();
        let _udp = tokio::net::UdpSocket::bind(addr).await.unwrap();
        let mut queued = Vec::new();
        for _ in 0..600 {
            match timeout(Duration::from_millis(200), tokio::net::TcpStream::connect(addr)).await {
                Ok(stream) => queued.push(stream),
                Err(_) => break,
            }
        }
        assert!(queued.len() < 600, "the queue never filled");
        let client = crate::net::Net::open(0, true).await.unwrap();
        let ways = Ways { tcp: true, utp: true };
        let began = std::time::Instant::now();
        assert!(dial(&client.net, addr, &hello(1), Encryption::Prefer, ways).await.is_none());
        // uTP beside TCP must not make it longer than TCP alone takes.
        assert!(began.elapsed() < Duration::from_millis(5300), "took {:?}", began.elapsed());
    }
}
