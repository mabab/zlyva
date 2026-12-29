//! How peers are reached: TCP, and uTP (BEP 29) over a UDP port that the DHT uses too, as
//! other clients expect of one peer port.

use librqbit_dualstack_sockets::PollSendToVectored;
use librqbit_utp::{SocketOpts, Transport, UtpSocket, UtpSocketUdp, UtpStream};
use std::future::Future;
use std::io::{self, IoSlice};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// TCP costs less and carries more, so it gets this long before uTP is tried beside it.
const HEAD_START: Duration = Duration::from_millis(500);
/// How long uTP gets once TCP is refused. On a real swarm it almost never helps there, and each
/// wait keeps another address from being dialled. Long enough for the second SYN.
const AFTER_REFUSAL: Duration = Duration::from_millis(1500);
/// The library sends a SYN once. An unanswered one is followed by a second.
const SYN_AGAIN: Duration = Duration::from_secs(1);
/// Its own default is 10 s, which hangs up on every peer that merely pauses. Ours is longer
/// than the silence after which a connection is given up anyway.
const UTP_SILENCE: Duration = Duration::from_secs(160);
/// Bytes one uTP peer may have in flight towards us, which bounds what it can make us hold.
const RECEIVE_WINDOW: usize = 384 << 10;
const SEND_BUFFER: usize = 256 << 10;
/// The IP datagrams we send. Every IPv6 path carries this much and so, VPNs and PPPoE included,
/// does practically every IPv4 one, so the path's size is never searched for.
const DATAGRAM: usize = 1280;
const MAX_STREAMS: usize = 512;
/// Room in the kernel for datagrams that arrive while we are busy.
const UDP_BUFFER: usize = 4 << 20;

/// Datagrams on the port that are not uTP: the DHT's.
pub type Datagrams = mpsc::Receiver<(Vec<u8>, SocketAddr)>;

/// A bencoded dictionary (a DHT message) starts with `d`, which no uTP header can.
const BENCODE: u8 = b'd';
/// The first byte of a uTP SYN: its type and the protocol version.
const SYN: u8 = 0x41;

/// The UDP socket as the uTP library sees it: what is not uTP is handed on.
struct Shared {
    socket: Arc<UdpSocket>,
    local: SocketAddr,
    other: mpsc::Sender<(Vec<u8>, SocketAddr)>,
    utp: Arc<AtomicBool>,
}

impl Shared {
    async fn next(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        loop {
            match self.socket.recv_from(buf).await {
                // It is about one remote (an ICMP answer), not about the socket, and returning
                // it would end uTP for good.
                Err(_) => sleep(Duration::from_millis(10)).await,
                Ok((n, from)) if n > 0 && buf[0] == BENCODE => {
                    let _ = self.other.try_send((buf[..n].to_vec(), from));
                }
                // Switched off: nobody new gets in. The torrents close the connections they have.
                Ok((n, _)) if n > 0 && buf[0] == SYN && !self.utp.load(Ordering::Relaxed) => {}
                Ok(received) => return Ok(received),
            }
        }
    }
}

impl Shared {
    /// A datagram that cannot leave now is one more lost datagram, which the protocol is built
    /// for. Waiting would be wrong: one socket serves every connection and tokio wakes only the
    /// last that asked. So would an error: it is about one peer's address, and the library ends
    /// the connection, or all of uTP, over it. The exception is a SYN that cannot be sent: that
    /// dial has failed, and its caller should hear so at once.
    fn send_now(&self, datagram: &[u8], target: SocketAddr) -> io::Result<usize> {
        match socket2::SockRef::from(&*self.socket).send_to(datagram, &target.into()) {
            Err(e) if datagram.first() == Some(&SYN) && e.kind() != io::ErrorKind::WouldBlock => Err(e),
            _ => Ok(datagram.len()),
        }
    }
}

impl Transport for Shared {
    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> impl Future<Output = io::Result<(usize, SocketAddr)>> + Send + Sync + 'a {
        self.next(buf)
    }

    fn send_to<'a>(
        &'a self,
        buf: &'a [u8],
        target: SocketAddr,
    ) -> impl Future<Output = io::Result<usize>> + Send + Sync + 'a {
        std::future::ready(self.send_now(buf, target))
    }

    fn poll_send_to(&self, _: &mut Context<'_>, buf: &[u8], target: SocketAddr) -> Poll<io::Result<usize>> {
        Poll::Ready(self.send_now(buf, target))
    }

    fn bind_addr(&self) -> SocketAddr {
        self.local
    }
}

impl PollSendToVectored for Shared {
    fn poll_send_to_vectored(
        &self,
        _: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
        target: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        let datagram: Vec<u8> = bufs.iter().flat_map(|part| part.iter().copied()).collect();
        Poll::Ready(self.send_now(&datagram, target))
    }
}

/// The library does not export the second parameter of its socket type; this names it.
trait Environment {
    type Of;
}

impl<T, E> Environment for UtpSocket<T, E> {
    type Of = E;
}

type Socket = UtpSocket<Shared, <UtpSocketUdp as Environment>::Of>;

/// One connection to a peer, whichever way it was made.
pub struct Stream {
    pub read: Box<dyn AsyncRead + Send + Unpin>,
    pub write: Box<dyn AsyncWrite + Send + Unpin>,
    pub utp: bool,
}

impl Stream {
    pub fn tcp(stream: TcpStream) -> io::Result<Stream> {
        stream.set_nodelay(true)?;
        let (read, write) = stream.into_split();
        Ok(Stream { read: Box::new(read), write: Box::new(write), utp: false })
    }

    fn utp(stream: UtpStream) -> Stream {
        let (read, write) = stream.split();
        Stream { read: Box::new(read), write: Box::new(write), utp: true }
    }

    /// The same stream once the other end has sent something, or `None` if it stays silent.
    pub async fn spoken(mut self, within: Duration) -> Option<Stream> {
        let mut first = vec![0; 68];
        let n = timeout(within, self.read.read(&mut first)).await.ok()?.ok()?;
        if n == 0 {
            return None;
        }
        first.truncate(n);
        self.read = Box::new(io::Cursor::new(first).chain(self.read));
        Some(self)
    }
}

/// The ways we may use to reach a peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ways {
    pub tcp: bool,
    pub utp: bool,
}

/// The listening side of the peer port.
pub struct Net {
    v4: Option<Arc<Socket>>,
    v6: Option<Arc<Socket>>,
    utp: Arc<AtomicBool>,
    stop: CancellationToken,
}

impl Drop for Net {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// What [`Net::open`] binds.
pub struct Opened {
    pub net: Net,
    pub listener: TcpListener,
    pub port: u16,
    /// For the DHT: the socket to send on and what arrives for it.
    pub dht: Option<(Arc<UdpSocket>, Datagrams)>,
}

/// TCP and UDP on the same number, which is the one we announce. A number that was asked for is
/// kept for TCP even when it is taken for UDP: a router forwards it.
async fn bind(wanted: u16) -> io::Result<(TcpListener, Option<UdpSocket>)> {
    let mut fallback = None;
    // A port picked for TCP may be taken for UDP, so a few are tried.
    for attempt in 0..8 {
        let listener = match TcpListener::bind((Ipv4Addr::UNSPECIFIED, if attempt == 0 { wanted } else { 0 })).await {
            Ok(listener) => listener,
            Err(e) if attempt == 0 && wanted != 0 => {
                tracing::warn!(port = wanted, error = %e, "peer port taken, using another");
                continue;
            }
            Err(e) => return Err(e),
        };
        let port = listener.local_addr()?.port();
        match UdpSocket::bind((Ipv4Addr::UNSPECIFIED, port)).await {
            Ok(udp) => return Ok((listener, Some(udp))),
            Err(e) => {
                fallback = Some(listener);
                if port == wanted {
                    tracing::warn!(port, error = %e, "UDP on the peer port is taken, uTP and DHT use another");
                    break;
                }
            }
        }
    }
    let listener = fallback.ok_or(io::ErrorKind::AddrInUse)?;
    let udp = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await.ok();
    Ok((listener, udp))
}

fn bind_v6(port: u16) -> io::Result<UdpSocket> {
    let socket = socket2::Socket::new(socket2::Domain::IPV6, socket2::Type::DGRAM, None)?;
    // IPv4 has a socket of its own.
    socket.set_only_v6(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&SocketAddr::from((Ipv6Addr::UNSPECIFIED, port)).into())?;
    UdpSocket::from_std(socket.into())
}

fn options(stop: &CancellationToken) -> SocketOpts {
    SocketOpts {
        vsock_rx_bufsize_bytes: NonZeroUsize::new(RECEIVE_WINDOW),
        vsock_tx_bufsize_bytes_max: NonZeroUsize::new(SEND_BUFFER),
        max_live_vsocks: NonZeroUsize::new(MAX_STREAMS),
        remote_inactivity_timeout: Some(UTP_SILENCE),
        link_mtu: NonZeroUsize::new(DATAGRAM),
        disable_mtu_probing: true,
        dont_wait_for_lastack: true,
        cancellation_token: stop.child_token(),
        ..Default::default()
    }
}

fn utp_socket(
    socket: UdpSocket,
    utp: &Arc<AtomicBool>,
    stop: &CancellationToken,
) -> io::Result<(Arc<Socket>, Arc<UdpSocket>, Datagrams)> {
    let sizes = socket2::SockRef::from(&socket);
    let _ = sizes.set_recv_buffer_size(UDP_BUFFER);
    let _ = sizes.set_send_buffer_size(UDP_BUFFER / 4);
    let local = socket.local_addr()?;
    let socket = Arc::new(socket);
    let (other, datagrams) = mpsc::channel(256);
    let shared = Shared { socket: socket.clone(), local, other, utp: utp.clone() };
    let utp = Socket::new_with_opts(shared, Default::default(), options(stop)).map_err(io::Error::other)?;
    Ok((utp, socket, datagrams))
}

async fn tcp_connect(addr: SocketAddr) -> io::Result<Stream> {
    match timeout(CONNECT_TIMEOUT, TcpStream::connect(addr)).await {
        Ok(stream) => Stream::tcp(stream?),
        Err(_) => Err(io::ErrorKind::TimedOut.into()),
    }
}

async fn utp_connect(socket: &Arc<Socket>, addr: SocketAddr, limit: Duration) -> io::Result<Stream> {
    let connect = async {
        let first = socket.connect(addr);
        tokio::pin!(first);
        tokio::select! {
            result = &mut first => return result,
            _ = sleep(SYN_AGAIN) => {}
        }
        // The first stays waiting: its answer may only be late.
        tokio::select! {
            result = &mut first => result,
            result = socket.connect(addr) => result,
        }
    };
    match timeout(limit, connect).await {
        Ok(stream) => stream.map(Stream::utp).map_err(io::Error::other),
        Err(_) => Err(io::ErrorKind::TimedOut.into()),
    }
}

impl Net {
    pub async fn open(port: u16, utp_enabled: bool) -> io::Result<Opened> {
        let (listener, udp) = bind(port).await?;
        let port = listener.local_addr()?.port();
        let enabled = Arc::new(AtomicBool::new(utp_enabled));
        let stop = CancellationToken::new();
        let mut net = Net { v4: None, v6: None, utp: enabled.clone(), stop };
        let mut dht = None;
        if let Some(udp) = udp {
            match utp_socket(udp, &enabled, &net.stop) {
                Ok((utp, socket, datagrams)) => {
                    net.v4 = Some(utp);
                    dht = Some((socket, datagrams));
                }
                Err(e) => tracing::warn!(error = %e, "uTP and DHT are off"),
            }
        }
        // Best effort: plenty of hosts have no IPv6.
        net.v6 = bind_v6(port)
            .and_then(|udp| utp_socket(udp, &enabled, &net.stop))
            .ok()
            .map(|(utp, ..)| utp);
        Ok(Opened { net, listener, port, dht })
    }

    pub fn set_utp(&self, enabled: bool) {
        self.utp.store(enabled, Ordering::Relaxed);
    }

    /// The sockets incoming uTP connections arrive on.
    pub fn acceptors(&self) -> impl Iterator<Item = Acceptor> + '_ {
        [&self.v4, &self.v6].into_iter().flatten().map(|socket| Acceptor(socket.clone()))
    }

    fn socket_for(&self, addr: SocketAddr) -> Option<&Arc<Socket>> {
        match addr {
            SocketAddr::V4(_) => self.v4.as_ref(),
            SocketAddr::V6(_) => self.v6.as_ref(),
        }
    }

    /// Connects over whichever of the allowed ways works, TCP first.
    pub async fn connect(&self, addr: SocketAddr, ways: Ways) -> io::Result<Stream> {
        let socket = self.socket_for(addr).filter(|_| ways.utp);
        let Some(socket) = socket else {
            if !ways.tcp {
                return Err(io::ErrorKind::Unsupported.into());
            }
            return tcp_connect(addr).await;
        };
        if !ways.tcp {
            return utp_connect(socket, addr, CONNECT_TIMEOUT).await;
        }

        let tcp = tcp_connect(addr);
        tokio::pin!(tcp);
        tokio::select! {
            result = &mut tcp => return match result {
                Ok(stream) => Ok(stream),
                Err(e) => utp_connect(socket, addr, AFTER_REFUSAL).await.map_err(|_| e),
            },
            _ = sleep(HEAD_START) => {}
        }
        // Ends when TCP's own attempt does: a dead address takes no longer than over TCP alone.
        let utp = utp_connect(socket, addr, CONNECT_TIMEOUT - HEAD_START);
        tokio::pin!(utp);
        tokio::select! {
            result = &mut tcp => match result {
                Ok(stream) => Ok(stream),
                Err(e) => timeout(AFTER_REFUSAL, utp).await.ok().and_then(Result::ok).ok_or(e),
            },
            result = &mut utp => match result {
                Ok(stream) => Ok(stream),
                Err(_) => tcp.await,
            },
        }
    }
}

pub struct Acceptor(Arc<Socket>);

impl Acceptor {
    pub async fn accept(&self) -> io::Result<(Stream, SocketAddr)> {
        let stream = self.0.accept().await.map_err(io::Error::other)?;
        let from = stream.remote_addr();
        Ok((Stream::utp(stream), from))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const UTP: Ways = Ways { tcp: false, utp: true };

    fn local(port: u16) -> SocketAddr {
        (Ipv4Addr::LOCALHOST, port).into()
    }

    /// Accepts one uTP connection and echoes it.
    fn echo(net: &Net) -> tokio::task::JoinHandle<()> {
        let acceptor = net.acceptors().next().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = acceptor.accept().await.unwrap();
            let mut buf = [0; 64];
            while let Ok(n @ 1..) = stream.read.read(&mut buf).await {
                if stream.write.write_all(&buf[..n]).await.is_err() {
                    break;
                }
            }
        })
    }

    async fn roundtrip(stream: &mut Stream, text: &[u8]) {
        stream.write.write_all(text).await.unwrap();
        let mut back = vec![0; text.len()];
        timeout(Duration::from_secs(5), stream.read.read_exact(&mut back)).await.expect("no answer").unwrap();
        assert_eq!(back, text);
    }

    /// Passes datagrams between a client and `server`, losing the first `lose` of them.
    async fn lossy_relay(server: SocketAddr, lose: usize) -> SocketAddr {
        let socket = UdpSocket::bind(local(0)).await.unwrap();
        let address = socket.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut client, mut seen, mut buf) = (None, 0, vec![0; 4096]);
            while let Ok((n, from)) = socket.recv_from(&mut buf).await {
                let to = if from == server {
                    client
                } else {
                    client = Some(from);
                    seen += 1;
                    (seen > lose).then_some(server)
                };
                if let Some(to) = to {
                    let _ = socket.send_to(&buf[..n], to).await;
                }
            }
        });
        address
    }

    #[tokio::test]
    async fn utp_connects_and_carries_data_both_ways() {
        let server = Net::open(0, true).await.unwrap();
        let client = Net::open(0, true).await.unwrap();
        echo(&server.net);
        let mut stream = client.net.connect(local(server.port), UTP).await.unwrap();
        assert!(stream.utp);
        roundtrip(&mut stream, b"hello").await;
    }

    #[tokio::test]
    async fn a_lost_syn_is_sent_again() {
        let server = Net::open(0, true).await.unwrap();
        let client = Net::open(0, true).await.unwrap();
        echo(&server.net);
        let through = lossy_relay(local(server.port), 1).await;
        let mut stream = client.net.connect(through, UTP).await.expect("one lost datagram ended it");
        roundtrip(&mut stream, b"again").await;
    }

    #[tokio::test]
    async fn tcp_is_preferred_and_utp_covers_a_refused_tcp() {
        let server = Net::open(0, true).await.unwrap();
        let client = Net::open(0, true).await.unwrap();
        echo(&server.net);
        let both = Ways { tcp: true, utp: true };
        // The listener is there but nobody accepts; the kernel still completes TCP.
        assert!(!client.net.connect(local(server.port), both).await.unwrap().utp);
        let addr = local(server.port);
        drop(server.listener);
        assert!(client.net.connect(addr, both).await.unwrap().utp);
    }

    /// The shape of a download: data keeps arriving after everything we sent was acknowledged,
    /// then the peer says nothing for a while.
    #[tokio::test]
    async fn a_quiet_utp_connection_stays_open() {
        let server = Net::open(0, true).await.unwrap();
        let client = Net::open(0, true).await.unwrap();
        let acceptor = server.net.acceptors().next().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = acceptor.accept().await.unwrap();
            let mut buf = [0; 5];
            stream.read.read_exact(&mut buf).await.unwrap();
            sleep(Duration::from_millis(300)).await;
            stream.write.write_all(b"unprompted").await.unwrap();
            stream.read.read_exact(&mut buf).await.unwrap();
            stream.write.write_all(&buf).await.unwrap();
            sleep(Duration::from_secs(60)).await;
        });
        let mut stream = client.net.connect(local(server.port), UTP).await.unwrap();
        stream.write.write_all(b"hello").await.unwrap();
        let mut unprompted = [0; 10];
        stream.read.read_exact(&mut unprompted).await.unwrap();
        sleep(Duration::from_secs(12)).await;
        roundtrip(&mut stream, b"after").await;
    }

    /// Every datagram arrives `way` later, in order. Each is also copied to `seen`, marked with
    /// whether the server sent it.
    async fn path(
        server: SocketAddr,
        way: Duration,
        seen: Option<mpsc::UnboundedSender<(bool, Vec<u8>)>>,
    ) -> SocketAddr {
        let socket = Arc::new(UdpSocket::bind(local(0)).await.unwrap());
        let _ = socket2::SockRef::from(&*socket).set_recv_buffer_size(4 << 20);
        let address = socket.local_addr().unwrap();
        let (queue, mut due) = mpsc::unbounded_channel::<(tokio::time::Instant, Vec<u8>, SocketAddr)>();
        let sender = socket.clone();
        tokio::spawn(async move {
            while let Some((at, data, to)) = due.recv().await {
                tokio::time::sleep_until(at).await;
                let _ = sender.send_to(&data, to).await;
            }
        });
        tokio::spawn(async move {
            let (mut client, mut buf) = (None, vec![0; 65536]);
            while let Ok((n, from)) = socket.recv_from(&mut buf).await {
                if from != server {
                    client = Some(from);
                }
                if let Some(seen) = &seen {
                    let _ = seen.send((from == server, buf[..n].to_vec()));
                }
                let to = if from == server { client } else { Some(server) };
                if let Some(to) = to {
                    let _ = queue.send((tokio::time::Instant::now() + way, buf[..n].to_vec(), to));
                }
            }
        });
        address
    }

    /// Accepts one connection, reads `asked` bytes and answers with `answer`.
    fn serve(net: &Net, asked: usize, answer: Vec<u8>) {
        let acceptor = net.acceptors().next().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = acceptor.accept().await.unwrap();
            let mut buf = vec![0; asked];
            stream.read.read_exact(&mut buf).await.unwrap();
            stream.write.write_all(&answer).await.unwrap();
            stream.write.flush().await.unwrap();
            sleep(Duration::from_secs(120)).await;
        });
    }

    /// The window, not the round trip, has to set the pace on a long path.
    #[tokio::test]
    async fn a_long_path_is_filled() {
        const SIZE: usize = 4 << 20;
        let server = Net::open(0, true).await.unwrap();
        let client = Net::open(0, true).await.unwrap();
        serve(&server.net, 5, vec![7; SIZE]);
        let through = path(local(server.port), Duration::from_millis(40), None).await;
        let mut stream = client.net.connect(through, UTP).await.unwrap();
        stream.write.write_all(b"hello").await.unwrap();
        let began = tokio::time::Instant::now();
        let mut got = vec![0; SIZE];
        timeout(Duration::from_secs(30), stream.read.read_exact(&mut got)).await.expect("crawling").unwrap();
        let speed = SIZE as f64 / began.elapsed().as_secs_f64() / 1048576.0;
        println!("{speed:.2} MB/s over 80 ms");
        assert!(speed > 1.0, "{speed:.2} MB/s");
    }

    /// A VPN or PPPoE leaves less room than Ethernet. We do not search for the size that fits,
    /// we send what fits everywhere, whatever size the other side's packets are.
    #[tokio::test]
    async fn datagrams_fit_any_common_path() {
        const SIZE: usize = 1 << 20;
        let server = Net::open(0, true).await.unwrap();
        serve(&server.net, 64 << 10, vec![7; SIZE]);
        let (seen, mut sent) = mpsc::unbounded_channel();
        let through = path(local(server.port), Duration::from_millis(5), Some(seen)).await;
        // A client with the library's own settings: full Ethernet datagrams.
        let client = librqbit_utp::UtpSocketUdp::new_udp(local(0)).await.unwrap();
        let mut stream = client.connect(through).await.unwrap();
        stream.write_all(&vec![1; 64 << 10]).await.unwrap();
        let mut got = vec![0; SIZE];
        timeout(Duration::from_secs(20), stream.read_exact(&mut got)).await.expect("stuck").unwrap();
        let mut largest = 0;
        while let Ok((from_server, data)) = sent.try_recv() {
            if from_server {
                largest = largest.max(data.len());
            }
        }
        // 1280 less the IPv4 and UDP headers.
        assert!(largest > 0 && largest <= 1252, "a datagram of {largest} bytes");
    }

    /// Everything the client sends stops for `stall`, once, soon after data starts to flow.
    async fn stalling(server: SocketAddr, stall: Duration) -> SocketAddr {
        let socket = Arc::new(UdpSocket::bind(local(0)).await.unwrap());
        let address = socket.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut client, mut buf) = (None, vec![0; 65536]);
            let mut until: Option<tokio::time::Instant> = None;
            let mut held: Vec<Vec<u8>> = vec![];
            loop {
                let release = until
                    .filter(|_| !held.is_empty())
                    .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(60));
                tokio::select! {
                    received = socket.recv_from(&mut buf) => {
                        let Ok((n, from)) = received else { break };
                        if from == server {
                            if n > 700 && until.is_none() {
                                until = Some(tokio::time::Instant::now() + stall);
                            }
                            let _ = socket.send_to(&buf[..n], client.unwrap()).await;
                        } else {
                            client = Some(from);
                            if until.is_some_and(|u| u > tokio::time::Instant::now()) {
                                held.push(buf[..n].to_vec());
                            } else {
                                let _ = socket.send_to(&buf[..n], server).await;
                            }
                        }
                    }
                    _ = tokio::time::sleep_until(release) => {
                        for data in held.drain(..) {
                            let _ = socket.send_to(&data, server).await;
                        }
                    }
                }
            }
        });
        address
    }

    /// A stall of a Wi-Fi or mobile link: acknowledgements arrive late, nothing is lost.
    #[tokio::test]
    async fn a_late_acknowledgement_does_not_corrupt() {
        let data: Vec<u8> = (0..1u32 << 18).flat_map(u32::to_be_bytes).collect();
        let server = Net::open(0, true).await.unwrap();
        let client = Net::open(0, true).await.unwrap();
        serve(&server.net, 5, data.clone());
        let through = stalling(local(server.port), Duration::from_millis(700)).await;
        let mut stream = client.net.connect(through, UTP).await.unwrap();
        stream.write.write_all(b"hello").await.unwrap();
        let mut got = vec![0; data.len()];
        timeout(Duration::from_secs(10), stream.read.read_exact(&mut got)).await.expect("stuck").unwrap();
        let wrong = got.iter().zip(&data).position(|(a, b)| a != b);
        assert_eq!(wrong, None, "the stream is shifted");
    }

    /// The source of a SYN is easy to forge, so the answer must not be a bigger thing to aim.
    #[tokio::test]
    async fn one_syn_gets_no_more_than_it_sent() {
        let server = Net::open(0, true).await.unwrap();
        echo(&server.net);
        let socket = UdpSocket::bind(local(0)).await.unwrap();
        // ST_SYN, connection 7, window 1 MiB, sequence number 1.
        let syn = [0x41, 0, 0, 7, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0x10, 0, 0, 0, 1, 0, 0];
        socket.send_to(&syn, local(server.port)).await.unwrap();
        let (mut back, mut buf) = (Vec::new(), [0; 2048]);
        while let Ok(Ok(n)) = timeout(Duration::from_millis(2500), socket.recv(&mut buf)).await {
            back.push(n);
        }
        assert_eq!(back, [20], "a SYN of 20 bytes was answered with these");
        // Our answer did not arrive, so the peer asks again.
        socket.send_to(&syn, local(server.port)).await.unwrap();
        let again = timeout(Duration::from_secs(2), socket.recv(&mut buf)).await;
        assert_eq!(again.expect("a repeated SYN went unanswered").unwrap(), 20);
    }

    /// A router forwards the port that was asked for, so TCP stays on it even when UDP cannot.
    #[tokio::test]
    async fn udp_taken_leaves_tcp_on_the_port_asked_for() {
        let squatter = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await.unwrap();
        let wanted = squatter.local_addr().unwrap().port();
        let opened = Net::open(wanted, true).await.unwrap();
        assert_eq!(opened.port, wanted);
    }

    /// BEP 29: the delay a packet reports is the one measured when the other side's last packet
    /// arrived. A sender that paces itself by it (libtorrent, libutp) takes time spent idle for
    /// a clogged path and all but stops.
    #[tokio::test]
    async fn idle_time_is_not_reported_as_delay() {
        let server = Net::open(0, true).await.unwrap();
        let client = Net::open(0, true).await.unwrap();
        echo(&server.net);
        let (seen, mut sent) = mpsc::unbounded_channel();
        let through = path(local(server.port), Duration::from_millis(5), Some(seen)).await;
        let mut stream = client.net.connect(through, UTP).await.unwrap();
        // The first byte of a data packet is 0x01, and its payload follows 20 bytes of header.
        let mut reported = move |payload: &[u8]| loop {
            let (from_server, packet) = sent.try_recv().expect("the packet did not pass");
            if !from_server && packet[0] == 1 && packet.ends_with(payload) {
                return u32::from_be_bytes(packet[8..12].try_into().unwrap());
            }
        };
        roundtrip(&mut stream, b"first").await;
        let at_once = reported(b"first");
        sleep(Duration::from_secs(1)).await;
        roundtrip(&mut stream, b"after a pause").await;
        let later = reported(b"after a pause");
        let grew = later.wrapping_sub(at_once) as i32;
        assert!(grew.unsigned_abs() < 200_000, "the reported delay moved by {grew} us");
    }

    #[tokio::test]
    async fn switched_off_utp_neither_connects_nor_answers() {
        let server = Net::open(0, false).await.unwrap();
        let client = Net::open(0, true).await.unwrap();
        echo(&server.net);
        assert!(client.net.connect(local(server.port), UTP).await.is_err());
        server.net.set_utp(true);
        assert!(client.net.connect(local(server.port), UTP).await.is_ok());
    }

    #[tokio::test]
    async fn other_datagrams_reach_the_dht_side() {
        let mut server = Net::open(0, false).await.unwrap();
        let sender = UdpSocket::bind(local(0)).await.unwrap();
        sender.send_to(b"d1:y1:qe", local(server.port)).await.unwrap();
        let (_, datagrams) = server.dht.as_mut().unwrap();
        let (message, from) = timeout(Duration::from_secs(2), datagrams.recv()).await.unwrap().unwrap();
        assert_eq!((&message[..], from), (&b"d1:y1:qe"[..], sender.local_addr().unwrap()));
    }

    #[tokio::test]
    async fn dropping_it_frees_the_udp_port() {
        // Another test may be handed the freed number at once, so one of three has to do.
        for attempt in 1.. {
            let opened = Net::open(0, true).await.unwrap();
            let port = opened.port;
            drop(opened);
            sleep(Duration::from_millis(200)).await;
            match UdpSocket::bind((Ipv4Addr::UNSPECIFIED, port)).await {
                Ok(_) => break,
                Err(e) => assert!(attempt < 3, "still held: {e}"),
            }
        }
    }

    const ST_DATA: u8 = 0;
    const ST_STATE: u8 = 2;
    const ST_SYN: u8 = 4;

    /// A uTP packet written by hand, offering a window of 1 MiB.
    fn raw(kind: u8, conn: u16, seq: u16, ack: u16, payload: &[u8]) -> Vec<u8> {
        let mut packet = vec![kind << 4 | 1, 0];
        packet.extend(conn.to_be_bytes());
        packet.extend([0; 8]);
        packet.extend((1u32 << 20).to_be_bytes());
        packet.extend(seq.to_be_bytes());
        packet.extend(ack.to_be_bytes());
        packet.extend(payload);
        packet
    }

    /// A peer that does only what the test says. Its data starts at sequence number 2.
    struct Raw {
        socket: UdpSocket,
        conn: u16,
        ack: u16,
    }

    impl Raw {
        async fn open(port: u16, conn: u16) -> Raw {
            let socket = UdpSocket::bind(local(0)).await.unwrap();
            socket.connect(local(port)).await.unwrap();
            let mut buf = [0; 2048];
            // Sent again if unanswered, as clients do: hundreds open at once here and a datagram can be lost.
            let mut attempts = 0;
            loop {
                socket.send(&raw(ST_SYN, conn, 1, 0, &[])).await.unwrap();
                if let Ok(received) = timeout(Duration::from_millis(500), socket.recv(&mut buf)).await {
                    received.unwrap();
                    break;
                }
                attempts += 1;
                assert!(attempts < 5, "no SYN-ACK");
            }
            assert_eq!(buf[0] >> 4, ST_STATE);
            let ack = u16::from_be_bytes([buf[16], buf[17]]).wrapping_sub(1);
            Raw { socket, conn: conn + 1, ack }
        }

        async fn data(&self, seq: u16, payload: &[u8]) {
            let packet = raw(ST_DATA, self.conn, seq, self.ack, payload);
            // A burst can fill the system's buffers for a moment, which it reports as an error.
            for _ in 0..50 {
                if self.socket.send(&packet).await.is_ok() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("cannot send");
        }

        /// The next packet's acknowledgement number and window, if one comes in time.
        async fn heard(&self, within: Duration) -> Option<(u16, u32)> {
            let mut buf = [0; 2048];
            timeout(within, self.socket.recv(&mut buf)).await.ok()?.ok()?;
            let window = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            Some((u16::from_be_bytes([buf[18], buf[19]]), window))
        }

        async fn acked(&self, seq: u16) -> bool {
            let end = tokio::time::Instant::now() + Duration::from_secs(2);
            while let Some(left) = end.checked_duration_since(tokio::time::Instant::now()) {
                match self.heard(left).await {
                    Some((ack, _)) if ack == seq => return true,
                    Some(_) => {}
                    None => break,
                }
            }
            false
        }

        /// Sends `count` packets from `first` on, in order, not running ahead of the answers.
        async fn deliver(&self, first: u16, count: u16, payload: &[u8]) {
            for seq in first..first + count {
                self.data(seq, payload).await;
                if (seq - first) % 32 == 31 || seq == first + count - 1 {
                    assert!(self.acked(seq).await, "packet {seq} was not acknowledged");
                }
            }
        }
    }

    /// Accepts everything and reads it, from the moment `start` fires.
    fn sink(net: &Net, start: Arc<tokio::sync::Semaphore>) {
        let acceptor = net.acceptors().next().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = acceptor.accept().await {
                let start = start.clone();
                tokio::spawn(async move {
                    let _ = start.acquire().await;
                    let mut buf = vec![0; 65536];
                    while let Ok(1..) = stream.read.read(&mut buf).await {}
                });
            }
        });
    }

    fn reading() -> Arc<tokio::sync::Semaphore> {
        Arc::new(tokio::sync::Semaphore::new(1 << 20))
    }

    #[tokio::test]
    async fn a_repeated_syn_with_data_behind_it_kills_nothing() {
        let server = Net::open(0, true).await.unwrap();
        sink(&server.net, reading());
        for attempt in 0..60u16 {
            let peer = Raw::open(server.port, 100 + attempt * 2).await;
            peer.socket.send(&raw(ST_SYN, peer.conn - 1, 1, 0, &[])).await.unwrap();
            peer.data(2, b"hello").await;
            assert!(peer.acked(2).await, "connection {attempt} died");
        }
    }

    #[tokio::test]
    async fn strangers_do_not_take_the_reorder_room_of_others() {
        let server = Net::open(0, true).await.unwrap();
        sink(&server.net, reading());
        let mut strangers = Vec::new();
        for k in 0..56 {
            let peer = Raw::open(server.port, 100 + k * 2).await;
            peer.data(2, b"x").await;
            strangers.push(peer);
        }
        for seq in 4..284 {
            for peer in &strangers {
                peer.data(seq, &[0; 1200]).await;
            }
            if seq % 2 == 0 {
                sleep(Duration::from_millis(5)).await;
            }
        }
        sleep(Duration::from_millis(300)).await;
        let honest = Raw::open(server.port, 9000).await;
        honest.deliver(2, 1, &[1; 1000]).await;
        for seq in 4..14 {
            honest.data(seq, &[1; 1200]).await;
        }
        sleep(Duration::from_millis(200)).await;
        honest.data(3, &[1; 1200]).await;
        assert!(honest.acked(13).await, "what arrived out of order was thrown away");
    }

    #[tokio::test]
    async fn small_packets_out_of_order_fit_the_window() {
        let server = Net::open(0, true).await.unwrap();
        sink(&server.net, reading());
        let peer = Raw::open(server.port, 100).await;
        peer.deliver(2, 400, &[1; 1000]).await;
        for seq in 403..1003 {
            peer.data(seq, &[1; 500]).await;
            if seq % 16 == 0 {
                sleep(Duration::from_millis(1)).await;
            }
        }
        sleep(Duration::from_millis(200)).await;
        peer.data(402, &[1; 500]).await;
        assert!(peer.acked(1002).await, "packets inside the advertised window were thrown away");
    }

    #[tokio::test]
    async fn a_reader_catching_up_reopens_a_nearly_shut_window() {
        let server = Net::open(0, true).await.unwrap();
        let start = Arc::new(tokio::sync::Semaphore::new(0));
        sink(&server.net, start.clone());
        let peer = Raw::open(server.port, 100).await;
        // 384 KiB less these leaves room for one of our 1232-byte packets, not for two.
        peer.deliver(2, 391, &[1; 1000]).await;
        while peer.heard(Duration::from_millis(500)).await.is_some() {}
        start.add_permits(1);
        let update = peer.heard(Duration::from_secs(2)).await;
        assert!(update.is_some_and(|(_, window)| window > 100_000), "{update:?}");
    }

    #[tokio::test]
    async fn an_address_that_cannot_be_sent_to_fails_at_once() {
        let client = Net::open(0, true).await.unwrap();
        let began = std::time::Instant::now();
        assert!(client.net.connect(local(0), UTP).await.is_err());
        assert!(began.elapsed() < Duration::from_secs(1), "took {:?}", began.elapsed());
    }

    /// Most addresses in a swarm that refuse TCP are simply gone: waiting long for uTP there
    /// keeps others from being dialled.
    #[tokio::test]
    async fn a_refused_address_is_given_up_quickly() {
        let mute = UdpSocket::bind(local(0)).await.unwrap();
        let client = Net::open(0, true).await.unwrap();
        let began = std::time::Instant::now();
        let both = Ways { tcp: true, utp: true };
        assert!(client.net.connect(mute.local_addr().unwrap(), both).await.is_err());
        assert!(began.elapsed() < Duration::from_secs(2), "took {:?}", began.elapsed());
    }
}
