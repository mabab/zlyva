//! HTTP (BEP 3, 23, 7) and UDP (BEP 15) tracker announces.

use crate::bencode::{self, Value};
use crate::InfoHash;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;
use tokio::net::{lookup_host, UdpSocket};
use tokio::time::timeout;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    None,
    Started,
    Stopped,
}

#[derive(Debug, Clone, Copy)]
pub struct Announce {
    pub info_hash: InfoHash,
    pub peer_id: [u8; 20],
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    pub event: Event,
    pub numwant: u32,
    pub key: u32,
}

#[derive(Debug, Default)]
pub struct Response {
    pub peers: Vec<SocketAddr>,
    pub interval: Duration,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("unsupported tracker scheme")]
    Scheme,
    #[error("tracker timed out")]
    Timeout,
    #[error("tracker: {0}")]
    Failure(String),
    #[error("tracker: malformed answer")]
    Malformed,
    #[error("tracker: {0}")]
    Io(#[from] std::io::Error),
    #[error("tracker: {0}")]
    Http(String),
}

const MAX_RESPONSE: usize = 1 << 20;

pub async fn announce(client: &reqwest::Client, url: &str, req: &Announce) -> Result<Response, Error> {
    if url.starts_with("http://") || url.starts_with("https://") {
        announce_http(client, url, req).await
    } else if url.starts_with("udp://") {
        announce_udp(url, req).await
    } else {
        Err(Error::Scheme)
    }
}

fn escape(bytes: &[u8]) -> String {
    percent_encoding::percent_encode(bytes, percent_encoding::NON_ALPHANUMERIC).to_string()
}

async fn announce_http(client: &reqwest::Client, url: &str, req: &Announce) -> Result<Response, Error> {
    // The query is built by hand: info_hash and peer_id are raw bytes, which URL builders
    // would treat as text.
    // Behind a fragment the question would never be sent.
    let url = url.split('#').next().unwrap_or_default();
    if !url::Url::parse(url).is_ok_and(|u| crate::guard::tracker_allowed(&u)) {
        return Err(Error::Http("address not allowed".into()));
    }
    let separator = if url.contains('?') { '&' } else { '?' };
    let event = match req.event {
        Event::None => "",
        Event::Started => "&event=started",
        Event::Stopped => "&event=stopped",
    };
    let full = format!(
        "{url}{separator}info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&compact=1&numwant={}&key={:08x}{event}",
        escape(&req.info_hash.0),
        escape(&req.peer_id),
        req.port,
        req.uploaded,
        req.downloaded,
        req.left,
        req.numwant,
        req.key,
    );
    // reqwest errors carry the URL, which holds the passkey: never let it through.
    let http = |e: reqwest::Error| Error::Http(e.without_url().to_string());
    let mut response = client.get(full).send().await.map_err(http)?;
    if !response.status().is_success() {
        return Err(Error::Http(format!("HTTP {}", response.status().as_u16())));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(http)? {
        body.extend_from_slice(&chunk);
        if body.len() > MAX_RESPONSE {
            return Err(Error::Malformed);
        }
    }
    parse_http(body)
}

fn parse_http(body: Vec<u8>) -> Result<Response, Error> {
    let v = bencode::decode(body).map_err(|_| Error::Malformed)?;
    if let Some(reason) = v.get("failure reason").and_then(Value::str) {
        return Err(Error::Failure(reason.chars().take(200).collect()));
    }
    let mut peers = Vec::new();
    match v.get("peers") {
        Some(Value::Bytes(b)) => parse_compact(b, &mut peers),
        Some(Value::List(list)) => {
            for p in list {
                let ip = p.get("ip").and_then(Value::str).and_then(|s| s.parse::<IpAddr>().ok());
                let port = p.get("port").and_then(Value::int).and_then(|n| u16::try_from(n).ok());
                if let (Some(ip), Some(port)) = (ip, port) {
                    peers.push(SocketAddr::new(ip, port));
                }
            }
        }
        _ => {}
    }
    if let Some(b) = v.get("peers6").and_then(Value::bytes) {
        parse_compact6(b, &mut peers);
    }
    let int = |k: &str| v.get(k).and_then(Value::int).and_then(|n| u32::try_from(n).ok());
    Ok(Response {
        peers,
        interval: Duration::from_secs(int("interval").unwrap_or(1800) as u64),
    })
}

/// Compact IPv4 peer list: 4 bytes of address, 2 of port.
pub fn parse_compact(data: &[u8], out: &mut Vec<SocketAddr>) {
    for c in data.chunks_exact(6) {
        let port = u16::from_be_bytes([c[4], c[5]]);
        if port != 0 {
            let ip = Ipv4Addr::new(c[0], c[1], c[2], c[3]);
            out.push(SocketAddr::new(ip.into(), port));
        }
    }
}

pub fn parse_compact6(data: &[u8], out: &mut Vec<SocketAddr>) {
    for c in data.chunks_exact(18) {
        let port = u16::from_be_bytes([c[16], c[17]]);
        if port != 0 {
            let ip = Ipv6Addr::from(<[u8; 16]>::try_from(&c[..16]).unwrap());
            out.push(SocketAddr::new(ip.into(), port));
        }
    }
}

async fn announce_udp(url: &str, req: &Announce) -> Result<Response, Error> {
    let parsed = url::Url::parse(url).map_err(|_| Error::Scheme)?;
    let host = parsed.host_str().ok_or(Error::Scheme)?;
    let port = parsed.port().ok_or(Error::Scheme)?;
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let addr = timeout(Duration::from_secs(5), lookup_host((host, port)))
        .await
        .map_err(|_| Error::Timeout)??
        .find(|a| !crate::guard::off_limits(a.ip()))
        .ok_or(Error::Timeout)?;
    let bind: SocketAddr = if addr.is_ipv4() {
        "0.0.0.0:0".parse().unwrap()
    } else {
        "[::]:0".parse().unwrap()
    };
    let socket = UdpSocket::bind(bind).await?;
    socket.connect(addr).await?;

    // connect
    let tx: u32 = rand::random();
    let mut packet = Vec::with_capacity(98);
    packet.extend_from_slice(&0x0417_2710_1980u64.to_be_bytes());
    packet.extend_from_slice(&0u32.to_be_bytes());
    packet.extend_from_slice(&tx.to_be_bytes());
    let reply = exchange(&socket, &packet, tx, 0).await?;
    let connection = reply.get(8..16).ok_or(Error::Malformed)?.to_vec();

    // announce
    let tx: u32 = rand::random();
    packet.clear();
    packet.extend_from_slice(&connection);
    packet.extend_from_slice(&1u32.to_be_bytes());
    packet.extend_from_slice(&tx.to_be_bytes());
    packet.extend_from_slice(&req.info_hash.0);
    packet.extend_from_slice(&req.peer_id);
    packet.extend_from_slice(&req.downloaded.to_be_bytes());
    packet.extend_from_slice(&req.left.to_be_bytes());
    packet.extend_from_slice(&req.uploaded.to_be_bytes());
    let event: u32 = match req.event {
        Event::None => 0,
        Event::Started => 2,
        Event::Stopped => 3,
    };
    packet.extend_from_slice(&event.to_be_bytes());
    packet.extend_from_slice(&0u32.to_be_bytes()); // ip: the sender's
    packet.extend_from_slice(&req.key.to_be_bytes());
    packet.extend_from_slice(&req.numwant.to_be_bytes());
    packet.extend_from_slice(&req.port.to_be_bytes());
    let reply = exchange(&socket, &packet, tx, 1).await?;
    if reply.len() < 20 {
        return Err(Error::Malformed);
    }
    let word = |at: usize| u32::from_be_bytes(reply[at..at + 4].try_into().unwrap());
    let mut peers = Vec::new();
    if addr.is_ipv4() {
        parse_compact(&reply[20..], &mut peers);
    } else {
        parse_compact6(&reply[20..], &mut peers);
    }
    Ok(Response {
        peers,
        interval: Duration::from_secs(word(8) as u64),
    })
}

/// Sends `packet` and waits for the answer with our transaction id, retrying twice.
async fn exchange(socket: &UdpSocket, packet: &[u8], tx: u32, action: u32) -> Result<Vec<u8>, Error> {
    let mut buf = vec![0u8; 4096];
    for wait in [3, 6] {
        socket.send(packet).await?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(wait);
        while let Ok(received) = tokio::time::timeout_at(deadline, socket.recv(&mut buf)).await {
            let n = received?;
            if n < 8 || buf[4..8] != tx.to_be_bytes() {
                continue;
            }
            let got = u32::from_be_bytes(buf[0..4].try_into().unwrap());
            if got == 3 {
                let reason = String::from_utf8_lossy(&buf[8..n]);
                return Err(Error::Failure(reason.chars().take(200).collect()));
            }
            if got == action {
                buf.truncate(n);
                return Ok(buf);
            }
        }
    }
    Err(Error::Timeout)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Takes one request, answers it with `reply` and returns its first line.
    async fn serve_once(listener: TcpListener, reply: String) -> String {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = vec![0; 4096];
        let n = stream.read(&mut buf).await.unwrap();
        stream.write_all(reply.as_bytes()).await.unwrap();
        String::from_utf8_lossy(&buf[..n]).to_string()
    }

    fn hello() -> Announce {
        Announce {
            info_hash: InfoHash([1; 20]),
            peer_id: [2; 20],
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1,
            event: Event::Started,
            numwant: 10,
            key: 3,
        }
    }

    fn ok() -> String {
        let body = "d8:intervali60e5:peers0:e";
        format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len())
    }

    fn moved_to(location: String) -> String {
        format!("HTTP/1.1 302 Found\r\nlocation: {location}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
    }

    #[tokio::test]
    async fn a_redirect_must_still_be_an_announce() {
        let tracker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let victim = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", tracker.local_addr().unwrap());
        // The words are there, the announce is not.
        let target = format!("http://{}/announce?link=magnet&save&x=info_hash=", victim.local_addr().unwrap());
        tokio::spawn(serve_once(tracker, moved_to(target)));
        let hit = tokio::spawn(serve_once(victim, ok()));
        let client = crate::session::http_client().unwrap();
        assert!(announce(&client, &url, &hello()).await.is_err());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!hit.is_finished(), "the redirect was followed");
    }

    #[tokio::test]
    async fn our_announces_say_what_they_are() {
        let tracker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", tracker.local_addr().unwrap());
        let seen = tokio::spawn(serve_once(tracker, ok()));
        let client = crate::session::http_client().unwrap();
        announce(&client, &url, &hello()).await.unwrap();
        assert!(seen.await.unwrap().to_lowercase().contains("\r\nzlyva-announce: 1\r\n"));
    }

    #[tokio::test]
    async fn a_tracker_cannot_send_us_somewhere_else_on_this_machine() {
        let tracker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let victim = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/announce", tracker.local_addr().unwrap());
        let redirect = format!(
            "HTTP/1.1 302 Found\r\nlocation: http://{}/latest/meta-data/\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            victim.local_addr().unwrap()
        );
        tokio::spawn(serve_once(tracker, redirect));
        let hit = tokio::spawn(serve_once(victim, ok()));
        let client = crate::session::http_client().unwrap();
        assert!(announce(&client, &url, &hello()).await.is_err());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!hit.is_finished(), "the redirect was followed");
    }

    #[tokio::test]
    async fn a_tracker_on_this_machine_is_only_asked_to_announce() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let hit = tokio::spawn(serve_once(listener, ok()));
        let client = crate::session::http_client().unwrap();
        for url in [
            format!("http://127.0.0.1:{port}/stream/x?link=abc&save&"),
            format!("http://localhost:{port}/settings"),
            format!("http://127.1:{port}/a/announce"),
        ] {
            assert!(announce(&client, &url, &hello()).await.is_err(), "{url}");
        }
        assert!(!hit.is_finished(), "a request got through");
        let url = format!("http://127.0.0.1:{port}/announce?passkey=1");
        assert!(announce(&client, &url, &hello()).await.is_ok());
    }

    #[test]
    fn parses_compact_and_dictionary_answers() {
        let mut body = b"d8:completei3e10:incompletei1e8:intervali60e5:peers6:".to_vec();
        body.extend_from_slice(&[127, 0, 0, 1, 0x1a, 0xe1, b'e']);
        let r = parse_http(body).unwrap();
        assert_eq!(r.peers, ["127.0.0.1:6881".parse().unwrap()]);
        assert_eq!(r.interval.as_secs(), 60);

        let r = parse_http(b"d5:peersld2:ip8:10.0.0.24:porti5000eeee".to_vec()).unwrap();
        assert_eq!(r.peers, ["10.0.0.2:5000".parse().unwrap()]);

        assert!(matches!(
            parse_http(b"d14:failure reason6:bannede".to_vec()),
            Err(Error::Failure(f)) if f == "banned"
        ));
    }
}
