//! Mainline DHT (BEP 5), IPv4: finds peers for a torrent and announces us. We send queries in
//! read-only mode (BEP 43) and answer the simple ones.

use crate::bencode::{self, Value};
use crate::net::Datagrams;
use crate::tracker::parse_compact;
use crate::InfoHash;
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr, SocketAddrV4};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::{lookup_host, UdpSocket};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::timeout;

pub const BOOTSTRAP: &[&str] = &[
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "router.utorrent.com:6881",
    "dht.libtorrent.org:25401",
];

type NodeId = [u8; 20];

const TABLE_LIMIT: usize = 600;
const PARALLEL: usize = 8;
const CLOSEST: usize = 8;
const MAX_QUERIES: usize = 120;
const QUERY_TIMEOUT: Duration = Duration::from_millis(2500);

#[derive(Default)]
struct State {
    table: HashMap<SocketAddrV4, NodeId>,
    pending: HashMap<(u16, SocketAddrV4), oneshot::Sender<Value>>,
    next_tx: u16,
}

pub struct Dht {
    socket: Arc<UdpSocket>,
    state: Arc<Mutex<State>>,
    id: NodeId,
    bootstrap: Vec<String>,
    receiver: tokio::task::JoinHandle<()>,
}

impl Drop for Dht {
    fn drop(&mut self) {
        self.receiver.abort();
    }
}

fn distance(a: &NodeId, b: &NodeId) -> NodeId {
    std::array::from_fn(|i| a[i] ^ b[i])
}

impl Dht {
    /// Sends on `socket`, which it shares with uTP, and answers what arrives in `datagrams`.
    pub(crate) fn start(
        socket: Arc<UdpSocket>,
        datagrams: Datagrams,
        bootstrap: Vec<String>,
        saved: &[SocketAddrV4],
    ) -> Arc<Dht> {
        let id: NodeId = rand::random();
        let state = Arc::new(Mutex::new(State::default()));
        for &addr in saved.iter().take(TABLE_LIMIT) {
            // The id is unknown until the node answers; a random one keeps it usable as a seed.
            state.lock().unwrap().table.insert(addr, rand::random());
        }
        let receiver = tokio::spawn(receive(socket.clone(), datagrams, state.clone(), id));
        Arc::new(Dht { socket, state, id, bootstrap, receiver })
    }

    pub fn local_port(&self) -> u16 {
        self.socket.local_addr().map(|a| a.port()).unwrap_or(0)
    }

    /// Nodes worth remembering for the next start.
    pub fn nodes(&self) -> Vec<SocketAddrV4> {
        self.state.lock().unwrap().table.keys().copied().take(200).collect()
    }

    async fn query(&self, to: SocketAddrV4, method: &'static str, mut args: Vec<(&'static str, Value)>) -> Option<Value> {
        let (tx, waiting) = {
            let mut state = self.state.lock().unwrap();
            state.next_tx = state.next_tx.wrapping_add(1);
            let tx = state.next_tx;
            let (send, waiting) = oneshot::channel();
            state.pending.insert((tx, to), send);
            (tx, waiting)
        };
        args.push(("id", bencode::bytes(&self.id)));
        let message = bencode::dict([
            ("a", bencode::dict(args)),
            ("q", bencode::bytes(method.as_bytes())),
            ("ro", Value::Int(1)),
            ("t", bencode::bytes(&tx.to_be_bytes())),
            ("y", bencode::bytes(b"q")),
        ]);
        let answer = match self.socket.send_to(&message.encode(), to).await {
            Ok(_) => timeout(QUERY_TIMEOUT, waiting).await.ok().and_then(Result::ok),
            Err(_) => None,
        };
        let mut state = self.state.lock().unwrap();
        state.pending.remove(&(tx, to));
        match &answer {
            Some(reply) => {
                if let Some(id) = reply.get("id").and_then(Value::bytes).and_then(|b| NodeId::try_from(&b[..]).ok()) {
                    if state.table.len() < TABLE_LIMIT || state.table.contains_key(&to) {
                        state.table.insert(to, id);
                    }
                }
            }
            None => {
                state.table.remove(&to);
            }
        }
        answer
    }

    async fn seeds(&self, target: &NodeId) -> Vec<(NodeId, SocketAddrV4)> {
        let mut nodes: Vec<(NodeId, SocketAddrV4)> = self
            .state
            .lock()
            .unwrap()
            .table
            .iter()
            .map(|(a, id)| (*id, *a))
            .collect();
        nodes.sort_by_key(|(id, _)| distance(id, target));
        nodes.truncate(CLOSEST * 4);
        if nodes.len() < CLOSEST {
            for host in &self.bootstrap {
                if let Ok(Ok(addrs)) = timeout(Duration::from_secs(5), lookup_host(host.as_str())).await {
                    for addr in addrs {
                        if let SocketAddr::V4(v4) = addr {
                            // Maximal distance: routers are asked only to find real nodes.
                            nodes.push((std::array::from_fn(|i| !target[i]), v4));
                        }
                    }
                }
            }
        }
        nodes
    }

    /// Looks `info_hash` up, sending every peer found to `found`, then announces `port` to the
    /// closest nodes. Returns how many nodes answered.
    pub async fn get_peers(self: &Arc<Self>, info_hash: InfoHash, port: u16, found: mpsc::UnboundedSender<Vec<SocketAddr>>) -> usize {
        let target = info_hash.0;
        let mut frontier = self.seeds(&target).await;
        let mut asked: HashSet<SocketAddrV4> = HashSet::new();
        let mut answered: Vec<(NodeId, SocketAddrV4, bytes::Bytes)> = Vec::new();
        let mut running = JoinSet::new();
        let mut reported: HashSet<SocketAddr> = HashSet::new();
        let mut replies = 0;

        loop {
            frontier.sort_by_key(|(id, _)| distance(id, &target));
            frontier.dedup_by_key(|(_, a)| *a);
            // Stop once the closest nodes that answered are closer than anything unasked.
            answered.sort_by_key(|(id, _, _)| distance(id, &target));
            let bound = answered.get(CLOSEST - 1).map(|(id, _, _)| distance(id, &target));
            while running.len() < PARALLEL && asked.len() < MAX_QUERIES {
                let Some(at) = frontier.iter().position(|(id, a)| {
                    !asked.contains(a) && bound.is_none_or(|b| distance(id, &target) < b)
                }) else {
                    break;
                };
                let (_, addr) = frontier.remove(at);
                asked.insert(addr);
                let dht = self.clone();
                running.spawn(async move {
                    let reply = dht
                        .query(addr, "get_peers", vec![("info_hash", bencode::bytes(&target))])
                        .await;
                    (addr, reply)
                });
            }
            let Some(done) = running.join_next().await else {
                break;
            };
            let Ok((addr, Some(reply))) = done else {
                continue;
            };
            replies += 1;
            if let Some(nodes) = reply.get("nodes").and_then(Value::bytes) {
                for n in nodes.chunks_exact(26) {
                    let mut peers = Vec::new();
                    parse_compact(&n[20..], &mut peers);
                    if let Some(SocketAddr::V4(v4)) = peers.first() {
                        if usable(v4) && !asked.contains(v4) {
                            frontier.push((n[..20].try_into().unwrap(), *v4));
                        }
                    }
                }
            }
            if let Some(values) = reply.get("values").and_then(Value::list) {
                let mut peers = Vec::new();
                for v in values {
                    if let Some(b) = v.bytes() {
                        parse_compact(b, &mut peers);
                    }
                }
                peers.retain(|p| reported.insert(*p));
                if !peers.is_empty() {
                    let _ = found.send(peers);
                }
            }
            let id = reply.get("id").and_then(Value::bytes).and_then(|b| NodeId::try_from(&b[..]).ok());
            let token = reply.get("token").and_then(Value::bytes).cloned();
            if let (Some(id), Some(token)) = (id, token) {
                answered.push((id, addr, token));
            }
        }

        answered.sort_by_key(|(id, _, _)| distance(id, &target));
        for (_, addr, token) in answered.into_iter().take(CLOSEST) {
            let dht = self.clone();
            tokio::spawn(async move {
                dht.query(
                    addr,
                    "announce_peer",
                    vec![
                        ("info_hash", bencode::bytes(&target)),
                        ("port", Value::Int(port as i64)),
                        ("token", Value::Bytes(token)),
                        ("implied_port", Value::Int(0)),
                    ],
                )
                .await;
            });
        }
        replies
    }
}

/// Rejects addresses a remote node has no business sending us.
fn usable(addr: &SocketAddrV4) -> bool {
    let ip = addr.ip();
    let allowed = !crate::guard::off_limits((*ip).into());
    allowed && addr.port() != 0 && !ip.is_unspecified() && !ip.is_multicast() && !ip.is_broadcast()
}

async fn receive(socket: Arc<UdpSocket>, mut datagrams: Datagrams, state: Arc<Mutex<State>>, id: NodeId) {
    while let Some((buf, from)) = datagrams.recv().await {
        let IpAddr::V4(ip) = from.ip() else { continue };
        let from = SocketAddrV4::new(ip, from.port());
        let Ok(message) = bencode::decode(bytes::Bytes::from(buf)) else {
            continue;
        };
        let Some(t) = message.get("t").and_then(Value::bytes) else { continue };
        match message.get("y").and_then(Value::str) {
            Some("r") => {
                let Ok(tx) = <[u8; 2]>::try_from(&t[..]) else { continue };
                let waiting = state.lock().unwrap().pending.remove(&(u16::from_be_bytes(tx), from));
                if let (Some(waiting), Some(r)) = (waiting, message.get("r")) {
                    let _ = waiting.send(r.clone());
                }
            }
            Some("q") => {
                let known = matches!(message.get("q").and_then(Value::str), Some("ping" | "find_node" | "get_peers"));
                if !known {
                    continue;
                }
                let reply = bencode::dict([
                    ("r", bencode::dict([("id", bencode::bytes(&id)), ("nodes", bencode::bytes(b""))])),
                    ("t", Value::Bytes(t.clone())),
                    ("y", bencode::bytes(b"r")),
                ]);
                let _ = socket.send_to(&reply.encode(), from).await;
            }
            _ => {}
        }
    }
}
