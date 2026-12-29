//! Finding peers: announcing to trackers and asking the DHT. What they answer comes back to the
//! torrent as `Internal::Peers`.

use super::Internal;
use crate::session::Shared;
use crate::tracker::{self, Announce};
use crate::InfoHash;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinSet};

pub(super) struct Discovery {
    hash: InfoHash,
    shared: Arc<Shared>,
    found: mpsc::UnboundedSender<Internal>,
    trackers: Vec<String>,
    tasks: JoinSet<()>,
    dht: Vec<AbortHandle>,
    /// Announcers for the trackers we added, to be ended if the torrent turns out private.
    open: Vec<(String, AbortHandle)>,
    announced: bool,
}

/// What an announce says about us that changes over a torrent's life.
pub(super) struct Progress {
    pub uploaded: u64,
    pub downloaded: u64,
    /// Unknown before the metadata; anything non-zero means "not a seeder".
    pub left: u64,
}

impl Progress {
    pub fn starting(length: Option<u64>) -> Progress {
        Progress { uploaded: 0, downloaded: 0, left: length.unwrap_or(1 << 30) }
    }
}

impl Discovery {
    pub fn new(hash: InfoHash, shared: Arc<Shared>, found: mpsc::UnboundedSender<Internal>, trackers: Vec<String>) -> Discovery {
        Discovery {
            hash,
            shared,
            found,
            trackers,
            tasks: JoinSet::new(),
            dht: Vec::new(),
            open: Vec::new(),
            announced: false,
        }
    }

    /// Asks everybody. A private torrent asks only its own trackers.
    pub fn start(&mut self, private: bool, length: Option<u64>) {
        for url in self.trackers.clone() {
            self.announce(url, false, length);
        }
        if private {
            return;
        }
        for url in self.shared.config().default_trackers.clone() {
            if !self.trackers.contains(&url) {
                let task = self.announce(url.clone(), true, length);
                self.open.push((url.clone(), task));
                self.trackers.push(url);
            }
        }
        self.start_dht();
    }

    /// Trackers that came with another link to the same torrent.
    pub fn add(&mut self, trackers: Vec<String>, length: Option<u64>) {
        for url in trackers {
            if !self.trackers.contains(&url) && self.trackers.len() < crate::metainfo::MAX_TRACKERS {
                self.announce(url.clone(), false, length);
                self.trackers.push(url);
            }
        }
    }

    /// `open`: a tracker we added ourselves, which anybody may announce to.
    fn announce(&mut self, url: String, open: bool, length: Option<u64>) -> AbortHandle {
        let shared = self.shared.clone();
        let found = self.found.clone();
        let announce = self.message(tracker::Event::Started, 100, Progress::starting(length));
        self.announced = true;
        self.tasks.spawn(async move {
            let mut announce = announce;
            let mut failures = 0u32;
            loop {
                let wait = match tracker::announce(&shared.client, &url, &announce).await {
                    Ok(response) => {
                        failures = 0;
                        announce.event = tracker::Event::None;
                        if found.send(Internal::Peers { peers: response.peers, open }).is_err() {
                            return;
                        }
                        response.interval.clamp(Duration::from_secs(60), Duration::from_secs(1800))
                    }
                    Err(e) => {
                        failures += 1;
                        tracing::debug!(tracker = %crate::redact_url(&url), error = %e, "announce failed");
                        Duration::from_secs((5u64 << failures.min(8)).min(900))
                    }
                };
                tokio::time::sleep(wait).await;
            }
        })
    }

    fn message(&self, event: tracker::Event, numwant: u32, progress: Progress) -> Announce {
        Announce {
            info_hash: self.hash,
            peer_id: self.shared.peer_id,
            port: self.shared.listen_port,
            uploaded: progress.uploaded,
            downloaded: progress.downloaded,
            left: progress.left,
            event,
            numwant,
            key: self.shared.key,
        }
    }

    fn start_dht(&mut self) {
        let Some(dht) = self.shared.dht.clone() else { return };
        let found = self.found.clone();
        let hash = self.hash;
        let port = self.shared.listen_port;
        let (peers_tx, mut peers_rx) = mpsc::unbounded_channel();
        self.dht.push(self.tasks.spawn(async move {
            while let Some(peers) = peers_rx.recv().await {
                if found.send(Internal::Peers { peers, open: true }).is_err() {
                    return;
                }
            }
        }));
        let shared = self.shared.clone();
        self.dht.push(self.tasks.spawn(async move {
            let mut round = 0u32;
            loop {
                let answered = dht.get_peers(hash, port, peers_tx.clone()).await;
                round += 1;
                // Look again soon while the swarm is still being found.
                let wait = if answered == 0 {
                    15
                } else if round < 3 || shared.active.load(Ordering::Relaxed) > 0 && round < 8 {
                    45
                } else {
                    300
                };
                tokio::time::sleep(Duration::from_secs(wait)).await;
            }
        }));
    }

    /// Stops asking the world: the torrent turned out private.
    pub fn go_private(&mut self) {
        for task in self.dht.drain(..) {
            task.abort();
        }
        for (url, task) in std::mem::take(&mut self.open) {
            task.abort();
            self.trackers.retain(|t| *t != url);
        }
    }

    /// Ends the asking and tells the trackers we are leaving.
    pub fn stop(&mut self, progress: Progress) {
        self.tasks.abort_all();
        if !std::mem::take(&mut self.announced) {
            return;
        }
        let announce = self.message(tracker::Event::Stopped, 0, progress);
        for url in self.trackers.clone() {
            let client = self.shared.client.clone();
            let announce = announce.clone();
            tokio::spawn(async move {
                let _ = tracker::announce(&client, &url, &announce).await;
            });
        }
    }
}
