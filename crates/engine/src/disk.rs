//! All file work of the disk tier happens on two threads of its own, behind bounded queues: a
//! disk that hangs (a pulled USB drive, a dead network share) must cost the cache and nothing
//! else. Hashing and streaming never wait for it. One thread writes and removes, the other only
//! reads back: a player must not wait behind tens of megabytes on their way to a slow disk.

use std::fs::DirEntry;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};

/// Piece data waiting to be written.
const MAX_BYTES: usize = 32 << 20;
/// Jobs waiting, whatever their size.
const MAX_JOBS: usize = 256;

type Job = Box<dyn FnOnce() + Send>;

/// Whether this is a file the disk tier wrote: a piece, or one cut short. Nothing else in a
/// cache directory is ever removed, for whoever chose it may keep other things there.
pub(crate) fn piece_file(entry: &DirEntry) -> bool {
    let name = entry.file_name();
    let piece = name.to_str().is_some_and(|n| n.strip_suffix(".part").unwrap_or(n).parse::<u32>().is_ok());
    piece && entry.file_type().is_ok_and(|t| t.is_file())
}

fn pieces(folder: &Path) -> impl Iterator<Item = DirEntry> {
    std::fs::read_dir(folder).into_iter().flatten().flatten().filter(piece_file)
}

/// What the pieces in a torrent's folder take.
pub(crate) fn pieces_size(folder: &Path) -> u64 {
    pieces(folder).filter_map(|e| e.metadata().ok()).map(|m| m.len()).sum()
}

/// Removes the pieces in a torrent's folder, and the folder if that leaves it empty.
pub(crate) fn remove_pieces(folder: &Path) {
    for entry in pieces(folder) {
        let _ = std::fs::remove_file(entry.path());
    }
    let _ = std::fs::remove_dir(folder);
}

pub(crate) struct DiskThread {
    jobs: mpsc::Sender<(usize, Job)>,
    reads: mpsc::Sender<Job>,
    bytes: Arc<AtomicUsize>,
    count: Arc<AtomicUsize>,
    reading: Arc<AtomicUsize>,
}

impl DiskThread {
    pub fn start() -> std::io::Result<DiskThread> {
        let (jobs, queue) = mpsc::channel::<(usize, Job)>();
        let bytes = Arc::new(AtomicUsize::new(0));
        let count = Arc::new(AtomicUsize::new(0));
        let (done_bytes, done_count) = (bytes.clone(), count.clone());
        // The threads end when the session is dropped and the queues close.
        std::thread::Builder::new().name("disk".into()).spawn(move || {
            for (size, job) in queue {
                job();
                done_bytes.fetch_sub(size, Ordering::Relaxed);
                done_count.fetch_sub(1, Ordering::Relaxed);
            }
        })?;
        let (reads, queue) = mpsc::channel::<Job>();
        let reading = Arc::new(AtomicUsize::new(0));
        let done_reading = reading.clone();
        std::thread::Builder::new().name("disk-read".into()).spawn(move || {
            for job in queue {
                job();
                done_reading.fetch_sub(1, Ordering::Relaxed);
            }
        })?;
        Ok(DiskThread { jobs, reads, bytes, count, reading })
    }

    /// Queues a read; `false` when the disk is not answering those already asked for.
    pub fn read(&self, job: impl FnOnce() + Send + 'static) -> bool {
        if self.reading.load(Ordering::Relaxed) >= MAX_JOBS {
            return false;
        }
        self.reading.fetch_add(1, Ordering::Relaxed);
        self.reads.send(Box::new(job)).is_ok()
    }

    /// Queues a job holding `size` bytes; `false` when the disk is too far behind to take it.
    pub fn submit(&self, size: usize, job: impl FnOnce() + Send + 'static) -> bool {
        let queued = self.bytes.load(Ordering::Relaxed);
        if self.count.load(Ordering::Relaxed) >= MAX_JOBS || (queued > 0 && queued + size > MAX_BYTES) {
            return false;
        }
        self.bytes.fetch_add(size, Ordering::Relaxed);
        self.send(size, Box::new(job))
    }

    /// Queues work that must not be skipped and holds no data: removals and sweeps.
    pub fn queue(&self, job: impl FnOnce() + Send + 'static) {
        self.send(0, Box::new(job));
    }

    fn send(&self, size: usize, job: Job) -> bool {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.jobs.send((size, job)).is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_stuck_disk_fills_a_bounded_queue() {
        let disk = DiskThread::start().unwrap();
        let (release, stuck) = mpsc::channel::<()>();
        assert!(disk.submit(MAX_BYTES, move || {
            let _ = stuck.recv_timeout(Duration::from_secs(30));
        }));
        assert!(!disk.submit(1, || {}), "over the byte limit");
        for _ in 1..MAX_JOBS {
            assert!(disk.submit(0, || {}));
        }
        assert!(!disk.submit(0, || {}), "over the job limit");
        drop(release);
    }
}
