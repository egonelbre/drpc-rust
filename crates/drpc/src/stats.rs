//! Optional payload-byte statistics, grouped by exact RPC path bytes.
//!
//! Reads count complete packets routed to an active stream, including ignored
//! terminal packets. Writes count each frame's payload when its first transport
//! write is attempted, even if that write fails. Headers are excluded. Client
//! Invoke/metadata output is included; server Invoke/metadata input precedes
//! stream creation and is excluded, matching Go's stream accounting.
//! Failure/cancellation totals can differ because Go counts frames passed to its
//! buffered writer, while Rust counts frames whose transport writes are attempted.
use bytes::Bytes;
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};

/// A point-in-time copy of independently sampled byte counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// Received stream packet payload bytes.
    pub read: u64,
    /// Payload bytes in frames whose writes were attempted.
    pub written: u64,
}

/// Atomic payload counters. Additions wrap at u64::MAX, as in Go.
#[derive(Debug, Default)]
pub struct Counters {
    read: AtomicU64,
    written: AtomicU64,
}
impl Counters {
    /// Add received payload bytes without allocating.
    pub fn add_read(&self, bytes: u64) {
        self.read.fetch_add(bytes, Ordering::Relaxed);
    }
    /// Add attempted outgoing payload bytes without allocating.
    pub fn add_written(&self, bytes: u64) {
        self.written.fetch_add(bytes, Ordering::Relaxed);
    }
    /// Sample both counters independently; concurrent additions need not appear
    /// in the same snapshot. Neither counter is reset.
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            read: self.read.load(Ordering::Relaxed),
            written: self.written.load(Ordering::Relaxed),
        }
    }
}

/// Shared per-path collection. Supply clones to connection options to aggregate
/// multiple connections, or separate instances to collect them independently.
/// Entries persist for this collector's lifetime. Each new path allocates a
/// counter; subsequent calls and counter updates reuse existing storage.
/// Servers record only paths registered in their Mux, so unknown peer-supplied
/// paths cannot grow the collection. Clients record application-selected paths;
/// the application must bound their cardinality when retaining this collector.
#[derive(Clone, Debug, Default)]
pub struct Stats(Arc<Mutex<HashMap<Bytes, Arc<Counters>>>>);
impl Stats {
    pub(crate) fn for_rpc(&self, path: &Bytes) -> Arc<Counters> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(path.clone())
            .or_default()
            .clone()
    }
    /// Sample one registered path without allocating. Unknown paths return None.
    pub fn get(&self, path: &[u8]) -> Option<Snapshot> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(path)
            .map(|counter| counter.snapshot())
    }
    /// Copy all registered paths and independently sampled counters into a map.
    /// This allocates the result map and does not reset the live collection.
    pub fn snapshot(&self) -> HashMap<Bytes, Snapshot> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(path, counter)| (path.clone(), counter.snapshot()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn poisoned_collection_retains_existing_counters() {
        let stats = Stats::default();
        let path = Bytes::from_static(b"/rpc");
        stats.for_rpc(&path).add_read(7);
        let _ = std::panic::catch_unwind(|| {
            let _guard = stats.0.lock().unwrap();
            panic!("poison the stats lock");
        });
        stats.for_rpc(&path).add_written(3);
        assert_eq!(
            stats.get(&path),
            Some(Snapshot {
                read: 7,
                written: 3
            })
        );
        assert_eq!(stats.snapshot().len(), 1);
    }

    #[test]
    fn counters_wrap_like_go_and_snapshot_does_not_reset() {
        let counters = Counters::default();
        counters.add_read(u64::MAX);
        counters.add_read(2);
        counters.add_written(u64::MAX);
        counters.add_written(3);
        assert_eq!(
            counters.snapshot(),
            Snapshot {
                read: 1,
                written: 2
            }
        );
        assert_eq!(
            counters.snapshot(),
            Snapshot {
                read: 1,
                written: 2
            }
        );
    }
}
