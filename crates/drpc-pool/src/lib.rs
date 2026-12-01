//! Keyed caching of DRPC connections. Limits bound cached connections, not RPC
//! concurrency. Checked-out connections are owned by the caller until returned.
//!
//! Memory use is allocation-conscious. Cache storage is reusable and bounded
//! when capacity limits are set; callers bound concurrent checked-out calls and
//! dials. Unlimited cache options retain entries until eviction or pool drop.
//!
//! Prefer [`Pool::get`] for a logical client that acquires and returns connections
//! around calls. [`RpcRecv::finish`](drpc::RpcRecv::finish) also waits for its connection to return
//! to the cache. The lower-level [`Pool::take`] and [`Pool::put`] methods let the
//! application manage that ownership explicitly, as this cache-only example shows:
//!
//! ```
//! use drpc::{Client, ConnectionOptions};
//! use drpc_pool::{Options, Pool};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), drpc::Error> {
//! let mut options = Options::default();
//! options.capacity = Some(8);
//! options.key_capacity = Some(2);
//! let pool = Pool::new(options)?;
//! let (io, _peer) = tokio::io::duplex(64);
//! let connection = Client::attach(io, ConnectionOptions::default())?;
//! // Return only idle connections, with no other clone being used by a caller.
//! pool.put("backend", connection);
//! let connection = pool.take(&"backend").expect("cached connection");
//! assert!(pool.take(&"backend").is_none());
//! connection.shutdown().await?;
//! # Ok(())
//! # }
//! ```
#![forbid(unsafe_code)]
#![deny(missing_docs)]

use drpc::{Client, Error};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::{sync::Notify, task::AbortHandle, time::Instant};

mod lease;
pub use lease::Lease;
mod client;
pub use client::PooledClient;
mod stream;
pub use stream::{PooledRecvHalf, PooledStream};

/// Cache limits. Unlike Go's signed limits, `None` means unlimited and `Some(0)`
/// disables caching. Expiration starts each time a connection is returned.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Options {
    /// Maximum total number of cached connections.
    pub capacity: Option<usize>,
    /// Maximum cached connections for one key.
    pub key_capacity: Option<usize>,
    /// Idle cache lifetime. `None` and zero disable expiration.
    pub expiration: Option<Duration>,
}

struct Entry<K> {
    key: K,
    client: Client,
    expires: Option<Instant>,
}

struct Inner<K> {
    options: Options,
    entries: Mutex<VecDeque<Entry<K>>>,
    changed: Arc<Notify>,
    timer: Mutex<Option<AbortHandle>>,
}

impl<K> Inner<K> {
    // A panicking `K::eq` or `K::drop` unwinds before or after a whole
    // VecDeque operation, never inside one, so a poisoned queue is still valid.
    fn entries(&self) -> MutexGuard<'_, VecDeque<Entry<K>>> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<K> Drop for Inner<K> {
    fn drop(&mut self) {
        let timer = self.timer.get_mut().unwrap_or_else(PoisonError::into_inner);
        if let Some(timer) = timer.take() {
            timer.abort();
        }
        let entries = self.entries.get_mut();
        for entry in entries.unwrap_or_else(PoisonError::into_inner).drain(..) {
            entry.client.abort();
        }
    }
}

/// Shared keyed connection cache, with FIFO eviction globally and per key.
///
/// A contiguous queue reuses storage across take/put cycles, with no allocation
/// per returned connection after reaching its high-water capacity. Lookup and
/// per-key eviction are linear in cached connections. Prefer bounded caches.
/// A key whose equality panics propagates the panic to the caller, but leaves
/// the cache usable.
pub struct Pool<K> {
    inner: Arc<Inner<K>>,
}

impl<K> Clone for Pool<K> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<K: Eq + Send + 'static> Pool<K> {
    /// Create a cache. Nonzero expiration requires a current Tokio runtime with
    /// time enabled. An expiration too large for the platform is rejected.
    /// Background expiration runs on that runtime and stops when it shuts
    /// down; `take` still discards expired entries for its key.
    ///
    /// # Panics
    /// Panics if expiration is enabled but the Tokio runtime has no time driver.
    pub fn new(mut options: Options) -> Result<Self, Error> {
        options.expiration = options.expiration.filter(|duration| !duration.is_zero());
        let runtime = if let Some(expiration) = options.expiration {
            Instant::now()
                .checked_add(expiration)
                .ok_or(Error::Configuration("pool expiration is too large"))?;
            Some(
                tokio::runtime::Handle::try_current()
                    .map_err(|_| Error::Configuration("pool expiration requires Tokio"))?,
            )
        } else {
            None
        };
        let inner = Arc::new(Inner {
            options,
            entries: Mutex::new(VecDeque::new()),
            changed: Arc::new(Notify::new()),
            timer: Mutex::new(None),
        });
        if let Some(runtime) = runtime {
            // Construct here so a missing time driver fails at construction,
            // rather than silently killing the background expiration task.
            let sleep = tokio::time::sleep(Duration::ZERO);
            let weak = Arc::downgrade(&inner);
            let changed = inner.changed.clone();
            let task = runtime.spawn(async move {
                tokio::pin!(sleep);
                loop {
                    let notified = changed.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    let next = {
                        let Some(inner) = weak.upgrade() else { return };
                        let mut entries = inner.entries();
                        let now = Instant::now();
                        while let Some(entry) =
                            entries.pop_front_if(|entry| entry.expires.is_some_and(|at| at <= now))
                        {
                            entry.client.abort();
                        }
                        entries.front().and_then(|entry| entry.expires)
                    };
                    match next {
                        Some(at) => {
                            sleep.as_mut().reset(at);
                            tokio::select! {
                                _ = &mut sleep => {},
                                _ = &mut notified => {},
                            }
                        }
                        None => notified.await,
                    }
                }
            });
            *inner.timer.lock().unwrap_or_else(PoisonError::into_inner) = Some(task.abort_handle());
        }
        Ok(Self { inner })
    }

    /// Remove the oldest reusable connection for a key. Connections still
    /// cleaning up a canceled call are skipped. This does not reserve against
    /// other `Client` clones; callers must not use clones after returning a client.
    #[must_use = "use or return the checked-out connection"]
    pub fn take(&self, key: &K) -> Option<Client> {
        let mut entries = self.inner.entries();
        let now = Instant::now();
        let mut index = 0;
        while index < entries.len() {
            let entry = &entries[index];
            if &entry.key != key {
                index += 1;
            } else if entry.expires.is_some_and(|at| at <= now) || entry.client.is_closed() {
                if let Some(entry) = entries.remove(index) {
                    entry.client.abort();
                }
            } else if entry.client.is_idle() {
                return entries.remove(index).map(|entry| entry.client);
            } else {
                index += 1;
            }
        }
        None
    }

    /// Return a connection, evicting the oldest same-key entries first and then
    /// the oldest global entries. Eviction aborts the connection, including any
    /// clones. Only return clients whose application calls have ended; pending
    /// cancellation cleanup is allowed and prevents reuse until idle.
    pub fn put(&self, key: K, client: Client) {
        let options = &self.inner.options;
        if options.capacity == Some(0) || options.key_capacity == Some(0) {
            client.abort();
            return;
        }
        if client.is_closed() {
            return;
        }
        let mut entries = self.inner.entries();
        if let Some(limit) = options.key_capacity {
            let mut count = entries.iter().filter(|entry| entry.key == key).count();
            while count >= limit {
                let Some(index) = entries.iter().position(|entry| entry.key == key) else {
                    break;
                };
                if let Some(entry) = entries.remove(index) {
                    entry.client.abort();
                }
                count -= 1;
            }
        }
        if let Some(limit) = options.capacity {
            while entries.len() >= limit {
                let Some(entry) = entries.pop_front() else {
                    break;
                };
                entry.client.abort();
            }
        }
        let expires = match options.expiration {
            Some(duration) => {
                let Some(at) = Instant::now().checked_add(duration) else {
                    client.abort();
                    return;
                };
                Some(at)
            }
            None => None,
        };
        // Expirations are pushed in order, so only an empty queue moves the
        // earliest one. Removals at most wake the timer early, which rechecks.
        let wake = entries.is_empty();
        entries.push_back(Entry {
            key,
            client,
            expires,
        });
        if wake {
            self.inner.changed.notify_one();
        }
    }

    /// Abort and remove every cached connection. Like Go's `Pool.Close`, this
    /// leaves the cache usable. Checked-out connections are unaffected.
    /// No transport shutdown errors are returned: eviction uses hard abort.
    pub fn close(&self) {
        for entry in self.inner.entries().drain(..) {
            entry.client.abort();
        }
        self.inner.changed.notify_one();
    }
}
