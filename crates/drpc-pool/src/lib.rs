//! Cache DRPC connections by key. [`Pool::get`] returns a client immediately.
//! Each call reuses an idle connection or runs the dial function on a cache miss.
//! By default the cache has no size limit or expiration. Set [`Options`] to
//! bound idle storage. Your application limits concurrent calls and dials.
//!
//! Pass the pooled client to a generated client or call [`drpc::RpcConnection`]
//! methods directly. This example uses an in-memory echo server.
//!
//! ```
//! use drpc::{Client, RpcConnection};
//! use drpc_pool::{Options, Pool};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), drpc::Error> {
//! # async fn dial(_: &'static str) -> Result<Client, drpc::Error> {
//! #     let mut mux = drpc::Mux::new();
//! #     mux.register("/echo", |_, mut stream| async move {
//! #         while let Some(input) = stream.recv().await.unwrap() {
//! #             stream.send(input).await.unwrap();
//! #         }
//! #         Ok(())
//! #     })?;
//! #     let (io, peer) = tokio::io::duplex(128);
//! #     tokio::spawn(drpc::serve_connection(peer, std::sync::Arc::new(mux), Default::default()));
//! #     Client::attach(io, Default::default())
//! # }
//! let mut options = Options::default();
//! options.capacity = Some(8);
//! options.key_capacity = Some(2);
//! let pool = Pool::new(options)?;
//! let client = pool.get("backend", dial);
//! for message in ["one", "two"] {
//!     let reply = client.unary("/echo".into(), Default::default(), message.into()).await?;
//!     assert_eq!(reply, message);
//! }
//! # pool.close();
//! # Ok(())
//! # }
//! ```
//!
//! For streaming calls, [`finish`](drpc::RpcRecv::finish) waits for the connection
//! to return to the cache. Use [`Pool::acquire`] to hold one connection across
//! several calls, or [`Pool::take`] and [`Pool::put`] to manage checkout yourself.
#![forbid(unsafe_code)]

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
    stale: bool,
}

struct Inner<K> {
    options: Options,
    entries: Mutex<VecDeque<Entry<K>>>,
    changed: Arc<Notify>,
    timer: Mutex<Option<AbortHandle>>,
    clock: Option<tokio::runtime::Handle>,
}

// Tokio rounds deadlines up to a millisecond before converting to ticks.
fn timer_fits(at: Instant) -> bool {
    at.checked_add(Duration::from_nanos(999_999)).is_some()
}

impl<K> Inner<K> {
    fn now(&self) -> Instant {
        // A lease can return on a thread with a different (or no) clock.
        let _entered = self.clock.as_ref().map(tokio::runtime::Handle::enter);
        Instant::now()
    }

    // Equality runs between queue mutations, so a panic leaves the queue valid.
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
/// the cache usable. Equality runs under the cache lock and must not call
/// back into this pool. Removed keys are dropped after unlocking.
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
                .filter(|at| timer_fits(*at))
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
            clock: runtime.clone(),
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
                            drop(entries);
                            entry.client.abort();
                            drop(entry);
                            entries = inner.entries();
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
    ///
    /// ```
    /// use drpc::{Client, ConnectionOptions};
    /// use drpc_pool::{Options, Pool};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), drpc::Error> {
    /// let mut options = Options::default();
    /// options.capacity = Some(8);
    /// options.key_capacity = Some(2);
    /// let pool = Pool::new(options)?;
    /// let (io, _peer) = tokio::io::duplex(64);
    /// let connection = Client::attach(io, ConnectionOptions::default())?;
    /// // Return only idle connections, with no other clone being used by a caller.
    /// pool.put("backend", connection);
    /// let connection = pool.take(&"backend").expect("cached connection");
    /// assert!(pool.take(&"backend").is_none());
    /// connection.shutdown().await?;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use = "use or return the checked-out connection"]
    pub fn take(&self, key: &K) -> Option<Client> {
        let mut entries = self.inner.entries();
        let now = self.inner.now();
        let mut has_stale = false;
        // Decide what to remove before changing the queue. Equality can panic.
        let index = entries.iter_mut().position(|entry| {
            if &entry.key != key {
                return false;
            }
            if entry.expires.is_some_and(|at| at <= now) || entry.client.is_closed() {
                entry.stale = true;
                has_stale = true;
                return false;
            }
            entry.client.is_idle()
        });
        let taken = index.and_then(|index| entries.remove(index));
        // Compact once even for many stale matches. Keep the common case of
        // a single discarded connection allocation-free.
        let mut first = None;
        let mut rest = Vec::new();
        if has_stale {
            for _ in 0..entries.len() {
                let Some(entry) = entries.pop_front() else {
                    break;
                };
                if !entry.stale {
                    entries.push_back(entry);
                } else if first.is_none() {
                    first = Some(entry);
                } else {
                    rest.push(entry);
                }
            }
        }
        drop(entries);
        for entry in first.into_iter().chain(rest) {
            entry.client.abort();
        }
        taken.map(|entry| entry.client)
    }

    /// Return a connection, evicting the oldest same-key entries first and then
    /// the oldest global entries. Eviction aborts the connection, including any
    /// clones. Only return clients whose application calls have ended; pending
    /// cancellation cleanup is allowed and prevents reuse until idle.
    pub fn put(&self, key: K, client: Client) {
        // A draining connection may still have an active call within grace.
        if client.is_closed() {
            return;
        }
        let options = &self.inner.options;
        if options.capacity == Some(0) || options.key_capacity == Some(0) {
            client.abort();
            return;
        }
        let mut entries = self.inner.entries();
        let expires = match options.expiration {
            Some(duration) => {
                let Some(at) = self
                    .inner
                    .now()
                    .checked_add(duration)
                    .filter(|at| timer_fits(*at))
                else {
                    drop(entries);
                    client.abort();
                    return;
                };
                Some(at)
            }
            None => None,
        };
        // One insertion can exceed either limit by at most one. Evicting a
        // same-key entry also frees a global slot.
        let same_key = options.key_capacity.and_then(|limit| {
            let mut matching = entries
                .iter()
                .enumerate()
                .filter(|(_, entry)| entry.key == key);
            let (first, _) = matching.next()?;
            (1 + matching.count() >= limit).then_some(first)
        });
        let evicted = if let Some(index) = same_key {
            entries.remove(index)
        } else if options.capacity.is_some_and(|limit| entries.len() >= limit) {
            entries.pop_front()
        } else {
            None
        };
        // Expirations are pushed in order, so only an empty queue moves the
        // earliest one. Removals at most wake the timer early, which rechecks.
        let wake = entries.is_empty();
        entries.push_back(Entry {
            key,
            client,
            expires,
            stale: false,
        });
        drop(entries);
        if wake {
            self.inner.changed.notify_one();
        }
        if let Some(entry) = evicted {
            entry.client.abort();
        }
    }

    /// Abort and remove every cached connection. Like Go's `Pool.Close`, this
    /// leaves the cache usable. Checked-out connections are unaffected.
    /// No transport shutdown errors are returned: eviction uses hard abort.
    pub fn close(&self) {
        let mut removed = std::mem::take(&mut *self.inner.entries());
        for entry in removed.drain(..) {
            entry.client.abort();
        }
        // A destructor or concurrent put may have populated the cache again.
        let mut entries = self.inner.entries();
        if entries.is_empty() && entries.capacity() < removed.capacity() {
            std::mem::swap(&mut *entries, &mut removed);
        }
        drop(entries);
        self.inner.changed.notify_one();
    }
}
