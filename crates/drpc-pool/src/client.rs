use crate::{Lease, Pool, PooledStream};
use bytes::Bytes;
use drpc::{CallOptions, Client, Error};
use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

struct Inner<K, F> {
    pool: Pool<K>,
    key: K,
    dial: F,
    closed: AtomicBool,
}

/// A logical client that checks out a connection for each RPC.
///
/// Clones share the logical close state. Closing this handle rejects subsequent
/// calls but does not close the shared pool or interrupt calls already started.
/// Connections are dialed lazily and shared with other handles using the same
/// pool key. Cache limits do not bound concurrent calls or dials.
pub struct PooledClient<K, F> {
    inner: Arc<Inner<K, F>>,
}

impl<K, F> Clone for PooledClient<K, F> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<K: Eq + Clone + Send + 'static> Pool<K> {
    /// Create a logical client without dialing. The dial function receives an
    /// owned key on each cache miss and may be called concurrently.
    pub fn get<F, Fut>(&self, key: K, dial: F) -> PooledClient<K, F>
    where
        F: Fn(K) -> Fut,
        Fut: Future<Output = Result<Client, Error>>,
    {
        PooledClient {
            inner: Arc::new(Inner {
                pool: self.clone(),
                key,
                dial,
                closed: AtomicBool::new(false),
            }),
        }
    }
}

impl<K, F> PooledClient<K, F> {
    /// Reject subsequent calls through this handle and its clones. Does not
    /// cancel in-flight calls, evict connections, or close other pool handles.
    pub fn close(&self) {
        self.inner.closed.store(true, Ordering::Release);
    }

    /// Whether this logical handle has been closed.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }
}

impl<K: Eq + Clone + Send + 'static, F, Fut> PooledClient<K, F>
where
    F: Fn(K) -> Fut,
    Fut: Future<Output = Result<Client, Error>>,
{
    async fn acquire(&self, options: &CallOptions) -> Result<Lease<K>, Error> {
        if self.is_closed() {
            return Err(Error::Closed);
        }
        if options.deadline.is_some_and(|at| !crate::timer_fits(at)) {
            return Err(Error::Configuration("deadline exceeds clock range"));
        }
        let check_call = || {
            if options.cancellation.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if options
                .deadline
                .is_some_and(|at| at <= tokio::time::Instant::now())
            {
                return Err(Error::Deadline);
            }
            Ok(())
        };
        // Key comparison and cloning can run application code on a miss.
        let dial = |key| async move {
            check_call()?;
            (self.inner.dial)(key).await
        };
        let deadline = async {
            if let Some(at) = options.deadline {
                // A timer can round up to the next tick. An already expired
                // deadline must win before the first poll of the dial.
                if at > tokio::time::Instant::now() {
                    tokio::time::sleep_until(at).await;
                }
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            biased;
            _ = options.cancellation.cancelled() => Err(Error::Cancelled),
            _ = deadline => Err(Error::Deadline),
            lease = self.inner.pool.acquire(self.inner.key.clone(), dial) => {
                // A cancellation or deadline can arrive during the final poll.
                check_call()?;
                lease
            }
        }
    }
}

impl<K, F, Fut> drpc::RpcConnection for PooledClient<K, F>
where
    K: Eq + Clone + Send + Sync + 'static,
    F: Fn(K) -> Fut + Send + Sync,
    Fut: Future<Output = Result<Client, Error>> + Send,
{
    type Stream = PooledStream;
    /// Perform a unary RPC using a temporarily checked-out connection.
    /// Cancellation and deadlines cover dialing as well as the call. Dropping
    /// the future drops an in-progress dial or cancels an activated RPC through
    /// the underlying client; its connection returns after cleanup. A successful
    /// call returns its idle connection before this method completes.
    async fn unary(
        &self,
        path: Bytes,
        options: CallOptions,
        message: Bytes,
    ) -> Result<Bytes, Error> {
        let lease = self.acquire(&options).await?;
        let result = lease.client().unary(path, options, message).await;
        drop(lease);
        result
    }

    /// Open a stream on a checked-out connection. Cancellation and deadlines
    /// include dialing. Dropping this future drops a pending dial or cancels an
    /// activated open; the connection returns after cleanup.
    ///
    /// The returned stream owns call lifetime independently of this logical
    /// handle. Its `finish()` waits until the connection has been returned to the
    /// cache. Dropping its last half cancels the call and still returns the
    /// connection after cleanup. A monitor task on the current runtime performs
    /// that automatic return; if the runtime shuts down first, the connection is
    /// dropped instead.
    async fn open(&self, path: Bytes, options: CallOptions) -> Result<PooledStream, Error> {
        let lease = self.acquire(&options).await?;
        let stream = lease.client().open(path, options).await?;
        let (returned, receiver) = tokio::sync::watch::channel(false);
        let release = lease.into_return();
        tokio::spawn(async move {
            release.await;
            let _ = returned.send(true);
        });
        Ok(PooledStream::new(stream, receiver))
    }
}
