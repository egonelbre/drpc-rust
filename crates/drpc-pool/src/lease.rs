use crate::Pool;
use drpc::{Client, Error};
use std::future::Future;
use tokio::runtime::Handle;

/// An exclusively checked-out connection, returned automatically on drop.
/// During panic unwinding the connection is discarded to avoid invoking
/// potentially panicking key comparisons again.
///
/// Pass [`Self::client`] directly to a generated client's constructor.
/// Active calls keep the connection out of the cache until they finish,
/// including cancellation cleanup. Drop does not
/// cancel those calls. Use [`Self::release`] to wait for deterministic reuse.
pub struct Lease<K: Eq + Send + 'static> {
    pool: Pool<K>,
    value: Option<(K, Client)>,
    runtime: Handle,
}

impl<K: Eq + Clone + Send + 'static> Pool<K> {
    /// Take a cached connection or lazily dial one for `key`.
    ///
    /// The cache limits do not limit concurrent dials. The dial future is owned
    /// by this operation: dropping it drops the dial future. If it has returned
    /// a client, that client is immediately wrapped in a lease. Dial failures do
    /// not enter the cache. Requires a current Tokio runtime for deferred return.
    /// If that runtime has shut down when a busy lease drops, the connection is
    /// dropped instead of returned.
    pub async fn acquire<F, Fut>(&self, key: K, dial: F) -> Result<Lease<K>, Error>
    where
        F: FnOnce(K) -> Fut,
        Fut: Future<Output = Result<Client, Error>>,
    {
        let runtime = Handle::try_current()
            .map_err(|_| Error::Configuration("pool acquisition requires Tokio"))?;
        let client = match self.take(&key) {
            Some(client) => client,
            None => dial(key.clone()).await?,
        };
        Ok(Lease {
            pool: self.clone(),
            value: Some((key, client)),
            runtime,
        })
    }
}

impl<K: Eq + Send + 'static> Lease<K> {
    // Move the client out before spawning the monitor. Runtime shutdown
    // drops the monitor even if it has never run, bypassing Lease::drop.
    pub(crate) fn into_return(mut self) -> impl Future<Output = ()> {
        let (key, client) = self.value.take().expect("monitor takes a live lease");
        let pool = self.pool.clone();
        async move {
            if client.wait_idle().await.is_ok() {
                pool.put(key, client);
            }
        }
    }

    /// Borrow the checked-out client. A generated client constructed with
    /// `EchoClient::new(lease.client())` and its clones borrow the lease.
    /// Cloning the raw [`Client`] bypasses that check. Stop using any raw
    /// clones before releasing the lease.
    ///
    /// ```compile_fail,E0505
    /// use drpc::RpcConnection;
    /// # async fn example(lease: drpc_pool::Lease<u8>) {
    /// fn wrap<C: RpcConnection>(connection: C) -> C { connection }
    /// let connection = wrap(lease.client());
    /// lease.release().await.unwrap();
    /// RpcConnection::open(&connection, "/echo".into(), Default::default()).await.unwrap();
    /// # }
    /// ```
    pub fn client(&self) -> &Client {
        &self
            .value
            .as_ref()
            .expect("lease retains its client until release or drop")
            .1
    }

    /// Wait for all queued and active calls to finish, then return the connection
    /// before completing. Returns a connection error if it closes while waiting.
    /// Dropping this future defers return just like dropping the lease; it does
    /// not cancel the RPC. A never-finished call can keep this wait pending.
    pub async fn release(mut self) -> Result<(), Error> {
        let result = self.client().wait_idle().await;
        let (key, client) = self.value.take().expect("release consumes a live lease");
        self.pool.put(key, client);
        result
    }
}

impl<K: Eq + Send + 'static> Drop for Lease<K> {
    fn drop(&mut self) {
        let Some((key, client)) = self.value.take() else {
            return;
        };
        if std::thread::panicking() {
            return;
        }
        if client.is_idle() || client.is_closed() {
            self.pool.put(key, client);
        } else {
            let pool = self.pool.clone();
            self.runtime.spawn(async move {
                let _ = client.wait_idle().await;
                pool.put(key, client);
            });
        }
    }
}
