use crate::{PrefixReader, Probe};
use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex, OnceLock, PoisonError, Weak},
    time::Duration,
};
use tokio::{
    io::AsyncRead,
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc},
    task::JoinSet,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

/// Bounds for prefix inspection and routed connection delivery.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Options {
    /// Maximum queued connections per route, including the default route.
    pub queue_capacity: usize,
    /// Maximum connections `run` holds while reading their prefix, and,
    /// separately, maximum inspected connections waiting for space in each
    /// route queue. A stalled prefix reader or a full route therefore cannot
    /// block delivery to other routes; a route over its waiting bound drops the
    /// new connection.
    pub max_pending: usize,
    /// Whole inspection-and-delivery timeout for each connection.
    pub timeout: Duration,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            queue_capacity: 16,
            max_pending: 64,
            timeout: Duration::from_secs(10),
        }
    }
}

struct State<T, const N: usize> {
    sender: mpsc::Sender<PrefixReader<T, N>>,
    closed: CancellationToken,
    arrived: Notify,
    delivery: Mutex<()>,
    waiting: Semaphore,
}
impl<T, const N: usize> State<T, N> {
    fn deliver(
        &self,
        permit: mpsc::Permit<'_, PrefixReader<T, N>>,
        io: PrefixReader<T, N>,
        deadline: Instant,
    ) -> io::Result<()> {
        let _delivery = self.delivery.lock().unwrap_or_else(PoisonError::into_inner);
        if self.closed.is_cancelled() {
            return Err(closed());
        }
        // A ready prefix or queue permit can win the same poll as the timer.
        if Instant::now() >= deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        permit.send(io);
        self.arrived.notify_waiters();
        Ok(())
    }
}
struct Owner<T, const N: usize> {
    receiver: Mutex<Option<mpsc::Receiver<PrefixReader<T, N>>>>,
    state: Arc<State<T, N>>,
    router: Weak<Inner<T, N>>,
    key: Option<[u8; N]>,
}
impl<T, const N: usize> Owner<T, N> {
    fn close(&self) {
        self.state.closed.cancel();
        let delivery = self
            .state
            .delivery
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let queue = self
            .receiver
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(delivery);
        if let Some(router) = self.router.upgrade() {
            let mut routes = router.routes.lock().unwrap_or_else(PoisonError::into_inner);
            if routes
                .get(&self.key)
                .is_some_and(|entry| Arc::ptr_eq(&entry.state, &self.state))
            {
                routes.remove(&self.key);
            }
        }
        // A queued transport's destructor can call close on this route.
        drop(queue);
    }
}
impl<T, const N: usize> Drop for Owner<T, N> {
    fn drop(&mut self) {
        self.close();
    }
}
struct Entry<T, const N: usize> {
    state: Arc<State<T, N>>,
    owner: Weak<Owner<T, N>>,
}
struct Inner<T, const N: usize> {
    options: Options,
    routes: Mutex<HashMap<Option<[u8; N]>, Entry<T, N>>>,
    closed: CancellationToken,
    error: Arc<OnceLock<(io::ErrorKind, String)>>,
}
impl<T, const N: usize> Drop for Inner<T, N> {
    fn drop(&mut self) {
        self.closed.cancel();
        for entry in self
            .routes
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
        {
            if let Some(owner) = entry.owner.upgrade() {
                owner.close();
            }
        }
    }
}

/// Shared listener-like route. Clones share the receive queue. Closing any clone
/// closes the route; dropping the final clone closes it too. Accepted connections
/// are owned by their caller and are unaffected by later route closure.
pub struct Route<T, const N: usize> {
    owner: Arc<Owner<T, N>>,
    closed: CancellationToken,
    error: Arc<OnceLock<(io::ErrorKind, String)>>,
}
impl<T, const N: usize> Clone for Route<T, N> {
    fn clone(&self) -> Self {
        Self {
            owner: self.owner.clone(),
            closed: self.closed.clone(),
            error: self.error.clone(),
        }
    }
}
impl<T, const N: usize> Route<T, N> {
    /// Receive a routed transport. Dropping this future consumes no connection.
    /// Concurrent acceptors can share clones; each connection is delivered once.
    /// After `run` stops on a listener accept error, this returns that error's
    /// kind and message; other closures return BrokenPipe.
    pub async fn accept(&self) -> io::Result<PrefixReader<T, N>> {
        let stopped = || match self.error.get() {
            Some((kind, message)) => io::Error::new(*kind, message.clone()),
            None => closed(),
        };
        loop {
            let notified = self.owner.state.arrived.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut receiver = self
                    .owner
                    .receiver
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if self.closed.is_cancelled() || self.owner.state.closed.is_cancelled() {
                    return Err(stopped());
                }
                match receiver.as_mut().ok_or_else(stopped)?.try_recv() {
                    Ok(io) => return Ok(io),
                    Err(mpsc::error::TryRecvError::Disconnected) => return Err(stopped()),
                    Err(mpsc::error::TryRecvError::Empty) => {}
                }
            }
            tokio::select! {
                _=&mut notified=>{},
                _=self.closed.cancelled()=>return Err(stopped()),
                _=self.owner.state.closed.cancelled()=>return Err(stopped()),
            }
        }
    }
    /// Close this route, discard its queue and wake blocked acceptors. A closed
    /// named route is removed, allowing future connections to use the default.
    /// Closing the default route is permanent; unmatched connections are then
    /// dropped. Named routes can still accept connections.
    pub fn close(&self) {
        self.owner.close();
    }
}

/// Prefix router for caller-owned transports. Prefix width is fixed inline.
/// Named routes strip their prefix; the default route replays inspected bytes.
pub struct Router<T, const N: usize> {
    inner: Arc<Inner<T, N>>,
}
impl<T, const N: usize> Clone for Router<T, N> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}
impl<T, const N: usize> Router<T, N> {
    /// Construct the router and its default route. Zero bounds/timeouts and
    /// unrepresentable deadlines are rejected before queues or tasks are created.
    /// Keep the default route alive to accept unmatched connections. Closing or
    /// dropping its last clone permanently disables that route.
    pub fn new(options: Options) -> io::Result<(Self, Route<T, N>)> {
        if options.queue_capacity == 0
            || options.queue_capacity > tokio::sync::Semaphore::MAX_PERMITS
            || options.max_pending == 0
            || options.max_pending > Semaphore::MAX_PERMITS
            || options.timeout.is_zero()
            || Instant::now().checked_add(options.timeout).is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid migration router bounds",
            ));
        }
        let router = Self {
            inner: Arc::new(Inner {
                options,
                routes: Mutex::new(HashMap::new()),
                closed: CancellationToken::new(),
                error: Arc::default(),
            }),
        };
        let default = router.register_key(None)?;
        Ok((router, default))
    }
    fn register_key(&self, key: Option<[u8; N]>) -> io::Result<Route<T, N>> {
        let mut routes = self
            .inner
            .routes
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.inner.closed.is_cancelled() {
            return Err(closed());
        }
        if let Some(owner) = routes.get(&key).and_then(|entry| entry.owner.upgrade()) {
            return Ok(Route {
                owner,
                closed: self.inner.closed.clone(),
                error: self.inner.error.clone(),
            });
        }
        let (sender, receiver) = mpsc::channel(self.inner.options.queue_capacity);
        let state = Arc::new(State {
            sender,
            closed: CancellationToken::new(),
            arrived: Notify::new(),
            delivery: Mutex::new(()),
            waiting: Semaphore::new(self.inner.options.max_pending),
        });
        let owner = Arc::new(Owner {
            receiver: Mutex::new(Some(receiver)),
            state: state.clone(),
            router: Arc::downgrade(&self.inner),
            key,
        });
        routes.insert(
            key,
            Entry {
                state,
                owner: Arc::downgrade(&owner),
            },
        );
        Ok(Route {
            owner,
            closed: self.inner.closed.clone(),
            error: self.inner.error.clone(),
        })
    }
    /// Register an exact prefix, or return another handle to its existing route.
    /// Registering again after closing that route creates a fresh queue.
    pub fn register(&self, prefix: [u8; N]) -> io::Result<Route<T, N>> {
        self.register_key(Some(prefix))
    }
    /// Stop routing, discard queued transports and wake blocked acceptors.
    /// Already accepted transports are unaffected. This operation is idempotent.
    pub fn close(&self) {
        self.inner.closed.cancel();
        let owners: Vec<_> = self
            .inner
            .routes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter_map(|entry| entry.owner.upgrade())
            .collect();
        for owner in owners {
            owner.close();
        }
    }
}
impl<T: AsyncRead + Unpin, const N: usize> Router<T, N> {
    /// Inspect and deliver one owned transport, bounded by the configured timeout.
    /// Dropping the future drops that transport unless it was already enqueued.
    /// Direct callers control prefix-read concurrency; `run` bounds it for TCP.
    /// At most max_pending dispatches wait on each full route; further ones
    /// fail with QuotaExceeded. Requires a Tokio runtime with time enabled.
    pub async fn dispatch(&self, io: T) -> io::Result<()> {
        self.dispatch_with(io, None).await
    }
    async fn dispatch_with(&self, io: T, reading: Option<OwnedSemaphorePermit>) -> io::Result<()> {
        let deadline = Instant::now()
            .checked_add(self.inner.options.timeout)
            .ok_or(io::ErrorKind::InvalidInput)?;
        let route = async {
            let mut probe = Probe::<_, N>::new(io);
            let prefix = *probe.read_prefix().await?;
            drop(reading);
            let (state, matched) = {
                let routes = self
                    .inner
                    .routes
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(entry) = routes.get(&Some(prefix)) {
                    (entry.state.clone(), true)
                } else {
                    (routes.get(&None).ok_or_else(closed)?.state.clone(), false)
                }
            };
            let io = if matched {
                PrefixReader::without_prefix(probe.into_inner())
            } else {
                probe.into_replay()
            };
            // A woken waiter can still hold its quota after an acceptor
            // frees another slot. Only charge dispatches that need to wait.
            match state.sender.try_reserve() {
                Ok(permit) => return state.deliver(permit, io, deadline),
                Err(mpsc::error::TrySendError::Closed(_)) => return Err(closed()),
                Err(mpsc::error::TrySendError::Full(_)) => {}
            }
            let _waiting = state
                .waiting
                .try_acquire()
                .map_err(|_| io::Error::from(io::ErrorKind::QuotaExceeded))?;
            tokio::select! {
                biased;
                _=state.closed.cancelled()=>Err(closed()),
                permit=state.sender.reserve()=>{
                    state.deliver(permit.map_err(|_|closed())?, io, deadline)
                }
            }
        };
        tokio::select! {
            biased;
            _ = self.inner.closed.cancelled() => Err(closed()),
            _ = tokio::time::sleep_until(deadline) => Err(io::ErrorKind::TimedOut.into()),
            result = route => result,
        }
    }
}

struct CloseOnDrop<T, const N: usize>(Router<T, N>);
impl<T, const N: usize> Drop for CloseOnDrop<T, N> {
    fn drop(&mut self) {
        self.0.close();
    }
}
impl<const N: usize> Router<tokio::net::TcpStream, N> {
    /// Own a TCP listener until closed or an unrecoverable accept error occurs.
    /// Aborted and reset connections are retried; descriptor exhaustion backs
    /// off from 10 ms to 1 s. Other errors are returned here and from every
    /// blocked or later `Route::accept`. At most max_pending connections read
    /// their prefix at once; each route then has its own
    /// max_pending waiting bound plus its bounded queue.
    /// Bad/slow prefixes and full-queue timeouts close only their connection.
    /// Dropping this future closes the router and listener and aborts routing tasks.
    /// Normal completion also joins those tasks before returning.
    pub fn run(
        &self,
        listener: tokio::net::TcpListener,
    ) -> impl Future<Output = io::Result<()>> + Send + 'static {
        // The returned future owns the guard even before its first poll.
        let guard = CloseOnDrop(self.clone());
        async move { guard.0.run_listener(listener).await }
    }

    async fn run_listener(&self, listener: tokio::net::TcpListener) -> io::Result<()> {
        let mut tasks = JoinSet::new();
        let reading = Arc::new(Semaphore::new(self.inner.options.max_pending));
        let result = loop {
            tokio::select! {
                biased;
                _ = self.inner.closed.cancelled() => break Ok(()),
                result = tasks.join_next(), if !tasks.is_empty() => {
                    if let Some(Err(error)) = result {
                        break Err(io::Error::other(error));
                    }
                }
                (permit, accepted) = async {
                    let permit = reading.clone().acquire_owned().await;
                    (permit, accept_retry(|| listener.accept()).await)
                } => {
                    let (io, _) = match accepted {
                        Ok(value) => value,
                        Err(error) => {
                            let _ = self.inner.error.set((error.kind(), error.to_string()));
                            break Err(error);
                        }
                    };
                    let router = self.clone();
                    let permit = permit.ok();
                    tasks.spawn(async move {
                        // A bad prefix, timeout or closed route drops this
                        // connection; it must not stop unrelated routes.
                        let _ = router.dispatch_with(io, permit).await;
                    });
                }
            }
        };
        self.close();
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
        result
    }
}

async fn accept_retry<T, F: Future<Output = io::Result<T>>>(
    mut accept: impl FnMut() -> F,
) -> io::Result<T> {
    let mut delay = Duration::from_millis(10);
    loop {
        match accept().await {
            Err(error) => match error.kind() {
                io::ErrorKind::ConnectionAborted
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::Interrupted => tokio::task::yield_now().await,
                _ if descriptor_exhausted(&error) => {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(1));
                }
                _ => return Err(error),
            },
            result => return result,
        }
    }
}

fn descriptor_exhausted(error: &io::Error) -> bool {
    #[cfg(unix)]
    let codes = [24, 23].as_slice(); // EMFILE, ENFILE on Linux, macOS and BSD.
    #[cfg(windows)]
    let codes = [10024].as_slice(); // WSAEMFILE.
    #[cfg(not(any(unix, windows)))]
    let codes: &[i32] = &[];
    error
        .raw_os_error()
        .is_some_and(|code| codes.contains(&code))
}

fn closed() -> io::Error {
    io::ErrorKind::BrokenPipe.into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test(start_paused = true)]
    #[cfg(any(unix, windows))]
    async fn accept_retries_resets_and_backs_off_exhaustion() {
        use io::ErrorKind::{ConnectionAborted, ConnectionReset, Interrupted, PermissionDenied};
        #[cfg(unix)]
        let codes = [24, 23];
        #[cfg(windows)]
        let codes = [10024; 2];
        let mut results = [
            Err(ConnectionAborted.into()),
            Err(ConnectionReset.into()),
            Err(Interrupted.into()),
            Err(io::Error::from_raw_os_error(codes[0])),
            Err(io::Error::from_raw_os_error(codes[1])),
            Ok(42),
        ]
        .into_iter();
        let start = tokio::time::Instant::now();
        assert_eq!(
            accept_retry(|| std::future::ready(results.next().unwrap()))
                .await
                .unwrap(),
            42
        );
        assert_eq!(start.elapsed(), Duration::from_millis(30));
        assert_eq!(
            accept_retry(|| std::future::ready(Err::<(), _>(PermissionDenied.into())))
                .await
                .unwrap_err()
                .kind(),
            PermissionDenied
        );
    }

    #[tokio::test]
    async fn queued_transport_can_close_its_route_on_drop() {
        struct Transport(Route<Self, 1>);
        impl Drop for Transport {
            fn drop(&mut self) {
                // Fail immediately instead of blocking on a recursive lock.
                assert!(self.0.owner.state.delivery.try_lock().is_ok());
                assert!(self.0.owner.receiver.try_lock().is_ok());
                self.0.close();
            }
        }

        let (_router, route) = Router::<Transport, 1>::new(Options::default()).unwrap();
        let state = &route.owner.state;
        state
            .sender
            .reserve()
            .await
            .unwrap()
            .send(PrefixReader::without_prefix(Transport(route.clone())));
        route.close();
        assert!(route.accept().await.is_err());
    }

    #[tokio::test]
    async fn poisoned_route_locks_do_not_stop_delivery_or_close() {
        use tokio::io::AsyncWriteExt;
        let (router, route) =
            Router::<tokio::io::DuplexStream, 1>::new(Options::default()).unwrap();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _routes = router.inner.routes.lock().unwrap();
            let _delivery = route.owner.state.delivery.lock().unwrap();
            let _receiver = route.owner.receiver.lock().unwrap();
            panic!("poison route locks");
        }));
        let (io, mut peer) = tokio::io::duplex(8);
        peer.write_all(b"x").await.unwrap();
        router.dispatch(io).await.unwrap();
        let mut accepted = route.accept().await.unwrap();
        let mut byte = [0];
        accepted.read_exact(&mut byte).await.unwrap();
        assert_eq!(&byte, b"x");
        router.register(*b"d").unwrap();
        router.close();
        assert!(route.accept().await.is_err());
    }

    #[tokio::test]
    async fn reserved_capacity_cannot_deliver_after_close_drains_queue() {
        let (_router, route) =
            Router::<tokio::io::DuplexStream, 8>::new(Options::default()).unwrap();
        let state = route.owner.state.clone();
        let permit = state.sender.reserve().await.unwrap();
        let (io, mut peer) = tokio::io::duplex(16);
        route.close();
        assert!(
            state
                .deliver(
                    permit,
                    PrefixReader::without_prefix(io),
                    tokio::time::Instant::now() + Duration::from_secs(1)
                )
                .is_err()
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), peer.read(&mut [0]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        // Retaining the closed route must not retain a late transport.
        assert!(route.accept().await.is_err());
    }
}
