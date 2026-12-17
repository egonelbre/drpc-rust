//! Byte-oriented routing and deterministic connection ownership.
use crate::{
    Cancellation, ConnectionOptions, Error, RawStream, Status,
    connection::{Control, Owner},
    metadata::Metadata,
};
use bytes::Bytes;
use std::{collections::HashMap, future::Future, pin::Pin, sync::Arc};
use tokio::io::{AsyncRead, AsyncWrite};

type HandlerFuture = Pin<Box<dyn Future<Output = Result<(), Status>> + Send>>;
type Handler = dyn Fn(Ctx, RawStream) -> HandlerFuture + Send + Sync;
/// Per-call server context; no ambient or task-local state.
#[derive(Clone, Debug)]
pub struct Ctx {
    /// Metadata associated with this invocation, preserving byte strings.
    pub metadata: Metadata,
    /// Signals when the call is terminated or its connection is torn down.
    /// Peer cancellation can be delayed by unread request messages; see
    /// [`Mux::register`] for the handler's receive obligations.
    pub cancellation: Cancellation,
}
/// A byte-oriented RPC path router. Register before sharing it across connections.
#[derive(Default)]
pub struct Mux {
    handlers: HashMap<Bytes, Box<Handler>>,
}
impl Mux {
    /// Create an empty router.
    pub fn new() -> Self {
        Self::default()
    }
    /// Register a group of handlers together. The closure receives an empty
    /// router. If it returns an error or any path conflicts, this router stays
    /// unchanged.
    pub fn register_group(
        &mut self,
        register: impl FnOnce(&mut Self) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let mut group = Self::new();
        register(&mut group)?;
        if group
            .handlers
            .keys()
            .any(|path| self.handlers.contains_key(path))
        {
            return Err(Error::Configuration("duplicate RPC path"));
        }
        self.handlers.extend(group.handlers);
        Ok(())
    }

    /// Register one handler. Duplicate paths are rejected, never overwritten.
    /// Success automatically half-closes the server's sending side; errors emit
    /// a peer-visible status. A handler panic terminates the connection
    /// after at most [`ConnectionOptions::shutdown_grace`] for pending writes.
    /// A terminal stream signals cancellation but lets the handler finish,
    /// including async cleanup. When a newer RPC is waiting, cleanup
    /// gets at most [`ConnectionOptions::shutdown_grace`]. Expiry aborts
    /// the handler and fails the connection with [`Error::Deadline`].
    ///
    /// Unread request messages eventually backpressure the connection reader,
    /// including later Close and Cancel packets. A handler that stops receiving
    /// should return rather than wait only for [`Ctx::cancellation`], since the
    /// peer's cancellation may be behind those unread messages.
    pub fn register<F, Fut>(&mut self, path: impl Into<Bytes>, handler: F) -> Result<(), Error>
    where
        F: Fn(Ctx, RawStream) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), Status>> + Send + 'static,
    {
        match self.handlers.entry(path.into()) {
            std::collections::hash_map::Entry::Occupied(_) => {
                Err(Error::Configuration("duplicate RPC path"))
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(Box::new(move |ctx, stream| Box::pin(handler(ctx, stream))));
                Ok(())
            }
        }
    }
    #[cfg(feature = "stats")]
    pub(crate) fn contains(&self, path: &[u8]) -> bool {
        self.handlers.contains_key(path)
    }
    pub(crate) fn call(
        &self,
        path: &[u8],
        ctx: Ctx,
        stream: RawStream,
        status_limit: usize,
    ) -> HandlerFuture {
        match self.handlers.get(path) {
            Some(handler) => handler(ctx, stream),
            None => {
                let status = Status::unknown_rpc_bounded(path, status_limit);
                Box::pin(async { Err(status) })
            }
        }
    }
}
/// Server connection policy and an application-owned shutdown token.
#[derive(Clone, Default, Debug)]
#[non_exhaustive]
pub struct ServerOptions {
    /// Framing and lifecycle limits.
    pub connection: ConnectionOptions,
    /// Stop accepting at the application first, then cancel this shared token.
    pub shutdown: Cancellation,
}
struct AbortOnDrop(Arc<Control>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if !self.0.finished.is_cancelled() {
            self.0.abort(Error::Closed);
        }
    }
}
/// Serve sequential RPCs on one transport. Dropping this future aborts the
/// driver and its handler; shutdown drains within the configured grace.
/// The application owns listeners and the task set for all connections.
/// An invocation metadata packet may contain at most 4096 entries, including
/// duplicate keys. Exceeding that limit ends the connection with a protocol error.
///
/// # Panics
/// Enable Tokio time for graceful shutdown, pending transport closes,
/// interrupted or panicking handlers and configured timeouts. These
/// waits panic if the runtime has no time driver.
/// Propagates panics from the connection driver, including transport panics.
/// Handler panics instead fail the connection as described by [`Mux::register`].
pub async fn serve_connection<T>(io: T, mux: Arc<Mux>, options: ServerOptions) -> Result<(), Error>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let control = Control::new(options.shutdown.0);
    let _abort = AbortOnDrop(control.clone());
    let owner = Arc::new(Owner {
        control: control.clone(),
    });
    let driver = crate::driver::Driver::server(
        io,
        options.connection,
        control.clone(),
        Arc::downgrade(&owner),
        mux,
    )?;
    let task = tokio::spawn(driver.run());
    control.set_driver(task.abort_handle());
    let joined = task.await;
    // Drop records Closed even when the driver unwinds.
    if let Err(error) = joined {
        if error.is_panic() {
            std::panic::resume_unwind(error.into_panic());
        }
        return Err(Error::Closed);
    }
    match control.reason.get() {
        Some(Error::Closed | Error::Shutdown) => Ok(()),
        Some(e) => Err(e.clone()),
        None => Ok(()),
    }
}
