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
    handlers: HashMap<Bytes, Arc<Handler>>,
}
impl Mux {
    /// Create an empty router.
    pub fn new() -> Self {
        Self::default()
    }
    /// Register one handler. Duplicate paths are rejected, never overwritten.
    /// Success automatically half-closes the server's sending side; errors emit
    /// a peer-visible status. Handler panic terminates the connection.
    /// A terminal stream signals cancellation but lets the handler finish,
    /// including async cleanup. Connection teardown or shutdown grace expiry
    /// aborts a handler that is still running.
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
        let path = path.into();
        if self.handlers.contains_key(&path) {
            return Err(Error::Configuration("duplicate RPC path"));
        }
        self.handlers.insert(
            path,
            Arc::new(move |ctx, stream| Box::pin(handler(ctx, stream))),
        );
        Ok(())
    }
    #[cfg(feature = "stats")]
    pub(crate) fn contains(&self, path: &[u8]) -> bool {
        self.handlers.contains_key(path)
    }
    pub(crate) fn call(&self, path: &[u8], ctx: Ctx, stream: RawStream) -> HandlerFuture {
        match self.handlers.get(path) {
            Some(handler) => handler(ctx, stream),
            None => {
                let status = Status::unknown_rpc(path);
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
pub async fn serve_connection<T>(io: T, mux: Arc<Mux>, options: ServerOptions) -> Result<(), Error>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let control = Control::new();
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
    let _ = control.abort.set(task.abort_handle());
    tokio::select! {biased;_=options.shutdown.cancelled()=>{control.draining.cancel();control.finished.cancelled().await;},_=control.finished.cancelled()=>{}}
    // Await the driver task too; the drop signal alone is not a join guarantee.
    let _ = task.await;
    match control.reason.get() {
        Some(Error::Closed | Error::Shutdown) => Ok(()),
        Some(e) => Err(e.clone()),
        None => Ok(()),
    }
}
