use crate::{
    Error, Status,
    metadata::Metadata,
    wire::{Kind, Limits},
};
use bytes::Bytes;
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{mpsc, oneshot},
    task::AbortHandle,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

/// An explicit cancellation or shutdown request, independent of command capacity.
#[derive(Clone, Default, Debug)]
pub struct Cancellation(pub(crate) CancellationToken);
impl Cancellation {
    /// Create an uncancelled token.
    pub fn new() -> Self {
        Self::default()
    }
    /// Request cancellation. Repeated requests are harmless.
    pub fn cancel(&self) {
        self.0.cancel();
    }
    /// Whether cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }
    /// Wait without consuming the cancellation signal.
    pub async fn cancelled(&self) {
        self.0.cancelled().await;
    }
}

/// Bounds and lifecycle policies for a single transport.
#[derive(Clone, Debug)]
pub struct ConnectionOptions {
    /// Maximum payload of one frame; checked before allocating its body.
    pub max_frame_size: usize,
    /// Maximum reassembled message, metadata, or RPC path.
    pub max_message_size: usize,
    /// Maximum retained unread wire bytes.
    pub max_buffered_bytes: usize,
    /// Outgoing frame payload size; zero uses 64 KiB, clamped to the frame cap.
    pub split_size: usize,
    /// Number of queued opens; active stream commands have capacity one.
    pub open_capacity: usize,
    /// Send Cancel instead of closing an idle transport on call cancellation.
    pub soft_cancel: bool,
    /// Time allowed for a busy frame and the following Cancel to finish.
    pub soft_cancel_grace: Duration,
    /// Bound an idle Cancel write when soft-cancel grace is zero.
    pub cancel_write_timeout: Duration,
    /// Allow the active RPC to finish during graceful shutdown.
    pub shutdown_grace: Duration,
    /// Server wait for the next invoke, excluding time inside an active RPC.
    pub inactivity_timeout: Option<Duration>,
    /// Optional borrowed-event sink; disabled by default with no event allocation.
    pub observer: Option<Arc<dyn crate::observe::Observer>>,
}
impl Default for ConnectionOptions {
    fn default() -> Self {
        Self {
            max_frame_size: 4 << 20,
            max_message_size: 4 << 20,
            max_buffered_bytes: (4 << 20) + 31,
            split_size: 0,
            open_capacity: 16,
            soft_cancel: false,
            soft_cancel_grace: Duration::ZERO,
            cancel_write_timeout: Duration::from_secs(1),
            shutdown_grace: Duration::from_secs(1),
            inactivity_timeout: None,
            observer: None,
        }
    }
}
impl ConnectionOptions {
    pub(crate) fn limits(&self) -> Result<Limits, Error> {
        if self.open_capacity == 0
            || self.open_capacity > tokio::sync::Semaphore::MAX_PERMITS
            || self.cancel_write_timeout.is_zero()
        {
            return Err(Error::Configuration(
                "queue capacity and cancel write timeout must be positive",
            ));
        }
        let now = Instant::now();
        for duration in [
            Some(self.soft_cancel_grace),
            Some(self.cancel_write_timeout),
            Some(self.shutdown_grace),
            self.inactivity_timeout,
        ]
        .into_iter()
        .flatten()
        {
            if now.checked_add(duration).is_none() {
                return Err(Error::Configuration("duration exceeds clock range"));
            }
        }
        Limits {
            max_frame: self.max_frame_size,
            max_packet: self.max_message_size,
            max_buffer: self.max_buffered_bytes,
        }
        .validate()
    }
}
/// Per-call metadata, deadline and cancellation source.
#[derive(Clone, Default, Debug)]
pub struct CallOptions {
    /// Metadata sent immediately before Invoke, using the same stream ID.
    pub metadata: Metadata,
    /// Absolute Tokio deadline, including time queued for the connection.
    pub deadline: Option<Instant>,
    /// Explicit cancellation; dropping an operation future alone is different.
    pub cancellation: Cancellation,
}

pub(crate) struct Control {
    pub draining: CancellationToken,
    pub finished: CancellationToken,
    pub reason: OnceLock<Error>,
    pub abort: OnceLock<AbortHandle>,
}
impl Control {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            draining: CancellationToken::new(),
            finished: CancellationToken::new(),
            reason: OnceLock::new(),
            abort: OnceLock::new(),
        })
    }
    pub fn abort(&self, error: Error) {
        let _ = self.reason.set(error);
        if let Some(abort) = self.abort.get() {
            abort.abort();
        }
    }
}
pub(crate) struct Owner {
    pub control: Arc<Control>,
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.control.abort(Error::Closed);
    }
}
pub(crate) struct CallState {
    pub terminal: OnceLock<Result<(), Error>>,
    pub receive_end: OnceLock<Result<(), Error>>,
    pub finished: CancellationToken,
    pub cancel: CancellationToken,
    pub context: Cancellation,
    pub send_closed: std::sync::atomic::AtomicBool,
}
impl CallState {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            terminal: OnceLock::new(),
            receive_end: OnceLock::new(),
            finished: CancellationToken::new(),
            cancel: CancellationToken::new(),
            context: Cancellation::new(),
            send_closed: std::sync::atomic::AtomicBool::new(false),
        })
    }
    pub fn terminate(&self, result: Result<(), Error>) {
        let _ = self.terminal.set(result);
        self.context.cancel();
    }
    pub fn finish(&self, error: Error) {
        self.terminate(Err(error));
        self.finished.cancel();
    }
    pub fn error(&self) -> Error {
        self.terminal
            .get()
            .and_then(|r| r.as_ref().err())
            .cloned()
            .unwrap_or(Error::Closed)
    }
    pub fn send_error(&self) -> Error {
        if self.send_closed.load(std::sync::atomic::Ordering::Acquire) {
            Error::SendClosed
        } else {
            self.error()
        }
    }
}
struct Lease {
    state: Arc<CallState>,
    _owner: Arc<Owner>,
    cancel_on_drop: bool,
}
impl Drop for Lease {
    fn drop(&mut self) {
        if self.cancel_on_drop && !self.state.finished.is_cancelled() {
            self.state.cancel.cancel();
        }
    }
}
pub(crate) struct Command {
    pub kind: Kind,
    pub data: Bytes,
    pub reply: oneshot::Sender<Result<(), Error>>,
}
pub(crate) struct Open {
    pub path: Bytes,
    pub options: CallOptions,
    pub state: Arc<CallState>,
    pub reply: oneshot::Sender<Result<RawStream, Error>>,
}

/// A cloneable handle to one connection. Clones queue RPCs; they do not multiplex.
#[derive(Clone)]
pub struct Client {
    pub(crate) owner: Arc<Owner>,
    opens: mpsc::Sender<Open>,
    max_message: usize,
}
impl Client {
    /// Spawn the sole transport owner. Drop of the last client/stream aborts it.
    pub fn attach<T: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        io: T,
        options: ConnectionOptions,
    ) -> Result<Self, Error> {
        options.limits()?;
        tokio::runtime::Handle::try_current()
            .map_err(|_| Error::Configuration("attach requires a Tokio runtime"))?;
        let (opens, receiver) = mpsc::channel(options.open_capacity);
        let control = Control::new();
        let owner = Arc::new(Owner {
            control: control.clone(),
        });
        let driver = crate::driver::Driver::client(
            io,
            options.clone(),
            control.clone(),
            Arc::downgrade(&owner),
            receiver,
        )?;
        let task = tokio::spawn(driver.run());
        let _ = control.abort.set(task.abort_handle());
        Ok(Self {
            owner,
            opens,
            max_message: options.max_message_size,
        })
    }
    /// Queue an RPC and wait for its Invoke to flush. Dropping this future skips
    /// a queued call or requests cancellation of an activated call.
    pub async fn open(
        &self,
        path: impl Into<Bytes>,
        options: CallOptions,
    ) -> Result<RawStream, Error> {
        let path = path.into();
        if path.len() > self.max_message {
            return Err(Error::Configuration("RPC path limit exceeded"));
        }
        if self.owner.control.draining.is_cancelled() {
            return Err(Error::Shutdown);
        }
        let state = CallState::new();
        let mut guard = OpenGuard {
            state: state.clone(),
            armed: true,
        };
        let (reply, receive) = oneshot::channel();
        let deadline = options.deadline;
        let cancel = options.cancellation.clone();
        let wait_deadline = async move {
            if let Some(d) = deadline {
                tokio::time::sleep_until(d).await
            } else {
                std::future::pending().await
            }
        };
        tokio::pin!(wait_deadline);
        let operation = async {
            let permit = self.opens.reserve().await.map_err(|_| {
                self.owner
                    .control
                    .reason
                    .get()
                    .cloned()
                    .unwrap_or(Error::Closed)
            })?;
            if self.owner.control.draining.is_cancelled() {
                return Err(Error::Shutdown);
            }
            permit.send(Open {
                path,
                options,
                state: state.clone(),
                reply,
            });
            receive.await.map_err(|_| state.error())?
        };
        let result = tokio::select! {
            biased;
            _=cancel.cancelled()=>Err(Error::Cancelled),
            _=&mut wait_deadline=>Err(Error::Deadline),
            _=self.owner.control.draining.cancelled()=>Err(Error::Shutdown),
            result=operation=>result,
        };
        if result.is_ok() {
            guard.armed = false;
        }
        result
    }
    /// Send one request and require exactly one response followed by completion.
    /// Dropping the future cancels its stream; accepted sends remain driver-owned.
    pub async fn unary(
        &self,
        path: impl Into<Bytes>,
        options: CallOptions,
        input: Bytes,
    ) -> Result<Bytes, Error> {
        let mut stream = self.open(path, options).await?;
        stream.send(input).await?;
        stream.close_send().await?;
        let message = stream
            .recv()
            .await?
            .ok_or(Error::Protocol("missing unary response"))?;
        if stream.recv().await?.is_some() {
            return Err(Error::Protocol("multiple unary responses"));
        }
        stream.finish().await?;
        Ok(message)
    }
    /// Drain the active RPC within the configured grace and await transport drop.
    /// This operation is idempotent; dropping its future does not undo shutdown.
    /// Idle transport shutdown is best effort within the remaining grace: errors
    /// and expiry still drop the transport. Success does not confirm peer receipt
    /// of a TLS close notification or any application message.
    pub async fn shutdown(&self) -> Result<(), Error> {
        self.owner.control.draining.cancel();
        self.owner.control.finished.cancelled().await;
        match self.owner.control.reason.get() {
            Some(Error::Shutdown) => Ok(()),
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }
    /// Immediately abort the transport without waiting for command capacity.
    pub fn abort(&self) {
        self.owner.control.abort(Error::Shutdown);
    }
}
struct OpenGuard {
    state: Arc<CallState>,
    armed: bool,
}
impl Drop for OpenGuard {
    fn drop(&mut self) {
        if self.armed {
            self.state.cancel.cancel();
        }
    }
}

/// An owned byte-oriented stream. Split halves can run in separate tasks.
pub struct RawStream {
    send: SendHalf,
    recv: RecvHalf,
}
impl RawStream {
    pub(crate) fn new(
        state: Arc<CallState>,
        owner: Arc<Owner>,
        commands: mpsc::Sender<Command>,
        messages: mpsc::Receiver<Bytes>,
        max_message: usize,
        cancel_on_drop: bool,
    ) -> Self {
        let lease = Arc::new(Lease {
            state,
            _owner: owner,
            cancel_on_drop,
        });
        Self {
            send: SendHalf {
                commands,
                lease: lease.clone(),
                max_message,
            },
            recv: RecvHalf { messages, lease },
        }
    }
    /// Transfer both owned halves; only dropping the last half cancels the call.
    pub fn split(self) -> (SendHalf, RecvHalf) {
        (self.send, self.recv)
    }
    /// Enqueue a message. Once enqueued it completes even if this future is dropped.
    pub async fn send(&mut self, data: Bytes) -> Result<(), Error> {
        self.send.send(data).await
    }
    /// Enqueue CloseSend. Once enqueued it completes even if this future is dropped.
    pub async fn close_send(&mut self) -> Result<(), Error> {
        self.send.close_send().await
    }
    /// Terminate with Close. Dropping after enqueue leaves the driver responsible
    /// for delivery; before enqueue nothing happens. Already terminal is a no-op.
    pub async fn close(&mut self) -> Result<(), Error> {
        self.send.close().await
    }
    /// Terminate with a peer-visible error; accepted output is driver-owned.
    pub async fn send_error(&mut self, status: Status) -> Result<(), Error> {
        self.send.send_error(status).await
    }
    /// Receive without losing a message if this future is dropped before delivery.
    pub async fn recv(&mut self) -> Result<Option<Bytes>, Error> {
        self.recv.recv().await
    }
    /// Wait for the terminal result and transport operations to finish.
    /// Dropping this wait consumes nothing and does not cancel the call.
    pub async fn finish(&self) -> Result<(), Error> {
        self.recv.finish().await
    }
    /// Request cancellation without blocking on queued operations.
    pub fn cancel(&self) {
        self.send.cancel();
    }
}
/// Owned sending half. A mutable borrow serializes application writes.
pub struct SendHalf {
    commands: mpsc::Sender<Command>,
    lease: Arc<Lease>,
    max_message: usize,
}
impl SendHalf {
    async fn command(&mut self, kind: Kind, data: Bytes) -> Result<(), Error> {
        if data.len() > self.max_message {
            return Err(Error::Configuration("message limit exceeded"));
        }
        let state = &self.lease.state;
        if state.terminal.get().is_some() {
            return if kind == Kind::Message {
                Err(state.send_error())
            } else {
                Ok(())
            };
        }
        let (reply, receive) = oneshot::channel();
        let permit = self
            .commands
            .reserve()
            .await
            .map_err(|_| state.send_error())?;
        permit.send(Command { kind, data, reply });
        receive.await.map_err(|_| state.send_error())?
    }
    /// Linearizes at enqueue. Dropping after enqueue cannot interrupt the write.
    pub async fn send(&mut self, data: Bytes) -> Result<(), Error> {
        self.command(Kind::Message, data).await
    }
    /// Half-close after accepted messages. Dropping the future does not undo enqueue.
    pub async fn close_send(&mut self) -> Result<(), Error> {
        self.command(Kind::CloseSend, Bytes::new()).await
    }
    /// Terminate with Close; already-terminal streams return success.
    /// After enqueue, dropping this future does not interrupt delivery.
    pub async fn close(&mut self) -> Result<(), Error> {
        self.command(Kind::Close, Bytes::new()).await
    }
    /// Terminate with a serialized status; already-terminal streams return success.
    /// After enqueue, dropping this future does not interrupt delivery.
    pub async fn send_error(&mut self, status: Status) -> Result<(), Error> {
        if self.lease.state.terminal.get().is_some() {
            return Ok(());
        }
        if status
            .message
            .len()
            .checked_add(8)
            .is_none_or(|len| len > self.max_message)
        {
            return Err(Error::Configuration("message limit exceeded"));
        }
        self.command(Kind::Error, status.encode()).await
    }
    /// Request explicit cancellation through an out-of-band signal.
    pub fn cancel(&self) {
        self.lease.state.cancel.cancel();
    }
}
/// Owned receiving half, with capacity-one backpressure.
pub struct RecvHalf {
    messages: mpsc::Receiver<Bytes>,
    lease: Arc<Lease>,
}
impl RecvHalf {
    /// No await occurs after an item is consumed. Dropping before delivery loses nothing.
    pub async fn recv(&mut self) -> Result<Option<Bytes>, Error> {
        match self.messages.recv().await {
            Some(bytes) => Ok(Some(bytes)),
            None => match self.lease.state.receive_end.get() {
                Some(Ok(())) => Ok(None),
                Some(Err(e)) => Err(e.clone()),
                None => Err(self.lease.state.error()),
            },
        }
    }
    /// Observe terminal status separately from receive EOF (CloseSend vs Close).
    /// Dropping this wait consumes nothing and does not cancel the call.
    pub async fn finish(&self) -> Result<(), Error> {
        self.lease.state.finished.cancelled().await;
        self.lease
            .state
            .terminal
            .get()
            .cloned()
            .unwrap_or(Err(Error::Closed))
    }
}
