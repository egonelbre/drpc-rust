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

/// A one-way signal stored inside its owner. Unlike CancellationToken it needs
/// no allocation of its own and checks without locking.
pub(crate) struct Flag {
    set: std::sync::atomic::AtomicBool,
    waiters: tokio::sync::Notify,
}
impl Flag {
    fn new() -> Self {
        Self {
            set: std::sync::atomic::AtomicBool::new(false),
            waiters: tokio::sync::Notify::new(),
        }
    }
    pub fn is_set(&self) -> bool {
        self.set.load(std::sync::atomic::Ordering::Acquire)
    }
    pub fn set(&self) {
        if !self.set.swap(true, std::sync::atomic::Ordering::AcqRel) {
            self.waiters.notify_waiters();
        }
    }
    pub async fn wait(&self) {
        let notified = self.waiters.notified();
        tokio::pin!(notified);
        // Register before checking, so a concurrent set cannot be missed.
        notified.as_mut().enable();
        if !self.is_set() {
            notified.await;
        }
    }
}

/// Bounds and lifecycle policies for a single transport.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ConnectionOptions {
    /// Maximum payload of one frame; checked before allocating its body.
    pub max_frame_size: usize,
    /// Maximum reassembled message, metadata, or RPC path. Must be at least
    /// eight bytes to hold a status code even when its message is truncated.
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
    /// Defaults to 100 ms, matching Go's soft-cancel write timeout.
    pub cancel_write_timeout: Duration,
    /// Allow the active RPC to finish during graceful shutdown.
    /// Also bounds panic status writes and the time a newer server RPC
    /// waits for the interrupted handler and its I/O to finish. Expiry
    /// closes the connection and aborts the handler.
    pub shutdown_grace: Duration,
    /// Server wait for the next invoke, excluding time inside an active RPC.
    pub inactivity_timeout: Option<Duration>,
    /// Optional borrowed-event sink; disabled by default with no event allocation.
    pub observer: Option<Arc<dyn crate::observe::Observer>>,
    /// Optional per-RPC payload-byte collection, separate from wire-I/O events.
    #[cfg(feature = "stats")]
    pub stats: Option<crate::stats::Stats>,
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
            cancel_write_timeout: Duration::from_millis(100),
            shutdown_grace: Duration::from_secs(1),
            inactivity_timeout: None,
            observer: None,
            #[cfg(feature = "stats")]
            stats: None,
        }
    }
}
// Tokio rounds absolute deadlines up before converting to clock ticks.
// Check again at scheduling time since the clock can advance after setup.
pub(crate) fn checked_deadline(now: Instant, delay: Duration) -> Result<Instant, Error> {
    now.checked_add(delay)
        .filter(|at| at.checked_add(Duration::from_nanos(999_999)).is_some())
        .ok_or(Error::Configuration("duration exceeds clock range"))
}

impl ConnectionOptions {
    pub(crate) fn limits(&self) -> Result<Limits, Error> {
        if self.max_message_size < 8 {
            return Err(Error::Configuration(
                "message limit cannot hold a status code",
            ));
        }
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
            checked_deadline(now, duration)?;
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
#[non_exhaustive]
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
    pub open_gate: std::sync::Mutex<()>,
    pub finished: CancellationToken,
    pub reason: OnceLock<Error>,
    abort: OnceLock<AbortHandle>,
    pending: std::sync::atomic::AtomicUsize,
    idle: tokio::sync::Notify,
}
impl Control {
    pub fn new(draining: CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            draining,
            open_gate: std::sync::Mutex::new(()),
            finished: CancellationToken::new(),
            reason: OnceLock::new(),
            abort: OnceLock::new(),
            pending: std::sync::atomic::AtomicUsize::new(0),
            idle: tokio::sync::Notify::new(),
        })
    }
    pub fn rejection(&self, reason: Error) -> Error {
        if self.draining.is_cancelled() {
            Error::Shutdown
        } else {
            reason
        }
    }
    pub fn set_driver(&self, handle: AbortHandle) {
        self.abort.set(handle).expect("one driver per connection");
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
    pub finished: Flag,
    pub cancel: Flag,
    /// The handler's cancellation; client calls have no handler.
    context: Option<Cancellation>,
    pub send_closed: std::sync::atomic::AtomicBool,
    connection: Option<Arc<Control>>,
    unary_claimed: std::sync::atomic::AtomicBool,
    released: std::sync::atomic::AtomicBool,
}
impl CallState {
    fn empty() -> Self {
        Self {
            terminal: OnceLock::new(),
            receive_end: OnceLock::new(),
            finished: Flag::new(),
            cancel: Flag::new(),
            context: None,
            send_closed: std::sync::atomic::AtomicBool::new(false),
            connection: None,
            unary_claimed: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(false),
        }
    }
    #[cfg(feature = "server")]
    pub fn new(context: Cancellation) -> Arc<Self> {
        let mut state = Self::empty();
        state.context = Some(context);
        Arc::new(state)
    }
    fn for_client(control: &Arc<Control>) -> Arc<Self> {
        control
            .pending
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let mut state = Self::empty();
        state.connection = Some(control.clone());
        Arc::new(state)
    }
    /// Either the driver admits the unary call or the caller withdraws it
    /// from the queue. Only the winner can proceed without waiting.
    pub fn claim_unary(&self) -> bool {
        !self
            .unary_claimed
            .swap(true, std::sync::atomic::Ordering::AcqRel)
    }
    fn release(&self) {
        if let Some(control) = &self.connection
            && !self
                .released
                .swap(true, std::sync::atomic::Ordering::AcqRel)
            && control
                .pending
                .fetch_sub(1, std::sync::atomic::Ordering::AcqRel)
                == 1
        {
            control.idle.notify_waiters();
        }
    }
    pub fn mark_finished(&self) {
        // Only the owning driver publishes completion. Accounting release is
        // separately idempotent because CallState::drop can also release it.
        debug_assert!(
            self.terminal.get().is_some(),
            "finish without terminal status"
        );
        debug_assert!(!self.finished.is_set(), "call finished twice");
        self.release();
        self.finished.set();
    }
    pub fn terminate(&self, result: Result<(), Error>) {
        let _ = self.terminal.set(result);
        if let Some(context) = &self.context {
            context.cancel();
        }
    }
    pub fn error(&self) -> Error {
        self.terminal
            .get()
            .and_then(|r| r.as_ref().err())
            .cloned()
            .unwrap_or(Error::Closed)
    }
    /// A peer can reject or cancel a call before Invoke or the request flushes.
    pub fn request_error(&self, failure: Error) -> Error {
        failure.prefer_peer(self.terminal.get().and_then(|result| result.as_ref().err()))
    }
    pub fn send_error(&self) -> Error {
        if self.send_closed.load(std::sync::atomic::Ordering::Acquire) {
            Error::SendClosed
        } else {
            self.error()
        }
    }
    /// The reply to a command that meets an ended stream, whether it was issued
    /// afterwards or was still queued when the stream ended.
    pub fn ended_reply(&self, kind: Kind) -> Result<(), Error> {
        if kind == Kind::Message {
            Err(self.send_error())
        } else {
            Ok(())
        }
    }
}
impl Drop for CallState {
    fn drop(&mut self) {
        // Queued, rejected, or abandoned opens may never reach the driver’s
        // active slot. Their final owner still releases the pending count.
        self.release();
    }
}
struct Lease {
    state: Arc<CallState>,
    _owner: Arc<Owner>,
    cancel_on_drop: bool,
}
impl Drop for Lease {
    fn drop(&mut self) {
        if self.cancel_on_drop && !self.state.finished.is_set() {
            self.state.cancel.set();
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
    pub reply: Reply,
}
/// How the driver reports an admitted call. A stream call gets its handle once
/// Invoke flushes; a unary call is run by the driver itself, without per-call
/// command or message channels.
pub(crate) enum Reply {
    Stream(oneshot::Sender<Result<RawStream, Error>>),
    Unary {
        invoked: oneshot::Sender<Result<(), Error>>,
        unary: crate::driver::Unary,
    },
}
impl Reply {
    pub fn is_closed(&self) -> bool {
        match self {
            Self::Stream(reply) => reply.is_closed(),
            Self::Unary { invoked, .. } => invoked.is_closed(),
        }
    }
    /// Reject the call before it is invoked.
    pub fn fail(self, error: Error) {
        match self {
            Self::Stream(reply) => {
                let _ = reply.send(Err(error));
            }
            Self::Unary { invoked, .. } => {
                let _ = invoked.send(Err(error));
            }
        }
    }
}

/// A cloneable handle to one connection. Clones queue RPCs; they do not multiplex.
#[derive(Clone)]
pub struct Client {
    owner: Arc<Owner>,
    opens: mpsc::Sender<Open>,
    max_message: usize,
}
impl Client {
    /// Whether this connection has begun closing and rejects new calls.
    pub fn is_closed(&self) -> bool {
        self.owner.control.draining.is_cancelled()
            || self.owner.control.reason.get().is_some()
            || self.owner.control.finished.is_cancelled()
    }
    /// Whether no open or active call is pending and the connection remains usable.
    /// This is an observation, not a reservation against other client clones.
    pub fn is_idle(&self) -> bool {
        matches!(self.idle_state(), Ok(true))
    }
    fn idle_state(&self) -> Result<bool, Error> {
        let control = &self.owner.control;
        // Teardown publishes its reason before releasing the last call.
        // Read the count first so a zero from that release makes the
        // reason visible to is_closed too.
        let pending = control.pending.load(std::sync::atomic::Ordering::Acquire);
        if self.is_closed() {
            return Err(control.reason.get().cloned().unwrap_or(Error::Shutdown));
        }
        Ok(pending == 0)
    }
    /// Wait until queued/active calls finish, including cancellation I/O cleanup.
    /// Closing the connection returns an error. Dropping the wait changes nothing.
    /// Another client clone can start a call immediately after this returns.
    pub async fn wait_idle(&self) -> Result<(), Error> {
        let control = &self.owner.control;
        loop {
            let notified = control.idle.notified();
            tokio::pin!(notified);
            // Register before observing the count, including multiple waiters.
            notified.as_mut().enable();
            if self.idle_state()? {
                return Ok(());
            }
            tokio::select! {
                _ = &mut notified => {}
                _ = control.finished.cancelled() => {}
                _ = control.draining.cancelled() => {}
            }
        }
    }
    /// Spawn the sole transport owner. Drop of the last client/stream aborts it.
    pub fn attach<T: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        io: T,
        options: ConnectionOptions,
    ) -> Result<Self, Error> {
        options.limits()?;
        tokio::runtime::Handle::try_current()
            .map_err(|_| Error::Configuration("attach requires a Tokio runtime"))?;
        let (opens, receiver) = mpsc::channel(options.open_capacity);
        let control = Control::new(CancellationToken::new());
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
        control.set_driver(task.abort_handle());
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
        self.check_open(&path, &options)?;
        let state = CallState::for_client(&self.owner.control);
        let (reply, receive) = oneshot::channel();
        self.submit(path, options, &state, Reply::Stream(reply), receive)
            .await
    }
    fn check_open(&self, path: &Bytes, options: &CallOptions) -> Result<(), Error> {
        if path.len() > self.max_message {
            return Err(Error::Configuration("RPC path limit exceeded"));
        }
        if self.owner.control.draining.is_cancelled() {
            return Err(Error::Shutdown);
        }
        if let Some(reason) = self.owner.control.reason.get() {
            return Err(reason.clone());
        }
        // Reject already-ineligible calls before allocating signals and reply
        // channels. The select and driver admission still handle later races.
        if options.cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if let Some(deadline) = options.deadline {
            if deadline <= Instant::now() {
                return Err(Error::Deadline);
            }
            checked_deadline(deadline, Duration::ZERO)?;
        }
        Ok(())
    }
    /// Once queued, only the driver knows whether shutdown should reject
    /// this call or drain it. The caller still enforces its own deadline
    /// and cancellation while waiting for Invoke to flush.
    async fn submit<R>(
        &self,
        path: Bytes,
        options: CallOptions,
        state: &Arc<CallState>,
        reply: Reply,
        receive: oneshot::Receiver<Result<R, Error>>,
    ) -> Result<R, Error> {
        // Only dropping the future signals abandonment. The driver observes
        // the same deadline and cancellation token as the caller.
        let mut guard = CancelOnDrop { state, armed: true };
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
            let permit = self.opens.reserve().await;
            let control = &self.owner.control;
            {
                // A permit survives Receiver::close. Serialize publication with
                // the driver's last drain so no reply can outlive its receiver.
                let _gate = control
                    .open_gate
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if control.draining.is_cancelled() {
                    return Err(Error::Shutdown);
                }
                if let Some(reason) = control.reason.get() {
                    return Err(reason.clone());
                }
                permit.map_err(|_| Error::Closed)?.send(Open {
                    path,
                    options,
                    state: state.clone(),
                    reply,
                });
            }
            receive.await.map_err(|_| state.error())?
        };
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(state.request_error(Error::Cancelled)),
            _ = &mut wait_deadline => Err(state.request_error(Error::Deadline)),
            result = operation => {
                // A reply can be ready after the deadline but before the
                // next timer tick, even if the driver flushed on time.
                if deadline.is_some_and(|at| at <= Instant::now()) {
                    Err(state.request_error(Error::Deadline))
                } else {
                    result
                }
            },
        };
        guard.armed = false;
        result
    }
    /// Send one request, receive the first response and close the stream.
    /// Does not wait for peer EOF or inspect further responses.
    /// Waits for local I/O cleanup before returning the response. If the
    /// stream is still live and Close fails, the call returns that error.
    /// Dropping the future cancels its stream; accepted sends remain driver-owned.
    pub async fn unary(
        &self,
        path: impl Into<Bytes>,
        options: CallOptions,
        input: Bytes,
    ) -> Result<Bytes, Error> {
        let path = path.into();
        self.check_open(&path, &options)?;
        if input.len() > self.max_message {
            return Err(Error::Configuration("message limit exceeded"));
        }
        let state = CallState::for_client(&self.owner.control);
        let (invoked, receive_invoked) = oneshot::channel();
        let (response, receive_response) = oneshot::channel();
        let (close, receive_close) = oneshot::channel();
        let (done, receive_done) = oneshot::channel();
        let unary = crate::driver::Unary::new(input, response, receive_close, done);
        let reply = Reply::Unary { invoked, unary };
        if let Err(error) = self
            .submit(path, options, &state, reply, receive_invoked)
            .await
        {
            // Cancellation can win the select with Invoke already flushed.
            // An admitted call owns the done sender through I/O cleanup.
            if !state.claim_unary() {
                let _ = receive_done.await;
            }
            return Err(error);
        }
        // Keep cancellation armed until the unary response and Close complete.
        let mut guard = CancelOnDrop {
            state: &state,
            armed: true,
        };
        let message = receive_response.await.map_err(|_| state.error())??;
        // Close is a no-op once the peer has ended the stream.
        let _ = close.send(());
        receive_done.await.map_err(|_| state.error())??;
        guard.armed = false;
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
struct CancelOnDrop<'a> {
    state: &'a CallState,
    armed: bool,
}
impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.state.cancel.set();
        }
    }
}

/// An owned byte-oriented stream. Split halves can run in separate tasks.
pub struct RawStream {
    send: SendHalf,
    recv: RecvHalf,
}
impl RawStream {
    pub(crate) fn terminal_error(&self) -> Option<Error> {
        self.send
            .lease
            .state
            .terminal
            .get()?
            .as_ref()
            .err()
            .cloned()
    }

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
    /// Transfer both owned halves. Dropping the last client half cancels the call.
    /// Server handlers can drop both halves and still return a status.
    /// Dropping the send half alone does not send CloseSend.
    #[must_use = "discarding both halves drops the stream"]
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
    /// Local `finish` reports [`Error::ErrorSent`], not the peer's status.
    pub async fn send_error(&mut self, status: Status) -> Result<(), Error> {
        self.send.send_error(status).await
    }
    /// Receive without losing a message if this future is dropped before delivery.
    pub async fn recv(&mut self) -> Result<Option<Bytes>, Error> {
        self.recv.recv().await
    }
    /// Wait for the terminal result and transport operations to finish.
    /// Server handlers can await this before returning; the next RPC waits
    /// until the handler returns.
    /// Hard teardown drops the transport before this wait completes.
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
/// Dropping it does not half-close the stream; call [`Self::close_send`] first
/// if the peer needs request EOF. Dropping the final client half cancels the call.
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
            return state.ended_reply(kind);
        }
        let (reply, mut receive) = oneshot::channel();
        let Ok(permit) = self.commands.reserve().await else {
            return state.ended_reply(kind);
        };
        permit.send(Command { kind, data, reply });
        // A command racing with the end of its call may never be read: the
        // driver stops taking commands once the call is terminal, and a send
        // that lands after it drops the queue stays there unread. The driver
        // replies before it publishes finish, so check the reply once more.
        tokio::select! {
            biased;
            result = &mut receive => result.unwrap_or_else(|_| state.ended_reply(kind)),
            () = state.finished.wait() => {
                receive.try_recv().unwrap_or_else(|_| state.ended_reply(kind))
            }
        }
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
    /// Local `finish` reports [`Error::ErrorSent`], while the peer receives `status`.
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
        self.lease.state.cancel.set();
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
    /// Waits for outstanding transport operations, or transport drop on hard teardown.
    /// Does not wait for a server handler to return.
    /// Dropping this wait consumes nothing and does not cancel the call.
    pub async fn finish(&self) -> Result<(), Error> {
        self.lease.state.finished.wait().await;
        self.lease
            .state
            .terminal
            .get()
            .cloned()
            .unwrap_or(Err(Error::Closed))
    }
}
