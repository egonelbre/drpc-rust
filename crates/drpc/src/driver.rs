use crate::{
    Error, Status,
    connection::{
        CallState, Command, ConnectionOptions, Control, Open, Owner, RawStream, Reply,
        checked_deadline,
    },
    metadata,
    observe::{CancelOutcome, Event, Observer, Role, emit},
    transition::{self, Effect, Event as StreamEvent},
    transport::{ReadProgress, Transport, WriteProgress},
    wire::{Id, Kind, Packet},
};
use bytes::Bytes;
use std::{
    future::{Future, poll_fn},
    pin::Pin,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{mpsc, oneshot},
    time::{Instant, Sleep},
};
use tokio_util::sync::{PollSender, WaitForCancellationFutureOwned};

type CancelWait = Pin<Box<WaitForCancellationFutureOwned>>;
type Timer = Signal<Pin<Box<Sleep>>>;

/// Wakes the driver task and counts the wakeups, so the driver can tell
/// whether any timer, cancellation or handler has fired since it last looked.
struct SignalWake {
    fired: AtomicU64,
    task: std::sync::Mutex<Option<Waker>>,
}
impl Wake for SignalWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.fired.fetch_add(1, Ordering::AcqRel);
        let task = self.task.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(task) = &*task {
            task.wake_by_ref();
        }
    }
}
/// The waker every signal future registers with, and the task it forwards to.
struct Signals {
    shared: Arc<SignalWake>,
    waker: Waker,
    task: Option<Waker>,
}
impl Signals {
    fn new() -> Self {
        let shared = Arc::new(SignalWake {
            fired: AtomicU64::new(1),
            task: std::sync::Mutex::new(None),
        });
        let waker = Waker::from(shared.clone());
        Self {
            shared,
            waker,
            task: None,
        }
    }
    /// Forward signal wakeups to the task polling the driver now.
    fn register(&mut self, cx: &Context<'_>) {
        if !self.task.as_ref().is_some_and(|t| t.will_wake(cx.waker())) {
            let task = cx.waker().clone();
            *self.shared.task.lock().unwrap_or_else(|e| e.into_inner()) = Some(task.clone());
            self.task = Some(task);
        }
    }
}
/// A timer, cancellation or handler future. Polling one takes locks, so it is
/// polled only when new or after some signal has woken the driver; until
/// then it stays registered with the signal waker and must still be pending.
struct Signal<F> {
    future: F,
    /// The wakeup count when this last returned Pending; zero if never polled.
    polled: u64,
}
impl<F: Future + Unpin> Signal<F> {
    fn new(future: F) -> Self {
        Self { future, polled: 0 }
    }
    fn poll(&mut self, signals: &Signals) -> Poll<F::Output> {
        let fired = signals.shared.fired.load(Ordering::Acquire);
        if self.polled == fired {
            return Poll::Pending;
        }
        let poll = Pin::new(&mut self.future).poll(&mut Context::from_waker(&signals.waker));
        if poll.is_pending() {
            self.polled = fired;
        }
        poll
    }
}
impl Timer {
    fn after(delay: std::time::Duration) -> Result<Self, Error> {
        let deadline = checked_deadline(Instant::now(), delay)?;
        Ok(Self::new(Box::pin(tokio::time::sleep_until(deadline))))
    }

    fn expired(&mut self, signals: &Signals) -> bool {
        // I/O can resume after the absolute deadline but before Tokio wakes
        // the rounded timer.
        self.future.deadline() <= Instant::now() || self.poll(signals).is_ready()
    }
}
struct Pending {
    kind: Kind,
    // True only when a remote terminal event discarded an unsent suffix.
    interrupted: bool,
    reply: Option<oneshot::Sender<Result<(), Error>>>,
}
#[cfg(feature = "server")]
struct Server {
    mux: Arc<crate::server::Mux>,
    metadata: Option<(u64, crate::metadata::Metadata)>,
    idle: Option<Timer>,
    deferred: Option<(Packet, Timer)>,
}
/// Who learns that a call's Invoke has flushed.
enum Opened {
    Stream(oneshot::Sender<Result<RawStream, Error>>, RawStream),
    Unary(oneshot::Sender<Result<(), Error>>),
}
impl Opened {
    fn complete(self, result: Result<(), Error>) {
        match self {
            Self::Stream(reply, stream) => {
                let _ = reply.send(result.map(|()| stream));
            }
            Self::Unary(reply) => {
                let _ = reply.send(result);
            }
        }
    }
}
/// A unary call run by the driver, as in the pinned Go Invoke.
/// Send the request and CloseSend, hand the first response to the caller,
/// then Close once the caller asks, unless the peer has ended the stream.
/// The caller's turn gives the driver time to see a prompt peer CloseSend.
/// Unary needs no per-call command or message channels.
pub(crate) struct Unary {
    request: Option<Bytes>,
    request_flushed: bool,
    /// Taken when the first response is delivered; later ones are ignored.
    response: Option<oneshot::Sender<Result<Bytes, Error>>>,
    close: oneshot::Receiver<()>,
    closing: bool,
    /// What the request's or CloseSend's command reply would have carried.
    send_error: Option<Error>,
    /// What Close's command reply would have carried.
    close_error: Option<Error>,
    /// Write result, including failures after an early response.
    done: oneshot::Sender<Result<(), Error>>,
}
impl Unary {
    pub fn new(
        request: Bytes,
        response: oneshot::Sender<Result<Bytes, Error>>,
        close: oneshot::Receiver<()>,
        done: oneshot::Sender<Result<(), Error>>,
    ) -> Self {
        Self {
            request: Some(request),
            request_flushed: false,
            response: Some(response),
            close,
            closing: false,
            send_error: None,
            close_error: None,
            done,
        }
    }
    fn next(&mut self, cx: &mut Context<'_>) -> Option<(Kind, Bytes)> {
        if let Some(request) = self.request.take() {
            return Some((Kind::Message, request));
        }
        if !self.request_flushed {
            return Some((Kind::CloseSend, Bytes::new()));
        }
        if self.response.is_none() && !self.closing {
            match Pin::new(&mut self.close).poll(cx) {
                Poll::Pending => {}
                // A oneshot must not be polled again once it has completed.
                Poll::Ready(asked) => {
                    self.closing = true;
                    // A dropped caller's guard cancels the call instead.
                    if asked.is_ok() {
                        return Some((Kind::Close, Bytes::new()));
                    }
                }
            }
        }
        None
    }
    /// Record the reply a stream caller's command would have received.
    fn record(&mut self, kind: Kind, result: Result<(), Error>) {
        if kind == Kind::CloseSend && result.is_ok() {
            self.request_flushed = true;
        } else if let Err(error) = result {
            match kind {
                Kind::Message | Kind::CloseSend => {
                    self.send_error.get_or_insert(error);
                }
                Kind::Close => {
                    self.close_error.get_or_insert(error);
                }
                _ => {}
            }
        }
    }
    /// A peer status takes precedence over a failed send. If the call
    /// ended before CloseSend flushed, the request is incomplete.
    fn finish(self, state: &CallState) {
        let send_error = self
            .send_error
            .or_else(|| (!self.request_flushed).then(|| state.error()))
            .map(|error| state.request_error(error));
        if let Some(reply) = self.response {
            let error = send_error.unwrap_or_else(|| match state.receive_end.get() {
                // CloseSend ends delivery, but a peer can still reject the
                // request before our sending half closes.
                Some(Ok(())) => state.request_error(Error::Protocol("missing unary response")),
                Some(Err(error)) => error.clone(),
                None => state.error(),
            });
            let _ = reply.send(Err(error));
        } else {
            // A response can arrive before the request or CloseSend flushes.
            // The caller still waits here for those writes and Close.
            let _ = self
                .done
                .send(send_error.or(self.close_error).map_or(Ok(()), Err));
        }
    }
}
struct StreamIo {
    commands: mpsc::Receiver<Command>,
    messages: Option<PollSender<Bytes>>,
    inbound: Option<Bytes>,
}

impl StreamIo {
    fn new<T>(
        driver: &Driver<T>,
        state: &Arc<CallState>,
        role: Role,
    ) -> Result<(Self, RawStream), Error> {
        let (commands, receive) = mpsc::channel(1);
        let (send_messages, receive_messages) = mpsc::channel(1);
        let stream = RawStream::new(
            state.clone(),
            driver.owner.upgrade().ok_or(Error::Closed)?,
            commands,
            receive_messages,
            driver.options.max_message_size,
            matches!(role, Role::Client),
        );
        Ok((
            Self {
                commands: receive,
                messages: Some(PollSender::new(send_messages)),
                inbound: None,
            },
            stream,
        ))
    }
}

enum Call {
    Stream(StreamIo),
    Unary(Unary),
}

struct SoftCancel {
    reason: Error,
    deadline: Timer,
}

struct Active {
    id: u64,
    observed_start: Option<Instant>,
    next_message: u64,
    state: Arc<CallState>,
    call: Call,
    opened: Option<Opened>,
    setup: Option<(Kind, Bytes)>,
    invoke: Option<Bytes>,
    invoked: bool,
    pending: Option<Pending>,
    local_send_closed: bool,
    recv_closed: bool,
    remote_stop: bool,
    abandoned: Signal<Pin<Box<dyn Future<Output = ()> + Send>>>,
    cancel: Option<Signal<CancelWait>>,
    deadline: Option<Timer>,
    soft_cancel: Option<SoftCancel>,
    #[cfg(feature = "server")]
    handler: Option<Signal<tokio::task::JoinHandle<Result<(), Status>>>>,
    #[cfg(feature = "server")]
    fatal_deadline: Option<Timer>,
}
impl Active {
    fn new<T>(
        driver: &mut Driver<T>,
        id: u64,
        state: Arc<CallState>,
        path: &Bytes,
        role: Role,
        call: Call,
    ) -> Result<Self, Error> {
        #[cfg(feature = "stats")]
        {
            driver.transport.as_mut().ok_or(Error::Closed)?.stats = driver
                .options
                .stats
                .as_ref()
                .filter(|_| {
                    #[cfg(feature = "server")]
                    if let Some(server) = &driver.server {
                        return server.mux.contains(path);
                    }
                    true
                })
                .map(|stats| stats.for_rpc(path));
        }
        let observed_start = driver.options.observer.as_ref().map(|_| Instant::now());
        emit(
            &mut driver.options.observer,
            Event::CallStarted {
                stream: id,
                path,
                role,
            },
        );
        let abandoned = {
            let state = state.clone();
            Signal::new(Box::pin(async move { state.cancel.wait().await }) as Pin<Box<_>>)
        };
        Ok(Self {
            id,
            observed_start,
            next_message: 0,
            state,
            call,
            opened: None,
            setup: None,
            invoke: None,
            invoked: matches!(role, Role::Server),
            pending: None,
            local_send_closed: false,
            recv_closed: false,
            remote_stop: false,
            abandoned,
            cancel: None,
            deadline: None,
            soft_cancel: None,
            #[cfg(feature = "server")]
            handler: None,
            #[cfg(feature = "server")]
            fatal_deadline: None,
        })
    }

    fn finish(self, observer: &mut Option<Arc<dyn Observer>>) {
        if let Call::Unary(unary) = self.call {
            unary.finish(&self.state);
        }
        if observer.is_some()
            && let Some(start) = self.observed_start
            && let Some(result) = self.state.terminal.get()
        {
            emit(
                observer,
                Event::CallFinished {
                    stream: self.id,
                    result,
                    elapsed: start.elapsed(),
                },
            );
        }
    }

    fn report_cancel(&self, observer: &mut Option<Arc<dyn Observer>>, outcome: CancelOutcome) {
        emit(
            observer,
            Event::SoftCancelled {
                stream: self.id,
                outcome,
            },
        );
    }

    fn end_receive(&mut self, result: Result<(), Error>) {
        let _ = self.state.receive_end.set(result);
        if let Call::Stream(stream) = &mut self.call {
            stream.messages = None;
            stream.inbound = None;
        }
    }
    fn terminate(&mut self, result: Result<(), Error>) {
        if self.state.terminal.get().is_none() {
            self.state.terminate(result.clone());
            // Terminal calls stop taking commands. Wake capacity waiters now,
            // since we keep the receiver until the handler returns.
            if let Call::Stream(stream) = &mut self.call {
                stream.commands.close();
            }
            self.end_receive(result);
        }
    }
    fn half_finished(&mut self) {
        if self.local_send_closed && self.recv_closed {
            self.terminate(Ok(()));
        }
    }
    fn decision(&self, event: StreamEvent) -> Effect {
        transition::transition(
            transition::State {
                send_closed: self.local_send_closed,
                receive_closed: self.recv_closed,
                terminal: self.state.terminal.get().is_some(),
            },
            event,
        )
    }
    fn transition(&mut self, event: StreamEvent, data: &Bytes) -> Result<Effect, Error> {
        let effect = self.decision(event);
        match effect {
            Effect::CloseSend => {
                self.local_send_closed = true;
                self.state.send_closed.store(true, Ordering::Release);
                self.half_finished();
            }
            Effect::Close => self.terminate(Err(Error::Closed)),
            Effect::ErrorSent => {
                self.state.send_closed.store(true, Ordering::Release);
                self.terminate(Err(Error::ErrorSent));
            }
            Effect::ReceiveClosed => {
                self.recv_closed = true;
                self.end_receive(Ok(()));
                self.half_finished();
            }
            Effect::RemoteClosed => {
                self.end_receive(Ok(()));
                self.terminate(Err(Error::Closed));
                self.remote_stop = true;
            }
            Effect::RemoteError | Effect::RemoteCancel => {
                self.state.send_closed.store(true, Ordering::Release);
                self.terminate(Err(if effect == Effect::RemoteCancel {
                    Error::Cancelled
                } else {
                    Error::Remote(Status::decode(data))
                }));
                self.remote_stop = true;
            }
            Effect::Protocol(message) => return Err(Error::Protocol(message)),
            Effect::Ignore | Effect::Send | Effect::SendClosed | Effect::Deliver => {}
        }
        Ok(effect)
    }
    /// Answer a written command: its caller's reply, or for a unary call's
    /// own commands, the error that reply would have carried.
    fn reply(&mut self, pending: Pending, result: Result<(), Error>) {
        match pending.reply {
            Some(reply) => {
                let _ = reply.send(result);
            }
            None => {
                if let Call::Unary(unary) = &mut self.call {
                    unary.record(pending.kind, result);
                }
            }
        }
    }
    fn send_result(&self, interrupted: bool, failure: Option<&Error>) -> Result<(), Error> {
        if self.remote_stop && matches!(self.state.terminal.get(), Some(Err(Error::Cancelled))) {
            Err(Error::Cancelled)
        } else if let Some(error) = failure {
            Err(error.clone())
        } else if interrupted {
            Err(self.state.send_error())
        } else {
            Ok(())
        }
    }
    fn packet(&mut self, kind: Kind, data: Bytes) -> Result<Packet, Error> {
        self.next_message = self
            .next_message
            .checked_add(1)
            .ok_or(Error::Protocol("message ID exhausted"))?;
        Ok(Packet {
            id: Id {
                stream: self.id,
                message: self.next_message,
            },
            kind,
            control: kind == Kind::Cancel,
            data,
        })
    }
}

pub(crate) struct Driver<T> {
    transport: Option<Transport<T>>,
    options: ConnectionOptions,
    control: Arc<Control>,
    owner: Weak<Owner>,
    opens: mpsc::Receiver<Open>,
    active: Option<Active>,
    last_stream: u64,
    turn: usize,
    started: bool,
    draining: Signal<CancelWait>,
    shutdown_deadline: Option<Timer>,
    signals: Signals,
    #[cfg(feature = "server")]
    server: Option<Server>,
}
impl<T> Driver<T> {
    fn reject_queued(&mut self, reason: Error) {
        self.opens.close();
        // The driver publishes its reason before taking this barrier. A caller
        // with a reserved slot has either sent its open or will see the reason.
        drop(
            self.control
                .open_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        while let Ok(open) = self.opens.try_recv() {
            open.reply.fail(self.control.rejection(reason.clone()));
        }
    }
    fn stop_reason(&self, reason: Error) -> Error {
        if self.control.draining.is_cancelled() {
            Error::Shutdown
        } else {
            reason
        }
    }
}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Driver<T> {
    pub fn client(
        io: T,
        options: ConnectionOptions,
        control: Arc<Control>,
        owner: Weak<Owner>,
        opens: mpsc::Receiver<Open>,
    ) -> Result<Self, Error> {
        let transport = Transport::new(io, options.limits()?, options.split_size)?;
        let draining = Signal::new(Box::pin(control.draining.clone().cancelled_owned()));
        Ok(Self {
            transport: Some(transport),
            options,
            control,
            owner,
            opens,
            active: None,
            last_stream: 0,
            turn: 0,
            started: false,
            draining,
            shutdown_deadline: None,
            signals: Signals::new(),
            #[cfg(feature = "server")]
            server: None,
        })
    }
    #[cfg(feature = "server")]
    pub fn server(
        io: T,
        options: ConnectionOptions,
        control: Arc<Control>,
        owner: Weak<Owner>,
        mux: Arc<crate::server::Mux>,
    ) -> Result<Self, Error> {
        let (_, opens) = mpsc::channel(1);
        let mut driver = Self::client(io, options, control, owner, opens)?;
        let idle = driver
            .options
            .inactivity_timeout
            .map(Timer::after)
            .transpose()?;
        driver.server = Some(Server {
            mux,
            metadata: None,
            idle,
            deferred: None,
        });
        Ok(driver)
    }
    pub async fn run(mut self) {
        let result = poll_fn(|cx| self.poll(cx)).await;
        let reason = self
            .control
            .reason
            .get_or_init(|| result.err().unwrap_or(Error::Closed))
            .clone();
        // Idle, orderly closure gives wrappers such as TLS a chance to send
        // close_notify. Do not extend an existing shutdown deadline, and never
        // flush a failed or cancelled active stream through this path.
        if self.active.is_none() && matches!(reason, Error::Closed | Error::Shutdown) {
            let deadline = self.shutdown_deadline.as_ref().map_or_else(
                || {
                    checked_deadline(Instant::now(), self.options.shutdown_grace)
                        .unwrap_or_else(|_| Instant::now())
                },
                |timer| timer.future.deadline(),
            );
            if self.shutdown_deadline.is_none() {
                self.reject_queued(reason);
            }
            let Some(transport) = &mut self.transport else {
                return;
            };
            // A plain transport can close synchronously on peer EOF.
            // Construct a timer only if shutdown needs to wait. Poll the
            // timer even if shutdown consumes the entire cooperative budget.
            tokio::select! {
                biased;
                _ = poll_fn(|cx| transport.poll_shutdown(cx)) => {}
                _ = tokio::task::unconstrained(async { tokio::time::sleep_until(deadline).await }) => {}
            }
        }
        drop(self.transport.take());
        #[cfg(feature = "server")]
        if let Some(active) = &mut self.active
            && let Some(handler) = active.handler.take()
        {
            handler.future.abort();
            // Teardown has already chosen the connection result and dropped
            // the transport. Join only to wait for the handler's resources.
            let _ = handler.future.await;
        }
        // Drop still owns cleanup if a supervisor aborts this future.
    }
    fn transport(&mut self) -> Result<&mut Transport<T>, Error> {
        self.transport.as_mut().ok_or(Error::Closed)
    }
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        self.signals.register(cx);
        if !self.started {
            self.started = true;
            emit(&mut self.options.observer, Event::Connected);
        }
        // Check shutdown, idle timers and handlers on entry and before sleep.
        // Call cancellation also runs between writes. Registered signals skip
        // polling until their shared waker fires.
        let mut signals = true;
        for _ in 0..64 {
            if let Err(e) = self.tick(cx, signals) {
                return Poll::Ready(Err(e));
            }
            let mut progressed = false;
            for offset in 0..3 {
                let action = (self.turn + offset) % 3;
                // Even a Pending read can fire cancellation. Return to tick
                // to discard the unsent suffix before starting another frame.
                if offset != 0 && action != 2 && self.check_cancellation()? {
                    progressed = true;
                    break;
                }
                let result = match action {
                    0 => self.poll_command(cx),
                    1 => self.poll_write(cx),
                    _ => self.poll_read(cx),
                };
                match result {
                    Poll::Ready(Ok(())) => {
                        self.turn = (action + 1) % 3;
                        progressed = true;
                        break;
                    }
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => {}
                }
            }
            if progressed {
                signals = false;
                continue;
            }
            if signals {
                return Poll::Pending;
            }
            match self.tick(cx, true) {
                Err(e) => return Poll::Ready(Err(e)),
                Ok(false) => return Poll::Pending,
                // A signal changed call state; act on it before sleeping.
                Ok(true) => {}
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
    /// Check absolute deadlines on every turn. With `signals`, also poll
    /// shutdown and handler completion and report changes before sleeping.
    fn tick(&mut self, cx: &mut Context<'_>, signals: bool) -> Result<bool, Error> {
        let mut fired = false;
        if let Some(reason) = self.control.reason.get() {
            return Err(reason.clone());
        }
        if signals
            && self.shutdown_deadline.is_none()
            && self.draining.poll(&self.signals).is_ready()
        {
            fired = true;
            self.shutdown_deadline = Some(Timer::after(self.options.shutdown_grace)?);
            self.opens.close();
        }
        if let Some(timer) = &mut self.shutdown_deadline {
            let mut drained = self.active.is_none();
            if signals || drained {
                // Pending can mean an outstanding permit or an exhausted
                // Tokio poll budget. Only None confirms the queue is empty.
                loop {
                    match self.opens.poll_recv(cx) {
                        Poll::Ready(Some(open)) => open.reply.fail(Error::Shutdown),
                        Poll::Ready(None) => break,
                        Poll::Pending => {
                            drained = false;
                            break;
                        }
                    }
                }
            }
            // The next Invoke may still be in the reader, even between
            // frames of its metadata. Finish the rejection within grace.
            #[cfg(feature = "server")]
            if let Some(server) = &self.server {
                drained = drained
                    && server.deferred.is_none()
                    && server.metadata.is_none()
                    && !self
                        .transport
                        .as_ref()
                        .is_some_and(Transport::has_pending_input);
            }
            if drained || timer.expired(&self.signals) {
                return Err(Error::Shutdown);
            }
        }
        #[cfg(feature = "server")]
        if self.shutdown_deadline.is_none()
            && self.active.is_none()
            && let Some(server) = &mut self.server
            && let Some(idle) = &mut server.idle
            && idle.expired(&self.signals)
        {
            return Err(Error::Deadline);
        }
        #[cfg(feature = "server")]
        if let Some(server) = &mut self.server
            && let Some((_, timer)) = &mut server.deferred
            && timer.expired(&self.signals)
        {
            return Err(self.stop_reason(Error::Deadline));
        }
        #[cfg(feature = "server")]
        let Some(active) = self.active.as_mut() else {
            return Ok(fired);
        };
        #[cfg(feature = "server")]
        if signals
            && let Some(handler) = &mut active.handler
            && let Poll::Ready(result) = handler.poll(&self.signals)
        {
            fired = true;
            active.handler = None;
            if let Call::Stream(stream) = &mut active.call {
                stream.commands.close();
            }
            let terminal = active.state.terminal.get().is_some();
            if result
                .as_ref()
                .is_err_and(|error| error.is_panic() || !terminal)
            {
                // Include any queued output ahead of the panic status.
                active.fatal_deadline = Some(Timer::after(self.options.shutdown_grace)?);
            }
            if !terminal {
                let (kind, status) = match result {
                    Ok(Ok(())) => (Kind::CloseSend, None),
                    Ok(Err(status)) => (Kind::Error, Some(status)),
                    Err(_) => (Kind::Error, Some(Status::new(0, "handler panicked"))),
                };
                let data = if let Some(mut status) = status {
                    // Validation reserves room for the code. Truncate all
                    // status messages, including the panic response.
                    status.message.truncate(self.options.max_message_size - 8);
                    status.encode()
                } else {
                    Bytes::new()
                };
                active.setup = Some((kind, data));
            }
        }
        #[cfg(feature = "server")]
        if let Some(timer) = &mut active.fatal_deadline
            && timer.expired(&self.signals)
        {
            return Err(Error::Protocol("handler panicked"));
        }
        fired |= self.check_cancellation()?;
        let Some(active) = self.active.as_mut() else {
            return Ok(fired);
        };
        let cancel = active
            .soft_cancel
            .as_ref()
            .map(|cancel| cancel.reason.clone());
        let boundary = self
            .transport
            .as_ref()
            .is_some_and(Transport::can_discard_packet);
        let cancel_pending = active
            .pending
            .as_ref()
            .is_some_and(|p| p.kind == Kind::Cancel);
        if boundary && (active.remote_stop || (cancel.is_some() && !cancel_pending)) {
            if cancel.is_none()
                && let Some(pending) = active.pending.as_mut()
            {
                pending.interrupted = true;
            }
            self.transport
                .as_mut()
                .ok_or(Error::Closed)?
                .discard_at_boundary(cancel.is_none())?;
            if let Some(reason) = cancel.as_ref()
                && let Some(pending) = active.pending.take()
            {
                active.reply(pending, Err(reason.clone()));
            }
            if cancel.is_some() {
                let packet = active.packet(Kind::Cancel, Bytes::new())?;
                self.transport
                    .as_mut()
                    .ok_or(Error::Closed)?
                    .start(packet)?;
                active.pending = Some(Pending {
                    kind: Kind::Cancel,
                    interrupted: false,
                    reply: None,
                });
                active.state.send_closed.store(true, Ordering::Release);
                active.remote_stop = false;
            }
        }
        if active.state.terminal.get().is_some()
            && active.pending.is_none()
            && !matches!(&active.call, Call::Stream(stream) if stream.inbound.is_some())
        {
            #[cfg(feature = "server")]
            if active.fatal_deadline.is_some() {
                return Err(Error::Protocol("handler panicked"));
            }
            if !active.state.finished.is_set() {
                active.state.mark_finished();
            }
            // A handler may await stream completion during cleanup. Publish
            // it after I/O finishes, but keep the handler's slot until return.
            #[cfg(feature = "server")]
            if active.handler.is_some() {
                return Ok(fired);
            }
            if let Some(done) = self.active.take() {
                done.finish(&mut self.options.observer);
            }
            #[cfg(feature = "server")]
            if let Some(server) = &mut self.server {
                server.idle = self
                    .options
                    .inactivity_timeout
                    .map(Timer::after)
                    .transpose()?;
            }
            cx.waker().wake_by_ref();
        }
        Ok(fired)
    }
    // A transport or observer can cancel synchronously. Check between ready
    // writes and again before acknowledging a flush, including Invoke.
    fn check_cancellation(&mut self) -> Result<bool, Error> {
        let Some(active) = self.active.as_mut() else {
            return Ok(false);
        };
        if let Some(cancel) = active
            .soft_cancel
            .take_if(|cancel| cancel.deadline.expired(&self.signals))
        {
            active.report_cancel(&mut self.options.observer, CancelOutcome::TimedOut);
            return Err(self.stop_reason(cancel.reason));
        }
        if active.soft_cancel.is_none()
            && (active.state.terminal.get().is_none() || active.pending.is_some())
        {
            // Timing out an open can drop a stream waiting in its reply
            // channel. Check expiry before treating that drop as abandonment.
            let reason = if active
                .cancel
                .as_mut()
                .is_some_and(|cancel| cancel.poll(&self.signals).is_ready())
            {
                Some(Error::Cancelled)
            } else if active
                .deadline
                .as_mut()
                .is_some_and(|timer| timer.expired(&self.signals))
            {
                Some(Error::Deadline)
            } else if active.abandoned.poll(&self.signals).is_ready() {
                Some(Error::Cancelled)
            } else {
                None
            };
            if let Some(reason) = reason {
                if !self.options.soft_cancel
                    || !active.invoked
                    || active.state.terminal.get().is_some()
                    || (active.pending.is_some() && self.options.soft_cancel_grace.is_zero())
                {
                    if self.options.soft_cancel {
                        active.report_cancel(
                            &mut self.options.observer,
                            if !active.invoked {
                                CancelOutcome::BeforeInvoke
                            } else {
                                CancelOutcome::Busy
                            },
                        );
                    }
                    return Err(self.stop_reason(reason));
                }
                let grace = if self.options.soft_cancel_grace.is_zero() {
                    self.options.cancel_write_timeout
                } else {
                    self.options.soft_cancel_grace
                };
                let mut timer = Timer::after(grace)?;
                let _ = timer.poll(&self.signals); // Register even if the first Cancel write never wakes.
                // Grace lets the writer reach a frame boundary. It must not
                // let a later message or half-close decide the call result.
                active.terminate(Err(reason.clone()));
                // Grace can finish a partial CloseSend or fail with another
                // error. Neither changes why we stopped the request.
                if let Call::Unary(unary) = &mut active.call
                    && !unary.request_flushed
                {
                    unary.send_error.get_or_insert(reason.clone());
                }
                active.soft_cancel = Some(SoftCancel {
                    reason,
                    deadline: timer,
                });
                active.setup = None;
                active.invoke = None;
                return Ok(true);
            }
        }
        Ok(false)
    }
    fn is_server(&self) -> bool {
        #[cfg(feature = "server")]
        {
            self.server.is_some()
        }
        #[cfg(not(feature = "server"))]
        {
            false
        }
    }
    // Give a prompt peer terminal packet a chance to make Close a
    // no-op. Bound read steps so a busy peer cannot starve the writer.
    fn read_before_close(&mut self, cx: &mut Context<'_>) -> Result<(), Error> {
        for _ in 0..64 {
            let read = self.poll_read(cx)?;
            if self.check_cancellation()?
                || read.is_pending()
                || self
                    .active
                    .as_ref()
                    .is_none_or(|a| a.state.terminal.get().is_some())
            {
                break;
            }
        }
        Ok(())
    }
    fn poll_command(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        if self.active.is_none() {
            if self.is_server() || self.shutdown_deadline.is_some() {
                // tick owns the closed queue until all opens are rejected.
                return Poll::Pending;
            }
            let open = match self.opens.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(Err(Error::Closed)),
                Poll::Ready(Some(open)) => open,
            };
            if open.reply.is_closed() || open.state.cancel.is_set() {
                return Poll::Ready(Ok(()));
            }
            if self.control.draining.is_cancelled() {
                open.reply.fail(Error::Shutdown);
                return Poll::Ready(Ok(()));
            }
            if open.options.cancellation.is_cancelled() {
                open.reply.fail(Error::Cancelled);
                return Poll::Ready(Ok(()));
            }
            if open.options.deadline.is_some_and(|d| d <= Instant::now()) {
                open.reply.fail(Error::Deadline);
                return Poll::Ready(Ok(()));
            }
            let metadata = match metadata::encode_bounded(
                &open.options.metadata,
                self.options.max_message_size,
            ) {
                Ok(metadata) => metadata,
                Err(error) => {
                    open.reply.fail(error);
                    return Poll::Ready(Ok(()));
                }
            };
            if matches!(open.reply, Reply::Unary { .. }) && !open.state.claim_unary() {
                return Poll::Ready(Ok(()));
            }
            self.last_stream = self
                .last_stream
                .checked_add(1)
                .ok_or(Error::Protocol("stream ID exhausted"))?;
            let (call, opened) = match open.reply {
                Reply::Stream(reply) => {
                    let (io, stream) = StreamIo::new(self, &open.state, Role::Client)?;
                    (Call::Stream(io), Opened::Stream(reply, stream))
                }
                Reply::Unary { invoked, unary } => (Call::Unary(unary), Opened::Unary(invoked)),
            };
            let mut active = Active::new(
                self,
                self.last_stream,
                open.state,
                &open.path,
                Role::Client,
                call,
            )?;
            let (setup, invoke) = if metadata.is_empty() {
                (Some((Kind::Invoke, open.path)), None)
            } else {
                (Some((Kind::InvokeMetadata, metadata)), Some(open.path))
            };
            active.opened = Some(opened);
            active.setup = setup;
            active.invoke = invoke;
            active.cancel = Some(Signal::new(Box::pin(
                open.options.cancellation.0.cancelled_owned(),
            )));
            active.deadline = open
                .options
                .deadline
                .map(|d| Signal::new(Box::pin(tokio::time::sleep_until(d))));
            self.active = Some(active);

            return Poll::Ready(Ok(()));
        }
        let active = self.active.as_mut().ok_or(Error::Closed)?;
        if active.pending.is_some()
            || active.soft_cancel.is_some()
            || active.state.terminal.get().is_some()
        {
            return Poll::Pending;
        }
        // Handler completion closes command input, but accepted commands retain
        // their FIFO position ahead of its automatic terminal packet.
        let queued = if active
            .setup
            .as_ref()
            .is_some_and(|(kind, _)| matches!(kind, Kind::CloseSend | Kind::Error))
            && let Call::Stream(stream) = &mut active.call
        {
            std::task::ready!(stream.commands.poll_recv(cx))
        } else {
            None
        };
        if queued.is_none()
            && let Some((kind, data)) = active.setup.take()
        {
            if matches!(kind, Kind::CloseSend | Kind::Error)
                && active.transition(StreamEvent::Local(kind), &data)? == Effect::Ignore
            {
                return Poll::Ready(Ok(()));
            }
            let packet = active.packet(kind, data)?;
            active.pending = Some(Pending {
                kind,
                interrupted: false,
                reply: None,
            });
            self.transport()?.start(packet)?;
            return Poll::Ready(Ok(()));
        }
        let (kind, data, reply) = if let Some(command) = queued {
            (command.kind, command.data, Some(command.reply))
        } else {
            match &mut active.call {
                Call::Unary(unary) => match unary.next(cx) {
                    Some((kind, data)) => (kind, data, None),
                    None => return Poll::Pending,
                },
                Call::Stream(stream) => match std::task::ready!(stream.commands.poll_recv(cx)) {
                    Some(c) => (c.kind, c.data, Some(c.reply)),
                    None => return Poll::Pending,
                },
            }
        };
        let answer = |reply: Option<oneshot::Sender<Result<(), Error>>>, result| {
            if let Some(reply) = reply {
                let _ = reply.send(result);
            }
        };
        if kind == Kind::Close
            && let Err(error) = self.read_before_close(cx)
        {
            // Keep the dequeued command until teardown drops the transport.
            // Dropping its reply here would look like a terminal no-op.
            if let Some(active) = &mut self.active {
                active.pending = Some(Pending {
                    kind,
                    interrupted: false,
                    reply,
                });
            }
            return Poll::Ready(Err(error));
        }
        let Some(active) = self.active.as_mut() else {
            answer(reply, Ok(()));
            return Poll::Ready(Ok(()));
        };
        if active.state.terminal.get().is_some() {
            answer(reply, Ok(()));
            return Poll::Ready(Ok(()));
        }
        match active.transition(StreamEvent::Local(kind), &data)? {
            Effect::SendClosed => {
                if let Call::Unary(unary) = &mut active.call {
                    unary.record(kind, Err(Error::SendClosed));
                }
                answer(reply, Err(Error::SendClosed));
                return Poll::Ready(Ok(()));
            }
            Effect::Ignore => {
                answer(reply, Ok(()));
                return Poll::Ready(Ok(()));
            }
            _ => {}
        }
        let packet = active.packet(kind, data)?;
        active.pending = Some(Pending {
            kind,
            interrupted: false,
            reply,
        });
        self.transport()?.start(packet)?;
        Poll::Ready(Ok(()))
    }
    fn poll_write(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        match self.transport()?.poll_write(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Ok(WriteProgress::Progress(bytes))) => {
                emit(&mut self.options.observer, Event::Written { bytes });
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Ok(WriteProgress::Flushed)) => {
                self.check_cancellation()?;
                let active = self
                    .active
                    .as_mut()
                    .ok_or(Error::Protocol("write without active stream"))?;
                if let Some(pending) = active.pending.take() {
                    let result = active.send_result(pending.interrupted, None);
                    match pending.kind {
                        Kind::Cancel => {
                            active.report_cancel(&mut self.options.observer, CancelOutcome::Clean);
                            active.soft_cancel = None;
                        }
                        Kind::InvokeMetadata => {
                            active.setup = active.invoke.take().map(|path| (Kind::Invoke, path));
                        }
                        Kind::Invoke => {
                            active.invoked = true;
                            if let Some(opened) = active.opened.take() {
                                opened.complete(
                                    result.map_err(|error| active.state.request_error(error)),
                                );
                            }
                            return Poll::Ready(Ok(()));
                        }
                        _ => {}
                    }
                    active.reply(pending, result);
                }
                Poll::Ready(Ok(()))
            }
        }
    }
    fn poll_read(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        // Once the last client call ends, EOF must not interrupt rejection
        // of queued opens. Servers still need to read buffered invocations.
        if self.shutdown_deadline.is_some() && self.active.is_none() && !self.is_server() {
            return Poll::Pending;
        }
        #[cfg(feature = "server")]
        if let Some(server) = &mut self.server
            && server.deferred.is_some()
        {
            if self.active.is_some() {
                return Poll::Pending;
            }
            if let Some((packet, _)) = server.deferred.take() {
                return Poll::Ready(self.accept(packet));
            }
        }

        if let Some(active) = self.active.as_mut()
            && let Call::Stream(stream) = &mut active.call
            && stream.inbound.is_some()
        {
            let Some(sender) = stream.messages.as_mut() else {
                stream.inbound = None;
                return Poll::Ready(Ok(()));
            };
            match sender.poll_reserve(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(_)) => {
                    stream.inbound = None;
                    stream.messages = None;
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Ok(())) => {}
            }
            if let Some(message) = stream.inbound.take()
                && sender.send_item(message).is_err()
            {
                stream.messages = None;
            }
            return Poll::Ready(Ok(()));
        }
        match self.transport()?.poll_read(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Ok(ReadProgress::Eof)) => Poll::Ready(Err(Error::Closed)),
            Poll::Ready(Ok(ReadProgress::Progress(bytes))) => {
                if bytes != 0 {
                    emit(&mut self.options.observer, Event::Read { bytes });
                }
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Ok(ReadProgress::Packet(packet))) => Poll::Ready(self.handle(packet)),
        }
    }
    fn handle(&mut self, packet: Packet) -> Result<(), Error> {
        match packet.id.stream.cmp(&self.last_stream) {
            std::cmp::Ordering::Less => return Ok(()),
            std::cmp::Ordering::Greater => {
                #[cfg(feature = "server")]
                if let Some(server) = &mut self.server {
                    if let Some(active) = &mut self.active {
                        active.terminate(Err(Error::Cancelled));
                        active.remote_stop = true;
                        // This packet blocks further reads, including EOF.
                        // Bound the old call's remaining I/O and cleanup.
                        let timer = Timer::after(self.options.shutdown_grace)?;
                        server.deferred = Some((packet, timer));
                        return Ok(());
                    }
                    return self.accept(packet);
                }
                return Err(Error::Protocol(if self.active.is_some() {
                    "unexpected stream ID"
                } else {
                    "packet for unopened stream"
                }));
            }
            std::cmp::Ordering::Equal => {}
        }
        let Some(active) = self.active.as_mut() else {
            return Ok(());
        };
        // Reserving an ID does not make it visible to the peer. A reply
        // is possible once the last Invoke byte leaves, even during flush.
        if !active.invoked
            && !(active
                .pending
                .as_ref()
                .is_some_and(|p| p.kind == Kind::Invoke)
                && self.transport.as_ref().is_some_and(Transport::is_flushing))
        {
            return Err(Error::Protocol("reply before Invoke"));
        }
        #[cfg(feature = "stats")]
        if let Some(stats) = self
            .transport
            .as_ref()
            .and_then(|transport| transport.stats.as_ref())
        {
            stats.add_read(packet.data.len() as u64);
        }
        if active.transition(
            StreamEvent::Remote {
                kind: packet.kind,
                control: packet.control,
            },
            &packet.data,
        )? == Effect::Deliver
        {
            match &mut active.call {
                // Go's Invoke keeps the first response and ignores the rest.
                Call::Unary(unary) => {
                    if let Some(reply) = unary.response.take() {
                        let _ = reply.send(Ok(packet.data));
                    }
                }
                Call::Stream(stream) => stream.inbound = Some(packet.data),
            }
        }
        Ok(())
    }
    #[cfg(feature = "server")]
    fn accept(&mut self, packet: Packet) -> Result<(), Error> {
        let server = self.server.as_mut().ok_or(Error::Closed)?;
        match packet.kind {
            Kind::InvokeMetadata => {
                server.metadata = Some((
                    packet.id.stream,
                    metadata::decode_invocation(&packet.data, self.options.max_message_size)?,
                ));
                return Ok(());
            }
            Kind::Invoke => {}
            _ => return Err(Error::Protocol("expected invoke")),
        }
        // The last read may have crossed the deadline since tick.
        if self.shutdown_deadline.is_none()
            && let Some(idle) = &mut server.idle
            && idle.expired(&self.signals)
        {
            return Err(Error::Deadline);
        }
        let metadata = server
            .metadata
            .take()
            .filter(|(id, _)| *id == packet.id.stream)
            .map(|(_, m)| m)
            .unwrap_or_default();
        let mux = server.mux.clone();
        server.idle = None;
        let cancellation = crate::Cancellation::new();
        let state = CallState::new(cancellation.clone());
        let ctx = crate::server::Ctx {
            metadata,
            cancellation,
        };
        // Calling the user's factory is inside the task, so synchronous panics
        // are handled by the same JoinHandle policy as async handler panics.
        let path = packet.data;
        let (io, stream) = StreamIo::new(self, &state, Role::Server)?;
        let mut active = Active::new(
            self,
            packet.id.stream,
            state,
            &path,
            Role::Server,
            Call::Stream(io),
        )?;
        let draining = self.control.draining.is_cancelled();
        let status_limit = self.options.max_message_size - 8;
        let handler = tokio::spawn(async move {
            if draining {
                Err(Status::new(0, "server shutting down"))
            } else {
                mux.call(&path, ctx, stream, status_limit).await
            }
        });
        self.last_stream = packet.id.stream;
        active.handler = Some(Signal::new(handler));
        self.active = Some(active);

        Ok(())
    }
}
impl<T> Drop for Driver<T> {
    fn drop(&mut self) {
        let reason = self.control.reason.get_or_init(|| Error::Closed).clone();
        // A supervisor can drop run() before its asynchronous cleanup. End
        // transport ownership before waking finish/command waiters or returning
        // the call's pool permit, just as the normal run() cleanup does.
        drop(self.transport.take());
        if let Some(mut active) = self.active.take() {
            if active.soft_cancel.is_some() {
                active.report_cancel(&mut self.options.observer, CancelOutcome::Failed);
            }
            #[cfg(feature = "server")]
            if let Some(handler) = active.handler.take() {
                handler.future.abort();
            }
            // Reply before publishing finish: a command waiter woken by finish
            // reads an empty reply channel as a call that ended without it.
            let finishing = !active.state.finished.is_set();
            if finishing {
                active.state.terminate(Err(reason.clone()));
            }
            if let Some(opened) = active.opened.take() {
                opened.complete(Err(active.state.request_error(reason.clone())));
            }
            if let Some(pending) = active.pending.take() {
                let result = active.send_result(pending.interrupted, Some(&reason));
                active.reply(pending, result);
            }
            if finishing {
                active.state.mark_finished();
            }
            active.finish(&mut self.options.observer);
        }
        self.reject_queued(reason.clone());
        if self.started {
            emit(
                &mut self.options.observer,
                Event::Disconnected { reason: &reason },
            );
        }
        self.control.finished.cancel();
    }
}
