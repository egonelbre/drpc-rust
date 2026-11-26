use crate::{
    Error, Status,
    connection::{CallState, Command, ConnectionOptions, Control, Open, Owner, RawStream},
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
    sync::{Arc, Weak, atomic::Ordering},
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{mpsc, oneshot},
    time::{Instant, Sleep},
};
use tokio_util::sync::{PollSender, WaitForCancellationFutureOwned};

type CancelWait = Pin<Box<WaitForCancellationFutureOwned>>;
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
    idle: Option<Pin<Box<Sleep>>>,
    deferred: Option<Packet>,
}
struct Active {
    id: u64,
    observed_start: Option<Instant>,
    next_message: u64,
    state: Arc<CallState>,
    commands: mpsc::Receiver<Command>,
    messages: Option<PollSender<Bytes>>,
    inbound: Option<Bytes>,
    opened: Option<(oneshot::Sender<Result<RawStream, Error>>, RawStream)>,
    setup: Option<(Kind, Bytes)>,
    invoke: Option<Bytes>,
    invoked: bool,
    pending: Option<Pending>,
    local_send_closed: bool,
    recv_closed: bool,
    remote_stop: bool,
    abandoned: CancelWait,
    cancel: CancelWait,
    deadline: Option<Pin<Box<Sleep>>>,
    cancel_deadline: Option<Pin<Box<Sleep>>>,
    cancel_reason: Option<Error>,
    cancel_reported: bool,
    #[cfg(feature = "server")]
    handler: Option<tokio::task::JoinHandle<Result<(), Status>>>,
    #[cfg(feature = "server")]
    fatal: bool,
}
impl Active {
    fn report_finish(&self, observer: &mut Option<Arc<dyn Observer>>) {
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

    fn report_cancel(&mut self, observer: &mut Option<Arc<dyn Observer>>, outcome: CancelOutcome) {
        if !self.cancel_reported {
            self.cancel_reported = true;
            emit(
                observer,
                Event::SoftCancelled {
                    stream: self.id,
                    outcome,
                },
            );
        }
    }

    fn end_receive(&mut self, result: Result<(), Error>) {
        let _ = self.state.receive_end.set(result);
        self.messages = None;
        self.inbound = None;
    }
    fn terminate(&mut self, result: Result<(), Error>) {
        if self.state.terminal.get().is_none() {
            self.state.terminate(result.clone());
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
            _ => return Err(Error::Protocol("invalid packet transition effect")),
        }
        Ok(effect)
    }
    fn send_result(&self, interrupted: bool, failure: Option<&Error>) -> Result<(), Error> {
        match self.decision(StreamEvent::SendResult {
            failed: failure.is_some(),
            interrupted,
            remote_cancelled: self.remote_stop
                && matches!(self.state.terminal.get(), Some(Err(Error::Cancelled))),
        }) {
            Effect::SendComplete => Ok(()),
            Effect::SendCancelled => Err(Error::Cancelled),
            Effect::SendInterrupted => Err(self.state.send_error()),
            Effect::SendFailed => Err(failure.cloned().unwrap_or(Error::Closed)),
            _ => Err(Error::Protocol("invalid send completion decision")),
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
    draining: CancelWait,
    shutdown_deadline: Option<Pin<Box<Sleep>>>,
    #[cfg(feature = "server")]
    server: Option<Server>,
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
        let draining = Box::pin(control.draining.clone().cancelled_owned());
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
        // Reject invalid policy before allocating an inactivity timer.
        let idle = driver
            .options
            .inactivity_timeout
            .map(|d| Box::pin(tokio::time::sleep(d)));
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
        let reason = result.err().unwrap_or(Error::Closed);
        let _ = self.control.reason.set(reason);
        // Idle, orderly closure gives wrappers such as TLS a chance to send
        // close_notify. Do not extend an existing shutdown deadline, and never
        // flush a failed or cancelled active stream through this path.
        if self.active.is_none()
            && matches!(
                self.control.reason.get(),
                Some(Error::Closed | Error::Shutdown)
            )
            && let Some(transport) = &mut self.transport
        {
            let deadline = self.shutdown_deadline.as_ref().map_or_else(
                || Instant::now() + self.options.shutdown_grace,
                |timer| timer.deadline(),
            );
            let _ =
                tokio::time::timeout_at(deadline, poll_fn(|cx| transport.poll_shutdown(cx))).await;
        }
        drop(self.transport.take());
        #[cfg(feature = "server")]
        if let Some(active) = &mut self.active
            && let Some(handler) = active.handler.take()
        {
            handler.abort();
            let _ = handler.await;
        }
        // Drop still owns cleanup if a supervisor aborts this future.
    }
    fn transport(&mut self) -> Result<&mut Transport<T>, Error> {
        self.transport.as_mut().ok_or(Error::Closed)
    }
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        if !self.started {
            self.started = true;
            emit(&mut self.options.observer, Event::Connected);
        }
        for _ in 0..64 {
            if let Err(e) = self.tick(cx) {
                return Poll::Ready(Err(e));
            }
            let mut progressed = false;
            for offset in 0..3 {
                let action = (self.turn + offset) % 3;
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
            if !progressed {
                return Poll::Pending;
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
    fn tick(&mut self, cx: &mut Context<'_>) -> Result<(), Error> {
        let reason = self.control.reason.get();
        let draining = self.shutdown_deadline.is_some();
        match transition::transition(
            transition::State::default(),
            StreamEvent::Supervise {
                stopped: reason.is_some(),
                draining,
                requested: reason.is_none()
                    && !draining
                    && self.draining.as_mut().poll(cx).is_ready(),
            },
        ) {
            Effect::StopExisting => return Err(reason.cloned().unwrap_or(Error::Closed)),
            Effect::StartDrain => {
                self.shutdown_deadline =
                    Some(Box::pin(tokio::time::sleep(self.options.shutdown_grace)));
                self.opens.close();
                while let Ok(open) = self.opens.try_recv() {
                    let _ = open.reply.send(Err(Error::Shutdown));
                }
            }
            Effect::Ignore => {}
            _ => return Err(Error::Protocol("invalid supervisor decision")),
        }
        if let Some(timer) = &mut self.shutdown_deadline {
            let active = self.active.is_some();
            // Preserve lazy polling: an idle drain needs no timer registration.
            let expired = active && timer.as_mut().poll(cx).is_ready();
            if transition::transition(
                transition::State::default(),
                StreamEvent::DrainTimer { active, expired },
            ) == Effect::StopShutdown
            {
                return Err(Error::Shutdown);
            }
        }
        #[cfg(feature = "server")]
        if let Some(server) = &mut self.server
            && let Some(idle) = &mut server.idle
        {
            let active = self.active.is_some();
            let expired = !active && idle.as_mut().poll(cx).is_ready();
            if transition::transition(
                transition::State::default(),
                StreamEvent::IdleTimer { active, expired },
            ) == Effect::StopIdle
            {
                return Err(Error::Deadline);
            }
        }
        let Some(active) = self.active.as_mut() else {
            return Ok(());
        };
        #[cfg(feature = "server")]
        if let Some(handler) = &mut active.handler {
            if active.state.terminal.get().is_some() {
                handler.abort();
            }
            if let Poll::Ready(result) = Pin::new(handler).poll(cx) {
                active.handler = None;
                active.commands.close();
                use transition::HandlerResult;
                let outcome = match &result {
                    Ok(Ok(())) => HandlerResult::Success,
                    Ok(Err(_)) => HandlerResult::Error,
                    Err(error) if error.is_panic() => HandlerResult::Panicked,
                    Err(_) => HandlerResult::Aborted,
                };
                let Effect::Handler { send, fatal } =
                    active.decision(StreamEvent::Handler(outcome))
                else {
                    return Err(Error::Protocol("invalid handler completion decision"));
                };
                active.fatal |= fatal;
                if let Some(kind) = send {
                    let data = match result {
                        Ok(Ok(())) => Bytes::new(),
                        Ok(Err(status)) => {
                            if status
                                .message
                                .len()
                                .checked_add(8)
                                .is_none_or(|len| len > self.options.max_message_size)
                            {
                                return Err(Error::Configuration("handler status limit exceeded"));
                            }
                            status.encode()
                        }
                        Err(_) => Status::new(0, "handler panicked").encode(),
                    };
                    if data.len() > self.options.max_message_size {
                        return Err(Error::Configuration("handler status limit exceeded"));
                    }
                    active.setup = Some((kind, data));
                }
            }
        }
        let expired = active
            .cancel_deadline
            .as_mut()
            .is_some_and(|timer| timer.as_mut().poll(cx).is_ready());
        if active.decision(StreamEvent::CancelTimer { expired }) == Effect::CancelTimedOut {
            active.report_cancel(&mut self.options.observer, CancelOutcome::TimedOut);
            return Err(active.cancel_reason.clone().unwrap_or(Error::Cancelled));
        }
        if active.cancel_reason.is_none()
            && (active.state.terminal.get().is_none() || active.pending.is_some())
        {
            let reason = if active.abandoned.as_mut().poll(cx).is_ready()
                || active.cancel.as_mut().poll(cx).is_ready()
            {
                Some(Error::Cancelled)
            } else if active
                .deadline
                .as_mut()
                .is_some_and(|d| d.as_mut().poll(cx).is_ready())
            {
                Some(Error::Deadline)
            } else {
                None
            };
            if let Some(reason) = reason {
                let decision = active.decision(StreamEvent::Cancel {
                    invoked: active.invoked,
                    pending: active.pending.is_some(),
                    soft: self.options.soft_cancel,
                    grace: !self.options.soft_cancel_grace.is_zero(),
                });
                match decision {
                    Effect::CancelBeforeInvoke | Effect::CancelTerminal | Effect::HardCancel => {
                        if decision != Effect::HardCancel {
                            active.report_cancel(
                                &mut self.options.observer,
                                if decision == Effect::CancelBeforeInvoke {
                                    CancelOutcome::BeforeInvoke
                                } else {
                                    CancelOutcome::Busy
                                },
                            );
                        }
                        return Err(if self.shutdown_deadline.is_some() {
                            Error::Shutdown
                        } else {
                            reason
                        });
                    }
                    Effect::CancelBusy => {
                        active.report_cancel(&mut self.options.observer, CancelOutcome::Busy);
                        return Err(reason);
                    }
                    Effect::SoftCancel => {}
                    _ => return Err(Error::Protocol("invalid cancellation decision")),
                }
                let grace = if self.options.soft_cancel_grace.is_zero() {
                    self.options.cancel_write_timeout
                } else {
                    self.options.soft_cancel_grace
                };
                let mut timer = Box::pin(tokio::time::sleep(grace));
                let _ = timer.as_mut().poll(cx); // Register even if the first Cancel write never wakes.
                active.cancel_deadline = Some(timer);
                active.cancel_reason = Some(reason);
                active.setup = None;
                active.invoke = None;
            }
        }
        let cancel = active.cancel_reason.clone();
        let boundary = self
            .transport
            .as_ref()
            .is_some_and(Transport::can_discard_packet);
        let progress = active.decision(StreamEvent::Progress {
            boundary,
            remote_stop: active.remote_stop,
            cancelling: cancel.is_some(),
            cancel_pending: active
                .pending
                .as_ref()
                .is_some_and(|p| p.kind == Kind::Cancel),
        });
        if matches!(progress, Effect::DiscardRemote | Effect::WriteCancel) {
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
                && let Some(reply) = pending.reply
            {
                let _ = reply.send(Err(reason.clone()));
            }
            if let Some(reason) = cancel {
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
                active.terminate(Err(reason));
                active.remote_stop = false;
            }
        }
        let finish = active.decision(StreamEvent::Finish {
            pending: active.pending.is_some(),
            inbound: active.inbound.is_some(),
            #[cfg(feature = "server")]
            handler: active.handler.is_some(),
            #[cfg(not(feature = "server"))]
            handler: false,
            #[cfg(feature = "server")]
            fatal: active.fatal,
            #[cfg(not(feature = "server"))]
            fatal: false,
        });
        if let Effect::Protocol(message) = finish {
            return Err(Error::Protocol(message));
        }
        if finish == Effect::Finish {
            active.report_finish(&mut self.options.observer);
            active.state.mark_finished();
            self.active = None;
            #[cfg(feature = "server")]
            if let Some(server) = &mut self.server {
                server.idle = self
                    .options
                    .inactivity_timeout
                    .map(|d| Box::pin(tokio::time::sleep(d)));
            }
            cx.waker().wake_by_ref();
        }
        Ok(())
    }
    fn poll_command(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        if self.active.is_none() {
            #[cfg(feature = "server")]
            if self.server.is_some() {
                return Poll::Pending;
            }
            if self.shutdown_deadline.is_some() {
                return Poll::Ready(Err(Error::Shutdown));
            }
            let open = match self.opens.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(Err(Error::Closed)),
                Poll::Ready(Some(open)) => open,
            };
            match transition::transition(
                transition::State::default(),
                StreamEvent::Admit {
                    abandoned: open.reply.is_closed() || open.state.cancel.is_cancelled(),
                    cancelled: open.options.cancellation.is_cancelled(),
                    expired: open.options.deadline.is_some_and(|d| d <= Instant::now()),
                },
            ) {
                Effect::Ignore => return Poll::Ready(Ok(())),
                Effect::RejectCancelled => {
                    let _ = open.reply.send(Err(Error::Cancelled));
                    return Poll::Ready(Ok(()));
                }
                Effect::RejectDeadline => {
                    let _ = open.reply.send(Err(Error::Deadline));
                    return Poll::Ready(Ok(()));
                }
                Effect::Admit => {}
                _ => return Poll::Ready(Err(Error::Protocol("invalid admission decision"))),
            }
            let metadata = match metadata::encode_bounded(
                &open.options.metadata,
                self.options.max_message_size,
            ) {
                Ok(metadata) => metadata,
                Err(error) => {
                    let _ = open.reply.send(Err(error));
                    return Poll::Ready(Ok(()));
                }
            };
            self.last_stream = self
                .last_stream
                .checked_add(1)
                .ok_or(Error::Protocol("stream ID exhausted"))?;
            let (commands, receive_commands) = mpsc::channel(1);
            let (messages, receive_messages) = mpsc::channel(1);
            let stream = RawStream::new(
                open.state.clone(),
                self.owner.upgrade().ok_or(Error::Closed)?,
                commands,
                receive_messages,
                self.options.max_message_size,
                true,
            );
            let abandoned = Box::pin(open.state.cancel.clone().cancelled_owned());
            #[cfg(feature = "stats")]
            {
                self.transport.as_mut().ok_or(Error::Closed)?.stats = self
                    .options
                    .stats
                    .as_ref()
                    .map(|stats| stats.for_rpc(&open.path));
            }
            let observed_start = self.options.observer.as_ref().map(|_| Instant::now());
            emit(
                &mut self.options.observer,
                Event::CallStarted {
                    stream: self.last_stream,
                    path: &open.path,
                    role: Role::Client,
                },
            );
            let cancel = Box::pin(open.options.cancellation.0.cancelled_owned());
            let setup = if metadata.is_empty() {
                Some((Kind::Invoke, open.path.clone()))
            } else {
                Some((Kind::InvokeMetadata, metadata))
            };
            let invoke = if setup.as_ref().is_some_and(|p| p.0 == Kind::InvokeMetadata) {
                Some(open.path)
            } else {
                None
            };
            self.active = Some(Active {
                id: self.last_stream,
                observed_start,
                next_message: 0,
                state: open.state,
                commands: receive_commands,
                messages: Some(PollSender::new(messages)),
                inbound: None,
                opened: Some((open.reply, stream)),
                setup,
                invoke,
                invoked: false,
                pending: None,
                local_send_closed: false,
                recv_closed: false,
                remote_stop: false,
                abandoned,
                cancel,
                deadline: open
                    .options
                    .deadline
                    .map(|d| Box::pin(tokio::time::sleep_until(d))),
                cancel_deadline: None,
                cancel_reason: None,
                cancel_reported: false,
                #[cfg(feature = "server")]
                handler: None,
                #[cfg(feature = "server")]
                fatal: false,
            });

            return Poll::Ready(Ok(()));
        }
        let active = self.active.as_mut().ok_or(Error::Closed)?;
        if active.pending.is_some()
            || active.cancel_reason.is_some()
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
        {
            match active.commands.poll_recv(cx) {
                Poll::Ready(command) => command,
                Poll::Pending => return Poll::Pending,
            }
        } else {
            None
        };
        if queued.is_none()
            && let Some((kind, data)) = active.setup.take()
        {
            if matches!(kind, Kind::CloseSend | Kind::Error) {
                active.transition(StreamEvent::Local(kind), &data)?;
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
        let command = if let Some(command) = queued {
            command
        } else {
            match active.commands.poll_recv(cx) {
                Poll::Pending | Poll::Ready(None) => return Poll::Pending,
                Poll::Ready(Some(c)) => c,
            }
        };
        match active.transition(StreamEvent::Local(command.kind), &command.data)? {
            Effect::SendClosed => {
                let _ = command.reply.send(Err(Error::SendClosed));
                return Poll::Ready(Ok(()));
            }
            Effect::Ignore => {
                let _ = command.reply.send(Ok(()));
                return Poll::Ready(Ok(()));
            }
            _ => {}
        }
        let packet = active.packet(command.kind, command.data)?;
        active.pending = Some(Pending {
            kind: command.kind,
            interrupted: false,
            reply: Some(command.reply),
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
                let active = self
                    .active
                    .as_mut()
                    .ok_or(Error::Protocol("write without active stream"))?;
                if let Some(pending) = active.pending.take() {
                    match active.decision(StreamEvent::Flushed(pending.kind)) {
                        Effect::CancelComplete => {
                            active.report_cancel(&mut self.options.observer, CancelOutcome::Clean);
                            active.cancel_reason = None;
                            active.cancel_deadline = None;
                        }
                        Effect::MetadataReady => {
                            active.setup = active.invoke.take().map(|path| (Kind::Invoke, path));
                        }
                        Effect::InvokeReady => {
                            active.invoked = true;
                            if let Some((reply, stream)) = active.opened.take() {
                                let _ = reply.send(Ok(stream));
                            }
                        }
                        Effect::Ignore => {}
                        _ => return Poll::Ready(Err(Error::Protocol("invalid flush decision"))),
                    }
                    if let Some(reply) = pending.reply {
                        let _ = reply.send(active.send_result(pending.interrupted, None));
                    }
                }
                Poll::Ready(Ok(()))
            }
        }
    }
    fn poll_read(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        #[cfg(feature = "server")]
        if let Some(server) = &mut self.server
            && server.deferred.is_some()
        {
            if self.active.is_some() {
                return Poll::Pending;
            }
            if let Some(packet) = server.deferred.take() {
                return Poll::Ready(self.accept(packet));
            }
        }

        if let Some(active) = self.active.as_mut()
            && active.inbound.is_some()
        {
            let Some(sender) = active.messages.as_mut() else {
                active.inbound = None;
                return Poll::Ready(Ok(()));
            };
            match sender.poll_reserve(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(_)) => {
                    active.inbound = None;
                    active.messages = None;
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Ok(())) => {}
            }
            if let Some(message) = active.inbound.take()
                && sender.send_item(message).is_err()
            {
                active.messages = None;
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
        // Routing is independent of the stream's half/terminal state. When
        // active, its ID is last_stream; metadata alone does not advance it.
        let route = transition::transition(
            transition::State::default(),
            StreamEvent::Route {
                #[cfg(feature = "server")]
                server: self.server.is_some(),
                #[cfg(not(feature = "server"))]
                server: false,
                active: self.active.is_some(),
                order: packet.id.stream.cmp(&self.last_stream),
            },
        );
        match route {
            Effect::Ignore => return Ok(()),
            #[cfg(feature = "server")]
            Effect::RouteAccept => return self.accept(packet),
            #[cfg(feature = "server")]
            Effect::RouteInterrupt => {
                let active = self
                    .active
                    .as_mut()
                    .ok_or(Error::Protocol("interrupt without active stream"))?;
                active.terminate(Err(Error::Cancelled));
                active.remote_stop = true;
                self.server.as_mut().ok_or(Error::Closed)?.deferred = Some(packet);
                return Ok(());
            }
            Effect::RouteCurrent => {}
            Effect::Protocol(message) => return Err(Error::Protocol(message)),
            _ => return Err(Error::Protocol("invalid routing decision")),
        }
        let active = self
            .active
            .as_mut()
            .ok_or(Error::Protocol("packet without active stream"))?;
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
            active.inbound = Some(packet.data);
        }
        Ok(())
    }
    #[cfg(feature = "server")]
    fn accept(&mut self, packet: Packet) -> Result<(), Error> {
        let admission = transition::transition(
            transition::State::default(),
            StreamEvent::Accept {
                kind: packet.kind,
                draining: self.shutdown_deadline.is_some(),
            },
        );
        let server = self.server.as_mut().ok_or(Error::Closed)?;
        match admission {
            Effect::AcceptMetadata => {
                server.metadata = Some((
                    packet.id.stream,
                    metadata::decode(&packet.data, self.options.max_message_size)?,
                ));
                return Ok(());
            }
            Effect::AcceptInvoke | Effect::RejectInvoke => {}
            Effect::Protocol(message) => return Err(Error::Protocol(message)),
            _ => return Err(Error::Protocol("invalid server admission decision")),
        }
        let metadata = server
            .metadata
            .take()
            .filter(|(id, _)| *id == packet.id.stream)
            .map(|(_, m)| m)
            .unwrap_or_default();
        let state = CallState::new();
        let (commands, receive_commands) = mpsc::channel(1);
        let (messages, receive_messages) = mpsc::channel(1);
        let stream = RawStream::new(
            state.clone(),
            self.owner.upgrade().ok_or(Error::Closed)?,
            commands,
            receive_messages,
            self.options.max_message_size,
            false,
        );
        let ctx = crate::server::Ctx {
            metadata,
            cancellation: state.context.clone(),
        };
        // Calling the user's factory is inside the task, so synchronous panics
        // are handled by the same JoinHandle policy as async handler panics.
        let mux = server.mux.clone();
        let path = packet.data;
        #[cfg(feature = "stats")]
        {
            self.transport.as_mut().ok_or(Error::Closed)?.stats = self
                .options
                .stats
                .as_ref()
                .map(|stats| stats.for_rpc(&path));
        }
        let observed_start = self.options.observer.as_ref().map(|_| Instant::now());
        emit(
            &mut self.options.observer,
            Event::CallStarted {
                stream: packet.id.stream,
                path: &path,
                role: Role::Server,
            },
        );
        let draining = admission == Effect::RejectInvoke;
        let handler = tokio::spawn(async move {
            if draining {
                Err(Status::new(0, "server shutting down"))
            } else {
                mux.call(&path, ctx, stream).await
            }
        });
        self.last_stream = packet.id.stream;
        server.idle = None;
        let abandoned = Box::pin(state.cancel.clone().cancelled_owned());
        let cancel = Box::pin(tokio_util::sync::CancellationToken::new().cancelled_owned());
        self.active = Some(Active {
            id: packet.id.stream,
            observed_start,
            next_message: 0,
            state,
            commands: receive_commands,
            messages: Some(PollSender::new(messages)),
            inbound: None,
            opened: None,
            setup: None,
            invoke: None,
            invoked: true,
            pending: None,
            local_send_closed: false,
            recv_closed: false,
            remote_stop: false,
            abandoned,
            cancel,
            deadline: None,
            cancel_deadline: None,
            cancel_reason: None,
            cancel_reported: false,
            handler: Some(handler),
            fatal: false,
        });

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
            if active.cancel_reason.is_some() {
                active.report_cancel(&mut self.options.observer, CancelOutcome::Failed);
            }
            #[cfg(feature = "server")]
            if let Some(handler) = active.handler.take() {
                handler.abort();
            }
            active.state.finish(reason.clone());
            active.report_finish(&mut self.options.observer);
            if let Some((reply, _)) = active.opened.take() {
                let _ = reply.send(Err(reason.clone()));
            }
            if let Some(pending) = active.pending.take()
                && let Some(reply) = pending.reply
            {
                let _ = reply.send(active.send_result(pending.interrupted, Some(&reason)));
            }
        }
        self.opens.close();
        while let Ok(open) = self.opens.try_recv() {
            let _ = open.reply.send(Err(reason.clone()));
        }
        if self.started {
            emit(
                &mut self.options.observer,
                Event::Disconnected { reason: &reason },
            );
        }
        self.control.finished.cancel();
    }
}
