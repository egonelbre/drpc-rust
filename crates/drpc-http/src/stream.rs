//! Bounded output for HTTP server-streaming handlers.
use crate::{
    body::Data,
    protocol::Protocol,
    service::{Cancel, ResponseLimit, RpcError, grpc_trailer_data},
};
use bytes::Bytes;
use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::sync::mpsc;

pub(crate) type HandlerFuture = Pin<Box<dyn Future<Output = Result<(), RpcError>> + Send>>;

/// An owned response sender with one queued message of capacity. A pending send
/// applies backpressure; cancelling it before completion does not enqueue its
/// message. Dropping the response body closes the queue. This sender is not Clone.
///
/// Twirp buffers only the first message. A second send returns an `EOF` RPC error,
/// matching Go; grpc-web emits each message as a separate frame.
pub struct Sender {
    sender: mpsc::Sender<Bytes>,
    protocol: Protocol,
    limit: ResponseLimit,
    sent: bool,
    encoding_error: Option<RpcError>,
}
impl Sender {
    pub(crate) fn channel(
        protocol: Protocol,
        limit: ResponseLimit,
    ) -> (Self, mpsc::Receiver<Bytes>) {
        let (sender, receiver) = mpsc::channel(1);
        (
            Self {
                sender,
                protocol,
                limit,
                sent: false,
                encoding_error: None,
            },
            receiver,
        )
    }
    /// The size bound applied to each encoded message.
    #[must_use]
    pub fn response_limit(&self) -> ResponseLimit {
        self.limit
    }
    /// Queue one already-encoded response message. Encodings live at the service
    /// edge. Size limits are checked before waiting or transferring ownership.
    pub async fn send(&mut self, message: Bytes) -> Result<(), RpcError> {
        self.send_with(|| Ok(message)).await
    }
    /// Encode and queue one response. Twirp checks for a previous send before
    /// invoking the encoder, matching Go's EOF precedence. A Twirp encoding
    /// failure is retained and returned on later sends without encoding again.
    /// Size rejections allow a smaller retry. Dropping a pending future
    /// does not enqueue its message, though the encoder may already have run.
    pub async fn send_with(
        &mut self,
        encode: impl FnOnce() -> Result<Bytes, RpcError>,
    ) -> Result<(), RpcError> {
        if let Some(error) = &self.encoding_error {
            return Err(error.clone());
        }
        if matches!(self.protocol, Protocol::Twirp(_)) && self.sent {
            return Err(RpcError::new(0, "EOF"));
        }
        let message = encode().inspect_err(|error| {
            if matches!(self.protocol, Protocol::Twirp(_)) && !error.size_limit {
                self.encoding_error = Some(error.clone());
            }
        })?;
        self.limit.check(message.len())?;
        self.sender
            .send(message)
            .await
            .map_err(|_| RpcError::new(0, "HTTP response body closed"))?;
        self.sent = true;
        Ok(())
    }
}

enum Phase {
    Running(HandlerFuture),
    Draining(Result<(), RpcError>),
    Done,
}

pub(crate) struct StreamBody {
    phase: Phase,
    receiver: mpsc::Receiver<Bytes>,
    cancel: Cancel,
    text: bool,
    error_limit: usize,
}

impl StreamBody {
    pub(crate) fn new(
        handler: HandlerFuture,
        receiver: mpsc::Receiver<Bytes>,
        cancel: Cancel,
        text: bool,
        error_limit: usize,
    ) -> Self {
        Self {
            phase: Phase::Running(handler),
            receiver,
            cancel,
            text,
            error_limit,
        }
    }

    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<Data>>> {
        // One handler poll and one receive per call. A full queue parks send,
        // then receiving one message wakes that handler for the next body poll.
        if let Phase::Running(handler) = &mut self.phase
            && let Poll::Ready(result) = handler.as_mut().poll(cx)
        {
            self.phase = Phase::Draining(result);
            self.receiver.close();
            self.cancel.0.cancel();
        }
        // Once the handler returns, drain only accepted messages. A pending
        // send in another task may retain a permit indefinitely, even after
        // close, and poll_recv would wait for that permit before returning EOF.
        match &self.phase {
            Phase::Running(_) => match std::task::ready!(self.receiver.poll_recv(cx)) {
                Some(bytes) => Poll::Ready(Some(Data::framed(bytes, 0, self.text))),
                // The handler may drop its sender before returning a status.
                None => Poll::Pending,
            },
            Phase::Draining(result) => {
                if let Ok(bytes) = self.receiver.try_recv() {
                    return Poll::Ready(Some(Data::framed(bytes, 0, self.text)));
                }
                let trailer = grpc_trailer_data(result.as_ref().err(), self.error_limit, self.text);
                self.phase = Phase::Done;
                Poll::Ready(Some(trailer))
            }
            Phase::Done => Poll::Ready(None),
        }
    }
}
