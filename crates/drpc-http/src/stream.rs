//! Bounded output for HTTP server-streaming handlers.
use crate::{
    body::Data,
    service::{Cancel, RpcError, grpc_trailer_data},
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
    maximum: usize,
    unary: bool,
    sent: bool,
    encoding_error: Option<RpcError>,
}
impl Sender {
    pub(crate) fn channel(maximum: usize, unary: bool) -> (Self, mpsc::Receiver<Bytes>) {
        let (sender, receiver) = mpsc::channel(1);
        (
            Self {
                sender,
                maximum: maximum.min(crate::grpc_web::MAX_MESSAGE_SIZE),
                unary,
                sent: false,
                encoding_error: None,
            },
            receiver,
        )
    }
    /// Queue one already-encoded response message. Encodings live at the service
    /// edge. Size limits are checked before waiting or transferring ownership.
    pub async fn send(&mut self, message: Bytes) -> Result<(), RpcError> {
        self.send_with(|| Ok(message)).await
    }
    /// Encode and queue one response. Twirp checks for a previous send before
    /// invoking the encoder, matching Go's EOF precedence. A Twirp encoding
    /// failure is retained and returned on later sends without encoding again.
    /// Dropping a pending
    /// future does not enqueue its message; the encoder may already have run.
    pub async fn send_with(
        &mut self,
        encode: impl FnOnce() -> Result<Bytes, RpcError>,
    ) -> Result<(), RpcError> {
        if let Some(error) = &self.encoding_error {
            return Err(error.clone());
        }
        if self.unary && self.sent {
            return Err(RpcError::new(0, "EOF"));
        }
        let message = encode().inspect_err(|error| {
            if self.unary {
                self.encoding_error = Some(error.clone());
            }
        })?;
        if message.len() > self.maximum
            || (!self.unary && message.len() == crate::grpc_web::MAX_MESSAGE_SIZE)
        {
            return Err(RpcError::new(0, "response message too large"));
        }
        self.sender
            .send(message)
            .await
            .map_err(|_| RpcError::new(0, "HTTP response body closed"))?;
        self.sent = true;
        Ok(())
    }
}

pub(crate) struct StreamBody {
    handler: Option<HandlerFuture>,
    receiver: mpsc::Receiver<Bytes>,
    finished: Option<Result<(), RpcError>>,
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
            handler: Some(handler),
            receiver,
            finished: None,
            cancel,
            text,
            error_limit,
        }
    }
    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<Data>>> {
        // One handler poll and one receive per call. A full queue parks send,
        // then receiving one message wakes that handler for the next body poll.
        if let Some(handler) = &mut self.handler
            && let Poll::Ready(result) = handler.as_mut().poll(cx)
        {
            self.finished = Some(result);
            self.handler = None;
            self.receiver.close();
            self.cancel.0.cancel();
        }
        match self.receiver.poll_recv(cx) {
            Poll::Ready(Some(bytes)) => Poll::Ready(Some(Data::framed(bytes, false, self.text))),
            Poll::Ready(None) => match self.finished.take() {
                Some(result) => Poll::Ready(Some(grpc_trailer_data(
                    result.as_ref().err(),
                    self.error_limit,
                    self.text,
                ))),
                None if self.handler.is_none() => Poll::Ready(None),
                None => Poll::Pending,
            },
            Poll::Pending => Poll::Pending,
        }
    }
}
