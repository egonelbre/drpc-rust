//! Byte-oriented adapter contracts for generated clients.
use crate::{CallOptions, Client, Error, RawStream, RecvHalf, SendHalf, Status};
use bytes::Bytes;
use std::future::Future;

/// Sending operations shared by direct and pooled streams. Implementations must
/// retain accepted output when an operation future is dropped. Dropping before
/// acceptance must leave the stream unchanged.
pub trait RpcSend: Send {
    /// Send one owned message without requiring an encoding or payload copy.
    fn send(&mut self, data: Bytes) -> impl Future<Output = Result<(), Error>> + Send;
    /// Half-close after previously accepted messages.
    fn close_send(&mut self) -> impl Future<Output = Result<(), Error>> + Send;
    /// Terminate with Close. Already-terminal calls must be a no-op.
    fn close(&mut self) -> impl Future<Output = Result<(), Error>> + Send;
    /// Terminate with a peer-visible status. Accepted output survives future drop.
    fn send_error(&mut self, status: Status) -> impl Future<Output = Result<(), Error>> + Send;
    /// Request cancellation independently of queued output.
    fn cancel(&self);
}

/// Receiving operations shared by direct and pooled streams. Receiving must not
/// consume a message if its future is dropped before delivery.
pub trait RpcRecv: Send + Sync {
    /// Receive one message, or EOF for the peer's sending half.
    fn recv(&mut self) -> impl Future<Output = Result<Option<Bytes>, Error>> + Send;
    /// Wait for the terminal result and adapter cleanup. Dropping this future
    /// must not cancel the call. Pooled adapters also wait for cache return.
    fn finish(&self) -> impl Future<Output = Result<(), Error>> + Send;
}

/// An owned bidirectional RPC. Split halves can run in separate tasks; dropping
/// only one half must not cancel the other. Dropping the last client half
/// cancels the call. Server handlers can drop both halves and return a status.
/// Dropping the send half does not half-close the stream. Call
/// [`RpcSend::close_send`] before dropping it if the peer needs request EOF.
pub trait RpcStream: RpcSend + RpcRecv {
    /// Owned sending half.
    type SendHalf: RpcSend;
    /// Owned receiving half, including terminal-result observation.
    type RecvHalf: RpcRecv;
    /// Transfer both independently owned halves.
    #[must_use = "discarding both halves drops the stream"]
    fn split(self) -> (Self::SendHalf, Self::RecvHalf);

    /// Resolve a failed server-streaming request before returning its error.
    /// A half-closed adapter can still be waiting for replies. Give its Close
    /// and cleanup 100 ms before cancelling. This path requires Tokio time.
    fn finish_failed_request(&mut self, error: Error) -> impl Future<Output = Error> + Send {
        async move {
            if matches!(error, Error::SendClosed) {
                // A peer Close or EOF already observed takes precedence. Our
                // own Close below can also publish Closed, so check first.
                tokio::select! {
                    biased;
                    result = self.finish() => return result.err().unwrap_or(error),
                    _ = std::future::ready(()) => {}
                }
                let cleanup = async {
                    let _ = self.close().await;
                    self.finish().await
                };
                match tokio::time::timeout(std::time::Duration::from_millis(100), cleanup).await {
                    Ok(Err(Error::Closed) | Ok(())) => error,
                    Ok(Err(reason)) => reason,
                    Err(_) => {
                        self.cancel();
                        error
                    }
                }
            } else {
                let _ = self.close().await;
                match self.finish().await {
                    Err(peer @ (Error::Remote(_) | Error::Cancelled)) => peer,
                    _ => error,
                }
            }
        }
    }
}

/// A byte-oriented connection used by generated clients. Associated stream and
/// future types preserve static dispatch without boxing each operation.
pub trait RpcConnection: Clone + Send + Sync {
    /// Owned stream returned by this connection adapter.
    type Stream: RpcStream;
    /// Open a call, including metadata, cancellation and deadline handling.
    /// Dropping the future must abandon a queued open or cancel an active one.
    fn open(
        &self,
        path: Bytes,
        options: CallOptions,
    ) -> impl Future<Output = Result<Self::Stream, Error>> + Send;
    /// Send one request, receive the first response and close the stream.
    /// Wait for local cleanup without requiring peer EOF.
    /// Dropping the future cancels the call without abandoning transport I/O.
    fn unary(
        &self,
        path: Bytes,
        options: CallOptions,
        message: Bytes,
    ) -> impl Future<Output = Result<Bytes, Error>> + Send;
}

impl RpcConnection for Client {
    type Stream = RawStream;
    async fn open(&self, path: Bytes, options: CallOptions) -> Result<RawStream, Error> {
        self.open(path, options).await
    }
    async fn unary(
        &self,
        path: Bytes,
        options: CallOptions,
        message: Bytes,
    ) -> Result<Bytes, Error> {
        self.unary(path, options, message).await
    }
}

/// A generated client can borrow a connection for the duration of a pool lease.
impl RpcConnection for &Client {
    type Stream = RawStream;

    async fn open(&self, path: Bytes, options: CallOptions) -> Result<RawStream, Error> {
        Client::open(self, path, options).await
    }

    async fn unary(
        &self,
        path: Bytes,
        options: CallOptions,
        message: Bytes,
    ) -> Result<Bytes, Error> {
        Client::unary(self, path, options, message).await
    }
}

impl RpcStream for RawStream {
    type SendHalf = SendHalf;
    type RecvHalf = RecvHalf;
    fn split(self) -> (SendHalf, RecvHalf) {
        self.split()
    }
}

impl RpcSend for RawStream {
    async fn send(&mut self, data: Bytes) -> Result<(), Error> {
        self.send(data).await
    }
    async fn close_send(&mut self) -> Result<(), Error> {
        self.close_send().await
    }
    async fn close(&mut self) -> Result<(), Error> {
        self.close().await
    }
    async fn send_error(&mut self, status: Status) -> Result<(), Error> {
        self.send_error(status).await
    }
    fn cancel(&self) {
        self.cancel();
    }
}
impl RpcSend for SendHalf {
    async fn send(&mut self, data: Bytes) -> Result<(), Error> {
        self.send(data).await
    }
    async fn close_send(&mut self) -> Result<(), Error> {
        self.close_send().await
    }
    async fn close(&mut self) -> Result<(), Error> {
        self.close().await
    }
    async fn send_error(&mut self, status: Status) -> Result<(), Error> {
        self.send_error(status).await
    }
    fn cancel(&self) {
        self.cancel();
    }
}
impl RpcRecv for RawStream {
    async fn recv(&mut self) -> Result<Option<Bytes>, Error> {
        self.recv().await
    }
    async fn finish(&self) -> Result<(), Error> {
        self.finish().await
    }
}
impl RpcRecv for RecvHalf {
    async fn recv(&mut self) -> Result<Option<Bytes>, Error> {
        self.recv().await
    }
    async fn finish(&self) -> Result<(), Error> {
        self.finish().await
    }
}
