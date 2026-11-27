use bytes::Bytes;
use drpc::{Error, RawStream, RecvHalf, SendHalf, Status};
use tokio::sync::watch;

/// An owned stream whose connection automatically returns to its pool once the
/// call finishes. `finish()` observes both the call result and cache return.
/// Dropping the stream cancels the call; dropping only one split half does not.
pub struct PooledStream {
    stream: RawStream,
    returned: watch::Receiver<bool>,
}

impl PooledStream {
    pub(crate) fn new(stream: RawStream, returned: watch::Receiver<bool>) -> Self {
        Self { stream, returned }
    }

    /// Transfer owned halves. The receiving half retains the cache-return wait;
    /// the sending half preserves the raw stream's cancellation-safe operations.
    /// Only dropping the last half cancels the RPC.
    pub fn split(self) -> (SendHalf, PooledRecvHalf) {
        let (send, recv) = self.stream.split();
        (
            send,
            PooledRecvHalf {
                recv,
                returned: self.returned,
            },
        )
    }

    /// Enqueue a message. Accepted output completes even if this future is dropped.
    pub async fn send(&mut self, data: Bytes) -> Result<(), Error> {
        self.stream.send(data).await
    }

    /// Enqueue CloseSend. Dropping after enqueue does not undo the half-close.
    pub async fn close_send(&mut self) -> Result<(), Error> {
        self.stream.close_send().await
    }

    /// Enqueue Close. Accepted output survives future drop; terminal is a no-op.
    pub async fn close(&mut self) -> Result<(), Error> {
        self.stream.close().await
    }

    /// Send a peer-visible status. Accepted output survives future drop.
    pub async fn send_error(&mut self, status: Status) -> Result<(), Error> {
        self.stream.send_error(status).await
    }

    /// Receive a message. Dropping before delivery consumes nothing.
    pub async fn recv(&mut self) -> Result<Option<Bytes>, Error> {
        self.stream.recv().await
    }

    /// Wait for the terminal call result and automatic cache return. Receive EOF
    /// alone does not imply either. Dropping this wait does not cancel the call
    /// or stop its automatic return. Closed connections are discarded by the pool.
    /// If the runtime that opened the stream shuts down first, the connection is
    /// dropped instead of returned and this reports only the call result.
    pub async fn finish(&self) -> Result<(), Error> {
        let result = self.stream.finish().await;
        wait_returned(&self.returned).await;
        result
    }

    /// Request cancellation without blocking on queued operations.
    pub fn cancel(&self) {
        self.stream.cancel();
    }
}

/// Owned receive half with capacity-one backpressure and a cache-return wait.
pub struct PooledRecvHalf {
    recv: RecvHalf,
    returned: watch::Receiver<bool>,
}

impl PooledRecvHalf {
    /// Receive without consuming a message when this future is dropped early.
    pub async fn recv(&mut self) -> Result<Option<Bytes>, Error> {
        self.recv.recv().await
    }

    /// Wait for the call result and cache return. Dropping this wait changes
    /// neither call lifetime nor automatic return; the send half may still run.
    pub async fn finish(&self) -> Result<(), Error> {
        let result = self.recv.finish().await;
        wait_returned(&self.returned).await;
        result
    }
}

async fn wait_returned(receiver: &watch::Receiver<bool>) {
    let mut receiver = receiver.clone();
    // The monitor task only drops the sender unsent when its runtime shut
    // down. The connection is then dropped, but the call result still stands.
    while !*receiver.borrow_and_update() && receiver.changed().await.is_ok() {}
}

impl drpc::RpcStream for PooledStream {
    type SendHalf = SendHalf;
    type RecvHalf = PooledRecvHalf;
    fn split(self) -> (Self::SendHalf, Self::RecvHalf) {
        self.split()
    }
}
impl drpc::RpcSend for PooledStream {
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
impl drpc::RpcRecv for PooledStream {
    async fn recv(&mut self) -> Result<Option<Bytes>, Error> {
        self.recv().await
    }
    async fn finish(&self) -> Result<(), Error> {
        self.finish().await
    }
}
impl drpc::RpcRecv for PooledRecvHalf {
    async fn recv(&mut self) -> Result<Option<Bytes>, Error> {
        self.recv().await
    }
    async fn finish(&self) -> Result<(), Error> {
        self.finish().await
    }
}
