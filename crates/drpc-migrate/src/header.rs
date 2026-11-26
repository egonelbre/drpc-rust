use bytes::Bytes;
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Transport that emits a header on its first write. Header progress lives in
/// the wrapper: dropping a write future preserves the unwritten suffix for the
/// next write. Payloads are borrowed directly, without concatenation or copying.
/// Reads, flushes and shutdown alone do not start header output.
#[derive(Debug)]
pub struct Header<T> {
    io: T,
    header: Bytes,
    position: usize,
    failed: Option<io::ErrorKind>,
}
impl<T> Header<T> {
    /// Wrap a transport with the standard DRPC header without allocating.
    pub fn drpc(io: T) -> Self {
        Self::new(io, Bytes::from_static(crate::DRPC_HEADER))
    }
    /// Wrap a transport with an owned header, emitted on the first write even
    /// when that write's payload is empty. Empty headers pass through directly.
    pub fn new(io: T, header: Bytes) -> Self {
        Self {
            io,
            header,
            position: 0,
            failed: None,
        }
    }
    /// Recover the underlying transport, discarding any unwritten header suffix.
    pub fn into_inner(self) -> T {
        self.io
    }
}
impl<T: AsyncRead + Unpin> AsyncRead for Header<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}
impl<T: AsyncWrite + Unpin> AsyncWrite for Header<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if let Some(kind) = this.failed {
            return Poll::Ready(Err(kind.into()));
        }
        // A maliciously short-writing transport must not monopolize a poll.
        for _ in 0..64 {
            if this.position == this.header.len() {
                return Pin::new(&mut this.io).poll_write(cx, data);
            }
            match Pin::new(&mut this.io).poll_write(cx, &this.header[this.position..]) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => {
                    this.failed = Some(error.kind());
                    return Poll::Ready(Err(error));
                }
                Poll::Ready(Ok(0)) => {
                    this.failed = Some(io::ErrorKind::WriteZero);
                    return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
                }
                Poll::Ready(Ok(n)) if n <= this.header.len() - this.position => this.position += n,
                Poll::Ready(Ok(_)) => {
                    this.failed = Some(io::ErrorKind::InvalidData);
                    return Poll::Ready(Err(io::ErrorKind::InvalidData.into()));
                }
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}
