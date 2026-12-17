use std::{
    future::poll_fn,
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Read exactly N leading bytes, retaining partial progress if a read future is
/// dropped. Storage is inline and cannot grow in response to remote input.
#[derive(Debug)]
pub struct Probe<T, const N: usize> {
    io: T,
    prefix: [u8; N],
    filled: usize,
}
impl<T, const N: usize> Probe<T, N> {
    /// Begin inspecting a transport without reading or allocating.
    pub fn new(io: T) -> Self {
        Self {
            io,
            prefix: [0; N],
            filled: 0,
        }
    }
    /// Replay all bytes already inspected before reading the underlying transport.
    /// This is valid even after a canceled or failed prefix read.
    pub fn into_replay(self) -> PrefixReader<T, N> {
        PrefixReader {
            io: self.io,
            prefix: self.prefix,
            position: 0,
            filled: self.filled,
        }
    }
    /// Recover the transport, discarding bytes already inspected. After a match,
    /// this strips the protocol header. Unread bytes remain in the transport.
    pub fn into_inner(self) -> T {
        self.io
    }
}
impl<T: AsyncRead + Unpin, const N: usize> Probe<T, N> {
    /// Read the entire prefix, or return UnexpectedEof on a short transport.
    /// Dropping this future retains partial progress. Subsequent calls resume
    /// and successful repeated calls return the same prefix without reading.
    pub async fn read_prefix(&mut self) -> io::Result<&[u8; N]> {
        poll_fn(|cx| {
            for _ in 0..64 {
                if self.filled == N {
                    return Poll::Ready(Ok(()));
                }
                let mut buf = ReadBuf::new(&mut self.prefix[self.filled..]);
                match Pin::new(&mut self.io).poll_read(cx, &mut buf) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::Interrupted => {
                        continue;
                    }
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                    Poll::Ready(Ok(())) => {
                        let n = buf.filled().len();
                        if n == 0 {
                            return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
                        }
                        self.filled += n;
                    }
                }
            }
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await?;
        Ok(&self.prefix)
    }
}

/// Transport that replays inspected bytes before delegating reads. Writes,
/// flushes and shutdown pass through directly. Replay progress survives future
/// drop; each byte is delivered once, including with one-byte read buffers.
#[derive(Debug)]
pub struct PrefixReader<T, const N: usize> {
    io: T,
    prefix: [u8; N],
    position: usize,
    filled: usize,
}
impl<T, const N: usize> PrefixReader<T, N> {
    pub(crate) fn without_prefix(io: T) -> Self {
        Self {
            io,
            prefix: [0; N],
            position: 0,
            filled: 0,
        }
    }
    /// Borrow the underlying transport, for example to read its peer address.
    pub fn get_ref(&self) -> &T {
        &self.io
    }
    /// Mutably borrow the underlying transport. Reading through it directly
    /// skips any inspected bytes this wrapper has not replayed yet.
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.io
    }
}
impl<T: AsyncRead + Unpin, const N: usize> AsyncRead for PrefixReader<T, N> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if this.position < this.filled {
            let n = buf.remaining().min(this.filled - this.position);
            buf.put_slice(&this.prefix[this.position..this.position + n]);
            this.position += n;
            Poll::Ready(Ok(()))
        } else {
            Pin::new(&mut this.io).poll_read(cx, buf)
        }
    }
}
impl<T: AsyncWrite + Unpin, const N: usize> AsyncWrite for PrefixReader<T, N> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, data)
    }
    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, data)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}
