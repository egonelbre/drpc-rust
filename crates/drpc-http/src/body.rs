//! HTTP response bodies that keep binary grpc-web headers separate from payloads.
use bytes::{Buf, Bytes};
use http_body::{Body as HttpBody, Frame, SizeHint};
use std::{
    convert::Infallible,
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, ReadBuf};

/// One HTTP data frame, with an optional inline grpc-web header. Implements
/// `Buf` without copying its payload. Advancing beyond `remaining` has the same
/// panic contract as `bytes::Buf`.
#[derive(Debug)]
pub struct Data {
    prefix: [u8; 5],
    position: usize,
    payload: Bytes,
}
impl Data {
    pub(crate) fn plain(payload: Bytes) -> Self {
        Self {
            prefix: [0; 5],
            position: 5,
            payload,
        }
    }
    pub(crate) fn framed(payload: Bytes, trailer: bool, text: bool) -> io::Result<Self> {
        let frame = if trailer {
            crate::grpc_web::Frame::trailer(&payload, usize::MAX)?
        } else {
            crate::grpc_web::Frame::message(&payload)?
        };
        if text {
            let size = payload
                .len()
                .checked_add(5)
                .and_then(|n| n.checked_add(2))
                .and_then(|n| (n / 3).checked_mul(4))
                .ok_or(io::ErrorKind::InvalidInput)?;
            let mut output = Vec::new();
            output
                .try_reserve_exact(size)
                .map_err(|_| io::ErrorKind::OutOfMemory)?;
            frame.write_to(&mut output, true)?;
            Ok(Self::plain(output.into()))
        } else {
            Ok(Self {
                prefix: *frame.header(),
                position: 0,
                payload,
            })
        }
    }
}
impl Buf for Data {
    fn remaining(&self) -> usize {
        5 - self.position + self.payload.remaining()
    }
    fn chunk(&self) -> &[u8] {
        if self.position < 5 {
            &self.prefix[self.position..]
        } else {
            self.payload.chunk()
        }
    }
    fn advance(&mut self, cnt: usize) {
        let n = cnt.min(5 - self.position);
        self.position += n;
        self.payload.advance(cnt - n);
    }
    fn chunks_vectored<'a>(&'a self, out: &mut [io::IoSlice<'a>]) -> usize {
        if out.is_empty() {
            return 0;
        }
        if self.position < 5 {
            out[0] = io::IoSlice::new(&self.prefix[self.position..]);
            1 + self.payload.chunks_vectored(&mut out[1..])
        } else {
            self.payload.chunks_vectored(out)
        }
    }
}

/// A unary HTTP response: one message and, for grpc-web, one in-body trailer.
/// Storage for those two frames is inline; the body creates no background task.
#[derive(Debug)]
pub struct Body {
    first: Option<Data>,
    second: Option<Data>,
}
impl Body {
    pub(crate) fn new(first: Data, second: Option<Data>) -> Self {
        Self {
            first: Some(first),
            second,
        }
    }
}
impl HttpBody for Body {
    type Data = Data;
    type Error = Infallible;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Data>, Infallible>>> {
        let data = self.first.take();
        self.first = self.second.take();
        Poll::Ready(data.map(|data| Ok(Frame::data(data))))
    }
    fn is_end_stream(&self) -> bool {
        self.first.is_none()
    }
    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(
            (self.first.as_ref().map_or(0, Buf::remaining)
                + self.second.as_ref().map_or(0, Buf::remaining)) as u64,
        )
    }
}

pub(crate) struct Reader<B> {
    body: B,
    buffered: Bytes,
    ended: bool,
}
impl<B> Reader<B> {
    pub(crate) fn new(body: B) -> Self {
        Self {
            body,
            buffered: Bytes::new(),
            ended: false,
        }
    }
}
impl<B> AsyncRead for Reader<B>
where
    B: HttpBody<Data = Bytes> + Unpin,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        for _ in 0..64 {
            if !this.buffered.is_empty() {
                let n = out.remaining().min(this.buffered.len());
                out.put_slice(&this.buffered[..n]);
                this.buffered.advance(n);
                return Poll::Ready(Ok(()));
            }
            if this.ended {
                return Poll::Ready(Ok(()));
            }
            match Pin::new(&mut this.body).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    this.ended = true;
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Err(io::Error::other(error))),
                Poll::Ready(Some(Ok(frame))) => {
                    if let Ok(data) = frame.into_data() {
                        this.buffered = data;
                    }
                }
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}
