//! HTTP response bodies that keep binary grpc-web headers separate from payloads.
use bytes::{Buf, Bytes};
use http_body::{Body as HttpBody, Frame, SizeHint};
use std::{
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
enum FrameKind {
    Message,
    Trailer,
}
impl Data {
    pub(crate) fn plain(payload: Bytes) -> Self {
        Self {
            prefix: [0; 5],
            position: 5,
            payload,
        }
    }
    pub(crate) fn message(payload: Bytes, text: bool) -> io::Result<Self> {
        Self::framed(payload, FrameKind::Message, text)
    }
    pub(crate) fn trailer(payload: Bytes, text: bool) -> io::Result<Self> {
        Self::framed(payload, FrameKind::Trailer, text)
    }
    fn framed(payload: Bytes, kind: FrameKind, text: bool) -> io::Result<Self> {
        let frame = match kind {
            FrameKind::Trailer => crate::grpc_web::Frame::trailer(&payload, usize::MAX)?,
            FrameKind::Message => crate::grpc_web::Frame::message(&payload)?,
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

/// HTTP response body. Unary frames are stored inline; streaming bodies own
/// their handler future and a bounded queue. Dropping a body cancels and drops
/// its handler without leaving a background task. Handler panics propagate after
/// releasing the handler and cancelling its context.
pub struct Body {
    state: State,
}
enum State {
    Finite {
        first: Option<Data>,
        second: Option<Data>,
    },
    Streaming(crate::stream::StreamBody),
    Done,
}
impl std::fmt::Debug for Body {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Body")
            .field("size_hint", &self.size_hint())
            .finish_non_exhaustive()
    }
}
impl Body {
    pub(crate) fn new(first: Data, second: Option<Data>) -> Self {
        Self {
            state: State::Finite {
                first: Some(first),
                second,
            },
        }
    }
    pub(crate) fn streaming(stream: crate::stream::StreamBody) -> Self {
        Self {
            state: State::Streaming(stream),
        }
    }
}
impl HttpBody for Body {
    type Data = Data;
    type Error = io::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Data>>>> {
        let result = match &mut self.state {
            State::Finite { first, second } => {
                let data = first.take();
                *first = second.take();
                Poll::Ready(data.map(Ok))
            }
            State::Streaming(stream) => {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| stream.poll(cx))) {
                    Ok(result) => result,
                    Err(panic) => {
                        self.state = State::Done;
                        std::panic::resume_unwind(panic);
                    }
                }
            }
            State::Done => Poll::Ready(None),
        };
        if matches!(result, Poll::Ready(None | Some(Err(_)))) {
            self.state = State::Done;
        }
        result.map(|result| result.map(|result| result.map(Frame::data)))
    }
    fn is_end_stream(&self) -> bool {
        matches!(self.state, State::Done | State::Finite { first: None, .. })
    }
    fn size_hint(&self) -> SizeHint {
        match &self.state {
            State::Finite { first, second } => SizeHint::with_exact(
                (first.as_ref().map_or(0, Buf::remaining)
                    + second.as_ref().map_or(0, Buf::remaining)) as u64,
            ),
            State::Streaming(_) => SizeHint::default(),
            State::Done => SizeHint::with_exact(0),
        }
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
