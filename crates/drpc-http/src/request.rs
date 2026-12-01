//! Cancellation-safe decoding of a single HTTP RPC request body using Tokio.
use crate::{grpc_web::MAX_MESSAGE_SIZE, protocol::Protocol};
use base64::{
    Engine as _, alphabet,
    engine::{GeneralPurpose, GeneralPurposeConfig},
};
use bytes::{BufMut as _, Bytes};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncReadExt as _, ReadBuf};

/// Bounds for encoded HTTP input and decoded message bytes.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct Limits {
    /// Message cap, additionally clamped to Go's 4 MiB limit.
    pub message: usize,
    /// Maximum base64 input bytes read, including ignored CR/LF. Applies only
    /// to grpc-web text. Bounds peers that send unlimited whitespace.
    pub text: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            message: MAX_MESSAGE_SIZE,
            text: 8 << 20,
        }
    }
}

/// Reads one Twirp body or one grpc-web request frame. JSON/protobuf conversion
/// is left to the service encoding. All partial progress belongs to this object,
/// so dropping `read()` and calling it again resumes safely.
///
/// Twirp reads through EOF and rejects oversized bodies (Go silently truncates).
/// grpc-web ignores flags and trailing frames, matching Go's unary/server-stream
/// request contract. This reader is not a client-streaming decoder. Text input
/// ignores CR/LF and accepts nonzero padding bits like Go's standard decoder.
/// Padded base64 segments may be concatenated, including a separately encoded
/// header and payload.
/// A text buffer may read ahead; `into_inner` does not replay those bytes.
pub struct RequestReader<R> {
    input: Input<R>,
    framed: bool,
    maximum: usize,
    header: [u8; 5],
    header_used: usize,
    payload: Vec<u8>,
    done: bool,
    failure: Option<io::ErrorKind>,
}
impl<R: AsyncRead + Unpin> RequestReader<R> {
    /// Create a reader without allocating a payload buffer.
    pub fn new(input: R, protocol: Protocol, limits: Limits) -> Self {
        let text = matches!(protocol, Protocol::GrpcWeb { text: true, .. });
        Self {
            input: if text {
                Input::Text(Text::new(input, limits.text))
            } else {
                Input::Binary(input)
            },
            framed: matches!(protocol, Protocol::GrpcWeb { .. }),
            maximum: limits.message.min(MAX_MESSAGE_SIZE),
            header: [0; 5],
            header_used: 0,
            payload: Vec::new(),
            done: false,
            failure: None,
        }
    }

    /// Decode one message; subsequent successful calls return `None`. Empty
    /// Twirp bodies are valid messages; empty/truncated grpc-web bodies fail.
    /// Errors are terminal: later calls return the same error kind. No background
    /// task is created. The caller must enforce request deadlines/cancellation.
    pub async fn read(&mut self) -> io::Result<Option<Bytes>> {
        if let Some(kind) = self.failure {
            return Err(kind.into());
        }
        if self.done {
            return Ok(None);
        }
        match self.read_message().await {
            Ok(message) => {
                self.done = true;
                Ok(Some(message))
            }
            Err(error) => {
                self.failure = Some(error.kind());
                Err(error)
            }
        }
    }

    /// Return the transport, discarding buffered input and partial message state.
    #[cfg(feature = "conformance")]
    pub fn into_inner(self) -> R {
        match self.input {
            Input::Binary(input) => input,
            Input::Text(text) => text.inner,
        }
    }

    async fn read_message(&mut self) -> io::Result<Bytes> {
        let mut scratch = [0; 8192];
        let mut work = 0;
        loop {
            if work == 64 {
                tokio::task::yield_now().await;
                work = 0;
            }
            work += 1;
            if !self.framed {
                let available = (self.maximum - self.payload.len() + 1).min(scratch.len());
                let n = self.input.read(&mut scratch[..available]).await?;
                if n == 0 {
                    return Ok(std::mem::take(&mut self.payload).into());
                }
                if n > self.maximum - self.payload.len() {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                self.payload
                    .try_reserve(n)
                    .map_err(|_| io::ErrorKind::OutOfMemory)?;
                self.payload.extend_from_slice(&scratch[..n]);
                continue;
            }
            if self.header_used < 5 {
                let n = self
                    .input
                    .read(&mut self.header[self.header_used..])
                    .await?;
                if n == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                self.header_used += n;
                continue;
            }
            let h = self.header;
            let len = u32::from_be_bytes([h[1], h[2], h[3], h[4]]) as usize;
            if len > self.maximum {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let wanted = len - self.payload.len();
            if wanted == 0 {
                return Ok(std::mem::take(&mut self.payload).into());
            }
            // Grow with received bytes so a bare header cannot pin the cap.
            // Reuse spare capacity on short reads; reserving this additional
            // amount on every read would reallocate for each incoming byte.
            if self.payload.len() == self.payload.capacity() {
                self.payload
                    .try_reserve_exact(wanted.min(self.payload.len().max(scratch.len())))
                    .map_err(|_| io::ErrorKind::OutOfMemory)?;
            }
            let n = self
                .input
                .read_buf(&mut (&mut self.payload).limit(wanted))
                .await?;
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
    }
}

// Keep the text scratch inline rather than allocating a decoder per request.
#[expect(
    clippy::large_enum_variant,
    reason = "keep the text decoder scratch inline instead of allocating it"
)]
enum Input<R> {
    Binary(R),
    Text(Text<R>),
}
impl<R: AsyncRead + Unpin> AsyncRead for Input<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Binary(input) => Pin::new(input).poll_read(cx, out),
            Self::Text(input) => Pin::new(input).poll_read(cx, out),
        }
    }
}

// Fixed scratch avoids an allocation for the base64 decoder or encoded body.
struct Text<R> {
    inner: R,
    raw: [u8; 1024],
    start: usize,
    end: usize,
    remaining: usize,
    quartet: [u8; 4],
    used: usize,
    decoded: [u8; 3],
    decoded_start: usize,
    decoded_end: usize,
    ended: bool,
}
impl<R> Text<R> {
    fn new(inner: R, remaining: usize) -> Self {
        Self {
            inner,
            raw: [0; 1024],
            start: 0,
            end: 0,
            remaining,
            quartet: [0; 4],
            used: 0,
            decoded: [0; 3],
            decoded_start: 0,
            decoded_end: 0,
            ended: false,
        }
    }
}
impl<R: AsyncRead + Unpin> AsyncRead for Text<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        const ENGINE: GeneralPurpose = GeneralPurpose::new(
            &alphabet::STANDARD,
            GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
        );
        let filled = out.filled().len();
        for _ in 0..64 {
            if this.decoded_start < this.decoded_end {
                let n = out.remaining().min(this.decoded_end - this.decoded_start);
                out.put_slice(&this.decoded[this.decoded_start..this.decoded_start + n]);
                this.decoded_start += n;
            }
            if this.ended || out.remaining() == 0 {
                return Poll::Ready(Ok(()));
            }
            // Drain decoded bytes before decoding directly into the caller's
            // buffer; otherwise the fast path could reorder those bytes.
            debug_assert_eq!(this.decoded_start, this.decoded_end);
            if this.start == this.end {
                // At the cap, read one byte only to distinguish EOF from an
                // overrun. That byte is never passed to the decoder.
                let n = this.raw.len().min(this.remaining.max(1));
                let mut buffer = ReadBuf::new(&mut this.raw[..n]);
                match Pin::new(&mut this.inner).poll_read(cx, &mut buffer) {
                    Poll::Pending if out.filled().len() > filled => return Poll::Ready(Ok(())),
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                    Poll::Ready(Ok(())) => {}
                }
                this.end = buffer.filled().len();
                this.start = 0;
                if this.end == 0 {
                    if this.used != 0 {
                        return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
                    }
                    this.ended = true;
                    return Poll::Ready(Ok(()));
                }
                if this.remaining == 0 {
                    return Poll::Ready(Err(io::ErrorKind::InvalidData.into()));
                }
                this.remaining -= this.end;
            }
            // Decode whole quartets straight into the caller's buffer. A batch
            // ends at padding, but the next batch may start another segment.
            let raw = &this.raw[this.start..this.end];
            let run = raw
                .iter()
                .position(|b| matches!(b, b'\r' | b'\n'))
                .unwrap_or(raw.len());
            let mut run = 4 * (run / 4).min(out.remaining() / 3);
            if let Some(pad) = raw[..run].iter().position(|&b| b == b'=') {
                run = pad / 4 * 4 + 4;
            }
            if this.used == 0 && run > 0 {
                let decoded = out.initialize_unfilled_to(run / 4 * 3);
                let n = match ENGINE.decode_slice(&raw[..run], decoded) {
                    Ok(n) => n,
                    Err(_) => return Poll::Ready(Err(io::ErrorKind::InvalidData.into())),
                };
                out.advance(n);
                this.start += run;
                continue;
            }
            let byte = raw[0];
            this.start += 1;
            if matches!(byte, b'\r' | b'\n') {
                continue;
            }
            this.quartet[this.used] = byte;
            this.used += 1;
            if this.used == 4 {
                this.decoded_end = match ENGINE.decode_slice(this.quartet, &mut this.decoded) {
                    Ok(n) => n,
                    Err(_) => return Poll::Ready(Err(io::ErrorKind::InvalidData.into())),
                };
                this.decoded_start = 0;
                this.used = 0;
            }
        }
        if out.filled().len() > filled {
            return Poll::Ready(Ok(()));
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}
