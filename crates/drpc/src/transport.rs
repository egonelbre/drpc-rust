//! Resumable transport steps shared by the connection driver and its fault tests.
use crate::{
    Error,
    wire::{Limits, Packet, Reader, Writer},
};
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite};

pub(crate) enum ReadProgress {
    Progress(usize),
    Packet(Packet),
    Eof,
}
pub(crate) enum WriteProgress {
    Progress(usize),
    Flushed,
}

/// A peer that closes TCP with our data unread resets the connection instead
/// of sending EOF. Go reports a reset as closed whether a read or a write hits
/// it, including inside a packet, and so does this.
fn io_failure(e: std::io::Error) -> Error {
    if e.kind() == std::io::ErrorKind::ConnectionReset {
        Error::Closed
    } else {
        e.into()
    }
}

pub(crate) struct Transport<T> {
    io: T,
    reader: Reader,
    writer: Writer,
    writing: bool,
    failed: Option<Error>,
    #[cfg(feature = "stats")]
    pub(crate) stats: Option<std::sync::Arc<crate::stats::Counters>>,
    #[cfg(feature = "stats")]
    counted_frame: bool,
}
impl<T: AsyncRead + AsyncWrite + Unpin> Transport<T> {
    pub(crate) fn new(io: T, limits: Limits, split: usize) -> Result<Self, Error> {
        if split > limits.max_frame {
            return Err(Error::Configuration("split size exceeds frame limit"));
        }
        Ok(Self {
            io,
            reader: Reader::new(limits)?,
            writer: Writer::new(if split == 0 {
                limits.max_frame.min(crate::wire::DEFAULT_SPLIT)
            } else {
                split
            }),
            writing: false,
            failed: None,
            #[cfg(feature = "stats")]
            stats: None,
            #[cfg(feature = "stats")]
            counted_frame: false,
        })
    }
    pub(crate) fn start(&mut self, packet: Packet) -> Result<(), Error> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        if self.writing {
            return Err(Error::Configuration("write already active"));
        }
        self.writer.start(packet)?;
        #[cfg(feature = "stats")]
        {
            self.counted_frame = false;
        }
        self.writing = true;
        Ok(())
    }
    #[cfg(feature = "server")]
    pub(crate) fn has_pending_input(&self) -> bool {
        self.reader.is_partial()
    }
    pub(crate) fn is_flushing(&self) -> bool {
        self.writing && self.writer.is_empty()
    }
    pub(crate) fn can_discard_packet(&self) -> bool {
        // A completed packet still owns its flush. Interrupting that phase can
        // release the connection while a buffered transport retains its bytes.
        !self.is_flushing() && self.writer.at_frame_boundary()
    }
    pub(crate) fn discard_at_boundary(&mut self, preserve_flush: bool) -> Result<(), Error> {
        self.writer.discard_at_boundary()?;
        self.writing &= preserve_flush;
        Ok(())
    }
    fn fail(&mut self, e: Error) -> Error {
        self.failed.get_or_insert(e).clone()
    }
    pub(crate) fn poll_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
    pub(crate) fn poll_write(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<WriteProgress, Error>> {
        if let Some(e) = &self.failed {
            return Poll::Ready(Err(e.clone()));
        }
        if !self.writing {
            return Poll::Pending;
        }
        if self.writer.is_empty() {
            return match Pin::new(&mut self.io).poll_flush(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(e)) => Poll::Ready(Err(self.fail(io_failure(e)))),
                Poll::Ready(Ok(())) => {
                    self.writing = false;
                    Poll::Ready(Ok(WriteProgress::Flushed))
                }
            };
        }
        #[cfg(feature = "stats")]
        if !self.counted_frame {
            if let Some(stats) = &self.stats {
                stats.add_written(self.writer.frame_payload_len() as u64);
            }
            self.counted_frame = true;
        }
        // Send a frame's header and payload in one call where the transport
        // supports it, halving the system calls for small messages over TCP.
        let written = if self.io.is_write_vectored() {
            let [header, payload] = self.writer.remaining_frame();
            let parts = [
                std::io::IoSlice::new(header),
                std::io::IoSlice::new(payload),
            ];
            // Pass no empty slices: a transport may write only the first.
            let parts = match (header.is_empty(), payload.is_empty()) {
                (true, _) => &parts[1..],
                (_, true) => &parts[..1],
                _ => &parts[..],
            };
            Pin::new(&mut self.io).poll_write_vectored(cx, parts)
        } else {
            Pin::new(&mut self.io).poll_write(cx, self.writer.remaining())
        };
        match written {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(self.fail(io_failure(e)))),
            Poll::Ready(Ok(n)) => match self.writer.advance(n) {
                Ok(()) => {
                    #[cfg(feature = "stats")]
                    if self.writer.at_frame_boundary() {
                        self.counted_frame = false;
                    }
                    Poll::Ready(Ok(WriteProgress::Progress(n)))
                }
                Err(e) => Poll::Ready(Err(self.fail(e))),
            },
        }
    }
    pub(crate) fn poll_read(&mut self, cx: &mut Context<'_>) -> Poll<Result<ReadProgress, Error>> {
        if let Some(e) = &self.failed {
            return Poll::Ready(Err(e.clone()));
        }
        match self.reader.has_frame() {
            Err(e) => return Poll::Ready(Err(self.fail(e))),
            Ok(true) => {
                return match self.reader.step() {
                    Ok(Some(p)) => Poll::Ready(Ok(ReadProgress::Packet(p))),
                    Ok(None) => Poll::Ready(Ok(ReadProgress::Progress(0))),
                    Err(e) => Poll::Ready(Err(self.fail(e))),
                };
            }
            Ok(false) => {}
        }
        if let Err(e) = self.reader.begin_direct() {
            return Poll::Ready(Err(self.fail(e)));
        }
        if self.reader.direct() > 0 {
            let mut spare = self.reader.direct_spare();
            return match tokio_util::io::poll_read_buf(Pin::new(&mut self.io), cx, &mut spare) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(e)) => Poll::Ready(Err(self.fail(io_failure(e)))),
                Poll::Ready(Ok(0)) => {
                    Poll::Ready(Err(self.fail(Error::Protocol("truncated packet"))))
                }
                Poll::Ready(Ok(n)) => {
                    self.reader.direct_read(n);
                    Poll::Ready(Ok(ReadProgress::Progress(n)))
                }
            };
        }
        if self.reader.available() == 0 {
            return Poll::Ready(Err(self.fail(Error::Protocol("read buffer full"))));
        }
        // Read straight into the reader's buffer instead of copying from a
        // stack chunk, so large frames arrive in large reads.
        let mut spare = self.reader.spare();
        match tokio_util::io::poll_read_buf(Pin::new(&mut self.io), cx, &mut spare) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(self.fail(io_failure(e)))),
            Poll::Ready(Ok(0)) => {
                if self.reader.is_partial() {
                    Poll::Ready(Err(self.fail(Error::Protocol("truncated packet"))))
                } else {
                    Poll::Ready(Ok(ReadProgress::Eof))
                }
            }
            Poll::Ready(Ok(n)) => Poll::Ready(Ok(ReadProgress::Progress(n))),
        }
    }
}
