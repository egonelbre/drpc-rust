//! Public-client traces with failures at every header and payload byte offset.
use crate::{CallOptions, Client, ConnectionOptions, Error, runtime_tests::Peer};
use bytes::Bytes;
use std::{
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};

#[derive(Clone, Copy, Debug)]
enum Fault {
    ReadEof,
    ReadReset,
    WriteZero,
    WriteReset,
}
impl Fault {
    fn reading(self) -> bool {
        matches!(self, Self::ReadEof | Self::ReadReset)
    }
    fn check(self, offset: usize, error: &Error) {
        match (self, error) {
            // A read reset is a peer close, as EOF is.
            (Self::ReadEof | Self::ReadReset, Error::Closed) if offset == 0 => {}
            (Self::ReadEof | Self::ReadReset, Error::Protocol("truncated packet"))
                if offset != 0 => {}
            (Self::WriteReset, Error::Transport(error)) => {
                assert_eq!(error.kind(), io::ErrorKind::ConnectionReset)
            }
            (Self::WriteZero, Error::Transport(error)) => {
                assert_eq!(error.kind(), io::ErrorKind::WriteZero)
            }
            _ => panic!("{self:?} at {offset}: {error:?}"),
        }
    }
}
struct Budget {
    remaining: AtomicUsize,
    transferred: AtomicUsize,
    dropped: AtomicBool,
}
struct Faulty {
    io: DuplexStream,
    fault: Fault,
    budget: Arc<Budget>,
}
impl Drop for Faulty {
    fn drop(&mut self) {
        self.budget.dropped.store(true, Ordering::SeqCst);
    }
}
impl AsyncRead for Faulty {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        output: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.fault.reading() {
            return Pin::new(&mut self.io).poll_read(cx, output);
        }
        let remaining = self.budget.remaining.load(Ordering::SeqCst);
        if remaining == 0 {
            return Poll::Ready(match self.fault {
                Fault::ReadEof => Ok(()),
                _ => Err(io::ErrorKind::ConnectionReset.into()),
            });
        }
        // Force short successful reads before the selected failure, without
        // allocation or unsafe access to ReadBuf's uninitialized capacity.
        let size = output.remaining().min(remaining).min(2);
        let mut limited = ReadBuf::new(output.initialize_unfilled_to(size));
        let result = Pin::new(&mut self.io).poll_read(cx, &mut limited);
        let count = limited.filled().len();
        output.advance(count);
        self.budget.remaining.fetch_sub(count, Ordering::SeqCst);
        self.budget.transferred.fetch_add(count, Ordering::SeqCst);
        result
    }
}
impl AsyncWrite for Faulty {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        input: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.fault.reading() {
            return Pin::new(&mut self.io).poll_write(cx, input);
        }
        let remaining = self.budget.remaining.load(Ordering::SeqCst);
        if remaining == 0 {
            return Poll::Ready(match self.fault {
                Fault::WriteZero => Ok(0),
                _ => Err(io::ErrorKind::ConnectionReset.into()),
            });
        }
        let size = input.len().min(remaining).min(2);
        let result = Pin::new(&mut self.io).poll_write(cx, &input[..size]);
        if let Poll::Ready(Ok(count)) = result {
            self.budget.remaining.fetch_sub(count, Ordering::SeqCst);
            self.budget.transferred.fetch_add(count, Ordering::SeqCst);
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[tokio::test(start_paused = true)]
async fn byte_offset_faults_terminate_without_delivering_partial_messages() {
    let payload = b"abcdefgh";
    for split in [3, 8] {
        for fault in [
            Fault::ReadEof,
            Fault::ReadReset,
            Fault::WriteZero,
            Fault::WriteReset,
        ] {
            // Independent small-ID wire encoding: Message tag, stream ID,
            // message ID, chunk length, payload. Include intermediate frame
            // boundaries, where an unfinished packet must still reject EOF.
            let mut wire = Vec::new();
            for (index, chunk) in payload.chunks(split).enumerate() {
                let done = (index + 1) * split >= payload.len();
                wire.extend_from_slice(&[
                    4 | u8::from(done),
                    1,
                    if fault.reading() { 1 } else { 2 },
                    chunk.len() as u8,
                ]);
                wire.extend_from_slice(chunk);
            }
            for offset in 0..=wire.len() {
                tokio::time::timeout(Duration::from_secs(1), async {
                    let budget = Arc::new(Budget {
                        remaining: AtomicUsize::new(usize::MAX),
                        transferred: AtomicUsize::new(0),
                        dropped: AtomicBool::new(false),
                    });
                    let (io, mut peer) = tokio::io::duplex(256);
                    let client = Client::attach(
                        Faulty {
                            io,
                            fault,
                            budget: budget.clone(),
                        },
                        ConnectionOptions {
                            split_size: split,
                            ..Default::default()
                        },
                    )
                    .unwrap();
                    let mut stream = client.open("/fault", CallOptions::default()).await.unwrap();
                    // Consume Invoke using the independent peer before arming
                    // the byte budget, so each offset belongs to Message only.
                    let mut setup = Peer::new(peer);
                    setup.recv().await;
                    peer = setup.into_io();
                    budget.transferred.store(0, Ordering::SeqCst);
                    budget.remaining.store(offset, Ordering::SeqCst);
                    let error = if fault.reading() {
                        peer.write_all(&wire).await.unwrap();
                        if offset == wire.len() {
                            assert_eq!(
                                stream.recv().await.unwrap(),
                                Some(Bytes::from_static(payload))
                            );
                        }
                        stream.recv().await.unwrap_err()
                    } else {
                        let sent = stream.send(Bytes::from_static(payload)).await;
                        if offset == wire.len() {
                            sent.unwrap();
                            stream.send(Bytes::from_static(b"after")).await.unwrap_err()
                        } else {
                            sent.unwrap_err()
                        }
                    };
                    // At a complete-packet boundary EOF is clean transport
                    // closure; every earlier nonzero offset truncates a packet.
                    let partial = if offset == wire.len() { 0 } else { offset };
                    fault.check(partial, &error);
                    fault.check(partial, &stream.finish().await.unwrap_err());
                    fault.check(partial, &stream.recv().await.unwrap_err());
                    assert_eq!(budget.transferred.load(Ordering::SeqCst), offset);
                    assert!(budget.dropped.load(Ordering::SeqCst));
                    assert!(client.is_closed());
                    assert!(client.open("/again", CallOptions::default()).await.is_err());
                    if !fault.reading() {
                        let mut received = Vec::new();
                        peer.read_to_end(&mut received).await.unwrap();
                        assert_eq!(received, wire[..offset], "{fault:?} at {offset}");
                    }
                    let _ = client.shutdown().await;
                })
                .await
                .expect("byte-offset fault leaked a pending operation");
            }
        }
    }
}
