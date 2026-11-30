//! Verify payload storage identity at the public AsyncWrite boundary.
use bytes::Bytes;
use drpc::{
    CallOptions, Client, ConnectionOptions, Error,
    wire::{Frame, Id, Kind, append_frame},
};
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
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

struct Progress {
    written: AtomicUsize,
    dropped: AtomicBool,
}
struct InspectWrites {
    wire: Vec<u8>,
    // Wire offsets and their original application-owned payload slices.
    payloads: Vec<(usize, Bytes)>,
    progress: Arc<Progress>,
    maximum: usize,
    delay: bool,
    pending: bool,
}
impl Drop for InspectWrites {
    fn drop(&mut self) {
        self.progress.dropped.store(true, Ordering::SeqCst);
    }
}
impl AsyncRead for InspectWrites {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Pending
    }
}
impl AsyncWrite for InspectWrites {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        input: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.pending {
            self.pending = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.pending = self.delay;
        let position = self.progress.written.load(Ordering::SeqCst);
        let count = input.len().min(self.maximum);
        assert!(count > 0);
        assert_eq!(&input[..count], &self.wire[position..position + count]);
        for (start, original) in &self.payloads {
            let first = position.max(*start);
            let end = (position + count).min(start + original.len());
            if first < end {
                assert_eq!(
                    input[first - position..].as_ptr(),
                    original[first - start..].as_ptr(),
                    "payload copied before AsyncWrite at wire offset {first}"
                );
            }
        }
        self.progress
            .written
            .store(position + count, Ordering::SeqCst);
        Poll::Ready(Ok(count))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn raw_send_forwards_original_payload_storage_through_split_and_short_writes() {
    tokio::time::timeout(Duration::from_secs(20), async {
        for length in [0, 1, 4096, 65536] {
            // Use a nonzero offset into heap storage, rather than a static byte
            // string, to catch both heap-payload copies and slice-offset mistakes.
            let storage = Bytes::from(
                (0..length + 31)
                    .map(|n| (n % 251) as u8)
                    .collect::<Vec<_>>(),
            );
            let payload = storage.slice(17..17 + length);
            for split in [127, 4096] {
                for maximum in [1, 7, usize::MAX] {
                    for delay in [false, true] {
                        let mut wire = Vec::new();
                        append_frame(
                            &mut wire,
                            Frame {
                                id: Id {
                                    stream: 1,
                                    message: 1,
                                },
                                kind: Kind::Invoke,
                                control: false,
                                done: true,
                                data: b"/copy",
                            },
                        )
                        .unwrap();
                        let mut payloads = Vec::new();
                        let mut offset = 0;
                        loop {
                            let end = (offset + split).min(payload.len());
                            let piece = payload.slice(offset..end);
                            append_frame(
                                &mut wire,
                                Frame {
                                    id: Id {
                                        stream: 1,
                                        message: 2,
                                    },
                                    kind: Kind::Message,
                                    control: false,
                                    done: end == payload.len(),
                                    data: &piece,
                                },
                            )
                            .unwrap();
                            payloads.push((wire.len() - piece.len(), piece));
                            offset = end;
                            if offset == payload.len() {
                                break;
                            }
                        }
                        let expected = wire.len();
                        let progress = Arc::new(Progress {
                            written: AtomicUsize::new(0),
                            dropped: AtomicBool::new(false),
                        });
                        let client = Client::attach(
                            InspectWrites {
                                wire,
                                payloads,
                                progress: progress.clone(),
                                maximum,
                                delay,
                                pending: delay,
                            },
                            {
                                let mut options = ConnectionOptions::default();
                                options.split_size = split;
                                options
                            },
                        )
                        .unwrap();
                        let mut stream =
                            client.open("/copy", CallOptions::default()).await.unwrap();
                        stream.send(payload.clone()).await.unwrap();
                        assert_eq!(progress.written.load(Ordering::SeqCst), expected);
                        client.abort();
                        assert!(matches!(stream.finish().await, Err(Error::Shutdown)));
                        assert!(progress.dropped.load(Ordering::SeqCst));
                    }
                }
            }
        }
    })
    .await
    .expect("payload storage audit stalled");
}
