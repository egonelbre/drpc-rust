use bytes::Bytes;
use drpc::{
    CallOptions, Client, ConnectionOptions, Status,
    wire::{Frame, Id, Kind, Limits, Reader, append_frame},
};
use std::{
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};

#[derive(Default)]
struct Gate {
    bytes: AtomicUsize,
    flush: AtomicUsize,
    flushing: AtomicBool,
    dropped: AtomicBool,
    waker: Mutex<Option<Waker>>,
    blocked: tokio::sync::Notify,
}
impl Gate {
    fn wake(&self) {
        if let Some(waker) = self.waker.lock().unwrap().take() {
            waker.wake();
        }
    }
    fn park(&self, cx: &Context<'_>) {
        *self.waker.lock().unwrap() = Some(cx.waker().clone());
        self.blocked.notify_one();
    }
}
struct Transport {
    io: DuplexStream,
    gate: Arc<Gate>,
}
impl Drop for Transport {
    fn drop(&mut self) {
        self.gate.dropped.store(true, Ordering::SeqCst);
    }
}
impl AsyncRead for Transport {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        output: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, output)
    }
}
impl AsyncWrite for Transport {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        input: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let maximum = self.gate.bytes.load(Ordering::SeqCst);
        if maximum == 0 {
            self.gate.park(cx);
            return Poll::Pending;
        }
        let result = Pin::new(&mut self.io).poll_write(cx, &input[..input.len().min(maximum)]);
        if let Poll::Ready(Ok(n)) = result {
            self.gate.bytes.fetch_sub(n, Ordering::SeqCst);
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.gate.flush.load(Ordering::SeqCst) {
            1 => {
                self.gate.flushing.store(true, Ordering::SeqCst);
                self.gate.park(cx);
                Poll::Pending
            }
            2 => {
                self.gate.flushing.store(false, Ordering::SeqCst);
                Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()))
            }
            _ => {
                self.gate.flushing.store(false, Ordering::SeqCst);
                Pin::new(&mut self.io).poll_flush(cx)
            }
        }
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

// Public-interface fault schedules shared by deterministic tests and libFuzzer.
// No driver channels or internal state are inspected. A separate wall-clock
// libFuzzer timeout catches an always-runnable driver that stalls virtual time.
pub async fn exercise(input: &[u8]) {
    tokio::time::timeout(Duration::from_secs(1), async {
        let policy = input.first().copied().unwrap_or(0);
        let gate = Arc::new(Gate::default());
        gate.bytes.store(usize::MAX, Ordering::SeqCst);
        let (io, peer) = tokio::io::duplex(64);
        let (mut read, mut write) = tokio::io::split(peer);
        let reader = tokio::spawn(async move {
            let mut reader = Reader::new(Limits::default()).unwrap();
            let mut total = 0;
            let mut buffer = [0; 128];
            loop {
                let count = read.read(&mut buffer).await.unwrap();
                if count == 0 {
                    break;
                }
                total += count;
                assert!(total <= 8192, "unbounded output from a bounded schedule");
                reader.feed(&buffer[..count]).unwrap();
                while let Some(packet) = reader.next_packet().unwrap() {
                    assert!(packet.data.len() <= 256);
                }
            }
        });
        let client = Client::attach(
            Transport {
                io,
                gate: gate.clone(),
            },
            {
                let mut options = ConnectionOptions::default();
                options.split_size = 1 + usize::from(policy & 7);
                options.soft_cancel = true;
                options.soft_cancel_grace = Duration::from_millis(5);
                options.cancel_write_timeout = Duration::from_millis(5);
                options.shutdown_grace = Duration::from_millis(5);
                options
            },
        )
        .unwrap();
        let cancellation = drpc::Cancellation::new();
        let stream = client
            .open("/faults", {
                let mut options = CallOptions::default();
                options.cancellation = cancellation.clone();
                options.deadline = (policy & 8 != 0)
                    .then(|| tokio::time::Instant::now() + Duration::from_millis(20));
                options
            })
            .await
            .unwrap();
        let (mut send, recv) = stream.split();
        gate.flush.store(1, Ordering::SeqCst);
        if policy & 64 != 0 {
            gate.bytes
                .store(1 + usize::from(policy & 7), Ordering::SeqCst);
        }
        let sender = tokio::spawn(async move {
            let result = match (policy >> 4) & 3 {
                0 => {
                    send.send(Bytes::from_static(b"a bounded message split across frames"))
                        .await
                }
                1 => send.close_send().await,
                2 => send.close().await,
                _ => send.send_error(Status::new(77, "local")).await,
            };
            (result, send)
        });
        let finished_gate = gate.clone();
        let finish = tokio::spawn(async move {
            let result = recv.finish().await;
            assert!(
                !finished_gate.flushing.load(Ordering::SeqCst)
                    || finished_gate.dropped.load(Ordering::SeqCst),
                "finish released a pending flush"
            );
            (result, recv)
        });
        gate.blocked.notified().await;
        let mut message = 0;
        for &event in input.iter().skip(1).take(32) {
            match event % 14 {
                0 => gate.bytes.store(0, Ordering::SeqCst),
                1 => gate
                    .bytes
                    .store(1 + usize::from(event >> 4), Ordering::SeqCst),
                2 => gate.bytes.store(usize::MAX, Ordering::SeqCst),
                3 => gate.flush.store(1, Ordering::SeqCst),
                4 => gate.flush.store(0, Ordering::SeqCst),
                5 => gate.flush.store(2, Ordering::SeqCst),
                6..=9 => {
                    message += 1;
                    let kind = match event % 14 {
                        6 => Kind::Close,
                        7 => Kind::Error,
                        8 => Kind::Cancel,
                        _ => Kind::CloseSend,
                    };
                    let mut bytes = Vec::new();
                    append_frame(
                        &mut bytes,
                        Frame {
                            id: Id { stream: 1, message },
                            kind,
                            control: kind == Kind::Cancel,
                            done: true,
                            data: &Status::new(91, "remote").encode(),
                        },
                    )
                    .unwrap();
                    let _ = tokio::time::timeout(Duration::from_millis(1), write.write_all(&bytes))
                        .await;
                }
                10 => tokio::time::advance(Duration::from_millis(1 + u64::from(event >> 4))).await,
                11 => client.abort(),
                12 => cancellation.cancel(),
                _ => {
                    let _ = write.shutdown().await;
                }
            }
            gate.wake();
            tokio::task::yield_now().await;
        }
        gate.flush.store(0, Ordering::SeqCst);
        gate.bytes.store(usize::MAX, Ordering::SeqCst);
        gate.wake();
        // Every schedule ends through the public supervisor, even when an
        // operation or peer frame was abandoned partway through delivery.
        let _ = client.shutdown().await;
        let (_send_result, send) = sender.await.expect("send task panicked");
        let (first, recv) = finish.await.expect("finish task panicked");
        // Both commands become terminal before the transport parks.
        // Later peer packets, deadline and flush failure cannot replace them.
        match (policy >> 4) & 3 {
            2 => assert!(
                matches!(first, Err(drpc::Error::Closed)),
                "{input:?}: {first:?}"
            ),
            3 => assert!(
                matches!(first, Err(drpc::Error::ErrorSent)),
                "{input:?}: {first:?}"
            ),
            _ => {}
        }
        assert_eq!(format!("{first:?}"), format!("{:?}", recv.finish().await));
        drop((send, recv, write));
        reader.await.expect("peer parser or reader panicked");
        assert!(gate.dropped.load(Ordering::SeqCst));
        assert!(client.is_closed());
    })
    .await
    .expect("fault schedule exceeded bounded teardown");
}
