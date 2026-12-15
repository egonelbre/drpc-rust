use crate::{
    wire::{Id, Kind, Limits, Packet, Reader, Writer},
    *,
};
use bytes::Bytes;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

/// Abort the test binary, naming the test, if it is still running after a
/// minute of real time. A lost driver wakeup otherwise hangs the whole run
/// without saying which test stalled, including under paused Tokio time.
/// Aborting also ends tests running alongside, which is acceptable for a
/// failure that would otherwise only surface as a CI timeout. The caller's
/// location names the test even when it runs on the "main" thread.
#[track_caller]
pub(super) fn hang_guard() -> std::sync::mpsc::Sender<()> {
    let (done, wait) = std::sync::mpsc::channel::<()>();
    let caller = std::panic::Location::caller();
    let thread = std::thread::current();
    let name = format!("{} ({caller})", thread.name().unwrap_or("test"));
    std::thread::spawn(move || {
        if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
            wait.recv_timeout(Duration::from_secs(60))
        {
            // Test output capture would swallow eprintln! before the abort.
            use std::io::Write;
            let _ = writeln!(
                std::io::stderr(),
                "{name} is still running after 60s; aborting"
            );
            std::process::abort();
        }
    });
    done
}

#[cfg(feature = "stats")]
#[tokio::test(start_paused = true)]
async fn stats_count_attempted_frames_once_and_skip_cancelled_suffix() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let stats = stats::Stats::default();
        let gate = Gate::new();
        let (io, peer) = tokio::io::duplex(256);
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions {
                stats: Some(stats.clone()),
                split_size: 2,
                soft_cancel: true,
                soft_cancel_grace: Duration::from_secs(1),
                ..ConnectionOptions::default()
            },
        )
        .unwrap();
        let mut peer = Peer::new(peer);
        let cancel = Cancellation::new();
        let stream = client
            .open(
                "/stats",
                CallOptions {
                    cancellation: cancel.clone(),
                    ..CallOptions::default()
                },
            )
            .await
            .unwrap();
        peer.recv().await;
        let (mut send, recv) = stream.split();
        gate.allow(5);
        let sending = tokio::spawn(async move {
            let result = send.send(Bytes::from_static(b"abcdef")).await;
            (send, result)
        });
        gate.blocked.notified().await;
        assert_eq!(stats.get(b"/stats").unwrap().written, 8);
        for _ in 0..3 {
            gate.allow(0);
            tokio::task::yield_now().await;
        }
        assert_eq!(stats.get(b"/stats").unwrap().written, 8);
        // The remaining four payload bytes have not reached a frame attempt.
        cancel.cancel();
        tokio::task::yield_now().await;
        gate.allow(usize::MAX);
        let (_send, result) = sending.await.unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(peer.recv().await.kind, Kind::Cancel);
        assert_eq!(stats.get(b"/stats").unwrap().written, 8);
        assert!(matches!(recv.finish().await, Err(Error::Cancelled)));
        client.shutdown().await.unwrap();
    })
    .await
    .expect("stats frame accounting stalled");
}

#[cfg(feature = "stats")]
#[tokio::test]
async fn stats_include_payload_of_a_failed_first_frame_attempt() {
    struct FailWrite(DuplexStream);
    impl AsyncRead for FailWrite {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_read(cx, buf)
        }
    }
    impl AsyncWrite for FailWrite {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _bytes: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Poll::Ready(Err(std::io::Error::other("failed write")))
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
    let stats = stats::Stats::default();
    let (io, _peer) = tokio::io::duplex(16);
    let client = Client::attach(
        FailWrite(io),
        ConnectionOptions {
            stats: Some(stats.clone()),
            split_size: 2,
            ..ConnectionOptions::default()
        },
    )
    .unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_secs(1),
            client.open("/stats", CallOptions::default())
        )
        .await
        .unwrap()
        .is_err()
    );
    assert_eq!(
        stats.get(b"/stats"),
        Some(stats::Snapshot {
            read: 0,
            written: 2
        })
    );
}

pub(super) struct Peer {
    io: DuplexStream,
    reader: Reader,
}
impl Peer {
    pub(super) fn into_io(self) -> DuplexStream {
        self.io
    }
    pub(super) fn new(io: DuplexStream) -> Self {
        Self {
            io,
            reader: Reader::new(Limits::default()).unwrap(),
        }
    }
    pub(super) async fn recv(&mut self) -> Packet {
        loop {
            if let Some(packet) = self.reader.next_packet().unwrap() {
                return packet;
            }
            let mut byte = [0];
            self.io.read_exact(&mut byte).await.unwrap();
            self.reader.feed(&byte).unwrap();
        }
    }
    pub(super) async fn send(
        &mut self,
        sid: u64,
        message: u64,
        kind: Kind,
        data: impl Into<Bytes>,
    ) {
        let mut writer = Writer::new(3);
        writer
            .start(Packet {
                id: Id {
                    stream: sid,
                    message,
                },
                kind,
                control: kind == Kind::Cancel,
                data: data.into(),
            })
            .unwrap();
        while !writer.is_empty() {
            let n = writer.remaining().len();
            self.io.write_all(writer.remaining()).await.unwrap();
            writer.advance(n).unwrap();
        }
    }
    pub(super) async fn echo(&mut self, sid: u64) {
        let invoke = self.recv().await;
        assert_eq!(invoke.kind, Kind::Invoke);
        assert_eq!(invoke.id.stream, sid);
        let message = self.recv().await;
        assert_eq!(message.kind, Kind::Message);
        assert_eq!(self.recv().await.kind, Kind::CloseSend);
        self.send(sid, 1, Kind::Message, message.data).await;
        self.send(sid, 2, Kind::CloseSend, Bytes::new()).await;
    }
}

#[tokio::test]
async fn unary_calls_reuse_a_connection_with_one_byte_transport_capacity() {
    let _hang = hang_guard();
    let (io, peer) = tokio::io::duplex(1);
    let client = Client::attach(io, ConnectionOptions::default()).unwrap();
    let server = tokio::spawn(async move {
        let mut peer = Peer::new(peer);
        for id in 1..=3 {
            peer.echo(id).await;
        }
        peer
    });
    for _ in 0..3 {
        assert_eq!(
            client
                .unary(
                    "/echo",
                    CallOptions::default(),
                    Bytes::from_static(b"hello")
                )
                .await
                .unwrap(),
            "hello"
        );
    }
    let _peer = server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn unary_returns_first_response_and_reuses_without_peer_eof() {
    for tail in [None, Some(Kind::Message), Some(Kind::Error)] {
        tokio::time::timeout(Duration::from_secs(2), async {
            let (io, peer) = tokio::io::duplex(256);
            let client = Client::attach(io, ConnectionOptions::default()).unwrap();
            let server = tokio::spawn(async move {
                let mut peer = Peer::new(peer);
                assert_eq!(peer.recv().await.kind, Kind::Invoke);
                assert_eq!(peer.recv().await.kind, Kind::Message);
                assert_eq!(peer.recv().await.kind, Kind::CloseSend);
                peer.send(1, 1, Kind::Message, "first").await;
                if let Some(kind) = tail {
                    let data = if kind == Kind::Error {
                        Status::new(77, "after response").encode()
                    } else {
                        Bytes::from_static(b"extra")
                    };
                    peer.send(1, 2, kind, data).await;
                }
                // A response without a terminal packet needs a client Close.
                // An error may already have terminated the call before Close.
                let mut packet = peer.recv().await;
                if tail != Some(Kind::Error) {
                    assert_eq!(packet.kind, Kind::Close);
                }
                if packet.kind == Kind::Close {
                    assert_eq!(packet.id.stream, 1);
                    packet = peer.recv().await;
                }
                assert_eq!(packet.kind, Kind::Invoke);
                assert_eq!(packet.id.stream, 2);
                assert_eq!(peer.recv().await.kind, Kind::Message);
                assert_eq!(peer.recv().await.kind, Kind::CloseSend);
                peer.send(2, 1, Kind::Message, "reused").await;
                peer.send(2, 2, Kind::CloseSend, Bytes::new()).await;
                peer
            });
            assert_eq!(
                client
                    .unary("/first", CallOptions::default(), Bytes::new())
                    .await
                    .unwrap(),
                "first"
            );
            assert!(client.is_idle(), "unary returned before local I/O cleanup");
            assert_eq!(
                client
                    .unary("/next", CallOptions::default(), Bytes::new())
                    .await
                    .unwrap(),
                "reused"
            );
            let _peer = server.await.unwrap();
            client.shutdown().await.unwrap();
        })
        .await
        .unwrap_or_else(|_| panic!("unary waited for peer EOF with tail {tail:?}"));
    }
}

#[tokio::test]
async fn cancel_control_packet_preserves_connection_for_next_call() {
    let _hang = hang_guard();
    let observer = Arc::new(CancelEvents::default());
    let (io, peer) = tokio::io::duplex(64);
    let options = ConnectionOptions {
        soft_cancel: true,
        observer: Some(observer.clone()),
        ..Default::default()
    };
    let client = Client::attach(io, options).unwrap();
    let server = tokio::spawn(async move {
        let mut peer = Peer::new(peer);
        assert_eq!(peer.recv().await.kind, Kind::Invoke);
        let cancel = peer.recv().await;
        assert_eq!(cancel.kind, Kind::Cancel);
        assert!(cancel.control);
        peer.echo(2).await;
        peer
    });
    let stream = client.open("/wait", CallOptions::default()).await.unwrap();
    stream.cancel();
    assert!(matches!(stream.finish().await, Err(Error::Cancelled)));
    assert_eq!(
        client
            .unary("/echo", CallOptions::default(), Bytes::from_static(b"next"))
            .await
            .unwrap(),
        "next"
    );
    let _peer = server.await.unwrap();
    client.shutdown().await.unwrap();
    assert_eq!(
        *observer.0.lock().unwrap(),
        [crate::observe::CancelOutcome::Clean]
    );
}

#[tokio::test]
async fn remote_close_is_eof_but_finish_retains_closed_status() {
    let _hang = hang_guard();
    let (io, peer) = tokio::io::duplex(64);
    let client = Client::attach(io, ConnectionOptions::default()).unwrap();
    let server = tokio::spawn(async move {
        let mut peer = Peer::new(peer);
        peer.recv().await;
        peer.send(1, 1, Kind::Close, Bytes::new()).await;
        peer
    });
    let mut stream = client.open("/close", CallOptions::default()).await.unwrap();
    assert!(stream.recv().await.unwrap().is_none());
    assert!(matches!(stream.finish().await, Err(Error::Closed)));
    stream.close().await.unwrap();
    let _peer = server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn remote_error_closes_send_with_eof_and_preserves_status() {
    let _hang = hang_guard();
    let (io, peer) = tokio::io::duplex(64);
    let client = Client::attach(io, ConnectionOptions::default()).unwrap();
    let status = Status::new(u64::MAX, "peer error");
    let expected = status.clone();
    let server = tokio::spawn(async move {
        let mut peer = Peer::new(peer);
        peer.recv().await;
        peer.send(1, 1, Kind::Error, status.encode()).await;
        peer
    });
    let mut stream = client.open("/error", CallOptions::default()).await.unwrap();
    assert!(matches!(stream.recv().await,Err(Error::Remote(s)) if s==expected));
    assert!(matches!(
        stream.send(Bytes::new()).await,
        Err(Error::SendClosed)
    ));
    let _peer = server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn dropping_a_queued_open_does_not_consume_stream_id() {
    let _hang = hang_guard();
    let (io, peer) = tokio::io::duplex(64);
    let client = Client::attach(
        io,
        ConnectionOptions {
            soft_cancel: true,
            ..Default::default()
        },
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let mut peer = Peer::new(peer);
        peer.recv().await;
        assert_eq!(peer.recv().await.kind, Kind::Cancel);
        peer.echo(2).await;
        peer
    });
    let stream = client
        .open("/active", CallOptions::default())
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(1),
            client.open("/abandoned", CallOptions::default())
        )
        .await
        .is_err()
    );
    stream.cancel();
    let _ = stream.finish().await;
    assert_eq!(
        client
            .unary("/echo", CallOptions::default(), Bytes::from_static(b"ok"))
            .await
            .unwrap(),
        "ok"
    );
    let _peer = server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn dropped_receive_does_not_lose_the_next_message() {
    let _hang = hang_guard();
    let (io, peer) = tokio::io::duplex(64);
    let client = Client::attach(io, ConnectionOptions::default()).unwrap();
    let (go, wait) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut peer = Peer::new(peer);
        peer.recv().await;
        wait.await.unwrap();
        peer.send(1, 1, Kind::Message, "retained").await;
        peer.send(1, 2, Kind::CloseSend, Bytes::new()).await;
        peer.recv().await;
        peer
    });
    let mut stream = client.open("/recv", CallOptions::default()).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(1), stream.recv())
            .await
            .is_err()
    );
    go.send(()).unwrap();
    assert_eq!(stream.recv().await.unwrap().unwrap(), "retained");
    assert!(stream.recv().await.unwrap().is_none());
    stream.close_send().await.unwrap();
    stream.finish().await.unwrap();
    let _peer = server.await.unwrap();
    client.shutdown().await.unwrap();
}

use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
struct Wedged {
    dropped: Arc<AtomicBool>,
    zero: bool,
}
impl Drop for Wedged {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}
impl AsyncRead for Wedged {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Pending
    }
}
impl AsyncWrite for Wedged {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.zero {
            Poll::Ready(Ok(0))
        } else {
            Poll::Pending
        }
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Pending
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
#[tokio::test(start_paused = true)]
async fn wedged_invoke_is_hard_cancelled_even_with_soft_cancel() {
    let observer = Arc::new(CancelEvents::default());
    let dropped = Arc::new(AtomicBool::new(false));
    let client = Client::attach(
        Wedged {
            dropped: dropped.clone(),
            zero: false,
        },
        ConnectionOptions {
            soft_cancel: true,
            observer: Some(observer.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    let result = client
        .open(
            "/wait",
            CallOptions {
                deadline: Some(tokio::time::Instant::now() + Duration::from_millis(1)),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(result, Err(Error::Deadline)));
    tokio::task::yield_now().await;
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(
        *observer.0.lock().unwrap(),
        [crate::observe::CancelOutcome::BeforeInvoke]
    );
}
#[tokio::test]
async fn zero_byte_write_is_a_sticky_transport_failure() {
    let dropped = Arc::new(AtomicBool::new(false));
    let client = Client::attach(
        Wedged {
            dropped: dropped.clone(),
            zero: true,
        },
        ConnectionOptions::default(),
    )
    .unwrap();
    assert!(
        matches!(client.open("/zero",CallOptions::default()).await,Err(Error::Transport(e)) if e.kind()==std::io::ErrorKind::WriteZero)
    );
    assert!(dropped.load(Ordering::SeqCst));
    assert!(client.open("/again", CallOptions::default()).await.is_err());
}
#[tokio::test(start_paused = true)]
async fn shutdown_aborts_wedged_write_and_full_open_queue() {
    let _hang = hang_guard();
    let dropped = Arc::new(AtomicBool::new(false));
    let client = Client::attach(
        Wedged {
            dropped: dropped.clone(),
            zero: false,
        },
        ConnectionOptions {
            open_capacity: 1,
            shutdown_grace: Duration::from_millis(1),
            ..Default::default()
        },
    )
    .unwrap();
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let c = client.clone();
        tasks.push(tokio::spawn(async move {
            c.open("/wait", CallOptions::default()).await.is_err()
        }));
    }
    tokio::task::yield_now().await;
    client.shutdown().await.unwrap();
    assert!(dropped.load(Ordering::SeqCst));
    for task in tasks {
        assert!(task.await.unwrap());
    }
    client.shutdown().await.unwrap();
}

use std::sync::{Mutex, atomic::AtomicUsize};
struct Gate {
    read_bytes: AtomicUsize,
    remaining: AtomicUsize,
    flush: AtomicUsize,
    waker: Mutex<Option<std::task::Waker>>,
    blocked: tokio::sync::Notify,
    flushed: tokio::sync::Notify,
    dropped: AtomicBool,
}
impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            read_bytes: AtomicUsize::new(0),
            remaining: AtomicUsize::new(usize::MAX),
            flush: AtomicUsize::new(0),
            waker: Mutex::new(None),
            blocked: tokio::sync::Notify::new(),
            flushed: tokio::sync::Notify::new(),
            dropped: AtomicBool::new(false),
        })
    }
    fn allow(&self, n: usize) {
        self.remaining.store(n, Ordering::SeqCst);
        if let Some(w) = self.waker.lock().unwrap().take() {
            w.wake();
        }
    }
}
struct Gated {
    io: DuplexStream,
    gate: Arc<Gate>,
}
impl Drop for Gated {
    fn drop(&mut self) {
        self.gate.dropped.store(true, Ordering::SeqCst);
    }
}
impl AsyncRead for Gated {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.io).poll_read(cx, buf);
        self.gate
            .read_bytes
            .fetch_add(buf.filled().len() - before, Ordering::SeqCst);
        result
    }
}
impl AsyncWrite for Gated {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let allowed = self.gate.remaining.load(Ordering::SeqCst);
        if allowed == 0 {
            *self.gate.waker.lock().unwrap() = Some(cx.waker().clone());
            self.gate.blocked.notify_one();
            return Poll::Pending;
        }
        match Pin::new(&mut self.io).poll_write(cx, &buf[..buf.len().min(allowed)]) {
            Poll::Ready(Ok(n)) => {
                self.gate.remaining.fetch_sub(n, Ordering::SeqCst);
                Poll::Ready(Ok(n))
            }
            other => other,
        }
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.gate.flush.load(Ordering::SeqCst) {
            1 => {
                *self.gate.waker.lock().unwrap() = Some(cx.waker().clone());
                self.gate.blocked.notify_one();
                return Poll::Pending;
            }
            2 => return Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into())),
            _ => {}
        }
        let result = Pin::new(&mut self.io).poll_flush(cx);
        if matches!(result, Poll::Ready(Ok(()))) {
            self.gate.flushed.notify_one();
        }
        result
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[tokio::test(start_paused = true)]
async fn grace_finishes_only_current_frame_then_sends_cancel_and_reuses() {
    let _hang = hang_guard();
    let gate = Gate::new();
    let (io, peer) = tokio::io::duplex(128);
    let client = Client::attach(
        Gated {
            io,
            gate: gate.clone(),
        },
        ConnectionOptions {
            soft_cancel: true,
            soft_cancel_grace: Duration::from_secs(1),
            split_size: 2,
            ..Default::default()
        },
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let mut peer = Peer::new(peer);
        peer.recv().await;
        // Reader discards the partial Message when Cancel advances its ID.
        assert_eq!(peer.recv().await.kind, Kind::Cancel);
        peer.echo(2).await;
        peer
    });
    let cancellation = Cancellation::new();
    let stream = client
        .open(
            "/wait",
            CallOptions {
                cancellation: cancellation.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let (mut send, recv) = stream.split();
    gate.allow(5); // Header and one payload byte: the first two-byte frame is partial.
    let sending = tokio::spawn(async move {
        let result = send.send(Bytes::from_static(b"abcdef")).await;
        (send, result)
    });
    gate.blocked.notified().await;
    cancellation.cancel();
    tokio::task::yield_now().await;
    gate.allow(usize::MAX);
    let (_send, result) = sending.await.unwrap();
    assert!(matches!(result, Err(Error::Cancelled)));
    assert!(matches!(recv.finish().await, Err(Error::Cancelled)));
    assert_eq!(
        client
            .unary("/echo", CallOptions::default(), Bytes::from_static(b"ok"))
            .await
            .unwrap(),
        "ok"
    );
    let _peer = server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn grace_bounds_a_cancel_write_that_never_wakes() {
    let _hang = hang_guard();
    let observer = Arc::new(CancelEvents::default());
    let gate = Gate::new();
    let (io, peer) = tokio::io::duplex(128);
    let client = Client::attach(
        Gated {
            io,
            gate: gate.clone(),
        },
        ConnectionOptions {
            soft_cancel: true,
            observer: Some(observer.clone()),
            soft_cancel_grace: Duration::from_millis(10),
            ..Default::default()
        },
    )
    .unwrap();
    let mut peer = Peer::new(peer);
    let stream = client.open("/wait", CallOptions::default()).await.unwrap();
    peer.recv().await;
    gate.allow(0);
    stream.cancel();
    assert!(matches!(stream.finish().await, Err(Error::Cancelled)));
    assert!(gate.dropped.load(Ordering::SeqCst));
    assert!(client.open("/again", CallOptions::default()).await.is_err());
    assert_eq!(
        *observer.0.lock().unwrap(),
        [crate::observe::CancelOutcome::TimedOut]
    );
}

#[tokio::test(start_paused = true)]
async fn dropped_send_future_still_delivers_accepted_message() {
    let _hang = hang_guard();
    let gate = Gate::new();
    let (io, peer) = tokio::io::duplex(128);
    let client = Client::attach(
        Gated {
            io,
            gate: gate.clone(),
        },
        ConnectionOptions::default(),
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let mut peer = Peer::new(peer);
        peer.recv().await;
        assert_eq!(peer.recv().await.data, "accepted");
        assert_eq!(peer.recv().await.kind, Kind::CloseSend);
        peer.send(1, 1, Kind::CloseSend, Bytes::new()).await;
        peer.echo(2).await;
        peer
    });
    let mut stream = client.open("/send", CallOptions::default()).await.unwrap();
    gate.allow(2);
    assert!(
        tokio::time::timeout(
            Duration::from_millis(1),
            stream.send(Bytes::from_static(b"accepted"))
        )
        .await
        .is_err()
    );
    gate.allow(usize::MAX);
    stream.close_send().await.unwrap();
    stream.finish().await.unwrap();
    assert_eq!(
        client
            .unary("/echo", CallOptions::default(), Bytes::from_static(b"ok"))
            .await
            .unwrap(),
        "ok"
    );
    let _peer = server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn sending_task_can_drop_its_half_while_receiving_task_continues() {
    let _hang = hang_guard();
    let (io, peer) = tokio::io::duplex(64);
    let client = Client::attach(io, ConnectionOptions::default()).unwrap();
    let (release, wait) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut peer = Peer::new(peer);
        peer.recv().await;
        assert_eq!(peer.recv().await.kind, Kind::CloseSend);
        wait.await.unwrap();
        for i in 1..=3 {
            peer.send(1, i, Kind::Message, Bytes::from_static(b"response"))
                .await;
        }
        peer.send(1, 4, Kind::CloseSend, Bytes::new()).await;
        peer
    });
    let stream = client
        .open("/stream", CallOptions::default())
        .await
        .unwrap();
    let (mut tx, mut rx) = stream.split();
    tokio::spawn(async move {
        tx.close_send().await.unwrap();
    })
    .await
    .unwrap();
    release.send(()).unwrap();
    let receiving = tokio::spawn(async move {
        let mut count = 0;
        while let Some(message) = rx.recv().await.unwrap() {
            assert_eq!(message, "response");
            count += 1;
        }
        rx.finish().await.unwrap();
        count
    });
    assert_eq!(receiving.await.unwrap(), 3);
    let _peer = server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn dropped_terminal_futures_complete_on_the_wire() {
    let _hang = hang_guard();
    for kind in [Kind::CloseSend, Kind::Close, Kind::Error] {
        let gate = Gate::new();
        let (io, peer) = tokio::io::duplex(128);
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions::default(),
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let mut peer = Peer::new(peer);
            peer.recv().await;
            assert_eq!(peer.recv().await.kind, kind);
            if kind == Kind::CloseSend {
                peer.send(1, 1, Kind::CloseSend, Bytes::new()).await;
            }
            peer.echo(2).await;
            peer
        });
        let mut stream = client
            .open("/terminal", CallOptions::default())
            .await
            .unwrap();
        gate.allow(2);
        let operation = async {
            match kind {
                Kind::CloseSend => stream.close_send().await,
                Kind::Close => stream.close().await,
                _ => stream.send_error(Status::new(12, "error")).await,
            }
        };
        assert!(
            tokio::time::timeout(Duration::from_millis(1), operation)
                .await
                .is_err()
        );
        gate.allow(usize::MAX);
        let _ = stream.finish().await;
        assert_eq!(
            client
                .unary("/echo", CallOptions::default(), Bytes::from_static(b"ok"))
                .await
                .unwrap(),
            "ok"
        );
        let _peer = server.await.unwrap();
        client.shutdown().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn cancellation_still_tears_down_a_terminal_write_before_finished() {
    for stall_flush in [false, true] {
        for grace in [Duration::ZERO, Duration::from_secs(2)] {
            for kind in [Kind::Close, Kind::Error, Kind::CloseSend] {
                for use_deadline in [false, true] {
                    let gate = Gate::new();
                    let observer = Arc::new(CancelEvents::default());
                    let (io, peer) = tokio::io::duplex(128);
                    let client = Client::attach(
                        Gated {
                            io,
                            gate: gate.clone(),
                        },
                        ConnectionOptions {
                            soft_cancel: true,
                            soft_cancel_grace: grace,
                            observer: Some(observer.clone()),
                            ..Default::default()
                        },
                    )
                    .unwrap();
                    let mut peer = Peer::new(peer);
                    let cancellation = Cancellation::new();
                    let options = CallOptions {
                        cancellation: cancellation.clone(),
                        deadline: use_deadline
                            .then(|| tokio::time::Instant::now() + Duration::from_millis(50)),
                        ..Default::default()
                    };
                    let mut stream = client.open("/terminal", options).await.unwrap();
                    peer.recv().await;
                    // Make CloseSend terminal too by receiving the peer's half-close first.
                    if kind == Kind::CloseSend {
                        peer.send(1, 1, Kind::CloseSend, Bytes::new()).await;
                        assert!(stream.recv().await.unwrap().is_none());
                    }
                    if stall_flush {
                        gate.flush.store(1, Ordering::SeqCst);
                    } else {
                        gate.allow(0);
                    }
                    let operation = async {
                        match kind {
                            Kind::Close => stream.close().await,
                            Kind::CloseSend => stream.close_send().await,
                            _ => stream.send_error(Status::new(12, "error")).await,
                        }
                    };
                    assert!(
                        tokio::time::timeout(Duration::from_millis(1), operation)
                            .await
                            .is_err()
                    );
                    if !use_deadline {
                        cancellation.cancel();
                    }
                    let result = tokio::time::timeout(Duration::from_secs(1), stream.finish())
                        .await
                        .expect("terminal write must tear down without waiting for grace");
                    match (kind, result) {
                        (Kind::Close, Err(Error::Closed))
                        | (Kind::Error, Err(Error::ErrorSent))
                        | (Kind::CloseSend, Ok(())) => {}
                        (_, result) => {
                            panic!("first terminal outcome changed: {kind:?} {result:?}")
                        }
                    }
                    assert!(gate.dropped.load(Ordering::SeqCst));
                    assert!(client.is_closed());
                    assert_eq!(*observer.0.lock().unwrap(), [observe::CancelOutcome::Busy]);
                    let _ = client.shutdown().await;
                }
            }
        }
    }
}

#[tokio::test]
async fn dropping_receive_half_keeps_send_half_usable() {
    let _hang = hang_guard();
    let (io, peer) = tokio::io::duplex(64);
    let client = Client::attach(io, ConnectionOptions::default()).unwrap();
    let (sent, wait) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut peer = Peer::new(peer);
        peer.recv().await;
        peer.send(1, 1, Kind::Message, "discarded").await;
        sent.send(()).unwrap();
        assert_eq!(peer.recv().await.data, "still sending");
        assert_eq!(peer.recv().await.kind, Kind::CloseSend);
        peer.send(1, 2, Kind::CloseSend, Bytes::new()).await;
        peer
    });
    let stream = client
        .open("/stream", CallOptions::default())
        .await
        .unwrap();
    let (mut tx, rx) = stream.split();
    drop(rx);
    wait.await.unwrap();
    tokio::task::yield_now().await;
    tx.send(Bytes::from_static(b"still sending")).await.unwrap();
    tx.close_send().await.unwrap();
    let _peer = server.await.unwrap();
    client.shutdown().await.unwrap();
}

#[cfg(feature = "server")]
fn echo_mux() -> Arc<Mux> {
    let mut mux = Mux::new();
    mux.register("/echo", |_, mut stream| async move {
        while let Some(bytes) = stream
            .recv()
            .await
            .map_err(|e| Status::new(0, e.to_string()))?
        {
            stream
                .send(bytes)
                .await
                .map_err(|e| Status::new(0, e.to_string()))?;
        }
        Ok(())
    })
    .unwrap();
    Arc::new(mux)
}
#[cfg(feature = "server")]
#[tokio::test]
async fn rust_client_and_server_stream_and_reuse() {
    let _hang = hang_guard();
    let (a, b) = tokio::io::duplex(1);
    let server = tokio::spawn(serve_connection(b, echo_mux(), ServerOptions::default()));
    let client = Client::attach(a, ConnectionOptions::default()).unwrap();
    for _ in 0..3 {
        assert_eq!(
            client
                .unary(
                    "/echo",
                    CallOptions::default(),
                    Bytes::from_static(b"hello")
                )
                .await
                .unwrap(),
            "hello"
        );
    }
    let stream = client.open("/echo", CallOptions::default()).await.unwrap();
    let (mut send, mut recv) = stream.split();
    let sender = tokio::spawn(async move {
        for _ in 0..10 {
            send.send(Bytes::from_static(b"stream")).await.unwrap();
        }
        send.close_send().await.unwrap();
    });
    let receiver = tokio::spawn(async move {
        let mut count = 0;
        while let Some(message) = recv.recv().await.unwrap() {
            assert_eq!(message, "stream");
            count += 1;
        }
        recv.finish().await.unwrap();
        count
    });
    sender.await.unwrap();
    assert_eq!(receiver.await.unwrap(), 10);
    client.shutdown().await.unwrap();
    server.await.unwrap().unwrap();
}
#[cfg(feature = "server")]
#[tokio::test]
async fn server_metadata_is_paired_and_handler_errors_allow_reuse() {
    let _hang = hang_guard();
    let mut mux = Mux::new();
    mux.register("/metadata", |ctx, mut stream| async move {
        let value = ctx
            .metadata
            .get(b"key".as_slice())
            .cloned()
            .unwrap_or_default();
        while stream
            .recv()
            .await
            .map_err(|e| Status::new(0, e.to_string()))?
            .is_some()
        {}
        stream
            .send(value)
            .await
            .map_err(|e| Status::new(0, e.to_string()))?;
        Ok(())
    })
    .unwrap();
    mux.register("/error", |_, _| async {
        Err(Status::new(123, "intentional"))
    })
    .unwrap();
    let (a, b) = tokio::io::duplex(128);
    let server = tokio::spawn(serve_connection(b, Arc::new(mux), ServerOptions::default()));
    let client = Client::attach(a, ConnectionOptions::default()).unwrap();
    let mut options = CallOptions::default();
    options
        .metadata
        .insert(Bytes::from_static(b"key"), Bytes::from_static(b"value"));
    assert_eq!(
        client
            .unary("/metadata", options, Bytes::new())
            .await
            .unwrap(),
        "value"
    );
    let mut stream = client.open("/error", CallOptions::default()).await.unwrap();
    assert!(matches!(stream.recv().await,Err(Error::Remote(s)) if s.code==123));
    let _ = stream.finish().await;
    assert!(
        client
            .unary("/metadata", CallOptions::default(), Bytes::new())
            .await
            .unwrap()
            .is_empty()
    );
    client.shutdown().await.unwrap();
    server.await.unwrap().unwrap();
}
#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn server_shutdown_aborts_a_wedged_handler() {
    let _hang = hang_guard();
    let dropped = Arc::new(AtomicBool::new(false));
    let started = Arc::new(tokio::sync::Notify::new());
    let mut mux = Mux::new();
    let d = dropped.clone();
    let s = started.clone();
    mux.register("/wait", move |_, _| {
        let d = d.clone();
        let s = s.clone();
        async move {
            struct Guard(Arc<AtomicBool>);
            impl Drop for Guard {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let _guard = Guard(d);
            s.notify_one();
            std::future::pending::<()>().await;
            Ok(())
        }
    })
    .unwrap();
    let shutdown = Cancellation::new();
    let (a, b) = tokio::io::duplex(64);
    let server = tokio::spawn(serve_connection(
        b,
        Arc::new(mux),
        ServerOptions {
            connection: ConnectionOptions {
                shutdown_grace: Duration::from_millis(1),
                ..Default::default()
            },
            shutdown: shutdown.clone(),
        },
    ));
    let client = Client::attach(a, ConnectionOptions::default()).unwrap();
    let stream = client.open("/wait", CallOptions::default()).await.unwrap();
    started.notified().await;
    shutdown.cancel();
    server.await.unwrap().unwrap();
    assert!(dropped.load(Ordering::SeqCst));
    assert!(stream.finish().await.is_err());
}

#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn shutdown_interrupts_blocked_delivery_and_write() {
    let _hang = hang_guard();
    let mut mux = Mux::new();
    mux.register("/blocked", |_, mut stream| async move {
        stream.send(Bytes::from_static(b"reply")).await.unwrap();
        Ok(())
    })
    .unwrap();
    let shutdown = Cancellation::new();
    let gate = Gate::new();
    gate.allow(0);
    // The pipe holds exactly one empty packet with small IDs.
    let (io, peer) = tokio::io::duplex(4);
    let server = tokio::spawn(serve_connection(
        Gated {
            io,
            gate: gate.clone(),
        },
        Arc::new(mux),
        ServerOptions {
            connection: ConnectionOptions {
                shutdown_grace: Duration::from_millis(5),
                ..Default::default()
            },
            shutdown: shutdown.clone(),
        },
    ));
    let mut peer = Peer::new(peer);
    peer.send(1, 1, Kind::Invoke, "/blocked").await;
    gate.blocked.notified().await;
    // The first message fills the queue. The second blocks delivery, so
    // Cancel stays in the pipe even though the handler is still sending.
    peer.send(1, 2, Kind::Message, "").await;
    peer.send(1, 3, Kind::Message, "").await;
    peer.send(1, 4, Kind::Cancel, "").await;
    assert!(
        tokio::time::timeout(Duration::from_millis(1), peer.io.write(&[0]))
            .await
            .is_err()
    );
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(1), server)
        .await
        .expect("shutdown waited for peer I/O")
        .unwrap()
        .unwrap();
    assert!(gate.dropped.load(Ordering::SeqCst));
}

#[cfg(feature = "server")]
#[tokio::test]
async fn handler_completion_does_not_overtake_an_enqueued_send() {
    let _hang = hang_guard();
    use std::future::{Future, poll_fn};
    let mut mux = Mux::new();
    mux.register("/accepted", |_, mut stream| async move {
        {
            let mut sending = std::pin::pin!(stream.send(Bytes::from_static(b"accepted")));
            poll_fn(|cx| {
                assert!(sending.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        } // Accepted by the channel, but no acknowledgment was awaited.
        Ok(())
    })
    .unwrap();
    let (a, b) = tokio::io::duplex(64);
    let server = tokio::spawn(serve_connection(b, Arc::new(mux), ServerOptions::default()));
    let client = Client::attach(a, ConnectionOptions::default()).unwrap();
    let mut stream = client
        .open("/accepted", CallOptions::default())
        .await
        .unwrap();
    stream.close_send().await.unwrap();
    assert_eq!(stream.recv().await.unwrap().unwrap(), "accepted");
    assert!(stream.recv().await.unwrap().is_none());
    stream.finish().await.unwrap();
    client.shutdown().await.unwrap();
    server.await.unwrap().unwrap();
}

#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn handler_return_does_not_repeat_close_send() {
    let mut mux = Mux::new();
    mux.register("/half", |_, mut stream| async move {
        stream.close_send().await.unwrap();
        Ok(())
    })
    .unwrap();
    let (a, b) = tokio::io::duplex(128);
    let server = tokio::spawn(serve_connection(b, Arc::new(mux), ServerOptions::default()));
    let mut peer = Peer::new(a);
    peer.send(1, 1, Kind::Invoke, "/half").await;
    assert_eq!(peer.recv().await.kind, Kind::CloseSend);
    // Keep the request side open until the driver handles the return.
    let packet = tokio::time::timeout(Duration::from_millis(100), peer.recv()).await;
    assert!(packet.is_err(), "unexpected second packet: {packet:?}");
    peer.send(1, 2, Kind::CloseSend, "").await;
    drop(peer);
    server.await.unwrap().unwrap();
}

#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn half_closed_handler_drains_requests_before_returning() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let (done, mut completed) = tokio::sync::mpsc::channel(1);
        let mut mux = Mux::new();
        mux.register("/drain", move |_, mut stream| {
            let done = done.clone();
            async move {
                stream.close_send().await.unwrap();
                let mut received = Vec::new();
                while let Some(message) = stream.recv().await.unwrap() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    received.push(message);
                }
                done.send(received).await.unwrap();
                Ok(())
            }
        })
        .unwrap();
        let (io, peer) = tokio::io::duplex(256);
        let server = tokio::spawn(serve_connection(
            io,
            Arc::new(mux),
            ServerOptions::default(),
        ));
        let client = Client::attach(peer, ConnectionOptions::default()).unwrap();
        let mut stream = client.open("/drain", CallOptions::default()).await.unwrap();
        let messages =
            ["one", "two", "three", "four", "five"].map(|s| Bytes::from_static(s.as_bytes()));
        for message in &messages {
            stream.send(message.clone()).await.unwrap();
        }
        stream.close_send().await.unwrap();
        stream.finish().await.unwrap();
        assert_eq!(completed.recv().await.unwrap(), messages);
        client.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .expect("terminal stream aborted request processing");
}

#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn terminal_handler_can_await_cleanup() {
    for kind in [Kind::CloseSend, Kind::Close, Kind::Error, Kind::Cancel] {
        tokio::time::timeout(Duration::from_secs(1), async {
            let cleaned = Cancellation::new();
            let mut mux = Mux::new();
            mux.register("/cleanup", {
                let cleaned = cleaned.clone();
                move |ctx, mut stream| {
                    let cleaned = cleaned.clone();
                    async move {
                        match kind {
                            Kind::CloseSend => stream.close_send().await.unwrap(),
                            Kind::Close => stream.close().await.unwrap(),
                            Kind::Error => {
                                stream.send_error(Status::new(77, "done")).await.unwrap()
                            }
                            Kind::Cancel => {}
                            _ => unreachable!(),
                        }
                        ctx.cancellation.cancelled().await;
                        tokio::time::sleep(Duration::from_millis(1)).await;
                        cleaned.cancel();
                        Ok(())
                    }
                }
            })
            .unwrap();
            let (io, peer) = tokio::io::duplex(256);
            let server = tokio::spawn(serve_connection(
                io,
                Arc::new(mux),
                ServerOptions::default(),
            ));
            let mut peer = Peer::new(peer);
            peer.send(1, 1, Kind::Invoke, Bytes::from_static(b"/cleanup"))
                .await;
            if kind == Kind::Cancel {
                peer.send(1, 2, Kind::Cancel, Bytes::new()).await;
            } else {
                peer.send(1, 2, Kind::CloseSend, Bytes::new()).await;
                assert_eq!(peer.recv().await.kind, kind);
            }
            cleaned.cancelled().await;
            drop(peer);
            server.await.unwrap().unwrap();
        })
        .await
        .unwrap_or_else(|_| panic!("{kind:?} aborted async handler cleanup"));
    }
}

#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn dropping_both_server_halves_keeps_the_handler_result() {
    let _hang = hang_guard();
    let mut mux = Mux::new();
    mux.register("/status", |ctx, stream| async move {
        drop(stream.split());
        // Give the driver a turn before the handler supplies its status.
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(!ctx.cancellation.is_cancelled());
        Err(Status::new(77, "handler result"))
    })
    .unwrap();
    let (io, peer) = tokio::io::duplex(128);
    let server = tokio::spawn(serve_connection(
        peer,
        Arc::new(mux),
        ServerOptions::default(),
    ));
    let client = Client::attach(io, ConnectionOptions::default()).unwrap();
    let stream = client
        .open("/status", CallOptions::default())
        .await
        .unwrap();
    assert!(matches!(stream.finish().await, Err(Error::Remote(status))
        if status == Status::new(77, "handler result")));
    client.shutdown().await.unwrap();
    server.await.unwrap().unwrap();
}

#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn commands_queued_before_a_peer_terminal_are_answered() {
    for kind in [Kind::Close, Kind::Error, Kind::Cancel] {
        check_handler_send(kind, false).await;
        check_handler_send(kind, true).await;
    }

    async fn check_handler_send(kind: Kind, full: bool) {
        tokio::time::timeout(Duration::from_secs(1), async {
            let queued = Cancellation::new();
            let returned = Cancellation::new();
            let mut mux = Mux::new();
            mux.register("/queued", {
                let queued = queued.clone();
                let returned = returned.clone();
                move |_, mut stream| {
                    let queued = queued.clone();
                    let returned = returned.clone();
                    async move {
                        // The first message becomes the pending write behind
                        // the closed gate; dropping its future keeps it.
                        let first = Bytes::from_static(b"first");
                        let sending = stream.send(first);
                        assert!(
                            tokio::time::timeout(Duration::from_millis(1), sending)
                                .await
                                .is_err()
                        );
                        if full {
                            // Drop the reply but leave the command in the only
                            // queue slot. The next send must wait for capacity.
                            assert!(
                                tokio::time::timeout(
                                    Duration::from_millis(1),
                                    stream.send("queued".into())
                                )
                                .await
                                .is_err()
                            );
                        }
                        queued.cancel();
                        // Peer termination must wake both a queued send and a
                        // send still waiting to enter the queue.
                        assert!(stream.send("waiting".into()).await.is_err());
                        returned.cancel();
                        Ok(())
                    }
                }
            })
            .unwrap();
            let gate = Gate::new();
            gate.allow(0);
            let (io, peer) = tokio::io::duplex(256);
            let server = tokio::spawn(serve_connection(
                Gated {
                    io,
                    gate: gate.clone(),
                },
                Arc::new(mux),
                ServerOptions::default(),
            ));
            let mut peer = Peer::new(peer);
            peer.send(1, 1, Kind::Invoke, Bytes::from_static(b"/queued"))
                .await;
            queued.cancelled().await;
            peer.send(1, 2, kind, Bytes::new()).await;
            gate.allow(usize::MAX);
            assert_eq!(peer.recv().await.data, Bytes::from_static(b"first"));
            // Closing the peer would abort the handler, hiding a stuck send.
            returned.cancelled().await;
            drop(peer);
            server.await.unwrap().unwrap();
        })
        .await
        .unwrap_or_else(|_| panic!("{kind:?} left a handler blocked (full={full})"));
    }
}

#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn handler_finish_waits_for_io_but_not_its_own_return() {
    for shutdown_during_cleanup in [false, true] {
        tokio::time::timeout(Duration::from_secs(2), async {
            let finished = Cancellation::new();
            let release = Cancellation::new();
            let next_started = Cancellation::new();
            let events = Arc::new(TimedEvents::default());
            let mut mux = Mux::new();
            mux.register("/finish", {
                let finished = finished.clone();
                let release = release.clone();
                move |ctx, stream| {
                    let finished = finished.clone();
                    let release = release.clone();
                    async move {
                        let (mut send, recv) = stream.split();
                        let closing = tokio::spawn(async move { send.close_send().await });
                        ctx.cancellation.cancelled().await;
                        recv.finish().await.unwrap();
                        closing.await.unwrap().unwrap();
                        finished.cancel();
                        release.cancelled().await;
                        Ok(())
                    }
                }
            })
            .unwrap();
            mux.register("/next", {
                let next_started = next_started.clone();
                move |_, mut stream| {
                    next_started.cancel();
                    async move {
                        stream.send(Bytes::from_static(b"next")).await.unwrap();
                        Ok(())
                    }
                }
            })
            .unwrap();
            let shutdown = Cancellation::new();
            let gate = Gate::new();
            gate.flush.store(1, Ordering::SeqCst);
            let (io, peer) = tokio::io::duplex(256);
            let server = tokio::spawn(serve_connection(
                Gated {
                    io,
                    gate: gate.clone(),
                },
                Arc::new(mux),
                ServerOptions {
                    connection: ConnectionOptions {
                        observer: Some(events.clone()),
                        shutdown_grace: Duration::from_millis(5),
                        ..Default::default()
                    },
                    shutdown: shutdown.clone(),
                },
            ));
            let client = Client::attach(peer, ConnectionOptions::default()).unwrap();
            let mut stream = client
                .open("/finish", CallOptions::default())
                .await
                .unwrap();
            stream.close_send().await.unwrap();
            gate.blocked.notified().await;
            assert!(
                tokio::time::timeout(Duration::from_millis(1), finished.cancelled())
                    .await
                    .is_err()
            );
            assert!(events.finishes.lock().unwrap().is_empty());
            gate.flush.store(0, Ordering::SeqCst);
            gate.allow(usize::MAX);
            finished.cancelled().await;
            stream.finish().await.unwrap();
            // The lifecycle event still includes handler cleanup; stream I/O
            // completion is independently available to the handler itself.
            assert!(events.finishes.lock().unwrap().is_empty());

            if shutdown_during_cleanup {
                shutdown.cancel();
                server.await.unwrap().unwrap();
                assert!(gate.dropped.load(Ordering::SeqCst));
                assert_eq!(events.finishes.lock().unwrap().len(), 1);
                stream.finish().await.unwrap();
                let _ = client.shutdown().await;
            } else {
                let mut next = client.open("/next", CallOptions::default()).await.unwrap();
                next.close_send().await.unwrap();
                assert!(
                    tokio::time::timeout(Duration::from_millis(1), next_started.cancelled())
                        .await
                        .is_err()
                );
                release.cancel();
                assert_eq!(next.recv().await.unwrap().unwrap(), "next");
                assert!(next.recv().await.unwrap().is_none());
                next.finish().await.unwrap();
                client.shutdown().await.unwrap();
                server.await.unwrap().unwrap();
                assert_eq!(events.finishes.lock().unwrap().len(), 2);
            }
        })
        .await
        .expect("handler finish blocked cleanup or admitted the next RPC too early");
    }
}

#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn draining_server_rejects_new_invoke_without_running_handler() {
    let _hang = hang_guard();
    let started = Arc::new(tokio::sync::Notify::new());
    let called = Arc::new(AtomicBool::new(false));
    let mut mux = Mux::new();
    let s = started.clone();
    mux.register("/wait", move |ctx, _| {
        let s = s.clone();
        async move {
            s.notify_one();
            ctx.cancellation.cancelled().await;
            Ok(())
        }
    })
    .unwrap();
    let c = called.clone();
    mux.register("/new", move |_, _| {
        c.store(true, Ordering::SeqCst);
        async { Ok(()) }
    })
    .unwrap();
    let shutdown = Cancellation::new();
    let (io, peer) = tokio::io::duplex(128);
    let server = tokio::spawn(serve_connection(
        io,
        Arc::new(mux),
        ServerOptions {
            shutdown: shutdown.clone(),
            ..Default::default()
        },
    ));
    let mut peer = Peer::new(peer);
    peer.send(1, 1, Kind::Invoke, "/wait").await;
    started.notified().await;
    shutdown.cancel();
    tokio::task::yield_now().await;
    peer.send(2, 1, Kind::Invoke, "/new").await;
    let packet = peer.recv().await;
    assert_eq!(packet.kind, Kind::Error);
    assert_eq!(
        Status::decode(&packet.data),
        Status::new(0, "server shutting down")
    );
    server.await.unwrap().unwrap();
    assert!(!called.load(Ordering::SeqCst));
}

#[cfg(feature = "server")]
#[tokio::test]
async fn server_propagates_driver_panic() {
    struct PanicReader;
    impl AsyncRead for PanicReader {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            panic!("transport read panicked")
        }
    }
    let task = tokio::spawn(serve_connection(
        tokio::io::join(PanicReader, tokio::io::sink()),
        Arc::new(Mux::new()),
        ServerOptions::default(),
    ));
    let panic = task.await.unwrap_err().into_panic();
    assert_eq!(
        panic.downcast_ref::<&str>(),
        Some(&"transport read panicked")
    );
}

#[cfg(feature = "server")]
#[tokio::test]
async fn handler_panic_reports_status_and_closes_connection() {
    let _hang = hang_guard();
    let mut mux = Mux::new();
    mux.register("/panic", |_, _| async {
        panic!("test handler panic");
        #[allow(unreachable_code)]
        Ok(())
    })
    .unwrap();
    let (a, b) = tokio::io::duplex(128);
    let server = tokio::spawn(serve_connection(b, Arc::new(mux), ServerOptions::default()));
    let client = Client::attach(a, ConnectionOptions::default()).unwrap();
    let mut stream = client.open("/panic", CallOptions::default()).await.unwrap();
    assert!(matches!(stream.recv().await,Err(Error::Remote(s)) if s.message=="handler panicked"));
    assert!(server.await.unwrap().is_err());
    assert!(client.open("/again", CallOptions::default()).await.is_err());
}

#[test]
fn invalid_runtime_configuration_returns_errors_instead_of_panicking() {
    let io = || Wedged {
        dropped: Arc::new(AtomicBool::new(false)),
        zero: false,
    };
    assert!(matches!(
        Client::attach(io(), ConnectionOptions::default()),
        Err(Error::Configuration(_))
    ));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let _entered = runtime.enter();
    for options in [
        ConnectionOptions {
            max_frame_size: 7,
            max_message_size: 7,
            ..Default::default()
        },
        ConnectionOptions {
            open_capacity: usize::MAX,
            ..Default::default()
        },
        ConnectionOptions {
            soft_cancel_grace: Duration::MAX,
            ..Default::default()
        },
        ConnectionOptions {
            max_buffered_bytes: 0,
            ..Default::default()
        },
    ] {
        assert!(matches!(options.limits(), Err(Error::Configuration(_))));
        assert!(matches!(
            Client::attach(io(), options),
            Err(Error::Configuration(_))
        ));
    }
}

struct AlwaysReady {
    invoked: bool,
    message: u64,
    reads: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
}
impl Drop for AlwaysReady {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}
impl AsyncRead for AlwaysReady {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if !self.invoked {
            return Poll::Pending;
        }
        self.message += 1;
        self.reads.fetch_add(1, Ordering::SeqCst);
        let mut frame = vec![255, 1];
        crate::wire::append_varint(&mut frame, self.message);
        frame.push(0);
        buffer.put_slice(&frame);
        Poll::Ready(Ok(()))
    }
}
impl AsyncWrite for AlwaysReady {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Poll::Ready(Ok(data.len()))
    }
    fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.invoked = true;
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
#[tokio::test(start_paused = true)]
async fn always_ready_io_cannot_starve_reads_or_termination() {
    let _hang = hang_guard();
    for cause in ["deadline", "cancel", "shutdown"] {
        let dropped = Arc::new(AtomicBool::new(false));
        let reads = Arc::new(AtomicUsize::new(0));
        let client = Client::attach(
            AlwaysReady {
                invoked: false,
                message: 0,
                reads: reads.clone(),
                dropped: dropped.clone(),
            },
            ConnectionOptions {
                shutdown_grace: Duration::ZERO,
                ..Default::default()
            },
        )
        .unwrap();
        let cancellation = Cancellation::new();
        let stream = client
            .open(
                "/busy",
                CallOptions {
                    deadline: (cause == "deadline")
                        .then(|| tokio::time::Instant::now() + Duration::from_millis(10)),
                    cancellation: cancellation.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let reads_before_sending = reads.load(Ordering::SeqCst);
        let (mut send, recv) = stream.split();
        let sending = Arc::new(tokio::sync::Notify::new());
        let ready = sending.clone();
        let sender = tokio::spawn(async move {
            let mut sent = 0;
            while send.send(Bytes::from_static(b"busy")).await.is_ok() {
                sent += 1;
                if sent == 32 {
                    ready.notify_one();
                }
            }
            sent
        });
        // Prove that commands and writes are progressing under continuous ready
        // reads before asking the driver to terminate. No sleep infers readiness.
        sending.notified().await;
        assert!(
            reads.load(Ordering::SeqCst) > reads_before_sending,
            "reads starved: {cause}"
        );
        match cause {
            "deadline" => tokio::time::advance(Duration::from_millis(10)).await,
            "cancel" => cancellation.cancel(),
            _ => client.shutdown().await.unwrap(),
        }
        let result = recv.finish().await;
        assert!(
            matches!(
                (cause, &result),
                ("deadline", Err(Error::Deadline))
                    | ("cancel", Err(Error::Cancelled))
                    | ("shutdown", Err(Error::Shutdown))
            ),
            "{cause}: {result:?}"
        );
        assert!(sender.await.unwrap() >= 32);
        assert!(dropped.load(Ordering::SeqCst));
    }
}

#[tokio::test]
async fn observer_reports_balanced_lifecycle_and_exact_wire_counts() {
    let _hang = hang_guard();
    use crate::observe::{Event, Observer};
    use std::sync::{Arc, Mutex};
    #[derive(Debug, Default)]
    struct Events(Mutex<Vec<(u8, usize)>>);
    impl Observer for Events {
        fn event(&self, event: &Event<'_>) {
            let value = match event {
                Event::Connected => (0, 0),
                Event::CallStarted { stream, path, role } => {
                    assert_eq!(*path, b"/echo");
                    assert_eq!(*role, crate::observe::Role::Client);
                    (1, *stream as usize)
                }
                Event::CallFinished { stream, result, .. } => {
                    assert!(result.is_ok());
                    (2, *stream as usize)
                }
                Event::SoftCancelled { .. } => panic!("unexpected cancellation"),
                Event::Read { bytes } => (3, *bytes),
                Event::Written { bytes } => (4, *bytes),
                Event::Disconnected { .. } => (5, 0),
            };
            self.0.lock().unwrap().push(value);
        }
    }
    let events = Arc::new(Events::default());
    let (io, peer) = tokio::io::duplex(1);
    let client = Client::attach(
        io,
        ConnectionOptions {
            observer: Some(events.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let mut peer = Peer::new(peer);
        peer.echo(1).await;
        peer.echo(2).await;
        peer
    });
    for _ in 0..2 {
        assert_eq!(
            client
                .unary("/echo", CallOptions::default(), Bytes::from_static(b"x"))
                .await
                .unwrap(),
            "x"
        );
    }
    let _peer = server.await.unwrap();
    client.shutdown().await.unwrap();
    let events = events.0.lock().unwrap();
    let lifecycle: Vec<_> = events
        .iter()
        .copied()
        .filter(|(kind, _)| *kind != 3 && *kind != 4)
        .collect();
    assert_eq!(lifecycle, [(0, 0), (1, 1), (2, 1), (1, 2), (2, 2), (5, 0)]);
    // Four one-byte header fields per frame: Invoke(5), Message(1), CloseSend(0).
    assert_eq!(
        events
            .iter()
            .filter(|(kind, _)| *kind == 4)
            .map(|(_, n)| n)
            .sum::<usize>(),
        36
    );
    // Peer splits the one-byte response into one frame and then CloseSend.
    assert_eq!(
        events
            .iter()
            .filter(|(kind, _)| *kind == 3)
            .map(|(_, n)| n)
            .sum::<usize>(),
        18
    );
}

#[derive(Debug, Default)]
struct TimedEvents {
    starts: Mutex<Vec<(Vec<u8>, crate::observe::Role)>>,
    finishes: Mutex<Vec<(Duration, bool)>>,
}
impl crate::observe::Observer for TimedEvents {
    fn event(&self, event: &crate::observe::Event<'_>) {
        match event {
            crate::observe::Event::CallStarted { path, role, .. } => {
                self.starts.lock().unwrap().push((path.to_vec(), *role));
            }
            crate::observe::Event::CallFinished {
                elapsed, result, ..
            } => {
                self.finishes
                    .lock()
                    .unwrap()
                    .push((*elapsed, result.is_ok()));
            }
            _ => {}
        }
    }
}

#[tokio::test(start_paused = true)]
async fn observer_duration_includes_pending_flush_and_hard_teardown() {
    let _hang = hang_guard();
    for hard in [false, true] {
        let events = Arc::new(TimedEvents::default());
        let gate = Gate::new();
        let (io, peer) = tokio::io::duplex(256);
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions {
                observer: Some(events.clone()),
                shutdown_grace: Duration::from_secs(1),
                ..Default::default()
            },
        )
        .unwrap();
        let mut peer = Peer::new(peer);
        let mut stream = client
            .open(Bytes::from_static(b"/raw\xff"), CallOptions::default())
            .await
            .unwrap();
        peer.recv().await;
        tokio::time::advance(Duration::from_secs(2)).await;
        if hard {
            client.shutdown().await.unwrap();
            assert!(stream.finish().await.is_err());
        } else {
            gate.flush.store(1, Ordering::SeqCst);
            let mut close = Box::pin(stream.close_send());
            assert!(
                std::future::poll_fn(|cx| Poll::Ready(close.as_mut().poll(cx).is_pending())).await
            );
            gate.blocked.notified().await;
            peer.recv().await;
            peer.send(1, 1, Kind::CloseSend, Bytes::new()).await;
            assert!(events.finishes.lock().unwrap().is_empty());
            tokio::time::advance(Duration::from_secs(3)).await;
            gate.flush.store(0, Ordering::SeqCst);
            gate.allow(usize::MAX);
            close.await.unwrap();
            stream.finish().await.unwrap();
            client.shutdown().await.unwrap();
        }
        assert_eq!(
            *events.starts.lock().unwrap(),
            [(b"/raw\xff".to_vec(), crate::observe::Role::Client)]
        );
        assert_eq!(
            *events.finishes.lock().unwrap(),
            [(Duration::from_secs(if hard { 3 } else { 5 }), !hard)]
        );
    }
}

#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn observer_reports_server_path_role_and_duration() {
    let _hang = hang_guard();
    let events = Arc::new(TimedEvents::default());
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let mut mux = Mux::new();
    mux.register(Bytes::from_static(b"/raw\xff"), {
        let entered = entered.clone();
        let release = release.clone();
        move |_, _stream| {
            let entered = entered.clone();
            let release = release.clone();
            async move {
                entered.notify_one();
                release.notified().await;
                Ok(())
            }
        }
    })
    .unwrap();
    let (io, peer) = tokio::io::duplex(256);
    let server = tokio::spawn(serve_connection(
        io,
        Arc::new(mux),
        ServerOptions {
            connection: ConnectionOptions {
                observer: Some(events.clone()),
                ..Default::default()
            },
            ..Default::default()
        },
    ));
    let client = Client::attach(peer, ConnectionOptions::default()).unwrap();
    let mut stream = client
        .open(Bytes::from_static(b"/raw\xff"), CallOptions::default())
        .await
        .unwrap();
    entered.notified().await;
    stream.close_send().await.unwrap();
    tokio::time::advance(Duration::from_secs(7)).await;
    release.notify_one();
    assert!(stream.recv().await.unwrap().is_none());
    stream.finish().await.unwrap();
    client.shutdown().await.unwrap();
    server.await.unwrap().unwrap();
    assert_eq!(
        *events.starts.lock().unwrap(),
        [(b"/raw\xff".to_vec(), crate::observe::Role::Server)]
    );
    assert_eq!(
        *events.finishes.lock().unwrap(),
        [(Duration::from_secs(7), true)]
    );
}

#[derive(Debug, Default)]
struct CancelEvents(Mutex<Vec<crate::observe::CancelOutcome>>);
impl crate::observe::Observer for CancelEvents {
    fn event(&self, event: &crate::observe::Event<'_>) {
        if let crate::observe::Event::SoftCancelled { outcome, .. } = event {
            self.0.lock().unwrap().push(*outcome);
        }
    }
}

#[tokio::test]
async fn panicking_observers_cannot_interrupt_cleanup() {
    use crate::observe::{Event, Observer};
    #[derive(Debug)]
    struct Panics {
        disconnect: bool,
        calls: AtomicUsize,
    }
    impl Observer for Panics {
        fn event(&self, event: &Event<'_>) {
            if self.disconnect == matches!(event, Event::Disconnected { .. }) {
                self.calls.fetch_add(1, Ordering::SeqCst);
                panic!("instrumentation failure");
            }
        }
    }
    for disconnect in [false, true] {
        let observer = Arc::new(Panics {
            disconnect,
            calls: AtomicUsize::new(0),
        });
        let (io, _peer) = tokio::io::duplex(64);
        let client = Client::attach(
            io,
            ConnectionOptions {
                observer: Some(observer.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        tokio::task::yield_now().await;
        tokio::time::timeout(Duration::from_secs(1), client.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(observer.calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn observer_distinguishes_busy_and_interrupted_soft_cancel() {
    let _hang = hang_guard();
    use crate::observe::CancelOutcome;
    for busy in [true, false] {
        let observer = Arc::new(CancelEvents::default());
        let gate = Gate::new();
        let (io, peer) = tokio::io::duplex(128);
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions {
                soft_cancel: true,
                observer: Some(observer.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        let token = Cancellation::new();
        let stream = client
            .open(
                "/wait",
                CallOptions {
                    cancellation: token.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mut peer = Peer::new(peer);
        peer.recv().await;
        gate.allow(0);
        let (mut send, receive) = stream.split();
        let sender = if busy {
            let task = tokio::spawn(async move { send.send(Bytes::from_static(b"pending")).await });
            gate.blocked.notified().await;
            Some(task)
        } else {
            drop(send);
            None
        };
        token.cancel();
        if !busy {
            // Synchronize on the actual Cancel write attempt before aborting.
            gate.blocked.notified().await;
            client.abort();
        }
        assert!(receive.finish().await.is_err());
        if let Some(sender) = sender {
            assert!(sender.await.unwrap().is_err());
        }
        let _ = client.shutdown().await;
        assert_eq!(
            *observer.0.lock().unwrap(),
            [if busy {
                CancelOutcome::Busy
            } else {
                CancelOutcome::Failed
            }]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_normalizes_cancellation_during_a_busy_write() {
    let _hang = hang_guard();
    for (soft_cancel, grace) in [(false, 0), (true, 0), (true, 50)] {
        for deadline in [false, true] {
            let gate = Gate::new();
            let (io, peer) = tokio::io::duplex(128);
            let client = Client::attach(
                Gated {
                    io,
                    gate: gate.clone(),
                },
                ConnectionOptions {
                    soft_cancel,
                    soft_cancel_grace: Duration::from_millis(grace),
                    ..Default::default()
                },
            )
            .unwrap();
            let cancellation = Cancellation::new();
            let stream = client
                .open(
                    "/busy",
                    CallOptions {
                        cancellation: cancellation.clone(),
                        deadline: deadline
                            .then(|| tokio::time::Instant::now() + Duration::from_millis(10)),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let mut peer = Peer::new(peer);
            peer.recv().await;
            gate.allow(0);
            let (mut send, recv) = stream.split();
            let sending =
                tokio::spawn(async move { send.send(Bytes::from_static(b"pending")).await });
            gate.blocked.notified().await;
            let mut draining = Box::pin(client.shutdown());
            std::future::poll_fn(|cx| {
                assert!(draining.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            if deadline {
                tokio::time::advance(Duration::from_millis(10)).await;
            } else {
                cancellation.cancel();
            }
            draining.await.unwrap();
            assert!(sending.await.unwrap().is_err());
            assert!(recv.finish().await.is_err());
        }
    }
}

struct ShutdownProbe {
    io: DuplexStream,
    called: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
    stall: bool,
}
impl Drop for ShutdownProbe {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}
impl AsyncRead for ShutdownProbe {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}
impl AsyncWrite for ShutdownProbe {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.called.store(true, Ordering::SeqCst);
        if self.stall {
            Poll::Pending
        } else {
            Pin::new(&mut self.io).poll_shutdown(cx)
        }
    }
}

#[tokio::test(start_paused = true)]
async fn idle_transport_shutdown_is_attempted_and_bounded() {
    for stall in [false, true] {
        let (io, _peer) = tokio::io::duplex(64);
        let called = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let grace = Duration::from_millis(10);
        let client = Client::attach(
            ShutdownProbe {
                io,
                called: called.clone(),
                dropped: dropped.clone(),
                stall,
            },
            ConnectionOptions {
                shutdown_grace: grace,
                ..Default::default()
            },
        )
        .unwrap();
        let started = tokio::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(1), client.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(called.load(Ordering::SeqCst));
        assert!(dropped.load(Ordering::SeqCst));
        assert!(started.elapsed() <= grace + Duration::from_millis(1));
    }
}

#[cfg(feature = "server")]
#[tokio::test]
async fn peer_reset_reads_as_closed_like_go() {
    // Yields `data`, then a connection reset (or EOF when `.1` is false), like
    // a peer that closed TCP with our last packet unread.
    struct ResetAfter(&'static [u8], bool);
    impl AsyncRead for ResetAfter {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            if self.0.is_empty() {
                return Poll::Ready(match self.1 {
                    true => Err(std::io::ErrorKind::ConnectionReset.into()),
                    false => Ok(()),
                });
            }
            let n = self.0.len().min(buf.remaining());
            buf.put_slice(&self.0[..n]);
            self.0 = &self.0[n..];
            Poll::Ready(Ok(()))
        }
    }
    impl AsyncWrite for ResetAfter {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Poll::Ready(Ok(bytes.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
    let serve = |data, reset| {
        serve_connection(
            ResetAfter(data, reset),
            Arc::new(Mux::new()),
            ServerOptions::default(),
        )
    };
    // An idle reset is a close, as Go's manager reports it.
    serve(b"", true).await.unwrap();
    // So is a reset inside a packet, unlike EOF there.
    serve(b"\x05", true).await.unwrap();
    assert!(matches!(
        serve(b"\x05", false).await,
        Err(Error::Protocol("truncated packet"))
    ));
    // The same holds while a large payload is read straight into its packet.
    let mut large = Vec::new();
    let payload = vec![0; 100_000];
    let id = Id {
        stream: 1,
        message: 1,
    };
    let frame = crate::wire::Frame {
        id,
        kind: Kind::Invoke,
        control: false,
        done: true,
        data: &payload,
    };
    crate::wire::append_frame(&mut large, frame).unwrap();
    large.truncate(large.len() - 90_000);
    let large: &'static [u8] = Box::leak(large.into_boxed_slice());
    serve(large, true).await.unwrap();
    assert!(matches!(
        serve(large, false).await,
        Err(Error::Protocol("truncated packet"))
    ));
}

#[cfg(feature = "server")]
#[tokio::test]
async fn aborted_server_future_drops_transport_and_handler() {
    struct HandlerGuard(Cancellation);
    impl Drop for HandlerGuard {
        fn drop(&mut self) {
            self.0.cancel();
        }
    }
    let entered = Arc::new(tokio::sync::Notify::new());
    let destroyed = Cancellation::new();
    let mut mux = Mux::new();
    mux.register("/wait", {
        let entered = entered.clone();
        let destroyed = destroyed.clone();
        move |_, _stream| {
            let entered = entered.clone();
            let destroyed = destroyed.clone();
            async move {
                let _guard = HandlerGuard(destroyed);
                entered.notify_one();
                std::future::pending::<Result<(), Status>>().await
            }
        }
    })
    .unwrap();
    let (io, peer) = tokio::io::duplex(128);
    let gate = Gate::new();
    let server = tokio::spawn(serve_connection(
        Gated {
            io,
            gate: gate.clone(),
        },
        Arc::new(mux),
        ServerOptions::default(),
    ));
    let client = Client::attach(peer, ConnectionOptions::default()).unwrap();
    let _stream = client.open("/wait", CallOptions::default()).await.unwrap();
    entered.notified().await;
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(1), destroyed.cancelled())
        .await
        .expect("handler leaked after server future abort");
    assert!(gate.dropped.load(Ordering::SeqCst));
    assert!(client.open("/again", CallOptions::default()).await.is_err());
}

#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn inactivity_timeout_excludes_active_calls_and_restarts_after_finish() {
    let _hang = hang_guard();
    let (io, peer) = tokio::io::duplex(128);
    let idle = Duration::from_millis(10);
    let server = tokio::spawn(serve_connection(
        io,
        echo_mux(),
        ServerOptions {
            connection: ConnectionOptions {
                inactivity_timeout: Some(idle),
                ..Default::default()
            },
            ..Default::default()
        },
    ));
    let client = Client::attach(peer, ConnectionOptions::default()).unwrap();
    let mut stream = client.open("/echo", CallOptions::default()).await.unwrap();
    // A response synchronizes handler activation before advancing virtual time.
    stream.send(Bytes::from_static(b"ready")).await.unwrap();
    assert_eq!(stream.recv().await.unwrap().unwrap(), "ready");
    tokio::time::advance(idle * 10).await;
    stream
        .send(Bytes::from_static(b"still active"))
        .await
        .unwrap();
    assert_eq!(stream.recv().await.unwrap().unwrap(), "still active");
    stream.close_send().await.unwrap();
    assert!(stream.recv().await.unwrap().is_none());
    stream.finish().await.unwrap();
    let end = tokio::time::timeout(idle * 2, server)
        .await
        .expect("idle connection leaked")
        .unwrap();
    assert!(matches!(end, Err(Error::Deadline)));
}

#[tokio::test]
async fn last_client_owner_drop_aborts_idle_transport() {
    let (io, _peer) = tokio::io::duplex(64);
    let gate = Gate::new();
    let client = Client::attach(
        Gated {
            io,
            gate: gate.clone(),
        },
        ConnectionOptions::default(),
    )
    .unwrap();
    let last = client.clone();
    drop(client);
    tokio::task::yield_now().await;
    assert!(!gate.dropped.load(Ordering::SeqCst));
    drop(last);
    tokio::time::timeout(Duration::from_secs(1), async {
        while !gate.dropped.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("last owner leaked its transport");
}

#[cfg(feature = "server")]
#[tokio::test]
async fn server_rejects_invalid_timer_duration_without_panicking() {
    let (io, _peer) = tokio::io::duplex(64);
    let result = serve_connection(
        io,
        echo_mux(),
        ServerOptions {
            connection: ConnectionOptions {
                inactivity_timeout: Some(Duration::MAX),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await;
    assert!(matches!(result, Err(Error::Configuration(_))));
}

#[tokio::test]
async fn oversized_status_is_rejected_live_but_is_a_terminal_noop() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let (io, peer) = tokio::io::duplex(256);
        let client = Client::attach(
            io,
            ConnectionOptions {
                max_message_size: 64,
                max_frame_size: 64,
                ..Default::default()
            },
        )
        .unwrap();
        let mut peer = Peer::new(peer);
        let mut stream = client.open("/echo", CallOptions::default()).await.unwrap();
        peer.recv().await;
        let status = Status::new(12, Bytes::from_static(&[42; 64]));
        assert!(matches!(
            stream.send_error(status.clone()).await,
            Err(Error::Configuration(_))
        ));
        stream
            .send(Bytes::from_static(b"still live"))
            .await
            .unwrap();
        assert_eq!(peer.recv().await.data, "still live");
        stream.close_send().await.unwrap();
        assert_eq!(peer.recv().await.kind, Kind::CloseSend);
        peer.send(1, 1, Kind::CloseSend, Bytes::new()).await;
        assert!(stream.recv().await.unwrap().is_none());
        stream.finish().await.unwrap();
        stream
            .send_error(status)
            .await
            .expect("terminal status must be a successful no-op");
        let (response, ()) = tokio::join!(
            client.unary(
                "/echo",
                CallOptions::default(),
                Bytes::from_static(b"reused")
            ),
            peer.echo(2)
        );
        assert_eq!(response.unwrap(), "reused");
        client.shutdown().await.unwrap();
    })
    .await
    .expect("status regression timed out");
}

#[cfg(feature = "server")]
#[tokio::test]
async fn handler_status_fits_small_message_limits() {
    for maximum in [8, 9, 16, 24, 64] {
        for panics in [false, true] {
            tokio::time::timeout(Duration::from_secs(1), async {
                let mut mux = Mux::new();
                mux.register("/error", move |_, _| async move {
                    assert!(!panics, "test handler panic");
                    Err(Status::new(12, Bytes::from_static(&[42; 64])))
                })
                .unwrap();
                let (io, peer) = tokio::io::duplex(256);
                let server = tokio::spawn(serve_connection(
                    io,
                    Arc::new(mux),
                    ServerOptions {
                        connection: ConnectionOptions {
                            max_frame_size: maximum,
                            max_message_size: maximum,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                ));
                let mut peer = Peer::new(peer);
                peer.send(1, 1, Kind::Invoke, Bytes::from_static(b"/error"))
                    .await;
                let error = peer.recv().await;
                assert_eq!(error.kind, Kind::Error);
                let mut expected = if panics {
                    Status::new(0, "handler panicked")
                } else {
                    Status::new(12, Bytes::from_static(&[42; 64]))
                };
                expected.message.truncate(maximum - 8);
                assert_eq!(Status::decode(&error.data), expected);
                assert!(error.data.len() <= maximum);
                if !panics {
                    // Truncating an application error must preserve reuse.
                    peer.send(2, 1, Kind::Invoke, Bytes::from_static(b"/error"))
                        .await;
                    assert_eq!(peer.recv().await.kind, Kind::Error);
                    drop(peer);
                    server.await.unwrap().unwrap();
                } else {
                    assert!(matches!(
                        server.await.unwrap(),
                        Err(Error::Protocol("handler panicked"))
                    ));
                }
            })
            .await
            .expect("small handler status stalled");
        }
    }
}

#[tokio::test]
async fn oversized_metadata_does_not_write_or_consume_a_stream_id() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let (io, peer) = tokio::io::duplex(256);
        let client = Client::attach(
            io,
            ConnectionOptions {
                max_frame_size: 64,
                max_message_size: 64,
                ..Default::default()
            },
        )
        .unwrap();
        let mut metadata = metadata::Metadata::new();
        metadata.insert(
            Bytes::from_static(&[b'k'; 32]),
            Bytes::from_static(&[b'v'; 32]),
        );
        assert!(matches!(
            client
                .open(
                    "/echo",
                    CallOptions {
                        metadata,
                        ..Default::default()
                    }
                )
                .await,
            Err(Error::Configuration(_))
        ));
        let mut peer = Peer::new(peer);
        let (response, ()) = tokio::join!(
            client.unary(
                "/echo",
                CallOptions::default(),
                Bytes::from_static(b"valid")
            ),
            peer.echo(1),
        );
        assert_eq!(response.unwrap(), "valid");
        client.shutdown().await.unwrap();
    })
    .await
    .expect("metadata rejection leaked the connection permit");
}
#[tokio::test(start_paused = true)]
async fn idle_waiters_wait_for_cancel_flush_and_release_only_once() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let gate = Gate::new();
        let (io, peer) = tokio::io::duplex(256);
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions {
                soft_cancel: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(client.is_idle());
        let mut peer = Peer::new(peer);
        let stream = client.open("/wait", CallOptions::default()).await.unwrap();
        peer.recv().await;
        assert!(!client.is_idle());
        gate.allow(0);
        stream.cancel();
        gate.blocked.notified().await;
        let mut waiters = Vec::new();
        for _ in 0..2 {
            let client = client.clone();
            waiters.push(tokio::spawn(async move { client.wait_idle().await }));
        }
        tokio::task::yield_now().await;
        assert!(waiters.iter().all(|waiter| !waiter.is_finished()));
        assert!(!client.is_idle());
        let abandoned = {
            let client = client.clone();
            tokio::spawn(async move { client.wait_idle().await })
        };
        tokio::task::yield_now().await;
        assert!(!abandoned.is_finished());
        abandoned.abort();
        assert!(abandoned.await.unwrap_err().is_cancelled());
        assert!(!client.is_closed());
        assert!(!client.is_idle());
        gate.allow(usize::MAX);
        assert_eq!(peer.recv().await.kind, Kind::Cancel);
        for waiter in waiters {
            waiter.await.unwrap().unwrap();
        }
        assert!(matches!(stream.finish().await, Err(Error::Cancelled)));
        assert!(client.is_idle());
        let mut next = client.open("/next", CallOptions::default()).await.unwrap();
        peer.recv().await;
        drop(stream);
        assert!(
            !client.is_idle(),
            "dropping a finished stream released another call"
        );
        next.close_send().await.unwrap();
        assert_eq!(peer.recv().await.kind, Kind::CloseSend);
        peer.send(2, 1, Kind::CloseSend, Bytes::new()).await;
        next.finish().await.unwrap();
        client.wait_idle().await.unwrap();
        client.shutdown().await.unwrap();
        assert!(client.is_closed());
        assert!(client.wait_idle().await.is_err());
    })
    .await
    .expect("idle accounting or wakeup leaked");
}
#[tokio::test(start_paused = true)]
async fn rejected_and_abandoned_opens_release_idle_accounting() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let (io, peer) = tokio::io::duplex(256);
        let client = Client::attach(io, ConnectionOptions::default()).unwrap();
        let mut peer = Peer::new(peer);
        let mut first = client.open("/first", CallOptions::default()).await.unwrap();
        peer.recv().await;
        let mut queued = Box::pin(client.open("/abandoned", CallOptions::default()));
        assert!(
            tokio::time::timeout(Duration::from_millis(1), &mut queued)
                .await
                .is_err()
        );
        drop(queued);
        first.close_send().await.unwrap();
        peer.recv().await;
        peer.send(1, 1, Kind::CloseSend, Bytes::new()).await;
        first.finish().await.unwrap();
        client.wait_idle().await.unwrap();
        assert!(client.is_idle());
        let cancelled = Cancellation::new();
        cancelled.cancel();
        assert!(matches!(
            client
                .open(
                    "/rejected",
                    CallOptions {
                        cancellation: cancelled,
                        ..Default::default()
                    }
                )
                .await,
            Err(Error::Cancelled)
        ));
        client.wait_idle().await.unwrap();
        assert!(client.is_idle());
        client.shutdown().await.unwrap();
    })
    .await
    .expect("abandoned open leaked idle accounting");
}

#[tokio::test(start_paused = true)]
async fn terminal_results_do_not_release_a_pending_flush() {
    for fail_flush in [false, true] {
        for remote in [false, true] {
            for kind in [Kind::Close, Kind::Error, Kind::Cancel] {
                tokio::time::timeout(Duration::from_secs(2), async {
                    let gate = Gate::new();
                    let (io, peer) = tokio::io::duplex(256);
                    let client = Client::attach(
                        Gated {
                            io,
                            gate: gate.clone(),
                        },
                        ConnectionOptions {
                            soft_cancel: true,
                            ..Default::default()
                        },
                    )
                    .unwrap();
                    let mut peer = Peer::new(peer);
                    let mut stream = client.open("/flush", CallOptions::default()).await.unwrap();
                    assert_eq!(peer.recv().await.kind, Kind::Invoke);
                    gate.flush.store(1, Ordering::SeqCst);
                    if remote {
                        assert!(
                            tokio::time::timeout(
                                Duration::from_millis(1),
                                stream.send(Bytes::from_static(b"accepted"))
                            )
                            .await
                            .is_err()
                        );
                        let packet = peer.recv().await;
                        assert_eq!(packet.kind, Kind::Message);
                        assert_eq!(packet.data, "accepted");
                        peer.send(1, 1, kind, Status::new(77, "remote").encode())
                            .await;
                    } else {
                        if kind == Kind::Cancel {
                            stream.cancel();
                            gate.blocked.notified().await;
                        } else {
                            let operation = async {
                                match kind {
                                    Kind::Close => stream.close().await,
                                    _ => stream.send_error(Status::new(77, "local")).await,
                                }
                            };
                            assert!(
                                tokio::time::timeout(Duration::from_millis(1), operation)
                                    .await
                                    .is_err()
                            );
                        }
                        assert_eq!(peer.recv().await.kind, kind);
                    }
                    assert!(
                        tokio::time::timeout(Duration::from_millis(1), stream.finish())
                            .await
                            .is_err(),
                        "flush released early: remote={remote} kind={kind:?}"
                    );
                    assert!(
                        tokio::time::timeout(
                            Duration::from_millis(1),
                            client.open("/queued", CallOptions::default())
                        )
                        .await
                        .is_err()
                    );
                    assert!(!client.is_idle());
                    gate.flush
                        .store(if fail_flush { 2 } else { 0 }, Ordering::SeqCst);
                    gate.allow(usize::MAX);
                    match (remote, kind, stream.finish().await) {
                        (_, Kind::Close, Err(Error::Closed))
                        | (_, Kind::Cancel, Err(Error::Cancelled))
                        | (false, Kind::Error, Err(Error::ErrorSent)) => {}
                        (true, Kind::Error, Err(Error::Remote(status))) => {
                            assert_eq!(status, Status::new(77, "remote"))
                        }
                        (_, _, result) => panic!("unexpected terminal result: {result:?}"),
                    }
                    if fail_flush {
                        assert!(client.is_closed());
                        assert!(gate.dropped.load(Ordering::SeqCst));
                        assert!(
                            client
                                .open("/failed", CallOptions::default())
                                .await
                                .is_err()
                        );
                        let _ = client.shutdown().await;
                        return;
                    }
                    let (result, ()) = tokio::join!(
                        client.unary(
                            "/echo",
                            CallOptions::default(),
                            Bytes::from_static(b"reused")
                        ),
                        peer.echo(2)
                    );
                    assert_eq!(result.unwrap(), "reused");
                    client.shutdown().await.unwrap();
                })
                .await
                .expect("flush completion or connection reuse hung");
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn interrupted_message_flushes_its_prefix_before_reuse() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let gate = Gate::new();
        let (io, peer) = tokio::io::duplex(256);
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions {
                split_size: 2,
                ..Default::default()
            },
        )
        .unwrap();
        let mut peer = Peer::new(peer);
        let mut stream = client
            .open("/prefix", CallOptions::default())
            .await
            .unwrap();
        peer.recv().await;
        let mut expected = Vec::new();
        wire::append_frame(
            &mut expected,
            wire::Frame {
                id: Id {
                    stream: 1,
                    message: 2,
                },
                kind: Kind::Message,
                control: false,
                done: false,
                data: b"ab",
            },
        )
        .unwrap();
        gate.allow(expected.len());
        gate.flush.store(1, Ordering::SeqCst);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(1),
                stream.send(Bytes::from_static(b"abcdef"))
            )
            .await
            .is_err()
        );
        let mut prefix = vec![0; expected.len()];
        peer.io.read_exact(&mut prefix).await.unwrap();
        assert_eq!(prefix, expected);
        peer.reader.feed(&prefix).unwrap();
        gate.blocked.notified().await;
        peer.send(1, 1, Kind::Error, Status::new(77, "stop").encode())
            .await;
        gate.blocked.notified().await;
        assert!(
            tokio::time::timeout(Duration::from_millis(1), stream.finish())
                .await
                .is_err()
        );
        gate.flush.store(0, Ordering::SeqCst);
        gate.allow(usize::MAX);
        assert!(matches!(stream.finish().await,Err(Error::Remote(status)) if status.code==77));
        let (result, ()) = tokio::join!(
            client.unary(
                "/echo",
                CallOptions::default(),
                Bytes::from_static(b"reused")
            ),
            peer.echo(2)
        );
        assert_eq!(result.unwrap(), "reused");
        client.shutdown().await.unwrap();
    })
    .await
    .expect("interrupted prefix flush or reuse hung");
}

#[tokio::test(start_paused = true)]
async fn soft_cancel_flush_timeout_drops_the_transport() {
    for (configured, bound) in [(None, 100), (Some(Duration::from_millis(10)), 10)] {
        tokio::time::timeout(Duration::from_secs(1), async {
            let gate = Gate::new();
            let (io, peer) = tokio::io::duplex(256);
            let mut options = ConnectionOptions {
                soft_cancel: true,
                ..Default::default()
            };
            if let Some(timeout) = configured {
                options.cancel_write_timeout = timeout;
            }
            let client = Client::attach(
                Gated {
                    io,
                    gate: gate.clone(),
                },
                options,
            )
            .unwrap();
            let mut peer = Peer::new(peer);
            let stream = client
                .open("/cancel", CallOptions::default())
                .await
                .unwrap();
            peer.recv().await;
            gate.flush.store(1, Ordering::SeqCst);
            stream.cancel();
            gate.blocked.notified().await;
            assert_eq!(peer.recv().await.kind, Kind::Cancel);
            assert!(
                tokio::time::timeout(Duration::from_millis(bound - 1), stream.finish())
                    .await
                    .is_err()
            );
            let result = tokio::time::timeout(Duration::from_millis(2), stream.finish())
                .await
                .expect("Cancel exceeded its write timeout");
            assert!(matches!(result, Err(Error::Cancelled)));
            assert!(client.is_closed());
            assert!(gate.dropped.load(Ordering::SeqCst));
            let _ = client.shutdown().await;
        })
        .await
        .expect("cancel flush timeout hung");
    }
}

#[tokio::test(start_paused = true)]
async fn remote_terminal_during_flush_preserves_the_send_outcome() {
    for fail_flush in [false, true] {
        for kind in [Kind::Close, Kind::Error, Kind::Cancel] {
            tokio::time::timeout(Duration::from_secs(1), async {
                let gate = Gate::new();
                let (io, peer) = tokio::io::duplex(256);
                let client = Client::attach(
                    Gated {
                        io,
                        gate: gate.clone(),
                    },
                    ConnectionOptions::default(),
                )
                .unwrap();
                let mut peer = Peer::new(peer);
                let stream = client.open("/flush", CallOptions::default()).await.unwrap();
                peer.recv().await;
                let (mut send, recv) = stream.split();
                gate.flush.store(1, Ordering::SeqCst);
                let mut operation = Box::pin(send.send(Bytes::from_static(b"whole message")));
                assert!(
                    tokio::time::timeout(Duration::from_millis(1), operation.as_mut())
                        .await
                        .is_err()
                );
                gate.blocked.notified().await;
                assert_eq!(peer.recv().await.data, "whole message");
                peer.send(1, 1, kind, Status::new(77, "stop").encode())
                    .await;
                assert!(
                    tokio::time::timeout(Duration::from_millis(1), recv.finish())
                        .await
                        .is_err()
                );
                gate.flush
                    .store(if fail_flush { 2 } else { 0 }, Ordering::SeqCst);
                gate.allow(usize::MAX);
                let result = operation.await;
                if kind == Kind::Cancel {
                    assert!(matches!(result, Err(Error::Cancelled)));
                } else if fail_flush {
                    assert!(matches!(result, Err(Error::Transport(_))));
                } else {
                    result.unwrap();
                }
                match (kind, recv.finish().await) {
                    (Kind::Close, Err(Error::Closed)) | (Kind::Cancel, Err(Error::Cancelled)) => {}
                    (Kind::Error, Err(Error::Remote(status))) => assert_eq!(status.code, 77),
                    (_, result) => panic!("unexpected terminal result: {result:?}"),
                }
                if fail_flush {
                    assert!(client.is_closed());
                    assert!(gate.dropped.load(Ordering::SeqCst));
                    let _ = client.shutdown().await;
                    return;
                }
                let (result, ()) = tokio::join!(
                    client.unary(
                        "/echo",
                        CallOptions::default(),
                        Bytes::from_static(b"reused")
                    ),
                    peer.echo(2)
                );
                assert_eq!(result.unwrap(), "reused");
                client.shutdown().await.unwrap();
            })
            .await
            .expect("pending send flush outcome hung");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn hard_teardown_drops_transport_before_publishing_call_completion() {
    use std::{
        future::Future,
        task::{Wake, Waker},
    };

    struct CompletionWatch {
        gate: Arc<Gate>,
        early: AtomicBool,
        wakes: AtomicUsize,
        events: AtomicUsize,
        notified: tokio::sync::Notify,
    }
    impl std::fmt::Debug for CompletionWatch {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("CompletionWatch")
        }
    }
    impl Wake for CompletionWatch {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            if !self.gate.dropped.load(Ordering::SeqCst) {
                self.early.store(true, Ordering::SeqCst);
            }
            self.wakes.fetch_add(1, Ordering::SeqCst);
            self.notified.notify_one();
        }
    }
    impl observe::Observer for CompletionWatch {
        fn event(&self, event: &observe::Event<'_>) {
            if matches!(event, observe::Event::CallFinished { .. }) {
                if !self.gate.dropped.load(Ordering::SeqCst) {
                    self.early.store(true, Ordering::SeqCst);
                }
                self.events.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Initial {
        Live,
        LocalClose,
        LocalError,
        RemoteClose,
        RemoteError,
        RemoteCancel,
        HalfClosed,
    }
    use Initial::*;
    for terminal in [
        Live,
        LocalClose,
        LocalError,
        RemoteClose,
        RemoteError,
        RemoteCancel,
        HalfClosed,
    ] {
        // Explicit cancellation, deadline, transport flush failure, abort.
        for cause in 0..4 {
            tokio::time::timeout(Duration::from_secs(1), async {
                let gate = Gate::new();
                let watch = Arc::new(CompletionWatch {
                    gate: gate.clone(),
                    early: AtomicBool::new(false),
                    wakes: AtomicUsize::new(0),
                    events: AtomicUsize::new(0),
                    notified: tokio::sync::Notify::new(),
                });
                let (io, peer) = tokio::io::duplex(256);
                let client = Client::attach(
                    Gated {
                        io,
                        gate: gate.clone(),
                    },
                    ConnectionOptions {
                        observer: Some(watch.clone()),
                        ..Default::default()
                    },
                )
                .unwrap();
                let mut peer = Peer::new(peer);
                let mut stream = client
                    .open(
                        "/teardown",
                        CallOptions {
                            deadline: (cause == 1)
                                .then(|| tokio::time::Instant::now() + Duration::from_millis(20)),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                peer.recv().await;
                gate.flush.store(1, Ordering::SeqCst);
                if terminal == HalfClosed {
                    peer.send(1, 1, Kind::CloseSend, Bytes::new()).await;
                    assert!(stream.recv().await.unwrap().is_none());
                }
                let operation = async {
                    match terminal {
                        LocalClose => stream.close().await,
                        LocalError => stream.send_error(Status::new(77, "local stop")).await,
                        HalfClosed => stream.close_send().await,
                        _ => stream.send(Bytes::from_static(b"pending")).await,
                    }
                };
                assert!(
                    tokio::time::timeout(Duration::from_millis(1), operation)
                        .await
                        .is_err()
                );
                let remote = match terminal {
                    RemoteClose => Some(Kind::Close),
                    RemoteError => Some(Kind::Error),
                    RemoteCancel => Some(Kind::Cancel),
                    _ => None,
                };
                if let Some(kind) = remote {
                    peer.send(1, 1, kind, Status::new(77, "remote stop").encode())
                        .await;
                    // Receiving the terminal outcome proves publication before the
                    // later failure, while the outstanding flush prevents finish.
                    let result = stream.recv().await;
                    match (terminal, result) {
                        (RemoteClose, Ok(None)) | (RemoteCancel, Err(Error::Cancelled)) => {}
                        (RemoteError, Err(Error::Remote(status))) => {
                            assert_eq!(status.code, 77);
                            assert_eq!(status.message, "remote stop");
                        }
                        (_, result) => panic!("unexpected receive result: {result:?}"),
                    }
                }
                // Observe the precise wake edge, without relying on another
                // Tokio worker winning a race against the driver's destructor.
                let mut finish = Box::pin(stream.finish());
                let waker = Waker::from(watch.clone());
                assert!(
                    finish
                        .as_mut()
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );
                match cause {
                    0 => stream.cancel(),
                    1 => tokio::time::advance(Duration::from_millis(20)).await,
                    2 => {
                        gate.flush.store(2, Ordering::SeqCst);
                        gate.allow(usize::MAX);
                    }
                    _ => client.abort(),
                }
                watch.notified.notified().await;
                let result = finish.await;
                match (terminal, result) {
                    (Live, Err(error)) => assert!(matches!(
                        (cause, &error),
                        (0, Error::Cancelled)
                            | (1, Error::Deadline)
                            | (2, Error::Transport(_))
                            | (3, Error::Shutdown)
                    ), "unexpected live result: cause={cause} error={error:?}"),
                    (LocalClose | RemoteClose, Err(Error::Closed))
                    | (LocalError, Err(Error::ErrorSent))
                    | (RemoteCancel, Err(Error::Cancelled))
                    | (HalfClosed, Ok(())) => {}
                    (RemoteError, Err(Error::Remote(status))) => {
                        assert_eq!(status.code, 77);
                        assert_eq!(status.message, "remote stop");
                    }
                    (_, result) => panic!(
                        "terminal result replaced: case={terminal:?} cause={cause} result={result:?}"
                    ),
                }
                let _ = client.shutdown().await;
                assert_eq!(watch.wakes.load(Ordering::SeqCst), 1);
                assert_eq!(watch.events.load(Ordering::SeqCst), 1);
                assert!(
                    !watch.early.load(Ordering::SeqCst),
                    "completion preceded transport drop: cause={cause} terminal={terminal:?}"
                );
            })
            .await
            .expect("hard teardown stalled");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn open_waits_for_invoke_flush_after_metadata() {
    for with_metadata in [false, true] {
        tokio::time::timeout(Duration::from_secs(1), async {
            let gate = Gate::new();
            gate.flush.store(1, Ordering::SeqCst);
            let (io, peer) = tokio::io::duplex(256);
            let client = Client::attach(
                Gated {
                    io,
                    gate: gate.clone(),
                },
                ConnectionOptions::default(),
            )
            .unwrap();
            let mut peer = Peer::new(peer);
            let mut options = CallOptions::default();
            if with_metadata {
                options
                    .metadata
                    .insert(Bytes::from_static(b"key"), Bytes::from_static(b"value"));
            }
            let opening_client = client.clone();
            let opening = tokio::spawn(async move { opening_client.open("/flush", options).await });
            gate.blocked.notified().await;
            assert!(!opening.is_finished());
            if with_metadata {
                assert_eq!(peer.recv().await.kind, Kind::InvokeMetadata);
                // Release only metadata's flush. Block Invoke's write, then
                // admit it with the flush gate closed again.
                gate.remaining.store(0, Ordering::SeqCst);
                gate.flush.store(0, Ordering::SeqCst);
                gate.allow(0);
                gate.blocked.notified().await;
                assert!(!opening.is_finished());
                gate.flush.store(1, Ordering::SeqCst);
                gate.allow(usize::MAX);
                gate.blocked.notified().await;
            }
            let invoke = peer.recv().await;
            assert_eq!(invoke.kind, Kind::Invoke);
            assert_eq!(invoke.data, "/flush");
            assert!(
                !opening.is_finished(),
                "Invoke bytes do not acknowledge its flush"
            );
            gate.flush.store(0, Ordering::SeqCst);
            gate.allow(usize::MAX);
            let mut stream = opening.await.unwrap().unwrap();
            peer.send(1, 1, Kind::CloseSend, Bytes::new()).await;
            assert!(stream.recv().await.unwrap().is_none());
            stream.close_send().await.unwrap();
            stream.finish().await.unwrap();
            assert_eq!(peer.recv().await.kind, Kind::CloseSend);
            client.shutdown().await.unwrap();
        })
        .await
        .expect("Invoke flush acknowledgement stalled");
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_drains_an_invoke_before_the_caller_resumes() {
    let _hang = hang_guard();
    let (io, peer) = tokio::io::duplex(128);
    let mut peer = Peer::new(peer);
    let client = Client::attach(io, ConnectionOptions::default()).unwrap();
    let mut call = std::pin::pin!(client.unary("/rpc", CallOptions::default(), "request".into()));
    std::future::poll_fn(|cx| {
        assert!(call.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert_eq!(peer.recv().await.kind, Kind::Invoke);
    assert_eq!(peer.recv().await.data, "request");
    assert_eq!(peer.recv().await.kind, Kind::CloseSend);

    // Start draining before the caller can observe its Invoke acknowledgement.
    let (shutdown, response, ()) = tokio::join!(biased;
        client.shutdown(), call, async {
            peer.send(1, 1, Kind::Message, "result").await;
            peer.send(1, 2, Kind::CloseSend, Bytes::new()).await;
        }
    );
    assert_eq!(response.unwrap(), "result");
    shutdown.unwrap();
}

#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn shutdown_drains_active_calls_before_grace() {
    use std::future::Future;

    for server_drains in [false, true] {
        tokio::time::timeout(Duration::from_secs(2), async {
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let mut mux = Mux::new();
            mux.register("/drain", {
                let entered = entered.clone();
                let release = release.clone();
                move |ctx, mut stream| {
                    let entered = entered.clone();
                    let release = release.clone();
                    async move {
                        let request = stream.recv().await.unwrap().unwrap();
                        assert!(stream.recv().await.unwrap().is_none());
                        entered.notify_one();
                        release.notified().await;
                        assert!(
                            !ctx.cancellation.is_cancelled(),
                            "drain cancelled handler before grace"
                        );
                        stream.send(request).await.unwrap();
                        Ok(())
                    }
                }
            })
            .unwrap();
            let options = ConnectionOptions {
                shutdown_grace: Duration::from_millis(500),
                ..Default::default()
            };
            let shutdown = Cancellation::new();
            let (io, peer) = tokio::io::duplex(128);
            let server = tokio::spawn(serve_connection(
                peer,
                Arc::new(mux),
                ServerOptions {
                    connection: options.clone(),
                    shutdown: shutdown.clone(),
                },
            ));
            let gate = Gate::new();
            let client = Client::attach(
                Gated {
                    io,
                    gate: gate.clone(),
                },
                options,
            )
            .unwrap();
            let calling_client = client.clone();
            let call = tokio::spawn(async move {
                calling_client
                    .unary(
                        "/drain",
                        CallOptions::default(),
                        Bytes::from_static(b"accepted"),
                    )
                    .await
            });
            entered.notified().await;

            if server_drains {
                shutdown.cancel();
                tokio::time::advance(Duration::from_millis(1)).await;
                assert!(!server.is_finished());
                assert!(!call.is_finished());
                release.notify_one();
                assert_eq!(call.await.unwrap().unwrap(), "accepted");
                server.await.unwrap().unwrap();
                let _ = client.shutdown().await;
            } else {
                // Poll once so the queued open has actually entered the public
                // operation before shutdown begins, without inspecting channels.
                let mut queued = Box::pin(client.open("/queued", CallOptions::default()));
                std::future::poll_fn(|cx| {
                    assert!(queued.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                let mut draining = Box::pin(client.shutdown());
                std::future::poll_fn(|cx| {
                    assert!(draining.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                assert!(matches!(queued.await, Err(Error::Shutdown)));
                assert!(matches!(
                    client.open("/new", CallOptions::default()).await,
                    Err(Error::Shutdown)
                ));
                assert!(
                    tokio::time::timeout(Duration::from_millis(1), draining.as_mut())
                        .await
                        .is_err()
                );
                assert!(!call.is_finished());
                assert!(!gate.dropped.load(Ordering::SeqCst));
                // Dropping the shutdown wait must not undo draining.
                drop(draining);
                assert!(matches!(
                    client.open("/still-draining", CallOptions::default()).await,
                    Err(Error::Shutdown)
                ));
                let mut first = Box::pin(client.shutdown());
                let mut second = Box::pin(client.shutdown());
                std::future::poll_fn(|cx| {
                    assert!(first.as_mut().poll(cx).is_pending());
                    assert!(second.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                release.notify_one();
                assert_eq!(call.await.unwrap().unwrap(), "accepted");
                let (first, second) = tokio::join!(first, second);
                first.unwrap();
                second.unwrap();
                client.shutdown().await.unwrap();
                server.await.unwrap().unwrap();
            }
            assert!(gate.dropped.load(Ordering::SeqCst));
            assert!(client.is_closed());
        })
        .await
        .expect("graceful shutdown stalled");
    }
}

#[tokio::test(start_paused = true)]
async fn rejected_opens_do_not_consume_stream_ids_or_disturb_active_calls() {
    use std::future::Future;
    for cancelled in [false, true] {
        let rejected = |result: Result<RawStream, Error>| {
            assert!(matches!(
                (cancelled, result),
                (false, Err(Error::Deadline)) | (true, Err(Error::Cancelled))
            ));
        };
        tokio::time::timeout(Duration::from_secs(1), async {
            let (io, peer) = tokio::io::duplex(128);
            let client = Client::attach(
                io,
                ConnectionOptions {
                    open_capacity: 1,
                    ..Default::default()
                },
            )
            .unwrap();
            let mut peer = Peer::new(peer);
            let before_open = Cancellation::new();
            if cancelled {
                before_open.cancel();
            }
            rejected(
                client
                    .open(
                        "/rejected",
                        CallOptions {
                            cancellation: before_open,
                            deadline: Some(tokio::time::Instant::now()),
                            ..Default::default()
                        },
                    )
                    .await,
            );
            let mut active = client
                .open("/active", CallOptions::default())
                .await
                .unwrap();
            assert_eq!(peer.recv().await.id.stream, 1);
            let cancellation = Cancellation::new();
            let options = CallOptions {
                cancellation: cancellation.clone(),
                deadline: Some(tokio::time::Instant::now() + Duration::from_millis(10)),
                ..Default::default()
            };
            let mut queued = Box::pin(client.open("/queued", options.clone()));
            let mut reserving = Box::pin(client.open("/reserving", options));
            std::future::poll_fn(|cx| {
                assert!(queued.as_mut().poll(cx).is_pending());
                assert!(reserving.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            tokio::time::advance(Duration::from_millis(10)).await;
            // Both signals are ready before either open is polled again. The
            // public operation must prefer cancellation over the expired deadline.
            if cancelled {
                cancellation.cancel();
            }
            rejected(queued.await);
            rejected(reserving.await);
            assert!(!client.is_closed());
            peer.send(1, 1, Kind::CloseSend, Bytes::new()).await;
            assert!(active.recv().await.unwrap().is_none());
            active.close_send().await.unwrap();
            active.finish().await.unwrap();
            assert_eq!(peer.recv().await.kind, Kind::CloseSend);
            let (result, ()) = tokio::join!(
                client.unary("/echo", CallOptions::default(), Bytes::from_static(b"next")),
                peer.echo(2),
            );
            assert_eq!(result.unwrap(), "next");
            {
                client.wait_idle().await.unwrap();
                assert!(client.is_idle());
            }
            client.shutdown().await.unwrap();
        })
        .await
        .expect("rejected open leaked capacity or disturbed active call");
    }
}

#[tokio::test(start_paused = true)]
async fn receive_deadline_obeys_soft_cancel_and_preserves_its_reason() {
    use std::future::Future;
    for soft_cancel in [false, true] {
        tokio::time::timeout(Duration::from_secs(1), async {
            let gate = Gate::new();
            let observer = Arc::new(CancelEvents::default());
            let (io, peer) = tokio::io::duplex(128);
            let client = Client::attach(
                Gated {
                    io,
                    gate: gate.clone(),
                },
                ConnectionOptions {
                    soft_cancel,
                    observer: Some(observer.clone()),
                    ..Default::default()
                },
            )
            .unwrap();
            let mut peer = Peer::new(peer);
            let mut stream = client
                .open(
                    "/deadline",
                    CallOptions {
                        deadline: Some(tokio::time::Instant::now() + Duration::from_millis(10)),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(peer.recv().await.kind, Kind::Invoke);
            let mut receiving = Box::pin(stream.recv());
            std::future::poll_fn(|cx| {
                assert!(receiving.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            tokio::time::advance(Duration::from_millis(10)).await;
            assert!(matches!(receiving.await, Err(Error::Deadline)));
            assert!(matches!(stream.finish().await, Err(Error::Deadline)));
            stream.cancel();
            assert!(matches!(stream.finish().await, Err(Error::Deadline)));
            if soft_cancel {
                let cancel = peer.recv().await;
                assert_eq!(cancel.kind, Kind::Cancel);
                assert!(cancel.control);
                assert_eq!(*observer.0.lock().unwrap(), [observe::CancelOutcome::Clean]);
                let (result, ()) = tokio::join!(
                    client.unary(
                        "/echo",
                        CallOptions::default(),
                        Bytes::from_static(b"reused")
                    ),
                    peer.echo(2),
                );
                assert_eq!(result.unwrap(), "reused");
                client.shutdown().await.unwrap();
            } else {
                assert!(client.is_closed());
                assert!(gate.dropped.load(Ordering::SeqCst));
                assert!(observer.0.lock().unwrap().is_empty());
                assert_eq!(peer.io.read(&mut [0]).await.unwrap(), 0);
                assert!(matches!(client.shutdown().await, Err(Error::Deadline)));
            }
        })
        .await
        .expect("receive deadline cleanup or reuse stalled");
    }
}

#[tokio::test(start_paused = true)]
async fn completed_call_deadline_cannot_cancel_the_next_call() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let (io, peer) = tokio::io::duplex(128);
        let client = Client::attach(io, ConnectionOptions::default()).unwrap();
        let mut peer = Peer::new(peer);
        let mut first = client
            .open(
                "/first",
                CallOptions {
                    deadline: Some(tokio::time::Instant::now() + Duration::from_millis(10)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        peer.recv().await;
        tokio::time::advance(Duration::from_millis(9)).await;
        first.send(Bytes::from_static(b"request")).await.unwrap();
        assert_eq!(peer.recv().await.data, "request");
        peer.send(1, 1, Kind::Message, Bytes::from_static(b"on time"))
            .await;
        assert_eq!(first.recv().await.unwrap().unwrap(), "on time");
        peer.send(1, 2, Kind::CloseSend, Bytes::new()).await;
        assert!(first.recv().await.unwrap().is_none());
        first.close_send().await.unwrap();
        first.finish().await.unwrap();
        assert_eq!(peer.recv().await.kind, Kind::CloseSend);
        let mut next = client.open("/next", CallOptions::default()).await.unwrap();
        assert_eq!(peer.recv().await.id.stream, 2);
        tokio::time::advance(Duration::from_millis(20)).await;
        first.finish().await.unwrap();
        next.send(Bytes::from_static(b"still active"))
            .await
            .unwrap();
        assert_eq!(peer.recv().await.data, "still active");
        peer.send(2, 1, Kind::Message, Bytes::from_static(b"response"))
            .await;
        assert_eq!(next.recv().await.unwrap().unwrap(), "response");
        peer.send(2, 2, Kind::CloseSend, Bytes::new()).await;
        assert!(next.recv().await.unwrap().is_none());
        next.close_send().await.unwrap();
        next.finish().await.unwrap();
        assert_eq!(peer.recv().await.kind, Kind::CloseSend);
        client.shutdown().await.unwrap();
    })
    .await
    .expect("completed call deadline affected a later stream");
}

#[cfg(feature = "server")]
#[tokio::test]
async fn handler_cleanup_panic_after_terminal_still_closes_connection() {
    tokio::time::timeout(Duration::from_secs(1), async {
        struct PanicsOnDrop;
        impl Drop for PanicsOnDrop {
            fn drop(&mut self) {
                panic!("handler cleanup panic");
            }
        }
        let entered = Arc::new(tokio::sync::Notify::new());
        let mut mux = Mux::new();
        mux.register("/cleanup", {
            let entered = entered.clone();
            move |ctx, _stream| {
                let entered = entered.clone();
                async move {
                    let _guard = PanicsOnDrop;
                    entered.notify_one();
                    ctx.cancellation.cancelled().await;
                    tokio::task::yield_now().await;
                    Ok(())
                }
            }
        })
        .unwrap();
        let gate = Gate::new();
        let (io, peer) = tokio::io::duplex(128);
        let server = tokio::spawn(serve_connection(
            Gated {
                io,
                gate: gate.clone(),
            },
            Arc::new(mux),
            ServerOptions::default(),
        ));
        let client = Client::attach(peer, ConnectionOptions::default()).unwrap();
        let mut stream = client
            .open("/cleanup", CallOptions::default())
            .await
            .unwrap();
        entered.notified().await;
        stream.close().await.unwrap();
        assert!(matches!(stream.finish().await, Err(Error::Closed)));
        assert!(matches!(
            server.await.unwrap(),
            Err(Error::Protocol("handler panicked"))
        ));
        assert!(gate.dropped.load(Ordering::SeqCst));
        assert!(client.open("/again", CallOptions::default()).await.is_err());
        assert!(matches!(stream.finish().await, Err(Error::Closed)));
        let _ = client.shutdown().await;
    })
    .await
    .expect("terminal handler cleanup panic leaked a connection");
}

#[tokio::test]
async fn stale_packets_cannot_reach_a_reused_stream_and_future_ids_fail() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let (io, peer) = tokio::io::duplex(128);
        let client = Client::attach(io, ConnectionOptions::default()).unwrap();
        let mut peer = Peer::new(peer);
        let mut first = client.open("/first", CallOptions::default()).await.unwrap();
        peer.recv().await;
        peer.send(1, 1, Kind::CloseSend, Bytes::new()).await;
        assert!(first.recv().await.unwrap().is_none());
        first.close_send().await.unwrap();
        first.finish().await.unwrap();
        peer.recv().await;
        let mut next = client.open("/next", CallOptions::default()).await.unwrap();
        assert_eq!(peer.recv().await.id.stream, 2);
        // These IDs advance on the wire, but stream 1 is stale for the driver.
        peer.send(1, 2, Kind::Message, Bytes::from_static(b"stale"))
            .await;
        peer.send(1, 3, Kind::Error, Status::new(77, "stale error").encode())
            .await;
        peer.send(2, 1, Kind::Message, Bytes::from_static(b"current"))
            .await;
        assert_eq!(next.recv().await.unwrap().unwrap(), "current");
        peer.send(3, 1, Kind::Message, Bytes::from_static(b"unopened"))
            .await;
        assert!(matches!(
            next.finish().await,
            Err(Error::Protocol("unexpected stream ID"))
        ));
        assert!(client.is_closed());
        first.finish().await.unwrap();
        let _ = client.shutdown().await;
    })
    .await
    .expect("stream-ID routing stalled");
}

#[cfg(feature = "server")]
#[tokio::test]
async fn newer_invoke_waits_for_interrupted_handler_cleanup() {
    tokio::time::timeout(Duration::from_secs(1), async {
        struct Guard(Cancellation);
        impl Drop for Guard {
            fn drop(&mut self) {
                self.0.cancel();
            }
        }
        let entered = Arc::new(tokio::sync::Notify::new());
        let destroyed = Cancellation::new();
        let mut mux = Mux::new();
        mux.register("/old", {
            let entered = entered.clone();
            let destroyed = destroyed.clone();
            move |ctx, _stream| {
                let entered = entered.clone();
                let destroyed = destroyed.clone();
                async move {
                    let _guard = Guard(destroyed);
                    entered.notify_one();
                    ctx.cancellation.cancelled().await;
                    tokio::task::yield_now().await;
                    Ok(())
                }
            }
        })
        .unwrap();
        mux.register("/new", {
            let destroyed = destroyed.clone();
            move |_, mut stream| {
                let destroyed = destroyed.clone();
                async move {
                    assert!(destroyed.is_cancelled(), "new handler overtook old cleanup");
                    let request = stream.recv().await.unwrap().unwrap();
                    assert!(stream.recv().await.unwrap().is_none());
                    stream.send(request).await.unwrap();
                    Ok(())
                }
            }
        })
        .unwrap();
        let (io, peer) = tokio::io::duplex(128);
        let server = tokio::spawn(serve_connection(
            io,
            Arc::new(mux),
            ServerOptions::default(),
        ));
        let mut peer = Peer::new(peer);
        peer.send(1, 1, Kind::Invoke, Bytes::from_static(b"/old"))
            .await;
        entered.notified().await;
        peer.send(2, 1, Kind::Invoke, Bytes::from_static(b"/new"))
            .await;
        peer.send(2, 2, Kind::Message, Bytes::from_static(b"replacement"))
            .await;
        peer.send(2, 3, Kind::CloseSend, Bytes::new()).await;
        let response = peer.recv().await;
        assert_eq!(response.id.stream, 2);
        assert_eq!(response.kind, Kind::Message);
        assert_eq!(response.data, "replacement");
        let end = peer.recv().await;
        assert_eq!(end.id.stream, 2);
        assert_eq!(end.kind, Kind::CloseSend);
        assert!(destroyed.is_cancelled());
        drop(peer);
        server.await.unwrap().unwrap();
    })
    .await
    .expect("replacement Invoke leaked or overtook the old handler");
}

#[tokio::test(start_paused = true)]
async fn repeated_shutdown_waiters_do_not_extend_the_original_grace() {
    use std::future::Future;
    tokio::time::timeout(Duration::from_secs(1), async {
        let gate = Gate::new();
        let (io, peer) = tokio::io::duplex(128);
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions {
                shutdown_grace: Duration::from_millis(50),
                ..Default::default()
            },
        )
        .unwrap();
        let mut peer = Peer::new(peer);
        let mut stream = client
            .open("/wedged", CallOptions::default())
            .await
            .unwrap();
        peer.recv().await;
        gate.allow(0);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(1),
                stream.send(Bytes::from_static(b"pending"))
            )
            .await
            .is_err()
        );
        gate.blocked.notified().await;
        let mut shutdown = Box::pin(client.shutdown());
        std::future::poll_fn(|cx| {
            assert!(shutdown.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        // The next write attempt follows the driver's tick, proving it has
        // registered the original grace timer before virtual time advances.
        gate.blocked.notified().await;
        for _ in 0..4 {
            tokio::time::advance(Duration::from_millis(10)).await;
            let mut another = Box::pin(client.shutdown());
            std::future::poll_fn(|cx| {
                assert!(another.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(another);
            assert!(!gate.dropped.load(Ordering::SeqCst));
        }
        tokio::time::advance(Duration::from_millis(10)).await;
        // Allow timer-wheel rounding, but not a grace restarted by any waiter.
        tokio::time::timeout(Duration::from_millis(2), shutdown)
            .await
            .expect("repeated shutdown extended grace")
            .unwrap();
        assert!(matches!(stream.finish().await, Err(Error::Shutdown)));
        assert!(gate.dropped.load(Ordering::SeqCst));
        assert!(client.is_closed());
        client.shutdown().await.unwrap();
    })
    .await
    .expect("repeated shutdown failed to tear down a wedged write");
}

#[tokio::test(start_paused = true)]
async fn unary_closes_after_response_and_cancels_before_response() {
    for response_started in [false, true] {
        tokio::time::timeout(Duration::from_secs(2), async {
            let (io, peer) = tokio::io::duplex(128);
            let client = Client::attach(
                io,
                ConnectionOptions {
                    soft_cancel: true,
                    ..Default::default()
                },
            )
            .unwrap();
            let server = tokio::spawn(async move {
                let mut peer = Peer::new(peer);
                assert_eq!(peer.recv().await.kind, Kind::Invoke);
                let request = peer.recv().await;
                assert_eq!(request.kind, Kind::Message);
                assert_eq!(request.data, "accepted");
                assert_eq!(peer.recv().await.kind, Kind::CloseSend);
                if response_started {
                    peer.send(1, 1, Kind::Message, "response").await;
                }
                // Without a response, dropping unary sends Cancel. Once a
                // response arrives, unary sends Close without waiting for EOF.
                let end = peer.recv().await;
                assert_eq!(
                    end.kind,
                    if response_started {
                        Kind::Close
                    } else {
                        Kind::Cancel
                    }
                );
                assert_eq!(end.control, !response_started);
                assert_eq!(
                    end.id,
                    Id {
                        stream: 1,
                        message: 4
                    }
                );
                peer.echo(2).await;
                peer
            });
            let result = tokio::time::timeout(
                Duration::from_millis(1),
                client.unary(
                    "/unary",
                    CallOptions::default(),
                    Bytes::from_static(b"accepted"),
                ),
            )
            .await;
            if response_started {
                assert_eq!(result.unwrap().unwrap(), "response");
            } else {
                assert!(result.is_err());
            }
            assert_eq!(
                client
                    .unary(
                        "/echo",
                        CallOptions::default(),
                        Bytes::from_static(b"reused")
                    )
                    .await
                    .unwrap(),
                "reused"
            );
            let _peer = server.await.unwrap();
            client.shutdown().await.unwrap();
        })
        .await
        .expect("dropped unary receive wait prevented reuse");
    }
}

#[tokio::test(start_paused = true)]
async fn dropped_unary_partial_send_finishes_frame_then_cancels_and_reuses() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let gate = Gate::new();
        // Split size two: the /u Invoke takes six bytes, followed by the
        // Message header and one payload byte. Stall inside that first frame.
        gate.allow(11);
        let (io, peer) = tokio::io::duplex(128);
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions {
                split_size: 2,
                soft_cancel: true,
                soft_cancel_grace: Duration::from_millis(50),
                ..Default::default()
            },
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let mut peer = Peer::new(peer);
            let invoke = peer.recv().await;
            assert_eq!(invoke.kind, Kind::Invoke);
            assert_eq!(invoke.data, "/u");
            // The unfinished request must be discarded when Cancel advances
            // the packet ID. No complete Message may reach the application.
            let cancel = peer.recv().await;
            assert_eq!(cancel.kind, Kind::Cancel);
            assert!(cancel.control);
            assert_eq!(
                cancel.id,
                Id {
                    stream: 1,
                    message: 3
                }
            );
            peer.echo(2).await;
            peer
        });
        assert!(
            tokio::time::timeout(
                Duration::from_millis(1),
                client.unary(
                    "/u",
                    CallOptions::default(),
                    Bytes::from_static(b"accepted")
                )
            )
            .await
            .is_err()
        );
        gate.blocked.notified().await;
        assert_eq!(gate.remaining.load(Ordering::SeqCst), 0);
        assert!(!gate.dropped.load(Ordering::SeqCst));
        gate.allow(usize::MAX);
        assert_eq!(
            client
                .unary(
                    "/echo",
                    CallOptions::default(),
                    Bytes::from_static(b"reused")
                )
                .await
                .unwrap(),
            "reused"
        );
        let _peer = server.await.unwrap();
        client.shutdown().await.unwrap();
        assert!(gate.dropped.load(Ordering::SeqCst));
    })
    .await
    .expect("dropped unary partial send prevented reuse");
}

#[tokio::test(start_paused = true)]
async fn dropping_activated_open_during_setup_destroys_transport() {
    use std::future::{Future, poll_fn};

    // No metadata, metadata itself stalled, and Invoke stalled after metadata.
    for (with_metadata, at_invoke) in [(false, true), (true, false), (true, true)] {
        for in_flush in [false, true] {
            tokio::time::timeout(Duration::from_secs(1), async {
                let gate = Gate::new();
                if (with_metadata && at_invoke) || in_flush {
                    gate.flush.store(1, Ordering::SeqCst);
                } else {
                    gate.allow(1);
                }
                let (io, peer) = tokio::io::duplex(256);
                let client = Client::attach(
                    Gated {
                        io,
                        gate: gate.clone(),
                    },
                    ConnectionOptions {
                        soft_cancel: true,
                        soft_cancel_grace: Duration::from_secs(10),
                        ..Default::default()
                    },
                )
                .unwrap();
                let mut options = CallOptions::default();
                if with_metadata {
                    options.metadata.insert("key".into(), "value".into());
                }
                let mut peer = Peer::new(peer);
                let mut opening = Box::pin(client.open("/abandoned", options));
                poll_fn(|cx| {
                    assert!(opening.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                gate.blocked.notified().await;
                if with_metadata && at_invoke {
                    assert_eq!(peer.recv().await.kind, Kind::InvokeMetadata);
                    // Complete only metadata's flush, then park Invoke before
                    // its first byte so the desired next stall can be armed.
                    gate.flush.store(0, Ordering::SeqCst);
                    gate.allow(0);
                    gate.blocked.notified().await;
                    if in_flush {
                        gate.flush.store(1, Ordering::SeqCst);
                    }
                    gate.allow(if in_flush { usize::MAX } else { 1 });
                    gate.blocked.notified().await;
                }
                let kind = if at_invoke {
                    Kind::Invoke
                } else {
                    Kind::InvokeMetadata
                };
                if in_flush {
                    assert_eq!(peer.recv().await.kind, kind);
                } else {
                    assert_eq!(gate.remaining.load(Ordering::SeqCst), 0);
                }
                assert!(!gate.dropped.load(Ordering::SeqCst));
                // Dropping setup must close immediately, even with long soft
                // grace. Do not release the write/flush gate or call shutdown
                // until peer EOF proves OpenGuard initiated the teardown.
                drop(opening);
                let mut tail = Vec::new();
                peer.io.read_to_end(&mut tail).await.unwrap();
                if in_flush {
                    assert!(tail.is_empty());
                } else {
                    assert_eq!(tail, [kind.number() << 1 | 1]);
                }
                assert!(gate.dropped.load(Ordering::SeqCst));
                assert!(client.is_closed());
                assert!(matches!(
                    client.open("/again", CallOptions::default()).await,
                    Err(Error::Cancelled)
                ));
                assert!(matches!(client.shutdown().await, Err(Error::Cancelled)));
            })
            .await
            .expect("dropping activated open did not tear down setup");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn dropping_open_after_invoke_flush_cancels_and_reuses() {
    use std::future::{Future, poll_fn};
    tokio::time::timeout(Duration::from_secs(1), async {
        let gate = Gate::new();
        gate.flush.store(1, Ordering::SeqCst);
        let (io, peer) = tokio::io::duplex(128);
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions {
                soft_cancel: true,
                ..Default::default()
            },
        )
        .unwrap();
        let mut peer = Peer::new(peer);
        let mut opening = Box::pin(client.open("/abandoned", CallOptions::default()));
        poll_fn(|cx| {
            assert!(opening.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        gate.blocked.notified().await;
        assert_eq!(peer.recv().await.kind, Kind::Invoke);
        gate.flush.store(0, Ordering::SeqCst);
        gate.allow(usize::MAX);
        // On this current-thread runtime, poll_flush and its driver-side
        // acknowledgement finish before this notified task resumes. Leave the
        // opening future unpolled, so the completed reply is never consumed.
        gate.flushed.notified().await;
        drop(opening);
        let cancel = peer.recv().await;
        assert_eq!(cancel.kind, Kind::Cancel);
        assert!(cancel.control);
        assert_eq!(
            cancel.id,
            Id {
                stream: 1,
                message: 2
            }
        );
        let (result, ()) = tokio::join!(
            client.unary(
                "/echo",
                CallOptions::default(),
                Bytes::from_static(b"reused")
            ),
            peer.echo(2),
        );
        assert_eq!(result.unwrap(), "reused");
        assert!(!gate.dropped.load(Ordering::SeqCst));
        client.shutdown().await.unwrap();
        assert!(gate.dropped.load(Ordering::SeqCst));
    })
    .await
    .expect("unconsumed open reply leaked its activated stream");
}

#[tokio::test(start_paused = true)]
async fn slow_receiver_stops_reads_but_allows_sends_and_delays_peer_terminal() {
    for terminal in [Kind::Close, Kind::Cancel, Kind::Error] {
        tokio::time::timeout(Duration::from_secs(1), async {
            let gate = Gate::new();
            let (io, peer) = tokio::io::duplex(128);
            let client = Client::attach(
                Gated {
                    io,
                    gate: gate.clone(),
                },
                ConnectionOptions::default(),
            )
            .unwrap();
            let mut peer = Peer::new(peer);
            let mut stream = client.open("/slow", CallOptions::default()).await.unwrap();
            assert_eq!(peer.recv().await.kind, Kind::Invoke);
            peer.send(1, 1, Kind::Message, Bytes::from_static(b"first"))
                .await;
            peer.send(1, 2, Kind::Message, Bytes::from_static(b"second"))
                .await;
            let status = Status::new(77, "remote");
            peer.send(
                1,
                3,
                terminal,
                if terminal == Kind::Error {
                    status.encode()
                } else {
                    Bytes::new()
                },
            )
            .await;
            // Paused time advances only after ready tasks have settled. The
            // terminal stays behind the queued and staged messages.
            assert!(
                tokio::time::timeout(Duration::from_millis(1), stream.finish())
                    .await
                    .is_err()
            );
            let read_bytes = gate.read_bytes.load(Ordering::SeqCst);
            assert!(read_bytes > 0);
            // Put additional bytes in the transport after the driver settled.
            // They belong to the completed old stream and will be ignored.
            peer.send(1, 4, Kind::Message, Bytes::from_static(b"stale"))
                .await;
            stream.send(Bytes::from_static(b"outbound")).await.unwrap();
            let sent = peer.recv().await;
            assert_eq!(sent.kind, Kind::Message);
            assert_eq!(sent.data, "outbound");
            assert!(
                tokio::time::timeout(Duration::from_millis(1), stream.finish())
                    .await
                    .is_err()
            );
            assert_eq!(gate.read_bytes.load(Ordering::SeqCst), read_bytes);
            assert_eq!(stream.recv().await.unwrap().unwrap(), "first");
            assert_eq!(stream.recv().await.unwrap().unwrap(), "second");
            match terminal {
                Kind::Close => {
                    assert!(stream.recv().await.unwrap().is_none());
                    assert!(matches!(stream.finish().await, Err(Error::Closed)));
                }
                Kind::Cancel => {
                    assert!(matches!(stream.recv().await, Err(Error::Cancelled)));
                    assert!(matches!(stream.finish().await, Err(Error::Cancelled)));
                }
                Kind::Error => {
                    assert!(matches!(stream.recv().await, Err(Error::Remote(s)) if s == status));
                    assert!(matches!(stream.finish().await, Err(Error::Remote(s)) if s == status));
                }
                _ => unreachable!(),
            }
            let (result, ()) = tokio::join!(
                client.unary(
                    "/echo",
                    CallOptions::default(),
                    Bytes::from_static(b"reused")
                ),
                peer.echo(2),
            );
            assert_eq!(result.unwrap(), "reused");
            assert!(!gate.dropped.load(Ordering::SeqCst));
            client.shutdown().await.unwrap();
            assert!(gate.dropped.load(Ordering::SeqCst));
        })
        .await
        .expect("slow receiver stalled outbound progress or cleanup");
    }
}

#[tokio::test(start_paused = true)]
async fn dropped_operations_waiting_for_command_capacity_do_not_reach_the_peer() {
    for kind in [Kind::Message, Kind::CloseSend, Kind::Close, Kind::Error] {
        tokio::time::timeout(Duration::from_secs(1), async {
            let gate = Gate::new();
            let (io, peer) = tokio::io::duplex(256);
            let client = Client::attach(
                Gated {
                    io,
                    gate: gate.clone(),
                },
                ConnectionOptions::default(),
            )
            .unwrap();
            let mut peer = Peer::new(peer);
            let mut stream = client.open("/queue", CallOptions::default()).await.unwrap();
            assert_eq!(peer.recv().await.kind, Kind::Invoke);
            gate.allow(2);
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(1),
                    stream.send(Bytes::from_static(b"writing"))
                )
                .await
                .is_err()
            );
            gate.blocked.notified().await;
            // The first command owns a partial frame. The second occupies the
            // capacity-one queue until that write completes.
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(1),
                    stream.send(Bytes::from_static(b"queued"))
                )
                .await
                .is_err()
            );
            let unaccepted = async {
                match kind {
                    Kind::Message => stream.send(Bytes::from_static(b"abandoned")).await,
                    Kind::CloseSend => stream.close_send().await,
                    Kind::Close => stream.close().await,
                    Kind::Error => stream.send_error(Status::new(77, "abandoned")).await,
                    _ => unreachable!(),
                }
            };
            assert!(
                tokio::time::timeout(Duration::from_millis(1), unaccepted)
                    .await
                    .is_err()
            );
            gate.allow(usize::MAX);
            stream.send(Bytes::from_static(b"marker")).await.unwrap();
            stream.close_send().await.unwrap();
            // Exact packet order and IDs distinguish an unaccepted operation
            // from a dropped reply to an accepted command.
            for (message, data) in [(2, "writing"), (3, "queued"), (4, "marker")] {
                let packet = peer.recv().await;
                assert_eq!(packet.kind, Kind::Message);
                assert_eq!(packet.id, Id { stream: 1, message });
                assert_eq!(packet.data, data);
            }
            let closed = peer.recv().await;
            assert_eq!(closed.kind, Kind::CloseSend);
            assert_eq!(
                closed.id,
                Id {
                    stream: 1,
                    message: 5
                }
            );
            peer.send(1, 1, Kind::CloseSend, Bytes::new()).await;
            stream.finish().await.unwrap();
            let (result, ()) = tokio::join!(
                client.unary(
                    "/echo",
                    CallOptions::default(),
                    Bytes::from_static(b"reused")
                ),
                peer.echo(2),
            );
            assert_eq!(result.unwrap(), "reused");
            client.shutdown().await.unwrap();
            assert!(gate.dropped.load(Ordering::SeqCst));
        })
        .await
        .expect("abandoned queue reservation disturbed delivery or reuse");
    }
}

#[cfg(feature = "server")]
#[tokio::test]
async fn unary_reports_remote_status_when_handler_fails_before_reading() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut mux = echo_mux();
        Arc::get_mut(&mut mux)
            .unwrap()
            .register("/error", |_, _| async { Err(Status::new(7, "nope")) })
            .unwrap();
        let (a, b) = tokio::io::duplex(128);
        let server = tokio::spawn(serve_connection(b, mux, ServerOptions::default()));
        let client = Client::attach(a, ConnectionOptions::default()).unwrap();
        // The larger request spans multiple frames and cannot fit in the
        // transport. An early status must survive interruption of that send.
        for size in [1, 128 * 1024] {
            for (path, expected) in [
                ("/error", Status::new(7, "nope")),
                ("/missing", Status::unknown_rpc(b"/missing")),
            ] {
                let result = client
                    .unary(path, CallOptions::default(), vec![42; size].into())
                    .await;
                assert!(
                    matches!(&result, Err(Error::Remote(status)) if *status == expected),
                    "{result:?}"
                );
                assert_eq!(
                    client
                        .unary(
                            "/echo",
                            CallOptions::default(),
                            Bytes::from_static(b"reused")
                        )
                        .await
                        .unwrap(),
                    "reused"
                );
            }
        }
        client.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .expect("early remote status or subsequent connection reuse stalled");
}

#[cfg(all(feature = "stats", feature = "server"))]
#[tokio::test]
async fn unknown_peer_paths_do_not_grow_server_stats() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let stats = stats::Stats::default();
        let mut mux = Mux::new();
        mux.register("/known", |_, mut stream| async move {
            while let Some(message) = stream.recv().await.unwrap() {
                stream.send(message).await.unwrap();
            }
            Ok(())
        })
        .unwrap();
        let (io, peer) = tokio::io::duplex(256);
        let server = tokio::spawn(serve_connection(
            peer,
            std::sync::Arc::new(mux),
            ServerOptions {
                connection: ConnectionOptions {
                    stats: Some(stats.clone()),
                    ..ConnectionOptions::default()
                },
                ..ServerOptions::default()
            },
        ));
        let client = Client::attach(io, ConnectionOptions::default()).unwrap();
        for n in 0..128 {
            assert!(matches!(
                client
                    .unary(
                        format!("/unknown/{n}"),
                        CallOptions::default(),
                        Bytes::new()
                    )
                    .await,
                Err(Error::Remote(_))
            ));
        }
        assert!(stats.snapshot().is_empty());
        client
            .unary("/known", CallOptions::default(), Bytes::from_static(b"x"))
            .await
            .unwrap();
        client.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
        assert_eq!(stats.snapshot().len(), 1);
        assert_eq!(
            stats.get(b"/known"),
            Some(stats::Snapshot {
                read: 1,
                written: 1
            })
        );
    })
    .await
    .expect("stats cardinality test stalled");
}

#[tokio::test]
async fn cancellation_is_seen_while_the_driver_never_idles() {
    tokio::time::timeout(Duration::from_secs(20), async {
        // One-byte frames keep the driver writing; the peer drains each burst
        // before the driver's next wakeup, so it never runs out of work and
        // only the per-wakeup signal check can observe the cancellation.
        let (io, mut peer) = tokio::io::duplex(1 << 20);
        let client = Client::attach(
            io,
            ConnectionOptions {
                split_size: 1,
                ..ConnectionOptions::default()
            },
        )
        .unwrap();
        let received = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        tokio::spawn({
            let received = received.clone();
            async move {
                let mut buf = vec![0; 1 << 16];
                while let Ok(n @ 1..) = peer.read(&mut buf).await {
                    received.fetch_add(n, std::sync::atomic::Ordering::SeqCst);
                }
            }
        });
        let cancel = Cancellation::new();
        let mut stream = client
            .open(
                "/busy",
                CallOptions {
                    cancellation: cancel.clone(),
                    ..CallOptions::default()
                },
            )
            .await
            .unwrap();
        tokio::spawn({
            let received = received.clone();
            async move {
                while received.load(std::sync::atomic::Ordering::SeqCst) < 10_000 {
                    tokio::task::yield_now().await;
                }
                cancel.cancel();
            }
        });
        let payload = Bytes::from(vec![7; 1 << 20]);
        assert!(matches!(stream.send(payload).await, Err(Error::Cancelled)));
        // Each one-byte frame takes at least five bytes on the wire.
        assert!(received.load(std::sync::atomic::Ordering::SeqCst) < 1 << 20);
    })
    .await
    .expect("cancellation was not observed during continuous writes");
}

#[tokio::test]
async fn unary_reports_a_failed_close_of_a_live_stream() {
    // Fails every write once `.1` is set, while reads keep working.
    struct FailWrites(DuplexStream, Arc<std::sync::atomic::AtomicBool>);
    impl AsyncRead for FailWrites {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_read(cx, buf)
        }
    }
    impl AsyncWrite for FailWrites {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            if self.1.load(std::sync::atomic::Ordering::SeqCst) {
                return Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
            }
            Pin::new(&mut self.0).poll_write(cx, bytes)
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_flush(cx)
        }
        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_shutdown(cx)
        }
    }
    for ended in [false, true] {
        tokio::time::timeout(Duration::from_secs(2), async {
        let (io, peer) = tokio::io::duplex(4096);
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let client = Client::attach(FailWrites(io, fail.clone()), ConnectionOptions::default())
            .unwrap();
        let server = tokio::spawn(async move {
            let mut peer = Peer::new(peer);
            assert_eq!(peer.recv().await.kind, Kind::Invoke);
            assert_eq!(peer.recv().await.kind, Kind::Message);
            assert_eq!(peer.recv().await.kind, Kind::CloseSend);
            fail.store(true, std::sync::atomic::Ordering::SeqCst);
            peer.send(1, 1, Kind::Message, "response").await;
            // Ending the stream makes Close a no-op that writes nothing.
            if ended {
                peer.send(1, 2, Kind::CloseSend, "").await;
            }
            peer
        });
        let result = client
            .unary("/live", CallOptions::default(), Bytes::from_static(b"request"))
            .await;
        if ended {
            assert_eq!(result.unwrap(), "response");
        } else {
            // The pinned Go Invoke combines the failed Close into its result.
            assert!(
                matches!(&result, Err(Error::Transport(e)) if e.kind() == std::io::ErrorKind::BrokenPipe),
                "{result:?}"
            );
        }
        drop(server.await.unwrap());
    })
    .await
    .expect("unary with a failing Close stalled");
    }
}

#[tokio::test]
async fn teardown_replies_to_a_pending_close_before_publishing_finish() {
    let _hang = hang_guard();
    // Polls the Close future from inside its own waker, so it sees the
    // driver's state at each wakeup during teardown rather than afterwards.
    type Closing = Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send>>;
    struct Inline {
        future: Mutex<Option<Closing>>,
        result: Mutex<Option<Result<(), Error>>>,
    }
    impl Inline {
        fn poll(self: &Arc<Self>) {
            let waker = std::task::Waker::from(self.clone());
            let Ok(mut slot) = self.future.try_lock() else {
                return;
            };
            if let Some(future) = slot.as_mut()
                && let Poll::Ready(result) = future.as_mut().poll(&mut Context::from_waker(&waker))
            {
                *self.result.lock().unwrap() = Some(result);
                *slot = None;
            }
        }
    }
    impl std::task::Wake for Inline {
        fn wake(self: Arc<Self>) {
            self.poll();
        }
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        let gate = Gate::new();
        let (io, peer) = tokio::io::duplex(4096);
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions::default(),
        )
        .unwrap();
        let mut peer = Peer::new(peer);
        let mut stream = client.open("/close", CallOptions::default()).await.unwrap();
        assert_eq!(peer.recv().await.kind, Kind::Invoke);
        // Hold the Close write so the driver is torn down with it pending.
        gate.allow(0);
        let closing: Closing = Box::pin(tokio::task::unconstrained(
            async move { stream.close().await },
        ));
        let inline = Arc::new(Inline {
            future: Mutex::new(Some(closing)),
            result: Mutex::new(None),
        });
        inline.poll();
        gate.blocked.notified().await;
        client.abort();
        while inline.result.lock().unwrap().is_none() {
            tokio::task::yield_now().await;
        }
        let result = inline.result.lock().unwrap().take().unwrap();
        // The write never finished, so Close must not report success.
        assert!(result.is_err(), "{result:?}");
        drop(peer);
    })
    .await
    .expect("teardown with a pending Close stalled");
}

#[tokio::test]
async fn unary_dropped_after_its_response_keeps_the_connection() {
    let _hang = hang_guard();
    type Caller = Pin<Box<dyn std::future::Future<Output = Result<Bytes, Error>> + Send>>;
    // Reads one byte at a time and, once armed, drops the unary caller while
    // the driver is mid-read, so the driver sees the caller gone before its
    // next pass rather than through a fresh wakeup.
    struct DropCallerOnRead {
        io: DuplexStream,
        armed: Arc<AtomicBool>,
        caller: Arc<Mutex<Option<Caller>>>,
    }
    impl AsyncRead for DropCallerOnRead {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let mut one = [0; 1];
            let mut small = ReadBuf::new(&mut one);
            let result = Pin::new(&mut self.io).poll_read(cx, &mut small);
            if let Poll::Ready(Ok(())) = result {
                buf.put_slice(small.filled());
                if !small.filled().is_empty() && self.armed.load(Ordering::SeqCst) {
                    drop(self.caller.lock().unwrap().take());
                }
            }
            result
        }
    }
    impl AsyncWrite for DropCallerOnRead {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.io).poll_write(cx, bytes)
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.io).poll_flush(cx)
        }
        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.io).poll_shutdown(cx)
        }
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        let (io, peer) = tokio::io::duplex(4096);
        let armed = Arc::new(AtomicBool::new(false));
        let caller: Arc<Mutex<Option<Caller>>> = Arc::new(Mutex::new(None));
        let client = Client::attach(
            DropCallerOnRead {
                io,
                armed: armed.clone(),
                caller: caller.clone(),
            },
            ConnectionOptions {
                soft_cancel: true,
                ..ConnectionOptions::default()
            },
        )
        .unwrap();
        let calling = client.clone();
        *caller.lock().unwrap() = Some(Box::pin(async move {
            calling
                .unary("/drop", CallOptions::default(), Bytes::from_static(b"hi"))
                .await
        }));
        let poll_caller = || {
            std::future::poll_fn(|cx| {
                if let Some(call) = caller.lock().unwrap().as_mut() {
                    let _ = call.as_mut().poll(cx);
                }
                Poll::Ready(())
            })
        };
        poll_caller().await;
        let mut peer = Peer::new(peer);
        assert_eq!(peer.recv().await.kind, Kind::Invoke);
        assert_eq!(peer.recv().await.kind, Kind::Message);
        assert_eq!(peer.recv().await.kind, Kind::CloseSend);
        poll_caller().await;
        armed.store(true, Ordering::SeqCst);
        // A response and a second message arrive together.
        peer.send(1, 1, Kind::Message, "first").await;
        peer.send(1, 2, Kind::Message, "second").await;
        // The dropped call is cancelled softly; the connection stays usable.
        let mut io = peer.into_io();
        tokio::spawn(async move {
            let mut buf = [0; 256];
            while io.read(&mut buf).await.is_ok_and(|n| n > 0) {}
        });
        client.wait_idle().await.unwrap();
        assert!(!client.is_closed());
    })
    .await
    .expect("dropped unary caller stalled the connection");
}

#[tokio::test(start_paused = true)]
async fn early_unary_response_does_not_hide_request_or_close_send_failure() {
    let _hang = hang_guard();
    for cancel_request in [true, false] {
        let gate = Gate::new();
        // Allow Invoke and the request header. In the flush case, also
        // allow the request body so only CloseSend remains to write.
        gate.allow(6 + 4 + if cancel_request { 0 } else { 5 });
        let (io, peer) = tokio::io::duplex(128);
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions::default(),
        )
        .unwrap();
        let mut peer = Peer::new(peer);
        let options = CallOptions::default();
        let cancel = options.cancellation.clone();
        let call = tokio::spawn(async move { client.unary("/s", options, "hello".into()).await });
        gate.blocked.notified().await;
        assert_eq!(peer.recv().await.kind, Kind::Invoke);
        if !cancel_request {
            assert_eq!(peer.recv().await.data, "hello");
            gate.flush.store(1, Ordering::SeqCst);
            gate.allow(usize::MAX);
            assert_eq!(peer.recv().await.kind, Kind::CloseSend);
        }
        peer.send(1, 1, Kind::Message, "ok").await;
        // Let the driver deliver the response before failing the write.
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(gate.read_bytes.load(Ordering::SeqCst), 6);
        if cancel_request {
            cancel.cancel();
            assert!(matches!(call.await.unwrap(), Err(Error::Cancelled)));
        } else {
            gate.flush.store(2, Ordering::SeqCst);
            gate.allow(usize::MAX);
            assert!(matches!(call.await.unwrap(), Err(Error::Transport(e))
                if e.kind() == std::io::ErrorKind::BrokenPipe));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn unary_reports_cancellation_that_cuts_its_request_short() {
    let _hang = hang_guard();
    for case in ["cancel", "deadline", "peer cancel"] {
        tokio::time::timeout(Duration::from_secs(30), async {
            let (io, peer) = tokio::io::duplex(32);
            let client = Client::attach(
                io,
                ConnectionOptions {
                    soft_cancel: true,
                    soft_cancel_grace: Duration::from_secs(5),
                    split_size: 2,
                    ..ConnectionOptions::default()
                },
            )
            .unwrap();
            let mut peer = Peer::new(peer);
            let cancellation = Cancellation::new();
            let options = CallOptions {
                cancellation: cancellation.clone(),
                deadline: (case == "deadline")
                    .then(|| tokio::time::Instant::now() + Duration::from_millis(100)),
                ..CallOptions::default()
            };
            let calling = client.clone();
            let call = tokio::spawn(async move {
                calling
                    .unary("/cut", options, Bytes::from(vec![7; 1000]))
                    .await
            });
            assert_eq!(peer.recv().await.kind, Kind::Invoke);
            // The request's two-byte frames fill the pipe and stall.
            tokio::time::sleep(Duration::from_millis(50)).await;
            match case {
                "cancel" => cancellation.cancel(),
                "deadline" => tokio::time::sleep(Duration::from_millis(100)).await,
                _ => peer.send(1, 1, Kind::Cancel, Bytes::new()).await,
            }
            let mut io = peer.into_io();
            tokio::spawn(async move {
                let mut buf = [0; 256];
                while io.read(&mut buf).await.is_ok_and(|n| n > 0) {}
            });
            let result = call.await.unwrap();
            let expected = if case == "deadline" {
                Error::Deadline
            } else {
                Error::Cancelled
            };
            assert_eq!(
                format!("{result:?}"),
                format!("{:?}", Err::<Bytes, _>(expected)),
                "{case}"
            );
        })
        .await
        .expect("cut-short unary stalled");
    }
}
