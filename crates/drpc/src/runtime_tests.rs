use crate::{
    wire::{Id, Kind, Limits, Packet, Reader, Writer},
    *,
};
use bytes::Bytes;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

struct Peer {
    io: DuplexStream,
    reader: Reader,
}
impl Peer {
    fn new(io: DuplexStream) -> Self {
        Self {
            io,
            reader: Reader::new(Limits::default()).unwrap(),
        }
    }
    async fn recv(&mut self) -> Packet {
        loop {
            if let Some(packet) = self.reader.next_packet().unwrap() {
                return packet;
            }
            let mut byte = [0];
            self.io.read_exact(&mut byte).await.unwrap();
            self.reader.feed(&byte).unwrap();
        }
    }
    async fn send(&mut self, sid: u64, message: u64, kind: Kind, data: impl Into<Bytes>) {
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
    async fn echo(&mut self, sid: u64) {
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

#[tokio::test]
async fn cancel_control_packet_preserves_connection_for_next_call() {
    let (io, peer) = tokio::io::duplex(64);
    let options = ConnectionOptions {
        soft_cancel: true,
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
}

#[tokio::test]
async fn remote_close_is_eof_but_finish_retains_closed_status() {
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
    let dropped = Arc::new(AtomicBool::new(false));
    let client = Client::attach(
        Wedged {
            dropped: dropped.clone(),
            zero: false,
        },
        ConnectionOptions {
            soft_cancel: true,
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
    remaining: AtomicUsize,
    waker: Mutex<Option<std::task::Waker>>,
    blocked: tokio::sync::Notify,
    dropped: AtomicBool,
}
impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            remaining: AtomicUsize::new(usize::MAX),
            waker: Mutex::new(None),
            blocked: tokio::sync::Notify::new(),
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
        Pin::new(&mut self.io).poll_read(cx, buf)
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
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[tokio::test(start_paused = true)]
async fn grace_finishes_only_current_frame_then_sends_cancel_and_reuses() {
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
    let gate = Gate::new();
    let (io, peer) = tokio::io::duplex(128);
    let client = Client::attach(
        Gated {
            io,
            gate: gate.clone(),
        },
        ConnectionOptions {
            soft_cancel: true,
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
}

#[tokio::test(start_paused = true)]
async fn dropped_send_future_still_delivers_accepted_message() {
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
    for kind in [Kind::Close, Kind::Error, Kind::CloseSend] {
        for use_deadline in [false, true] {
            let gate = Gate::new();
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
            gate.allow(0);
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
            let _ = tokio::time::timeout(Duration::from_secs(1), stream.finish())
                .await
                .expect("terminal write must tear down");
            assert!(gate.dropped.load(Ordering::SeqCst));
        }
    }
}
