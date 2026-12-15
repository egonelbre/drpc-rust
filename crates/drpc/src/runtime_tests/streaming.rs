use super::*;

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
