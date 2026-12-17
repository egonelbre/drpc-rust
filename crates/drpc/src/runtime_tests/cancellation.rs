use super::*;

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
                        gate.block_flush();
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
            gate.block_flush();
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

#[tokio::test(start_paused = true)]
async fn cancellation_inside_ready_io_stops_request_frames() {
    let _hang = hang_guard();
    struct CancelWriter {
        io: tokio::io::WriteHalf<DuplexStream>,
        token: Cancellation,
        during_flush: bool,
        invoked: bool,
    }
    impl AsyncWrite for CancelWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            if self.invoked && !self.during_flush {
                self.token.cancel();
            }
            Pin::new(&mut self.io).poll_write(cx, buf)
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            if self.during_flush {
                self.token.cancel();
            }
            self.invoked = true;
            Pin::new(&mut self.io).poll_flush(cx)
        }
        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.io).poll_shutdown(cx)
        }
    }
    for during_flush in [true, false] {
        for grace in [Duration::ZERO, Duration::from_secs(1)] {
            let (io, mut peer) = tokio::io::duplex(128);
            let options = CallOptions::default();
            let (reader, io) = tokio::io::split(io);
            let writer = CancelWriter {
                io,
                token: options.cancellation.clone(),
                during_flush,
                invoked: false,
            };
            let client = Client::attach(
                tokio::io::join(reader, writer),
                ConnectionOptions {
                    soft_cancel: true,
                    soft_cancel_grace: grace,
                    split_size: 4,
                    ..Default::default()
                },
            )
            .unwrap();
            assert!(matches!(
                client.unary("/rpc", options, "abcdefghijkl".into()).await,
                Err(Error::Cancelled)
            ));
            let mut buf = [0; 128];
            let n = peer.read(&mut buf).await.unwrap();
            let (_, invoke_len) = wire::parse_frame(&buf[..n], 128).unwrap().unwrap();
            if during_flush {
                assert_eq!(n, invoke_len);
                assert!(client.is_closed());
            } else if grace.is_zero() {
                assert!(client.is_closed());
                assert!(n < invoke_len + 8);
            } else {
                let (message, len) = wire::parse_frame(&buf[invoke_len..n], 128)
                    .unwrap()
                    .unwrap();
                assert_eq!(message.kind, Kind::Message);
                let (cancel, tail) = wire::parse_frame(&buf[invoke_len + len..n], 128)
                    .unwrap()
                    .unwrap();
                assert_eq!(cancel.kind, Kind::Cancel);
                assert_eq!(n, invoke_len + len + tail);
                assert!(client.is_idle());
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn cancel_flush_must_finish_by_its_absolute_deadline() {
    let _hang = hang_guard();
    for grace in [Duration::ZERO, Duration::from_micros(100)] {
        let gate = Gate::new();
        let (io, _peer) = tokio::io::duplex(128);
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions {
                soft_cancel: true,
                soft_cancel_grace: grace,
                cancel_write_timeout: Duration::from_micros(100),
                ..Default::default()
            },
        )
        .unwrap();
        let stream = client.open("/rpc", CallOptions::default()).await.unwrap();
        gate.block_flush();
        stream.cancel();
        gate.blocked.notified().await;
        tokio::time::advance(Duration::from_micros(500)).await;
        gate.release_flush();
        assert!(matches!(stream.finish().await, Err(Error::Cancelled)));
        assert!(client.is_closed());
    }
}

struct FailRead {
    cancellation: Option<Cancellation>,
    remaining: Arc<AtomicUsize>,
}
impl AsyncRead for FailRead {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.remaining.fetch_sub(1, Ordering::SeqCst) == 1 {
            if let Some(cancel) = &self.cancellation {
                cancel.cancel();
            } else {
                return Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
            }
        }
        Poll::Pending
    }
}

#[tokio::test(start_paused = true)]
async fn cancellation_from_close_read_keeps_connection_reusable() {
    // Cancel on the outer read or the read inside Close.
    for read in 1..=2 {
        let options = CallOptions::default();
        let remaining = Arc::new(AtomicUsize::new(usize::MAX));
        let reader = FailRead {
            cancellation: Some(options.cancellation.clone()),
            remaining: remaining.clone(),
        };
        let client = Client::attach(
            tokio::io::join(reader, tokio::io::sink()),
            ConnectionOptions {
                soft_cancel: true,
                soft_cancel_grace: Duration::from_secs(1),
                ..Default::default()
            },
        )
        .unwrap();
        let mut stream = client.open("/rpc", options).await.unwrap();
        remaining.store(read, Ordering::SeqCst);
        stream.close().await.unwrap();
        assert!(matches!(stream.finish().await, Err(Error::Cancelled)));
        assert!(client.is_idle());
    }
}

#[tokio::test]
async fn shutdown_precedes_cancellation_in_the_same_write() {
    impl std::fmt::Debug for BeginShutdown {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("BeginShutdown")
        }
    }
    struct BeginShutdown(Cancellation, Mutex<Option<Client>>);
    impl observe::Observer for BeginShutdown {
        fn event(&self, ev: &observe::Event<'_>) {
            if matches!(ev, observe::Event::Written { .. })
                && let Some(client) = self.1.lock().unwrap().take()
            {
                let mut shutdown = std::pin::pin!(client.shutdown());
                assert!(
                    shutdown
                        .as_mut()
                        .poll(&mut Context::from_waker(std::task::Waker::noop()))
                        .is_pending()
                );
                self.0.cancel();
            }
        }
    }
    let options = CallOptions::default();
    let observer = Arc::new(BeginShutdown(
        options.cancellation.clone(),
        Mutex::new(None),
    ));
    let (io, _peer) = tokio::io::duplex(128);
    let client = Client::attach(
        io,
        ConnectionOptions {
            observer: Some(observer.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    *observer.1.lock().unwrap() = Some(client.clone());
    assert!(client.open("/x", options).await.is_err());
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn live_close_reports_teardown_during_its_read_check() {
    let _hang = hang_guard();
    for cancel in [true, false] {
        let options = CallOptions::default();
        let remaining = Arc::new(AtomicUsize::new(usize::MAX));
        let reader = FailRead {
            cancellation: cancel.then(|| options.cancellation.clone()),
            remaining: remaining.clone(),
        };
        let client = Client::attach(
            tokio::io::join(reader, tokio::io::sink()),
            ConnectionOptions::default(),
        )
        .unwrap();
        let mut stream = client.open("/rpc", options).await.unwrap();
        // One outer read, then the read inside the dequeued Close.
        remaining.store(2, Ordering::SeqCst);
        for result in [stream.close().await, stream.finish().await] {
            if cancel {
                assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
            } else {
                assert!(
                    matches!(&result, Err(Error::Transport(e)) if e.kind() == std::io::ErrorKind::BrokenPipe),
                    "{result:?}"
                );
            }
        }
        assert!(client.is_closed());
        stream.close().await.unwrap();
    }
}
