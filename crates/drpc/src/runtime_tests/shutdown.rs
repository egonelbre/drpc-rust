use super::*;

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
#[tokio::test(start_paused = true)]
async fn draining_server_rejects_new_invoke_without_running_handler() {
    let _hang = hang_guard();
    for (with_metadata, invoke) in [(false, true), (true, true), (true, false)] {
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
        if with_metadata {
            let data = metadata::Metadata::from([("k".into(), "v".into())]);
            peer.send(2, 1, Kind::InvokeMetadata, metadata::encode(&data).unwrap())
                .await;
        }
        if invoke {
            peer.send(2, if with_metadata { 2 } else { 1 }, Kind::Invoke, "/new")
                .await;
            let packet = peer.recv().await;
            assert_eq!(packet.kind, Kind::Error);
            assert_eq!(
                Status::decode(&packet.data),
                Status::new(0, "server shutting down")
            );
        }
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("waiting for Invoke exceeded shutdown grace")
            .unwrap()
            .unwrap();
        assert!(!called.load(Ordering::SeqCst));
    }
}

#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn draining_server_finishes_buffered_frames_before_closing() {
    let _hang = hang_guard();
    let shutdown = Cancellation::new();
    let mut mux = Mux::new();
    mux.register("/first", |_, _| async { Ok(()) }).unwrap();
    let (io, peer) = tokio::io::duplex(256);
    let server = tokio::spawn(serve_connection(
        io,
        Arc::new(mux),
        ServerOptions {
            shutdown: shutdown.clone(),
            ..Default::default()
        },
    ));
    let mut peer = Peer::new(peer);
    peer.send(1, 1, Kind::Invoke, "/first").await;
    assert_eq!(peer.recv().await.kind, Kind::CloseSend);
    shutdown.cancel();
    tokio::task::yield_now().await;

    // Queue the old call's final packet and the next call together. Peer
    // splits the metadata across three frames, each read in a separate step.
    let data = metadata::Metadata::from([("k".into(), "v".into())]);
    peer.send(1, 2, Kind::CloseSend, "").await;
    peer.send(2, 1, Kind::InvokeMetadata, metadata::encode(&data).unwrap())
        .await;
    peer.send(2, 2, Kind::Invoke, "/new").await;
    let packet = peer.recv().await;
    assert_eq!(packet.kind, Kind::Error);
    assert_eq!(
        Status::decode(&packet.data),
        Status::new(0, "server shutting down")
    );
    server.await.unwrap().unwrap();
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

#[derive(Clone, Copy)]
enum TransportClose {
    Ready,
    Stalled,
    Busy,
}

struct ShutdownProbe {
    io: DuplexStream,
    called: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
    close: TransportClose,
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
        match self.close {
            TransportClose::Ready => Pin::new(&mut self.io).poll_shutdown(cx),
            TransportClose::Stalled => Poll::Pending,
            TransportClose::Busy => {
                while let Poll::Ready(budget) = tokio::task::coop::poll_proceed(cx) {
                    budget.made_progress();
                }
                Poll::Pending
            }
        }
    }
}

#[cfg(feature = "server")]
#[test]
fn peer_eof_with_immediate_transport_close_needs_no_timer() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let (io, peer) = tokio::io::duplex(128);
    drop(peer);
    runtime
        .block_on(serve_connection(
            io,
            Arc::new(Mux::new()),
            ServerOptions::default(),
        ))
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn peer_eof_rejects_queued_and_new_calls_before_transport_shutdown_finishes() {
    let (io, peer) = tokio::io::duplex(64);
    let called = Arc::new(AtomicBool::new(false));
    let client = Client::attach(
        ShutdownProbe {
            io,
            called: called.clone(),
            dropped: Arc::default(),
            close: TransportClose::Stalled,
        },
        ConnectionOptions::default(),
    )
    .unwrap();
    // Abandon the first call so the driver's next read sees EOF while
    // the second call is still queued.
    let mut first = Box::pin(client.open("/first", CallOptions::default()));
    let mut queued = Box::pin(client.open("/queued", CallOptions::default()));
    std::future::poll_fn(|cx| {
        assert!(first.as_mut().poll(cx).is_pending());
        assert!(queued.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(first);
    drop(peer);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(called.load(Ordering::SeqCst));
    assert!(client.is_closed());
    assert!(matches!(
        tokio::time::timeout(Duration::from_millis(10), queued).await,
        Ok(Err(Error::Closed))
    ));
    let options = CallOptions {
        deadline: Some(tokio::time::Instant::now() + Duration::from_millis(10)),
        ..Default::default()
    };
    assert!(matches!(
        client.open("/rpc", options.clone()).await,
        Err(Error::Closed)
    ));
    assert!(matches!(
        client.unary("/rpc", options, Bytes::new()).await,
        Err(Error::Closed)
    ));
}

#[test]
fn draining_a_full_queue_on_peer_eof_needs_no_timer() {
    let _hang = hang_guard();
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let (io, peer) = tokio::io::duplex(64);
            let called = Arc::new(AtomicBool::new(false));
            let client = Client::attach(
                ShutdownProbe {
                    io,
                    called: called.clone(),
                    dropped: Arc::default(),
                    close: TransportClose::Ready,
                },
                ConnectionOptions {
                    open_capacity: 256,
                    ..Default::default()
                },
            )
            .unwrap();
            let mut queued: Vec<_> = (0..256)
                .map(|_| Box::pin(client.open("/rpc", CallOptions::default())))
                .collect();
            tokio::task::unconstrained(std::future::poll_fn(|cx| {
                for open in &mut queued {
                    assert!(open.as_mut().poll(cx).is_pending());
                }
                Poll::Ready(())
            }))
            .await;
            // Make the first open the abandoned one so the driver sees EOF
            // before admitting a call.
            drop(queued.remove(0));
            drop(peer);
            for open in queued {
                assert!(matches!(open.await, Err(Error::Closed)));
            }
            assert!(matches!(client.shutdown().await, Err(Error::Closed)));
            assert!(called.load(Ordering::SeqCst));
        });
}

#[tokio::test(start_paused = true)]
async fn idle_transport_shutdown_is_attempted_and_bounded() {
    for close in [TransportClose::Ready, TransportClose::Stalled] {
        let (io, _peer) = tokio::io::duplex(64);
        let called = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let grace = Duration::from_millis(10);
        let client = Client::attach(
            ShutdownProbe {
                io,
                called: called.clone(),
                dropped: dropped.clone(),
                close,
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

// A busy transport keeps the runtime runnable, so use a real clock.
#[tokio::test]
async fn busy_transport_cannot_starve_the_shutdown_timer() {
    let (io, _peer) = tokio::io::duplex(64);
    let probe = ShutdownProbe {
        io,
        called: Arc::default(),
        dropped: Arc::default(),
        close: TransportClose::Busy,
    };
    let client = Client::attach(
        probe,
        ConnectionOptions {
            shutdown_grace: Duration::from_millis(5),
            ..Default::default()
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), client.shutdown())
        .await
        .expect("transport starved the grace timer")
        .unwrap();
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
                gate.block_flush();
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
                        gate.fail_flush();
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

#[tokio::test(start_paused = true)]
async fn shutdown_rejects_all_queued_opens_before_transport_close() {
    let _hang = hang_guard();
    check_queued_shutdown(PeerState::Open).await;
    check_queued_shutdown(PeerState::IdleEof).await;
    check_queued_shutdown(PeerState::ActiveEof).await;
}

enum PeerState {
    Open,
    IdleEof,
    ActiveEof,
}

async fn check_queued_shutdown(peer: PeerState) {
    let active = matches!(peer, PeerState::ActiveEof);
    let (io, _peer) = tokio::io::duplex(64);
    let called = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let probe = ShutdownProbe {
        io,
        called: called.clone(),
        dropped: dropped.clone(),
        close: TransportClose::Stalled,
    };
    let options = ConnectionOptions {
        open_capacity: 256,
        shutdown_grace: Duration::from_secs(60),
        ..Default::default()
    };
    let readable = Arc::new(AtomicBool::new(false));
    let client = if !matches!(peer, PeerState::Open) {
        // Unlike DuplexStream, this reader can report EOF with no budget left.
        struct Eof(Arc<AtomicBool>);
        impl AsyncRead for Eof {
            fn poll_read(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
                _: &mut ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                if self.0.load(Ordering::SeqCst) {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            }
        }
        Client::attach(tokio::io::join(Eof(readable.clone()), probe), options)
    } else {
        Client::attach(probe, options)
    }
    .unwrap();
    let stream = if active {
        Some(
            client
                .open("/active", CallOptions::default())
                .await
                .unwrap(),
        )
    } else {
        None
    };
    let mut opens: Vec<_> = (0..256)
        .map(|_| Box::pin(client.open("/q", CallOptions::default())))
        .collect();
    let mut draining = Box::pin(client.shutdown());
    // Queue more requests than a driver poll can process before yielding.
    tokio::task::unconstrained(std::future::poll_fn(|cx| {
        for req in &mut opens {
            assert!(req.as_mut().poll(cx).is_pending());
        }
        readable.store(true, Ordering::SeqCst);
        assert!(draining.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    }))
    .await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(called.load(Ordering::SeqCst), !active);
    assert_eq!(dropped.load(Ordering::SeqCst), active);
    for (i, req) in opens.into_iter().enumerate() {
        let rejected = tokio::time::timeout(Duration::from_millis(10), req).await;
        assert!(
            matches!(rejected, Ok(Err(Error::Shutdown))),
            "open {i} was not rejected promptly"
        );
    }
    if let Some(stream) = stream {
        assert!(matches!(stream.finish().await, Err(Error::Closed)));
        assert!(matches!(draining.await, Err(Error::Closed)));
    } else {
        draining.await.unwrap();
    }
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn shutdown_during_eof_rejects_queued_opens() {
    let _hang = hang_guard();
    struct Eof(Arc<Mutex<Option<Client>>>);
    impl AsyncRead for Eof {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            _: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let client = self.0.lock().unwrap().take();
            if let Some(client) = client {
                assert!(Box::pin(client.shutdown()).as_mut().poll(cx).is_pending());
                return Poll::Ready(Ok(()));
            }
            Poll::Pending
        }
    }
    let activate = Arc::new(Mutex::new(None));
    let client = Client::attach(
        tokio::io::join(Eof(activate.clone()), tokio::io::sink()),
        ConnectionOptions::default(),
    )
    .unwrap();
    let mut stream = client
        .open("/active", CallOptions::default())
        .await
        .unwrap();
    let mut queued = Box::pin(client.open("/queued", CallOptions::default()));
    std::future::poll_fn(|cx| {
        assert!(queued.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    *activate.lock().unwrap() = Some(client.clone());
    let _ = stream.send("x".into()).await;
    assert!(matches!(stream.finish().await, Err(Error::Closed)));
    assert!(matches!(client.shutdown().await, Err(Error::Closed)));
    assert!(matches!(queued.await, Err(Error::Shutdown)));
}

#[cfg(feature = "server")]
#[tokio::test(start_paused = true)]
async fn shutdown_before_admission_skips_the_buffered_handler() {
    let _hang = hang_guard();
    #[derive(Debug)]
    struct CancelRead(Cancellation);
    impl observe::Observer for CancelRead {
        fn event(&self, ev: &observe::Event<'_>) {
            if matches!(ev, observe::Event::Read { .. }) {
                self.0.cancel()
            }
        }
    }
    let shutdown = Cancellation::new();
    let mut mux = Mux::new();
    let ran = Arc::new(AtomicBool::new(false));
    let called = ran.clone();
    mux.register("/first", move |_, _| {
        called.store(true, Ordering::SeqCst);
        async { Ok(()) }
    })
    .unwrap();
    let (io, peer) = tokio::io::duplex(128);
    let mut peer = Peer::new(peer);
    peer.send(1, 1, Kind::Invoke, "/first").await;
    serve_connection(
        io,
        Arc::new(mux),
        ServerOptions {
            connection: ConnectionOptions {
                observer: Some(Arc::new(CancelRead(shutdown.clone()))),
                ..Default::default()
            },
            shutdown,
        },
    )
    .await
    .unwrap();
    assert!(!ran.load(Ordering::SeqCst));
}
