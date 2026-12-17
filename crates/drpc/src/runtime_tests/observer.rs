use super::*;

#[tokio::test(start_paused = true)]
async fn cancellation_at_call_start_prevents_invoke() {
    let _hang = hang_guard();
    #[derive(Debug)]
    struct CancelAtStart(Cancellation);
    impl observe::Observer for CancelAtStart {
        fn event(&self, event: &observe::Event<'_>) {
            if matches!(event, observe::Event::CallStarted { .. }) {
                self.0.cancel();
            }
        }
    }

    for unary in [false, true] {
        let (io, mut peer) = tokio::io::duplex(128);
        let options = CallOptions::default();
        let client = Client::attach(
            io,
            ConnectionOptions {
                soft_cancel: true,
                observer: Some(Arc::new(CancelAtStart(options.cancellation.clone()))),
                ..Default::default()
            },
        )
        .unwrap();
        let result = if unary {
            client.unary("/rpc", options, "data".into()).await.map(drop)
        } else {
            client.open("/rpc", options).await.map(drop)
        };
        assert!(matches!(result, Err(Error::Cancelled)));
        assert!(matches!(client.wait_idle().await, Err(Error::Cancelled)));
        assert_eq!(peer.read(&mut [0; 1]).await.unwrap(), 0);
    }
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
            gate.block_flush();
            let mut close = Box::pin(stream.close_send());
            assert!(
                std::future::poll_fn(|cx| Poll::Ready(close.as_mut().poll(cx).is_pending())).await
            );
            gate.blocked.notified().await;
            peer.recv().await;
            peer.send(1, 1, Kind::CloseSend, Bytes::new()).await;
            assert!(events.finishes.lock().unwrap().is_empty());
            tokio::time::advance(Duration::from_secs(3)).await;
            gate.release_flush();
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
