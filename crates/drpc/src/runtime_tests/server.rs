use super::*;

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
            gate.block_flush();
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
            gate.release_flush();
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

#[tokio::test(start_paused = true)]
async fn handler_panic_cannot_wait_forever_for_an_unread_status() {
    let _hang = hang_guard();
    let mut mux = Mux::new();
    mux.register("/panic", |_, _| async { panic!("test handler panic") })
        .unwrap();
    let (io, peer) = tokio::io::duplex(4);
    let mut options = ServerOptions::default();
    options.connection.shutdown_grace = Duration::from_millis(50);
    let task = tokio::spawn(serve_connection(io, Arc::new(mux), options));
    let mut peer = Peer::new(peer);
    peer.send(1, 1, Kind::Invoke, "/panic").await;
    // Keep the peer open without reading the panic status.
    let result = tokio::time::timeout(Duration::from_millis(100), task)
        .await
        .expect("blocked panic response retained the connection")
        .unwrap();
    assert!(matches!(result, Err(Error::Protocol("handler panicked"))));
}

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
async fn expired_idle_timer_precedes_an_invoke_before_the_next_timer_tick() {
    let _hang = hang_guard();
    let mut mux = Mux::new();
    let started = Cancellation::new();
    mux.register("/late", {
        let started = started.clone();
        move |_, _| {
            started.cancel();
            async { Ok(()) }
        }
    })
    .unwrap();
    let (io, peer) = tokio::io::duplex(128);
    let mut options = ServerOptions::default();
    options.connection.inactivity_timeout = Some(Duration::from_micros(100));
    let server = tokio::spawn(serve_connection(io, Arc::new(mux), options));
    let mut peer = Peer::new(peer);
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_micros(500)).await;
    peer.send(1, 1, Kind::Invoke, "/late").await;
    tokio::select! {
        biased;
        _ = started.cancelled() => panic!("late invocation reached the handler"),
        result = server => assert!(matches!(result.unwrap(), Err(Error::Deadline))),
    }
}

#[tokio::test(start_paused = true)]
async fn expired_grace_precedes_server_output_before_the_next_timer_tick() {
    let _hang = hang_guard();
    for panics in [false, true] {
        let mut mux = Mux::new();
        mux.register("/fail", move |_, _| async move {
            assert!(!panics, "test handler panic");
            Err(Status::new(1, "failed"))
        })
        .unwrap();
        let gate = Gate::new();
        gate.allow(0);
        let (io, peer) = tokio::io::duplex(128);
        let mut options = ServerOptions::default();
        options.connection.shutdown_grace = Duration::from_micros(100);
        let shutdown = options.shutdown.clone();
        let task = tokio::spawn(serve_connection(
            Gated {
                io,
                gate: gate.clone(),
            },
            Arc::new(mux),
            options,
        ));
        let mut rpc = Peer::new(peer);
        rpc.send(1, 1, Kind::Invoke, "/fail").await;
        gate.blocked.notified().await;
        if !panics {
            shutdown.cancel();
            gate.blocked.notified().await;
        }
        tokio::time::advance(Duration::from_micros(500)).await;
        gate.allow(usize::MAX);
        let result = task.await.unwrap();
        if panics {
            assert!(matches!(result, Err(Error::Protocol("handler panicked"))));
        } else {
            result.unwrap();
        }
        let mut peer = rpc.into_io();
        assert_eq!(peer.read(&mut [0; 1]).await.unwrap(), 0, "panics={panics}");
    }
}

#[tokio::test(start_paused = true)]
async fn deferred_invoke_bounds_interrupted_handler_cleanup_after_disconnect() {
    let _hang = hang_guard();
    let mut mux = Mux::new();
    let entered = Cancellation::new();
    let cleanup = Cancellation::new();
    mux.register("/old", {
        let entered = entered.clone();
        let cleanup = cleanup.clone();
        move |ctx, _| {
            let cleanup = cleanup.clone();
            entered.cancel();
            async move {
                ctx.cancellation.cancelled().await;
                cleanup.cancel();
                std::future::pending().await
            }
        }
    })
    .unwrap();
    let (io, peer) = tokio::io::duplex(128);
    let mut options = ServerOptions::default();
    options.connection.shutdown_grace = Duration::from_millis(10);
    let server = tokio::spawn(serve_connection(io, Arc::new(mux), options));
    let mut peer = Peer::new(peer);
    peer.send(1, 1, Kind::Invoke, "/old").await;
    entered.cancelled().await;
    peer.send(2, 1, Kind::Invoke, "/new").await;
    cleanup.cancelled().await;
    drop(peer);
    let result = tokio::time::timeout(Duration::from_millis(20), server)
        .await
        .expect("stuck cleanup retained a disconnected peer")
        .unwrap();
    assert!(matches!(result, Err(Error::Deadline)), "{result:?}");
}
