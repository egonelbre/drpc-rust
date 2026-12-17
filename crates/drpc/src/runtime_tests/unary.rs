use super::*;

#[tokio::test(start_paused = true)]
async fn cancellation_waits_for_an_admitted_unary_call_only() {
    let _hang = hang_guard();
    let (io, peer) = tokio::io::duplex(128);
    let mut peer = Peer::new(peer);
    let client = Client::attach(
        io,
        ConnectionOptions {
            soft_cancel: true,
            ..Default::default()
        },
    )
    .unwrap();
    let options = CallOptions::default();
    let cancel = options.cancellation.clone();
    let mut call = std::pin::pin!(client.unary("/rpc", options, "data".into()));
    std::future::poll_fn(|cx| {
        assert!(call.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    for kind in [Kind::Invoke, Kind::Message, Kind::CloseSend] {
        assert_eq!(peer.recv().await.kind, kind);
    }

    // A queued timeout must not wait for the first call to finish.
    let queued = CallOptions {
        deadline: Some(tokio::time::Instant::now() + Duration::from_millis(10)),
        ..Default::default()
    };
    assert!(matches!(
        client.unary("/queued", queued, Bytes::new()).await,
        Err(Error::Deadline)
    ));
    // The first caller still hasn't collected its Invoke acknowledgement.
    cancel.cancel();
    assert!(matches!(call.await, Err(Error::Cancelled)));
    assert!(client.is_idle());
    assert_eq!(peer.recv().await.kind, Kind::Cancel);
    let (result, ()) = tokio::join!(
        client.unary("/again", CallOptions::default(), "ok".into()),
        peer.echo(2)
    );
    assert_eq!(result.unwrap(), "ok");
}

#[tokio::test(start_paused = true)]
async fn peer_errors_and_cancellation_during_invoke_flush() {
    let _hang = hang_guard();
    #[derive(Debug)]
    enum Stop {
        Flushed,
        WriteFailure,
        Cancel,
        Deadline,
    }
    for (kind, stop) in [
        (Kind::Cancel, Stop::Flushed),
        (Kind::Cancel, Stop::WriteFailure),
        (Kind::Cancel, Stop::Deadline),
        (Kind::Error, Stop::WriteFailure),
        (Kind::Error, Stop::Cancel),
        (Kind::Error, Stop::Deadline),
    ] {
        for unary in [true, false] {
            let (io, peer) = tokio::io::duplex(128);
            let gate = Gate::new();
            gate.block_flush();
            let client = Client::attach(
                Gated {
                    io,
                    gate: gate.clone(),
                },
                ConnectionOptions::default(),
            )
            .unwrap();
            let options = CallOptions {
                deadline: Some(tokio::time::Instant::now() + Duration::from_secs(1)),
                ..Default::default()
            };
            let cancel = options.cancellation.clone();
            let reject = async {
                let mut peer = Peer::new(peer);
                assert_eq!(peer.recv().await.kind, Kind::Invoke);
                let data = if kind == Kind::Cancel {
                    Bytes::new()
                } else {
                    Status::new(7, "rejected").encode()
                };
                peer.send(1, 1, kind, data).await;
                // Let the driver read the status before interrupting the flush.
                tokio::time::sleep(Duration::from_millis(1)).await;
                match stop {
                    Stop::Flushed => gate.release_flush(),
                    Stop::WriteFailure => gate.fail_flush(),
                    Stop::Cancel => cancel.cancel(),
                    Stop::Deadline => {}
                }
                peer
            };
            let call = async {
                if unary {
                    client.unary("/rpc", options, Bytes::new()).await.map(drop)
                } else {
                    client.open("/rpc", options).await.map(drop)
                }
            };
            let (result, _peer) = tokio::join!(call, reject);
            assert!(
                match kind {
                    Kind::Cancel => matches!(result, Err(Error::Cancelled)),
                    _ => matches!(&result, Err(Error::Remote(status)) if status.code == 7),
                },
                "{kind:?}, {stop:?}, unary={unary}, {result:?}"
            );
            if matches!(stop, Stop::Flushed) {
                client.wait_idle().await.unwrap();
            } else {
                assert!(client.wait_idle().await.is_err());
                assert!(client.is_closed());
            }
        }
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
async fn unary_checks_for_rejection_after_peer_half_close() {
    let _hang = hang_guard();
    for rejected in [false, true] {
        let gate = Gate::new();
        // Let Invoke flush, then pause the request before its first byte.
        gate.allow(4 + "/rpc".len());
        let (io, peer) = tokio::io::duplex(128);
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions::default(),
        )
        .unwrap();
        let respond = async {
            let mut peer = Peer::new(peer);
            assert_eq!(peer.recv().await.kind, Kind::Invoke);
            gate.blocked.notified().await;
            gate.block_flush();
            gate.allow(usize::MAX);
            assert_eq!(peer.recv().await.kind, Kind::Message);
            peer.send(1, 1, Kind::CloseSend, Bytes::new()).await;
            if rejected {
                peer.send(1, 2, Kind::Error, Status::new(7, "rejected").encode())
                    .await;
            }
            // Both packets arrive while the request still owns its flush.
            tokio::time::sleep(Duration::from_millis(1)).await;
            gate.release_flush();
            peer
        };
        let (result, _peer) = tokio::join!(
            client.unary("/rpc", CallOptions::default(), Bytes::new()),
            respond
        );
        if rejected {
            assert!(
                matches!(&result, Err(Error::Remote(status)) if status.code == 7),
                "{result:?}"
            );
        } else {
            assert!(matches!(
                result,
                Err(Error::Protocol("missing unary response"))
            ));
        }
    }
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
        assert_eq!(gate.remaining(), 0);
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
async fn unary_dropped_after_its_response_keeps_the_connection() {
    let _hang = hang_guard();
    type Caller = Pin<Box<dyn std::future::Future<Output = Result<Bytes, Error>> + Send>>;
    struct ReplyReady(tokio::sync::Notify);
    impl std::task::Wake for ReplyReady {
        fn wake(self: Arc<Self>) {
            self.0.notify_one();
        }
    }

    // Drop the stored caller during a read, before the driver can poll
    // the cancellation signal on its next wakeup.
    struct DropCallerOnRead {
        io: DuplexStream,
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
                if !small.filled().is_empty() {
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
        let caller: Arc<Mutex<Option<Caller>>> = Arc::new(Mutex::new(None));
        let client = Client::attach(
            DropCallerOnRead {
                io,
                caller: caller.clone(),
            },
            ConnectionOptions {
                soft_cancel: true,
                ..ConnectionOptions::default()
            },
        )
        .unwrap();
        let calling = client.clone();
        let mut call: Caller = Box::pin(async move {
            calling
                .unary("/drop", CallOptions::default(), Bytes::from_static(b"hi"))
                .await
        });
        assert!(
            call.as_mut()
                .poll(&mut Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        let mut peer = Peer::new(peer);
        assert_eq!(peer.recv().await.kind, Kind::Invoke);
        assert_eq!(peer.recv().await.kind, Kind::Message);
        assert_eq!(peer.recv().await.kind, Kind::CloseSend);

        // Consume the Invoke acknowledgement and wait for the response
        // channel to wake us. Do not poll again to request Close.
        let ready = Arc::new(ReplyReady(tokio::sync::Notify::new()));
        let waker = std::task::Waker::from(ready.clone());
        assert!(
            call.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        peer.send(1, 1, Kind::Message, "first").await;
        ready.0.notified().await;

        *caller.lock().unwrap() = Some(call);
        peer.send(1, 2, Kind::Message, "second").await;
        let cancel = peer.recv().await;
        assert_eq!(cancel.id.stream, 1);
        assert_eq!(cancel.kind, Kind::Cancel);
        let (reply, ()) = tokio::join!(
            client.unary(
                "/echo",
                CallOptions::default(),
                Bytes::from_static(b"reused")
            ),
            peer.echo(2),
        );
        assert_eq!(reply.unwrap(), "reused");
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
            gate.block_flush();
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
            gate.fail_flush();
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

#[tokio::test(start_paused = true)]
async fn unary_cancellation_wins_until_close_send_flushes() {
    let _hang = hang_guard();
    for deadline in [false, true] {
        for extra in [0, 6] {
            for (early_reply, disconnect) in [(true, false), (true, true), (false, true)] {
                let gate = Gate::new();
                // Stop inside Message, or inside CloseSend.
                gate.allow(6 + 4 + extra);
                let (io, peer) = tokio::io::duplex(128);
                let client = Client::attach(
                    Gated {
                        io,
                        gate: gate.clone(),
                    },
                    ConnectionOptions {
                        soft_cancel: true,
                        soft_cancel_grace: Duration::from_secs(2),
                        ..Default::default()
                    },
                )
                .unwrap();
                let mut peer = Peer::new(peer);
                let options = CallOptions {
                    deadline: deadline
                        .then(|| tokio::time::Instant::now() + Duration::from_millis(10)),
                    ..Default::default()
                };
                let cancel = options.cancellation.clone();
                let calling = client.clone();
                let call =
                    tokio::spawn(async move { calling.unary("/s", options, "hello".into()).await });
                gate.blocked.notified().await;

                assert_eq!(peer.recv().await.kind, Kind::Invoke);
                if early_reply {
                    peer.send(1, 1, Kind::Message, "ok").await;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
                if early_reply {
                    assert_eq!(gate.read_bytes.load(Ordering::SeqCst), 6);
                }

                if !deadline {
                    cancel.cancel();
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
                if disconnect {
                    drop(peer);
                    assert!(client.wait_idle().await.is_err());
                } else {
                    gate.allow(usize::MAX);
                    assert_eq!(peer.recv().await.kind, Kind::Message);
                    if extra > 0 {
                        assert_eq!(peer.recv().await.kind, Kind::CloseSend);
                    }
                    assert_eq!(peer.recv().await.kind, Kind::Cancel);
                    client.wait_idle().await.unwrap();
                }
                let result = call.await.unwrap();
                assert!(
                    matches!(
                        (deadline, &result),
                        (true, Err(Error::Deadline)) | (false, Err(Error::Cancelled))
                    ),
                    "{result:?}"
                );
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn hard_cancel_between_request_flush_and_close_send_discards_early_response() {
    let _hang = hang_guard();
    // Cancel from the pending read following the request flush. There is
    // no pending write to fail and the caller already has its response.
    struct CancelAfterFlush {
        io: tokio::io::ReadHalf<Gated>,
        gate: Arc<Gate>,
        cancel: Cancellation,
    }
    impl AsyncRead for CancelAfterFlush {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            if self.gate.flushes.load(Ordering::SeqCst) == 2 {
                self.cancel.cancel();
            }
            Pin::new(&mut self.io).poll_read(cx, buf)
        }
    }

    let (io, peer) = tokio::io::duplex(128);
    let gate = Gate::new();
    gate.allow(6);
    let options = CallOptions::default();
    let (reader, writer) = tokio::io::split(Gated {
        io,
        gate: gate.clone(),
    });
    let io = tokio::io::join(
        CancelAfterFlush {
            io: reader,
            gate: gate.clone(),
            cancel: options.cancellation.clone(),
        },
        writer,
    );
    let client = Client::attach(io, ConnectionOptions::default()).unwrap();
    let mut peer = Peer::new(peer);
    let (reply, ()) = tokio::join!(client.unary("/s", options, "x".into()), async {
        gate.blocked.notified().await;
        assert_eq!(peer.recv().await.kind, Kind::Invoke);
        peer.send(1, 1, Kind::Message, "ok").await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        gate.allow(usize::MAX);
        assert_eq!(peer.recv().await.kind, Kind::Message);
    });
    assert!(matches!(reply, Err(Error::Cancelled)), "{reply:?}");
    assert!(client.is_closed());
}
