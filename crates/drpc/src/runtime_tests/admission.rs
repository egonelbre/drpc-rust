use super::*;

#[tokio::test(start_paused = true)]
async fn expired_calls_cannot_succeed_before_the_next_timer_tick() {
    let _hang = hang_guard();
    for unary in [false, true] {
        let (io, peer) = tokio::io::duplex(128);
        let gate = Gate::new();
        if !unary {
            gate.block_flush();
        }
        let client = Client::attach(
            Gated {
                io,
                gate: gate.clone(),
            },
            ConnectionOptions::default(),
        )
        .unwrap();
        let options = CallOptions {
            deadline: Some(tokio::time::Instant::now() + Duration::from_micros(100)),
            ..Default::default()
        };
        let call = async {
            if unary {
                client.unary("/rpc", options, Bytes::new()).await.map(drop)
            } else {
                client.open("/rpc", options).await.map(drop)
            }
        };
        let mut peer = Peer::new(peer);
        let complete = async {
            assert_eq!(peer.recv().await.kind, Kind::Invoke);
            if unary {
                assert_eq!(peer.recv().await.kind, Kind::Message);
                assert_eq!(peer.recv().await.kind, Kind::CloseSend);
            }
            tokio::time::advance(Duration::from_micros(200)).await;
            if unary {
                peer.send(1, 1, Kind::Message, "late").await;
            } else {
                gate.release_flush();
            }
        };
        let (result, ()) = tokio::join!(call, complete);
        assert!(
            matches!(result, Err(Error::Deadline)),
            "unary={unary}: {result:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn deadline_wins_over_dropping_an_uncollected_open_reply() {
    let _hang = hang_guard();
    for delay in [Duration::from_secs(2), Duration::from_micros(100)] {
        let (io, peer) = tokio::io::duplex(128);
        let client = Client::attach(io, ConnectionOptions::default()).unwrap();
        let deadline = tokio::time::Instant::now() + delay;
        let mut open = std::pin::pin!(client.open(
            "/rpc",
            CallOptions {
                deadline: Some(deadline),
                ..Default::default()
            }
        ));
        std::future::poll_fn(|cx| {
            assert!(open.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let mut peer = Peer::new(peer);
        assert_eq!(peer.recv().await.kind, Kind::Invoke);
        // Leave the flushed stream in the reply channel until the caller times out.
        tokio::time::advance(delay).await;
        assert!(matches!(open.await, Err(Error::Deadline)), "{delay:?}");
        let idle = client.wait_idle().await;
        assert!(matches!(idle, Err(Error::Deadline)), "{idle:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn invoke_deadline_is_preserved_through_connection_cleanup() {
    let _hang = hang_guard();
    for unary in [false, true] {
        let (io, peer) = tokio::io::duplex(128);
        let gate = Gate::new();
        gate.block_flush();
        let client = Client::attach(Gated { io, gate }, ConnectionOptions::default()).unwrap();
        let options = CallOptions {
            deadline: Some(tokio::time::Instant::now() + Duration::from_millis(10)),
            ..Default::default()
        };
        let call = async {
            if unary {
                client.unary("/rpc", options, Bytes::new()).await.map(drop)
            } else {
                client.open("/rpc", options).await.map(drop)
            }
        };
        let mut peer = Peer::new(peer);
        let (result, invoke) = tokio::join!(call, peer.recv());
        assert_eq!(invoke.kind, Kind::Invoke);
        assert!(matches!(result, Err(Error::Deadline)), "{result:?}");
        let idle = client.wait_idle().await;
        assert!(matches!(idle, Err(Error::Deadline)), "{idle:?}");
    }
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
async fn open_waits_for_invoke_flush_after_metadata() {
    for with_metadata in [false, true] {
        tokio::time::timeout(Duration::from_secs(1), async {
            let gate = Gate::new();
            gate.block_flush();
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
                gate.flush_only();
                gate.blocked.notified().await;
                assert!(!opening.is_finished());
                gate.block_flush();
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
            gate.release_flush();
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

#[tokio::test(start_paused = true)]
async fn dropping_activated_open_during_setup_destroys_transport() {
    use std::future::{Future, poll_fn};

    // No metadata, metadata itself stalled, and Invoke stalled after metadata.
    for (with_metadata, at_invoke) in [(false, true), (true, false), (true, true)] {
        for in_flush in [false, true] {
            tokio::time::timeout(Duration::from_secs(1), async {
                let gate = Gate::new();
                if (with_metadata && at_invoke) || in_flush {
                    gate.block_flush();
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
                    gate.flush_only();
                    gate.blocked.notified().await;
                    if in_flush {
                        gate.block_flush();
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
                    assert_eq!(gate.remaining(), 0);
                }
                assert!(!gate.dropped.load(Ordering::SeqCst));
                // Keep the gate closed and delay shutdown so peer EOF proves
                // that dropping the open alone tears down the transport.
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
        gate.block_flush();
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
        gate.release_flush();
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
async fn queued_call_rejects_a_reply_before_its_invoke_is_on_the_wire() {
    let _hang = hang_guard();
    let (io, peer) = tokio::io::duplex(128);
    let client = Client::attach(io, ConnectionOptions::default()).unwrap();
    let mut peer = Peer::new(peer);
    let first = client.open("/first", CallOptions::default()).await.unwrap();
    assert_eq!(peer.recv().await.kind, Kind::Invoke);
    let (reply, ()) = tokio::join!(biased;
        client.unary("/next", CallOptions::default(), Bytes::new()),
        async {
            // Coalesce both packets before giving control back to the driver.
            peer.send(1, 1, Kind::Close, Bytes::new()).await;
            peer.send(2, 1, Kind::Message, "ok").await;
            assert!(matches!(first.finish().await, Err(Error::Closed)));
        }
    );
    assert!(matches!(reply, Err(Error::Protocol(_))), "{reply:?}");
    assert!(client.is_closed());
}

#[tokio::test(start_paused = true)]
async fn partial_invoke_rejects_early_responses() {
    let _hang = hang_guard();
    let (io, peer) = tokio::io::duplex(128);
    let gate = Gate::new();
    gate.allow(1);
    let client = Client::attach(
        Gated {
            io,
            gate: gate.clone(),
        },
        ConnectionOptions::default(),
    )
    .unwrap();
    let mut peer = Peer::new(peer);
    let (reply, ()) = tokio::join!(
        client.unary("/rpc", CallOptions::default(), Bytes::new()),
        async {
            gate.blocked.notified().await;
            peer.send(1, 1, Kind::Message, "ok").await;
            tokio::time::sleep(Duration::from_millis(1)).await;
            gate.allow(usize::MAX);
        }
    );
    assert!(matches!(reply, Err(Error::Protocol(_))), "{reply:?}");
    assert!(client.is_closed());
}

#[tokio::test]
async fn releasing_the_last_call_on_disconnect_never_reports_idle() {
    let _hang = hang_guard();
    for _ in 0..100 {
        let (io, peer) = tokio::io::duplex(128);
        let client = Client::attach(io, ConnectionOptions::default()).unwrap();
        let stream = client.open("/rpc", CallOptions::default()).await.unwrap();
        // Race the last pending-count release on the driver's worker.
        // The connection stays busy until it closes.
        let checking = client.clone();
        let observer = tokio::task::spawn_blocking(move || {
            drop(peer);
            while !checking.is_closed() {
                assert!(!checking.is_idle());
                std::hint::spin_loop();
            }
        });
        assert!(matches!(client.wait_idle().await, Err(Error::Closed)));
        observer.await.unwrap();
        assert!(matches!(stream.finish().await, Err(Error::Closed)));
        assert!(!client.is_idle());
    }
}

#[tokio::test(start_paused = true)]
async fn timer_rounding_cannot_overflow_the_clock() {
    let _hang = hang_guard();
    let now = tokio::time::Instant::now();
    let mut last = Duration::ZERO;
    let mut step = Duration::MAX;
    while !step.is_zero() {
        if let Some(next) = last.checked_add(step)
            && now.checked_add(next).is_some()
        {
            last = next;
        }
        step /= 2;
    }
    let (io, _peer) = tokio::io::duplex(128);
    let options = ConnectionOptions {
        shutdown_grace: last,
        ..Default::default()
    };
    assert!(matches!(
        Client::attach(io, options),
        Err(Error::Configuration(_))
    ));

    let (io, _peer) = tokio::io::duplex(128);
    let client = Client::attach(io, ConnectionOptions::default()).unwrap();
    let options = CallOptions {
        deadline: Some(now + last),
        ..Default::default()
    };
    assert!(matches!(
        client.open("/rpc", options).await,
        Err(Error::Configuration(_))
    ));
    assert!(client.is_idle());
}
