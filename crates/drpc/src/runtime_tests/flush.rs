use super::*;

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
                    gate.block_flush();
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
                    if fail_flush {
                        gate.fail_flush();
                    } else {
                        gate.release_flush();
                    }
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
        gate.block_flush();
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
        gate.release_flush();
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
                gate.block_flush();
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
                if fail_flush {
                    gate.fail_flush();
                } else {
                    gate.release_flush();
                }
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
