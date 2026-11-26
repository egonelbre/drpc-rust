//! Independent public-interface traces for remote events in half-closed states.
use crate::{runtime_tests::Peer, wire::Kind, *};
use bytes::Bytes;
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn remote_events_preserve_half_close_and_first_terminal_outcomes() {
    for send_closed in [false, true] {
        for recv_closed in [false, true] {
            for kind in [
                Kind::Message,
                Kind::CloseSend,
                Kind::Close,
                Kind::Error,
                Kind::Cancel,
                Kind::Invoke,
                Kind::Unknown(63),
            ] {
                tokio::time::timeout(
                    Duration::from_secs(1),
                    trace(send_closed, recv_closed, kind),
                )
                .await
                .unwrap_or_else(|_| {
                    panic!("hung trace: send={send_closed} recv={recv_closed} event={kind:?}")
                });
            }
        }
    }
}

async fn trace(send_closed: bool, recv_closed: bool, kind: Kind) {
    let (io, peer) = tokio::io::duplex(8192);
    let client = Client::attach(io, ConnectionOptions::default()).unwrap();
    let mut peer = Peer::new(peer);
    let mut stream = client.open("/trace", CallOptions::default()).await.unwrap();
    assert_eq!(peer.recv().await.kind, Kind::Invoke);
    if send_closed {
        stream.close_send().await.unwrap();
        assert_eq!(peer.recv().await.kind, Kind::CloseSend);
    }
    let mut message = 1;
    if recv_closed {
        peer.send(1, message, Kind::CloseSend, Bytes::new()).await;
        message += 1;
        assert!(stream.recv().await.unwrap().is_none());
    }
    let already_terminal = send_closed && recv_closed;
    if already_terminal {
        stream.finish().await.unwrap();
    }
    let body = if kind == Kind::Error {
        Status::new(u64::MAX, "first outcome").encode()
    } else {
        Bytes::from_static(b"event")
    };
    peer.send(1, message, kind, body).await;

    if already_terminal {
        // Even protocol-invalid events on a completed stream are stale.
        stream.finish().await.unwrap();
    } else if recv_closed && matches!(kind, Kind::Message | Kind::CloseSend) {
        // Existing EOF cannot synchronize processing of another packet. A later
        // remote terminal packet proves the earlier event was processed while
        // the send half was still live, rather than discarded after local Close.
        peer.send(
            1,
            message + 1,
            Kind::Error,
            Status::new(123, "processing barrier").encode(),
        )
        .await;
        assert!(matches!(stream.finish().await, Err(Error::Remote(status))
            if status.code == 123 && status.message == "processing barrier"));
        assert!(stream.recv().await.unwrap().is_none());
    } else {
        match kind {
            Kind::Message => {
                if recv_closed {
                    assert!(stream.recv().await.unwrap().is_none());
                } else {
                    assert_eq!(stream.recv().await.unwrap().unwrap(), "event");
                }
                stream.close().await.unwrap();
                assert_eq!(peer.recv().await.kind, Kind::Close);
                assert!(matches!(stream.finish().await, Err(Error::Closed)));
            }
            Kind::CloseSend => {
                assert!(stream.recv().await.unwrap().is_none());
                stream.close_send().await.unwrap();
                if !send_closed {
                    assert_eq!(peer.recv().await.kind, Kind::CloseSend);
                }
                stream.finish().await.unwrap();
            }
            Kind::Close => {
                assert!(stream.recv().await.unwrap().is_none());
                assert!(matches!(stream.finish().await, Err(Error::Closed)));
            }
            Kind::Error => {
                let Err(Error::Remote(status)) = stream.finish().await else {
                    panic!("remote status lost");
                };
                assert_eq!(status.code, u64::MAX);
                assert_eq!(status.message, "first outcome");
                assert!(matches!(
                    stream.send(Bytes::new()).await,
                    Err(Error::SendClosed)
                ));
            }
            Kind::Cancel => {
                assert!(matches!(stream.finish().await, Err(Error::Cancelled)));
                assert!(matches!(
                    stream.send(Bytes::new()).await,
                    Err(Error::SendClosed)
                ));
            }
            Kind::Invoke | Kind::Unknown(_) => {
                assert!(matches!(stream.finish().await, Err(Error::Protocol(_))));
            }
            _ => unreachable!(),
        }
    }
    // Every terminal method is a successful no-op once terminal. Neither a
    // later local status nor cancellation may replace the first outcome.
    let first = stream.finish().await;
    stream.close().await.unwrap();
    stream.close_send().await.unwrap();
    stream
        .send_error(Status::new(12, "later outcome"))
        .await
        .unwrap();
    stream.cancel();
    assert_eq!(format!("{first:?}"), format!("{:?}", stream.finish().await));
    if already_terminal || !matches!(kind, Kind::Invoke | Kind::Unknown(_)) {
        let (response, ()) = tokio::join!(
            client.unary(
                "/echo",
                CallOptions::default(),
                Bytes::from_static(b"reused")
            ),
            peer.echo(2),
        );
        assert_eq!(response.unwrap(), "reused");
    }
    client.abort();
    let _ = client.shutdown().await;
}
