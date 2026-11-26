use drpc_migrate::{DRPC_HEADER, Options, Router};
use std::{io, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

async fn input(bytes: &[u8]) -> (DuplexStream, DuplexStream) {
    let (io, mut peer) = tokio::io::duplex(128);
    peer.write_all(bytes).await.unwrap();
    peer.shutdown().await.unwrap();
    (io, peer)
}
async fn read(mut io: impl tokio::io::AsyncRead + Unpin) -> Vec<u8> {
    let mut bytes = Vec::new();
    io.read_to_end(&mut bytes).await.unwrap();
    bytes
}

#[tokio::test]
async fn matches_strip_defaults_replay_and_registration_shares_accepts() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let (router, default) = Router::<DuplexStream, 8>::new(Options::default()).unwrap();
        let route = router.register(*DRPC_HEADER).unwrap();
        let same = router.register(*DRPC_HEADER).unwrap();
        let (first, _) = input(b"DRPC!!!1one").await;
        let (second, _) = input(b"DRPC!!!1two").await;
        router.dispatch(first).await.unwrap();
        router.dispatch(second).await.unwrap();
        let (first, second) = tokio::join!(route.accept(), same.accept());
        assert_eq!(read(first.unwrap()).await, b"one");
        assert_eq!(read(second.unwrap()).await, b"two");
        let (http, _) = input(b"GET / HTTP/1.1").await;
        router.dispatch(http).await.unwrap();
        assert_eq!(
            read(default.accept().await.unwrap()).await,
            b"GET / HTTP/1.1"
        );
        route.close();
        assert!(same.accept().await.is_err());
        let (fallback, _) = input(b"DRPC!!!1three").await;
        router.dispatch(fallback).await.unwrap();
        assert_eq!(
            read(default.accept().await.unwrap()).await,
            b"DRPC!!!1three"
        );
        let new = router.register(*DRPC_HEADER).unwrap();
        drop(route);
        drop(same); // Old handles must not remove the new registration.
        let (io, _) = input(b"DRPC!!!1four").await;
        router.dispatch(io).await.unwrap();
        assert_eq!(read(new.accept().await.unwrap()).await, b"four");
    })
    .await
    .expect("route dispatch stalled");
}

#[tokio::test(start_paused = true)]
async fn full_queues_and_partial_prefixes_time_out_without_leaking() {
    let (router, default) = Router::<DuplexStream, 8>::new(Options {
        queue_capacity: 1,
        timeout: Duration::from_millis(10),
        ..Options::default()
    })
    .unwrap();
    let (io, mut queued_peer) = input(b"GET / first").await;
    router.dispatch(io).await.unwrap();
    let (io, mut rejected_peer) = input(b"GET / second").await;
    assert_eq!(
        router.dispatch(io).await.unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    let mut byte = [0];
    assert_eq!(rejected_peer.read(&mut byte).await.unwrap(), 0);
    let (io, mut slow_peer) = tokio::io::duplex(16);
    slow_peer.write_all(b"DR").await.unwrap();
    assert_eq!(
        router.dispatch(io).await.unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(slow_peer.read(&mut byte).await.unwrap(), 0);
    router.close();
    assert_eq!(queued_peer.read(&mut byte).await.unwrap(), 0);
    assert!(default.accept().await.is_err());
    assert!(router.register(*DRPC_HEADER).is_err());
}

#[tokio::test(start_paused = true)]
async fn cancelled_accept_consumes_nothing_and_owner_drop_drains_queue() {
    let (router, default) = Router::<DuplexStream, 8>::new(Options::default()).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(1), default.accept())
            .await
            .is_err()
    );
    let (io, mut peer) = input(b"GET / retained").await;
    router.dispatch(io).await.unwrap();
    let accepted = default.accept().await.unwrap();
    router.close();
    assert_eq!(read(accepted).await, b"GET / retained");
    assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    let (router, default) = Router::<DuplexStream, 8>::new(Options::default()).unwrap();
    let (io, mut peer) = input(b"GET / queued").await;
    router.dispatch(io).await.unwrap();
    drop(router);
    assert!(default.accept().await.is_err());
    assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
}

#[tokio::test]
async fn close_wakes_all_shared_acceptors_and_dropping_dispatch_releases_io() {
    tokio::time::timeout(Duration::from_secs(1), async {
        let (router, default) = Router::<DuplexStream, 8>::new(Options::default()).unwrap();
        let first = tokio::spawn({
            let route = default.clone();
            async move { route.accept().await }
        });
        let second = tokio::spawn({
            let route = default.clone();
            async move { route.accept().await }
        });
        tokio::task::yield_now().await;
        default.close();
        assert!(first.await.unwrap().is_err());
        assert!(second.await.unwrap().is_err());
        let (io, mut peer) = tokio::io::duplex(16);
        assert!(
            tokio::time::timeout(Duration::from_millis(1), router.dispatch(io))
                .await
                .is_err()
        );
        assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    })
    .await
    .expect("route closure or canceled dispatch stalled");
}
