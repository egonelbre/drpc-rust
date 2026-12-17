//! TCP routing with stalled prefixes and full route queues.

use drpc_migrate::{DRPC_HEADER, Options, Router};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

// These tests each own a current-thread runtime with no unrelated spawned
// tasks. Router::run is one task; its JoinSet spawns the second only after
// accepting the socket. Observing both proves acceptance without a timing guess.
async fn wait_for_tasks(expected: usize) {
    let metrics = tokio::runtime::Handle::current().metrics();
    while metrics.num_alive_tasks() != expected {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn bounded_inspection_recovers_after_slow_prefix_and_shutdown_joins_tasks() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (router, _default) = Router::<TcpStream, 8>::new({
            let mut options = Options::default();
            options.max_pending = 1;
            options.queue_capacity = 1;
            options.timeout = Duration::from_millis(150);
            options
        })
        .unwrap();
        let route = router.register(*DRPC_HEADER).unwrap();
        let running = tokio::spawn({
            let router = router.clone();
            async move { router.run(listener).await }
        });
        let mut slow = TcpStream::connect(address).await.unwrap();
        slow.write_all(b"D").await.unwrap();
        wait_for_tasks(2).await;
        let mut ready = TcpStream::connect(address).await.unwrap();
        ready.write_all(b"DRPC!!!1ok").await.unwrap();
        let mut accepted = route.accept().await.unwrap();
        let mut bytes = [0; 2];
        accepted.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"ok");
        // Routed transports expose the socket, including the peer address.
        assert_eq!(
            accepted.get_ref().peer_addr().unwrap(),
            ready.local_addr().unwrap()
        );
        accepted.get_mut().set_nodelay(true).unwrap();
        assert!(accepted.get_ref().nodelay().unwrap());
        assert_eq!(slow.read(&mut [0]).await.unwrap(), 0);
        router.close();
        running.await.unwrap().unwrap();
        wait_for_tasks(0).await;
        assert!(route.accept().await.is_err());
        // Already accepted transports remain usable after router shutdown.
        ready.write_all(b"x").await.unwrap();
        assert_eq!(accepted.read(&mut bytes).await.unwrap(), 1);
        assert_eq!(bytes[0], b'x');
    })
    .await
    .expect("bounded TCP routing or shutdown stalled");
}

#[tokio::test(flavor = "current_thread")]
async fn dropping_run_before_its_first_poll_closes_routes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (router, default) = Router::<TcpStream, 8>::new(Options::default()).unwrap();
    drop(router.run(listener));
    assert!(router.register(*DRPC_HEADER).is_err());
    assert!(default.accept().await.is_err());
}

#[tokio::test(flavor = "current_thread")]
async fn aborting_run_closes_routes_and_inflight_connections() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (router, default) = Router::<TcpStream, 8>::new(Options::default()).unwrap();
        let running = tokio::spawn({
            let router = router.clone();
            async move { router.run(listener).await }
        });
        let mut peer = TcpStream::connect(address).await.unwrap();
        peer.write_all(b"D").await.unwrap();
        wait_for_tasks(2).await;
        running.abort();
        assert!(running.await.unwrap_err().is_cancelled());
        assert!(default.accept().await.is_err());
        let closed = peer.read(&mut [0]).await;
        assert!(matches!(closed, Ok(0)) || closed.is_err());
        assert!(router.register(*DRPC_HEADER).is_err());
        wait_for_tasks(0).await;
    })
    .await
    .expect("aborted TCP run retained a connection");
}

#[tokio::test(flavor = "current_thread")]
async fn full_route_and_stalled_prefix_do_not_block_other_routes() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (router, default) = Router::<TcpStream, 8>::new({
            let mut options = Options::default();
            options.max_pending = 2;
            options.queue_capacity = 1;
            options.timeout = Duration::from_secs(60);
            options
        })
        .unwrap();
        let route = router.register(*DRPC_HEADER).unwrap();
        let running = tokio::spawn({
            let router = router.clone();
            async move { router.run(listener).await }
        });
        // One DRPC connection fills the queue, the other waits for space, and
        // the third connection never completes its prefix.
        let mut drpc = Vec::new();
        for _ in 0..2 {
            let mut peer = TcpStream::connect(address).await.unwrap();
            peer.write_all(DRPC_HEADER).await.unwrap();
            drpc.push(peer);
        }
        let mut stalled = TcpStream::connect(address).await.unwrap();
        stalled.write_all(b"D").await.unwrap();
        let mut http = TcpStream::connect(address).await.unwrap();
        http.write_all(b"GET / HTTP/1.1").await.unwrap();
        let mut accepted = default.accept().await.unwrap();
        let mut bytes = [0; 14];
        accepted.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"GET / HTTP/1.1");
        for _ in 0..2 {
            route.accept().await.unwrap();
        }
        router.close();
        running.await.unwrap().unwrap();
    })
    .await
    .expect("a full route or stalled prefix blocked another route");
}

#[tokio::test]
async fn listeners_share_inspection_capacity_without_reserving_it_while_idle() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (addr_a, addr_b) = (a.local_addr().unwrap(), b.local_addr().unwrap());
        let mut options = Options::default();
        options.max_pending = 1;
        let (router, route) = Router::<TcpStream, 1>::new(options).unwrap();
        let first = tokio::spawn(router.run(a));
        let second = tokio::spawn(router.run(b));
        let stalled = TcpStream::connect(addr_a).await.unwrap();
        wait_for_tasks(3).await;
        let mut ready = TcpStream::connect(addr_b).await.unwrap();
        ready.write_all(b"x").await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), route.accept())
                .await
                .is_err()
        );
        drop(stalled);
        let accepted = route.accept().await.unwrap();
        assert_eq!(
            accepted.get_ref().peer_addr().unwrap(),
            ready.local_addr().unwrap()
        );
        router.close();
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();
    })
    .await
    .expect("one listener monopolized the inspection permit");
}
