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
        let (router, _default) = Router::<TcpStream, 8>::new(Options {
            max_pending: 1,
            queue_capacity: 1,
            timeout: Duration::from_millis(150),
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
