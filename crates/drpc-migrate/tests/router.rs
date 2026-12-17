//! Prefix routing, queue limits and route shutdown.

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
async fn waiting_limit_only_applies_when_the_route_is_full() {
    let mut options = Options::default();
    options.queue_capacity = 2;
    options.max_pending = 1;
    let (router, route) = Router::<&[u8], 1>::new(options).unwrap();
    router.dispatch(b"a").await.unwrap();
    router.dispatch(b"b").await.unwrap();
    let mut waiting = std::pin::pin!(router.dispatch(b"c"));
    std::future::poll_fn(|cx| {
        assert!(waiting.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert_eq!(
        router.dispatch(b"d").await.unwrap_err().kind(),
        io::ErrorKind::QuotaExceeded
    );
    assert_eq!(read(route.accept().await.unwrap()).await, b"a");
    assert_eq!(read(route.accept().await.unwrap()).await, b"b");

    // The waiter owns one slot but has not resumed to release its quota.
    router.dispatch(b"d").await.unwrap();
    waiting.await.unwrap();
    let mut delivered = [
        read(route.accept().await.unwrap()).await,
        read(route.accept().await.unwrap()).await,
    ];
    delivered.sort();
    assert_eq!(delivered, [b"c", b"d"]);
}

#[tokio::test(start_paused = true)]
async fn expired_dispatch_cannot_deliver_when_the_route_becomes_ready() {
    // Cover both an elapsed timer and a deadline between timer ticks.
    for timeout in [Duration::from_secs(1), Duration::from_micros(100)] {
        for full in [false, true] {
            let mut options = Options::default();
            options.queue_capacity = 1;
            options.timeout = timeout;
            let (router, route) = Router::<DuplexStream, 1>::new(options).unwrap();
            let (io, mut peer) = tokio::io::duplex(16);
            if full {
                router.dispatch(input(b"a").await.0).await.unwrap();
                peer.write_all(b"b").await.unwrap();
            }
            let mut dispatch = std::pin::pin!(router.dispatch(io));
            std::future::poll_fn(|cx| {
                assert!(dispatch.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;

            tokio::time::advance(timeout * 2).await;
            if full {
                assert_eq!(read(route.accept().await.unwrap()).await, b"a");
            } else {
                peer.write_all(b"b").await.unwrap();
            }
            assert_eq!(dispatch.await.unwrap_err().kind(), io::ErrorKind::TimedOut);
            assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn full_queues_and_partial_prefixes_time_out_without_leaking() {
    let (router, default) = Router::<DuplexStream, 8>::new({
        let mut options = Options::default();
        options.queue_capacity = 1;
        options.timeout = Duration::from_millis(10);
        options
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

#[tokio::test(start_paused = true)]
async fn abandoned_full_queue_dispatch_drops_only_its_transport() {
    for named in [false, true] {
        tokio::time::timeout(Duration::from_secs(1), async {
            let (router, default) = Router::<DuplexStream, 8>::new({
                let mut options = Options::default();
                options.queue_capacity = 1;
                options.timeout = Duration::from_secs(60);
                options
            })
            .unwrap();
            let route = if named {
                router.register(*DRPC_HEADER).unwrap()
            } else {
                default
            };
            let prefix: &[u8] = if named { DRPC_HEADER } else { b"GET /one" };
            let (first, mut first_peer) = input(prefix).await;
            router.dispatch(first).await.unwrap();
            let (abandoned, mut abandoned_peer) = input(prefix).await;
            // The complete prefix is ready, but the sole delivery slot is
            // occupied. The caller drops dispatch before its own 60s timeout.
            assert!(
                tokio::time::timeout(Duration::from_millis(1), router.dispatch(abandoned))
                    .await
                    .is_err()
            );
            assert_eq!(abandoned_peer.read(&mut [0]).await.unwrap(), 0);
            let mut accepted = route.accept().await.unwrap();
            accepted.write_all(b"first survives").await.unwrap();
            let mut response = [0; 14];
            first_peer.read_exact(&mut response).await.unwrap();
            assert_eq!(&response, b"first survives");
            let expected: &[u8] = if named { b"" } else { prefix };
            assert_eq!(read(accepted).await, expected);
            // No abandoned transport may be delivered after capacity returns.
            assert!(
                tokio::time::timeout(Duration::from_millis(1), route.accept())
                    .await
                    .is_err()
            );
            let (next, mut next_peer) = input(prefix).await;
            router.dispatch(next).await.unwrap();
            assert_eq!(read(route.accept().await.unwrap()).await, expected);
            assert_eq!(next_peer.read(&mut [0]).await.unwrap(), 0);
            router.close();
            assert!(route.accept().await.is_err());
        })
        .await
        .expect("abandoned dispatch leaked a transport or delivery slot");
    }
}

#[test]
fn route_wakeups_can_close_the_route_inline() {
    use drpc_migrate::Route;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use std::task::{Context, Wake, Waker};
    type Input = &'static [u8];
    struct Close(Route<Input, 1>, AtomicBool);
    impl Wake for Close {
        fn wake(self: Arc<Self>) {
            if self.1.swap(true, Ordering::Relaxed) {
                return;
            }
            self.0.close();
        }
    }

    for full in [false, true] {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap()
                .block_on(async {
                    let mut options = drpc_migrate::Options::default();
                    options.queue_capacity = 1;
                    let (router, route) = Router::<Input, 1>::new(options).unwrap();
                    let closing_waker =
                        Waker::from(Arc::new(Close(route.clone(), AtomicBool::new(false))));
                    if full {
                        router.dispatch(b"a").await.unwrap();
                        let mut dispatch = std::pin::pin!(router.dispatch(b"b"));
                        assert!(
                            dispatch
                                .as_mut()
                                .poll(&mut Context::from_waker(&closing_waker))
                                .is_pending()
                        );
                        route.accept().await.unwrap();
                    } else {
                        let mut accept = std::pin::pin!(route.accept());
                        assert!(
                            accept
                                .as_mut()
                                .poll(&mut Context::from_waker(&closing_waker))
                                .is_pending()
                        );
                        router.dispatch(b"a").await.unwrap();
                    }
                    assert!(route.accept().await.is_err());
                });
            tx.send(()).unwrap();
        });
        rx.recv_timeout(Duration::from_secs(3))
            .expect("route wakeup blocked in close");
    }
}

#[tokio::test]
async fn closing_route_can_be_replaced_from_an_accept_wakeup() {
    use drpc_migrate::Route;
    use std::{
        sync::{Arc, Mutex},
        task::{Context, Wake, Waker},
    };
    type Input = &'static [u8];
    struct Register(Router<Input, 1>, Mutex<Option<Route<Input, 1>>>);
    impl Wake for Register {
        fn wake(self: Arc<Self>) {
            let mut cx = Context::from_waker(Waker::noop());
            assert!(matches!(
                std::pin::pin!(self.0.dispatch(b"xfallback"))
                    .as_mut()
                    .poll(&mut cx),
                std::task::Poll::Ready(Ok(()))
            ));
            *self.1.lock().unwrap() = Some(self.0.register(*b"x").unwrap());
        }
    }
    let (router, default) = Router::<Input, 1>::new(Options::default()).unwrap();
    let route = router.register(*b"x").unwrap();
    let mut accept = std::pin::pin!(route.accept());
    let register = Arc::new(Register(router.clone(), Mutex::new(None)));
    let waker = Waker::from(register.clone());
    assert!(
        accept
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    route.close();
    let new = register.1.lock().unwrap().take().unwrap();
    router.dispatch(b"xabc").await.unwrap();
    assert_eq!(read(new.accept().await.unwrap()).await, b"abc");
    assert_eq!(read(default.accept().await.unwrap()).await, b"xfallback");
}

#[tokio::test]
async fn admitted_dispatch_releases_wait_quota_before_wakeup() {
    use drpc_migrate::Route;
    use std::{
        sync::Arc,
        task::{Context, Poll, Wake, Waker},
    };
    type Input = &'static [u8];
    struct Dispatch(Router<Input, 1>, Route<Input, 1>);
    impl Wake for Dispatch {
        fn wake(self: Arc<Self>) {
            let mut cx = Context::from_waker(Waker::noop());
            assert!(matches!(
                std::pin::pin!(self.1.accept()).as_mut().poll(&mut cx),
                Poll::Ready(Ok(_))
            ));
            assert!(matches!(
                std::pin::pin!(self.0.dispatch(b"d")).as_mut().poll(&mut cx),
                Poll::Ready(Ok(()))
            ));
            assert!(
                std::pin::pin!(self.0.dispatch(b"c"))
                    .as_mut()
                    .poll(&mut cx)
                    .is_pending()
            );
        }
    }
    let mut options = Options::default();
    options.queue_capacity = 1;
    options.max_pending = 1;
    let (router, route) = Router::<Input, 1>::new(options).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    router.dispatch(b"a").await.unwrap();
    let mut b = std::pin::pin!(router.dispatch(b"b"));
    assert!(b.as_mut().poll(&mut cx).is_pending());
    route.accept().await.unwrap();
    let mut accept = std::pin::pin!(route.accept());
    let waker = Waker::from(Arc::new(Dispatch(router.clone(), route.clone())));
    assert!(
        accept
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    b.await.unwrap();
    assert_eq!(read(accept.await.unwrap()).await, b"d");
}
