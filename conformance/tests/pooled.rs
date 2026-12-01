//! Pooled RPC streams, cancellation and shutdown.

use bytes::Bytes;
use drpc::{CallOptions, Client, ConnectionOptions, Error, ServerOptions};
use drpc::{RpcConnection as _, RpcRecv as _, RpcSend as _, RpcStream as _};
use drpc_pool::{Options, Pool};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn contending_pooled_streams_survive_concurrent_cache_clear() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let pool = Pool::new({
            let mut options = Options::default();
            options.capacity = Some(4);
            options.key_capacity = Some(2);
            options.expiration = Some(Duration::from_millis(2));
            options
        })
        .unwrap();
        let servers = Arc::new(Mutex::new(Vec::new()));
        let client = pool.get(1, {
            let servers = servers.clone();
            move |_| {
                let servers = servers.clone();
                async move {
                    let (io, peer) = tokio::io::duplex(64);
                    servers
                        .lock()
                        .unwrap()
                        .push(tokio::spawn(drpc::serve_connection(
                            peer,
                            drpc_conformance::fixture::raw_router(),
                            ServerOptions::default(),
                        )));
                    Client::attach(io, {
                        let mut options = ConnectionOptions::default();
                        options.soft_cancel = true;
                        options
                    })
                }
            }
        });
        let mut workers = tokio::task::JoinSet::new();
        for worker in 0..16u8 {
            let client = client.clone();
            workers.spawn(async move {
                for iteration in 0..32u8 {
                    let message = Bytes::from(vec![worker, iteration]);
                    let mut stream = client
                        .open(Bytes::from_static(b"/echo"), CallOptions::default())
                        .await
                        .unwrap();
                    stream.send(message.clone()).await.unwrap();
                    assert_eq!(stream.recv().await.unwrap(), Some(message));
                    if iteration % 3 == 0 {
                        stream.cancel();
                        assert!(matches!(stream.finish().await, Err(Error::Cancelled)));
                    } else {
                        stream.close_send().await.unwrap();
                        assert!(stream.recv().await.unwrap().is_none());
                        stream.finish().await.unwrap();
                    }
                }
            });
        }
        let completed = drpc::Cancellation::new();
        let clearing = tokio::spawn({
            let pool = pool.clone();
            let completed = completed.clone();
            async move {
                loop {
                    pool.close();
                    tokio::select! {
                        biased;
                        _ = completed.cancelled() => break,
                        _ = tokio::task::yield_now() => {},
                    }
                }
            }
        });
        while let Some(result) = workers.join_next().await {
            result.unwrap();
        }
        completed.cancel();
        clearing.await.unwrap();
        pool.close();
        let tasks = std::mem::take(&mut *servers.lock().unwrap());
        for server in tasks {
            let _ = server.await.unwrap();
        }
    })
    .await
    .expect("contending pool calls or teardown stalled");
}

#[tokio::test]
async fn pooled_stream_finish_returns_before_reuse_and_halves_are_owned() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let pool = Pool::new({
            let mut options = Options::default();
            options.capacity = Some(1);
            options
        })
        .unwrap();
        let dials = AtomicUsize::new(0);
        let servers = Mutex::new(Vec::new());
        let client = pool.get(1, |_| async {
            dials.fetch_add(1, Ordering::SeqCst);
            let (io, peer) = tokio::io::duplex(128);
            servers
                .lock()
                .unwrap()
                .push(tokio::spawn(drpc::serve_connection(
                    peer,
                    drpc_conformance::fixture::raw_router(),
                    ServerOptions::default(),
                )));
            Client::attach(io, {
                let mut options = ConnectionOptions::default();
                options.soft_cancel = true;
                options
            })
        });
        let cancellation = drpc::Cancellation::new();
        let first = client
            .open(Bytes::from_static(b"/echo"), {
                let mut options = CallOptions::default();
                options.cancellation = cancellation.clone();
                options
            })
            .await
            .unwrap();
        let second = client
            .open(Bytes::from_static(b"/echo"), CallOptions::default())
            .await
            .unwrap();
        assert_eq!(
            dials.load(Ordering::SeqCst),
            2,
            "cache capacity limited concurrency"
        );
        let (mut send, mut recv) = first.split();
        let sender = tokio::spawn(async move {
            send.send(Bytes::from_static(b"split")).await.unwrap();
            send.close_send().await.unwrap();
        });
        assert_eq!(recv.recv().await.unwrap().unwrap(), "split");
        assert!(recv.recv().await.unwrap().is_none());
        recv.finish().await.unwrap();
        sender.await.unwrap();
        // The stream has returned its transport to the pool. A cancellation
        // arriving afterward must not tear down that reusable connection.
        cancellation.cancel();
        assert_eq!(
            client
                .unary(
                    Bytes::from_static(b"/echo"),
                    CallOptions::default(),
                    Bytes::from_static(b"reuse")
                )
                .await
                .unwrap(),
            "reuse"
        );
        assert_eq!(dials.load(Ordering::SeqCst), 2);
        // The outstanding second call was never cached or evicted.
        second.cancel();
        assert!(matches!(second.finish().await, Err(Error::Cancelled)));
        client
            .unary(
                Bytes::from_static(b"/echo"),
                CallOptions::default(),
                Bytes::new(),
            )
            .await
            .unwrap();
        assert_eq!(dials.load(Ordering::SeqCst), 2);
        pool.close();
        for server in servers.into_inner().unwrap() {
            let _ = server.await.unwrap();
        }
    })
    .await
    .expect("pooled stream reuse stalled");
}

#[tokio::test]
async fn dropped_finish_wait_and_last_half_still_return_the_connection() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let pool = Pool::new(Options::default()).unwrap();
        let (io, peer) = tokio::io::duplex(128);
        let server = tokio::spawn(drpc::serve_connection(
            peer,
            drpc_conformance::fixture::raw_router(),
            ServerOptions::default(),
        ));
        let transport = Client::attach(io, {
            let mut options = ConnectionOptions::default();
            options.soft_cancel = true;
            options
        })
        .unwrap();
        pool.put(1, transport.clone());
        let client = pool.get(1, |_| async { panic!("unexpected dial") });
        let stream = client
            .open(Bytes::from_static(b"/echo"), CallOptions::default())
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(1), stream.finish())
                .await
                .is_err()
        );
        assert!(pool.take(&1).is_none());
        let (mut send, recv) = stream.split();
        drop(recv);
        send.send(Bytes::from_static(b"send half survives"))
            .await
            .unwrap();
        assert!(!transport.is_closed());
        drop(send);
        loop {
            if let Some(returned) = pool.take(&1) {
                assert!(returned.is_idle());
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        transport.abort();
        let _ = server.await.unwrap();
    })
    .await
    .expect("stream drop stopped automatic cache return");
}

#[tokio::test]
async fn dropping_pooled_unary_cancels_and_returns_after_cleanup() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let entered = Arc::new(tokio::sync::Notify::new());
        let mut mux = drpc::Mux::new();
        mux.register("/wait", {
            let entered = entered.clone();
            move |ctx, stream| {
                let entered = entered.clone();
                async move {
                    entered.notify_one();
                    ctx.cancellation.cancelled().await;
                    drop(stream);
                    Ok(())
                }
            }
        })
        .unwrap();
        let (io, peer) = tokio::io::duplex(128);
        let server = tokio::spawn(drpc::serve_connection(
            peer,
            Arc::new(mux),
            ServerOptions::default(),
        ));
        let transport = Client::attach(io, {
            let mut options = ConnectionOptions::default();
            options.soft_cancel = true;
            options
        })
        .unwrap();
        let pool = Pool::new(Options::default()).unwrap();
        pool.put(1, transport.clone());
        let client = pool.get(1, |_| async { panic!("unexpected dial") });
        let mut call = Box::pin(client.unary(
            Bytes::from_static(b"/wait"),
            CallOptions::default(),
            Bytes::new(),
        ));
        tokio::select! {
            _ = entered.notified() => {},
            result = &mut call => panic!("waiting call finished early: {result:?}"),
        }
        drop(call);
        loop {
            if let Some(returned) = pool.take(&1) {
                assert!(returned.is_idle());
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        transport.abort();
        let _ = server.await.unwrap();
    })
    .await
    .expect("dropped pooled call did not return its connection");
}

#[tokio::test]
async fn logical_clients_share_cache_but_not_close_state() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let pool = Pool::new(Options::default()).unwrap();
        let dials = AtomicUsize::new(0);
        let servers = Mutex::new(Vec::new());
        let dial = |_| async {
            dials.fetch_add(1, Ordering::SeqCst);
            let (io, peer) = tokio::io::duplex(128);
            servers
                .lock()
                .unwrap()
                .push(tokio::spawn(drpc::serve_connection(
                    peer,
                    drpc_conformance::fixture::raw_router(),
                    ServerOptions::default(),
                )));
            Client::attach(io, ConnectionOptions::default())
        };
        let first = pool.get("echo", dial);
        let second = pool.get("echo", dial);
        assert_eq!(dials.load(Ordering::SeqCst), 0);
        for client in [&first, &second, &first] {
            assert_eq!(
                client
                    .unary(
                        Bytes::from_static(b"/echo"),
                        CallOptions::default(),
                        Bytes::from_static(b"pooled")
                    )
                    .await
                    .unwrap(),
                "pooled"
            );
        }
        assert_eq!(dials.load(Ordering::SeqCst), 1);
        first.clone().close();
        assert!(first.is_closed());
        assert!(!second.is_closed());
        assert!(matches!(
            first
                .unary(
                    Bytes::from_static(b"/echo"),
                    CallOptions::default(),
                    Bytes::new()
                )
                .await,
            Err(Error::Closed)
        ));
        second
            .unary(
                Bytes::from_static(b"/echo"),
                CallOptions::default(),
                Bytes::new(),
            )
            .await
            .unwrap();
        assert_eq!(dials.load(Ordering::SeqCst), 1);
        pool.close();
        for server in servers.into_inner().unwrap() {
            let _ = server.await.unwrap();
        }
    })
    .await
    .expect("logical pooled client stalled");
}

#[tokio::test]
async fn closing_logical_handle_does_not_interrupt_started_call() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let entered = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let mut mux = drpc::Mux::new();
        mux.register("/wait", {
            let entered = entered.clone();
            let resume = resume.clone();
            move |_, mut stream| {
                let entered = entered.clone();
                let resume = resume.clone();
                async move {
                    while stream.recv().await.unwrap().is_some() {}
                    entered.notify_one();
                    resume.notified().await;
                    stream.send(Bytes::from_static(b"finished")).await.unwrap();
                    Ok(())
                }
            }
        })
        .unwrap();
        let (io, peer) = tokio::io::duplex(128);
        let server = tokio::spawn(drpc::serve_connection(
            peer,
            Arc::new(mux),
            ServerOptions::default(),
        ));
        let transport = Client::attach(io, ConnectionOptions::default()).unwrap();
        let pool = Pool::new(Options::default()).unwrap();
        pool.put(1, transport.clone());
        let client = pool.get(1, |_| async { panic!("unexpected dial") });
        let call = async {
            client
                .unary(
                    Bytes::from_static(b"/wait"),
                    CallOptions::default(),
                    Bytes::new(),
                )
                .await
        };
        let close = async {
            entered.notified().await;
            client.close();
            assert!(!transport.is_closed());
            resume.notify_one();
        };
        let (result, ()) = tokio::join!(call, close);
        assert_eq!(result.unwrap(), "finished");
        assert!(pool.take(&1).is_some());
        transport.abort();
        let _ = server.await.unwrap();
    })
    .await
    .expect("logical close interrupted active call");
}
