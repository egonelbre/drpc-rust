use bytes::Bytes;
use drpc::{CallOptions, Client, ConnectionOptions, Error, ServerOptions};
use drpc_pool::{Options, Pool};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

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
        let transport = Client::attach(
            io,
            ConnectionOptions {
                soft_cancel: true,
                ..ConnectionOptions::default()
            },
        )
        .unwrap();
        let pool = Pool::new(Options::default()).unwrap();
        pool.put(1, transport.clone());
        let client = pool.get(1, |_| async { panic!("unexpected dial") });
        let mut call = Box::pin(client.unary("/wait", CallOptions::default(), Bytes::new()));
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
                        "/echo",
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
                .unary("/echo", CallOptions::default(), Bytes::new())
                .await,
            Err(Error::Closed)
        ));
        second
            .unary("/echo", CallOptions::default(), Bytes::new())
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
                .unary("/wait", CallOptions::default(), Bytes::new())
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
