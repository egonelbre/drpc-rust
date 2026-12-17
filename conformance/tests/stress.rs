//! Concurrent RPC, transport and shutdown stress tests.

#[path = "support/shared.rs"]
mod shared;

use bytes::Bytes;
use drpc::{CallOptions, Client, ConnectionOptions, ServerOptions, serve_connection};
use drpc_conformance::fixture::{drain_echo, raw_router};
use std::time::Duration;

/// Long-running gate, kept separate from the quick unit suite.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run explicitly in scheduled stress jobs"]
async fn repeated_calls_cancel_and_reconnect() {
    tokio::time::timeout(Duration::from_secs(300), async {
        let router = raw_router();
        let payload = Bytes::from_static(b"stress payload");
        for connection in 0..100 {
            let (a, b) = tokio::io::duplex(128);
            let server = tokio::spawn(serve_connection(
                b,
                router.clone(),
                ServerOptions::default(),
            ));
            let client = Client::attach(a, {
                let mut options = ConnectionOptions::default();
                options.soft_cancel = true;
                options
            })
            .unwrap();
            for call in 0..9_999 {
                if (call + connection) % 17 == 0 {
                    let mut stream = client.open("/echo", CallOptions::default()).await.unwrap();
                    // Exercise cancellation after Invoke, after a write, and after
                    // a response. Each subsequent call proves permit reuse.
                    if call % 3 != 0 {
                        stream.send(payload.clone()).await.unwrap();
                    }
                    if call % 3 == 2 {
                        assert_eq!(stream.recv().await.unwrap(), Some(payload.clone()));
                    }
                    stream.cancel();
                    let result = stream.finish().await;
                    assert!(
                        matches!(result, Err(drpc::Error::Cancelled)),
                        "connection {connection}, call {call}: {result:?}"
                    );
                } else {
                    assert_eq!(
                        client
                            .unary("/echo", CallOptions::default(), payload.clone())
                            .await
                            .unwrap(),
                        payload
                    );
                }
            }
            drain_echo(&client, &payload).await;
            let (first, second) = tokio::join!(client.shutdown(), client.shutdown());
            first.unwrap();
            second.unwrap();
            server.await.unwrap().unwrap();
        }
    })
    .await
    .expect("stress run exceeded five-minute watchdog");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cloned_clients_share_one_active_call_under_contention() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (a, b) = tokio::io::duplex(128);
        let server = tokio::spawn(serve_connection(b, raw_router(), ServerOptions::default()));
        let client = Client::attach(a, ConnectionOptions::default()).unwrap();
        let mut tasks = tokio::task::JoinSet::new();
        for task in 0..32u8 {
            let client = client.clone();
            tasks.spawn(async move {
                for call in 0..32u8 {
                    let payload = Bytes::from(vec![task, call]);
                    assert_eq!(
                        client
                            .unary("/echo", CallOptions::default(), payload.clone())
                            .await
                            .unwrap(),
                        payload
                    );
                }
            });
        }
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
        drain_echo(&client, &Bytes::from_static(b"done")).await;
        client.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .expect("contended connection failed to release a call slot");
}
