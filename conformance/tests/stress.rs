use bytes::Bytes;
use drpc::{CallOptions, Client, ConnectionOptions, ServerOptions, serve_connection};
use drpc_conformance::fixture::raw_router;
use std::time::Duration;

/// Long-running gate, kept separate from the quick unit suite.
#[tokio::test]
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
            let client = Client::attach(
                a,
                ConnectionOptions {
                    soft_cancel: true,
                    ..Default::default()
                },
            )
            .unwrap();
            for call in 0..2000 {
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
                    assert!(stream.finish().await.is_err());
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
            let (first, second) = tokio::join!(client.shutdown(), client.shutdown());
            first.unwrap();
            second.unwrap();
            server.await.unwrap().unwrap();
        }
    })
    .await
    .expect("stress run exceeded five-minute watchdog");
}
