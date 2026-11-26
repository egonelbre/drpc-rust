use bytes::Bytes;
use drpc::{CallOptions, Client, ConnectionOptions, ServerOptions};
use drpc_migrate::{DRPC_HEADER, Header, Probe};
use std::time::Duration;

#[tokio::test]
async fn prefixed_transport_carries_reused_drpc_calls() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let (io, peer) = tokio::io::duplex(3);
        let server = tokio::spawn(async move {
            let mut probe = Probe::<_, 8>::new(peer);
            assert_eq!(probe.read_prefix().await.unwrap(), DRPC_HEADER);
            drpc::serve_connection(
                probe.into_inner(),
                drpc_conformance::fixture::raw_router(),
                ServerOptions::default(),
            )
            .await
        });
        let client = Client::attach(Header::drpc(io), ConnectionOptions::default()).unwrap();
        for _ in 0..3 {
            let message = Bytes::from_static(b"prefixed echo");
            assert_eq!(
                client
                    .unary("/echo", CallOptions::default(), message.clone())
                    .await
                    .unwrap(),
                message
            );
        }
        client.shutdown().await.unwrap();
        let _ = server.await.unwrap();
    })
    .await
    .expect("migration prefix corrupted DRPC framing");
}
