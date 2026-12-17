//! Per-RPC statistics against Go fixtures.

mod support;
use bytes::Bytes;
use drpc::{
    CallOptions, Client, ConnectionOptions, Mux, ServerOptions, Status,
    stats::{Snapshot, Stats},
};
use serde::Deserialize;
use std::{collections::HashMap, sync::Arc, time::Duration};
use support::oracle::check_oracle;

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
struct Counts {
    read: u64,
    written: u64,
}
fn snapshot(stats: &Stats) -> HashMap<String, Counts> {
    stats
        .snapshot()
        .into_iter()
        .map(|(path, Snapshot { read, written })| {
            (
                String::from_utf8(path.to_vec()).unwrap(),
                Counts { read, written },
            )
        })
        .collect()
}

#[tokio::test]
async fn payload_stats_match_go_client_and_server() {
    check_oracle("stats", include_bytes!("../vectors/stats.json")).await;
    let expected: HashMap<String, HashMap<String, Counts>> =
        serde_json::from_str(include_str!("../vectors/stats.json")).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        let client_stats = Stats::default();
        let server_stats = Stats::default();
        let mut mux = Mux::new();
        mux.register("/echo", |_, mut stream| async move {
            while let Some(message) = stream.recv().await.unwrap() {
                stream.send(message).await.unwrap();
            }
            Ok(())
        })
        .unwrap();
        mux.register("/error", |_, _| async {
            Err(Status::new(12, "remote error"))
        })
        .unwrap();
        let (io, peer) = tokio::io::duplex(17);
        let server = tokio::spawn(drpc::serve_connection(peer, Arc::new(mux), {
            let mut options = ServerOptions::default();
            options.connection = {
                let mut options = ConnectionOptions::default();
                options.stats = Some(server_stats.clone());
                options.split_size = 3;
                options
            };
            options
        }));
        let client = Client::attach(io, {
            let mut options = ConnectionOptions::default();
            options.stats = Some(client_stats.clone());
            options.split_size = 3;
            options
        })
        .unwrap();
        let mut options = CallOptions::default();
        options
            .metadata
            .insert(Bytes::from_static(b"k"), Bytes::from_static(b"v"));
        for size in [0, 1, 7, 129] {
            client
                .unary("/echo", options.clone(), Bytes::from(vec![0; size]))
                .await
                .unwrap();
        }
        assert!(matches!(
            client.unary("/error", options, Bytes::new()).await,
            Err(drpc::Error::Remote(status)) if status == Status::new(12, "remote error")
        ));
        client.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
        assert_eq!(snapshot(&client_stats), expected["client"]);
        assert_eq!(snapshot(&server_stats), expected["server"]);
        assert_eq!(
            client_stats.get(b"/echo"),
            Some(Snapshot {
                read: 137,
                written: 189
            })
        );
        assert_eq!(client_stats.get(b"missing"), None);
    })
    .await
    .expect("stats RPC trace stalled");
}
