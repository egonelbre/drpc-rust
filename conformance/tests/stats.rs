use bytes::Bytes;
use drpc::{
    CallOptions, Client, ConnectionOptions, Mux, ServerOptions, Status,
    stats::{Snapshot, Stats},
};
use serde::Deserialize;
use std::{collections::HashMap, path::Path, sync::Arc, time::Duration};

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
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let binary = root.join(if cfg!(windows) {
        "target/conformance/go-oracle.exe"
    } else {
        "target/conformance/go-oracle"
    });
    if binary.exists() {
        assert_eq!(
            std::fs::read_to_string(root.join("target/conformance/go-pin"))
                .unwrap()
                .trim(),
            include_str!("../go-pin").trim()
        );
        let output = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::process::Command::new(binary)
                .arg("stats")
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.stdout, include_bytes!("../vectors/stats.json"));
    } else {
        assert_ne!(
            std::env::var("DRPC_INTEROP").as_deref(),
            Ok("required"),
            "run scripts/prepare-go.sh"
        );
    }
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
        let server = tokio::spawn(drpc::serve_connection(
            peer,
            Arc::new(mux),
            ServerOptions {
                connection: ConnectionOptions {
                    stats: Some(server_stats.clone()),
                    split_size: 3,
                    ..ConnectionOptions::default()
                },
                ..ServerOptions::default()
            },
        ));
        let client = Client::attach(
            io,
            ConnectionOptions {
                stats: Some(client_stats.clone()),
                split_size: 3,
                ..ConnectionOptions::default()
            },
        )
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
        assert!(client.unary("/error", options, Bytes::new()).await.is_err());
        client.shutdown().await.unwrap();
        let _ = server.await.unwrap();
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
