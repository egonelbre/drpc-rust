use bytes::Bytes;
use drpc::{CallOptions, Client, ConnectionOptions, Mux, RawStream, ServerOptions, Status};
use drpc_pool::{Options, Pool};
use serde::Deserialize;
use std::{path::Path, sync::Arc, time::Duration};
use tokio::process::Command;

#[derive(Debug, Deserialize)]
struct Step {
    op: String,
    key: u8,
    id: usize,
    busy: bool,
    taken: usize,
    closed: Vec<usize>,
}
#[derive(Debug, Deserialize)]
struct Vector {
    capacity: i32,
    key_capacity: i32,
    steps: Vec<Step>,
}
fn limit(go: i32) -> Option<usize> {
    match go {
        0 => None,
        n if n < 0 => Some(0),
        n => Some(n as usize),
    }
}

#[tokio::test]
async fn cache_traces_match_pinned_go_pool() {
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
            Duration::from_secs(30),
            Command::new(binary).arg("pool").kill_on_drop(true).output(),
        )
        .await
        .expect("Go pool oracle hung")
        .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            output.stdout,
            include_bytes!("../vectors/pool.jsonl"),
            "review Go pool behavior before regenerating fixtures"
        );
    } else {
        assert_ne!(
            std::env::var("DRPC_INTEROP").as_deref(),
            Ok("required"),
            "run scripts/prepare-go.sh"
        );
        eprintln!("Skipping live Go pool regeneration; checked-in cache traces still run");
    }
    let vectors: Vec<Vector> = include_str!("../vectors/pool.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(vectors.len(), 16);
    let combinations: std::collections::BTreeSet<_> = vectors
        .iter()
        .map(|vector| (vector.capacity, vector.key_capacity))
        .collect();
    let expected = [-1, 0, 1, 3]
        .into_iter()
        .flat_map(|capacity| [-1, 0, 1, 2].map(|key| (capacity, key)))
        .collect();
    assert_eq!(combinations, expected);
    for vector in vectors {
        assert_eq!(vector.steps.len(), 100);
        tokio::time::timeout(Duration::from_secs(10), compare(&vector))
            .await
            .expect("Rust cache trace hung");
    }
}

async fn compare(vector: &Vector) {
    let pool = Pool::new(Options {
        capacity: limit(vector.capacity),
        key_capacity: limit(vector.key_capacity),
        ..Options::default()
    })
    .unwrap();
    let mut clients: Vec<(Client, Option<RawStream>)> = Vec::new();
    let mut servers = Vec::new();
    for (index, step) in vector.steps.iter().enumerate() {
        let mut taken = 0;
        match step.op.as_str() {
            "put" => {
                assert_eq!(step.id, clients.len() + 1);
                let id = step.id;
                let mut mux = Mux::new();
                mux.register("/id", move |_, mut stream| async move {
                    while stream
                        .recv()
                        .await
                        .map_err(|e| Status::new(0, e.to_string()))?
                        .is_some()
                    {}
                    stream
                        .send(Bytes::from(id.to_string()))
                        .await
                        .map_err(|e| Status::new(0, e.to_string()))?;
                    Ok(())
                })
                .unwrap();
                mux.register("/busy", |ctx, stream| async move {
                    ctx.cancellation.cancelled().await;
                    drop(stream);
                    Ok(())
                })
                .unwrap();
                let (io, peer) = tokio::io::duplex(1024);
                servers.push(tokio::spawn(drpc::serve_connection(
                    peer,
                    Arc::new(mux),
                    ServerOptions::default(),
                )));
                let client = Client::attach(
                    io,
                    ConnectionOptions {
                        soft_cancel: true,
                        ..ConnectionOptions::default()
                    },
                )
                .unwrap();
                let stream = if step.busy {
                    Some(client.open("/busy", CallOptions::default()).await.unwrap())
                } else {
                    None
                };
                pool.put(step.key, client.clone());
                clients.push((client, stream));
            }
            "take" => {
                if let Some(client) = pool.take(&step.key) {
                    // Ask the actual transport for its identity rather than
                    // inferring which cache entry should have been selected.
                    let id = client
                        .unary("/id", CallOptions::default(), Bytes::new())
                        .await
                        .unwrap();
                    taken = std::str::from_utf8(&id).unwrap().parse().unwrap();
                }
            }
            "release" => {
                let (client, stream) = &mut clients[step.id - 1];
                if let Some(stream) = stream.take() {
                    stream.cancel();
                    let _ = stream.finish().await;
                    if !client.is_closed() {
                        client.wait_idle().await.unwrap();
                    }
                }
            }
            "close" => clients[step.id - 1].0.abort(),
            "clear" => pool.close(),
            other => panic!("unknown oracle action {other}"),
        }
        assert_eq!(
            taken, step.taken,
            "limits ({}, {}), step {index}: {step:?}",
            vector.capacity, vector.key_capacity
        );
        let closed: Vec<_> = clients
            .iter()
            .enumerate()
            .filter_map(|(index, (client, _))| client.is_closed().then_some(index + 1))
            .collect();
        assert_eq!(
            closed, step.closed,
            "limits ({}, {}), step {index}: {step:?}",
            vector.capacity, vector.key_capacity
        );
    }
    pool.close();
    for (client, _) in &clients {
        client.abort();
    }
    for server in servers {
        let _ = server.await.unwrap();
    }
}
