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

#[derive(Debug, Deserialize)]
struct LogicalStep {
    op: String,
    handle: usize,
    slot: usize,
    dials: usize,
    error: bool,
    closed: Vec<bool>,
}
#[derive(Debug, Deserialize)]
struct LogicalVector {
    capacity: i32,
    key_capacity: i32,
    steps: Vec<LogicalStep>,
}

#[tokio::test]
async fn logical_clients_match_go_dialing_and_completion_return() {
    check_oracle(
        "pool-clients",
        include_bytes!("../vectors/pool-clients.jsonl"),
    )
    .await;
    let vectors: Vec<LogicalVector> = include_str!("../vectors/pool-clients.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(vectors.len(), 12);
    let combinations: std::collections::BTreeSet<_> = vectors
        .iter()
        .map(|vector| (vector.capacity, vector.key_capacity))
        .collect();
    let expected = [-1, 0, 1, 2]
        .into_iter()
        .flat_map(|capacity| [-1, 0, 1].map(|key| (capacity, key)))
        .collect();
    assert_eq!(combinations, expected);
    for vector in vectors {
        assert_eq!(vector.steps.len(), 21);
        tokio::time::timeout(Duration::from_secs(10), compare_logical(&vector))
            .await
            .expect("logical pool trace hung");
    }
}

async fn compare_logical(vector: &LogicalVector) {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    let pool = Pool::new(Options {
        capacity: limit(vector.capacity),
        key_capacity: limit(vector.key_capacity),
        ..Options::default()
    })
    .unwrap();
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
    let handles = [pool.get(0, dial), pool.get(0, dial), pool.get(1, dial)];
    let mut streams: [Option<drpc_pool::PooledStream>; 3] = std::array::from_fn(|_| None);
    for (index, step) in vector.steps.iter().enumerate() {
        let mut error = false;
        match step.op.as_str() {
            "created" => {}
            "unary" => {
                error = handles[step.handle]
                    .unary("/echo", CallOptions::default(), Bytes::new())
                    .await
                    .is_err();
            }
            "open" => {
                match handles[step.handle]
                    .open("/echo", CallOptions::default())
                    .await
                {
                    Ok(stream) => {
                        streams[step.slot] = Some(stream);
                    }
                    Err(_) => error = true,
                }
            }
            "close" => handles[step.handle].close(),
            "finish" => {
                let mut stream = streams[step.slot].take().unwrap();
                stream.close().await.unwrap();
                let _ = stream.finish().await;
            }
            "clear" => pool.close(),
            other => panic!("unknown logical pool action {other}"),
        }
        let closed: Vec<_> = handles.iter().map(|handle| handle.is_closed()).collect();
        assert_eq!(
            (dials.load(Ordering::SeqCst), error, closed),
            (step.dials, step.error, step.closed.clone()),
            "limits ({}, {}), step {index}: {step:?}",
            vector.capacity,
            vector.key_capacity
        );
    }
    assert!(streams.iter().all(Option::is_none));
    pool.close();
    for server in servers.into_inner().unwrap() {
        let _ = server.await.unwrap();
    }
}

async fn check_oracle(mode: &str, fixture: &[u8]) {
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
            Command::new(binary).arg(mode).kill_on_drop(true).output(),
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
            output.stdout, fixture,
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
}

#[tokio::test]
async fn cache_traces_match_pinned_go_pool() {
    check_oracle("pool", include_bytes!("../vectors/pool.jsonl")).await;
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
