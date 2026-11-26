use bytes::Bytes;
use drpc::{CallOptions, Client, ConnectionOptions, ServerOptions};
use drpc_migrate::{DRPC_HEADER, Header, Probe};
use std::time::Duration;

#[derive(Debug, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
enum Vector {
    Header {
        header: String,
        writes: Vec<String>,
        counts: Vec<usize>,
        wire: String,
    },
    Route {
        input: String,
        chunk: usize,
        route: String,
        remaining: String,
    },
}
fn unhex(value: &str) -> Vec<u8> {
    assert_eq!(value.len() % 2, 0);
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}
struct Chunk {
    bytes: Bytes,
    position: usize,
    chunk: usize,
}
impl tokio::io::AsyncRead for Chunk {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        out: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let n = out
            .remaining()
            .min(self.chunk)
            .min(self.bytes.len() - self.position);
        out.put_slice(&self.bytes[self.position..self.position + n]);
        self.position += n;
        std::task::Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn migration_headers_and_routes_match_go() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap();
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
                .arg("migrate")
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
        assert_eq!(output.stdout, include_bytes!("../vectors/migrate.jsonl"));
    } else {
        assert_ne!(
            std::env::var("DRPC_INTEROP").as_deref(),
            Ok("required"),
            "run scripts/prepare-go.sh"
        );
    }
    let vectors: Vec<Vector> = include_str!("../vectors/migrate.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(vectors.len(), 52);
    let mut headers = std::collections::BTreeSet::new();
    let mut routes = std::collections::BTreeSet::new();
    for vector in vectors {
        tokio::time::timeout(Duration::from_secs(1), async {
            match vector {
                Vector::Header {
                    header,
                    writes,
                    counts,
                    wire,
                } => {
                    assert!(
                        headers.insert((header.clone(), writes.clone())),
                        "duplicate header fixture"
                    );
                    assert_eq!(writes.len(), counts.len());
                    let mut writer = Header::new(Vec::new(), Bytes::from(unhex(&header)));
                    for (write, count) in writes.iter().zip(counts) {
                        assert_eq!(writer.write(&unhex(write)).await.unwrap(), count);
                    }
                    assert_eq!(writer.into_inner(), unhex(&wire));
                }
                Vector::Route {
                    input,
                    chunk,
                    route,
                    remaining,
                } => {
                    assert!(
                        routes.insert((input.clone(), chunk)),
                        "duplicate route fixture"
                    );
                    let (router, default) =
                        drpc_migrate::Router::<Chunk, 8>::new(drpc_migrate::Options::default())
                            .unwrap();
                    let drpc = router.register(*DRPC_HEADER).unwrap();
                    let binary = router.register([0, 1, 2, 3, 4, 5, 6, 7]).unwrap();
                    let dispatched = router
                        .dispatch(Chunk {
                            bytes: Bytes::from(unhex(&input)),
                            position: 0,
                            chunk,
                        })
                        .await;
                    if route == "rejected" {
                        assert_eq!(
                            dispatched.unwrap_err().kind(),
                            std::io::ErrorKind::UnexpectedEof
                        );
                    } else {
                        dispatched.unwrap();
                        let mut io = match route.as_str() {
                            "drpc" => drpc.accept().await.unwrap(),
                            "binary" => binary.accept().await.unwrap(),
                            "default" => default.accept().await.unwrap(),
                            other => panic!("unknown route {other}"),
                        };
                        let mut bytes = Vec::new();
                        io.read_to_end(&mut bytes).await.unwrap();
                        assert_eq!(bytes, unhex(&remaining));
                    }
                    router.close();
                }
            }
        })
        .await
        .expect("migration fixture routed to the wrong listener or stalled");
    }
    assert_eq!(headers.len(), 16);
    assert_eq!(routes.len(), 36);
}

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
