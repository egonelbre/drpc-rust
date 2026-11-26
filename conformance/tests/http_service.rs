use bytes::{Buf, Bytes};
use drpc_http::service::{Mux, RpcError};
use http_body::Body as _;
use std::{
    collections::BTreeMap,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

#[derive(Debug, serde::Deserialize)]
struct Vector {
    content_type: String,
    path: String,
    input: String,
    metadata: Vec<String>,
    status: u16,
    output_type: String,
    body: String,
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
fn hex(value: &[u8]) -> String {
    value.iter().map(|byte| format!("{byte:02x}")).collect()
}
struct Input(Option<Bytes>);
impl http_body::Body for Input {
    type Data = Bytes;
    type Error = std::convert::Infallible;
    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(self.0.as_ref().map_or(0, Bytes::len) as u64)
    }
    fn is_end_stream(&self) -> bool {
        self.0.is_none()
    }
    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
        Poll::Ready(self.0.take().map(|data| Ok(http_body::Frame::data(data))))
    }
}
#[tokio::test]
async fn unary_http_service_matches_pinned_go() {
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
                .arg("http-service")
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
        assert_eq!(
            output.stdout,
            include_bytes!("../vectors/http-service.jsonl")
        );
    } else {
        assert_ne!(
            std::env::var("DRPC_INTEROP").as_deref(),
            Ok("required"),
            "run scripts/prepare-go.sh"
        );
    }

    let mux = mux();
    let mut count = 0;
    for line in include_str!("../vectors/http-service.jsonl").lines() {
        let vector: Vector = serde_json::from_str(line).unwrap();
        let mut request = http::Request::builder()
            .method("GET")
            .uri(&vector.path)
            .header("content-type", &vector.content_type);
        for entry in &vector.metadata {
            request = request.header("x-drpc-metadata", entry);
        }
        let response = mux
            .handle(
                request
                    .body(Input(Some(unhex(&vector.input).into())))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), vector.status, "{vector:?}");
        assert_eq!(
            response.headers()["content-type"],
            vector.output_type,
            "{vector:?}"
        );
        let mut body = response.into_body();
        let mut output = Vec::new();
        while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
        {
            let mut data = frame.unwrap().into_data().unwrap();
            while data.has_remaining() {
                output.extend_from_slice(data.chunk());
                let n = data.chunk().len();
                data.advance(n);
            }
        }
        assert_eq!(output, unhex(&vector.body), "{vector:?}");
        count += 1;
    }
    assert_eq!(count, 72);
}

fn mux() -> Mux {
    let mut mux = Mux::new();
    mux.register("/echo", |_, _, input| async move { Ok(input) })
        .unwrap();
    mux.register("/error", |_, _, _| async {
        Err(RpcError::new(7, "failure"))
    })
    .unwrap();
    mux.register("/meta", |ctx, _, _| async move {
        let metadata: BTreeMap<_, _> = ctx.metadata.iter().map(|(k, v)| (hex(k), hex(v))).collect();
        Ok(serde_json::to_vec(&metadata).unwrap().into())
    })
    .unwrap();
    mux
}

#[tokio::test]
async fn unary_http_service_reuses_a_real_hyper_tcp_connection() {
    use hyper_util::rt::TokioIo;
    use tokio::{
        net::{TcpListener, TcpStream},
        task::JoinSet,
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mux = std::sync::Arc::new(mux());
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            hyper::server::conn::http1::Builder::new()
                .serve_connection(
                    TokioIo::new(stream),
                    hyper::service::service_fn(move |request| {
                        let mux = mux.clone();
                        async move { mux.handle(request).await }
                    }),
                )
                .await
                .unwrap();
        });
        let stream = TcpStream::connect(address).await.unwrap();
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        tasks.spawn(async move {
            connection.await.unwrap();
        });
        let mut count = 0;
        for line in include_str!("../vectors/http-service.jsonl").lines() {
            let vector: Vector = serde_json::from_str(line).unwrap();
            let mut request = http::Request::builder()
                .method("GET")
                .uri(&vector.path)
                .header("host", "localhost")
                .header("content-type", &vector.content_type);
            for entry in &vector.metadata {
                request = request.header("x-drpc-metadata", entry);
            }
            let response = sender
                .send_request(
                    request
                        .body(Input(Some(unhex(&vector.input).into())))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), vector.status, "{vector:?}");
            assert_eq!(
                response.headers()["content-type"],
                vector.output_type,
                "{vector:?}"
            );
            let mut body = response.into_body();
            let mut output = Vec::new();
            while let Some(frame) =
                std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
            {
                if let Ok(data) = frame.unwrap().into_data() {
                    output.extend_from_slice(&data);
                }
            }
            assert_eq!(output, unhex(&vector.body), "{vector:?}");
            count += 1;
        }
        assert_eq!(count, 72);
        drop(sender);
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn migration_routes_drpc_and_http_on_one_port() {
    use drpc::{CallOptions, Client, ConnectionOptions, ServerOptions};
    use drpc_migrate::{DRPC_HEADER, Header, Options, Router};
    use hyper_util::rt::TokioIo;
    use std::sync::Arc;
    use tokio::{
        net::{TcpListener, TcpStream},
        task::JoinSet,
    };

    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (router, http_route) = Router::<TcpStream, 8>::new(Options::default()).unwrap();
        let drpc_route = router.register(*DRPC_HEADER).unwrap();
        let routing = tokio::spawn({
            let router = router.clone();
            async move { router.run(listener).await }
        });
        let mut tasks = JoinSet::new();
        tasks.spawn({
            let route = drpc_route.clone();
            async move {
                drpc::serve_connection(
                    route.accept().await.unwrap(),
                    drpc_conformance::fixture::raw_router(),
                    ServerOptions::default(),
                )
                .await
                .unwrap();
            }
        });
        tasks.spawn({
            let route = http_route.clone();
            let mux = Arc::new(mux());
            async move {
                hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        TokioIo::new(route.accept().await.unwrap()),
                        hyper::service::service_fn(move |request| {
                            let mux = mux.clone();
                            async move { mux.handle(request).await }
                        }),
                    )
                    .await
                    .unwrap();
            }
        });
        let client = Client::attach(
            Header::drpc(TcpStream::connect(address).await.unwrap()),
            ConnectionOptions::default(),
        )
        .unwrap();
        let (mut http, connection) = hyper::client::conn::http1::handshake(TokioIo::new(
            TcpStream::connect(address).await.unwrap(),
        ))
        .await
        .unwrap();
        tasks.spawn(async move {
            connection.await.unwrap();
        });

        for round in 0..4 {
            let payload = Bytes::from(format!("shared-port-{round}"));
            let request = http::Request::builder()
                .method("POST")
                .uri("/echo")
                .header("host", "localhost")
                .header("content-type", "application/proto")
                .body(Input(Some(payload.clone())))
                .unwrap();
            let (raw, response) = tokio::join!(
                client.unary("/echo", CallOptions::default(), payload.clone()),
                http.send_request(request),
            );
            assert_eq!(raw.unwrap(), payload);
            let response = response.unwrap();
            assert_eq!(response.status(), 200);
            assert_eq!(response.headers()["content-type"], "application/proto");
            let mut body = response.into_body();
            let mut received = Vec::new();
            while let Some(frame) =
                std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
            {
                if let Ok(data) = frame.unwrap().into_data() {
                    received.extend_from_slice(&data);
                }
            }
            assert_eq!(received, payload);
            if round == 0 {
                // Completed responses prove both transports were accepted.
                // Closing routes must preserve application-owned connections.
                router.close();
                assert!(drpc_route.accept().await.is_err());
                assert!(http_route.accept().await.is_err());
            }
        }
        routing.await.unwrap().unwrap();
        client.shutdown().await.unwrap();
        drop(http);
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    })
    .await
    .expect("shared-port routing or connection cleanup stalled");
}
