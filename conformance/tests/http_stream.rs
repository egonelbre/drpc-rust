use bytes::{Buf, Bytes};
use drpc_http::service::{Mux, RpcError};
use http_body::Body as _;
use std::{pin::Pin, sync::Arc, time::Duration};

#[derive(Debug, serde::Deserialize)]
struct Vector {
    content_type: String,
    count: usize,
    fail: bool,
    input: String,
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
fn request(v: &Vector) -> http::Request<String> {
    http::Request::builder()
        .method("POST")
        .uri(format!("/stream/{}/{}", v.count, v.fail))
        .header("host", "localhost")
        .header("content-type", &v.content_type)
        .body(String::from_utf8(unhex(&v.input)).unwrap())
        .unwrap()
}
fn mux() -> Mux {
    let mut mux = Mux::new();
    for count in [0, 1, 3] {
        for fail in [false, true] {
            mux.register_stream(
                format!("/stream/{count}/{fail}"),
                move |_, _, input, mut sender| async move {
                    for _ in 0..count {
                        sender.send(input.clone()).await?;
                    }
                    if fail {
                        Err(RpcError::new(7, "failure"))
                    } else {
                        Ok(())
                    }
                },
            )
            .unwrap();
        }
    }
    mux
}
async fn check<B: http_body::Body + Unpin>(response: http::Response<B>, v: &Vector)
where
    B::Error: std::fmt::Debug,
{
    assert_eq!(response.status(), v.status, "{v:?}");
    assert_eq!(response.headers()["content-type"], v.output_type, "{v:?}");
    let mut body = response.into_body();
    let mut output = Vec::new();
    while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
        if let Ok(mut data) = frame.unwrap().into_data() {
            while data.has_remaining() {
                output.extend_from_slice(data.chunk());
                let n = data.chunk().len();
                data.advance(n);
            }
        }
    }
    assert_eq!(output, unhex(&v.body), "{v:?}");
}
#[tokio::test]
async fn http_stream_matches_pinned_go() {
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
                .arg("http-stream")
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
            include_bytes!("../vectors/http-stream.jsonl")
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
    for line in include_str!("../vectors/http-stream.jsonl").lines() {
        let vector: Vector = serde_json::from_str(line).unwrap();
        check(mux.handle(request(&vector)).await.unwrap(), &vector).await;
        count += 1;
    }
    assert_eq!(count, 36);
}

#[tokio::test]
async fn streaming_reuses_tcp_and_delivers_before_handler_completion() {
    use hyper_util::rt::TokioIo;
    use tokio::{
        net::{TcpListener, TcpStream},
        task::JoinSet,
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut mux = mux();
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        mux.register_stream("/gate", {
            let gate = gate.clone();
            move |_, _, _, mut sender| {
                let gate = gate.clone();
                async move {
                    sender.send(Bytes::from_static(b"first")).await?;
                    let _permit = gate.acquire().await.unwrap();
                    sender.send(Bytes::from_static(b"last")).await
                }
            }
        })
        .unwrap();
        let mux = Arc::new(mux);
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
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(
            TcpStream::connect(address).await.unwrap(),
        ))
        .await
        .unwrap();
        tasks.spawn(async move {
            connection.await.unwrap();
        });
        for line in include_str!("../vectors/http-stream.jsonl").lines() {
            let vector: Vector = serde_json::from_str(line).unwrap();
            check(
                sender.send_request(request(&vector)).await.unwrap(),
                &vector,
            )
            .await;
        }
        let request = http::Request::builder()
            .uri("/gate")
            .method("POST")
            .header("host", "localhost")
            .header("content-type", "application/grpc-web+proto")
            .body("\0\0\0\0\0".to_owned())
            .unwrap();
        let mut body = sender.send_request(request).await.unwrap().into_body();
        let mut output = Vec::new();
        while output.len() < 10 {
            let data = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                .await
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap();
            output.extend_from_slice(&data);
        }
        assert_eq!(&output[..10], b"\0\0\0\0\x05first");
        gate.add_permits(1);
        while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
        {
            output.extend_from_slice(&frame.unwrap().into_data().unwrap());
        }
        assert_eq!(&output[10..19], b"\0\0\0\0\x04last");
        assert_eq!(&output[24..], b"grpc-status: 0\r\n");
        drop(sender);
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    })
    .await
    .unwrap();
}
