//! Generated HTTP bindings and Go response fixtures.

use support::http::{Input, collect};
use support::unhex;
mod support;
use drpc_conformance::http_generated::matrix::{Payload, echo_drpc::*};
use drpc_http::{
    encoding::{JsonCodec, SerdeJson},
    protocol::{Encoding, Protocol},
    service::Mux,
};
use prost::Message as _;
use std::sync::Arc;

const CONTENT_TYPES: [&str; 6] = [
    "application/proto",
    "application/json",
    "application/grpc-web+proto",
    "application/grpc-web+json",
    "application/grpc-web-text+proto",
    "application/grpc-web-text+json",
];

struct Service;
impl Echo for Service {
    async fn unary(&self, _: drpc::Ctx, input: Payload) -> Result<Payload, drpc::Status> {
        Ok(input)
    }
    async fn server_stream(
        &self,
        _: drpc::Ctx,
        input: Payload,
        mut output: ServerStreamServerSend,
    ) -> Result<(), drpc::Status> {
        for _ in 0..3 {
            output.send(&input).await?;
        }
        output.close_send().await
    }
    async fn client_stream(
        &self,
        _: drpc::Ctx,
        mut input: ClientStreamServerRecv,
    ) -> Result<Payload, drpc::Status> {
        let mut body = Vec::new();
        while let Some(message) = input.recv().await? {
            drpc_conformance::fixture::append_upload(&mut body, &message.body)?;
        }
        Ok(Payload { body })
    }
    async fn bidi(&self, _: drpc::Ctx, mut stream: BidiServerStream) -> Result<(), drpc::Status> {
        while let Some(message) = stream.recv().await? {
            stream.send(&message).await?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn duplicate_method_leaves_both_routers_unchanged() {
    // The generator registers Unary before ServerStream.
    let mut raw = drpc::Mux::new();
    raw.register(SERVER_STREAM_RPC, |_, mut stream| async move {
        stream.send("original".into()).await.unwrap();
        Ok(())
    })
    .unwrap();
    assert!(matches!(
        register(&mut raw, Arc::new(Service)),
        Err(drpc::Error::Configuration(_))
    ));
    raw.register(UNARY_RPC, |_, _| async { Ok(()) }).unwrap();
    let (io, peer) = tokio::io::duplex(128);
    let server = tokio::spawn(drpc::serve_connection(
        peer,
        Arc::new(raw),
        Default::default(),
    ));
    let client = drpc::Client::attach(io, Default::default()).unwrap();
    assert_eq!(
        client
            .unary(SERVER_STREAM_RPC, Default::default(), Default::default())
            .await
            .unwrap(),
        "original"
    );
    client.shutdown().await.unwrap();
    server.await.unwrap().unwrap();

    let mut http = Mux::new();
    http.register(SERVER_STREAM_RPC, |_, _, _| async { Ok("original".into()) })
        .unwrap();
    assert!(matches!(
        register_http::<_, SerdeJson>(&mut http, Arc::new(Service)),
        Err(drpc::Error::Configuration(_))
    ));
    http.register(UNARY_RPC, |_, _, _| async { Ok(Default::default()) })
        .unwrap();
    let request = http::Request::builder()
        .uri(SERVER_STREAM_RPC)
        .body(String::new())
        .unwrap();
    let response = http.handle(request).await.unwrap();
    assert_eq!(collect(response.into_body()).await, b"original");
}

#[tokio::test]
async fn one_generated_service_implementation_serves_drpc_and_http() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let service = Arc::new(Service);
        let mut raw = drpc::Mux::new();
        register(&mut raw, service.clone()).unwrap();
        let mut http = Mux::new();
        register_http::<_, SerdeJson>(&mut http, service).unwrap();
        let input = Payload {
            body: vec![0, 1, 255],
        };
        let (client, peer) = tokio::io::duplex(64);
        let server = tokio::spawn(drpc::serve_connection(
            peer,
            Arc::new(raw),
            drpc::ServerOptions::default(),
        ));
        let conn = drpc::Client::attach(client, drpc::ConnectionOptions::default()).unwrap();
        let client = EchoClient::new(conn.clone());
        assert_eq!(client.unary(&input).await.unwrap(), input);
        let mut responses = client.server_stream(&input).await.unwrap();
        for _ in 0..3 {
            assert_eq!(responses.recv().await.unwrap().unwrap(), input);
        }
        assert!(responses.recv().await.unwrap().is_none());
        responses.finish().await.unwrap();
        let mut requests = client.client_stream().await.unwrap();
        requests.send(&input).await.unwrap();
        assert_eq!(requests.finish().await.unwrap(), input);
        let mut bidi = client.bidi().await.unwrap();
        bidi.send(&input).await.unwrap();
        bidi.close_send().await.unwrap();
        assert_eq!(bidi.recv().await.unwrap().unwrap(), input);
        assert!(bidi.recv().await.unwrap().is_none());
        bidi.finish().await.unwrap();
        for content_type in CONTENT_TYPES {
            let protocol = Protocol::from_content_type(content_type.as_bytes());
            let payload = match protocol.encoding() {
                Encoding::Protobuf => input.encode_to_vec(),
                Encoding::Json => SerdeJson::encode(&input).unwrap().to_vec(),
            };
            let mut wire = Vec::new();
            match protocol {
                Protocol::Twirp(_) => wire.extend_from_slice(&payload),
                Protocol::GrpcWeb { text, .. } => drpc_http::grpc_web::Frame::message(&payload)
                    .unwrap()
                    .write_to(&mut wire, text)
                    .unwrap(),
            }
            for path in [UNARY_RPC, SERVER_STREAM_RPC] {
                let response = http
                    .handle(
                        http::Request::builder()
                            .uri(path)
                            .header("content-type", content_type)
                            .body(Input(Some(wire.clone().into())))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                if path == SERVER_STREAM_RPC && matches!(protocol, Protocol::Twirp(_)) {
                    assert_eq!(response.status(), 500);
                    continue;
                }
                assert_eq!(response.status(), 200);
                let output = collect(response.into_body()).await;
                let mut expected = Vec::new();
                match protocol {
                    Protocol::Twirp(_) => expected.extend_from_slice(&payload),
                    Protocol::GrpcWeb { text, .. } => {
                        for _ in 0..if path == SERVER_STREAM_RPC { 3 } else { 1 } {
                            drpc_http::grpc_web::Frame::message(&payload)
                                .unwrap()
                                .write_to(&mut expected, text)
                                .unwrap();
                        }
                        drpc_http::grpc_web::Frame::trailer(b"grpc-status: 0\r\n", 128)
                            .unwrap()
                            .write_to(&mut expected, text)
                            .unwrap();
                    }
                }
                assert_eq!(output, expected);
            }
        }
        conn.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .expect("generated DRPC/HTTP test timed out");
}

#[tokio::test]
async fn http_client_streaming_paths_are_explicitly_unimplemented() {
    let mut mux = Mux::new();
    register_http::<_, SerdeJson>(&mut mux, Arc::new(Service)).unwrap();
    struct Unread;
    impl http_body::Body for Unread {
        type Data = bytes::Bytes;
        type Error = std::convert::Infallible;
        fn poll_frame(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
            panic!("unsupported method read its request body")
        }
    }
    for path in [CLIENT_STREAM_RPC, BIDI_RPC] {
        for content in ["application/proto", "application/grpc-web+proto"] {
            let request = http::Request::builder()
                .uri(path)
                .header("content-type", content)
                .body(Unread)
                .unwrap();
            let response = mux.handle(request).await.unwrap();
            let status = response.status();
            let wire = collect(response.into_body()).await;
            if content == "application/proto" {
                assert_eq!(status, 500);
                assert!(std::str::from_utf8(&wire).unwrap().contains("drpcerr(12)"));
            } else {
                assert_eq!(status, 200);
                assert_eq!(wire[0], 128);
                assert!(wire[5..].starts_with(b"grpc-status: 12\r\n"));
            }
        }
    }
}

#[derive(Debug, serde::Deserialize)]
struct Vector {
    content_type: String,
    path: String,
    input: String,
    status: u16,
    output_type: String,
    body: String,
}
// JSON formatting is not a wire guarantee: Go protojson may vary whitespace.
// Preserve frame flags/order and trailer bytes while normalizing JSON payloads.
fn normalize(input: &[u8], protocol: Protocol) -> Vec<(u8, Vec<u8>)> {
    let normalize_payload = |data: &[u8]| match protocol.encoding() {
        Encoding::Json => {
            serde_json::to_vec(&serde_json::from_slice::<serde_json::Value>(data).unwrap()).unwrap()
        }
        Encoding::Protobuf => data.to_vec(),
    };
    match protocol {
        Protocol::Twirp(_) => vec![(0, normalize_payload(input))],
        Protocol::GrpcWeb { text, .. } => {
            let mut binary = Vec::new();
            if text {
                use base64::Engine;
                for quartet in input.chunks(4) {
                    binary.extend(
                        base64::engine::general_purpose::STANDARD
                            .decode(quartet)
                            .unwrap(),
                    );
                }
            } else {
                binary.extend_from_slice(input);
            }
            let mut result = Vec::new();
            let mut remaining = binary.as_slice();
            while !remaining.is_empty() {
                let frame = drpc_http::grpc_web::decode(remaining, 4 * 1024 * 1024)
                    .unwrap()
                    .unwrap();
                result.push((
                    frame.flags,
                    if frame.flags == 0 {
                        normalize_payload(frame.payload)
                    } else {
                        frame.payload.to_vec()
                    },
                ));
                remaining = &remaining[frame.consumed..];
            }
            result
        }
    }
}
fn typed_cases(data: &str) -> Vec<Vector> {
    let cases: Vec<Vector> = data
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut inputs = std::collections::BTreeMap::new();
    for case in &cases {
        let protocol = Protocol::from_content_type(case.content_type.as_bytes());
        let distinct = inputs
            .entry((case.content_type.as_str(), case.path.as_str()))
            .or_insert_with(std::collections::BTreeSet::new);
        assert!(
            distinct.insert(normalize(&unhex(&case.input), protocol)),
            "duplicate {case:?}"
        );
    }
    assert_eq!(inputs.len(), CONTENT_TYPES.len() * 2);
    for content_type in CONTENT_TYPES {
        for path in [UNARY_RPC, SERVER_STREAM_RPC] {
            assert_eq!(inputs[&(content_type, path)].len(), 3);
        }
    }
    cases
}

fn assert_typed_output(v: &Vector, actual: &[u8]) {
    let expected = unhex(&v.body);
    if v.status != 200 {
        assert_eq!(actual, expected, "{v:?}");
    } else {
        let protocol = Protocol::from_content_type(v.content_type.as_bytes());
        assert_eq!(
            normalize(actual, protocol),
            normalize(&expected, protocol),
            "{v:?}"
        );
    }
}

#[tokio::test]
async fn generated_http_matches_pinned_go_typed_service() {
    let cases = typed_cases(include_str!("../vectors/http-typed.jsonl"));
    if let Some(binary) = support::oracle::oracle() {
        let output = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            tokio::process::Command::new(binary)
                .arg("http-typed")
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("Go http-typed timed out")
        .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let live = typed_cases(std::str::from_utf8(&output.stdout).unwrap());
        for (v, go) in cases.iter().zip(live) {
            assert_eq!(go.content_type, v.content_type);
            assert_eq!(go.path, v.path);
            assert_eq!(go.status, v.status);
            assert_eq!(go.output_type, v.output_type);
            let protocol = Protocol::from_content_type(v.content_type.as_bytes());
            assert_eq!(
                normalize(&unhex(&go.input), protocol),
                normalize(&unhex(&v.input), protocol)
            );
            assert_typed_output(v, &unhex(&go.body));
        }
    }
    let mut mux = Mux::new();
    register_http::<_, SerdeJson>(&mut mux, Arc::new(Service)).unwrap();
    for v in cases {
        let request = http::Request::builder()
            .uri(&v.path)
            .header("content-type", &v.content_type)
            .body(Input(Some(unhex(&v.input).into())))
            .unwrap();
        let response = mux.handle(request).await.unwrap();
        assert_eq!(response.status(), v.status, "{v:?}");
        assert_eq!(response.headers()["content-type"], v.output_type, "{v:?}");
        let actual = collect(response.into_body()).await;
        assert_typed_output(&v, &actual);
    }
}

#[tokio::test]
async fn twirp_can_retry_a_smaller_response_after_size_rejection() {
    struct Fallback;
    impl Echo for Fallback {
        async fn server_stream(
            &self,
            _: drpc::Ctx,
            _: Payload,
            mut out: ServerStreamServerSend,
        ) -> Result<(), drpc::Status> {
            for size in [64, drpc_http::grpc_web::MAX_MESSAGE_SIZE] {
                let error = out
                    .send(&Payload {
                        body: vec![0; size],
                    })
                    .await
                    .unwrap_err();
                assert_eq!(error.message, "response message too large");
            }
            out.send(&Payload { body: vec![1] }).await?;
            let error = out.send(&Payload { body: vec![0; 64] }).await.unwrap_err();
            assert_eq!(error.message, "EOF");
            Ok(())
        }
    }
    let mut options = drpc_http::service::Options::default();
    options.response_bytes = 24;
    let mut mux = Mux::with_options(options).unwrap();
    register_http::<_, SerdeJson>(&mut mux, Arc::new(Fallback)).unwrap();
    for (content, body) in [("application/proto", ""), ("application/json", "{}")] {
        let request = http::Request::builder()
            .uri(SERVER_STREAM_RPC)
            .header("content-type", content)
            .body(body.to_owned())
            .unwrap();
        let response = mux.handle(request).await.unwrap();
        assert_eq!(response.status(), 200);
        let wire = collect(response.into_body()).await;
        let payload = if content == "application/json" {
            SerdeJson::decode(&wire).unwrap()
        } else {
            Payload::decode(wire.as_slice()).unwrap()
        };
        assert_eq!(payload.body, [1]);
    }
}
