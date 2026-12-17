//! Keep this allocation check in its own test process.
mod support;
use drpc_conformance::http_generated::matrix::{Payload, echo_drpc::*};
use drpc_http::{
    encoding::SerdeJson,
    grpc_web::MAX_MESSAGE_SIZE,
    service::{Mux, Options},
};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{alloc::System, sync::Arc};
use support::http::{Input, collect};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

struct Oversized(usize);
impl Oversized {
    fn payload(&self) -> Payload {
        Payload {
            body: vec![0; self.0],
        }
    }
}
impl Echo for Oversized {
    async fn unary(&self, _: drpc::Ctx, _: Payload) -> Result<Payload, drpc::Status> {
        Ok(self.payload())
    }
    async fn server_stream(
        &self,
        _: drpc::Ctx,
        _: Payload,
        mut output: ServerStreamServerSend,
    ) -> Result<(), drpc::Status> {
        output.send(&self.payload()).await
    }
}

#[tokio::test]
async fn response_limits_reject_before_allocating_an_encoded_copy() {
    // Measure both encodings in one test so allocator counts stay isolated.
    let mut options = Options::default();
    options.response_bytes = 24;
    let mut mux = Mux::with_options(options).unwrap();
    mux.register_with_limit("/json", |_, _, _, limit| async move {
        use drpc_http::encoding::JsonCodec;
        let message = "x".repeat(1 << 20);
        let region = Region::new(GLOBAL);
        let result = SerdeJson::encode_with_limit(&message, limit);
        assert!(region.change().bytes_allocated < message.len());
        result
    })
    .unwrap();
    let request = http::Request::builder()
        .uri("/json")
        .header("content-type", "application/json")
        .body("{}".to_owned())
        .unwrap();
    let response = mux.handle(request).await.unwrap();
    let error: serde_json::Value =
        serde_json::from_slice(&collect(response.into_body()).await).unwrap();
    assert_eq!(error["msg"], "response message too large");

    // pbjson creates a base64 string for the bytes field even in the
    // counting pass. Allow that temporary but no second encoded copy.
    let size = 1 << 20;
    register_http::<_, SerdeJson>(&mut mux, Arc::new(Oversized(size))).unwrap();
    for path in [UNARY_RPC, SERVER_STREAM_RPC] {
        let request = http::Request::builder()
            .uri(path)
            .header("content-type", "application/json")
            .body("{}".to_owned())
            .unwrap();
        let region = Region::new(GLOBAL);
        let response = mux.handle(request).await.unwrap();
        let data = collect(response.into_body()).await;
        assert!(region.change().bytes_allocated < 3 * size);
        let error: serde_json::Value = serde_json::from_slice(&data).unwrap();
        assert_eq!(error["msg"], "response message too large");
    }

    for (twirp, limit, size, expected) in [
        (
            false,
            MAX_MESSAGE_SIZE,
            MAX_MESSAGE_SIZE,
            "message too large",
        ),
        // One tag byte and four length bytes make this exactly 4 MiB.
        (
            false,
            MAX_MESSAGE_SIZE,
            MAX_MESSAGE_SIZE - 5,
            "message too large",
        ),
        (
            true,
            MAX_MESSAGE_SIZE,
            MAX_MESSAGE_SIZE,
            "response message too large",
        ),
        (false, 1024, MAX_MESSAGE_SIZE, "response message too large"),
        (
            true,
            1024,
            MAX_MESSAGE_SIZE / 2,
            "response message too large",
        ),
    ] {
        let mut options = Options::default();
        options.response_bytes = limit;
        let mut mux = Mux::with_options(options).unwrap();
        register_http::<_, SerdeJson>(&mut mux, Arc::new(Oversized(size))).unwrap();
        for path in [UNARY_RPC, SERVER_STREAM_RPC] {
            let (content, body) = if twirp {
                ("application/proto", vec![])
            } else {
                ("application/grpc-web+proto", vec![0; 5])
            };
            let request = http::Request::builder()
                .uri(path)
                .header("content-type", content)
                .body(Input(Some(body.into())))
                .unwrap();
            let region = Region::new(GLOBAL);
            let response = mux.handle(request).await.unwrap();
            let data = collect(response.into_body()).await;
            // The handler creates one payload. Serializing it would allocate a second.
            assert!(
                region.change().bytes_allocated < 2 * size,
                "{path} {content} encoded an oversized response"
            );
            if twirp {
                let error: serde_json::Value = serde_json::from_slice(&data).unwrap();
                assert_eq!(error["msg"], expected);
            } else {
                assert_eq!(data[0], 128);
                assert_eq!(
                    &data[5..],
                    format!("grpc-status: 2\r\ngrpc-code: unknown\r\ngrpc-message: {expected}\r\n")
                        .as_bytes()
                );
            }
        }
    }
}
