//! HTTP service routing and response handling.

use bytes::{Buf, Bytes};
use drpc_http::{
    grpc_web::Frame as WireFrame,
    protocol::Encoding,
    service::{Mux, Options, RpcError},
};
use http::{Request, header::CONTENT_TYPE};
use http_body::{Body as _, Frame};
use std::{
    collections::VecDeque,
    pin::Pin,
    task::{Context, Poll},
};

struct Input(VecDeque<Result<Frame<Bytes>, std::io::Error>>);
impl Input {
    fn bytes(bytes: impl Into<Bytes>) -> Self {
        Self(VecDeque::from([Ok(Frame::data(bytes.into()))]))
    }
}
impl http_body::Body for Input {
    type Data = Bytes;
    type Error = std::io::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        Poll::Ready(self.0.pop_front())
    }
}
async fn collect(mut body: drpc_http::body::Body) -> Vec<u8> {
    let expected = body.size_hint().exact().unwrap();
    let mut output = Vec::new();
    while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
        let mut data = frame.unwrap().into_data().unwrap();
        while data.has_remaining() {
            output.extend_from_slice(data.chunk());
            let len = data.chunk().len();
            data.advance(len);
        }
    }
    assert_eq!(output.len() as u64, expected);
    assert!(body.is_end_stream());
    assert_eq!(body.size_hint().exact(), Some(0));
    output
}

#[tokio::test]
async fn unary_dispatch_preserves_encoding_paths_metadata_and_binary_buffers() {
    let mut mux = Mux::new();
    mux.register("/echo", |ctx, encoding, input| async move {
        assert_eq!(ctx.metadata[b"key+".as_slice()], b"value=last".as_slice());
        assert_eq!(encoding, Encoding::Protobuf);
        Ok(input)
    })
    .unwrap();
    let mut request = Request::builder()
        .uri("/%65cho?ignored=yes")
        .method("GET")
        .header("X-Drpc-Metadata", "key+=first")
        .header("X-Drpc-Metadata", "key+=value%3Dlast")
        .body(Input::bytes(Bytes::from_static(b"message")))
        .unwrap();
    request
        .headers_mut()
        .insert(CONTENT_TYPE, "application/unknown".parse().unwrap());
    let response = mux.handle(request).await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/proto");
    assert_eq!(collect(response.into_body()).await, b"message");
    assert!(
        mux.register("/echo", |_, _, _| async { Ok(Bytes::new()) })
            .is_err()
    );
    let request = Request::builder()
        .uri("/%zz")
        .body(Input::bytes(Bytes::new()))
        .unwrap();
    let response = mux.handle(request).await.unwrap();
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.headers()[CONTENT_TYPE],
        "text/plain; charset=utf-8"
    );
    assert_eq!(collect(response.into_body()).await, b"400 Bad Request");
}

#[tokio::test]
async fn grpc_success_has_inline_header_and_shared_payload_plus_trailer() {
    static RESPONSE: &[u8] = b"response";
    let mut mux = Mux::new();
    mux.register("/echo", |_, _, _| async {
        Ok(Bytes::from_static(RESPONSE))
    })
    .unwrap();
    let mut wire = Vec::new();
    WireFrame::message(b"request")
        .unwrap()
        .write_to(&mut wire, false)
        .unwrap();
    let response = mux
        .handle(
            Request::builder()
                .uri("/echo")
                .header(CONTENT_TYPE, "application/grpc-web+proto")
                .body(Input::bytes(wire))
                .unwrap(),
        )
        .await
        .unwrap();
    let mut body = response.into_body();
    let mut data = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    let mut slices = [std::io::IoSlice::new(&[]); 2];
    assert_eq!(data.chunks_vectored(&mut slices), 2);
    assert_eq!(&*slices[0], &[0, 0, 0, 0, 8]);
    assert_eq!(slices[1].as_ptr(), RESPONSE.as_ptr());
    data.advance(6);
    assert_eq!(data.chunk(), b"esponse");
    let trailer = collect(body).await;
    assert_eq!(&trailer[..5], &[128, 0, 0, 0, 16]);
    assert_eq!(&trailer[5..], b"grpc-status: 0\r\n");
}

#[tokio::test]
async fn named_errors_and_response_limits_produce_protocol_errors() {
    let mut mux = Mux::with_options({
        let mut options = Options::default();
        options.response_bytes = 2;
        options.error_bytes = 256;
        options
    })
    .unwrap();
    mux.register("/error", |_, _, _| async {
        {
            let mut error = RpcError::new(7, Bytes::from_static(b"denied"));
            error.twirp_code = Some(Bytes::from_static(b"permission_denied"));
            Err(error)
        }
    })
    .unwrap();
    mux.register("/large", |_, _, _| async {
        Ok(Bytes::from_static(b"large"))
    })
    .unwrap();
    mux.register("/large-error", |_, _, _| async {
        Err(RpcError::new(0, vec![0; 512]))
    })
    .unwrap();
    mux.register("/large-named", |_, _, _| async {
        {
            let mut error = RpcError::new(5, vec![0; 512]);
            error.twirp_code = Some(Bytes::from_static(b"not_found"));
            Err(error)
        }
    })
    .unwrap();
    for (path, status, needle) in [
        ("/error", 403, "denied"),
        ("/large", 500, "response message too large"),
        ("/large-error", 500, "HTTP error response too large"),
        ("/large-named", 404, "\"not_found\""),
    ] {
        let response = mux
            .handle(
                Request::builder()
                    .uri(path)
                    .body(Input::bytes(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
        let body = collect(response.into_body()).await;
        assert!(std::str::from_utf8(&body).unwrap().contains(needle));
        assert!(body.len() <= 256);
    }
    let response = mux
        .handle(
            Request::builder()
                .uri("/large-named")
                .header(CONTENT_TYPE, "application/grpc-web+proto")
                .body(Input::bytes(Bytes::from_static(&[0; 5])))
                .unwrap(),
        )
        .await
        .unwrap();
    let trailer = collect(response.into_body()).await;
    assert_eq!(
        &trailer[5..],
        b"grpc-status: 5\r\ngrpc-code: not_found\r\ngrpc-message: HTTP error response too large\r\n"
    );
    assert!(
        Mux::with_options({
            let mut options = Options::default();
            options.error_bytes = 255;
            options
        })
        .is_err()
    );
}

#[tokio::test]
async fn metadata_failure_policy_and_body_errors_are_bounded() {
    let mut mux = Mux::with_options({
        let mut options = Options::default();
        options.metadata_entries = 2;
        options.metadata_bytes = 32;
        options
    })
    .unwrap();
    mux.register("/meta", |ctx, _, _| async move {
        assert!(ctx.metadata.is_empty());
        Ok(Bytes::new())
    })
    .unwrap();
    let request = Request::builder()
        .uri("/meta")
        .header("x-drpc-metadata", "valid=value")
        .header("x-drpc-metadata", "bad=%GG")
        .body(Input::bytes(Bytes::new()))
        .unwrap();
    assert_eq!(mux.handle(request).await.unwrap().status(), 200);
    let request = Request::builder()
        .uri("/meta")
        .header("x-drpc-metadata", "one")
        .header("x-drpc-metadata", "two")
        .header("x-drpc-metadata", "three")
        .body(Input::bytes(Bytes::new()))
        .unwrap();
    assert_eq!(mux.handle(request).await.unwrap().status(), 500);
    let body = Input(VecDeque::from([
        Ok(Frame::trailers(http::HeaderMap::new())),
        Ok(Frame::data(Bytes::new())),
        Err(std::io::ErrorKind::ConnectionReset.into()),
    ]));
    let response = mux
        .handle(Request::builder().uri("/meta").body(body).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), 500);
    assert!(
        std::str::from_utf8(&collect(response.into_body()).await)
            .unwrap()
            .contains("invalid HTTP request body")
    );
}

#[tokio::test]
async fn dropping_handler_future_cancels_context_and_drops_owned_work() {
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let mut mux = Mux::new();
    mux.register("/wait", move |ctx, _, _| {
        let sender = sender.clone();
        async move {
            sender.send(ctx.cancellation).await.unwrap();
            std::future::pending().await
        }
    })
    .unwrap();
    let request = Request::builder()
        .uri("/wait")
        .body(Input::bytes(Bytes::new()))
        .unwrap();
    let mut handle = Box::pin(mux.handle(request));
    let cancellation = tokio::select! {
        token = receiver.recv() => token.unwrap(),
        result = &mut handle => panic!("handler unexpectedly completed: {result:?}"),
    };
    drop(handle);
    assert!(cancellation.is_cancelled());
}

#[tokio::test]
async fn context_cancels_on_normal_completion_and_panic_without_poisoning_mux() {
    let (sender, mut receiver) = tokio::sync::mpsc::channel(2);
    let mut mux = Mux::new();
    for path in ["/ok", "/panic"] {
        let sender = sender.clone();
        mux.register(path, move |ctx, _, _| {
            let sender = sender.clone();
            async move {
                sender.send(ctx.cancellation).await.unwrap();
                assert_ne!(path, "/panic", "handler panic for lifecycle test");
                Ok(Bytes::new())
            }
        })
        .unwrap();
    }
    let mux = std::sync::Arc::new(mux);
    for path in ["/ok", "/panic", "/ok"] {
        let mux = mux.clone();
        let task = tokio::spawn(async move {
            mux.handle(
                Request::builder()
                    .uri(path)
                    .body(Input::bytes(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap()
        });
        let cancellation = receiver.recv().await.unwrap();
        let result = task.await;
        if path == "/panic" {
            assert!(result.unwrap_err().is_panic());
        } else {
            assert_eq!(result.unwrap().status(), 200);
        }
        assert!(cancellation.is_cancelled());
    }
}
