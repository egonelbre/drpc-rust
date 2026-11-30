#![no_main]
use drpc_http::{
    grpc_web::{self, Frame},
    protocol::{Encoding, Protocol},
    request::{Limits, RequestReader},
};
use libfuzzer_sys::fuzz_target;
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, ReadBuf};
thread_local! {
    static RUNTIME: tokio::runtime::Runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
}
struct Chunk<'a> {
    input: &'a [u8],
    size: usize,
    pending: bool,
}
impl AsyncRead for Chunk<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.pending {
            self.pending = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.pending = true;
        let n = self.size.min(self.input.len()).min(out.remaining());
        out.put_slice(&self.input[..n]);
        self.input = &self.input[n..];
        Poll::Ready(Ok(()))
    }
}
async fn read(
    input: &[u8],
    protocol: Protocol,
    chunk: usize,
) -> std::io::Result<Option<bytes::Bytes>> {
    let mut reader = RequestReader::new(
        Chunk {
            input,
            size: chunk,
            pending: false,
        },
        protocol,
        {
            let mut options = Limits::default();
            options.message = 4096;
            options.text = 16384;
            options
        },
    );
    // Poll once, then abandon any pending read and resume from the owned state.
    let first = std::future::poll_fn(|cx| {
        use std::future::Future as _;
        let mut future = std::pin::pin!(reader.read());
        Poll::Ready(match future.as_mut().poll(cx) {
            Poll::Ready(result) => Some(result),
            Poll::Pending => None,
        })
    })
    .await;
    let result = match first {
        Some(result) => result,
        None => reader.read().await,
    };
    if result.is_ok() {
        assert!(reader.read().await.unwrap().is_none());
    } else {
        assert_eq!(
            reader.read().await.unwrap_err().kind(),
            result.as_ref().unwrap_err().kind()
        );
    }
    result
}
fuzz_target!(|data: &[u8]| {
    if data.len() > 4096 {
        return;
    }
    RUNTIME.with(|runtime| {
        runtime.block_on(async {
            check_service(data).await;
            let chunk = data.first().map_or(1, |byte| usize::from(*byte) % 31 + 1);
            let twirp = Protocol::Twirp(Encoding::Protobuf);
            assert_eq!(read(data, twirp, chunk).await.unwrap().unwrap(), data);
            let binary = Protocol::GrpcWeb {
                encoding: Encoding::Protobuf,
                text: false,
            };
            let result = read(data, binary, chunk).await;
            match grpc_web::decode(data, 4096) {
                Ok(Some(frame)) => assert_eq!(result.unwrap().unwrap(), frame.payload),
                _ => assert!(result.is_err()),
            }
            let text = Protocol::GrpcWeb {
                encoding: Encoding::Protobuf,
                text: true,
            };
            let _ = read(data, text, chunk).await;
            let mut encoded = Vec::new();
            Frame::message(data)
                .unwrap()
                .write_to(&mut encoded, true)
                .unwrap();
            assert_eq!(read(&encoded, text, chunk).await.unwrap().unwrap(), data);
            // grpc-web-text can concatenate independently padded segments.
            use base64::{Engine as _, engine::general_purpose::STANDARD};
            let frame = Frame::message(data).unwrap();
            let mut segments = STANDARD.encode(frame.header());
            STANDARD.encode_string(data, &mut segments);
            assert_eq!(
                read(segments.as_bytes(), text, chunk)
                    .await
                    .unwrap()
                    .unwrap(),
                data
            );
        })
    });
});

async fn check_service(data: &[u8]) {
    use bytes::Buf as _;
    use drpc_http::service::{Mux, Options};
    use http_body::Body as _;
    struct Input(Option<bytes::Bytes>);
    impl http_body::Body for Input {
        type Data = bytes::Bytes;
        type Error = std::convert::Infallible;
        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
            Poll::Ready(self.0.take().map(|data| Ok(http_body::Frame::data(data))))
        }
    }
    let mut mux = Mux::with_options({
        let mut options = Options::default();
        options.metadata_bytes = 256;
        options.response_bytes = 4096;
        options.error_bytes = 256;
        options
    })
    .unwrap();
    let token = std::sync::Arc::new(std::sync::Mutex::new(None));
    let witness = token.clone();
    mux.register_stream("/echo", move |ctx, _, input, mut sender| {
        *witness.lock().unwrap() = Some(ctx.cancellation);
        async move {
            for _ in 0..input.first().map_or(0, |byte| byte % 4) {
                sender.send(input.clone()).await?;
            }
            if input.first().is_some_and(|byte| byte & 4 != 0) {
                return Err(drpc_http::service::RpcError::new(7, "failure"));
            }
            Ok(())
        }
    })
    .unwrap();
    let mut request = http::Request::builder().uri("/echo");
    let ct = match data.first().map_or(0, |b| b % 3) {
        0 => "application/proto",
        1 => "application/grpc-web+proto",
        _ => "application/grpc-web-text+proto",
    };
    request = request.header("content-type", ct);
    if data.first().is_some_and(|byte| byte & 8 != 0)
        && let Ok(header) = http::HeaderValue::from_bytes(data)
    {
        request = request.header("x-drpc-metadata", header);
    }
    let mut wire = Vec::new();
    if ct.contains("grpc-web") {
        Frame::message(data)
            .unwrap()
            .write_to(&mut wire, ct.contains("-text"))
            .unwrap();
    } else {
        wire.extend_from_slice(data);
    }
    let response = mux
        .handle(request.body(Input(Some(wire.into()))).unwrap())
        .await
        .unwrap();
    let mut body = response.into_body();
    let size = body.size_hint().exact();
    assert!(size.is_none_or(|size| size <= 32768));
    let mut received = 0;
    let mut frames = 0;
    let stop = data.first().map_or(0, |byte| usize::from(byte >> 4) % 5);
    while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
        let mut data = frame.unwrap().into_data().unwrap();
        frames += 1;
        while data.has_remaining() {
            let n = data.chunk().len();
            assert!(n > 0);
            received += n;
            data.advance(n);
        }
        if stop != 0 && frames == stop {
            drop(body);
            if let Some(token) = token.lock().unwrap().as_ref() {
                assert!(token.is_cancelled());
            }
            return;
        }
    }
    assert!(received <= 32768);
    if let Some(size) = size {
        assert_eq!(received as u64, size);
    }
    assert!(body.is_end_stream());
    drop(body);
    if let Some(token) = token.lock().unwrap().as_ref() {
        assert!(token.is_cancelled());
    }
}
