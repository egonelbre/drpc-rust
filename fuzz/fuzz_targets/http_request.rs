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
        Limits {
            message: 4096,
            text: 16384,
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
        })
    });
});
