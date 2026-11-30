use bytes::{Buf, Bytes};
use std::{
    pin::Pin,
    task::{Context, Poll},
};

pub struct Input(pub Option<Bytes>);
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
pub async fn collect<B: http_body::Body + Unpin>(mut body: B) -> Vec<u8>
where
    B::Error: std::fmt::Debug,
{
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
    output
}
