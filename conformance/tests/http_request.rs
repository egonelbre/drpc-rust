mod support;
use drpc_http::{
    protocol::Protocol,
    request::{Limits, RequestReader},
};
use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use support::oracle::check_oracle;
use tokio::io::{AsyncRead, ReadBuf};

#[derive(Debug, serde::Deserialize)]
struct Vector {
    content_type: String,
    input: String,
    chunk: usize,
    error: bool,
    message: String,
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
struct Chunk<'a> {
    bytes: &'a [u8],
    chunk: usize,
}
impl AsyncRead for Chunk<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let n = self.bytes.len().min(self.chunk).min(out.remaining());
        out.put_slice(&self.bytes[..n]);
        self.bytes = &self.bytes[n..];
        Poll::Ready(Ok(()))
    }
}
#[tokio::test]
async fn http_request_matches_pinned_go() {
    check_oracle(
        "http-request",
        include_bytes!("../vectors/http-request.jsonl"),
    )
    .await;

    let mut count = 0;
    for line in include_str!("../vectors/http-request.jsonl").lines() {
        let vector: Vector = serde_json::from_str(line).unwrap();
        let input = unhex(&vector.input);
        let transport = Chunk {
            bytes: &input,
            chunk: vector.chunk,
        };
        let mut reader = RequestReader::new(
            transport,
            Protocol::from_content_type(vector.content_type.as_bytes()),
            Limits::default(),
        );
        let result = tokio::time::timeout(Duration::from_secs(1), reader.read())
            .await
            .unwrap();
        assert_eq!(result.is_err(), vector.error, "{vector:?}");
        if let Ok(message) = result {
            assert_eq!(message.unwrap(), unhex(&vector.message), "{vector:?}");
        }
        count += 1;
    }
    assert_eq!(count, 265);
}
