//! Request framing, truncation and size limits.

use drpc_http::{
    grpc_web::Frame,
    protocol::{Encoding, Protocol},
    request::{Limits, RequestReader},
};
use std::{io, time::Duration};
use tokio::io::AsyncWriteExt as _;
fn grpc(text: bool) -> Protocol {
    Protocol::GrpcWeb {
        encoding: Encoding::Protobuf,
        text,
    }
}

#[tokio::test]
async fn partial_header_payload_and_text_quartets_survive_cancellation() {
    for text in [false, true] {
        let mut wire = Vec::new();
        Frame::message(b"payload")
            .unwrap()
            .write_to(&mut wire, text)
            .unwrap();
        for split in 1..wire.len() {
            let (mut sender, input) = tokio::io::duplex(64);
            let mut reader = RequestReader::new(input, grpc(text), Limits::default());
            sender.write_all(&wire[..split]).await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(1), reader.read())
                    .await
                    .is_err()
            );
            sender.write_all(&wire[split..]).await.unwrap();
            assert_eq!(reader.read().await.unwrap().unwrap(), b"payload".as_slice());
            assert!(reader.read().await.unwrap().is_none());
        }
    }
}

#[tokio::test]
async fn text_accepts_separately_padded_header_and_payload() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    for payload in [b"payload".as_slice(), b"x", b"longer padded payload"] {
        let frame = Frame::message(payload).unwrap();
        let wire = format!(
            "{}{}",
            STANDARD.encode(frame.header()),
            STANDARD.encode(payload)
        );
        for split in 1..wire.len() {
            let (mut sender, input) = tokio::io::duplex(128);
            let mut reader = RequestReader::new(input, grpc(true), Limits::default());
            sender.write_all(&wire.as_bytes()[..split]).await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(1), reader.read())
                    .await
                    .is_err()
            );
            sender.write_all(&wire.as_bytes()[split..]).await.unwrap();
            assert_eq!(reader.read().await.unwrap().unwrap(), payload);
        }
    }
}

#[tokio::test]
async fn padding_inside_payload_is_independent_of_transport_chunking() {
    // Padded segments encode [header], "a", "bcdef". Go accepts one-byte
    // chunks but rejects the same data in a single large decoder batch.
    let wire = b"AAAAAAY=YQ==YmNkZWY=";
    for capacity in [1, wire.len()] {
        let (mut sender, input) = tokio::io::duplex(capacity);
        let mut reader = RequestReader::new(input, grpc(true), Limits::default());
        let (sent, received) = tokio::join!(sender.write_all(wire), reader.read());
        sent.unwrap();
        assert_eq!(received.unwrap().unwrap(), b"abcdef".as_slice());
    }
}

#[tokio::test]
async fn twirp_waits_for_eof_and_rejects_oversize_instead_of_truncating() {
    let (mut sender, input) = tokio::io::duplex(64);
    let mut reader = RequestReader::new(input, Protocol::Twirp(Encoding::Json), {
        let mut options = Limits::default();
        options.message = 3;
        options.text = 0;
        options
    });
    sender.write_all(b"abc").await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(1), reader.read())
            .await
            .is_err()
    );
    sender.shutdown().await.unwrap();
    assert_eq!(reader.read().await.unwrap().unwrap(), b"abc".as_slice());
    for input in [b"abcd".as_slice(), b"abcdefghijklmnopqrstuvwxyz"] {
        let mut reader = RequestReader::new(input, Protocol::Twirp(Encoding::Protobuf), {
            let mut options = Limits::default();
            options.message = 3;
            options.text = 0;
            options
        });
        assert_eq!(
            reader.read().await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            reader.read().await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
    let mut reader = RequestReader::new(b"".as_slice(), Protocol::Twirp(Encoding::Json), {
        let mut options = Limits::default();
        options.message = 0;
        options.text = 0;
        options
    });
    assert!(reader.read().await.unwrap().unwrap().is_empty());
}

#[tokio::test]
async fn framing_caps_truncation_and_base64_validation_are_terminal() {
    for wire in [
        b"".as_slice(),
        &[0, 0, 0, 0],
        &[0, 0, 0, 0, 1],
        &[0, 0, 0, 0, 2, 1],
    ] {
        let mut reader = RequestReader::new(wire, grpc(false), Limits::default());
        assert_eq!(
            reader.read().await.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }
    let mut reader = RequestReader::new(
        [255, 0, 64, 0, 1].as_slice(),
        grpc(false),
        Limits::default(),
    );
    assert_eq!(
        reader.read().await.unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    for wire in [
        b"AAAAAA".as_slice(),
        b"AAAAAA=",
        b"AAAA A==",
        b"\tAAAAAA=",
        b"!!!!AAAA",
        b"AA==",
    ] {
        let mut reader = RequestReader::new(wire, grpc(true), Limits::default());
        assert!(reader.read().await.is_err(), "{wire:?}");
    }
    let mut reader = RequestReader::new(
        b"\r\nAAAA\nAAA=\r\n".as_slice(),
        grpc(true),
        Limits::default(),
    );
    assert!(reader.read().await.unwrap().unwrap().is_empty());
    let mut reader = RequestReader::new(b"\r\n\r\n\r\nAAAAAAA=".as_slice(), grpc(true), {
        let mut options = Limits::default();
        options.message = 0;
        options.text = 5;
        options
    });
    assert_eq!(
        reader.read().await.unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
}

#[tokio::test]
async fn binary_does_not_overread_and_text_accepts_go_padding_bits() {
    let input = b"\x80\0\0\0\x01xtail".as_slice();
    let mut reader = RequestReader::new(input, grpc(false), Limits::default());
    assert_eq!(reader.read().await.unwrap().unwrap(), b"x".as_slice());
    assert_eq!(reader.into_inner(), b"tail");
    // The final sextet's otherwise unused low bits are nonzero.
    let mut reader = RequestReader::new(b"AAAAAAB=".as_slice(), grpc(true), Limits::default());
    assert!(reader.read().await.unwrap().unwrap().is_empty());
}

#[tokio::test]
async fn always_ready_whitespace_yields_and_preserves_partial_input() {
    use std::{
        future::Future as _,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Poll, Wake, Waker},
    };
    struct Counter(AtomicUsize);
    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    let waker = Waker::from(counter.clone());
    let mut cx = Context::from_waker(&waker);
    let mut wire = vec![b'\n'; 4096];
    wire.extend_from_slice(b"AAAAAAF4");
    let mut reader = RequestReader::new(wire.as_slice(), grpc(true), Limits::default());
    {
        let mut future = std::pin::pin!(reader.read());
        assert!(matches!(future.as_mut().poll(&mut cx), Poll::Pending));
    }
    assert!(counter.0.load(Ordering::Relaxed) > 0);
    assert_eq!(reader.read().await.unwrap().unwrap(), b"x".as_slice());
}

#[tokio::test]
async fn text_limit_counts_only_bytes_before_eof() {
    let wire = b"\r\nAAAAAAF4";
    let read = |input: &'static [u8], text| async move {
        let limits = {
            let mut options = Limits::default();
            options.message = 1;
            options.text = text;
            options
        };
        RequestReader::new(input, grpc(true), limits).read().await
    };
    assert_eq!(read(wire, 10).await.unwrap().unwrap(), b"x".as_slice());
    assert_eq!(
        read(wire, 9).await.unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    // Truncation at exactly the limit is an EOF, as in Go, not an overrun.
    assert_eq!(
        read(&wire[..6], 6).await.unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn text_decodes_many_quartets_per_read() {
    use std::{future::Future as _, task::Poll};
    let payload = vec![7; 1 << 20];
    let mut wire = Vec::new();
    Frame::message(&payload)
        .unwrap()
        .write_to(&mut wire, true)
        .unwrap();
    let mut reader = RequestReader::new(wire.as_slice(), grpc(true), Limits::default());
    let mut future = std::pin::pin!(reader.read());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    // Decoding one quartet per read yields thousands of times for 1 MiB.
    let mut yields = 0;
    let message = loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(message) => break message.unwrap().unwrap(),
            Poll::Pending => yields += 1,
        }
    };
    assert_eq!(message, payload);
    assert!(yields < 100, "{yields} yields");

    let wrapped = wire.chunks(75).collect::<Vec<_>>().join(b"\r\n".as_slice());
    let mut reader = RequestReader::new(wrapped.as_slice(), grpc(true), Limits::default());
    let mut future = std::pin::pin!(reader.read());
    let message = loop {
        if let Poll::Ready(message) = future.as_mut().poll(&mut cx) {
            break message.unwrap().unwrap();
        }
    };
    assert_eq!(message, payload);
}
