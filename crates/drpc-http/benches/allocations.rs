//! Allocation counts for HTTP metadata encoding.

use drpc_http::metadata;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{alloc::System, hint::black_box};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

fn main() {
    #[cfg(feature = "json")]
    json();
    framing();
    statuses();
    requests();
    fragmented_requests();
    response_bodies();
    streaming_bodies();
    let mut output = Vec::with_capacity(128);
    let region = Region::new(GLOBAL);
    for _ in 0..10_000 {
        output.clear();
        metadata::encode_entry(
            black_box(b"key +"),
            black_box(b"value=%\x00\xff"),
            &mut output,
        );
        black_box(metadata::decode_entry(black_box(b"plain+=value+=tail")).unwrap());
    }
    let stats = region.change();
    assert_eq!(stats.allocations, 0);
    assert_eq!(stats.reallocations, 0);
    println!("HTTP metadata: 10,000 reused writes and plain-field reads allocate nothing");
    let entries = [
        bytes::Bytes::from_static(b"good=value"),
        bytes::Bytes::from_static(b"bad=%"),
    ];
    let region = Region::new(GLOBAL);
    assert!(metadata::decode(&entries, 100, 2).is_err());
    assert_eq!(region.change().allocations, 0);
}

fn framing() {
    use drpc_http::grpc_web::{self, Frame};
    let payload = [b'x'; 2048];
    let mut output = Vec::with_capacity(4096);
    let region = Region::new(GLOBAL);
    for _ in 0..10_000 {
        let frame = Frame::message(black_box(&payload)).unwrap();
        output.clear();
        frame.write_to(&mut output, false).unwrap();
        black_box(grpc_web::decode(&output, 4096).unwrap().unwrap());
        output.clear();
        frame.write_to(&mut output, true).unwrap();
    }
    let stats = region.change();
    assert_eq!(stats.allocations, 0);
    assert_eq!(stats.reallocations, 0);
    println!("HTTP framing: 10,000 binary/text writes and binary reads allocate nothing");
}

fn statuses() {
    use drpc_http::status::{self, Failure};
    let failure = Failure {
        code: u64::MAX,
        twirp_code: Some(b"not_found"),
        message: b"binary\xff\r\nerror",
    };
    let mut output = Vec::with_capacity(1024);
    let region = Region::new(GLOBAL);
    for _ in 0..10_000 {
        output.clear();
        status::twirp(black_box(failure), &mut output, 1024).unwrap();
        output.clear();
        status::grpc_trailer(Some(black_box(failure)), &mut output, 1024).unwrap();
        assert!(status::twirp(failure, &mut output, 1).is_err());
        assert!(status::grpc_trailer(Some(failure), &mut output, 1).is_err());
    }
    let stats = region.change();
    assert_eq!(stats.allocations, 0);
    assert_eq!(stats.reallocations, 0);
    println!("HTTP status: 10,000 reused errors/trailers and limit rejections allocate nothing");
}

fn requests() {
    use drpc_http::{
        protocol::{Encoding, Protocol},
        request::{Limits, RequestReader},
    };
    tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
        for _ in 0..1000 {
            let mut reader = RequestReader::new(b"AAAAAAA=".as_slice(), Protocol::GrpcWeb { encoding: Encoding::Protobuf, text: true }, Limits::default());
            assert!(reader.read().await.unwrap().unwrap().is_empty());
        }
        let region = Region::new(GLOBAL);
        for _ in 0..10_000 {
            for (text, input) in [(false, b"\0\0\0\0\0".as_slice()), (true, b"AAAAAAA=".as_slice())] {
                let mut reader = RequestReader::new(input, Protocol::GrpcWeb { encoding: Encoding::Protobuf, text }, Limits::default());
                assert!(reader.read().await.unwrap().unwrap().is_empty());
            }
        }
        assert_eq!(region.change().allocations, 0);
        let region = Region::new(GLOBAL);
        for _ in 0..10_000 {
            for (text, input) in [(false, b"\0\0\0\0\x01x".as_slice()), (true, b"AAAAAAF4".as_slice())] {
                let mut reader = RequestReader::new(input, Protocol::GrpcWeb { encoding: Encoding::Protobuf, text }, Limits::default());
                assert_eq!(reader.read().await.unwrap().unwrap(), b"x".as_slice());
            }
        }
        let stats = region.change();
        assert_eq!(stats.allocations, 20_000);
        assert_eq!(stats.reallocations, 0);
        let (mut sender, input) = tokio::io::duplex(64);
        tokio::io::AsyncWriteExt::write_all(&mut sender, &[0, 0, 0x3f, 0xff, 0xff]).await.unwrap();
        let mut reader = RequestReader::new(input, Protocol::GrpcWeb { encoding: Encoding::Protobuf, text: false }, Limits::default());
        let region = Region::new(GLOBAL);
        let mut read = std::pin::pin!(reader.read());
        assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(read.as_mut().poll(cx).is_pending())).await);
        assert!(region.change().bytes_allocated <= 8192);
        println!("HTTP requests: empty frames allocate nothing; nonempty binary/text frames allocate one payload buffer; a 4 MiB header alone allocates at most 8 KiB");
    });
}

fn fragmented_requests() {
    use drpc_http::{
        grpc_web::Frame,
        protocol::{Encoding, Protocol},
        request::{Limits, RequestReader},
    };
    use std::{
        pin::Pin,
        task::{Context, Poll},
    };
    use tokio::io::{AsyncRead, ReadBuf};

    struct Chunks<'a> {
        input: &'a [u8],
        size: usize,
    }
    impl AsyncRead for Chunks<'_> {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            out: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let this = self.get_mut();
            let n = this.size.min(this.input.len()).min(out.remaining());
            out.put_slice(&this.input[..n]);
            this.input = &this.input[n..];
            Poll::Ready(Ok(()))
        }
    }

    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            for len in [16 * 1024, 64 * 1024] {
                let payload = vec![42; len];
                for text in [false, true] {
                    let mut wire = Vec::new();
                    Frame::message(&payload)
                        .unwrap()
                        .write_to(&mut wire, text)
                        .unwrap();
                    for size in [1, 1024] {
                        let mut reader = RequestReader::new(
                            Chunks { input: &wire, size },
                            Protocol::GrpcWeb {
                                encoding: Encoding::Protobuf,
                                text,
                            },
                            Limits::default(),
                        );
                        let region = Region::new(GLOBAL);
                        let message = reader.read().await.unwrap().unwrap();
                        let stats = region.change();
                        assert_eq!(message, payload);
                        // An 8 KiB initial buffer needs at most three doublings
                        // to reach 64 KiB, independently of input fragmentation.
                        assert!(
                            stats.reallocations <= 3,
                            "len={len} text={text} chunk={size}: {stats:?}"
                        );
                    }
                }
            }
        });
    println!(
        "HTTP fragmented requests: at most three reallocations through 64 KiB, including one-byte binary/text input"
    );
}

fn response_bodies() {
    use bytes::{Buf, Bytes};
    use drpc_http::service::Mux;
    use http_body::Body as _;
    use std::pin::Pin;
    tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
        let mut mux = Mux::new();
        mux.register("/echo", |_, _, _| async { Ok(Bytes::from_static(b"payload")) }).unwrap();
        let mut dispatch_allocations = 0;
        for _ in 0..10_000 {
            let request = http::Request::builder().uri("/echo")
                .header("content-type", "application/grpc-web+proto")
                .body("\0\0\0\0\0".to_owned()).unwrap();
            let dispatch = Region::new(GLOBAL);
            let response = mux.handle(request).await.unwrap();
            dispatch_allocations += dispatch.change().allocations;
            let mut body = response.into_body();
            let region = Region::new(GLOBAL);
            while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
                let mut data = frame.unwrap().into_data().unwrap();
                while data.has_remaining() { black_box(data.chunk()); let n = data.chunk().len(); data.advance(n); }
            }
            assert_eq!(region.change().allocations, 0);
            assert_eq!(region.change().reallocations, 0);
        }
        assert!(dispatch_allocations <= 60_000);
        println!("HTTP dispatch: {dispatch_allocations} allocations for 10,000 raw unary calls; binary body emission allocates nothing");
    });
}

fn streaming_bodies() {
    use bytes::{Buf, Bytes};
    use drpc_http::service::Mux;
    use http_body::Body as _;
    use std::pin::Pin;
    tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
        let mut mux = Mux::new();
        mux.register_stream("/stream", |_, _, _, mut sender| async move {
            for _ in 0..1024 { sender.send(Bytes::from_static(b"payload")).await?; }
            Ok(())
        }).unwrap();
        for warmup in [true, false] {
            let request = http::Request::builder().uri("/stream")
                .header("content-type", "application/grpc-web+proto")
                .body("\0\0\0\0\0".to_owned()).unwrap();
            let mut body = mux.handle(request).await.unwrap().into_body();
            let region = Region::new(GLOBAL);
            let mut frames = 0;
            while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
                let mut data = frame.unwrap().into_data().unwrap();
                while data.has_remaining() { black_box(data.chunk()); let n = data.chunk().len(); data.advance(n); }
                frames += 1;
            }
            assert_eq!(frames, 1025);
            if !warmup { assert!(region.change().allocations <= 4); println!("HTTP streaming: {} allocations while emitting 1,024 static messages and trailer", region.change().allocations); }
        }
    });
}

#[cfg(feature = "json")]
fn json() {
    use drpc_http::encoding::{JsonCodec, SerdeJson};
    let input = "a moderately long JSON string with Unicode é and escaping \"".to_owned();
    let region = Region::new(GLOBAL);
    for _ in 0..10_000 {
        black_box(SerdeJson::encode(black_box(&input)).unwrap());
    }
    let stats = region.change();
    assert_eq!(stats.allocations, 10_000);
    assert_eq!(stats.reallocations, 0);
    println!("HTTP JSON: one output allocation per string encoding, no reallocations");
}
