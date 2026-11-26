use bytes::Bytes;
use criterion::{Criterion, criterion_group, criterion_main};
use drpc::{
    CallOptions, Client, ConnectionOptions, ServerOptions, serve_connection,
    wire::{Frame, Id, Kind, Packet, Writer, append_frame, parse_frame},
};
use drpc_conformance::fixture::raw_router;
use std::hint::black_box;
static PAYLOAD: [u8; 65536] = [42; 65536];

fn packet() -> Packet {
    Packet {
        id: Id {
            stream: 1,
            message: 1,
        },
        kind: Kind::Message,
        control: false,
        data: Bytes::from_static(&PAYLOAD),
    }
}
fn drain(writer: &mut Writer) {
    while !writer.is_empty() {
        let bytes = writer.remaining();
        black_box(bytes);
        let len = bytes.len();
        writer.advance(len).unwrap();
    }
}
fn benchmarks(c: &mut Criterion) {
    let mut writer = Writer::new(4096);
    c.bench_function("writer_prepare_64k", |b| {
        b.iter(|| {
            writer.start(packet()).unwrap();
            drain(&mut writer);
        })
    });
    let mut encoded = Vec::new();
    append_frame(
        &mut encoded,
        Frame {
            id: Id {
                stream: 1,
                message: 1,
            },
            kind: Kind::Message,
            control: false,
            done: true,
            data: &PAYLOAD,
        },
    )
    .unwrap();
    c.bench_function("parse_frame_64k", |b| {
        b.iter(|| black_box(parse_frame(black_box(&encoded), 65536).unwrap()))
    });
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (client, server) = runtime.block_on(async {
        let (a, b) = tokio::io::duplex(8192);
        let server = tokio::spawn(serve_connection(b, raw_router(), ServerOptions::default()));
        (
            Client::attach(a, ConnectionOptions::default()).unwrap(),
            server,
        )
    });
    let input = Bytes::from_static(&PAYLOAD[..1024]);
    assert_eq!(
        runtime
            .block_on(client.unary("/echo", CallOptions::default(), input.clone()))
            .unwrap(),
        input
    );
    c.bench_function("unary_duplex_1k", |b| {
        b.iter(|| {
            runtime
                .block_on(client.unary("/echo", CallOptions::default(), input.clone()))
                .unwrap()
        })
    });
    runtime.block_on(async {
        client.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    });
    let (client, server) = runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (io, _) = listener.accept().await.unwrap();
            io.set_nodelay(true).unwrap();
            serve_connection(io, raw_router(), ServerOptions::default()).await
        });
        let io = tokio::net::TcpStream::connect(address).await.unwrap();
        io.set_nodelay(true).unwrap();
        (
            Client::attach(io, ConnectionOptions::default()).unwrap(),
            server,
        )
    });
    assert_eq!(
        runtime
            .block_on(client.unary("/echo", CallOptions::default(), input.clone()))
            .unwrap(),
        input
    );
    c.bench_function("unary_tcp_1k", |b| {
        b.iter(|| {
            runtime
                .block_on(client.unary("/echo", CallOptions::default(), input.clone()))
                .unwrap()
        })
    });
    runtime.block_on(async {
        client.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    });
}
criterion_group!(benches, benchmarks);
criterion_main!(benches);
