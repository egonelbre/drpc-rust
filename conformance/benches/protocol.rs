//! Wire codec and RPC throughput benchmarks.

use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use drpc::{
    CallOptions, Client, ConnectionOptions, ServerOptions, serve_connection,
    wire::{Frame, Id, Kind, Limits, Packet, Reader, Writer, append_frame, parse_frame},
};
use drpc_conformance::fixture::raw_router;
use std::{
    future::Future,
    hint::black_box,
    time::{Duration, Instant},
};
use tokio::{runtime::Runtime, task::JoinHandle};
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
/// Time a batch of calls inside a spawned task, the way applications drive a
/// client. One `block_on` per call would instead poll Tokio's I/O driver at
/// every handoff back to the caller; on macOS each of those zero-timeout
/// polls costs a context switch and outweighs the RPC itself.
fn time_spawned(runtime: &Runtime, batch: impl Future<Output = ()> + Send + 'static) -> Duration {
    runtime
        .block_on(runtime.spawn(async move {
            let start = Instant::now();
            batch.await;
            start.elapsed()
        }))
        .unwrap()
}

fn unary_options(metadata: bool) -> CallOptions {
    let mut options = CallOptions::default();
    if metadata {
        options.metadata.insert(
            Bytes::from_static(b"trace-id"),
            Bytes::from_static(b"0123456789abcdef"),
        );
    }
    options
}

fn time_unary(
    runtime: &Runtime,
    client: &Client,
    input: &Bytes,
    metadata: bool,
    iters: u64,
) -> Duration {
    let (client, input) = (client.clone(), input.clone());
    time_spawned(runtime, async move {
        for _ in 0..iters {
            black_box(
                client
                    .unary("/echo", unary_options(metadata), input.clone())
                    .await
                    .unwrap(),
            );
        }
    })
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
    c.bench_function("assemble_packet_64k", |b| {
        b.iter(|| {
            let mut reader = Reader::new(Limits::default()).unwrap();
            reader.feed(black_box(&encoded)).unwrap();
            black_box(reader.next_packet().unwrap().unwrap());
        })
    });
    let current = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rpc_benchmarks(c, &current, "");
    // Go runs client and server goroutines on separate cores; compare with
    // these when the question is drpc rather than one-thread scheduling.
    let multi = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rpc_benchmarks(c, &multi, "_mt");
}
/// Connect a client to an echo server over an in-memory duplex or TCP.
async fn connect(tcp: bool) -> (Client, JoinHandle<Result<(), drpc::Error>>) {
    let options = {
        let mut options = ConnectionOptions::default();
        options.soft_cancel = true;
        options
    };
    if !tcp {
        let (a, b) = tokio::io::duplex(8192);
        let server = tokio::spawn(serve_connection(b, raw_router(), ServerOptions::default()));
        return (Client::attach(a, options).unwrap(), server);
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (io, _) = listener.accept().await.unwrap();
        io.set_nodelay(true).unwrap();
        serve_connection(io, raw_router(), ServerOptions::default()).await
    });
    let io = tokio::net::TcpStream::connect(address).await.unwrap();
    io.set_nodelay(true).unwrap();
    (Client::attach(io, options).unwrap(), server)
}
/// Unary, streaming and cancellation benchmarks over both transports, named
/// with `suffix` after the transport.
fn rpc_benchmarks(c: &mut Criterion, runtime: &Runtime, suffix: &str) {
    for (tcp, transport) in [(false, "duplex"), (true, "tcp")] {
        let transport = format!("{transport}{suffix}");
        let (client, server) = runtime.block_on(connect(tcp));
        let small = Bytes::from_static(&PAYLOAD[..1024]);
        for (case, input, metadata) in [
            ("1k", small.clone(), false),
            ("1k_metadata", small, true),
            ("60k", Bytes::from_static(&PAYLOAD[..60 * 1024]), false),
            ("1m", Bytes::from(vec![42; 1024 * 1024]), false),
        ] {
            assert_eq!(
                runtime
                    .block_on(client.unary("/echo", unary_options(metadata), input.clone()))
                    .unwrap(),
                input
            );
            c.bench_function(&format!("unary_{transport}_{case}"), |b| {
                b.iter_custom(|iters| time_unary(runtime, &client, &input, metadata, iters))
            });
        }
        stream_benchmarks(c, runtime, &client, &transport);
        runtime.block_on(async {
            client.shutdown().await.unwrap();
            server.await.unwrap().unwrap();
        });
    }
}
async fn exchange_stream(client: &Client, input: &Bytes, verify: bool) {
    let mut stream = client.open("/echo", CallOptions::default()).await.unwrap();
    for _ in 0..16 {
        stream.send(input.clone()).await.unwrap();
        let response = stream.recv().await.unwrap().unwrap();
        if verify {
            assert_eq!(&response, input);
        }
        black_box(response);
    }
    stream.close_send().await.unwrap();
    assert!(stream.recv().await.unwrap().is_none());
    stream.finish().await.unwrap();
}

async fn exchange_pipeline(client: &Client, input: &Bytes, verify: bool) {
    let (mut send, mut recv) = client
        .open("/echo", CallOptions::default())
        .await
        .unwrap()
        .split();
    let sending = async {
        for _ in 0..16 {
            send.send(input.clone()).await.unwrap();
        }
        send.close_send().await.unwrap();
    };
    let receiving = async {
        for _ in 0..16 {
            let response = recv.recv().await.unwrap().unwrap();
            if verify {
                assert_eq!(&response, input);
            }
            black_box(response);
        }
        assert!(recv.recv().await.unwrap().is_none());
        recv.finish().await.unwrap();
    };
    tokio::join!(sending, receiving);
}

fn stream_benchmarks(c: &mut Criterion, runtime: &Runtime, client: &Client, transport: &str) {
    let mut group = c.benchmark_group(format!("stream_{transport}_16_messages"));
    for size in [64, 4096, 65536, 1048576] {
        let input = Bytes::from(vec![42; size]);
        runtime.block_on(exchange_stream(client, &input, true));
        // Count both request and response application bytes, excluding headers.
        group.throughput(Throughput::Bytes(size as u64 * 16 * 2));
        group.bench_with_input(BenchmarkId::from_parameter(size), &input, |b, input| {
            b.iter_custom(|iters| {
                let (client, input) = (client.clone(), input.clone());
                time_spawned(runtime, async move {
                    for _ in 0..iters {
                        exchange_stream(&client, &input, false).await;
                    }
                })
            })
        });
    }
    group.finish();
    let mut group = c.benchmark_group(format!("pipeline_{transport}_16_messages"));
    for size in [64, 4096, 65536, 1048576] {
        let input = Bytes::from(vec![42; size]);
        runtime.block_on(async {
            tokio::time::timeout(
                std::time::Duration::from_secs(10),
                exchange_pipeline(client, &input, true),
            )
            .await
            .expect("pipelined streaming warmup stalled");
        });
        group.throughput(Throughput::Bytes(size as u64 * 16 * 2));
        group.bench_with_input(BenchmarkId::from_parameter(size), &input, |b, input| {
            b.iter_custom(|iters| {
                let (client, input) = (client.clone(), input.clone());
                time_spawned(runtime, async move {
                    for _ in 0..iters {
                        exchange_pipeline(&client, &input, false).await;
                    }
                })
            })
        });
    }
    group.finish();
    let input = Bytes::from_static(&PAYLOAD[..1024]);
    assert_eq!(runtime.block_on(cancel_and_reuse(client, &input)), input);
    c.bench_function(&format!("cancel_then_unary_{transport}_1k"), |b| {
        b.iter_custom(|iters| {
            let (client, input) = (client.clone(), input.clone());
            time_spawned(runtime, async move {
                for _ in 0..iters {
                    black_box(cancel_and_reuse(&client, &input).await);
                }
            })
        })
    });
}

async fn cancel_and_reuse(client: &Client, input: &Bytes) -> Bytes {
    let stream = client.open("/echo", CallOptions::default()).await.unwrap();
    stream.cancel();
    assert!(matches!(stream.finish().await, Err(drpc::Error::Cancelled)));
    client
        .unary("/echo", CallOptions::default(), input.clone())
        .await
        .unwrap()
}

criterion_group!(benches, benchmarks);
criterion_main!(benches);
