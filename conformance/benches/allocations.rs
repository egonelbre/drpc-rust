use bytes::Bytes;
use drpc::{
    CallOptions, Client, ConnectionOptions, ServerOptions, serve_connection,
    wire::{Id, Kind, Packet, Writer},
};
use drpc_conformance::fixture::raw_router;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{alloc::System, hint::black_box};
#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;
static PAYLOAD: [u8; 65536] = [42; 65536];
fn main() {
    let mut writer = Writer::new(4096);
    let region = Region::new(GLOBAL);
    for _ in 0..10000 {
        writer
            .start(Packet {
                id: Id {
                    stream: 1,
                    message: 1,
                },
                kind: Kind::Message,
                control: false,
                data: Bytes::from_static(&PAYLOAD),
            })
            .unwrap();
        while !writer.is_empty() {
            let bytes = writer.remaining();
            black_box(bytes);
            let n = bytes.len();
            writer.advance(n).unwrap();
        }
    }
    let stats = region.change();
    assert_eq!(stats.allocations, 0);
    assert_eq!(stats.reallocations, 0);
    println!("writer: 10,000 split 64KiB packets, zero allocations/reallocations");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (a, b) = tokio::io::duplex(8192);
        let server = tokio::spawn(serve_connection(b, raw_router(), ServerOptions::default()));
        let client = Client::attach(a, ConnectionOptions::default()).unwrap();
        let input = Bytes::from_static(&PAYLOAD[..1024]);
        for _ in 0..100 {
            client.unary("/echo", CallOptions::default(), input.clone()).await.unwrap();
        }
        let region = Region::new(GLOBAL);
        for _ in 0..1000 {
            client.unary("/echo", CallOptions::default(), input.clone()).await.unwrap();
        }
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        let stats = region.change();
        let retained = stats.bytes_allocated as i128 - stats.bytes_deallocated as i128;
        println!(
            "unary: {} allocations/call, {} bytes/call; retained after 1000 calls: {retained} bytes",
            stats.allocations / 1000, stats.bytes_allocated / 1000
        );
        assert!(retained <= 65536, "retained memory exceeds warmed-call budget");
        client.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    });
}
