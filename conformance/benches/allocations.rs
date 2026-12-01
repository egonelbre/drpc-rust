//! Allocation counts for wire encoding and RPC calls.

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
    let counters = drpc::stats::Counters::default();
    let region = Region::new(GLOBAL);
    for _ in 0..10_000 {
        counters.add_read(3);
        counters.add_written(5);
        black_box(counters.snapshot());
    }
    assert_eq!(region.change().allocations, 0);
    assert_eq!(region.change().reallocations, 0);
    println!("stats: 10,000 counter updates/snapshots allocate nothing");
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
    let mut metadata = drpc::metadata::Metadata::new();
    metadata.insert(
        Bytes::from_static(b"a"),
        Bytes::from_static(&PAYLOAD[..127]),
    );
    metadata.insert(
        Bytes::from_static(b"b"),
        Bytes::from_static(&PAYLOAD[..128]),
    );
    let region = Region::new(GLOBAL);
    let encoded = drpc::metadata::encode(&metadata).unwrap();
    let stats = region.change();
    assert_eq!(stats.allocations, 1);
    assert_eq!(stats.reallocations, 0);
    assert_eq!(
        drpc::metadata::decode(&encoded, encoded.len()).unwrap(),
        metadata
    );
    println!("metadata: multiple entries use one allocation and zero reallocations");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (a, b) = tokio::io::duplex(8192);
        let server = tokio::spawn(serve_connection(b, raw_router(), ServerOptions::default()));
        let client = Client::attach(a, { let mut options = ConnectionOptions::default(); options.max_frame_size =  1024; options.max_message_size =  1024; options }).unwrap();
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

        // An owned path needs its byte buffer, but Invoke setup must not clone
        // it into shared storage. Compare identical warmed RPCs to avoid a
        // platform-specific absolute allocation budget.
        let mut path_allocations = [0; 2];
        for (owned, allocations) in path_allocations.iter_mut().enumerate() {
            let region = Region::new(GLOBAL);
            for _ in 0..100 {
                let path = if owned == 0 {
                    Bytes::from_static(b"/echo")
                } else {
                    Bytes::from(b"/echo".to_vec())
                };
                client.unary(path, CallOptions::default(), input.clone()).await.unwrap();
            }
            for _ in 0..4 { tokio::task::yield_now().await; }
            *allocations = region.change().allocations;
        }
        assert_eq!(path_allocations[1], path_allocations[0] + 100,
            "owned paths must allocate only their byte buffers");
        println!("owned RPC paths: one byte-buffer allocation per call, no sharing allocation");

        let mut stream = client.open("/echo", CallOptions::default()).await.unwrap();
        let oversized = drpc::Status::new(12, Bytes::from_static(&PAYLOAD));
        for _ in 0..4 { tokio::task::yield_now().await; }
        let region = Region::new(GLOBAL);
        assert!(matches!(stream.send_error(oversized.clone()).await, Err(drpc::Error::Configuration(_))));
        assert_eq!(region.change().allocations, 0);
        assert_eq!(region.change().reallocations, 0);
        stream.close_send().await.unwrap();
        assert!(stream.recv().await.unwrap().is_none());
        stream.finish().await.unwrap();
        for _ in 0..4 { tokio::task::yield_now().await; }
        let region = Region::new(GLOBAL);
        stream.send_error(oversized).await.unwrap();
        assert_eq!(region.change().allocations, 0);
        assert_eq!(region.change().reallocations, 0);
        println!("status: oversized rejection and terminal no-op allocate nothing");
        for (cancelled, expired) in [(true, false), (false, true), (true, true)] {
            let mut options = CallOptions::default();
            if cancelled { options.cancellation.cancel(); }
            if expired { options.deadline = Some(tokio::time::Instant::now()); }
            // Exclude first-use initialization in caller-owned option cloning.
            // In particular, an uncancelled token's first clone allocates on macOS.
            drop(options.clone());
            let region = Region::new(GLOBAL);
            for _ in 0..1000 {
                let result = client.open("/rejected", options.clone()).await;
                assert!(matches!((cancelled, result),
                    (true, Err(drpc::Error::Cancelled)) | (false, Err(drpc::Error::Deadline))));
            }
            let stats = region.change();
            println!("rejected open: cancelled={cancelled} expired={expired}, {} allocations/1000 calls", stats.allocations);
            assert_eq!(stats.allocations, 0);
            assert_eq!(stats.reallocations, 0);
        }
        client.shutdown().await.unwrap();
        server.await.unwrap().unwrap();
    });
}
