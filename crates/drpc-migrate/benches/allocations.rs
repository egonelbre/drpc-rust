//! Allocation counts for prefix detection and emission.

use drpc_migrate::{DRPC_HEADER, Header, Probe};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{alloc::System, hint::black_box};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

fn main() {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            // Warm I/O and the cooperative scheduler before measuring adapters.
            for _ in 0..1000 {
                cycle().await;
            }
            let region = Region::new(GLOBAL);
            for _ in 0..10_000 {
                cycle().await;
            }
            let stats = region.change();
            assert_eq!(stats.allocations, 0);
            assert_eq!(stats.reallocations, 0);
            println!("migration: 10,000 header/probe/replay cycles allocate nothing");
        });
}

async fn cycle() {
    let mut header = Header::drpc(tokio::io::sink());
    header.write_all(black_box(b"payload")).await.unwrap();
    let mut probe = Probe::<_, 8>::new(b"DRPC!!!1payload".as_slice());
    assert_eq!(probe.read_prefix().await.unwrap(), DRPC_HEADER);
    let mut replay = probe.into_replay();
    let mut bytes = [0; 15];
    replay.read_exact(&mut bytes).await.unwrap();
    assert_eq!(&bytes, b"DRPC!!!1payload");
}
