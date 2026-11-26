use drpc_http::metadata;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{alloc::System, hint::black_box};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

fn main() {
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
