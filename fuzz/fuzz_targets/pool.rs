#![no_main]
#[path = "../../crates/drpc-pool/tests/support/lifecycle.rs"]
mod lifecycle;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|events: &[u8]| {
    if events.len() > 64 {
        return;
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(lifecycle::exercise(events));
});
