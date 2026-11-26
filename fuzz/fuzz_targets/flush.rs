#![no_main]
#[path = "../../conformance/tests/support/flush.rs"]
mod flush;
use libfuzzer_sys::fuzz_target;
use std::sync::OnceLock;
fuzz_target!(|events: &[u8]| {
    if events.len() > 33 {
        return;
    }
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap()
        })
        .block_on(flush::exercise(events));
});
