#![no_main]
mod peer;
use libfuzzer_sys::fuzz_target;
fuzz_target!(|data: &[u8]| {
    if data.len() <= 8192 {
        peer::exercise(data);
    }
});
