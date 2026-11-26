#![no_main]
use drpc::wire::{Limits, Reader};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|data: &[u8]| {
    let mut reader = Reader::new(Limits {
        max_frame: 4096,
        max_packet: 4096,
        max_buffer: 4127,
    })
    .unwrap();
    let mut previous = None;
    for chunk in data.chunks(17) {
        if reader.feed(chunk).is_err() {
            return;
        }
        loop {
            match reader.next_packet() {
                Ok(Some(packet)) => {
                    assert!(packet.data.len() <= 4096);
                    if let Some(id) = previous {
                        assert!(packet.id > id);
                    }
                    previous = Some(packet.id);
                }
                Ok(None) => break,
                Err(_) => return,
            }
        }
    }
});
