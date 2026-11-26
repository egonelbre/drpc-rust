#![no_main]
use libfuzzer_sys::fuzz_target;
fuzz_target!(|data: &[u8]| {
    if let Ok(Some((frame, consumed))) = drpc::wire::parse_frame(data, 4096) {
        assert!(consumed <= data.len());
        let mut out = Vec::new();
        drpc::wire::append_frame(&mut out, frame).unwrap();
        let (parsed, size) = drpc::wire::parse_frame(&out, 4096).unwrap().unwrap();
        assert_eq!(parsed, frame);
        assert_eq!(size, out.len());
    }
});
