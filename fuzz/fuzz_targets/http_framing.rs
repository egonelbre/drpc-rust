#![no_main]
use base64::{Engine as _, engine::general_purpose::STANDARD};
use drpc_http::grpc_web::{self, Frame};
use libfuzzer_sys::fuzz_target;
fuzz_target!(|data: &[u8]| {
    if data.len() > 8192 {
        return;
    }
    if let Ok(Some(frame)) = grpc_web::decode(data, 4096) {
        assert!(frame.consumed <= data.len());
        assert_eq!(frame.payload, &data[5..frame.consumed]);
        assert_eq!(frame.flags, data[0]);
    }
    let frame = Frame::message(data).unwrap();
    let mut binary = Vec::new();
    frame.write_to(&mut binary, false).unwrap();
    let parsed = grpc_web::decode(&binary, 8192).unwrap().unwrap();
    assert_eq!(parsed.payload, data);
    assert_eq!(parsed.consumed, binary.len());
    let mut text = Vec::new();
    frame.write_to(&mut text, true).unwrap();
    assert_eq!(STANDARD.encode(&binary).as_bytes(), text);
});
