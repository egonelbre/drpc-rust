#![no_main]
use libfuzzer_sys::fuzz_target;
fuzz_target!(|data: &[u8]| {
    if data.len() > 4096 {
        return;
    }
    if let Ok(metadata) = drpc::metadata::decode(data, 4096) {
        let bytes = drpc::metadata::encode(&metadata).unwrap();
        assert_eq!(drpc::metadata::decode(&bytes, 4096).unwrap(), metadata);
    }
    let status = drpc::Status::decode(data);
    assert_eq!(drpc::Status::decode(&status.encode()), status);
});
