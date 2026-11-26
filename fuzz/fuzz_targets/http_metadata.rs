#![no_main]
use drpc_http::metadata;
use libfuzzer_sys::fuzz_target;
fuzz_target!(|data: &[u8]| {
    if data.len() > 4096 {
        return;
    }
    let (key, value) = data.split_at(data.len() / 2);
    let mut encoded = Vec::new();
    metadata::encode_entry(key, value, &mut encoded);
    let entry = metadata::decode_entry(&encoded).unwrap();
    assert_eq!(&*entry.key, key);
    assert_eq!(&*entry.value, value);
    assert!(encoded.iter().all(|b| (b'!'..=b'~').contains(b)));

    let entries: Vec<_> = data
        .split(|b| *b == b'\n')
        .map(bytes::Bytes::copy_from_slice)
        .collect();
    let mut expected = drpc::metadata::Metadata::new();
    let mut valid = true;
    for entry in &entries {
        match metadata::decode_entry(entry) {
            Ok(entry) => {
                expected.insert(
                    bytes::Bytes::copy_from_slice(&entry.key),
                    bytes::Bytes::copy_from_slice(&entry.value),
                );
            }
            Err(_) => {
                valid = false;
                break;
            }
        }
    }
    let result = metadata::decode(&entries, 4096, 4097);
    assert_eq!(result.is_ok(), valid);
    if let Ok(actual) = result {
        assert_eq!(actual, expected);
    }
});
