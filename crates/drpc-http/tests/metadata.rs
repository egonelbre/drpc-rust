//! HTTP metadata encoding, parsing and validation.

use bytes::Bytes;
use drpc_http::metadata::{self, Error};
use std::borrow::Cow;

#[test]
fn every_byte_round_trips_through_http_safe_values() {
    let bytes: Vec<u8> = (0..=255).collect();
    let mut output = Vec::new();
    metadata::encode_entry(&bytes, &bytes, &mut output);
    assert!(output.iter().all(|b| (b'!'..=b'~').contains(b)));
    let metadata::Entry { key, value } = metadata::decode_entry(&output).unwrap();
    assert_eq!(&*key, bytes);
    assert_eq!(&*value, bytes);
    assert_eq!(output.iter().filter(|b| **b == b'=').count(), 1);
}

#[test]
fn plain_fields_borrow_and_duplicates_overwrite() {
    let entry = Bytes::from_static(b"key+=value+=tail");
    let metadata::Entry { key, value } = metadata::decode_entry(&entry).unwrap();
    assert!(matches!(key, Cow::Borrowed(b"key+")));
    assert!(matches!(value, Cow::Borrowed(b"value+=tail")));
    let map = metadata::decode(std::slice::from_ref(&entry), entry.len(), 1).unwrap();
    let (key, value) = map.first_key_value().unwrap();
    assert_eq!(key.as_ptr(), entry.as_ptr());
    assert_eq!(value.as_ptr(), entry[5..].as_ptr());
    let map = metadata::decode(
        &[
            entry,
            Bytes::from_static(b"key+=last"),
            Bytes::from_static(b"empty"),
        ],
        100,
        3,
    )
    .unwrap();
    assert_eq!(map[b"key+".as_slice()], b"last".as_slice());
    assert!(map[b"empty".as_slice()].is_empty());
}

#[test]
fn invalid_escapes_and_limits_reject_the_whole_collection() {
    for value in ["%", "%0", "%gg", "%0x", "x=%", "x=%GG", "a%00=%1g"] {
        let entries = [
            Bytes::from_static(b"good=value"),
            Bytes::copy_from_slice(value.as_bytes()),
        ];
        assert_eq!(
            metadata::decode(&entries, 100, 2),
            Err(Error::InvalidEscape)
        );
    }
    assert_eq!(
        metadata::decode(&[Bytes::new(), Bytes::new()], 0, 1),
        Err(Error::LimitExceeded)
    );
    assert_eq!(
        metadata::decode(&[Bytes::from_static(b"a=b")], 2, 1),
        Err(Error::LimitExceeded)
    );
    assert!(metadata::decode(&[], 0, 0).unwrap().is_empty());
}
