mod support;
use bytes::Bytes;
use std::collections::BTreeMap;
use support::oracle::check_oracle;

#[derive(Debug, serde::Deserialize)]
struct Vector {
    entries: Vec<String>,
    error: bool,
    panic: bool,
    metadata: BTreeMap<String, String>,
}
fn unhex(value: &str) -> Bytes {
    assert_eq!(value.len() % 2, 0);
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect::<Vec<_>>()
        .into()
}

#[tokio::test]
async fn http_metadata_matches_pinned_go() {
    check_oracle(
        "http-metadata",
        include_bytes!("../vectors/http-metadata.jsonl"),
    )
    .await;
    let mut count = 0;
    for line in include_str!("../vectors/http-metadata.jsonl").lines() {
        let vector: Vector = serde_json::from_str(line).unwrap();
        let entries: Vec<_> = vector.entries.iter().map(|entry| unhex(entry)).collect();
        let result = drpc_http::metadata::decode(&entries, 4096, 16);
        assert_eq!(result.is_err(), vector.error || vector.panic, "{vector:?}");
        if let Ok(actual) = result {
            let expected: BTreeMap<_, _> = vector
                .metadata
                .iter()
                .map(|(k, v)| (unhex(k), unhex(v)))
                .collect();
            assert_eq!(actual, expected, "{vector:?}");
        }
        count += 1;
    }
    assert_eq!(count, 269);
}
