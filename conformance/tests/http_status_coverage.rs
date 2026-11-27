use std::collections::BTreeMap;

#[test]
fn http_status_fixture_exercises_each_named_code() {
    let names: [&[u8]; 23] = [
        b"canceled",
        b"unknown",
        b"invalid_argument",
        b"malformed",
        b"deadline_exceeded",
        b"not_found",
        b"bad_route",
        b"already_exists",
        b"permission_denied",
        b"unauthenticated",
        b"resource_exhausted",
        b"failed_precondition",
        b"aborted",
        b"out_of_range",
        b"unimplemented",
        b"internal",
        b"unavailable",
        b"dataloss",
        b"custom",
        b"",
        b" \r\n\tcustom\ncode\t ",
        b"\xff\xe2\x82",
        "custom\u{2028}<&".as_bytes(),
    ];
    let mut expected = BTreeMap::new();
    for name in names {
        let hex: String = name.iter().map(|byte| format!("{byte:02x}")).collect();
        for protocol in [
            "application/proto",
            "application/grpc-web+proto",
            "application/grpc-web-text+proto",
        ] {
            expected.insert((hex.clone(), protocol.to_owned()), 1);
        }
    }
    let mut actual = BTreeMap::new();
    for line in include_str!("../vectors/http-status.jsonl").lines() {
        let row: serde_json::Value = serde_json::from_str(line).unwrap();
        if let Some(name) = row["name"].as_str() {
            let protocol = row["input_type"].as_str().unwrap();
            *actual
                .entry((name.to_owned(), protocol.to_owned()))
                .or_insert(0) += 1;
        }
    }
    assert_eq!(
        actual, expected,
        "named HTTP status cases were lost or aliased"
    );
}
