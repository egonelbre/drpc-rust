//! HTTP error codes and messages against Go fixtures.

use std::collections::BTreeMap;
use support::unhex;
mod support;
use drpc_http::{
    grpc_web::Frame,
    protocol::Protocol,
    status::{self, Failure},
};
use support::oracle::check_oracle;

#[derive(Debug, serde::Deserialize)]
struct Vector {
    code: u64,
    name: Option<String>,
    message: String,
    input_type: String,
    output_type: String,
    status: u16,
    body: String,
}

#[tokio::test]
async fn http_status_matches_pinned_go() {
    check_oracle(
        "http-status",
        include_bytes!("../vectors/http-status.jsonl"),
    )
    .await;

    let mut count = 0;
    for line in include_str!("../vectors/http-status.jsonl").lines() {
        let vector: Vector = serde_json::from_str(line).unwrap();
        let message = unhex(&vector.message);
        let name = vector.name.as_deref().map(unhex);
        let failure = Failure {
            code: vector.code,
            twirp_code: name.as_deref(),
            message: &message,
        };
        let protocol = Protocol::from_content_type(vector.input_type.as_bytes());
        let mut output = Vec::new();
        match protocol {
            Protocol::Twirp(_) => {
                assert_eq!(
                    status::twirp(failure, &mut output, 4096).unwrap(),
                    vector.status
                );
                assert_eq!(vector.output_type, "application/json");
            }
            Protocol::GrpcWeb { text, .. } => {
                assert_eq!(vector.status, 200);
                assert_eq!(vector.output_type, protocol.content_type());
                let mut trailer = Vec::new();
                status::grpc_trailer(Some(failure), &mut trailer, 4096).unwrap();
                Frame::trailer(&trailer, 4096)
                    .unwrap()
                    .write_to(&mut output, text)
                    .unwrap();
            }
        }
        assert_eq!(output, unhex(&vector.body), "{vector:?}");
        count += 1;
    }
    assert_eq!(count, 117);
}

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
