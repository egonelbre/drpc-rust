use drpc_http::{
    grpc_web::Frame,
    protocol::Protocol,
    status::{self, Failure},
};
use std::time::Duration;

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
fn unhex(value: &str) -> Vec<u8> {
    assert_eq!(value.len() % 2, 0);
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

#[tokio::test]
async fn http_status_matches_pinned_go() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap();
    let binary = root.join(if cfg!(windows) {
        "target/conformance/go-oracle.exe"
    } else {
        "target/conformance/go-oracle"
    });
    if binary.exists() {
        assert_eq!(
            std::fs::read_to_string(root.join("target/conformance/go-pin"))
                .unwrap()
                .trim(),
            include_str!("../go-pin").trim()
        );
        let output = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::process::Command::new(binary)
                .arg("http-status")
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let actual = std::str::from_utf8(&output.stdout).unwrap();
        let expected = include_str!("../vectors/http-status.jsonl");
        let actual_rows: Vec<_> = actual.split_inclusive('\n').collect();
        let expected_rows: Vec<_> = expected.split_inclusive('\n').collect();
        assert_eq!(
            actual_rows.len(),
            expected_rows.len(),
            "Go HTTP status row count changed"
        );
        for (index, (actual, expected)) in actual_rows.iter().zip(&expected_rows).enumerate() {
            assert_eq!(
                actual, expected,
                "Go HTTP status fixture row {index} changed"
            );
        }
    } else {
        assert_ne!(
            std::env::var("DRPC_INTEROP").as_deref(),
            Ok("required"),
            "run scripts/prepare-go.sh"
        );
    }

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
