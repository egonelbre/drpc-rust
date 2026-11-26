use bytes::Bytes;
use std::{collections::BTreeMap, time::Duration};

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
                .arg("http-metadata")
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
        assert_eq!(
            output.stdout,
            include_bytes!("../vectors/http-metadata.jsonl")
        );
    } else {
        assert_ne!(
            std::env::var("DRPC_INTEROP").as_deref(),
            Ok("required"),
            "run scripts/prepare-go.sh"
        );
    }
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
