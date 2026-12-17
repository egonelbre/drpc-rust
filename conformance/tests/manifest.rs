//! Validate the conformance manifest and coverage references.

use serde::Deserialize;
use std::collections::BTreeMap;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    manifest_format_version: u32,
    fixture_format_version: u32,
    release_status: String,
    crate_versions: BTreeMap<String, String>,
    minimum_rust_version: String,
    edition: String,
    go_revision: String,
    rpc_shapes: Vec<String>,
    generated_source_status: String,
    release_supported_platforms: Vec<String>,
    verification_targets: Vec<String>,
    deviations_document: String,
}

#[test]
fn compatibility_manifest_matches_build_and_oracle_metadata() {
    let manifest: Manifest = serde_json::from_str(include_str!("../compatibility.json")).unwrap();
    assert_eq!(manifest.manifest_format_version, 1);
    assert_eq!(manifest.fixture_format_version, 1);
    assert_eq!(manifest.go_revision, include_str!("../go-pin").trim());
    assert_eq!(
        manifest.minimum_rust_version,
        env!("CARGO_PKG_RUST_VERSION")
    );
    // The workspace and publishable crates are inspected through Cargo's
    // metadata, so changing one crate independently cannot leave this stale.
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap();
    let output = std::process::Command::new(env!("CARGO"))
        .args(["metadata", "--offline", "--no-deps", "--format-version=1"])
        .current_dir(root)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let published: BTreeMap<_, _> = metadata["packages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|package| {
            package["publish"]
                .as_array()
                .is_none_or(|registries| !registries.is_empty())
        })
        .map(|package| {
            assert_eq!(package["rust_version"], manifest.minimum_rust_version);
            assert_eq!(package["edition"], manifest.edition);
            (
                package["name"].as_str().unwrap().to_owned(),
                package["version"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(manifest.crate_versions, published);
    assert_eq!(
        manifest.rpc_shapes,
        [
            "unary",
            "client_streaming",
            "server_streaming",
            "bidirectional"
        ]
    );
    assert_eq!(manifest.verification_targets, ["linux", "macos", "windows"]);
    // A release needs an explicit review of these assertions and CI evidence;
    // passing local conformance must not silently label a release supported.
    assert_eq!(manifest.release_status, "unreleased");
    assert_eq!(manifest.generated_source_status, "unreleased");
    assert!(manifest.release_supported_platforms.is_empty());
    assert!(root.join(manifest.deviations_document).is_file());
}

#[test]
fn documented_http_fixture_counts_match_saved_cases() {
    let docs = include_str!("../README.md");
    let vectors = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("vectors");
    for entry in std::fs::read_dir(vectors).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_stem().unwrap().to_str().unwrap();
        if name.starts_with("http-") {
            let count = std::fs::read_to_string(&path).unwrap().lines().count();
            let row = format!("| `{name}` | {count} |");
            assert!(docs.contains(&row), "expected fixture table row {row}");
        }
    }
}
