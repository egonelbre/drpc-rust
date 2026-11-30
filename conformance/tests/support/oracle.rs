use std::{path::PathBuf, time::Duration};

pub fn oracle() -> Option<PathBuf> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap();
    let binary = root.join(if cfg!(windows) {
        "target/conformance/go-oracle.exe"
    } else {
        "target/conformance/go-oracle"
    });
    if !binary.exists() {
        assert_ne!(
            std::env::var("DRPC_INTEROP").as_deref(),
            Ok("required"),
            "Go oracle missing; run scripts/prepare-go.sh"
        );
        eprintln!("Skipping live Go comparison; run scripts/prepare-go.sh");
        return None;
    }
    assert_eq!(
        std::fs::read_to_string(root.join("target/conformance/go-pin"))
            .unwrap()
            .trim(),
        include_str!("../../go-pin").trim(),
        "Go oracle revision differs from the conformance pin"
    );
    Some(binary)
}

pub async fn check_oracle(mode: &str, expected: &[u8]) {
    let Some(binary) = oracle() else { return };
    let output = tokio::time::timeout(
        Duration::from_secs(30),
        tokio::process::Command::new(binary)
            .arg(mode)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("Go oracle timed out")
    .unwrap();
    assert!(
        output.status.success(),
        "{mode}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        output.stdout, expected,
        "Go {mode} fixtures changed; review before regenerating"
    );
}
