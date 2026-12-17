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
    let verified = std::process::Command::new("python3")
        .arg(root.join("scripts/go-reference.py"))
        .arg("verify")
        .status()
        .expect("could not check Go oracle provenance");
    assert!(verified.success(), "run scripts/prepare-go.sh");
    Some(binary)
}

pub async fn oracle_output(mode: &str) -> Option<Vec<u8>> {
    let binary = oracle()?;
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
    Some(output.stdout)
}

pub async fn check_oracle(mode: &str, expected: &[u8]) {
    let Some(output) = oracle_output(mode).await else {
        return;
    };
    assert_eq!(
        output, expected,
        "Go {mode} fixtures changed; review before regenerating"
    );
}
