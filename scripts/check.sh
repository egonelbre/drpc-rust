#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ $(uname) == Darwin ]]; then ./scripts/test-pre-push.sh; fi
cargo fmt --all --check
cargo test -p drpc --lib --no-default-features --locked
cargo clippy -p drpc --lib --tests --no-default-features --locked -- -D warnings
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
RUSTDOCFLAGS='-D warnings' cargo doc --locked --all-features --no-deps \
    -p drpc -p drpc-build -p drpc-pool -p drpc-migrate -p drpc-http
python3 scripts/test-go-reference.py
./scripts/prepare-go.sh
DRPC_INTEROP=required cargo test --workspace --all-features --locked
python3 scripts/check-features.py
python3 scripts/check-packages.py
cargo bench --workspace --bench allocations --locked
cargo test -p drpc-conformance --example tls --locked
