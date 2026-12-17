#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

for attempt in {1..20}; do
    echo "Lifecycle repetition ${attempt}/20"
    cargo test -q -p drpc -p drpc-pool -p drpc-migrate -p drpc-http --all-features --tests --locked
    cargo test -q -p drpc-conformance --test generated --locked -- --skip generated_api_matches_formatted_snapshots
done
STRESS_ITERATIONS=3000 cargo test -p drpc-conformance --test stress --release --locked -- --include-ignored
cargo bench -p drpc-conformance --bench resources --locked
