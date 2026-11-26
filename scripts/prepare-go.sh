#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
reference=${DRPC_GO_SOURCE:-../drpc}
pin=8bb742481cf5b1b30e73287e61a75173b81f4a39
mkdir -p target/go-reference target/conformance
# Use an archive of the exact commit, never a mutable checkout or local changes.
git -C "$reference" archive "$pin" | tar -x -C target/go-reference
(cd conformance/go && go build -mod=mod -o ../../target/conformance/go-oracle .)
printf '%s\n' "$pin" > target/conformance/go-pin
