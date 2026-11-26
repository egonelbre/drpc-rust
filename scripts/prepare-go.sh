#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
reference=${DRPC_GO_SOURCE:-../drpc}
pin=$(cat conformance/go-pin)
mkdir -p target/conformance
# Use an archive of the exact commit, never a mutable checkout or local changes.
git -C "$reference" archive --output="$(pwd)/target/conformance/go-reference.tar" "$pin"
stage=$(mktemp -d target/go-reference.XXXXXX)
trap 'rm -rf "$stage"' EXIT HUP INT TERM
tar -x -f target/conformance/go-reference.tar -C "$stage"
rm -rf target/go-reference
mv "$stage" target/go-reference
suffix=
if [ "$(go env GOOS)" = windows ]; then suffix=.exe; fi
(cd conformance/go && go build -mod=mod -o "../../target/conformance/go-oracle$suffix" .)
printf '%s\n' "$pin" > target/conformance/go-pin
