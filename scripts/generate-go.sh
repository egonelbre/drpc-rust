#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
suffix=
if [ "$(go env GOOS)" = windows ]; then suffix=.exe; fi
(cd conformance/go && go build -mod=mod -o "../../target/conformance/protoc-gen-go$suffix" google.golang.org/protobuf/cmd/protoc-gen-go)
(cd conformance/go && go build -mod=mod -o "../../target/conformance/protoc-gen-go-drpc$suffix" storj.io/drpc/cmd/protoc-gen-go-drpc)
protoc=$(cargo run --quiet -p drpc-conformance --bin protoc-path)
PATH="$(pwd)/target/conformance:$PATH" "$protoc" -I conformance/proto \
  --go_out=conformance/go --go_opt=module=drpc-rust-conformance \
  --go-drpc_out=conformance/go --go-drpc_opt=module=drpc-rust-conformance \
  conformance/proto/echo.proto
