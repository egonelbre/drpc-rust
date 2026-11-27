module drpc-rust-conformance

go 1.19

toolchain go1.27.2

require (
	google.golang.org/protobuf v1.33.0
	storj.io/drpc v0.0.0
)

require github.com/zeebo/errs v1.2.2 // indirect

replace storj.io/drpc => ../../target/go-reference
