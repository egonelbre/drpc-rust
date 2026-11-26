# drpc-build

Generate typed DRPC clients and service traits using Prost's descriptor pipeline.
Generated applications depend on `drpc`, `prost` and `bytes`. All four RPC shapes
use owned streams and support direct or pooled connections.

Add `drpc-build` as a build dependency and configure it in `build.rs`:

```rust
fn main() -> std::io::Result<()> {
    drpc_build::configure()
        .include_file("bindings.rs")
        .compile_protos(&["proto/service.proto"], &["proto"])
}
```

Include the result from your application:

```rust
include!(concat!(env!("OUT_DIR"), "/bindings.rs"));
```

`configure()` returns a normal `prost_build::Config`, preserving extern paths,
type attributes and protoc configuration. A compatible `protoc` must be available
when compiling proto files. The generated package modules contain clients,
service traits and a `register` function for a DRPC router.

`configure_http()` additionally generates unary and server-streaming HTTP
registration. This opt-in output requires `drpc-http` and a message-specific JSON
codec; ordinary DRPC generation introduces no HTTP dependency.

Requires Rust 1.100 or newer. This is an unreleased implementation under
compatibility and release verification, not a declared release candidate.
Distributed under the MIT license included in this package.
