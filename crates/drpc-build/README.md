# drpc-build

Generates protobuf clients and service traits for DRPC using Prost.
Supports all four RPC shapes and direct or pooled connections.

Add `drpc-build` to build dependencies and `drpc`, `prost` and `bytes` to
application dependencies. In `build.rs`:

```rust
fn main() -> std::io::Result<()> {
    drpc_build::configure()
        .include_file("bindings.rs")
        .compile_protos(&["proto/service.proto"], &["proto"])
}
```

Include the generated file:

```rust
include!(concat!(env!("OUT_DIR"), "/bindings.rs"));
```

`configure()` returns a `prost_build::Config`. Use it to set extern paths,
type attributes and the `protoc` executable. Compiling proto files requires
`protoc`. Each service gets a client, a service trait and a `register` function.
Implement the trait with `async fn`; omitted methods return status code 12.
Generated bindings use the runtime's default `server` feature.

Use absolute (`::some_crate::Type`) or crate-relative (`crate::module::Type`)
extern paths. Other paths are resolved relative to the generated package module.
RPC names that collide with client helpers (`new`, `with_options`, `clone`)
receive an `_rpc` suffix; their wire paths keep the original proto names.

`configure_http()` also generates `register_http` for unary and server-streaming
methods. This requires `drpc-http` and a JSON codec for the message types.

Requires Rust 1.100 or newer. Not yet released. Licensed under MIT.
