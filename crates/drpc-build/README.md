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

For `service Echo` in package `p`, use `p::echo_drpc`. If you also compile a
child package named `p.echo_drpc`, that path belongs to the child package.
Use `p::_echo_drpc` for the service. This alias works in either case.

Use absolute (`::some_crate::Type`) or crate-relative (`crate::module::Type`)
extern paths. Other paths are resolved relative to the generated package module.
RPC names that collide with other methods, client helpers (`new`,
`with_options`, `clone`) or Rust conversions (`into`, `try_into`) receive
an `_rpc` suffix. For example, call `Into` with `client.into_rpc(&request)`.
`Self` and `SELF` become `self_` and `self_rpc`. Wire paths keep the original
proto names.
Names made entirely of underscores become `Service` for a service and `rpc`
for a method. The same suffix rule applies to collisions.

`configure_http()` also generates `register_http` for unary and server-streaming
methods. This requires `drpc-http` and a JSON codec for the message types.

Requires Rust 1.100 or newer. Not yet released. Licensed under MIT.

## Regenerating HTTP clients

HTTP and DRPC now use the same Rust names when an RPC would collide with
a private HTTP enum. For example, for the streaming method `Foo` on
`FooServerSendInner`, replace `foo_rpc`, `FOO_RPC_RPC` and `FooRpcClientRecv`
with `foo`, `FOO_RPC` and `FooClientRecv`. The wire path stays the same.
