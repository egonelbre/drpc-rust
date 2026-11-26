# A generated client and server

The complete, buildable project is in `examples/hello`. From the checkout, run:

```
cargo run -p drpc-hello
```

It prints `Hello, Rust!` after a generated client calls a generated server over
loopback TCP. The example uses an ephemeral port, and its test runs in CI.
Rust 1.100 or newer is required; protoc is supplied by the example's vendored
build dependency.

Start with `hello.proto`: a package, a request/response message and a unary
service. `build.rs` installs the DRPC service generator through a normal Prost
configuration. Message and service code is written into Cargo's `OUT_DIR`;
include the resulting package file inside a module.

`Greeter` implements the generated `greeter_drpc::Greeter` trait. Its `greet`
method receives a typed request and explicit `Ctx`; it returns either a typed
response or a peer-visible `Status`. Register the implementation in a `Mux`
before wrapping that router in `Arc`. Pass each accepted Tokio transport and
the router to `serve_connection`.

On the client, connect a transport, call `Client::attach`, then construct the
generated `GreeterClient` from a clone of that connection. Call `greet` with a
borrowed request. Keep the raw connection handle for orderly shutdown. Multiple
generated clients can share that handle, but their RPCs queue because DRPC has
one active RPC per connection.

The example runs the client and server concurrently inside one process to make
it reproducible. In an application, the server listener and client connection
normally live in separate processes. Applications own the accept loop and the
set of connection tasks. To stop a server, stop accepting, cancel the shared
`ServerOptions.shutdown` token, and await those tasks.

For an independent project, copy the proto, build script and source, then add
normal dependencies on `drpc`, `prost`, `bytes`, and Tokio with `net`, `rt`,
`macros`, and `time` enabled. Add build dependencies on `drpc-build` and
`protoc-bin-vendored`. Until a release is published, point `drpc` and `drpc-build`
at the corresponding directories in this checkout. The checked-in example
manifest shows the complete dependency setup.

Set deadlines or cancellation tokens with the generated client's
`with_options(CallOptions)` method. For streaming services, see the four-shape
fixture in `conformance/proto/echo.proto` and its implementation in
`conformance/src/fixture.rs`. Raw streams and owned halves have documented
drop behavior in the root README. For encrypted transports, run
`cargo run -p drpc-conformance --example tls`; certificate verification stays
enabled and TLS remains outside the core runtime dependency graph.
