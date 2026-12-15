# A generated client and server

Run the [hello example](../examples/hello):

```sh
cargo run -p drpc-hello
```

It prints `Hello, Rust!` after a generated client calls the server over loopback
TCP. Rust 1.100 or newer is required. The example supplies `protoc` through a
vendored build dependency.

## Generate the bindings

`hello.proto` defines the package, request and response messages, and Greeter
service. `build.rs` configures Prost with the DRPC service generator. Cargo writes
the result under `OUT_DIR`; the application includes that file in a module.

For another project, copy the example's proto, build script and source. Add
`drpc`, `prost`, `bytes` and Tokio with `net`, `rt`, `macros` and `time` to normal
dependencies, and `drpc-build` and `protoc-bin-vendored` to build dependencies.
Until the crates are published, use path dependencies pointing at this checkout.
The [example manifest](../examples/hello/Cargo.toml) shows the full setup.

## Serve calls

Implement `greeter_drpc::Greeter`. Its `greet` method takes a typed request and
`Ctx`, then returns a response or `Status`. Register the service in a `Mux`,
wrap the router in `Arc`, and pass it with each accepted Tokio transport to
`serve_connection`.

The application owns the listener and connection tasks. To shut down, stop
accepting, cancel `ServerOptions.shutdown` and await those tasks.

## Make calls

Connect a transport, call `Client::attach`, and give a clone to `GreeterClient`.
Call `greet` with a borrowed request. Keep the raw connection handle for shutdown.
Generated clients can share a connection, but calls queue because DRPC runs one
RPC at a time on it.

Calls on a configured client and its clones share a cancellation token and an
absolute deadline. The example makes one call. If you reuse a client, set
fresh options on a clone immediately before each call to give it five seconds,
including time in the queue.

```rust
let mut options = drpc::CallOptions::default();
options.deadline = Some(tokio::time::Instant::now() + std::time::Duration::from_secs(5));
let reply = client.clone().with_options(options).greet(&request).await?;
```

For streaming, see [echo.proto](../conformance/proto/echo.proto) and its
[implementation](../conformance/src/fixture.rs). The [main README](../README.md)
explains stream and future drops.

The example runs both endpoints in one process. TLS also works through the same
transport API:

```sh
cargo run -p drpc-conformance --example tls
```
