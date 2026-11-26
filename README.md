# DRPC for Rust

A Tokio implementation of the DRPC protocol, tested against Go DRPC at
`8bb742481cf5b1b30e73287e61a75173b81f4a39`. Requires Rust 1.100 (edition 2024).
This is a pre-release implementation; see `docs/progress.md` for remaining
release gates rather than assuming production readiness from passing examples.

The `drpc` crate moves owned `bytes::Bytes` over any Tokio `AsyncRead + AsyncWrite`
transport. It supports unary and streaming RPCs, metadata, deadlines, explicit
cancellation, soft-cancel grace, and bounded shutdown. One RPC is active per
transport; cloned clients queue their calls. The core does not create listeners
or enable Tokio's `net` feature.

Run the byte-oriented echo example:

```
cargo run -p drpc --example echo
```

Use `Client::attach(io, ConnectionOptions::default())`, then
`client.unary(path, CallOptions::default(), bytes).await` or `client.open(...)`.
A raw stream supports `send`, `recv`, `close_send`, `close`, `send_error`, `cancel`,
and `finish`. `split()` returns owned halves usable in separate spawned tasks.
Dropping either half alone leaves the other usable; dropping the last half
requests cancellation. Dropping a receiving half discards subsequent messages.

`recv` returns `Ok(None)` at receive EOF. Call `finish` separately for terminal
status: remote CloseSend and remote Close are observably different. Finish is a
wait, not a request to close either direction. Close your sending side and drain
responses before awaiting clean completion.

## Cancellation and shutdown

Accepted output belongs to the driver. Dropping a `send`, `close_send`, `close`,
or `send_error` future after enqueue does not undo it or corrupt framing.
Dropping `recv` before it returns consumes no message. A `unary` future owns its
stream; dropping it requests cancellation of an activated call, including while
awaiting response completion. Dropping `open` skips a queued request or cancels
an activated call. Use `CallOptions.cancellation` and
`CallOptions.deadline` to express cancellation intent explicitly.

Soft cancel is off by default, matching Go. Enable `soft_cancel` and optionally
`soft_cancel_grace` in `ConnectionOptions`. Positive grace stops new writes,
finishes only the current frame, then sends Cancel with a new message ID. Grace
also bounds the Cancel write itself. Before Invoke finishes, cancellation always
destroys the transport. Sticky write failures never permit connection reuse.
With zero grace, Rust additionally bounds an idle Cancel write by
`cancel_write_timeout`; Go does not provide that bound when its grace is zero.

`client.shutdown().await` rejects new/queued calls and drains the active call
within `shutdown_grace`. `abort` is immediate and out of band. On the server,
stop accepting connections, cancel the shared `ServerOptions.shutdown` token,
and await your connection tasks. Dropping `serve_connection` aborts its driver
and handler. Explicit shutdown waits for handler cleanup.
Idle orderly closure also attempts transport shutdown within the remaining grace,
allowing TLS to send `close_notify`; expiry still releases the transport.

For a verified TLS transport example, run
`cargo run -p drpc-conformance --example tls`. It generates a temporary localhost
certificate and explicitly trusts it in the example client. Use your deployed
certificate and trust configuration in an application; verification remains
enabled. TLS dependencies are confined to this example's dev dependencies.

## Observability

Set `ConnectionOptions.observer` to an `Arc<dyn drpc::observe::Observer>` for
borrowed lifecycle and wire-byte events. Call start includes the borrowed RPC
path and local client/server role; completion includes elapsed time through I/O
and handler cleanup. Paths are not retained for completion. Delivery itself does
not allocate, and disabled instrumentation does not read the clock.
Observers run synchronously, so they must not block or panic. Read counts include
read-ahead and headers; they are connection totals, not per-RPC payload sizes.
Soft-cancel outcome events distinguish clean reuse, busy fallback, cancellation
before Invoke, timeout, and interrupted cancellation for metrics counters.
With the optional `tracing` feature, attach
`drpc::observe::TracingObserver { connection: your_connection_id }` to emit
structured lifecycle events at DEBUG and byte counts at TRACE. The provided
tracing sink records UTF-8 paths, roles, elapsed time and remote status codes;
it omits non-UTF-8 paths, payloads, metadata and peer error text.

## Generated messages and services

For a complete generated client/server project, follow
[the tutorial](docs/tutorial.md) or run `cargo run -p drpc-hello`.

Use `drpc-build` as a build dependency and `prost`, `bytes`, and `drpc` as normal
dependencies. In `build.rs`:

```rust,ignore
drpc_build::compile_protos(&["proto/echo.proto"], &["proto"])?;
```

`drpc_build::configure()` returns a Prost Config for extern paths, attributes,
protoc location, and other customization. Install protoc or supply a vendored
binary through `protoc_executable`. Include the generated package file from
`OUT_DIR`. Service `Echo` produces `echo_drpc::EchoClient`, trait
`echo_drpc::Echo`, and `echo_drpc::register`. Generated bindings require the
runtime's default `server` feature. Clients support `with_options(CallOptions)`.

Server traits use native Rust future-returning methods; implement them with
`async fn`. Omitted methods return status code 12. Typed stream wrappers live
in generated code, keeping Prost out of the runtime. See `conformance/proto` and
`conformance/src/fixture.rs` for all four shapes and keyword/extern-path cases.
Generated source uses Prost's formatter; checked-in API snapshots are normalized
with rustfmt to keep review focused on API changes.

## Verification

```
./scripts/prepare-go.sh
DRPC_INTEROP=required cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
```

`conformance/README.md` explains pinning and regeneration. `fuzz/README.md`
contains sanitizer-instrumented fuzz commands. The protocol and hardening
choices are in `docs/compatibility.md`; lifecycle rules are in
`docs/state-machine.md`. No unsafe Rust is used.
