# ![DRPC](logo.png)

A Rust implementation of [DRPC](https://github.com/storj/drpc), using Tokio.
Supports unary, client-streaming, server-streaming and bidirectional RPCs over
transports implementing `AsyncRead + AsyncWrite + Unpin + Send + 'static`.

Requires Rust 1.100 or newer. Not yet released. See the
[documentation](docs/README.md) for guides, compatibility notes and test results.

## Getting started

Run the byte-oriented echo example:

```sh
cargo run -p drpc --example echo
```

For protobuf clients and servers, follow the [tutorial](docs/tutorial.md) or run:

```sh
cargo run -p drpc-hello
```

The workspace contains:

| Crate | Purpose |
|---|---|
| [drpc](crates/drpc/README.md) | Connections, streams and byte handlers |
| [drpc-build](crates/drpc-build/README.md) | Protobuf clients and service traits |
| [drpc-pool](crates/drpc-pool/README.md) | Connection pooling and lazy dialing |
| [drpc-migrate](crates/drpc-migrate/README.md) | Serve DRPC and other protocols on one port |
| [drpc-http](crates/drpc-http/README.md) | Twirp and grpc-web handlers |

## Connections and streams

`Client::attach(io, ConnectionOptions::default())` takes ownership of a transport.
Use `client.unary(path, options, bytes).await` for one request and response, or
`client.open(path, options).await` for a stream. Payloads are `bytes::Bytes`.
Each connection runs one RPC at a time; concurrent callers queue.

Streams provide `send`, `recv`, `close_send`, `close`, `send_error`, `cancel`
and `finish`. `split()` returns owned halves for use in separate tasks. Dropping
one half leaves the other usable. Dropping the last client half cancels the call.
Server handlers can drop both halves and still return a status.
Dropping the receive half discards later messages.

`recv()` returns `Ok(None)` when receiving ends. `finish()` waits for the call's
result and I/O cleanup. It does not close the sending side or drain messages:
close your sending side and receive the remaining replies before waiting for
normal completion.

## Cancellation and shutdown

The connection driver owns accepted writes. Dropping a `send`, `close_send`,
`close` or `send_error` future after it enters the queue leaves that operation
running. Dropping a pending `recv` consumes no message. Dropping `unary` cancels
its call; dropping `open` removes a queued request or cancels an active call.
Set `CallOptions.cancellation` or `CallOptions.deadline` to cancel explicitly.

Soft cancel is off by default. Enable `ConnectionOptions.soft_cancel` to keep
connections after cancellation. A positive `soft_cancel_grace` lets the current
frame finish before sending Cancel and bounds the Cancel write. With no grace,
a busy write closes the connection; an idle Cancel write has a separate
`cancel_write_timeout`, which defaults to 100 ms. Cancelling a queued call
leaves the connection open. After the driver admits a call, cancellation
before Invoke finishes closes the connection. A write error also closes it.

`client.shutdown().await` rejects queued and new calls, then lets the active
call finish within `shutdown_grace`. `abort()` closes immediately. On a server,
stop accepting connections, cancel `ServerOptions.shutdown` and await the
connection tasks. Dropping `serve_connection` aborts its driver and handler.

Orderly shutdown gives the transport time to close, including a TLS
`close_notify`. The TLS example uses a temporary localhost certificate:

```sh
cargo run -p drpc-conformance --example tls
```

## Observing calls

Set `ConnectionOptions.observer` to an `Arc<dyn drpc::observe::Observer>`.
Callbacks report call start, completion, cancellation and connection byte counts.
Start events borrow the RPC path; completion events include time spent in I/O
and handler cleanup. Callbacks run synchronously and must not block or panic.
Without an observer the driver skips timing calls for events and allocates
no event data. Connection byte counts include headers and read-ahead. The
optional `stats` feature records per-path payload totals.

## Tests

```sh
./scripts/prepare-go.sh
DRPC_INTEROP=required cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
```

See [conformance](conformance/README.md) for Go comparisons,
[fuzzing](fuzz/README.md) for sanitizer runs and the
[state machine](docs/state-machine.md) for stream rules.

## License

MIT. See [LICENSE](LICENSE).
