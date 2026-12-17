# drpc

DRPC connections and streams over Tokio `AsyncRead + AsyncWrite` transports.
Supports unary and streaming RPCs, metadata, deadlines and soft cancellation.
One RPC runs at a time on each connection; concurrent callers queue.

Use `Client::attach` for a client, or `Mux` and `serve_connection` for byte
handlers. The crate documentation includes an in-memory echo example.
`drpc-build` generates protobuf clients and service traits.

On a manually built Tokio runtime, call `enable_time()` for deadlines, soft
cancellation, graceful shutdown and transport closes that need to wait.
An immediate transport close on peer EOF needs no timer.

Generated streaming clients give failed requests 100 ms of wall time for
cleanup, even on runtimes without Tokio time. If cleanup blocks, the shared
`futures-timer` helper thread supplies the timeout. Pending writes and pool
return can finish after the client requests cancellation and returns the error.

The driver owns partial reads and writes. Dropping an accepted send future
leaves the send running. Use `cancel()` to cancel the call. `finish()` waits
for the call's result and pending I/O, or for the transport to be dropped if
it cannot be reused.

If the caller stops receiving, the driver stops reading when the receive queue
fills. Later peer Cancel, Close and Error packets wait behind those messages.
Continue receiving or cancel the call; `finish()` does not drain messages.
Sends, local cancellation and deadlines still run while receiving is blocked.

The default `server` feature includes routing and server support. Disable it
for a client-only build. `stats` is optional. Pooling, HTTP and
migration routing have separate crates; the core has no protobuf dependency.

Requires Rust 1.100 or newer. Not yet released. Licensed under MIT.
