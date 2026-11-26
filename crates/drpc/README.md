# drpc

A Tokio implementation of the DRPC wire protocol. One connection carries one
active RPC; concurrent callers queue. The byte-oriented runtime supports unary,
client-streaming, server-streaming and bidirectional calls, owned send/receive
halves, metadata, deadlines and soft cancellation.

The connection driver owns partial reads and writes. Dropping an accepted send
future leaves the operation running; it does not cancel the RPC. Use the stream's
`cancel()` method for cancellation. `finish()` waits for terminal status and
outstanding transport operations, or transport drop during hard teardown.

Receive delivery is bounded. If the application stops calling `recv()`, the
driver stops reading once delivery capacity fills. Peer Cancel, Close and Error
packets behind unread messages therefore wait too; `finish()` does not drain
messages. Continue receiving while awaiting peer completion, or explicitly
cancel the call. Outbound sends and local cancellation/deadlines still progress
while receive delivery is blocked.

`Client::attach` accepts an owned Tokio `AsyncRead + AsyncWrite` transport. Use
`Mux` and `serve_connection` for raw byte handlers. The crate-level API docs
include a complete, tested in-memory echo example.

The default `server` feature includes routing and server support. Disable default
features for a client-only build. `stats` and `tracing` are opt-in. Pooling, HTTP
adapters and migration routing live in separate crates. `drpc-build` generates
Prost clients and service traits; protobuf dependencies stay outside this crate.

Requires Rust 1.100 or newer. This is an unreleased implementation under
compatibility and release verification, not a declared release candidate.
Distributed under the MIT license included in this package.
