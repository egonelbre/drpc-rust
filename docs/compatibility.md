# Go compatibility

Tests use Go DRPC at `8bb742481cf5b1b30e73287e61a75173b81f4a39`, recorded in
[`conformance/go-pin`](../conformance/go-pin). The setup script builds that
revision rather than whichever branch is checked out. See
[conformance](../conformance/README.md) for the commands and fixtures.

One connection carries one active RPC. Metadata and status messages preserve
arbitrary bytes. Rust's core uses Tokio and `bytes::Bytes`; protobuf encoding
belongs to generated bindings.

Unary calls check the request and CloseSend writes even if the peer replies
early. After those writes succeed, they return the first response, as Go's
`Invoke` does. Extra response messages and later peer status do not
replace that response. Closing the stream after the response does nothing
once the peer has ended it. On a live stream, a failed Close fails the
call, as in the pinned Go revision.

Generated client-streaming `finish()` keeps a received response even if
the final Close fails, matching Go's separate receive and cleanup steps.
The failed write still ends the connection. If the peer half-closes
without a response, `finish()` reports the call's terminal error, or
`missing response` if the call otherwise succeeded. Both unary calls and
`finish()` wait for local I/O cleanup, including pool return, without
requiring peer EOF.

On the Go `perf` branch, a successful `drpcconn.Conn.Invoke` can defer
Close until the next flush or a timer fires. A peer CloseSend
can make that write unnecessary. If the deferred write fails, the caller
may already have its response. Rust reads available packets before Close
and waits for any remaining Close write and flush. This keeps failures
with the call that issued the write and leaves no pending Close on a
connection returned to the pool. Both peers can finish once they have
exchanged CloseSend.

## Cancellation

Soft cancel is off by default. When enabled:

- Cancellation before the client's Invoke completes closes the connection.
- With no grace, a busy write closes the connection immediately.
- With positive grace, new writes stop, the current frame finishes and Cancel
  gets a new message ID. Grace covers the wait and Cancel's write and flush.
- Write failure or timeout closes the connection. A failed writer cannot be
  reset and reused.

The later Go fixes through local branch commit `b9368e9` were also reviewed.
Rust uses the same 100 ms default for an idle Cancel write as Go's `4e43996`;
`cancel_write_timeout` can override it. This does not change the oracle pin.

| Later Go fix | Rust behavior |
|---|---|
| Early errors during send or flush (`449a8e1`, `8744e9f`) | Unary returns the peer's status; receive does not perform a caller-side flush. |
| Close before Invoke (`8d9dbaa`) | Typed unary encodes before opening; raw streams are returned only after Invoke flush. Canceled setup closes the transport. |
| Cancel racing pool return (`598f067`, `56e8fc4`, `b9368e9`) | Finish and pool readiness wait for I/O cleanup. The old token cannot cancel a newer call. |
| Cancel reason lost during close (`0e7d5fa`) | The driver keeps the cancellation reason when closing and replying to pending commands. |
| Cancellation during Invoke setup (`292f15d`) | Open reports cancellation directly, without exposing a send-closed result. |

Rust has no equivalent of Go's context-hold API. One driver owns transport I/O,
and terminal status is separate from completion. A handler that stops receiving
also delays peer Close and Cancel behind unread messages; it should return
rather than wait only for peer cancellation.

## Wire parsing

Canonical wire output matches Go. The readers differ in these cases:

- Maximum frame overhead is 31 bytes for three full-width varints and a header.
  Go's buffer guard uses 28 bytes.
- Rust rejects a tenth varint byte greater than 1. Go accepts terminating bytes
  2 through 127 after shifting the overflowing bits out.
- Rust does not wrap the minimum message ID after `u64::MAX`. It accepts a new
  stream but rejects replay on the exhausted stream. Go wraps to zero.
- Rust checks advertised frame lengths before reading the body and caps input
  allocation. Go checks its entire read buffer before parsing. This can
  reject valid packets when a read includes bytes from the next frame.
  With a 4096-byte limit, two frames carrying 4096 and 64 bytes pass with
  one-byte reads but fail in Go with 4096-byte reads.

Metadata decoding uses the last value for duplicate keys. Encoding sorts keys;
Go's randomized map order has the same meaning. Rust servers reject metadata
packets with more than 4096 entries, including repeated keys, to bound work
per packet. Go and the standalone Rust decoder have no entry-count limit.

Status messages stay as bytes,
with lossy UTF-8 only for display. Short status payloads produce Go's synthetic
invalid-data status.

Unknown methods return code 0 with Go's quoted path, for example
`protocol error: unknown rpc: "/x"`. Generated methods without implementations
return code 12 (`UNIMPLEMENTED`). The quoting table comes from the oracle's
Go toolchain and includes unassigned scalars, noncharacters and invalid UTF-8.

A handler error longer than `max_message_size` is truncated to fit. Go sends
it in full and lets the peer reject it, closing the connection.

## HTTP

HTTP metadata keeps literal `+`, splits on the first `=`, permits binary percent
escapes and keeps the last duplicate key. Invalid escapes return an error,
including percent-only fields that panic in the pinned Go parser. The HTTP mux
discards malformed metadata as Go does; exceeding count or byte limits rejects
the request.

Protocol selection, decoded paths and unrestricted methods follow Go.
Malformed path escapes return HTTP 400. Request read failures use
`invalid HTTP request body` rather than Go's platform-specific I/O messages.

Twirp bodies exceeding the input limit are rejected rather than truncated.
grpc-web accepts payloads up to 4 MiB inclusive and ignores request flags.
Text requests also cap encoded bytes, including CR/LF. HTTP accepts one request
message for unary or server-streaming calls; it does not support client streaming.

Rust caps outgoing Twirp messages and error text. Oversized error messages use
replacement text while retaining their code; a code name that cannot fit falls
back to a generic error. grpc-web output messages must be smaller than 4 MiB.
JSON payloads are compared as values because whitespace and key order can vary.

## Statistics and versions

Successful payload totals match Go. Failed-write totals can differ: Go counts
frames passed to its buffered writer, while Rust counts the first transport
write attempt. Neither count confirms peer receipt. See [statistics](stats.md).

[`compatibility.json`](../conformance/compatibility.json) records crate versions,
MSRV, edition, Go revision, fixture version and release status. Tests compare it
with Cargo metadata and the oracle pin. Fixture version 1 names the current JSON
schemas; adding rows does not change it, but changing required fields or their
meaning does.
