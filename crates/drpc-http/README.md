# drpc-http

HTTP support lives outside the core DRPC transport. This crate exposes
metadata headers, content-type selection and grpc-web frame primitives. Twirp and grpc-web
request dispatch are still being implemented; there is no HTTP service yet.

`metadata::encode_entry` appends into a reusable byte vector. It escapes binary
bytes and whitespace so the result survives HTTP header validation and trimming.
`decode_entry` borrows unescaped fields and allocates once per escaped field.
`decode` builds DRPC metadata from `Bytes` entries with explicit aggregate-byte
and entry-count limits. It validates the entire collection before allocating,
shares unescaped input buffers, and applies last-value-wins duplicate handling.
Retaining shared fields can keep their original buffers alive.

As in Go, `+` remains a literal plus, a missing `=` means an empty value, the first
`=` separates key and value, and percent decoding permits non-UTF-8 bytes. Invalid
escapes return an error. Go's HTTP wrapper discards metadata on a parsing error;
callers can reproduce that policy explicitly. Some malformed inputs (such as a
percent-only field) panic in pinned Go's size calculation; Rust rejects them.

The pinned Go oracle supplies 269 cases including all escaped byte values,
duplicates, binary strings and malformed escapes. The allocation benchmark checks
reused writes, borrowed reads and rejection without allocation. `http_metadata`
fuzzing checks arbitrary input, HTTP-safe round trips and collection parsing.

`Protocol::from_content_type` matches Go's content types exactly. Unknown types,
including parameterized JSON and `application/protobuf`, fall back to Twirp with
an `application/proto` response. JSON/protobuf message conversion belongs to the
service encoding, not to these framing primitives.

`grpc_web::decode` borrows a complete binary frame or reports incomplete input.
It rejects oversized lengths as soon as five header bytes are available. Go
accepts incoming payloads up to 4 MiB inclusive and ignores request flags; Rust
preserves those flags for callers. No compression is performed. Outgoing message
frames use Go's strictly-less-than-4-MiB cap. Trailer frames take an explicit cap.

`Frame` stores its header inline and borrows its payload. Binary writes send the
header and payload separately; text writes use fixed stack scratch and emit base64
padding per frame. The synchronous writer handles short writes; any I/O error
requires discarding that response. Async HTTP bodies will consume encoded buffers
or the separate header and payload through Tokio-aware APIs. There is no temporary
heap allocation in framing or text encoding. The output writer owns any storage
allocation. Fifty Go handler fixtures and boundary/short-write tests cover these
behaviors; the warmed allocation benchmark checks both binary and text output.
