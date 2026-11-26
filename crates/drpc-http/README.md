# drpc-http

HTTP support lives outside the core DRPC transport. Currently this crate exposes
`metadata` primitives for the repeated `X-Drpc-Metadata` header. Twirp and grpc-web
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
