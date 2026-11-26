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

`status::Failure` borrows numeric status, optional raw Twirp code bytes and raw
message bytes. Named codes take precedence in the textual error code; numeric
codes remain opaque and are not automatically mapped to Twirp names. Twirp errors
return the corresponding HTTP status with an `application/json` body. grpc-web
failures retain their numeric status (zero becomes 2) inside a trailer frame and
leave the HTTP status at 200.

Both status encoders preflight the complete encoded length before reserving or
modifying the caller's vector. An insufficient cap leaves prior output intact.
They allocate nothing when the output has sufficient capacity. Twirp JSON matches
the oracle's Go formatting, HTML escaping and per-invalid-byte replacement;
grpc-web trailer values preserve binary bytes while replacing CR/LF and trimming
ASCII spaces/tabs at the ends. Those trailer values are body data, not HTTP header
values. The Go oracle covers 117 responses, including every standard Twirp name,
opaque numeric codes, malformed UTF-8 and binary named codes.

`RequestReader<R>` owns a Tokio `AsyncRead` transport and decodes a single HTTP
request. It preserves partial reads across cancellation and returns `None` after
successful delivery. Errors are terminal; retries return the same error kind.
Twirp requires body EOF. grpc-web reads its first frame, ignores flags and does
not process subsequent frames; this is the unary/server-stream request contract,
not a client-streaming API. Message encoding remains the service's responsibility.

Message input is capped at 4 MiB or a smaller configured limit. Unlike Go's Twirp
reader, oversized bodies are rejected instead of silently truncated. Text input
has a separate default 8 MiB cap including CR/LF, preventing unlimited whitespace
from consuming work. Base64 accepts Go's nonzero unused padding bits. Fixed scratch
buffers stay inline; empty frames allocate nothing and nonempty framed requests
allocate one payload buffer. Twirp buffer growth depends on chunk sizes. Reading
ahead can consume trailing text bytes; `into_inner` does not replay them.

The caller owns deadlines and cancellation. No task is spawned, and bounded poll
work yields even for an always-ready whitespace source. Tests check every split
of a sample header/payload/text request, terminal errors and size bounds; 260 Go
fixtures compare valid and malformed requests across five transport chunk sizes.
