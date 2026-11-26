# drpc-http

HTTP support lives outside the core DRPC transport. This crate exposes
metadata headers, content-type selection and grpc-web frame primitives. Unary Twirp and grpc-web dispatch use `service::Mux`. Opt-in generated service
registration uses `drpc_build::configure_http()`.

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

`service::Mux` accepts `http::Request<B>` where `B` implements
`http_body::Body<Data = Bytes>`. It invokes a registered async byte handler with
explicit context and `Encoding`, then returns `http::Response<body::Body>`.
It creates no loopback DRPC transport and spawns no task. The application owns its
HTTP server, request concurrency and timeouts. A dropped dispatch future or streaming body cancels
its context; handler completion and panic unwinding do too. Handler panics propagate
to the caller so the HTTP server can isolate them.

Registration paths match percent-decoded URL bytes. Methods are unrestricted and
content types match Go exactly. Malformed metadata is discarded, while metadata
count/byte limits reject the request. Request read failures use the stable message
`invalid HTTP request body`; Go's platform-specific I/O error strings are not
reproduced. Outgoing messages have an explicit cap (also capped at 4 MiB), including
Twirp responses which Go does not bound. Oversized peer error text is replaced by
a bounded generic error. Error caps below 256 bytes are invalid configuration.

Binary response bodies keep a five-byte grpc-web header inline and retain the
original payload `Bytes`. Their `Data` implements `Buf`, including vectored chunks;
there is no concatenation buffer or allocated frame list. Text responses allocate
their encoded output. This does not imply allocation-free dispatch: handler future
erasure, context cancellation, headers and decoded requests have their own costs.

The conformance test integrates this body directly with Hyper and Tokio TCP, sends
72 requests over one connection, and compares the complete responses with Go. Hyper
is only a test dependency; applications may use another `http-body` implementation.

The local allocation baseline is six allocations per raw binary unary dispatch,
measured from a preconstructed request through response construction with empty
input and static output. It excludes networking and typed message conversion.
Draining the binary response body allocates nothing. The allocation benchmark
checks both the six-allocation ceiling and zero-allocation body emission.

`Mux::register_stream` supplies an owned `stream::Sender`. grpc-web returns a body
that owns and polls the handler future, with a one-message channel providing
backpressure. It does not spawn a producer task. The pending sender may own one
additional message, and the HTTP consumer owns any already-emitted frame. Dropping
the body drops the handler and its directly owned resources, closes the channel,
and signals context cancellation. Applications remain responsible for tasks they
spawn themselves. Handler panic releases this state before propagating, so a
caller that catches the panic cannot repoll a poisoned handler.

Messages queued before handler completion drain before the final status trailer.
An error after messages preserves those messages and produces an error trailer.
A sender retained outside a finished handler is closed. Twirp buffers the first
send, rejects a second with `EOF`, and discards buffered output when the handler
returns an error, matching Go's behavior for streaming methods on Twirp.

Streaming handlers begin running when their response bodies are polled. A timeout
around `Mux::handle` alone does not bound streaming execution or delivery: the HTTP
server must bound body consumption and drop the body on expiry. Streaming bodies
have an unknown size hint until exhausted and may return a local I/O error during
text encoding or trailer construction; such a body must be discarded.

Thirty-six Go streaming cases cover empty/one/multiple messages and terminal
errors across binary/text/JSON content types. A reused Hyper TCP connection runs
those cases, then proves incremental delivery by gating the handler's second send
on client receipt of its first. The allocation benchmark emits 1,024 static binary
messages and a trailer with four allocations after response construction (channel
and polling overhead); binary framing still needs no payload concatenation buffer.

For typed registration, replace `drpc_build::configure()` with
`drpc_build::configure_http()` in the application build script and add `drpc-http`
to its runtime dependencies. Generated `register` and `register_http` accept the
same service trait implementation. Unary and server-streaming HTTP methods call
that implementation directly. Client-streaming and bidirectional HTTP paths return
code 12; all four shapes remain available through the normal DRPC registration.

`register_http::<_, Codec>(&mut http_mux, service)` takes a stateless JSON codec
implementing `encoding::JsonCodec<Message>` for each unary/server-stream input and
output type. Protobuf encoding is generated automatically. Server send wrappers
use a function pointer for JSON conversion, without boxing an encoder per message.
Twirp checks its one-message limit before invoking the encoder on a second send.

The optional `json` feature supplies `encoding::SerdeJson`. For protobuf messages,
generate compatible Serde implementations with `pbjson-build` from the same Prost
descriptor set; plain `Serialize`/`Deserialize` derives do not provide the complete
protobuf JSON mapping. The conformance build script demonstrates descriptor
registration and including generated implementations. Applications using well-known
types must configure their pbjson-compatible types and Prost extern paths too.

`SerdeJson` bounds input and encoded output at 4 MiB. Encoding first counts bytes,
then reserves one output buffer; both passes enforce the cap. It performs no
intermediate JSON tree conversion. A custom serializer runs twice and may itself
allocate or change its output. The string allocation benchmark measures one output
allocation and no reallocations. JSON parse error messages are codec-specific;
JSON whitespace and object ordering need not match Go byte for byte.

Thirty-six typed Go HTTP fixtures cover empty/binary/Unicode payloads, unary and
server-stream methods, and all six content types. Tests compare response statuses,
content types, binary payloads, frame order and trailers; JSON payloads are compared
as values. Compile fixtures include services named `C` and `T`, imported and external
types, and default/generated HTTP snapshots under denied compiler warnings.
