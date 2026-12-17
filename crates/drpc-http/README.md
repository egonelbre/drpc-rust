# drpc-http

Twirp and grpc-web support for DRPC services. Use `service::Mux` with an HTTP
server, or `drpc_build::configure_http()` to generate typed registration.
The crate does not own a listener or spawn handler tasks.

## Handlers

`Mux::handle` takes an `http::Request<B>` where
`B: http_body::Body<Data = Bytes> + Unpin` and
`B::Error: std::error::Error + Send + Sync + 'static`. Awaiting it returns
`std::io::Result<http::Response<body::Body>>`.
Byte handlers receive a context and an `Encoding`. The application provides the
HTTP server, request concurrency limits and timeouts. Hyper is used in tests.

Paths match percent-decoded URL bytes; malformed path escapes return HTTP 400.
Methods are unrestricted. `Protocol::from_content_type` matches Go's content
types exactly. Unknown types, including parameterized JSON and
`application/protobuf`, fall back to Twirp with an `application/proto` response.
Message conversion belongs to the handler's encoding.

Malformed metadata is discarded; metadata count and byte limits reject the
request. Read errors use the message `invalid HTTP request body`.
Dropping dispatch or a response body cancels its context. Handler completion
and panic do too; panics propagate to the HTTP server.

Binary bodies keep frame headers inline and retain the original payload
`Bytes`. Their data implements `Buf` with vectored chunks. Text bodies allocate
base64 output. Set timeouts on body consumption as well as `Mux::handle`, since
streaming handlers run when the body is polled.

## Streaming

`Mux::register_stream` gives the handler a `stream::Sender`. For grpc-web, the
response body polls the handler through a one-message channel. A blocked sender
can hold one more message. Dropping the body drops the handler and closes the
channel; tasks spawned by the application remain its responsibility.

Queued messages drain before the final status trailer, including when the
handler returns an error. Senders retained after handler completion are closed.
Streaming bodies have an unknown size until exhausted. Discard a body that
returns an I/O error during text encoding or trailer construction.

Twirp buffers the first message and rejects a second send with `EOF`. If the
handler returns an error, Twirp discards the buffered message and sends the
error instead, as Go does.

## Generated services

Use `drpc_build::configure_http()` in `build.rs` and add `drpc-http` to runtime
dependencies. Generated `register` and `register_http` use the same service
trait. HTTP supports unary and server-streaming methods; client-streaming and
bidirectional HTTP methods return code 12.

`register_http::<_, Codec>(&mut mux, service)` takes a stateless
`encoding::JsonCodec<Message>` for each input and output type. Protobuf encoding
is generated automatically. JSON send wrappers use function pointers rather
than allocating an encoder for each message.

The optional `json` feature provides `encoding::SerdeJson`. For protobuf JSON,
generate Serde implementations with `pbjson-build` from the Prost descriptor
set. Plain Serde derives do not implement the full protobuf JSON mapping.
Well-known types also need matching pbjson types and Prost extern paths.
The conformance build script has an example.

`SerdeJson` limits input and output to 4 MiB. Generated handlers also apply
the configured response limit during encoding. Custom codecs can override
`JsonCodec::encode_with_limit` to check the bound before allocation. The
default implementation checks the encoded bytes.

`SerdeJson` counts bytes before
reserving the output buffer and checks the limit again while writing. Custom
serializers run twice. The bound covers the JSON output buffer. Serializers
can allocate temporary storage even during the counting pass. For example,
pbjson encodes a bytes field into a temporary base64 string before passing
it to Serde. JSON whitespace, key order and parse errors can differ
from Go; tests compare JSON values.

## Requests and limits

`Mux` decodes one request per call. Twirp waits for EOF. grpc-web reads the
first frame and ignores request flags and later frames, matching Go's unary and
server-streaming request handling.

`service::Options::request` holds `service::Limits`. Payloads are limited to
4 MiB or a smaller configured cap. Oversized Twirp bodies fail instead of being
truncated as in Go. Text input has a separate 8 MiB default cap, including
CR/LF. Base64 accepts nonzero unused padding bits, as Go does. Rust also
accepts separately padded segments within a payload regardless of read
boundaries. Go can reject those segments when data after padding reaches
its decoder in the same batch. The caller sets
deadlines. The decoder yields periodically, even when an input of endless
whitespace is always ready.

Twirp handlers can retry a smaller first response after a size rejection.
A codec failure ends further sends, and a second send after success returns
EOF. Outgoing messages must fit the configured cap, up to 4 MiB. grpc-web messages
must be strictly smaller than 4 MiB. Error caps below 256 bytes are invalid.
If an error message is too large, the mux replaces its text while keeping the
code; if the code name itself will not fit, it sends a generic error.

## Metadata and framing

`metadata::encode_entry` appends escaped bytes to a reusable vector.
`decode_entry` borrows plain fields and allocates once per escaped field.
`decode` checks collection limits before allocating, shares plain input buffers
and keeps the last value for duplicate keys. Shared fields keep their input
buffers alive.

The first `=` separates key and value; a missing `=` means an empty value.
`+` stays a plus and percent escapes may decode to non-UTF-8 bytes. Invalid
escapes return an error, including inputs that panic in the pinned Go parser.

`grpc_web::decode` borrows a complete frame or reports incomplete input. It
checks lengths once the five-byte header is available. Incoming payloads may
be exactly 4 MiB. Flags are preserved, but no compression is performed.

`Frame` stores its header inline and borrows its payload. Binary writes keep
them separate; text writes use stack buffers and pad each frame separately.
The synchronous writer handles short writes. Discard the response after any
write error.

`status::Failure` borrows a numeric code, optional Twirp name and message bytes.
Twirp names take precedence over numeric codes and select the HTTP status.
Numeric codes are not mapped to names. grpc-web keeps HTTP 200 and puts the
numeric code in its trailer, replacing zero with 2.

Status encoders check the full length before changing the output vector.
Twirp uses Go's JSON escaping, including replacement of each invalid UTF-8
byte. grpc-web trailer values preserve binary data, replace CR/LF and trim
surrounding spaces and tabs. Trailers are body data, not HTTP headers.

## Tests

The conformance crate compares metadata, framing, errors, request parsing and
complete HTTP exchanges with Go, including generated protobuf and JSON calls.
Run allocation checks with:

```sh
cargo bench -p drpc-http --bench allocations
```

Reused metadata, frame and status writes allocate nothing. Binary body emission
keeps the payload buffer; dispatch, contexts and handler storage still allocate.
