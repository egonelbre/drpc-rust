# Conformance

Run from the repository root:

```
./scripts/prepare-go.sh
DRPC_INTEROP=required cargo test -p drpc-conformance
```

The setup script archives the exact pin from `../drpc` (or `DRPC_GO_SOURCE`),
then builds the Go oracle without modifying that checkout. Missing live-oracle
binaries fail when `DRPC_INTEROP=required`. Checked-in golden vectors always run.

Regenerate and verify the vectors:

```
./target/conformance/go-oracle vectors > conformance/vectors/wire.jsonl
./target/conformance/go-oracle states > conformance/vectors/states.jsonl
./target/conformance/go-oracle pool > conformance/vectors/pool.jsonl
./target/conformance/go-oracle pool-clients > conformance/vectors/pool-clients.jsonl
./target/conformance/go-oracle stats > conformance/vectors/stats.json
./target/conformance/go-oracle migrate > conformance/vectors/migrate.jsonl
./target/conformance/go-oracle printable-ranges > crates/drpc/src/go_printable.rs
DRPC_INTEROP=required cargo test -p drpc-conformance
```

The 512 seeded vectors cover all 64 kinds, control flags, fragmented messages,
and IDs 1, 127, 128, 2^63-1, 2^63, and u64::MAX. Rust consumes each using
several chunk sizes. Rust emission is compared byte-for-byte and sent back
through Go's Reader. Metadata is compared as a decoded map; status messages
remain bytes. Malformed regressions are checked with both readers. Unknown-RPC status messages
are compared with the pinned Go mux for every Unicode scalar and all raw byte
values. The checked-in printable ranges come from the oracle toolchain's
`strconv.IsPrint`; normal Rust builds need neither Go nor a Unicode dependency.

The 72 state vectors come directly from the pinned Go `drpcstream.Stream`:
four send/receive half-close combinations, nine packet kinds and both control-bit
values. Rust exercises the same events through public streams over a duplex
transport. A terminal sentinel makes ignored-event processing observable; receive
and send outcomes, fatal protocol errors, delivered messages and terminal no-ops
are compared. Reusable Rust connections must complete another RPC afterward.
Live runs regenerate and compare these fixtures before using them; without Go,
the checked-in traces still execute. This tests remote stream transitions, not
the full manager or all concurrent local operations. Cancellation/grace and
shutdown races retain separate runtime and live interoperability tests.
Go has no public terminal-reason accessor. After receive EOF, send/receive
outcomes can mask the exact terminal status, so Rust's separate first-terminal
`finish()` assertions remain required; this oracle does not replace them.

The [Rust driver TLA+ model](tla/README.md) separately checks bounded admission,
accepted-send ownership, cancellation, frame boundaries and finish/reuse ordering.
Run `python3 scripts/check-tla.py --download` with Java installed. Its seven
positive configurations and nine negative checks describe Rust's single driver,
not Go's goroutines. The source mapping is manual; these results complement the
executable tests and do not establish implementation refinement. See the
[recorded verification](../docs/tla-verification.md) for exact scope and results.

The pool oracle runs 100 operations for each of 16 global/per-key limit
combinations, including disabled and unlimited caching. The pinned Go cache
chooses connections and evicts them; test connections supply only readiness and
close signals. Rust replays each trace with real clients and servers, asking
selected transports for their identity through an RPC. Every step compares the
selected ID and all closed connections. Traces cover busy-entry skipping,
release, FIFO eviction, closed entries and clearing followed by reuse. Expiration
uses separate paused-runtime tests; these traces do not model time or concurrent
pool operations.

The logical-client oracle adds 252 operations across 12 capacity policies. It
runs Go's actual `Get`, `Invoke`, `NewStream`, logical close and completion-return
monitor, with controlled underlying RPC completion signals. Rust replays the
same operations over real echo transports, comparing dial counts, error presence
and every logical handle's closed state after each step. It checks lazy dialing,
same-key sharing, concurrent checkout, completion-before-reuse, independent
logical close, and clearing without interrupting active streams. These fixtures
do not model Go context values or timing races; those differ from Rust's explicit
call options and cancellation/drop tests.

The stats fixture runs actual Go clients and servers over `net.Pipe`, including
metadata, four request sizes and a remote error. Rust repeats those calls with
three-byte frames and a 17-byte duplex transport. Client/server per-path payload
totals must match. Fault-path frame-attempt counting is tested separately; Go's
buffering can produce different failure totals (see `docs/compatibility.md`).

Migration fixtures run Go's actual `HeaderConn` and `ListenMux` over controlled
in-memory connections. Sixteen header cases cover standard/custom/binary/empty
headers, empty first writes and multiple writes. Thirty-six routing cases use
read chunks of 1, 2, 8 and 32 bytes for DRPC, HTTP/HTTP2-like, TLS-like, binary and
short-prefix inputs. Rust compares write counts, output bytes, route selection
and remaining bytes. These establish normal prefix compatibility; Rust's bounded
task/queue policy and async drop behavior have separate regression tests.

`http-metadata` records 269 results from pinned `drpchttp.Context`, including all
256 percent-escaped byte values. Oracle recovery records upstream panics as a
separate field; Rust must reject those inputs without panicking.

`http-framing` records 50 outputs from Go's actual HTTP handler across exact and
fallback content types, empty/short payloads and base64 scratch boundaries.
JSON encoding is passed through by the oracle to isolate framing; JSON message
conversion and HTTP service dispatch are separate work.

`http-status` compares 117 Twirp and binary/text grpc-web error responses from the
pinned Go handler. Fixture code names and messages use hex to preserve invalid
UTF-8. Expected Twirp bodies include the installed Go JSON encoder's formatting;
changing the oracle Go toolchain can expose JSON formatting drift independently
of the pinned DRPC source. The fixture module selects Go 1.27.2 when the installed
compiler is older, while retaining its existing Go language version. Go's default automatic toolchain
selection handles this; with `GOTOOLCHAIN=local`, install a compatible compiler
first. Go 1.26 escapes replacement characters for invalid UTF-8 differently from
the recorded Go 1.27 output. This requirement belongs to the dev-only oracle,
not to Rust consumers or the DRPC wire protocol. Mismatches report the first
changed JSONL row while preserving the exact byte comparison, including newlines. An
independent coverage test requires all 23 named-code inputs in all three response
formats. The Go generator gives each saved name its own storage; retaining the
range variable's address under Go 1.19 semantics would alias every named case to
the last name and silently lose coverage.

`http-request` records 260 calls to Go HTTP stream `MsgRecv`, with passthrough
message encoding to isolate body decoding. Five read chunk sizes cover binary
flags and bounds, truncated headers/payloads, base64 padding, whitespace and
trailing text. Rust tests separately cover the intentional Twirp oversize
rejection and encoded-text work limit.

`http-service` supplies 72 complete unary exchanges with exact/fallback content
types, decoded paths, duplicate/binary metadata, malformed metadata discard and
RPC errors. Rust checks both direct dispatch and a real Hyper/Tokio TCP connection
reused for all 72 calls. Message encoding is intentionally passthrough at this
byte-handler seam; generated protobuf/JSON bindings remain separate work.

`http-stream` compares 36 server-streaming exchanges across six content types,
zero/one/three messages, and success/error completion. It includes Twirp's second
send `EOF` behavior. A real TCP connection repeats the fixtures, then gates the
second message on client receipt of the first to detect accidental buffering of
the whole handler output. Codec conversion remains passthrough at this seam.

`http-typed` emits 36 exchanges through Go's generated Echo service and protojson
codec. `vectors/http-typed.jsonl` is checked by `generated_http`: binary data and
trailers are exact, JSON payloads are compared as values because protojson may vary
whitespace. Refresh with `target/conformance/go-oracle http-typed` after preparing
the pinned oracle. The optional HTTP generator is also compiled alongside the
normal generator with imported/extern/keyword and service-name collision cases.

`states-terminal` extends the 72 live/half-closed Go traces with 216 terminal
traces. Regenerate `vectors/states-terminal.jsonl` with the pinned oracle's
`states-terminal` command. Each trace starts with local close/error/cancel or
remote close/error/cancel, optionally after receive EOF, then applies each known
packet kind and unknown kind 63 with both control bits. Public Rust tests assert
first-result retention, unchanged peer status, terminal no-ops, and connection
reuse. Go's internal local terminal errors are classified by their exact text;
they have no exported sentinel and must not be mistaken for peer status codes.

`states-flush` records Go's remote Close/Error/Cancel outcomes while a buffered
packet's RawFlush is blocked in the underlying writer. Channels determine event
ordering. Regenerate `vectors/states-flush.jsonl` with the pinned oracle's
`states-flush` command. Rust's public stream tests independently gate poll_flush,
verify those send outcomes, and cover flush failure, interrupted prefixes,
connection reuse and cancel-flush timeout.

Long gates run separately from quick tests:

```
cargo test -p drpc-conformance --test stress --release -- --ignored
cargo bench -p drpc-conformance --bench resources
```

The stress test performs one million calls across 100 duplex connections,
including cancellation at three points and concurrent shutdown. The isolated
resource process warms up 100 TCP connections, then measures 10,000 connections
with orderly/abrupt teardown, soft-cancel reuse and handler deadlines. It checks
balanced driver/call/parked-handler counts, joined tasks, retained allocation,
resident memory and OS handle stability. See `docs/performance.md` for thresholds
and measured results; local runs do not establish cross-platform CI results.

`proto/collisions.proto` compiles all four RPC shapes for services named `Send`,
`Sync`, `Default`, `Result`, `Option`, `Into`, `From`, `ToString` and `Clone` through
both normal and HTTP generators. These user-defined service traits share the
module containing generated helpers, so standard-library types and trait paths
must be fully qualified. The compile matrix runs under denied warnings; existing
snapshots separately check that the qualification fix preserves public names and
wire paths.

The matrix also includes service `Self`. Prost escapes its trait as `Self_`, and
the established client spelling is `Self_Client`. A declaration-local naming-lint
allowance preserves that public API while compiling under denied warnings. A
runtime regression names both types explicitly and checks the default code-12
response and orderly shutdown.


`compatibility.json` records the versioned fixture format, exact Go baseline,
publishable crate versions, required RPC shapes and release-support status.
`tests/manifest.rs` compares it with Cargo metadata and `go-pin`. Update the
manifest when changing those contracts; the policy for fixture schema changes
and release claims is in `docs/compatibility.md`. A green local conformance run
does not turn the current unreleased manifest into a supported release.

The live Go `client` mode uses a JSON-lines cancellation handshake with the Rust
harness. After receiving the `/cancel-ready` handler's readiness message, it
cancels that call and emits `{"cancelled":true}` on stdout. Rust waits for the
handler context to cancel and the handler to drop before writing
`{"proceed":true}` to stdin. Only then may Go close the old stream or issue the
next Invoke. This prevents a newer stream ID from masking a missed Cancel packet.
The final `{"ok":true}` follows successful reuse and the generated RPC matrix.

Live TCP tests check remote errors in both directions with codes 0, 1, 12, 77,
2^63 and u64::MAX, preserving a Unicode message exactly. Code zero must still
produce an error. Each error is followed by a successful unary call on the same
connection; an unknown method similarly returns code 12 and permits reuse.

The live `/metadata` unary fixture returns encoded metadata from its handler
context. Both directions compare decoded maps over empty, populated, empty,
replacement and empty calls on one connection. Cases include empty keys/values,
Unicode and non-UTF-8 key/value bytes. This checks propagation and per-call
isolation without depending on Go's randomized map encoding order. Duplicate
wire entries and malformed encodings remain separate codec/raw-peer cases.
