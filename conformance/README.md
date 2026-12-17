# Conformance

Tests against a pinned Go DRPC implementation. Run from the repository root:

```sh
./scripts/prepare-go.sh
DRPC_INTEROP=required cargo test -p drpc-conformance
```

Both setup and `scripts/generate-go.sh` use Python 3 to check out `go-pin`
from `../drpc` or `DRPC_GO_SOURCE` through a private Git index. Go builds a
copy of the module without editing either checkout. The tests check
`target/conformance/go-oracle`, the pin and Go sources against a digest
recorded at build time.
`DRPC_INTEROP=required` makes a missing binary an error. Saved fixtures
run even without Go.

The oracle selects Go 1.27.2 when the installed compiler is older. Go 1.26
escapes invalid UTF-8 differently in JSON, so its HTTP status output does not
match the saved fixtures. With `GOTOOLCHAIN=local`, install Go 1.27.2 yourself.

## Fixtures

The Go oracle produces JSON or JSONL; Rust compares those results through its
public APIs. Regenerate a fixture by redirecting its oracle command to the
matching file under `vectors/`, then run the tests. For example:

```sh
./target/conformance/go-oracle vectors > conformance/vectors/wire.jsonl
./target/conformance/go-oracle states > conformance/vectors/states.jsonl
./target/conformance/go-oracle pool > conformance/vectors/pool.jsonl
./target/conformance/go-oracle pool-clients > conformance/vectors/pool-clients.jsonl
./target/conformance/go-oracle stats > conformance/vectors/stats.json
./target/conformance/go-oracle migrate > conformance/vectors/migrate.jsonl
./target/conformance/go-oracle printable-ranges > crates/drpc/src/go_printable.rs
DRPC_INTEROP=required cargo test -p drpc-conformance
```

| Command | Cases | What it compares |
|---|---:|---|
| `vectors` | 512 | Frame kinds, control flags, fragmentation and large IDs |
| `states` | 72 | Packets in each send/receive half-close state |
| `states-terminal` | 216 | Packets after local or remote termination |
| `states-flush` | 6 | Send results when the peer terminates during a flush |
| `pool` | 1,600 | Selected and closed connections across 16 cache policies |
| `pool-clients` | 252 | Lazy dialing, handle closure and return after calls |
| `migrate` | 52 | Header writes, prefix matching, stripping and replay |
| `http-metadata` | 269 | Binary metadata, duplicate keys and invalid escapes |
| `http-framing` | 50 | Content types, binary frames and base64 output |
| `http-status` | 117 | Twirp and grpc-web errors, including all 23 named codes |
| `http-request` | 265 | Short reads, lengths, flags and malformed base64 |
| `http-service` | 72 | Unary routing, metadata and errors |
| `http-stream` | 36 | Zero, one and three replies followed by success or error |
| `http-typed` | 36 | Generated protobuf and JSON unary/streaming methods |

Wire tests feed bytes in several chunk sizes and send Rust output back through
Go's reader. Metadata is compared as a map; status messages are compared as
bytes. Unknown-RPC quoting is checked against Go's mux for every Unicode scalar
and all raw byte values. `printable-ranges` produces the static table used for
that quoting.

Stream tests check send and receive outcomes, terminal results and connection
reuse. The flush tests block the writer explicitly to control ordering. Go has
no public terminal-result accessor, so Rust also checks its `finish()` result
independently of Go's send/receive results.

Pool traces compare connection identities after every operation. Expiration
and concurrent access use separate Rust tests. The `stats` command runs Go
clients and servers over `net.Pipe`; Rust repeats them with small frames and
compares per-path payload counts. Failed-write totals may differ because Go
buffers writes; see [compatibility](../docs/compatibility.md).

HTTP framing fixtures use passthrough messages to test the protocol without
protobuf conversion. `http-typed` uses generated Echo bindings and protojson.
Binary responses and trailers must match byte for byte; JSON payloads are
compared as values. HTTP status names and messages use hex to preserve invalid
UTF-8. A separate check requires every named-code/protocol pair, so an oracle
bug cannot silently replace all named cases with the same name.

## Live calls

Tests run Go clients against Rust servers and Rust clients against Go servers,
including all four generated RPC shapes and reuse after errors and cancellation.
HTTP tests also use Hyper over TCP. Streaming tests wait for the client to read
the first reply before letting the handler send the second, so buffering the
whole response would hang the test.

The Go client's cancellation test uses a JSON-lines handshake. After receiving
`/cancel-ready`, Go cancels and writes `{"cancelled":true}`. Rust waits for the
handler context to cancel and the handler to drop, then sends
`{"proceed":true}`. Only then may Go close the old stream or send another Invoke.
Otherwise the new Invoke could hide a missed Cancel packet.

Error tests preserve codes 0, 1, 12, 77, 2^63 and u64::MAX with Unicode text.
Code zero still represents an error. Unknown methods return Go's mux error and
allow reuse. Metadata tests echo the handler's map across populated and empty
calls to check that metadata does not leak between calls.

Generated-code tests include imported types, extern paths, Rust keywords and
service names that collide with standard traits or generated names. They compile
both normal and HTTP bindings with warnings denied and compare source snapshots.

## Stress tests and models

```sh
STRESS_ITERATIONS=3000 cargo test -p drpc-conformance --test stress --release -- --include-ignored
cargo bench -p drpc-conformance --bench resources
```

`shared_connection_races` runs 32 scenarios by default. Each races four
callers on a single connection with deadlines, cancellation, stalled writes,
resets and shutdown. It checks reply identity, packet order, server call
completion and transport drop before shutdown returns. The scheduled job
runs 3,000 scenarios. Replay the inputs from a failure using its printed seed.
Task scheduling can still vary.

```sh
STRESS_SEED=42 STRESS_ITERATIONS=1 cargo test -p drpc-conformance --test stress shared_connection_races
```

The ignored stress test runs one million calls over 100 connections. The resource test
measures 10,000 TCP connections after warmup, with orderly shutdown, disconnects,
soft cancellation and handler deadlines. It checks task completion, allocations,
resident memory and OS handles. See [performance](../docs/performance.md) for
limits.

The [TLA+ models](tla/README.md) check the Rust driver's cancellation and
completion ordering and the server handler lifecycle. Run it locally with `python3 scripts/check-tla.py --download`.
It is a separate model with a manual source mapping, not an execution of Rust.

`compatibility.json` records fixture versions, the Go pin, crate versions and
release status. `tests/manifest.rs` checks it against Cargo metadata and `go-pin`.
Update it when those contracts change.
