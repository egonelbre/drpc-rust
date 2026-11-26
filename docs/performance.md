# Performance measurements

Run timing and allocation instrumentation separately:

```
cargo bench -p drpc-conformance --bench protocol
cargo bench -p drpc-conformance --bench allocations
./scripts/prepare-go.sh
target/conformance/go-oracle bench
```

Initial local measurements on macOS arm64, Rust 1.100.0, Go 1.27.1
(2026-11-26):

| Operation | Rust | Pinned Go |
|---|---:|---:|
| 1 KiB unary, in memory | 44.8 µs | 8.48 µs |
| 1 KiB unary, loopback TCP | 64.4 µs | 40.4 µs |
| Allocations per unary, both endpoints | 59 | 7 |
| Allocated bytes per unary, both endpoints | 14,479 | 3,558 (pipe), 3,512 (TCP) |

These are initial observations, not release performance claims. Rust timing
uses Criterion, a current-thread Tokio runtime and a fresh `block_on` per call;
Go uses `testing.Benchmark` and goroutines. Tokio duplex has an 8 KiB buffer;
Go `net.Pipe` is synchronous. The transports and schedulers differ. Both use
raw byte echo with sequential calls on one reused connection. TCP enables
TCP_NODELAY. Rust's recorded run used 20 samples, 200 ms warmup and 1 second
measurement; use the default longer run before judging a timing regression.
The Go revision is recorded in `conformance/go-pin`.

After adding pool conformance tests, Cargo feature unification enables the
optional readiness accounting for this benchmark's runtime dependency. The
allocation rerun measured 59 allocations and 14,495 bytes per unary, with the
same 2,122-byte retained total. The earlier table predates that feature. Default
core builds still omit readiness accounting; framing and metadata allocation
assertions continue to pass.

The allocation audit warms up 100 calls, then measures 1,000. Net retained
allocation was 2,122 bytes; the executable enforces a 64 KiB retained-memory
ceiling. This measures allocator accounting, not RSS or all runtime task leaks.
It also asserts zero allocations and reallocations while preparing and draining
10,000 64 KiB packets split into 4 KiB frames. Payload storage already exists;
this assertion covers writer framing, not creation of application messages.
Headers remain inline and payloads are borrowed from the packet's `Bytes`.
The audit also verifies that rejecting an oversized status and sending an error
on an already-terminal stream allocate nothing; both checks precede encoding.
Multi-entry metadata encoding uses one output allocation and zero reallocations.
The driver checks its complete encoded length before allocating that buffer.

Already-cancelled opens previously allocated nine times per rejected call. Client
admission now rejects cancellation and expired deadlines before creating call
signals, reply channels or pool accounting. The allocation gate checks 1,000
calls each for cancellation, expiry and both together, requiring zero allocations
and reallocations with static paths and prepared, empty-metadata options. Caller
option construction and first-use cloning are outside that region: on the measured
macOS build, the first clone of an uncancelled token allocated 64 bytes, while the
open itself did not. Later cancellation/expiry still uses the asynchronous checks.

`parse_frame_64k` parses a borrowed frame header and returns a payload slice.
It does not copy or scan 64 KiB, and its timing must not be presented as payload
processing throughput. `writer_prepare_64k` prepares headers and exposes slices;
it does not perform transport writes.

Zero framing allocations and bounded retained memory are executable regression
budgets. Latency, streaming throughput, copy counts and generated-code build
costs need further measurements and consumer requirements before setting release
budgets. The current Rust unary allocation count is an optimization target;
short-I/O correctness and cancellation semantics remain mandatory.

## Payload storage and copy audit

`cargo test -p drpc-conformance --test copies` checks the complete raw send path
from application-owned `Bytes` through the command queue and driver to the
`AsyncWrite` boundary. The transport checks both bytes and pointer identity for
every accepted payload range. It retains the original heap allocation so a copied
buffer cannot accidentally reuse its address. Payloads start 17 bytes into that
allocation, testing sliced ownership as well as whole-message content.

The 48 cases cover empty, 1-byte, 4 KiB and 64 KiB messages, 127-byte and 4 KiB
frame splits, one-byte/seven-byte/unrestricted short writes, and immediate versus
alternating Pending polls. All pass locally. Temporarily copying the payload in
the driver's packet constructor fails the pointer assertion; restoring the source
passes. This is a storage-forwarding regression, not a timing benchmark or an
instrumentation count of every temporary copy a program could make.

| Boundary | Evidence and scope |
|---|---|
| Raw send to AsyncWrite | Accepted payload ranges retain original storage in all 48 cases; headers are separate. |
| Writer framing | Allocation benchmark separately requires zero allocations/reallocations with existing payload storage. |
| AsyncRead to bounded reader input | Source audit: `Transport::poll_read` fills a stack buffer; `Reader::feed` copies it into input storage. |
| Reader input to assembled packet | Source audit: `Reader::step` appends frame payloads into packet storage. |
| Reader growth/compaction | Vec growth and input-prefix removal may move additional bytes; traffic-dependent totals are unmeasured. |
| Typed encoding, TLS and OS I/O | Outside the storage-identity test; no zero-copy claim. |

There are two explicit receive-side copy stages after the supplied transport fills
the read buffer. This inventory does not count transport/kernel copies, allocator
moves, protocol serialization or copies performed by application handlers.
End-to-end copy counts therefore remain unmeasured. In particular, the raw send
result must not be presented as a zero-copy unary round trip.

## Streaming and cancellation baseline

A later run on the same platform ran Rust and Go sequentially, with no overlapping
benchmark process. The Rust configuration again used 20 samples, 200 ms warmup
and 1 second measurement. Each streaming operation opens an RPC, exchanges 16
messages in request/response order, and closes it. Each payload is prepared
outside measurement; an untimed warmup verifies contents. Reported time includes
stream setup and completion. This is alternating streaming, not pipelined bulk
throughput.

| Message size | Rust duplex | Go pipe | Rust TCP | Go TCP |
|---|---:|---:|---:|---:|
| 64 B | 263 µs | 51.5 µs | 546 µs | 445 µs |
| 4 KiB | 277 µs | 75.3 µs | 599 µs | 530 µs |
| 64 KiB | 685 µs | 377 µs | 1.16 ms | 1.01 ms |
| 1 MiB | 7.92 ms | 4.81 ms | 10.4 ms | 7.34 ms |

Soft cancellation followed by a successful 1 KiB unary call on the same
connection measured 63.1 µs (Rust duplex), 14.5 µs (Go pipe), 85.6 µs (Rust TCP)
and 52.2 µs (Go TCP). This includes two RPC openings and the complete subsequent
unary call; it is not an isolated cancellation latency. Both clients enable soft
cancel with zero grace and cancel only after Invoke completes with no pending send.
The Go case explicitly calls `RawFlush` before cancellation because `NewStream`
alone leaves Invoke buffered. Run just these Go cases with
`target/conformance/go-oracle bench cancel_then`.

`assemble_packet_64k` measured 3.22 µs. It creates a fresh bounded reader, feeds
one complete 64 KiB frame and assembles its packet, including reader allocation
and payload buffering. That is a different workload from borrowed frame parsing.
Criterion streaming throughput counts application bytes in both directions
(`16 × payload × 2`), excluding headers. The earlier scheduler/transport caveats
apply to all comparisons.

## Pipelined streaming baseline

The pipelined workload opens one stream, sends 16 prepared messages while
receiving concurrently, then waits for half-close and completion. Rust joins
owned send/receive halves in the calling task; Go creates a sender goroutine and
completion channel per stream. Those costs are included. Each case checks payload
contents in an untimed warmup and requires exactly 16 responses followed by EOF.
The Rust warmup has a ten-second watchdog. This measures bounded echo traffic,
not an unbounded queue or a transport-only bandwidth limit.

Local macOS arm64 measurements on 2026-11-26, Rust 1.100.0 and Go 1.27.1,
with Rust and Go run sequentially and no overlapping benchmark process:

| Message size | Rust duplex | Go pipe | Rust TCP | Go TCP |
|---|---:|---:|---:|---:|
| 64 B | 268 µs | 54.0 µs | 330 µs | 144 µs |
| 4 KiB | 282 µs | 80.8 µs | 356 µs | 187 µs |
| 64 KiB | 713 µs | 351 µs | 823 µs | 566 µs |
| 1 MiB | 8.02 ms | 3.24 ms | 10.5 ms | 5.49 ms |

Reproduce the short Rust run and matching pinned Go cases with:

```
cargo bench -p drpc-conformance --bench protocol -- pipeline --sample-size 20 --warm-up-time 0.2 --measurement-time 1
./scripts/prepare-go.sh
target/conformance/go-oracle bench pipeline
```

Criterion throughput counts both directions (`16 × payload × 2`), excluding
wire headers. Rust retains its current-thread runtime and 8 KiB duplex buffer;
Go pipe remains synchronous. TCP uses TCP_NODELAY. Go uses `testing.Benchmark`'s
adaptive iteration count. These short observations are not latency budgets or
claims that pipeline scheduling is universally faster. Use default-duration
Criterion runs before assessing a regression. End-to-end copy counts remain
unmeasured; allocator bytes are not a substitute for copy counts.

## Generated tutorial build cost

Building `drpc-hello` in release mode into an empty target directory took 7.28
seconds wall time locally; its unstripped executable was 1,283,184 bytes. This
includes the generated one-method service, Prost, Tokio and the DRPC runtime.
The crate download cache was warm and global caches were not purged. It is an
end-to-end example build measurement, not the incremental cost of code generation
relative to an otherwise identical handwritten service.

To reproduce with a fresh target directory, set `CARGO_TARGET_DIR` to an empty
directory and run `cargo build --release -p drpc-hello --timings`. Cargo's timing
report separates build-script, crate compilation and linking work. Use
`--message-format=json` to obtain the executable path for binary-size tracking.

## TCP resource soak

Run `cargo bench -p drpc-conformance --bench resources` as its own process. It
warms up 100 TCP connections, then samples 100 batches of 100 more connections
on a four-worker Tokio runtime. Cases include soft cancellation followed by reuse,
orderly shutdown, and abrupt client disconnect with an active RPC. Once per batch,
a handler parks until its call deadline; observed handler entry is followed by
same-connection reuse. Expiry before entry is classified separately, and late
entry notifications are drained after joining the server. The run must observe
at least one in-flight deadline. Each batch must leave zero observed active
drivers, calls and parked handlers, and all server tasks are joined.
The abrupt case waits until a server write completes, then disconnects without
reading that response through the application API.
Orderly shutdown must succeed; abrupt peer disconnect may report a transport error.

The regression thresholds relative to warm-up are 256 KiB retained Rust allocation,
32 MiB resident-memory growth, and at most two additional open descriptors/handles.
They allow allocator/runtime caches while detecting growth across repeated teardown;
they are not application memory or latency guarantees. Linux samples `/proc`,
macOS samples `/dev/fd` and `ps`, and Windows samples `HandleCount` and `WorkingSet64`
through PowerShell. Sampler subprocesses have a ten-second timeout and are killed
and reaped on expiry. Windows handles include more than sockets. Unsupported
platforms explicitly report missing OS sampling while still running allocator and
lifecycle checks.

The extended macOS run kept 11 descriptors throughout all 100 measured batches
(10,000 connections plus 100 warm-up connections). Net allocated bytes changed
by 0 to 1,472 bytes and resident memory stayed between 3.06 and 3.13 MB. All 101
deadline cases, including warm-up, observed handler entry; none expired before
entry. Linux arm64 sampling subsequently passed in a local container, recorded below;
Windows sampling remains unverified. The separate one-million-call duplex stress test passed
in 30.21 seconds on this machine across 100 reused connections, including
cancellation after Invoke, send and receive. This is a correctness workload,
not a portable throughput promise.

The optional HTTP JSON codec preflights length before allocating its output. Its
string encoding benchmark measures one allocation and zero reallocations per
message. Custom serializers and protobuf JSON field helpers may allocate too;
this is not a universal allocation count for every message type. Binary framing
continues to borrow payloads and keep headers inline. Generated HTTP registration
uses an encoding function pointer in each server send wrapper, without allocating
an encoder object per send.


A clean Linux arm64 container run at source revision 5477746 passed the same
resource soak on 2026-11-27: 11 descriptors, 0–1,344 retained bytes and
2,985,984–3,137,536 resident bytes over 100 measured batches. All 101 deadline
handlers were entered. Its separate million-call stress test passed in 132.86
seconds. Rust/Cargo were 1.100.0 and Go was 1.27.2. This container timing is not
a throughput comparison with native macOS. The [Linux verification report](linux-verification.md)
records commands, image/source identity and allocation observations, including
35 allocations/12,319 bytes per unary. Framing, warmed pool cycles and migration
adapter cycles still allocated nothing. Platform-dependent totals remain
observations rather than portable budgets.
