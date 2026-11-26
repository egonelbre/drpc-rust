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

The allocation audit warms up 100 calls, then measures 1,000. Net retained
allocation was 2,122 bytes; the executable enforces a 64 KiB retained-memory
ceiling. This measures allocator accounting, not RSS or all runtime task leaks.
It also asserts zero allocations and reallocations while preparing and draining
10,000 64 KiB packets split into 4 KiB frames. Payload storage already exists;
this assertion covers writer framing, not creation of application messages.
Headers remain inline and payloads are borrowed from the packet's `Bytes`.

`parse_frame_64k` parses a borrowed frame header and returns a payload slice.
It does not copy or scan 64 KiB, and its timing must not be presented as payload
processing throughput. `writer_prepare_64k` prepares headers and exposes slices;
it does not perform transport writes.

Zero framing allocations and bounded retained memory are executable regression
budgets. Latency, streaming throughput, copy counts and generated-code build
costs need further measurements and consumer requirements before setting release
budgets. The current Rust unary allocation count is an optimization target;
short-I/O correctness and cancellation semantics remain mandatory.
