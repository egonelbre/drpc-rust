# Performance

Run timing and allocation tests separately:

```sh
./scripts/prepare-go.sh
cargo bench -p drpc-conformance --bench protocol
target/conformance/go-oracle bench
cargo bench -p drpc-conformance --bench allocations
cargo bench -p drpc-pool --bench allocations
cargo bench -p drpc-migrate --bench allocations
cargo bench -p drpc-http --bench allocations
```

## Allocation checks

The benchmarks assert these limits:

- Writer framing allocates nothing when splitting existing payloads into frames.
- Rejected canceled or expired opens allocate nothing with prepared options.
- Rejecting oversized status output or sending an error after termination
  allocates nothing.
- Warmed pool take/put and acquire/drop cycles allocate nothing with
  nonallocating keys.
- Static migration headers, prefix reads and replay allocate nothing.
- Reused HTTP metadata, status and frame output allocate nothing.
- After 100 warmup calls and 1,000 measured calls, retained core allocation
  stays below 64 KiB.

The retained count measures allocator bookkeeping, not resident memory. Message
creation, caller options, transport buffers and typed encoding have their own
costs. For example, the JSON string benchmark uses one output allocation after
counting encoded bytes; a custom serializer may allocate more.

## Payload copies

```sh
cargo test -p drpc-conformance --test copies
```

The 48 raw-send cases compare each payload slice passed to `AsyncWrite` with
its original `Bytes` allocation, including sliced buffers, frame splits, short
writes and Pending polls. Headers are separate. Copying the payload during
packet construction makes the test fail.

The transport now reads directly into the frame reader's spare capacity.
Packet assembly still copies frame payloads into packet storage, and buffer
growth or compaction may move bytes. Typed encoding, TLS and kernel I/O add
other copies. End-to-end copy counts have not been measured.

`parse_frame_64k` reads a header and returns a borrowed slice; it does not scan
64 KiB of payload. `writer_prepare_64k` prepares headers and slices without
transport I/O. `assemble_packet_64k` creates a reader and assembles a packet,
including its allocations; the initial run measured 3.22 microseconds.

## Recorded timings

These runs used macOS arm64, Rust 1.100.0 and Go 1.27.1 on 2026-11-26. Rerun
after runtime changes. Rust used Criterion with 20 samples, 200 ms warmup and
one second of measurement; Go used `testing.Benchmark`. Rust used a
current-thread Tokio runtime and 8 KiB duplex buffers, while Go's `net.Pipe`
is synchronous. TCP used `TCP_NODELAY`. Run the default longer Criterion
settings when comparing a change.

| 1 KiB unary | Rust | Go |
|---|---:|---:|
| In memory | 44.8 microseconds | 8.48 microseconds |
| Loopback TCP | 64.4 microseconds | 40.4 microseconds |
| Allocations, both endpoints | 59 | 7 |
| Allocated bytes, both endpoints | 14,479 | 3,558 pipe / 3,512 TCP |

The later pool-feature run used 14,495 bytes with the same 59 allocations.
Both retained 2,122 bytes after 1,000 calls. The Linux runs below used a later
source revision and measured 35 allocations and 12,319 bytes per unary call.

Streaming opens a call, echoes 16 prepared messages and waits for completion.
Alternating sends wait for each reply; pipelined sends run concurrently with
receives. Setup and completion count in the time, including Go's sender
goroutine and completion channel. Throughput counts payload in both directions.

| Workload | Payload | Rust duplex | Go pipe | Rust TCP | Go TCP |
|---|---:|---:|---:|---:|---:|
| Alternating | 64 B | 263 us | 51.5 us | 546 us | 445 us |
| Alternating | 4 KiB | 277 us | 75.3 us | 599 us | 530 us |
| Alternating | 64 KiB | 685 us | 377 us | 1.16 ms | 1.01 ms |
| Alternating | 1 MiB | 7.92 ms | 4.81 ms | 10.4 ms | 7.34 ms |
| Pipelined | 64 B | 268 us | 54.0 us | 330 us | 144 us |
| Pipelined | 4 KiB | 282 us | 80.8 us | 356 us | 187 us |
| Pipelined | 64 KiB | 713 us | 351 us | 823 us | 566 us |
| Pipelined | 1 MiB | 8.02 ms | 3.24 ms | 10.5 ms | 5.49 ms |

Soft cancellation followed by a 1 KiB unary call measured 63.1 us on Rust
duplex, 14.5 us on Go pipe, 85.6 us on Rust TCP and 52.2 us on Go TCP. This
includes both call openings and the second call's work. Both enabled soft
cancel with no grace and waited for Invoke before canceling. Go explicitly
flushed Invoke first. Run these cases with `go-oracle bench cancel_then`.

## Build cost

The hello example's release build took 7.28 seconds with an empty target
directory and warm download cache. Its unstripped executable was 1,283,184
bytes, including Prost, Tokio and DRPC. This measures the whole example build.

Set `CARGO_TARGET_DIR` to an empty directory and run
`cargo build --release -p drpc-hello --timings` to repeat it. Cargo's report
separates the build script, compilation and linking.

## Connection cleanup

```sh
cargo test -p drpc-conformance --test stress --release -- --ignored
cargo bench -p drpc-conformance --bench resources
```

Stress runs one million calls on 100 connections. The resource test warms up
100 TCP connections, then samples 100 batches of 100 connections on four Tokio
workers. It includes cancellation and reuse, orderly shutdown, disconnects and
handlers parked until a deadline. All server tasks must join and all observed
drivers, calls and parked handlers must exit.

Relative to warmup, the limits are 256 KiB retained allocation, 32 MiB resident
memory growth and two extra descriptors or handles. Linux samples `/proc`,
macOS samples `/dev/fd` and `ps`, and Windows uses PowerShell. Sampler processes
have a ten-second timeout. Unsupported systems still run allocator and task
checks without OS sampling.

Recorded results from 2026-11-26/27:

| Host | Descriptors | Retained allocation | Resident memory | Million-call time |
|---|---:|---:|---:|---:|
| macOS arm64 | 11 | 0–1,472 B | 3.06–3.13 MB | 30.21 s |
| Linux arm64 container | 11 | 0–1,344 B | 2,985,984–3,137,536 B | 132.86 s |
| Linux x86-64 under Rosetta | 23 | 0–1,056 B | 7,487,488–7,626,752 B | 147.74 s |

Every run completed 10,000 measured connections and entered all 101 deadline
handlers, including warmup. The container and emulated timings are not native
host comparisons. Source revisions and log hashes are in [testing](testing.md).
