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

## Runtime settings

On macOS, a current-thread Tokio runtime checks its I/O driver every 61
scheduled tasks with a zero-timeout `kevent`, and the thread often loses the
CPU there. With an in-memory transport this was about a third of a 1 KiB
unary call's wall time. `Builder::event_interval` sets how often the check
runs; a larger value, such as 1000, removes most of that cost but delays
noticing socket readiness while other tasks keep running. The protocol
benchmarks use Tokio's default.

Protocol benchmarks run on a current-thread runtime and again, with an `_mt`
suffix, on a two-worker multi-thread runtime. Go can schedule the client and
server concurrently when multiple processors are available. Record
`GOMAXPROCS` and available CPUs when comparing against the `_mt` results.

Unary benchmarks echo raw bytes over duplex and loopback TCP. Compare
`1k` with `1k_metadata` to measure the cost of constructing and sending
one `trace-id` entry and decoding it on the server. The `60k` case fits
in one default 64 KiB frame and `1m` spans 16 frames. Each case checks
the echoed payload before timing.

## Allocation checks

The benchmarks assert these limits:

- Writer framing allocates nothing when splitting existing payloads into frames.
- Rejected canceled or expired opens allocate nothing with prepared options.
- Rejecting oversized status output or sending an error after termination
  allocates nothing.
- Warmed pool hits with nonallocating keys reuse storage across take/put
  and acquire/drop cycles. The stale-entry check covers one removal, and
  the refill check runs without concurrent insertion during close.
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

The 96 raw-send cases compare each payload slice passed to `AsyncWrite` with
its original `Bytes` allocation, including sliced buffers, frame splits, short
writes, vectored writes and Pending polls. Plain writes send each frame's
header separately; vectored writes pass the header and payload as two slices.
Copying the payload during packet construction makes the test fail.

The transport reads directly into the frame reader's buffer. Once a frame's
header has arrived with at least 16 KiB of its payload still to come, the rest
of that payload is read straight into the packet's storage. Smaller frames,
and payload bytes that arrived with the header, are copied there from the
reader's buffer. Buffer growth or compaction may move bytes. Typed encoding,
TLS and kernel I/O add other copies.

`parse_frame_64k` reads a header and returns a borrowed slice; it does not scan
64 KiB of payload. `writer_prepare_64k` prepares headers and slices without
transport I/O. `assemble_packet_64k` creates a reader and assembles a packet,
including its allocations.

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
memory growth and two extra descriptors. Linux samples `/proc`; other systems
run allocator and task checks without OS sampling.
