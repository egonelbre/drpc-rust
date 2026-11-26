# Core design decisions

## Tokio and one transport owner

The runtime targets Tokio. Applications supply any `AsyncRead + AsyncWrite`
transport and own listeners, TLS configuration and connection task sets. The core
does not enable network support or depend on TLS. A sole driver owns resumable
read/write progress, so dropping an application future cannot abandon a partial
frame. Driver work is bounded and rotates between commands, reads and writes;
out-of-band abort does not depend on command queue capacity.

## One active RPC

DRPC serializes RPCs on a connection. Client clones queue opens; they do not
multiplex wire streams. The driver's optional active-call slot is the permit.
Completion removes that slot only after pending I/O and handler cleanup. The
optional `pool` feature counts queued and active client calls so cache users can
observe when cancellation cleanup finishes. Loom checks the implementation's
atomic acquisition and exactly-once release. Tokio notification and async
interleavings remain covered by paused-runtime and transport tests.

## Prost at the generated boundary

The runtime carries `Bytes`; generated adapters own message encoding and decoding.
Prost owns message generation and descriptor resolution. `drpc-build` installs a
service generator in a normal Prost configuration, preserving consumer choices
for extern paths and attributes. There is no runtime-wide encoding trait.

Generated clients accept an `RpcConnection`, defaulting to the direct `Client`.
The associated `RpcStream`, `RpcSend` and `RpcRecv` types let pooled connections
preserve their completion/return barrier through typed wrappers and split halves.
These contracts carry bytes and lifecycle semantics only. Futures use static
dispatch, not a boxed future per operation. Server wrappers retain their concrete
runtime types; Prost encoding and decoding stay in the generated module.

## Frame overhead and strict parsing

Three full-width u64 varints plus a header require up to 31 bytes. Rust reserves
that overhead instead of Go's historical 28-byte constant. Declared limits are
checked before body allocation, overflowing varints are rejected, and replay is
not allowed through integer rollover. The exact Go revision and explicit
compatibility differences are recorded in `compatibility.md`.

## Allocation-conscious writes

Frame headers live inline and the writer borrows payload slices from owned
`Bytes`. Splitting an existing packet requires no per-frame heap allocation or
payload copy. Accepted commands retain owned payloads until completion; avoiding
that ownership would weaken cancellation safety. Metrics events borrow data and
do not allocate in the core. Measured whole-call allocations remain visible in
`performance.md` rather than being conflated with framing costs.
