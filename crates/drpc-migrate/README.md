# Migration transports

`Header::drpc(io)` emits Go's `DRPC!!!1` preface on the first write. Custom
headers use `Header::new(io, bytes)`. Headers and payloads are written separately,
without concatenating or copying payloads. Prefix progress lives in the wrapper,
so dropping a write future and trying again resumes the header. Bytes from a
payload not yet accepted are not retained. Header errors become sticky by kind;
zero progress while writing a nonempty header is an error. Reading, flushing or
shutting down alone does not start the header, and flush/shutdown do not finish a
partially written header left by a dropped write.

`Probe::<_, 8>::new(io).read_prefix().await` inspects exactly eight bytes. The
array is inline and its size is chosen by the application. Dropping that read
retains partial progress. After a match, `into_inner()` strips inspected bytes;
for a default protocol, `into_replay()` delivers all inspected bytes first,
without duplication or loss. Replay also works after partial EOF or canceled
inspection. The application owns deadlines and connection teardown.

The allocation audit measures 10,000 cycles after warming Tokio's scheduler:
`cargo bench -p drpc-migrate --bench allocations`. Header construction with the
static DRPC preface, prefix inspection and replay allocate nothing in that audit.
Custom header storage and underlying transports are supplied by the caller.

These are the transport primitives. The bounded listener router, Go routing
fixtures and HTTP integration are still in progress. Unlike Go's one-shot header
wrapper, Rust retains partial header progress across async cancellation.
