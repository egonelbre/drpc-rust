# Per-RPC payload statistics

Enable the `drpc` feature `stats`, create a `drpc::stats::Stats`, and supply a clone
as `ConnectionOptions::stats`. Read the retained handle with `get(path_bytes)` or
`snapshot()`. Server configuration uses `ServerOptions::connection.stats`. Sharing
one collector across several connections aggregates paths; use separate collectors
to distinguish endpoints. The feature is off by default and adds no dependencies.

Reads count complete packet payloads attributed to an active stream, including
packets ignored after a terminal event while that stream remains active. Writes
count a frame's payload once on its first transport write attempt, including a
failed or pending attempt. Partial writes and repeated polls do not count again.
Canceled, unattempted suffix frames do not count. Headers are excluded; client
Invoke and metadata output count, but server setup input does not. These values
are distinct from successful wire-byte I/O events and do not prove delivery.

Atomic counters wrap like Go's u64 counters. Snapshots sample read and written
independently, so concurrent changes need not appear together. Reads do not reset
the collection. `get` and counter updates allocate nothing; `snapshot` allocates
the returned map. First use of a path allocates a counter and may grow the map.
Entries persist until the collector is dropped. Distinct paths are unbounded,
including unknown RPC paths supplied to a server.

The Go fixture covers successful calls, metadata and remote errors. Buffering
differences can change failure/cancellation totals, as recorded in
`compatibility.md`. Runtime tests separately verify failed first-frame writes,
repeated pending polls and cancellation at a frame boundary.
