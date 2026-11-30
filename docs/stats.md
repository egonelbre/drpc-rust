# Payload statistics

Enable `drpc`'s `stats` feature, create a `drpc::stats::Stats` and put a clone in
`ConnectionOptions::stats` or `ServerOptions::connection.stats`. Read it with
`get(path_bytes)` or `snapshot()`. Sharing a collector combines paths across
connections; separate collectors distinguish endpoints.

Reads count complete packet payloads while a stream is active, including packets
ignored after termination. Writes count a frame's payload at its first transport
write attempt, even if it fails or returns Pending. Later polls do not count it
again. Unattempted frames do not count.

Headers are excluded. Client Invoke and metadata output count; server setup input
arrives before stream creation and does not. These totals do not confirm peer
receipt. Go can count more data before a write failure because it buffers frames.
Use observer events for connection I/O byte counts, including headers.

Counters wrap as Go's `u64` counters do. A snapshot reads the two counters
independently and does not reset them. `get` and counter updates allocate nothing;
`snapshot` allocates its returned map. First use of a path allocates, and entries
stay until the collector is dropped. The map has no path limit, including for
unknown RPC paths received by a server.
