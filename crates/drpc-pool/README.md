# DRPC connection cache

`drpc-pool` supplies a keyed cache for `drpc::Client`. It bounds cached
connections, not concurrent calls or dials. `take` removes the oldest idle,
open connection for a key. `put` returns it, evicting the oldest same-key entries
before applying the global FIFO limit. Connections still cleaning up canceled
calls remain cached but cannot be taken until idle.

`Options::capacity` and `key_capacity` use `None` for unlimited and `Some(0)`
for no caching. This represents Go's zero and negative limits respectively.
Nonzero expiration starts on each return and needs a Tokio runtime with time
enabled. One task and one resettable timer serve the entire cache. Taking a
connection cancels its cache expiration.

`close` clears the cache and leaves it usable, matching Go's `Pool.Close`.
Checked-out connections are unaffected. Eviction and final-owner drop abort
cached transports; unlike Go's close method, they do not report transport close
errors. Do not keep using client clones after returning a connection. The cache
does not reserve against those clones, and eviction aborts them too.

The queue retains its high-water storage capacity until the pool is dropped.
Lookup and per-key eviction are linear in the cached count. A bounded cache is
recommended. No heap allocation is needed for warmed take/put cycles with
nonallocating keys: `cargo bench -p drpc-pool --bench allocations` checks 10,000
cycles both with and without expiration. This excludes startup, dialing, RPC
work and caller-owned key construction.

The conformance crate replays 1,600 cache operations from the pinned Go pool,
checking selected connection IDs and closure after each operation. Expiration
and final-owner cleanup have separate paused-runtime tests.

`acquire(key, dial)` returns an owned lease, dialing only on a cache miss. Use
`lease.client().clone()` to construct a generated client, and drop that generated
client before releasing the lease. Dropping an idle lease returns synchronously;
dropping a busy lease starts a task that waits for its calls to finish before
returning the connection. It does not cancel those calls. `lease.release().await`
waits for cleanup and places the connection in the cache before returning, so
the next acquisition can reuse it deterministically. Dropping that wait still
defers return. Failed or dropped dial futures do not populate the cache.

Warmed acquire/drop cycles also allocate nothing with nonallocating keys. A
deferred return allocates a Tokio task; it holds the pool alive until the active
calls finish or the runtime shuts down. Calls that never finish can retain that
task, just as they retain their connection. Do not use escaped client clones
after the lease is released.

`get(key, dial)` constructs a logical `PooledClient` without dialing. Its `unary`
method checks out a connection for each call, applying the call's deadline and
cancellation during dialing too. Handles with the same key share cached
connections. `close()` rejects subsequent calls through the handle and its
clones, without affecting other handles, the cache, or calls already started.
Dropping a unary future cancels its RPC and returns the connection after cleanup.
Successful calls return idle connections before completing.

`open(path, options)` returns a `PooledStream` and checks out one connection for
its lifetime. A monitor returns the connection after cleanup even if no caller
waits for completion. `finish()` waits for both the terminal result and cache
return, so the next call can reuse the connection immediately. Receive EOF alone
does not establish call completion. Split streams have an owned raw sending half
and pooled receiving half; only dropping the last half cancels the call. Dropping
a `finish()` future does not cancel or prevent return.

Each pooled stream allocates a monitor task and a watch channel for the return
barrier. Message payloads remain owned `Bytes`; the wrapper adds no encoding or
payload copies.

Generated clients accept either a direct connection or a logical pooled handle:
`EchoClient::new(pool.get(key, dial))`. All four RPC shapes retain pool return
semantics through typed wrappers, including their owned split halves. Default
type parameters preserve `EchoClient` as a direct client when no type argument
is supplied. Generic connection/stream traits use static dispatch and add no
per-operation boxed futures; Prost stays at the generated boundary.
