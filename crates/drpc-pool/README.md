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

This first slice exposes explicit take/put. Lazy dialing handles, automatic
stream return and generated-client integration are still in progress.
