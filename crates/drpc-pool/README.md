# drpc-pool

By default the pool caches idle connections by key indefinitely. Set
`capacity`, `key_capacity` and `expiration` to limit the cache. Your application
controls how many calls and dials run at once.

## Pooled clients

`get(key, dial)` returns a `PooledClient` without dialing. Each call takes a
cached connection or dials a new one. Handles with the same key share the cache.
Call deadlines and cancellation also apply while dialing.

Generated clients accept pooled handles:

```rust,ignore
let client = EchoClient::new(pool.get(key, dial));
```

`unary` returns the connection after the call finishes. Dropping the future
cancels the call and returns its connection after cleanup. `open` keeps a
connection for the stream's lifetime. A task returns it after cleanup, even if
no caller waits for `finish()`.

`PooledStream::finish()` waits for the call result and cache return. Receive EOF
alone does not mean the call has finished. Dropping the finish wait does not
cancel the call or prevent return. Split streams cancel only when the last half
is dropped. Each stream adds a task and a watch channel; payloads stay in their
original `Bytes` buffers.

`PooledClient::close()` rejects new calls through that handle and its clones.
Other handles and active calls continue normally.

## Leases

`acquire(key, dial)` takes a connection, dialing on a cache miss, and returns a
lease. Pass the borrow directly to the generated client. Rust checks that the
client and its clones finish using the lease before you release it.

```rust,ignore
let lease = pool.acquire(key, dial).await?;
let client = EchoClient::new(lease.client());
let reply = client.unary(&request).await?;
lease.release().await?;
```

Dropping an idle lease returns it immediately. Dropping a busy lease starts a
task that waits for its calls to finish, without canceling them.
`lease.release().await` waits for that return. Dropping the wait still returns
the connection in the background. A failed or dropped dial adds nothing to the
cache. Cloning the raw `drpc::Client` bypasses the borrow check. Stop using any
raw clones before release.

Background expiration and return tasks depend on the runtime where they started.
If it shuts down before a stream's return task runs, the connection is dropped
and `finish()` reports the call's result.

## Cache operations

`take(key)` removes the oldest open, idle connection for that key. Connections
still cleaning up cancellation stay cached until ready. `put` evicts the oldest
same-key entries first, then applies the global FIFO limit.

`Options::capacity` and `key_capacity` use `None` for unlimited and `Some(0)`
for no caching. Expiration starts each time a connection is returned. It uses
one task and timer for the cache and requires Tokio time support.

`close()` clears the cache and leaves it usable, like Go's `Pool.Close`.
Checked-out connections are unaffected. Eviction and dropping the last pool
handle abort cached connections, including any clones still held by callers.
Transport close errors are not reported.

Lookup and per-key eviction scan the queue. A quiescent `close()` retains
the queue storage. A concurrent insertion or a key destructor that refills
the pool during close can replace it.

With nonallocating keys, warmed take/put and acquire/drop cycles on reusable
connections allocate nothing. Removing multiple stale entries during one
lookup can allocate temporary storage. Check with:

```sh
cargo bench -p drpc-pool --bench allocations
```

Direct calls use the `drpc::RpcConnection`, `RpcStream`, `RpcSend` and `RpcRecv`
traits. Import the traits for the operations you call; generated clients already
use them. Pooled `finish()` also waits for the connection to return to its cache.
