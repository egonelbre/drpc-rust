# drpc-migrate

Serve DRPC and other protocols on the same port by routing connections on their
first bytes. DRPC uses the eight-byte prefix `DRPC!!!1`.

## Writing a prefix

`Header::drpc(io)` writes the DRPC prefix before the first payload. Use
`Header::new(io, bytes)` for a custom prefix. Header and payload writes stay
separate, so the wrapper does not copy the payload.

Dropping a write future keeps partial header progress in the wrapper. A later
write resumes the header; the wrapper does not retain unaccepted payload bytes.
Prefix reads and header writes retry interruptions. The wrapper remembers
other header write errors. Reading, flushing or shutting down neither
starts the header nor completes a partial header left by a dropped write.

## Reading a prefix

`Probe::<_, 8>::new(io).read_prefix().await` reads eight bytes into an inline
array. Dropping the read keeps its progress. `into_inner()` strips inspected
bytes; `into_replay()` returns them before reading further. Replay also works
after partial EOF or a dropped read. The caller sets deadlines and closes the
transport.

## Routing connections

`Router::<Transport, 8>::new(options)` returns a router and a default route.
`register(*DRPC_HEADER)` adds the DRPC route. Registering the same prefix again
shares its queue. Matched routes strip the prefix; the default route replays
it. Short prefixes are rejected.

Routes provide `accept()` and can be cloned for concurrent acceptors. Dropping
an accept future consumes nothing. Closing a route drains its queue and removes
its registration; an old handle cannot remove a newer registration for the same
prefix. Accepted connections stay open after route or router closure.

The returned `PrefixReader` exposes its transport through `get_ref()` and
`get_mut()`. For TCP, use `get_ref().peer_addr()`. It has no `into_inner()`,
since unwrapping could lose bytes that have not yet been replayed.

`router.run(listener)` accepts TCP connections and requires Tokio time support.
All listeners on this router share prefix capacity, routes and shutdown.
Dropping any run closes the router for all of them. `max_pending` separately limits
connections reading a prefix and, per route, connections waiting for queue
space. A full route spends only its own waiting slots; extra connections are
dropped. One timeout runs from TCP acceptance through prefix reading and delivery.

Closing the router wakes acceptors and drains queued connections. Normal
shutdown joins routing tasks; dropping `run` aborts them and closes the
listener. If listener acceptance fails, `run` and route acceptors return errors
with the same kind and message. Other route closures return `BrokenPipe`.

Custom accept loops can call `dispatch(io).await`, including with TLS wrappers.
They must limit prefix-read concurrency themselves. The per-route waiting limit
still applies and returns `QuotaExceeded` when full. Dispatch requires Tokio
time support. Dropping it closes its transport unless delivery already finished.

## DRPC and HTTP on one port

Pass the DRPC route's connections to `drpc::serve_connection`. Pass default-route
connections to an HTTP server, for example through `hyper_util::rt::TokioIo` to
Hyper. Default routing replays the inspected HTTP bytes. This crate has no HTTP
dependency. The conformance test `migration_routes_drpc_and_http_on_one_port`
shows both protocols sharing a TCP listener.

The header, probe and replay wrappers need no allocation with a static prefix.
Run their allocation checks with:

```sh
cargo bench -p drpc-migrate --bench allocations
```
