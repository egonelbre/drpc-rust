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

`Router::<Transport, 8>::new(options)` returns a router and default `Route`.
`register(*DRPC_HEADER)` returns the named DRPC route; repeated registration
shares the same receive queue. Matched routes strip the prefix. Unmatched inputs
replay it through the default route. Short prefixes are rejected. Each route
offers `accept()` and can be cloned for concurrent acceptors. Accepted
`PrefixReader`s expose the transport through `get_ref()` and `get_mut()`, so a
TCP route reads the peer address with `get_ref().peer_addr()`. There is no
`into_inner()`, because unwrapping would drop bytes not yet replayed. Dropping an accept
future consumes nothing. Closing a route drains its queue and removes a named
registration; future unmatched connections use the default. Old handles cannot
remove a later registration for the same prefix.

For TCP, `router.run(listener)` owns the listener. `max_pending` bounds two
things separately: connections still reading their prefix, and, for each route,
inspected connections waiting for space in that route's bounded queue. A
connection releases its prefix slot once the prefix is read, so stalled prefix
readers delay only new accepts and a full route consumes only its own waiting
budget. A route over that budget drops the new connection. Each connection has a
whole inspection/delivery timeout, so a slow prefix or full route cannot retain
a connection indefinitely. Normal shutdown joins the routing tasks;
dropping `run` closes the router and listener and aborts outstanding tasks.
If the listener's `accept` fails, `run` returns that error and every blocked or
later `Route::accept` returns an error with the same kind and message, as Go
hands every route the listener error; other closures report `BrokenPipe`.
Router closure drains queued transports and wakes acceptors. Connections already
accepted by the application remain application-owned.

Custom accept loops can call `dispatch(io).await`, including for wrapped/TLS
transports. They own prefix-read concurrency; the per-route waiting bound still
applies and fails extra dispatches with `QuotaExceeded`.
Dispatch requires Tokio time support. Dropping it drops the transport unless it
has already entered a route queue. The final delivery is serialized with closure,
so a capacity reservation cannot enqueue after the closed queue has been drained.

Fifty-two Go fixtures verify header output, chunked prefix detection, stripping,
default replay and short-prefix rejection. The conformance test
`migration_routes_drpc_and_http_on_one_port` runs DRPC and Hyper/Twirp on one TCP
listener. Register `DRPC_HEADER` for the DRPC route and pass accepted transports
to `drpc::serve_connection`; pass the default route's accepted transports through
`hyper_util::rt::TokioIo` to Hyper. Default routing replays the inspected HTTP
request bytes. Both connections support repeated calls, including after router
closure once the application has accepted them. HTTP parsing and serving remain
application choices; this crate adds no HTTP dependencies.

Unlike Go's one-shot header wrapper, Rust retains partial header progress across async
cancellation; unlike Go's unbounded routing goroutines, TCP routing is bounded.
