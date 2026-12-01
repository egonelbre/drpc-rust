# Changelog

## Unreleased 0.1.0

Initial implementation: bounded DRPC framing, Tokio client/server streams,
metadata, explicit cancellation and deadlines, current Go soft-cancel grace,
generated Prost services, observability hooks and TLS integration example.
Optional keyed pooling includes lazy logical clients, cancellation-safe return,
and generic generated clients whose default types remain direct connections.
Optional per-RPC payload statistics preserve Go's normal-call totals, with
documented buffering differences for failed writes.
Compatibility targets the exact Go revision in `conformance/go-pin`.
`Error::code()` exposes a remote status code without allocation; local failures
return zero and remain distinguishable by their error variants.

This version is unreleased. See `docs/testing.md` for recorded test runs and
`docs/compatibility.md` for differences from Go.

## Compatibility policy

Before 1.0, patch releases preserve public Rust APIs and generated-source APIs.
Breaking changes require a minor version and an explicit migration note here.
Wire compatibility, generated-source compatibility and Rust API compatibility
are reviewed separately; passing wire tests alone does not justify an API break.
The `conformance` feature exposes unstable test machinery and is excluded from
the public compatibility promise.

Every release records its exact Go baseline, declared MSRV, supported platforms
and passing release matrix. A Go-main drift result does not change that baseline.
An MSRV increase requires a minor release and a note here. There are no migration
instructions from a previous published Rust release yet.

## Pre-release correction: response completion

Unary and generated client-streaming calls now return the first response without
waiting for peer EOF. They close the stream and wait for local I/O cleanup before
returning it to a pool. This matches Go's first-response behavior and avoids
deadlocking handlers that wait for client closure after sending a response.
Regenerate bindings to update client-streaming `finish()`; unary uses the runtime.

Server handlers can now await their stream's `finish()` during cleanup. The
connection still waits for handler return before admitting the next RPC.

## Pre-release migration: local error termination

`send_error(status)` now leaves the local stream terminal result as
`Error::ErrorSent`, matching Go's local termination reason. Previously it exposed
`Error::Remote(status)` to the sender as though the status came from the peer.
The peer still receives the original status unchanged. Update exhaustive matches
on `Error` to handle the new `ErrorSent` variant, and update code that inspects
local `finish()` or `recv()` after sending an error. A receive side that already
reached EOF continues to return EOF; `finish()` reports `ErrorSent` independently.

## Pre-release correction: pending transport flushes

Remote terminal packets no longer let `finish()` complete or release a connection
while its transport flush is pending. An interrupted message's written prefix
also flushes before reuse. Callers may observe a longer wait from `finish()` on
buffered transports; configured deadlines, cancellation and shutdown still bound
teardown. Sends already flushing when remote Close/Error arrives can succeed;
remote Cancel returns cancellation even if that flush then fails. A failed flush
always closes the connection. No public signatures changed.

## Code generation name collisions

Services named `Send`, `Sync`, `Default`, `Result`, `Option` or `Into` now compile
without shadowing standard-library paths used by generated helpers. The compile
matrix also covers `From`, `ToString` and `Clone`, all four RPC shapes, and HTTP
generation. Generated public names, wire paths and signature meaning are unchanged;
regeneration only qualifies the affected library references.

## Pre-release correction: supervisor abort completion

Supervisor abort now drops the transport before waking `finish()` waiters,
returning the call's pool permit, or publishing `CallFinished`. Previously these
could become visible while the aborted driver still owned pending transport I/O.
Ordinary error cleanup already used the corrected ordering.

## Named unimplemented status code

`drpc::UNIMPLEMENTED` exposes Go's code 12 as a public `u64` constant. Generated
method defaults use it; unknown paths return Go's code-0 mux error.
Newly regenerated bindings require a runtime
that exports this constant, so update `drpc` together with `drpc-build` when
regenerating. Existing bindings with the numeric code continue to work.

## Pre-release migration: lifecycle observation

`Event::CallStarted` now includes a borrowed RPC path and local `Role`;
`Event::CallFinished` includes elapsed time through call cleanup. Update exact
field patterns to bind the new fields or include `..`. The tracing observer now
records UTF-8 RPC paths, roles, remote status codes and elapsed time. Applications
that need to redact paths can supply their own observer. Payloads, metadata and
peer error text remain omitted from the provided tracing sink.

## Pre-release correction: idle soft-cancel timeout

The default `ConnectionOptions::cancel_write_timeout` is now 100 ms instead of
1 second, matching the later Go cancellation fix reviewed at `4e43996`.
It bounds the Cancel write and flush when soft cancellation is enabled without
a positive grace period. Applications can still set a different timeout.
