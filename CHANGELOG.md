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

This version has not been declared release-ready. See `docs/progress.md` for
remaining gates and `docs/compatibility.md` for intentional wire-reader differences.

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
