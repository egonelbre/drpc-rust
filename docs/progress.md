# Implementation and release gates

This is a work log, not a release certification. The active task is to implement
all applicable parts of `.plan`, including current Go soft-cancel behavior.

Completed slices:

- Verified local/origin/public Go main and pinned the same exact revision.
- Cargo workspace, Tokio runtime crate, Prost build crate, license, CI matrix.
- Bounded codec, strict metadata/status, inline write headers and borrowed payloads.
- 512 Go vectors, live codec comparisons, explicit parser-difference regressions.
- Tokio driver with resumable I/O, rotating poll budget, capacity-one inbound,
  bounded commands, out-of-band shutdown and abort.
- Client/server raw streams, owned halves, unary convenience, metadata, deadlines,
  soft cancellation with frame-boundary grace, sticky errors, handler cleanup.
- Deterministic short-I/O, wedged-write, terminal-write cancellation, dropped-future,
  split-half ownership, connection reuse, shutdown, panic and accepted-output tests.
- Generated four-shape Rust/Rust and Go/Rust interoperability in both directions.
- Descriptor-driven generation, compile cases for nested/imported/extern types,
  protobuf wrappers, keywords, helper collisions and numeric/case-folding names.
- Codec fuzz targets seeded from Go vectors; local smoke campaigns completed.

Still to complete or broaden:

- Stateful hostile-peer and lifecycle fuzzing, exhaustive event coverage/model tests.
- Additional fault/fairness, shutdown/drop, deadline and cancellation matrix cases;
  long stress/leak runs and allocator/copy measurements.
- Observability hooks, TLS example, benchmarks and recorded performance budgets.
- Dependency/license/advisory audit; release docs and public-item audit.
- CI execution on Linux/macOS/Windows, MSRV, scheduled fuzz/stress/main-drift jobs.
  The configuration exists; local passing tests do not prove remote jobs passed.
- M6 scope clarification: the plan gates pool/stats/migration/HTTP adapters on a
  consumer; the user has been asked whether all should be included regardless.

Current evidence is recorded in the conformance/fuzz READMEs and individual
commit history. No final release or complete-plan claim has been made.
