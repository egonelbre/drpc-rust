# Plan requirement audit

This checklist separates implementation evidence from outstanding verification.
It is not a release certification. The source baseline for this pass is `215922b`.
The implementation targets every applicable part of `.plan`; the user's explicit
all-parts request includes M6 pool, stats, migration and HTTP. The current Go
baseline and soft-cancel grace rules in `compatibility.md` supersede the original
plan's older pin and claims that grace is unavailable.

“Covered” below means an implementation and relevant executable checks were
inspected, with local passing results recorded in `progress.md`. It does not mean
every interleaving is proven or every supported-platform gate has run.

## Implementation and executable evidence

| Plan requirement | Current evidence | Assessment |
|---|---|---|
| M0: exact Go pin and reproducible oracle | `conformance/go-pin`, `scripts/prepare-go.sh`, live tests reject a missing required oracle | Covered locally |
| M0: workspace, license, contribution rules and dependency policy | Root manifests, `LICENSE`, `CONTRIBUTING.md`, `deny.toml`; package/license and isolated-consumer checks | Covered locally |
| M0/M2: resumable I/O, never-waking writes, out-of-band abort | `transport.rs`, driver poll budget; wedged Invoke, queue saturation and abort-ordering runtime tests | Covered locally |
| M0/M3: owned send/receive halves in separate tasks | Runtime split-half tests and generated/pooled split tests | Covered locally |
| M1: varints, frame kinds, IDs, splitting and bounded assembly | `wire.rs`; 512 Go vectors, overflow/ID/partial-packet regressions; frame/packet fuzz targets | Covered locally |
| M1: metadata and status byte fidelity | Core codecs; Go wire vectors; arbitrary byte messages, malformed payloads and limits | Covered locally |
| M2/M3: first terminal result and separate finish barrier | Transition tables, Go state/terminal/flush traces; pending-flush and 28-case teardown matrix | Covered locally |
| M2/M3: independent semantic oracle | Bidirectional live Go RPC tests, generated four-shape tests and checked-in state fixtures | Covered locally; no maintainer sign-off recorded |
| M2/M3: fairness under ready I/O | 32 acknowledged sends with concurrent read progress, then deadline/cancel/shutdown | Covered locally |
| M2/M3: faults at selected byte offsets | 136 EOF/reset/zero-write cases over single/split packets; mutation rejects truncated EOF treated as clean closure | Covered locally |
| M2: dropped queued open consumes no ID | `dropping_a_queued_open_does_not_consume_stream_id`, admission/accounting tests | Covered locally |
| M2: dropped activated open cancels setup | `OpenGuard` implementation; Invoke/metadata flush and deadline tests exercise adjacent paths | Direct future-drop trace still missing |
| M2/M3: send/recv/terminal future drop semantics | Accepted send and terminal output tests; receive retention; three raw-unary drop traces and pooled drop tests | Covered for listed operations; not an automatic API-completeness check |
| M3: full soft cancellation and positive grace | Frame-boundary interruption, busy/pre-Invoke hard cancellation, bounded Cancel write/flush and reuse tests; Go fixtures | Covered locally |
| M3: deadlines in queue, during send/receive and across reuse | Paused-time runtime tests and public admission assertions | Covered locally |
| M3: bounded slow-consumer backpressure | Capacity-one delivery and pending inbound state in driver; bounds and fuzz coverage | Explicit slow-consumer/full-duplex/terminal-delay trace still missing |
| M3: graceful drain, repeated shutdown, owner drop and server abort | Runtime shutdown matrix, original-grace regression, handler/drop/transport notification tests | Covered locally |
| M4: descriptor-only generation and standard Prost configuration | `drpc-build`, build-script configuration, extern-path and package fixtures | Covered locally |
| M4: four typed RPC shapes, defaults and canonical paths | Generated DRPC/HTTP compile cases and live interoperability; named `UNIMPLEMENTED` constant | Covered locally |
| M4: deterministic output, rustfmt snapshots, collisions and deny-warnings | Generator determinism test, four snapshots, collision proto and conformance modules | Covered locally |
| M5: docs, tutorial, TLS, semver and migration notes | Strict rustdoc gate, runnable hello/TLS examples, `CHANGELOG.md`; independent consumer and package checks | Covered locally; release decisions below remain |
| M5: no unsafe implementation and dependency review | Workspace forbid lint; source scan; refreshed cargo-deny and cargo-machete on 2026-11-27 | Covered locally at this baseline |
| M5: fuzzing and preservation of findings | Ten targets, deterministic seeds, local campaigns and mutation checks; CI uploads configured | Local evidence; scheduled/hosted runs pending |
| M5: stress, resource stability and repetition | Million-call and 10,100-connection macOS/Linux arm64 runs; 20 local core/adapter repetitions | Covered locally; hosted three-OS repetition pending |
| M5: allocation/copy and timing audit | Framing allocation gates, raw-send storage identity, receive-copy inventory, Rust/Go unary and streaming benches | Partial: end-to-end copy totals and consumer latency budgets absent |
| M6: pool semantics and cleanup | Go cache/logical-client fixtures, readiness accounting/Loom, paused TTL/drop tests and lifecycle fuzz | Covered locally; no universal concurrency proof |
| M6: per-RPC stats | Go payload totals, attempted-frame/failure tests, documented buffered-write differences | Covered locally |
| M6: migration routing | 52 Go fixtures, header/probe/replay and closure tests, TCP/shared-port DRPC/HTTP reuse | Covered locally; two TCP tests still infer readiness using sleeps |
| M6: HTTP protocols and bounded codecs | Go metadata/framing/request/status/unary/streaming fixtures, generated shared-service tests and fuzz targets | Covered locally within documented Go-compatible shape limits |
| M6: optional dependencies stay out of default core | Nine isolated Cargo consumers in `scripts/check-features.py` | Covered locally on macOS and Linux arm64 |
| Release compatibility manifest | `conformance/compatibility.json` and Cargo/pin consistency test | Present; explicitly unreleased with no release-supported platform rows |

## Concrete remaining work

1. Add direct public traces for dropping an activated open during setup, including
   a pending Invoke flush. Distinguish connection destruction before Invoke
   completion from reusable cancellation after activation.
2. Add the explicit slow-consumer/full-duplex trace: fill delivery capacity, show
   reads stop and peer terminal processing waits, demonstrate outbound progress,
   then resume receive and verify the terminal result and cleanup. Document the
   terminal-delay behavior for callers.
3. Remove readiness sleeps from the migration TCP tests or replace their setup
   with an observable acceptance/inspection barrier. A timeout may bound failure;
   elapsed time must not establish readiness.
4. Finish the requirement-by-requirement review of the remaining plan details.
   This table is an index to inspected evidence, not a substitute for checking
   individual event classes, public async methods and fixture scope.
5. Execute Windows and the actual hosted platform/MSRV/drift/repetition/fuzz jobs.
   Local Linux arm64 results are recorded at source revision `5477746`; subsequent
   changes are not automatically covered by that run. Linux x86-64 remains
   unverified. The checkout's `origin` URL is blank; no hosted repository was
   supplied in response to the pending clarification.
6. Complete the longer fuzz campaign gates, and retain/replay any findings. Local
   31- and 181-second campaigns do not establish the configured 20-minute runs.
7. Set consumer-specific latency budgets and complete end-to-end copy accounting
   where tooling permits. Current allocation and retained-memory gates remain
   enforceable; measured timing alone does not define a consumer budget.
8. Obtain the plan's Go-maintainer protocol review and real-consumer interface
   sign-off. Neither is established by agent reviews or a locally built example.
   Decide release ownership/security contact and the intended generated-interface
   freeze before publishing. No publication is requested or performed here.

Deferred items remain deferred: a standalone protoc plugin, alternative runtimes,
Tower middleware without a consumer, and additional cache/debug/context wrappers.
The explicit M6 work does not authorize unrelated ecosystem expansion.
