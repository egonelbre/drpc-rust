# Plan requirement audit

This checklist separates implementation evidence from outstanding verification.
It is not a release certification. The initial audit used source baseline
`215922b`; subsequent gap closures are recorded in `progress.md`.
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
| M1: metadata and status byte fidelity | Core codecs and Error::code; Go wire vectors; arbitrary byte messages, malformed payloads and limits | Covered locally |
| M2/M3: first terminal result and separate finish barrier | Transition tables, Go state/terminal/flush traces; pending-flush and 28-case teardown matrix | Covered locally |
| M2/M3: live status errors and unknown methods | Both TCP directions preserve codes 0/1/12/77/2^63/u64::MAX and Unicode text, then reuse after each error; unknown method returns 12 and permits reuse | Covered locally; malformed status bodies remain codec/raw-peer cases |
| M2/M3: independent semantic oracle | Bidirectional live Go RPC tests, generated four-shape tests and checked-in state fixtures | Covered locally; no maintainer sign-off recorded |
| M2/M3: slow-consumer backpressure | Read-byte counter stays fixed while outbound send completes; Close/Cancel/Error wait until both messages drain; connection reuse | Covered locally |
| M2/M3: fairness under ready I/O | 32 acknowledged sends with concurrent read progress, then deadline/cancel/shutdown | Covered locally |
| M2/M3: faults at selected byte offsets | 136 EOF/reset/zero-write cases over single/split packets; mutation rejects truncated EOF treated as clean closure | Covered locally |
| M2: dropped queued open consumes no ID | `dropping_a_queued_open_does_not_consume_stream_id`, admission/accounting tests | Covered locally |
| M2: dropped activated open cancels setup | Six metadata/Invoke write/flush stalls verify destruction; an unconsumed post-flush reply verifies Cancel and reuse | Covered locally |
| M2/M3: send/recv/terminal future drop semantics | Full-command-queue pre-enqueue drops for all four operations; accepted output tests; receive retention; three raw-unary drop traces, generated upload-finish and server-stream setup cancellation before reuse, and pooled drop tests | Covered for listed operations; not an automatic API-completeness check |
| M3: full soft cancellation and positive grace | Frame-boundary interruption, busy/pre-Invoke hard cancellation, bounded Cancel write/flush and reuse tests; Go-client handshake confirms peer cancellation/cleanup before reuse; Go fixtures | Covered locally |
| M3: deadlines in queue, during send/receive and across reuse | Paused-time runtime tests and public admission assertions | Covered locally |
| M3: graceful drain, repeated shutdown, owner drop and server abort | Runtime shutdown matrix, original-grace regression, handler/drop/transport notification tests | Covered locally |
| M4: live metadata propagation and call isolation | Both TCP directions echo actual handler-context maps with empty, Unicode and arbitrary-byte entries; empty calls between populated calls verify isolation | Covered locally; malformed/duplicate wire encodings are separate fixture checks |
| M4: descriptor-only generation and standard Prost configuration | `drpc-build`, build-script configuration, extern-path and package fixtures | Covered locally |
| M4: four typed RPC shapes, defaults and canonical paths | Generated DRPC/HTTP compile cases; live 0/1/17-message streaming in both directions, alternating/burst bidi; named `UNIMPLEMENTED` constant | Covered locally |
| M4: deterministic output, rustfmt snapshots, collisions and deny-warnings | Generator determinism test, four snapshots, collision proto and conformance modules | Covered locally |
| M2/M3: lifecycle path, direction, status and duration | Borrowed path and endpoint role at start; terminal outcome and elapsed time at finish; tracing status codes; paused flush/shutdown/server tests | Covered locally; observer-disabled calls do not read the clock |
| M5: docs, tutorial, TLS, semver and migration notes | Strict rustdoc gate, runnable hello/TLS examples, `CHANGELOG.md`; independent consumer and package checks | Covered locally; release decisions below remain |
| M5: no unsafe implementation and dependency review | Workspace forbid lint; source scan; refreshed cargo-deny and cargo-machete on 2026-11-27 | Covered locally at this baseline |
| M5: fuzzing and preservation of findings | Ten targets, all deterministic seeds, ten local 20-minute campaigns (`fuzz-verification.md`) and mutation checks; CI uploads configured | Local evidence; scheduled/hosted runs pending |
| M5: stress, resource stability and repetition | Million-call and 10,100-connection macOS/Linux arm64 runs; 20 local core/adapter repetitions | Covered locally; hosted three-OS repetition pending |
| M5: allocation/copy and timing audit | Framing allocation gates, raw-send storage identity, receive-copy inventory, Rust/Go unary and streaming benches | Partial: end-to-end copy totals and consumer latency budgets absent |
| M6: pool semantics and cleanup | Go cache/logical-client fixtures, readiness accounting/Loom, paused TTL/drop tests and lifecycle fuzz | Covered locally; no universal concurrency proof |
| M6: per-RPC stats | Go payload totals, attempted-frame/failure tests, documented buffered-write differences | Covered locally |
| M6: migration routing | 52 Go fixtures, header/probe/replay and closure tests, TCP/shared-port DRPC/HTTP reuse | Covered locally; TCP acceptance and task cleanup use current-thread task-count barriers |
| M6: HTTP protocols and bounded codecs | Go metadata/framing/request/status/unary/streaming fixtures, generated shared-service tests and fuzz targets | Covered locally within documented Go-compatible shape limits |
| M6: optional dependencies stay out of default core | Nine isolated Cargo consumers in `scripts/check-features.py` | Covered locally on macOS and Linux arm64 |
| Release compatibility manifest | `conformance/compatibility.json` and Cargo/pin consistency test | Present; explicitly unreleased with no release-supported platform rows |

## Concrete remaining work

1. Resolve the transport-inspection contract. The architecture mentions a stream
   inspection method while deferring context helpers and keeping I/O exclusively
   in the driver. Clarification is pending about deferral versus inspection of
   address, identity or application data. The M0–M6 source/evidence review and
   public-async drop audit found no additional public-capability gap after the
   generated constructor documentation and setup-drop regression were added.
   This is a scoped review conclusion, not proof of every possible interleaving;
   the evidence table and its qualifications remain applicable.
2. Execute Windows and the actual hosted platform/MSRV/drift/repetition/fuzz jobs.
   Windows GNU/MSVC library compilation passes at `acd4b46`; this is not execution
   evidence. See `windows-verification.md` for commands and local linker limits.
   The full local Linux arm64 run is at `5477746`; a focused runtime rerun at
   `f3d5c33` covers later changes. Each run retains its documented command scope. Emulated Linux x86-64
   passed at `8ee2341`; its scope is recorded in `linux-verification.md`. The
   checkout's `origin` URL is blank; no hosted repository was supplied in response
   to the pending clarification.
3. Set consumer-specific latency budgets and complete end-to-end copy accounting
   where tooling permits. Current allocation and retained-memory gates remain
   enforceable; measured timing alone does not define a consumer budget.
4. Obtain the plan's Go-maintainer protocol review and real-consumer interface
   sign-off. Neither is established by agent reviews or a locally built example.
   Decide release ownership/security contact and the intended generated-interface
   freeze before publishing. No publication is requested or performed here.

Deferred items remain deferred: a standalone protoc plugin, alternative runtimes,
Tower middleware without a consumer, and additional cache/debug/context wrappers.
The explicit M6 work does not authorize unrelated ecosystem expansion.
