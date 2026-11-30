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
- Hostile-peer and lifecycle-input fuzzing with virtual-time shutdown assertions
  and independent wall-clock per-input limits; ASan RSS artifact replayed.
- A 1,000,000-call stress run across 100 connections, including repeated cancellation
  and reuse, completed locally. Scheduled CI repeats it on all supported platforms.
- Separate timing and allocation benchmarks against the pinned Go reference;
  zero writer-framing allocations and a warmed retained-allocation budget.
- Borrowed lifecycle/byte events, explicit soft-cancel outcomes, optional structured
  tracing, and protection against observer unwinding during cleanup.
- Verified TLS example and hostname rejection; idle transport shutdown attempts
  close notification within the existing drain deadline.
- Dependency/license/advisory audit passes locally, including example dependencies.
- MSRV, scheduled fuzz/stress and informational Go-main drift jobs configured.
- Buildable generated-client/server tutorial, architecture decisions and unreleased
  changelog with wire/API/MSRV compatibility policy.
- 28 remote-event/half-close traces, first-terminal-result and connection-reuse
  assertions, plus owner-drop, aborted-server and inactivity cleanup regressions.
- Four-worker stress and 32 contending client clones; streaming/cancel benchmarks,
  tutorial build-cost measurements and unused-dependency CI checks.
- Allocation-free status rejection/terminal no-op and pre-sized metadata writes.
- 72 direct Go-stream state fixtures covering every half-close combination,
  known/reserved/unknown kinds and both control bits; public Rust outcomes match.
- Isolated TCP resource soak: 10,100 connections including warm-up, cancellation,
  reuse and abrupt disconnect; local descriptor/RSS/allocation budgets pass.
- Optional pool readiness includes queued calls and cancellation cleanup, with
  Loom acquisition/release models and paused-runtime waiter/drop regressions.
- Keyed cache with FIFO limits, cancellation-readiness filtering, reusable close
  and one expiration task; warmed take/put allocation checks pass locally.
- 1,600 pinned-Go cache operations across 16 limit combinations match actual
  Rust connection selection and closure after each step. A regression trace
  caught and fixed unrelated-key cleanup changing later FIFO eviction.
- Lazy cache acquisition and owned leases defer active-call return through
  cancellation cleanup. Generated unary/streaming clients reuse leases, and
  warmed acquire/drop cycles allocate nothing. Dropped dial/release futures and
  active lease drop outside Tokio have regression coverage.
- Logical pooled unary clients share cache entries while keeping independent
  close state; dialing observes call deadlines/cancellation, and dropped calls
  return their connection after soft-cancel cleanup.
- Logical pooled streams return automatically after cleanup; finish waits for
  cache return, including on owned receive halves. Concurrent checkout, split
  ownership, dropped finish waits and last-half cancellation have runtime tests.
- Generated clients accept direct or pooled connections through static byte
  interfaces. All four typed RPC shapes reuse one pooled connection, including
  spawned split halves; direct-client defaults and source snapshots are checked.
- Pool lifecycle hardening: 8,192 seeded operations, a 19,549-input local ASan
  campaign, and 512 streaming calls on four workers while clearing the cache.
  Teardown checks driver release and server joins; CI schedules pool fuzzing.
- 252 logical pooled-client operations match pinned Go dial counts, call errors
  and handle closure across 12 policies, including stream completion before reuse.
- Optional per-RPC payload stats match Go's normal/error client-server fixture;
  frame-attempt accounting has short-write, pending, failure and cancel tests.
  Go buffering differences on failed writes are explicitly documented.
- Migration transport primitives preserve partial header/probe progress and
  replay unmatched prefixes. A short-I/O DRPC reuse test passes; warmed adapter
  cycles allocate nothing.
- Bounded migration routing shares listener-like route queues, strips/replays
  prefixes, times out slow peers and drains queues during closure. A regression
  prevents reserved capacity from delivering after closure.
- 52 pinned-Go migration fixtures match header output, write counts, routing,
  prefix stripping/default replay and short-input rejection across read chunks.
- HTTP metadata primitives match 269 pinned-Go cases, preserve literal plus and
  binary fields, and reject malformed input before allocating. Reused header
  writes and plain-field reads allocate nothing.
- HTTP protocol selection and grpc-web frame output match 50 pinned-Go handler
  cases. Inline headers, borrowed binary parsing and stack-buffer text encoding
  pass allocation checks.
- Bounded HTTP error encoding matches 117 pinned-Go responses, including binary
  named codes, malformed UTF-8, Twirp HTTP statuses and grpc-web trailers.
  Reused status writes and limit rejection allocate nothing.
- Tokio HTTP request decoding preserves partial reads across cancellation and
  matches 260 Go cases across five read chunk sizes. Binary/text empty frames
  allocate nothing; nonempty frames allocate one payload buffer. Twirp oversize
  rejection and text-input bounds deliberately harden Go behavior.
- Direct unary HTTP dispatch matches 72 Go exchanges, with a real Hyper/Tokio
  TCP reuse test. Binary response headers stay inline and payloads are shared.
- Bounded HTTP server streaming matches 36 Go cases, including Twirp fallback.
  Bodies own handler futures; drop/panic/cancelled-send tests verify cleanup.
  Real TCP confirms delivery before handler completion, and static-message
  emission has a measured four-allocation baseline for 1,024 messages.

- Opt-in generated HTTP registration shares the service implementation with DRPC;
  typed protobuf/JSON behavior matches 36 Go fixtures. JSON output is bounded in
  both serialization passes and has a one-allocation string encoding baseline.

The requirement index and concrete gaps are tracked in
[plan-audit.md](plan-audit.md). The chronological entries below remain evidence,
not a substitute for that audit.

Remaining implementation and audit work:

- Complete the lifecycle model and requirement-by-requirement trace audit.
  Commands, active-stream packets, cancellation policy, safe interruption,
  completion barriers, write outcomes, handler results and stream-ID routing now
  have exhaustive decision tables, as do client/server admission, timer expiry
  and supervisor decisions. First-terminal publication and hard teardown now have
  the source audit and expanded runtime matrix recorded below; broader async
  fault and fairness coverage still needs requirement-by-requirement review.
  These tables do not replace independent Go traces and public-interface tests.
- Finish the public-interface and release-documentation audit. Optional dependency
  isolation now has an isolated-consumer check below. M6 pool, stats, migration
  and HTTP baseline implementations and Go fixtures now exist; their
  implementation is no longer a pending milestone.

Remaining verification gates:

- Complete the fault/fairness, shutdown/drop, deadline and cancellation matrix
  audit. Recent tests cover graceful shutdown, deadline queueing and reuse, and
  abort notification ordering, but do not certify every planned interleaving.
- Complete remaining platform/long-campaign verification. Local macOS and Linux
  arm64 million-call and 10,100-connection resource runs now pass; Windows remains
  unverified.
- Measure end-to-end copy counts and record consumer latency budgets. Unary,
  alternating-stream and pipelined-stream timing now have local measurements;
  allocation counts do not establish copy counts or universal throughput.
- Execute Linux/macOS/Windows, MSRV, scheduled fuzz/stress and Go-main drift CI
  jobs. Configuration and local macOS passes do not prove remote job results.
- Audit remaining pool/stats/migration/HTTP concurrency and fuzz requirements
  against their implementation and existing fixtures.

Current evidence is recorded in the conformance/fuzz READMEs and individual
commit history. No final release or complete-plan claim has been made.

The terminal-state differential matrix adds 216 traces covering six local/remote
termination reasons, prior receive half-close, all known packet kinds plus unknown
kind 63, and both control bits. It checks the retained finish result, terminal
no-ops, and same-connection reuse. This found and fixed local send-error results
being mislabeled as peer errors. It does not establish exhaustive state/event
coverage for writes in flight or transport failures.
The full required-Go workspace suite and Clippy pass after this correction.
All 288 live/terminal traces passed ten consecutive local runs; a 31-second
lifecycle fuzz run completed 72,118 inputs without a finding.

True pending-flush regressions now cover local/remote terminal events, flush
failure, discarded message prefixes, cancellation timeout and retained send
futures. They found premature connection release on remote termination and
incorrect pending-send outcomes. Six pinned-Go flush traces verify success/error
and cancellation precedence. The required-Go workspace suite and Clippy pass;
the flush regressions passed ten consecutive local runs. Allocation measurements
remain 59 allocations/14,495 bytes per unary call and zero for framing. A
31-second lifecycle fuzz run completed 73,184 inputs without a finding.
The final 31-second connection-driver fuzz run completed 453,455 inputs without
a finding; these short runs supplement rather than replace the long-soak gates.

A shared public-client flush-fault harness now runs 768 deterministic schedules
and backs a dedicated fuzz target. It varies write budgets, flush failures,
terminal packets, deadlines, cancellation, EOF and supervisor abort, then checks
finish ownership and joined teardown. A 31-second local campaign completed
183,411 inputs; the full required-Go suite and Clippy pass. Restoring the old
premature-flush-release implementation caused the new suite to fail as intended.
Short and scheduled CI campaigns are configured but have not been run remotely.

The extended local release-mode stress gate passed one million calls across 100
connections in 30.21 seconds. The TCP resource gate passed 10,000 measured
connections plus 100 warm-up connections, including 101 entered-handler deadlines
and reuse afterward. Every batch left zero active driver/call/parked-handler
counts; descriptors stayed at 11, net retained allocation at 0–1,472 bytes, and
RSS at 3.06–3.13 MB. These are macOS results; Linux/Windows and longer-duration
soaks remain unverified. Deadline expiry before handler entry is classified
rather than waiting indefinitely for a notification.

Strict rustdoc now passes for all five publishable crates with both default and
all features, denying warnings and undocumented public items (the intentionally
hidden conformance wire module remains excluded). HTTP protocol fields gained
missing docs, and its stale generated-registration note was corrected. Four
crate-root examples execute as doctests; the Prost build-script example compiles.
Core and HTTP documentation also pass without default features. A temporary
standalone Cargo project built the hello proto/build script/source with explicit
dependencies and printed `Hello, Rust!` over loopback TCP. The required-Go suite
and Clippy pass; CI now includes strict public-crate rustdoc checking.

The public-interface audit found generated code failing for six valid service
names that shadowed standard-library types or traits. Helpers now use qualified
core paths. Nine service-name fixtures, each with all four RPC shapes, compile
through both generators under denied warnings. Generated/runtime/HTTP snapshot
checks, the full required-Go suite and Clippy pass. Review confirmed no public-name,
wire-path or signature-meaning change; snapshot differences are path qualification
and formatting only.

The keyword audit additionally found `Self_Client` rejected by the compile
matrix's denied naming warnings. A narrow declaration-only allowance preserves
its existing public spelling instead of renaming the client. The `Self` service
now compiles across all shapes and both generators; a typed call through its
escaped public names returns the expected default status and joins its server.

Accepted-command and active-stream packet decisions now share one payload-free,
allocation-free transition function. An independent table enumerates all 6,144
combinations of half-state, terminal state, kind and direction/control bit. The
full required-Go suite and Clippy pass, and both implementation reviews found no
actionable issue. Upstream main still matches the pinned Go revision. This is an
increment toward the planned exhaustive lifecycle model; cancellation, transport
progress and supervisor events still need that treatment.
A 31-second flush-fault fuzz campaign completed 235,545 inputs without a finding.
Allocation checks remain at zero for framing and 59 allocations/14,495 bytes per
unary call.

Cancellation requests now use the same allocation-free transition function,
with 128 exhaustive policy combinations. The existing terminal-write regression
now runs 24 scenarios across write/flush stalls, zero/positive grace, cancellation/
deadline and three terminal kinds. Each verifies immediate transport teardown,
the first terminal result and observer outcome. The full required-Go suite,
Clippy and both reviews pass. Timer registration and flush ownership remain in
the driver; this does not yet complete the full lifecycle model.
The 31-second flush-fault fuzz run completed 233,233 inputs without a finding;
allocation checks remain unchanged (zero for framing, 59 allocations/14,495 bytes
per unary call).

Packet-boundary interruption and finish readiness now use the central decision
function, with 256 additional combinations covering remote stop, cancellation,
pending Cancel, terminal state, pending I/O, inbound delivery and handler state.
All core tests pass. A temporary mutation removing the pending-I/O finish guard
made the terminal-flush regression fail because a terminal operation completed
before flush release; restoring the guard passed. Invocation, flush result
publication, timer expiry and supervisor teardown still need model coverage.
The full required-Go suite, Clippy and both reviews pass, including transition
tests without default features. A 31-second flush-fault campaign completed
228,506 inputs without a finding. Allocation counts remain zero for framing and
59 allocations/14,495 bytes per unary call.

The hard-teardown audit found supervisor abort publishing call completion before
transport drop. Normal asynchronous error cleanup already dropped it first; the
destructor fallback now does too. A regression using a synchronous completion
waker and observer failed on the original abort path and passes after the fix
across eight cancellation/deadline/flush-failure/abort and terminal/live cases.
It also verifies first-terminal preservation and one completion notification.
The required-Go workspace suite, Clippy, strict core rustdoc and both reviews
pass. Twenty-five repeated regression runs passed all 200 scenarios. A 31-second
flush-fault fuzz campaign completed 232,660 inputs without a finding. The fix
changes cleanup ordering without adding allocations.

Write-flush acknowledgements and pending-send replies now use the central
transition function. Normal completion and failed transport cleanup share reply
precedence, with 2,112 additional exhaustive combinations. A gated runtime test
checks metadata-to-Invoke sequencing and that open remains pending until Invoke
flushes. Existing first-terminal and Go flush-outcome traces remain the independent
oracle; initial invocation, timer expiry and supervisor events are not yet fully
modeled.
The full required-Go suite, Clippy and both reviews pass. A 31-second flush-fault
fuzz campaign completed 219,967 inputs without a finding. Allocation checks remain
at zero for framing and 59 allocations/14,495 bytes per unary call.

The shutdown audit added a focused before-grace matrix, complementing existing
expiry and abort tests. Public client/server scenarios gate an active unary
handler, verify successful response during drainage, reject queued/new client
opens, preserve drainage after dropping a shutdown wait, and complete concurrent
repeated shutdown. Both scenarios join the server and verify transport drop;
the server handler verifies it was not cancelled prematurely.
Review strengthened the dropped-wait check to reject a new open before any new
shutdown call, and explicitly established two pending shutdown waiters before
releasing the handler. The final test passed 100 repetitions (200 scenarios),
the full required-Go suite and Clippy. Both reviews are resolved.

The deadline matrix now covers already-expired, queued and capacity-waiting opens
without consuming stream IDs or disturbing the active call; receive-time expiry
with hard teardown or soft Cancel and reuse; retained Deadline after subsequent
cancellation; and a request/response completed one millisecond before deadline
whose old timer cannot affect the next active stream. These use paused time and
public operations, with wire assertions and watchdog-bounded cleanup.
All three regressions passed 50 repetitions each (200 top-level scenarios).
The full required-Go workspace suite, Clippy and both reviews pass.

Handler completion now uses the central transition function, with 32 combinations
covering success, status errors, panics and aborts across half/terminal states.
The driver retains bounded payload encoding and accepted-command ordering.
A regression panics in a handler destructor after remote Close triggers abort;
the connection must still close fatally while the client's first terminal result
remains Closed. Ordinary terminal-handler abort remains nonfatal cleanup.
The full required-Go suite, client-only core tests, Clippy and both reviews pass.
A 31-second lifecycle fuzz campaign completed 82,982 inputs without a finding.
Allocation counts remain zero for framing and 59 allocations/14,495 bytes per
unary call.


The dependency-isolation audit found no current leak into the core default graph.
A new offline consumer check covers core default/minimal/stats/tracing, pool,
migration, HTTP binary/JSON and combined adapters, without workspace feature
unification. It checks exact core features and rejects known optional ecosystem,
codegen and test dependencies where disallowed. All nine local cases pass;
deliberately introduced server-feature, HTTP and JSON leaks were rejected.
The check is wired into each platform CI job after the all-feature build. Those
remote executions remain unverified.
The required-Go workspace suite and Clippy pass after adding the check. Both
reviews found no actionable issue; the explicit dependency list must be extended
when new optional packages are introduced.

The package audit found all five publishable archives missing the MIT license
text, and core/generator archives missing README files. Each crate now includes
the repository license verbatim; core and generator gained package READMEs.
A CI check assembles the archives, checks those files, and builds a fresh consumer
of extracted sources with every declared feature. Sibling dependencies are
patched only to extracted archives, never to workspace sources. This works around
Cargo 1.100's native multi-package verification error (`no hash listed` for the
unpublished drpc sibling) without publishing or skipping the archive build.
The local archive check, full required-Go suite, Clippy and both reviews pass.
Remote platform package checks remain unverified; this is not release certification.


Performance coverage now includes pipelined 16-message echo over Rust duplex/Go
pipe and TCP at 64 B, 4 KiB, 64 KiB and 1 MiB. Sending and receiving run concurrently,
with untimed payload checks and counted responses/EOF. All eight Rust and eight
Go cases completed in sequential, nonoverlapping runs. Timings and reproduction
commands are recorded in docs/performance.md with scheduler, transport and
per-stream goroutine costs explicit. These are measurements, not release budgets.
The required-Go workspace suite and Clippy pass; both reviews found no actionable
issue. No production transport behavior or allocation path changed in this slice.


Connection packet routing now uses the central transition function, with 96
combinations covering endpoint role, active-call presence, stream-ID relation
and half/terminal states. Runtime traces verify stale Message/Error isolation
across reuse, rejection of future client-side IDs, and higher server-side Invoke
waiting for interrupted handler cleanup before replacement. The driver's active
ID remains equal to its last accepted ID; metadata alone does not advance it.
The required-Go suite, client-only core tests, Clippy and both reviews pass.
Both routing regressions passed 25 repeated runs each. A 31-second lifecycle
fuzz campaign completed 68,758 inputs without a finding. Allocation budgets remain
unchanged: zero framing allocations and 59 allocations/14,495 bytes per unary.


Client/server admission now uses the central transition function: 64 client
combinations cover abandonment, cancellation and expiry; 4,096 server combinations
cover metadata, Invoke, draining rejection and invalid kinds across half states.
Encoding limits and stream-ID assignment remain after eligibility checks. The
public queue regression now checks simultaneous cancellation/deadline readiness
before open, while queued and while waiting for capacity, then verifies IDs and
successful connection reuse. Existing metadata and draining-server traces pass.
The required-Go workspace suite, client-only tests, Clippy and both reviews pass.
A 31-second lifecycle fuzz campaign completed 67,449 inputs without a finding.
Allocation counts remain zero for framing and 59 allocations/14,495 bytes per
unary call. Public rejection tests validate caller-visible precedence; the direct
driver admission branches are additionally covered by the decision tables.


Early client admission now rejects already-cancelled or expired calls before
allocating call state and reply channels, retaining later select/driver checks
for races. The pre-change cancelled-open measurement was nine allocations per
call; the new gate requires zero for 1,000 calls in each cancelled/expired/both
case using prepared options and static paths. A single 64-byte cold allocation
was isolated to caller-owned option cloning, not open, and is warmed separately.
Successful unary counts remain 59 allocations/14,495 bytes. The full required-Go
suite, Clippy and both reviews pass.
Client-only tests also pass. A 31-second flush-fault fuzz campaign completed
234,030 inputs without a finding.


Supervisor and timer decisions now have 144 independent combinations in the
central transition function. Lazy timer polling and stored-reason precedence are
preserved. A paused-time regression synchronizes driver progress before advancing
time and proves repeated shutdown waiters do not extend the original grace.
The required-Go workspace suite, client-only tests, Clippy and both reviews pass.
A 31-second flush-fault campaign completed 224,238 inputs without a finding.
Writer framing remains at zero allocations/reallocations for 10,000 split 64 KiB
packets; successful unary remains 59 allocations/14,495 bytes per call, and
already-cancelled/expired opens remain allocation-free.


The first-terminal publication audit traced every setter through CallState's
OnceLock and checked the separate normal/hard completion paths. The hard-teardown
regression now has 28 cases: live, local Close/Error, remote Close/Error/Cancel and
successful half-close completion crossed with cancellation, deadline, flush
failure and supervisor abort. Each checks the exact retained result, one wake,
one finish event and transport destruction before notifications. Remote receive
provides the publication barrier while a pending flush holds completion.
All 100 repeated runs passed (2,800 schedules), as did the required-Go workspace
suite and Clippy. Both reviews passed after correcting the new live-abort test
expectation to Shutdown. Production code and allocation paths are unchanged.


Always-ready I/O coverage now includes deadline, explicit cancellation and
zero-grace shutdown. Each scenario synchronizes 32 completed sends and verifies
read progress after opening, then checks its exact terminal reason and transport
cleanup. The three cases passed 100 repetitions, the required-Go workspace suite
and Clippy; both reviews passed after excluding setup reads from the assertion.
The fault-adapter audit found remaining deterministic coverage to add: selected
byte-offset read/write failures, including reset after a partial transfer.
Go main was rechecked on 2026-11-27 and still matches the pinned 8bb7424 revision.


Extended local adapter fuzzing completed 102,989 pool schedules and 961,668 HTTP
request inputs in 181 seconds per target without a finding. Both used ASan, a
10-second per-input timeout, a 512 MiB process cap and bounded input lengths.
The fuzz README records exact settings and limits; these accumulated-corpus runs
do not establish semantic conformance or satisfy the unexecuted 20-minute remote
CI campaigns.


The selected-byte-offset fault gap now has 136 deterministic public-client
cases covering read EOF/reset and write zero/reset over single/split frames,
including complete-packet controls. The adapter limits successful transfers to
two bytes; assertions check exact output prefixes, no partial message delivery,
precise retained failures, transport drop and failed reuse. Temporarily treating
truncated EOF as clean closure made the test fail at offset one; production
source was restored. All 50 repeated runs passed (6,800 cases), together with
the required-Go workspace suite, client-only tests and Clippy. Both reviews
found no actionable issues. No production allocation or transport behavior changed.


The optional-adapter audit found migration and HTTP tested separately but no
shared-port integration. The new TCP scenario serves prefixed DRPC and
Hyper/Twirp through named/default routes on one listener. Four paired echo calls
verify prefix stripping/replay and connection reuse; after the first responses,
router closure rejects route accepts while the remaining calls continue on
application-owned transports. All routing, server and client connection tasks
are joined. The migration README now records this integration and its wiring.
The scenario passed 50 repeated runs (400 RPCs), the required-Go workspace suite
and Clippy. Both reviews found no actionable issues. No production code,
allocation paths or dependencies changed.


The copy audit now checks raw send payload storage through the public AsyncWrite
boundary. Forty-eight cases cover sliced heap payloads through 64 KiB, frame
splitting, short writes and Pending polls, checking every accepted payload range
against its original address. A temporary copy in the driver packet constructor
was detected; production source was restored. The performance document separates
this write-path evidence from the two explicit receive copy stages and unmeasured
transport/allocator/typed-codec copies. It does not claim end-to-end zero-copy.
The required-Go workspace suite, Clippy, allocation benchmark and both reviews
pass. Writer framing remains allocation-free; unary counts remain 59 allocations
and 14,495 bytes per call. No production code changed.


Linux arm64 verification now passes from a clean archive of 5477746 in an isolated
Docker container, using Rust/Cargo 1.100.0 and Go 1.27.2. This includes required-Go
workspace tests, client-only tests, strict docs, fmt/Clippy, dependency isolation,
packaged consumers, Loom, all allocation gates and TLS. The million-call stress
run passed in 132.86 seconds; the TCP resource soak passed 10,000 measured plus
100 warm-up connections with 11 descriptors, 0–1,344 retained bytes and
2,985,984–3,137,536 resident bytes. All 101 deadline handlers were entered.
The runner exited zero and was removed; docs/linux-verification.md records the
image digest, source revision, commands, results and log hash. Linux x86-64,
Windows and hosted CI are not established by this Linux arm64 run.


Scheduled hardening now defines 20 fail-fast repetitions of the core, pool,
migration and HTTP unit/integration suites on each configured OS before the
existing million-call and resource workloads. The exact repetition command passed
locally 20 times; an injected Cargo exit42 stopped the extracted workflow shell
after one invocation. YAML parsing, shell syntax, the required-Go workspace suite
and both reviews pass. This adds a reproducible flakiness gate; it does not claim
the hosted jobs ran or that repetition proves all interleavings safe.


Fuzz smoke CI now retains corpus/artifacts after ordinary target failures, with
ten-second per-input timeouts on all ten targets and a twenty-minute job cap.
Scheduled HTTP request input length now matches the harness's 4 KiB limit. YAML
parsing and structural checks pass; a representative frame command with the new
timeout completed 221,843 executions in two seconds. Both reviews pass. Actual
hosted artifact upload remains unverified and depends on reaching that step.


The public-interface audit found the planned named unimplemented code missing.
`drpc::UNIMPLEMENTED` now exports Go's `drpcerr.Unimplemented = 12`; core/HTTP
unknown-method handling and generated defaults use it. Snapshots were regenerated
from actual Cargo outputs and formatted. Existing numeric fixture assertions
remain independent and pass, along with the required-Go suite, client-only tests,
Clippy and strict public docs. Both reviews passed. The changelog records that
newly regenerated bindings require the updated runtime; old numeric bindings
remain compatible. No wire value, message or allocation path changed.

The 2026-11-27 dependency refresh passed cargo-deny advisories, bans, licenses and
sources with no ignored advisories. Cargo-machete found no unused dependencies.
Duplicate-version warnings remain allowed by the repository's configured policy.


The compatibility audit now has a versioned machine-readable manifest under
conformance, recording the exact Go revision, all publishable crate versions,
MSRV/edition, fixture format and four RPC shapes. Wire deviations and generated
source changes have separate references. A Cargo-metadata test rejects stale
versions/pins and guards the explicit unreleased/no-supported-platform status.
Deliberate crate, pin and support-list mismatches all failed as intended; the
restored manifest passes the full required-Go suite and Clippy. Both reviews
passed. Fixture schema meaning and release-support evidence still require review;
this structural check does not certify either by itself.


The per-operation drop audit added direct raw-unary coverage, beyond the existing
pooled-unary tests. Three public traces drop unary during a partial request frame,
while waiting for a response and after the peer sends a response without its
terminator. They verify accepted output, Cancel/control/IDs and connection reuse.
Positive grace completes only the partial frame, with no complete request
delivered. All 100 repeated runs (300 scenarios), required-Go workspace tests,
client-only tests, Clippy and both reviews pass. README drop semantics now
explicitly distinguish unary ownership from dropping an accepted send future.


The activated-open drop audit gap is closed by seven direct public traces: six
metadata/Invoke write/flush stalls, plus an unconsumed successful open reply.
Stalled setup is destroyed without releasing its gate, despite long soft grace;
post-flush abandonment sends Cancel and reuses the connection. All 50 repeated
runs (350 cases), required-Go tests, client-only tests, Clippy and both reviews
pass. Only tests and documentation changed.


The slow-consumer trace now covers peer Close, Cancel and Error. After delivery
fills, newly available transport bytes remain unread while an outbound Message
completes. Draining both messages exposes the exact terminal result; the next
call reuses the connection despite a stale old-stream packet. All 50 repeated
runs (150 scenarios), required-Go workspace tests, client-only tests and Clippy
pass. Spec review found no issue; the standards review caught a stale audit row,
which was removed. README now explains terminal delay and that finish does not
drain receive delivery. Production write paths are unchanged.


Migration TCP tests now observe the spawned inspection task before queueing the
next connection or aborting the listener. Each test owns an explicit
current-thread runtime, so the router and inspection tasks provide an acceptance
barrier without readiness sleeps or production hooks. Both tests also wait for
zero live tasks after termination, under their existing failure watchdogs. All
100 repetitions (200 scenarios), required-Go workspace tests, Clippy and both
reviews pass. The count proves acceptance, not that prefix inspection has polled.


The command-capacity drop matrix verifies send, CloseSend, Close and Error before
enqueue. One partial frame keeps the driver busy, a second accepted Message fills
the capacity-one command queue, and the third operation times out awaiting a
reservation. Exact peer packet kinds, payloads and IDs prove it emits nothing and
consumes no ID; marker delivery, clean finish and stream-2 reuse prove it leaves
the stream usable. All 100 repetitions (400 cases), required-Go workspace tests,
client-only tests, Clippy and both reviews pass. No production path changed.


Migration dispatch now has a caller-drop trace at full route capacity for both
named and default routes. With a complete prefix and an occupied delivery slot,
a 1 ms caller timeout abandons dispatch before its configured 60-second timeout.
Peer EOF proves the abandoned transport closes; the queued transport remains
usable, no abandoned item appears later, and the next dispatch succeeds. All 100
repetitions (200 scenarios), required-Go workspace tests, Clippy and both reviews
pass. Production routing and write allocations are unchanged.


Fresh fuzz setup now seeds the three HTTP targets from pinned Go fixtures instead
of leaving them with empty corpora. Framing also retains the JSON float and status
expansion regressions. The script uses Cargo's registered target list and rejects
any target for which this invocation writes no deterministic seed, regardless of
existing local corpus files. An isolated fresh setup produced 2,141 seed files
across ten targets; a second run was byte-identical, a new unseeded target was
rejected, all HTTP fixture bytes were compared, and all three HTTP seed corpora
replayed successfully under ASan. The metadata CI input caps now match their
4 KiB harness limits. Workflow YAML and script syntax checks pass. These setup
checks are separate from the ten long campaigns already running.


The wire contract's error-code accessor is now present: Error::code returns the
remote status's opaque u64, or zero for local failures, without allocating or
walking source chains. Its docs preserve the distinction between a remote zero
code and local failure. The Go oracle checks malformed bodies, zero, 12, an
arbitrary code and u64::MAX. Required-Go workspace tests, client-only tests,
Clippy, strict public rustdoc and both reviews pass. The change is additive and
does not alter encoding, cancellation or transport behavior.


Live generated Go/Rust streaming now covers 0, 1 and 17 messages in both
interoperability directions for server streaming, client streaming and bidi.
Bidi retains alternating sends/receives and adds burst sends followed by
half-close before receiving. Exact response contents, counts and EOF are checked
across reused connections. Test-only response-count metadata selects the bounded
server response count while preserving the default three replies. Go-to-Rust raw
unary now checks 0, 5, 128 KiB and 4 MiB, matching the reverse direction's sizes.
All 20 repeated bidirectional runs, required-Go workspace tests, Clippy and both
reviews pass. Burst messages are small; this is not a substitute for bounded
slow-consumer/full-duplex tests.


All ten local long fuzz campaigns completed with zero exit codes and 1,201
seconds each. There were no sanitizer, input-timeout or process-memory failures.
`fuzz-verification.md` records per-target executions and peak RSS (110-152 MiB),
exact limits, source/toolchain scope and the retained log checksum manifest.
These reused accumulated corpora and overlap on the host, so counts are neither
unique cases nor throughput comparisons. The new fresh HTTP seeds were replayed
separately; no campaign was restarted or silently relabeled. Hosted Linux fuzz
and cross-platform release checks remain outstanding.


Go-client soft cancellation now has a live Rust-server trace with a readiness
reply and a JSON-lines process barrier. Go asserts context.Canceled, then cannot
close the old stream or send a newer Invoke until Rust observes the handler's
cancelled context and exactly one handler drop. Only afterwards does Go reuse the
same connection for echo and the generated matrix. This addresses a review
finding: checking cleanup after reuse could let a newer Invoke mask an ignored
Cancel packet. Temporarily ignoring Cancel fails at the pre-reuse watchdog; the
source was restored. All 30 repeated runs, required-Go workspace tests, Clippy
and both final reviews pass. No production path or allocation changed.


Generated server-stream early-stop traces now run in both live Go/Rust
directions. Test metadata holds the handler after its first reply until
cancellation, excluding normal completion as an explanation for success. Rust
drops the generated receiver without EOF/finish; Go cancels the child context and
checks context.Canceled. Both issue a successful unary call on the same
connection afterwards. All 30 repeated bidirectional runs, required-Go workspace
tests, Clippy and both reviews pass. The separate process handshake remains the
proof of peer Cancel processing before reuse. Production paths are unchanged.


Generated client-stream early-result traces now run as the first RPC in both
live Go/Rust directions. An opt-in handler returns after its first request. A
transport read witness must observe response bytes before the caller invokes
finish/CloseAndRecv, which otherwise half-closes automatically. Exact result
contents and subsequent unary reuse are checked. Changing the Rust handler back
to EOF-dependent completion fails before client half-close. All 30 repeated
bidirectional runs, required-Go workspace tests, Clippy and both reviews pass.
The witness proves response start, not whole-response delivery at that point.
No production path changed.


The plan's explicit finish-publication debug invariant now checks the actual
CallState completion point: terminal status must already exist, and the owning
driver must not publish completion twice. Accounting release remains separately
idempotent because CallState drop also releases rejected or abandoned opens.
Required-Go workspace tests, client-only tests, Clippy and both reviews pass.
The assertions compile out in release builds and add no allocations.


Lifecycle observation now supplies the plan's RPC path, local endpoint role and
elapsed time. Start events borrow the existing path; finish events correlate by
stream ID without retaining another path reference. Both clock reads are skipped
when no observer is present. The tracing sink records UTF-8 paths, role, remote
status code and elapsed time, with a pre-release migration note for event pattern
matches and path exposure. Paused-time tests cover arbitrary-byte paths, both
roles, pending flush and shutdown grace. Required-Go workspace tests, client-only
tests, strict rustdoc and Clippy pass; both reviews found no remaining issues.
The allocation gate remains unchanged at zero framing allocations and 59
allocations / 14,495 bytes per warmed unary call on this macOS host.


Client Invoke setup now moves the RPC path directly into its outgoing packet.
Previously, a uniquely owned Bytes path was cloned and immediately discarded,
allocating shared ownership storage without needing another owner. A comparative
allocation gate failed before the fix at 6,100 versus the expected 6,000
allocations over 100 owned-path calls, and passes after it. Owned paths now add
only their byte-buffer allocation relative to static paths. Framing and warmed
static-path unary counts remain unchanged. Required-Go workspace tests,
client-only tests, Clippy and both reviews pass.


The live TCP error matrix now checks both Go/Rust directions for codes 0, 1, 12,
77, 2^63 and u64::MAX with exact Unicode message preservation. Code zero remains
an error rather than success. Every error is followed by a checked unary response
on the same connection, as is an unknown-method code-12 response. All 30 repeated
bidirectional runs, required-Go workspace tests, Clippy and both reviews pass.
This extends live manager/driver evidence beyond the existing codec fixtures;
malformed error bodies remain tested with codec and raw-peer fixtures.


Live metadata propagation now runs in both Go/Rust TCP directions. Each handler
encodes its actual context metadata, and the client compares decoded maps for
empty, populated, empty, replacement and empty calls on one connection. The
populated case includes empty keys/values, Unicode and non-UTF-8 bytes. Handlers
consume the unary request before replying, keeping this check focused on metadata
rather than early-response lifecycle behavior. All 30 repeated bidirectional
runs, required-Go workspace tests, Clippy and both reviews pass. Wire duplicates
and malformed metadata remain covered by the existing codec/raw-peer fixtures.


The generated client-stream finish(self) operation now has a drop regression
separate from borrowed finish waits. A handler consumes one exact request and
observes EOF, then parks. Timing out the owning finish future must cancel that
handler before any new Invoke is sent; a subsequent generated unary succeeds on
the same connection. All 100 repetitions, required-Go workspace tests, Clippy
and both reviews pass. The generated API and runtime implementation are unchanged.


Clean emulated Linux x86-64 verification completed at archived source `8ee2341`.
Formatting, Clippy, required-Go workspace/minimal tests, strict docs, feature and
package isolation, Loom, all four allocation suites and TLS tests passed. The
million-call stress test passed in 147.74 seconds; 10,100 TCP connections left
stable descriptor counts and bounded allocation/RSS, with all 101 deadline
handlers entered. `linux-verification.md` records image/source identities,
resource ranges and the log hash. This is Rosetta-backed container execution,
not native x86-64 or hosted CI; newer commits and Windows remain outside it.


Windows GNU and MSVC library checks pass at source `acd4b46` for all four runtime
and adapter crates with all features, plus client-only core builds. A trivial
Windows executable probe failed to link with the installed Zig toolchain because
system import libraries were unavailable; no Windows runtime tests ran.
`windows-verification.md` records exact scope, commands and log hashes. The
hosted/native Windows gate remains open. Upstream main was rechecked and still
matches the pinned Go revision.


The finite public-async audit identified a missing distinction in generated
streaming-constructor docs and a missing server-stream setup drop case. Docs now
state that dropping a pending constructor abandons a queued open or cancels an
activated call, including initial request output. A one-byte duplex test drops
server-stream setup inside its first request frame, verifies the exact completed
8-byte payload prefix followed by Cancel before any newer Invoke, then reuses
the same transport. All 100 repetitions, generated snapshots, required-Go
workspace tests, Clippy and both reviews pass. The review found no further
public-capability gap beyond the transport-inspection decision already pending;
platform, measurement and human sign-off gates remain separately open.


Native Linux arm64 follow-up verification passed at archived source `f3d5c33`:
formatting, all-feature Clippy and required-Go workspace tests, client-only core,
strict docs and core allocation gates. This covers the recent observability and
owned-path runtime changes as well as live status/metadata additions. The owned
path allocation comparison passes on Linux too. `linux-verification.md` records
the exact scope and log hash; broader stress/adapters retain their earlier run
scope, and the subsequent constructor docs/test commit is outside this archive.


Native Windows execution exposed an oracle-toolchain mismatch before any Rust
HTTP status comparison: Go 1.26.2 escapes replacement characters for invalid
UTF-8 differently from the Go 1.27 fixture encoder. The same Windows host with
Go 1.27.2 reproduces the fixture exactly. The oracle now selects Go 1.27.2 via
its module toolchain directive while retaining the existing language version.
The HTTP fixture check still compares exact rows including newlines, but reports
one mismatching row instead of dumping both complete corpora. The old compiler
reproduces row 99 failure; automatic toolchain selection passes on Windows and
macOS, and targeted Clippy passes. Full Windows verification continues separately.


The Windows investigation also exposed a gap in the HTTP status oracle: saved
pointers to the Go 1.19 range variable made all 69 named-code rows use the final
name. Each iteration now retains its own name. Regenerated vectors exercise all
23 distinct names in Twirp and binary/text grpc-web; an independent coverage
regression checks every name/protocol pair exactly once and failed against the
old corpus. Rust already matches the corrected Go responses without production
changes. The targeted tests pass on Windows and macOS; required-Go workspace
tests and targeted Clippy pass locally.


HTTP request payload buffers now reuse spare capacity before growing. The
fragmented-input allocation regression failed with 8,192 reallocations for a
16 KiB binary request before the fix. Binary and text requests through 64 KiB
now need at most three reallocations even with one-byte reads; a header alone
still allocates at most 8 KiB. HTTP tests, allocation gates, workspace Clippy
and required-Go workspace tests pass.


Unknown-RPC statuses now use a generated static table of the Go oracle's
strconv.IsPrint ranges instead of a partial Unicode exclusion list. Unassigned
scalars and noncharacters escape exactly as Go does, without allocating for
classification or adding a runtime dependency. A deterministic regression and
the live differential test failed before the fix; the latter now checks all
1,112,064 Unicode scalars and all raw byte values against the pinned Go mux.
Table regeneration is byte-for-byte reproducible. Required-Go workspace tests,
minimal core tests, workspace Clippy, formatting and strict core rustdoc pass.


Reviewing local Go fixes through 8aeec05 identified a default-policy difference:
Go's idle soft-cancel write is now bounded to 100 ms. Rust already had the
bounded write/flush path and now defaults to 100 ms instead of one second.
The paused-time regression failed before this change and passes with both the
new default and a 10 ms override. Core tests, required-Go workspace tests,
formatting and workspace Clippy pass. The pinned oracle revision is unchanged.


The remaining local Go fixes through 8aeec05 were mapped to Rust's existing
lifecycle guarantees in compatibility.md. Early remote-error coverage now includes
128 KiB requests spanning multiple frames, both registered and unknown paths,
and a successful echo after each error. The pooled finish test cancels the old
call token after cache return and verifies reuse. Both pass without further
runtime changes. Server registration/context docs now explain why a handler
that stops receiving must not wait only for peer cancellation. Required-Go
workspace tests, workspace Clippy, formatting and strict core rustdoc pass.
No changes from this work remain in the Go repository.


A TLA+ model now covers the Rust client driver's admission,
accepted-command ownership, first terminal result, frame integrity, soft/hard
cancellation and completion after flush or transport teardown. Seven finite
configurations passed, exploring 673,141 distinct states summed across cases;
nine deliberate mutations failed their required checks. The stalled cases reach
partial frames and pending flushes, including a targeted missing Cancel-flush
timeout. The runner pins and verifies TLC and retains logs and counterexamples
locally. TLA+ runs on demand and is excluded from GitHub CI to avoid hosted costs.
Required-Go workspace tests, formatting, Clippy and actionlint pass locally.
`tla-verification.md` records exact hashes, results and the manual source mapping.
This is a bounded abstraction, not an implementation proof. Receive buffering,
server handler cleanup, concrete scheduler behavior and Rust trace replay remain
outside its scope. No runtime changes or Go repository changes were needed.
