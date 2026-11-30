# Rust driver model

`Driver.tla` is a bounded, hand-written abstraction of the Rust client driver at
`931e33a` (plus the documented 100 ms default already in that revision). It is not
a translation of the Go model and is not a proof that the Rust implementation
refines the model. The mapping below is a review obligation when either changes.

Run all seven configurations and nine negative checks from the repository root:

```sh
python3 scripts/check-tla.py --download
```

Run this locally when needed. TLA+ is excluded from GitHub CI to avoid hosted
compute costs.

The runner downloads the official TLA+ tools `v1.8.0` jar only when requested,
verifies its SHA-256, and stores it under ignored `target/tla/`. Java is required
(tested locally with OpenJDK 19). A preinstalled copy can be supplied with `--jar`;
it must have the same checksum. No Go installation or Rust runtime dependency is
added. Each run has a 1 GiB JVM heap and a 180-second per-case timeout. Override
that limit with `--timeout`; timing out never counts as a passing negative test.

`--case soft-grace` runs one case. All logs and counterexamples remain under
`target/tla/<case>/tlc.log`; `target/tla/results.json` records completed results
and hashes of the model, base configuration and tools. The runner requires both
a successful exit and TLC's completed-exploration message for positive cases.
For mutations it requires the specific expected violation and state statistics,
so a syntax error, missing constant, timeout or unrelated failure cannot pass.

## Scope and state

Two calls share one connection and a single driver. Calls may queue while another
is active. Each can attempt one message (two frames) or one local Close. Optional
metadata precedes Invoke. Each frame has distinct boundary, partial-write and
pending-flush states; the peer may terminate after the Invoke bytes are written,
even before its flush completes. Transport errors may happen at any active step.

Callers can abandon queued or activated opens, cancel explicitly, expire their
deadline, or drop a send future before or after enqueue. A dropped accepted send
remains owned by the driver. Cancellation after a call finishes changes only that
old call's token. A dropped `finish()` wait is a stuttering step: it owns no I/O or
call lifetime. Owned-stream drop is represented by its cancellation request;
individual halves and reference counts are not modeled.

There is no receive-message queue in this first model. `PeerTerminal` abstracts a
remote error or a completed success handshake; it does not prove that success is
legal for every RPC shape. `term` denotes the immutable driver terminal result,
not every operation's error or the caller-side `open()` select result. Completion
publishes only after pending I/O ends, or after the transport has been destroyed.
`released` represents eligibility to return to the pool. The next call cannot be
admitted while the preceding call owns I/O. Cache lookup, dial, TTL and eviction
are not represented; the existing pool tests and Loom accounting checks remain
necessary.

The driver actions honor `tick` priority: cancellation and finish are considered
before each I/O/command step; boundary interruption takes priority over further
writes. Environment actions may interleave between these steps. The model does
not reproduce the exact round-robin counter or 64-step poll budget. Fairness is
an assumption about eventual polling, not a verification of Tokio or its wakers.

## Implementation mapping

Paths are relative to the repository root. Names are used instead of line
numbers so ordinary insertions do not invalidate the mapping.

| Model action/state | Rust implementation | Existing executable evidence |
|---|---|---|
| `Submit`, `Reject`, `Admit`, `DropOpen` | `connection.rs`: `Client::open`, `OpenGuard::drop`; `driver.rs`: `poll_command` admission | `dropping_a_queued_open_does_not_consume_stream_id`, `dropping_activated_open_during_setup_destroys_transport` |
| `BeginSend`, `Enqueue`, `DropSend`, `StartCommand` | `SendHalf::command`; `Driver::poll_command`; the oneshot reply does not own the accepted command | `dropped_operations_waiting_for_command_capacity_do_not_reach_the_peer`, `dropped_send_future_still_delivers_accepted_message` |
| `StartSetup`, `BeginFrame`, `EndFrame`, `Flushed` | `Driver::poll_command`, `Driver::poll_write`; `Transport::poll_write`; wire writer position | `open_waits_for_invoke_flush_after_metadata`, `terminal_results_do_not_release_a_pending_flush` |
| `PeerTerminal`, `Terminal` | `Active::transition`, `Active::terminate`, `CallState::terminate` | `remote_terminal_during_flush_preserves_the_send_outcome`, terminal state fixtures |
| `Cancel`, `WriteCancel`, `DiscardRemote` | `Driver::tick`; `transition::Event::{Cancel,Progress}`; `Transport::can_discard_packet` | `grace_finishes_only_current_frame_then_sends_cancel_and_reuses`, `interrupted_message_flushes_its_prefix_before_reuse` |
| `CancelTimeout` | registered `cancel_deadline` in `Driver::tick` | `grace_bounds_a_cancel_write_that_never_wakes`, `soft_cancel_flush_timeout_drops_the_transport` |
| `TransportError`, `DropTransport`, `FinishStopped` | `Driver::run` and `Driver::drop` teardown ordering | `hard_teardown_drops_transport_before_publishing_call_completion` |
| `Finish`, `released` | `transition::Event::Finish`; `CallState::mark_finished`; `Lease::release` waits for idle accounting | `idle_waiters_wait_for_cancel_flush_and_release_only_once`, pooled finish/reuse tests; `accounting.rs` Loom tests |

`connection.rs`, `driver.rs`, `transition.rs`, `transport.rs` and `accounting.rs`
are under `crates/drpc/src/`; `Lease::release` is in `crates/drpc-pool/src/lease.rs`.
Runtime tests live in `crates/drpc/src/runtime_tests.rs`; pooled tests are in
`conformance/tests/pooled.rs`. This is a manual correspondence, not generated or
machine-checked refinement. There is no automatic Rust trace replay yet.

## Properties and negative checks

Safety is checked in every reachable state of each finite configuration:

- `FirstResultWins`: a terminal result is set at most once.
- `FinishBarrier`: a finished call has a result and canceled context, owns no
  live transport operation, and a hard-canceled call cannot finish before drop.
- `ReleaseOnce`: each completed or rejected modeled request releases exactly once.
- `RejectedHasNoId` and `UniqueIds`: queued rejection consumes no stream ID;
  admitted calls never share IDs.
- `AcceptedNotLost`: dropping a send future cannot abandon an accepted command
  while the call and transport remain live.
- `WholeFrames`: a frame's remaining bytes cannot be reassigned to another packet.
- `CancelFollowsInvoke`: no Cancel is scheduled for a peer that has not seen Invoke.

`EventuallyDone` requires all submitted calls to finish or be rejected. Weak
fairness is assigned to driver steps, submission/admission, configured deadlines,
registered Cancel timeouts and ready writes/flushes. Responsive cases also assume
the peer eventually supplies a terminal result. Applications are not required to
send or explicitly cancel. The three stalled-I/O configurations permit setup,
then make message/Close/Cancel I/O permanently pending at the selected phase:
before a frame, during a partial frame, or at flush. They rely on deadlines and
bounded cancellation; responsive/no-deadline runs instead need
ready I/O and a responsive peer. No liveness claim is made for an unresponsive
peer without a caller deadline or cancellation request.

The eight fix switches default to `TRUE`. Nine negative checks disable them:

| Mutation | Required failure |
|---|---|
| Finish with pending I/O | `FinishBarrier` |
| Drop an accepted send | `AcceptedNotLost` |
| Soft-cancel before Invoke | `CancelFollowsInvoke` |
| Interrupt a partial frame | `WholeFrames` |
| Publish completion before transport drop | `FinishBarrier` |
| Replace the first terminal result | `FirstResultWins` |
| Omit the Cancel timeout before writing or during a partial frame (two cases) | `EventuallyDone` temporal violation |
| Omit the timeout only while flushing Cancel | `EventuallyDone` temporal violation |

The last mutation retains the timeout at every other phase, so its counterexample
must reach a pending Cancel flush. Ready writes cannot hide a missing flush timeout.

These counterexamples validate the model's checks, not a mutation of the Rust
binary. A model finding must be mapped to a real execution and turned into a
Rust regression before treating it as an implementation defect.

## Limits and follow-up work

The bounds are two calls, one application command per call, and at most two
frames per message. Queue saturation by multiple accepted commands, payload and
metadata codecs, inbound backpressure, receive-future drops, server handler
lifetime/panics, supervisor abort, graceful shutdown, exact operation error
selection and real pool eviction/dialing are outside this model. Stream/message
ID overflow and allocation bounds remain codec/runtime tests. Time is abstract:
the model checks that a registered timeout eventually fires, not its millisecond
value. Atomic memory ordering is left to Loom.

Useful extensions are an inbound pending-message slot with dropped receive
waits, the server handler cleanup barrier, explicit operation replies and trace
replay against a deterministic Rust transport. Extend one seam at a time and
retain negative checks; passing this bounded model alone is not release approval.
