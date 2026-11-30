# Rust driver model

`Driver.tla` models two calls sharing one Rust client connection. It covers
queued opens, dropped send futures, soft and hard cancellation, partial writes,
flushes and completion before connection reuse.

Run locally with Java installed:

```sh
python3 scripts/check-tla.py --download
```

TLA+ is kept out of GitHub CI to avoid the compute cost. The runner downloads
the pinned TLA+ tools jar, checks its SHA-256 and stores it in `target/tla/`.
Use `--jar` for an existing copy with the same checksum. Java 19 was used for
the [recorded run](../../docs/testing.md#tla-model).

`--case soft-grace` runs one case. Each case has a 1 GiB heap and a 180-second
timeout, adjustable with `--timeout`. Logs and counterexamples go to
`target/tla/<case>/tlc.log`; `results.json` records counts and source/tool hashes.

## Checks

The runner checks seven configurations and nine broken variants. Positive cases
must finish exploration without an error. Each broken variant must fail its
named property; a timeout, syntax error or unrelated failure does not count.

| Property | Requirement |
|---|---|
| `FirstResultWins` | Set the terminal result at most once |
| `FinishBarrier` | Finish only after context cancellation and I/O completion or transport drop |
| `ReleaseOnce` | Release each finished or rejected request once |
| `RejectedHasNoId` | Reject queued calls without consuming an ID |
| `UniqueIds` | Give admitted calls distinct IDs |
| `AcceptedNotLost` | Keep accepted commands when their send futures are dropped |
| `WholeFrames` | Do not replace a packet midway through its frame |
| `CancelFollowsInvoke` | Schedule Cancel only after the peer has seen Invoke |
| `EventuallyDone` | Eventually finish or reject every submitted call |

`TypeOK` checks the state fields. The broken variants disable waiting for I/O,
accepted-send retention, the Invoke check, frame-boundary interruption,
transport-drop ordering, first-result retention or cancellation timeouts.
The timeout checks include stalls before a write, midway through a frame and
at flush. One variant disables the timeout only while flushing Cancel, so its
counterexample must reach that flush.

## Model and Rust code

This is a separate model, not an execution of Rust. The mapping below describes
the runtime at `5cc44af`; keep it current when either the model or code changes.
A counterexample needs a matching Rust execution and regression test before it
establishes an implementation bug.

| Model | Rust code | Tests |
|---|---|---|
| `Submit`, `Reject`, `Admit`, `DropOpen` | `connection.rs`: `Client::open`, `OpenGuard::drop`; `driver.rs`: `poll_command` admission | `dropping_a_queued_open_does_not_consume_stream_id`, `dropping_activated_open_during_setup_destroys_transport` |
| `BeginSend`, `Enqueue`, `DropSend`, `StartCommand` | `SendHalf::command`; `Driver::poll_command`; the oneshot reply does not own the accepted command | `dropped_operations_waiting_for_command_capacity_do_not_reach_the_peer`, `dropped_send_future_still_delivers_accepted_message` |
| `StartSetup`, `BeginFrame`, `EndFrame`, `Flushed` | `Driver::poll_command`, `Driver::poll_write`; `Transport::poll_write`; wire writer position | `open_waits_for_invoke_flush_after_metadata`, `terminal_results_do_not_release_a_pending_flush` |
| `PeerTerminal`, `Terminal` | `Active::transition`, `Active::terminate`, `CallState::terminate` | `remote_terminal_during_flush_preserves_the_send_outcome`, terminal state fixtures |
| `Cancel`, `WriteCancel`, `DiscardRemote` | `Driver::tick`; `transition::Event::{Cancel,Progress}`; `Transport::can_discard_packet` | `grace_finishes_only_current_frame_then_sends_cancel_and_reuses`, `interrupted_message_flushes_its_prefix_before_reuse` |
| `CancelTimeout` | registered `cancel_deadline` in `Driver::tick` | `grace_bounds_a_cancel_write_that_never_wakes`, `soft_cancel_flush_timeout_drops_the_transport` |
| `TransportError`, `DropTransport`, `FinishStopped` | `Driver::run` and `Driver::drop` teardown ordering | `hard_teardown_drops_transport_before_publishing_call_completion` |
| `Finish`, `released` | `transition::Event::Finish`; `CallState::mark_finished`; `Lease::release` waits for idle accounting | `idle_waiters_wait_for_cancel_flush_and_release_only_once`, pooled finish/reuse tests; `accounting.rs` Loom tests |

The core files are under `crates/drpc/src/`. `Lease::release` is in
`crates/drpc-pool/src/lease.rs`. Runtime tests are in
`crates/drpc/src/runtime_tests.rs`; pooled tests are in `conformance/tests/pooled.rs`.

## Assumptions and limits

Each of the two calls can send one message of two frames or one Close. Optional
metadata precedes Invoke. Writes have separate boundary, partial and flush
states. The peer may terminate after Invoke's bytes arrive, before its flush
finishes. Transport errors can occur at any active step.

Dropping an open abandons it or cancels its active call. Dropping an accepted
send leaves it with the driver. Dropping the last stream half is represented
as cancellation; reference counts and individual halves are not modeled.
Dropping a finish wait changes no state. Canceling an old call's token does
not affect a newer call.

`term` is the driver's first terminal result. `PeerTerminal` represents a peer
error or a completed success handshake. It does not model receive messages,
every RPC shape or individual operation replies. `released` means the call is
ready for pool return; cache lookup, dialing, expiration and eviction are absent.

Driver steps follow `tick` priority: cancellation and finish precede I/O, and
interruption at a frame boundary precedes further writes. The model assumes
enabled driver steps, ready I/O and configured timers are eventually polled.
Responsive configurations also assume a peer result. Stalled configurations
allow setup, then block later I/O at the chosen phase and rely on deadlines
and cancellation timeouts to finish.

Fairness does not verify Tokio wakeups or the driver's poll budget. Timeouts
model eventual expiry, not elapsed milliseconds. Server handler cleanup,
receive backpressure, supervisor abort, graceful shutdown, codecs, ID overflow
and allocation limits are outside this model. Loom tests cover atomic ordering.
Rust trace replay is not implemented.
