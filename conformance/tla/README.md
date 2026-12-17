# Rust driver models

`Driver.tla` models two calls sharing one Rust client connection. It covers
queued opens, dropped send futures, soft and hard cancellation, partial writes,
flushes and completion before connection reuse.

`Server.tla` models server handlers on one Rust connection. It covers handler
commands racing with peer terminals, automatic CloseSend or Error on return,
cleanup that awaits the stream's completion, panics, interrupting Invokes,
shutdown grace and teardown.

Run locally with Java installed:

```sh
python3 scripts/check-tla.py --download
```

TLA+ is kept out of GitHub CI to avoid the compute cost. The runner downloads
the pinned TLA+ tools jar, checks its SHA-256 and stores it in `target/tla/`.
Use `--jar` for an existing copy with the same checksum.

`--case soft-grace` or `--case server` runs one case. Each case has a 1 GiB heap and a 180-second
timeout, adjustable with `--timeout`. Logs and counterexamples go to
`target/tla/<case>/tlc.log`; `results.json` records counts and source/tool hashes.

## Checks

The runner checks thirteen configurations and twenty-one broken variants across both
models. Positive cases must finish exploration without an error. Each broken
variant must fail its named property; a timeout, syntax error or unrelated
failure does not count.

### Client driver

| Property | Requirement |
|---|---|
| `CancelResult` | Fix the terminal result when grace starts and keep it through the Cancel flush |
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
The `late-cancel-result` variant leaves the result undecided during grace.
The timeout checks include stalls before a write, midway through a frame and
at flush. One variant disables the timeout only while flushing Cancel, so its
counterexample must reach that flush.

### Server handlers

| Property | Requirement |
|---|---|
| `HandlerRunsToCompletion` | Abort a handler only after teardown drops the transport |
| `OneDeferred` | Hold at most one Invoke while awaiting acceptance |
| `OneHandler` | Start the next handler only after the previous one returns |
| `AcceptedBeforeAuto` | Write accepted handler output before the automatic CloseSend or Error |
| `OneCloseSend` | Skip automatic CloseSend after an explicit half-close |
| `PanicStops` | Start no handler after an earlier handler's panic was observed |
| `EventuallyDone` | Eventually return or abort every handler and release or tear down every call |

The configurations vary fairness: a peer that never ends the call, handlers
that never return, and server shutdown. With handlers that never return, only
the shutdown grace abort finishes them. In `server-stalled-io`, an unread
request can block delivery and hide a peer Cancel while the handler waits
for a write that never flushes. Local shutdown must still finish after grace
expires. In `server-stalled-panic`, the handler panics without issuing a
command. The error write cannot flush and no external shutdown is required.
The fatal timer alone must allow teardown.

| Variant | Fault | Fails |
|---|---|---|
| `server-double-invoke` | Read a second Invoke before accepting the first | `OneDeferred` |
| `server-no-fatal-timer` | Wait indefinitely for a panic status to flush | `EventuallyDone` |
| `server-repeat-close-send` | Write an automatic CloseSend after an explicit one | `OneCloseSend` |
| `server-wait-for-io` | Delay grace expiry while both delivery and writing are blocked | `EventuallyDone` |
| `server-abort-on-terminal` | Abort the handler once its stream is terminal | `HandlerRunsToCompletion` |
| `server-release-before-return` | Admit the next call before the handler returns | `OneHandler` |
| `server-auto-before-accepted` | Send the automatic terminal before accepted output | `AcceptedBeforeAuto` |
| `server-panic-continues` | Keep the connection after a handler panic | `PanicStops` |
| `server-lost-queued-command` | Leave a command queued when its stream ends | `EventuallyDone` |
| `server-finish-after-return` | Publish completion only after handler return | `EventuallyDone` |
| `server-no-grace-abort` | Never abort handlers when shutdown grace expires | `EventuallyDone` |

## Model and Rust code

This is a separate model, not an execution of Rust. The mapping below describes
the current runtime; keep it current when either the model or code changes.
A counterexample needs a matching Rust execution and regression test before it
establishes an implementation bug.

| Model | Rust code | Tests |
|---|---|---|
| `Submit`, `Reject`, `Admit`, `DropOpen` | `Client::submit` queues unary and streaming calls, `CancelOnDrop::drop` signals abandonment, and `Driver::poll_command` admits calls | `dropping_a_queued_open_does_not_consume_stream_id`, `dropping_activated_open_during_setup_destroys_transport` |
| `BeginSend`, `Enqueue`, `DropSend`, `StartCommand` | `SendHalf::command`; `Driver::poll_command`; the oneshot reply does not own the accepted command; unary calls start theirs from `Unary::next` without a queue | `dropped_operations_waiting_for_command_capacity_do_not_reach_the_peer`, `dropped_send_future_still_delivers_accepted_message` |
| `StartSetup`, `BeginFrame`, `EndFrame`, `Flushed` | `Driver::poll_command`, `Driver::poll_write`; `Transport::poll_write`; wire writer position | `open_waits_for_invoke_flush_after_metadata`, `terminal_results_do_not_release_a_pending_flush` |
| `PeerTerminal`, `Terminal` | `Active::transition`, `Active::terminate`, `CallState::terminate` | `remote_terminal_during_flush_preserves_the_send_outcome`, terminal state fixtures |
| `Cancel`, `WriteCancel`, `DiscardRemote` | `Driver::check_cancellation`, `Driver::tick`, `Transport::can_discard_packet` | `grace_finishes_only_current_frame_then_sends_cancel_and_reuses`, `interrupted_message_flushes_its_prefix_before_reuse` |
| `CancelTimeout` | `SoftCancel::deadline` in `Driver::check_cancellation` | `grace_bounds_a_cancel_write_that_never_wakes`, `soft_cancel_flush_timeout_drops_the_transport` |
| `TransportError`, `DropTransport`, `FinishStopped` | `Driver::run` and `Driver::drop` teardown ordering | `hard_teardown_drops_transport_before_publishing_call_completion` |
| `Finish`, `released` | `Driver::tick` completion check; `CallState::mark_finished`; `Lease::release` waits for idle accounting | `idle_waiters_wait_for_cancel_flush_and_release_only_once`, pooled finish/reuse tests |

Server model:

| Model | Rust code | Tests |
|---|---|---|
| `PeerInvoke`, `Accept` | `Driver::handle` interrupts the active call and defers the Invoke; `Driver::accept` spawns the handler | `newer_invoke_waits_for_interrupted_handler_cleanup` |
| `HCommand`, `HReplied`, `HDrop`, `EndedReply` | `SendHalf::command` checks for a terminal stream, enqueues and waits for the reply or `finished` | `commands_queued_before_a_peer_terminal_are_answered` |
| `StartCommand`, `StartAuto`, `Flushed` | `Driver::poll_command`; accepted commands precede the handler's automatic CloseSend or Error | `handler_completion_does_not_overtake_an_enqueued_send`, `handler_return_does_not_repeat_close_send` |
| `BlockDelivery`, `DeliveryDone` | `Driver::poll_read` holds a packet until the handler receives or drops its receiver | `shutdown_interrupts_blocked_delivery_and_write` |
| `Join`, `Fatal`, `FatalExpire` | `Driver::tick` sets `fatal_deadline` on panic or an abort before the terminal result | `handler_panic_reports_status_and_closes_connection`, `handler_cleanup_panic_after_terminal_still_closes_connection`, `handler_panic_cannot_wait_forever_for_an_unread_status` |
| `HAwait`, `HAwaitDone`, `Finish`, `Release` | `Driver::tick` marks the call finished after I/O drains and keeps the slot until the handler returns | `handler_finish_waits_for_io_but_not_its_own_return`, `terminal_handler_can_await_cleanup` |
| `Drain`, `StopIdle`, `GraceExpire` | `shutdown_deadline` in `Driver::tick`; draining Invokes get an immediate error | `draining_server_rejects_new_invoke_without_running_handler`, `server_shutdown_aborts_a_wedged_handler` |
| `DropTransport`, `AbortHandler`, `FinishStopped` | `Driver::run` drops the transport, then aborts and joins the handler | `aborted_server_future_drops_transport_and_handler` |

The core files are under `crates/drpc/src/`. `Lease::release` is in
`crates/drpc-pool/src/lease.rs`. Runtime tests are in
[runtime_tests](../../crates/drpc/src/runtime_tests/). Pooled tests are in
[pooled.rs](../tests/pooled.rs).

## Assumptions and limits

Each of the two calls can send one message of two frames or one Close. Optional
metadata precedes Invoke. Writes have separate boundary, partial and flush
states. The peer may terminate after Invoke's bytes arrive, before its flush
finishes. Transport errors can occur at any active step.

Dropping an open abandons it or cancels its active call. Dropping an accepted
send leaves it with the driver. Dropping the last client half is represented
as cancellation; reference counts and individual halves are not modeled.
Dropping a finish wait changes no state. Canceling an old call's token does
not affect a newer call.

`term` is the driver's first terminal result. `PeerTerminal` represents a peer
error or a completed success handshake. It does not model receive messages,
every RPC shape or individual operation replies. `released` means the call is
ready for pool return; cache lookup, dialing, expiration and eviction are absent.

Driver steps follow the priority in `tick`. Cancellation and finish precede
I/O, and interruption at a frame boundary precedes further writes. The driver
checks cancellation between writes, after pending reads before more output,
and before acknowledging a flush. It compares call and Cancel deadlines
with the clock even before Tokio wakes the timer. A check polls only new
signals and those whose waker has fired since the last poll. The model assumes
enabled driver steps, ready I/O and configured timers are eventually polled.
Responsive configurations also assume a peer result. Stalled configurations
allow setup, then block later I/O at the chosen phase and rely on deadlines
and cancellation timeouts to finish.

Fairness does not verify Tokio wakeups or the driver's poll budget. Timeouts
model eventual expiry, not elapsed milliseconds. Receive backpressure,
supervisor abort, client graceful shutdown, codecs, ID overflow and allocation
limits are outside the driver model.

The server model has one handler command or one cleanup wait, on the first
call only; later calls start and return, which covers slot handoff,
interruption and panics. Peer Error and Cancel are one action, and terminal
results are reduced to success or failure. The stalled case models one blocked
delivery on the first call and disables flush completion. It omits queue contents,
payloads and partial frames. The client model covers frame boundaries.
A handler that awaits completion before its stream is terminal is an
application deadlock and is not modeled. Atomic ordering is not modeled.
Rust trace replay is not implemented.
