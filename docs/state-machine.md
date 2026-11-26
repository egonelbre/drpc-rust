# Stream state and events

The runtime implements one active stream per transport. These rules derive
from Go `drpcstream/stream.go` and `drpcmanager/manager.go` at `conformance/go-pin`.
They are the input to implementation, not a generated test oracle.

State consists of send-closed, receive-closed, terminal reason, finished,
write-stopped, and invoke-complete. Terminal reason is first-wins. Finished
means terminal and no transport read delivery or write remains in flight.
A stream's connection permit is released only on finished.

| Event | Live stream outcome | Terminal stream outcome |
|---|---|---|
| Local send | Reject if send-closed/write-stopped; otherwise enqueue one message | Reject |
| Local close-send | Set send-closed, emit CloseSend; terminate if receive-closed | Successful no-op |
| Local close | Set terminal closed, emit Close | Successful no-op |
| Local send-error | Set send-closed and terminal ErrorSent, emit peer Error | Successful no-op |
| Remote message | Deliver through capacity-1 queue unless receive-closed | Discard |
| Remote close-send | Set receive-closed, finish if send-closed | No-op |
| Remote close | Set receive-closed and terminal remote-closed | No-op |
| Remote error | Set send-closed and terminal remote status | No-op |
| Remote cancel | Set send-closed, cancellation and terminal cancelled | No-op |
| Remote invoke on active stream ID | Protocol failure, destroy connection | Discard (Go ignores packets after terminal) |
| Unknown control packet | Ignore | Ignore |
| Unknown non-control packet | Protocol failure, destroy connection | Discard stale stream |
| Local cancellation/deadline/drop | Stop new writes; apply cancellation policy below | No-op once finished |
| Transport EOF/read/write error | Set terminal transport failure, destroy connection | Preserve first reason; destroy connection |
| Driver hard shutdown | Set terminal shutdown, destroy connection | Preserve first reason |
| Handler success | Close sending side, finish accepted output | No-op |
| Handler error | Send Error, finish accepted output | No-op |
| Handler panic | Finish safe output if possible, fail and destroy connection | Destroy connection |

An InvokeMetadata applies only to the following Invoke with the same stream
ID. A new higher stream ID interrupts the old stream. Lower IDs are stale and
cannot be delivered to a new stream. The wire reader independently rejects
frame replay or kind changes within a packet.

## Cancellation policy

Before a client's Invoke completes, always hard-close. With soft cancel off,
hard-close. With soft cancel on and zero grace, any in-flight write causes
hard-close; otherwise send Cancel with its control bit. Positive grace stops
new writes immediately, lets the current frame complete, then discards the
unsent suffix and sends Cancel with a new packet ID. A timer bounds the whole
operation, including the Cancel write and flush. On expiry, hard-close.
Transport write failure never permits reuse. Clean soft cancellation releases
the permit only after its Cancel is fully flushed.

## Operations and drop

Send/close/error linearize at bounded command-queue Permit::send. Before
that point, dropped futures enqueue nothing; afterwards the driver completes
the operation. Recv consumes only when the capacity-1 receiver returns an
item, and never awaits afterwards. Open abandonment skips an inactive request
or cancels an already activated stream. The last stream half's drop cancels;
owned halves otherwise remain independently usable from spawned tasks.

## Connection shutdown

Running -> Draining -> Closed, irreversible. Draining rejects new and queued
opens, permits the active call to finish within grace, then hard-closes. The
supervisor has an out-of-band cancellation signal and abort handle; it never
queues teardown behind a full command channel. Last-owner drop and a dropped
serve_connection future abort deterministically. Repeated shutdown shares the
same completion. The server draining status is code 0, `server shutting down`.

A completed packet may still own an asynchronous transport flush. Remote terminal
packets cannot release that flush or the connection permit. If interruption drops
an unsent message suffix, its already-written prefix must flush before reuse.
An already-running flush that succeeds may complete its send successfully after
remote Close/Error; remote Cancel returns cancellation. The stream's terminal
result remains separate from that send result. Flush failure destroys the
connection while preserving the first stream terminal reason. Remote cancellation
also takes precedence over a flush failure in the pending send result; that does
not make the failed transport reusable.

## Decision coverage

`transition::transition` is the allocation-free decision function for accepted
local commands, packets on the active stream ID, cancellation requests, packet
boundary interruption, finish readiness, write completion and handler outcomes. Its
packet/command completeness test checks
all eight combinations of the two half-close bits and terminal bit against all
256 kind values, with both remote control-bit values (6,144 decisions). Expected
rows are written independently; the Go state traces check the applied effects
and externally observable results through the public client.

The cancellation table additionally checks all 128 combinations of half-state,
terminal state, pending I/O, Invoke completion, soft-cancel enablement and grace.
Deadline expiry and explicit cancellation use the same policy. Terminal streams
with pending I/O hard-close even with grace; terminal streams without pending I/O
ignore cancellation. Twenty-four runtime scenarios check that cancellation or a
deadline tears down stalled terminal writes/flushes immediately, preserves the
first terminal result, and reports the busy outcome.

Another 256 combinations check packet-boundary interruption and finish readiness.
Remote termination can discard an unsent suffix only at a safe boundary; local
cancellation emits Cancel there, without replacing a pending Cancel. A stream
cannot finish while a write/flush, inbound delivery or handler remains active.
A quiescent panicked handler destroys the connection instead of permitting reuse.

Write completion adds 2,112 cases for metadata/Invoke/Cancel flush effects and
send-reply precedence. Remote cancellation wins over write failure, which wins
over interruption; otherwise a flushed send succeeds independently of the call
terminal result. Metadata advances to Invoke only after flush, and Invoke
acknowledges open only after its own flush. Gated runtime tests check both phases.

Handler completion adds 32 combinations of success, status error, panic and abort
across half/terminal states. Live success queues CloseSend; live errors queue
Error behind accepted commands. A terminal call emits no new status. Panics
remain fatal even after terminal state, while aborting a terminal handler is
normal cleanup. A destructor-panic regression checks that distinction through
connection closure and preservation of the first stream result.

Stream-ID routing adds 96 combinations of endpoint role, active-call presence,
older/current/newer IDs and half/terminal states. Stale packets are discarded;
a newer client-side packet is an error, while a newer server-side packet interrupts
the old call and waits for its cleanup before acceptance. Metadata alone does not
advance the last accepted stream ID. Public traces verify stale message/error
isolation, future-ID rejection, and replacement-handler cleanup ordering.

Admission adds 64 client-request and 4,096 server-packet combinations. Abandoned
client requests are discarded before encoding or ID assignment; cancellation
precedes an expired deadline. The caller checks eligibility before allocating
call state, and the driver checks again after queueing. Server metadata is recorded separately, Invoke
starts a handler or the draining rejection, and other kinds are protocol errors.
Public queue tests cover pre-existing, queued and capacity-waiting rejection,
including both cancellation and deadline becoming ready before the next poll.

Supervisor and timer decisions add 144 combinations covering stored stop reasons,
drain requests, active calls, shutdown expiry, server idle expiry and cancellation
expiry across half/terminal states. The driver preserves lazy timer registration:
idle timers are polled only without an active call, and idle drainage completes
without polling its timer. A paused-time regression verifies that repeated
shutdown waiters cannot restart the original grace period.

The decision tables do not model every asynchronous interleaving. The publication
and hard-teardown audit below checks their implementation separately; broader
fault and fairness coverage still requires a requirement-by-requirement audit.
A terminal decision does not imply that a pending flush has finished.

On hard teardown, transport ownership ends before call-finished notifications,
pool permit release and command replies. This also holds when supervisor abort
skips the driver's asynchronous cleanup. A synchronous test waker checks the
actual completion notification edge rather than relying on thread scheduling.

The teardown regression crosses seven initial states (live, local Close/Error,
remote Close/Error/Cancel, and successful completion of both halves) with four
later failures (explicit cancellation, deadline, flush failure, and supervisor
abort). A pending flush holds the completion barrier; receiving the remote
outcome establishes publication before injecting the later failure. All 28 cases
check the final result, one finish wake, one CallFinished event, and transport
destruction before either notification. Remote Close ends receive with EOF while
finish retains Closed; supervisor abort on a live call reports Shutdown.

Publication itself uses `CallState::terminal`, a `OnceLock`: the sole setter is
`CallState::terminate`. Active packet effects, half completion, cancellation and
higher-ID interruption call `Active::terminate`; hard teardown reaches the same
setter through `CallState::finish`. Later publication attempts cannot replace
an earlier value, including success. Ordinary completion separately requires the
central Finish decision, and hard teardown separately drops transport ownership.
Thus storing a terminal result never releases a permit by itself. Debug builds
also assert that terminal status exists before finish publication and that the
owning driver publishes finish only once. The synchronous
permit accounting uses its own release-once guard, covered by the Loom tests in
`accounting.rs`; the async completion ordering is covered by the runtime tests.

The shutdown regression matrix includes successful drainage as well as forced
expiry. `shutdown_drains_active_calls_before_grace` holds a unary handler at an
explicit gate, starts client or server shutdown, and releases it within grace.
The client case checks queued/new open rejection, continued active I/O, dropping
the shutdown wait, and concurrent repeated shutdown. The server case checks the
handler's cancellation signal before responding. Both join the server and verify
transport drop. Separate wedged-handler/write tests cover expiry and abort.

Deadline regressions distinguish rejection before Invoke, expiry in the open
queue, and expiry while waiting for queue capacity. None may consume a stream ID
or cancel the active call. Receive-time expiry reports Deadline with either
policy: hard cancellation drops the transport, while a flushed soft Cancel
permits reuse. Later cancellation cannot replace that terminal reason. A separate
trace completes a request/response one millisecond before its deadline, starts
the next call, and passes the old deadline while verifying continued I/O.


The always-ready I/O regression waits for 32 acknowledged sends before injecting
a deadline, explicit cancellation or zero-grace shutdown. It snapshots read
progress after Invoke completes and requires additional reads during sending,
so opening traffic cannot satisfy the fairness assertion. Each case checks its
exact finish reason, joins the sender and verifies transport destruction. This
checks progress under contention, not a quantitative fairness or latency bound.


Byte-offset fault tests inject read EOF/reset and write zero/reset after each
prefix of an eight-byte Message, both in one frame and split into three frames.
All successful transfers are at most two bytes. The 136 cases include an empty
prefix, every header/payload position, unfinished-packet frame boundaries and
the complete packet. Partial messages must never be delivered; the complete
packet must succeed before the next I/O fails. Read EOF at an unfinished packet
is a truncation error, while EOF at a packet boundary closes the connection.
The write cases compare the actual peer-visible prefix with independently
encoded wire bytes. Each case also checks the exact retained error, transport
destruction and rejection of reuse. This small-message matrix complements the
extreme-ID codec fixtures; it does not enumerate every varint width or payload.


Raw `Client::unary` owns its stream, so dropping the unary future requests
cancellation, unlike dropping an accepted `send` while retaining the stream.
The unary regressions time out during a partial request frame, while awaiting a
response, and after the peer sends a response but withholds completion. With
positive grace, the partial frame finishes before Cancel advances the packet ID;
the peer receives no complete request. Receive-wait cases verify the request and
CloseSend already arrived. All three inspect the Cancel packet and prove
subsequent connection reuse. These checks use public I/O and paused time.


Activated-open drop tests cover metadata and Invoke stalls during both write and
flush, with and without preceding metadata. Dropping the future must destroy
the transport without releasing the stall, even with a ten-second soft-cancel
grace. Peer EOF, exact retained output and Cancelled reuse rejection establish
that the open guard caused teardown. A separate current-thread flush notification
leaves a successfully acknowledged open reply unconsumed; dropping that future
must send Cancel and allow stream-2 reuse. These seven cases distinguish setup
abandonment from abandonment after Invoke completion.
