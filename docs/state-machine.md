# Stream state

Each connection runs one RPC at a time. Client clones queue opens. One
driver owns partial reads and writes and rotates through commands, reads and
writes with a fixed poll budget. Abort bypasses the command queue.

## Terminal and finished

A call is **terminal** when it has a result. The first result wins. A call
is **finished** when it also has no pending I/O or message delivery. For
example, a peer error can decide the result while a local write still needs
to flush. On hard teardown the driver drops the transport before waking
finish waiters, releasing pool accounting or replying to pending commands.

A terminal call signals the handler's cancellation token. The handler can
still process buffered requests or await `finish()` during cleanup. The
connection waits for the handler to return before running another call.
A newer RPC can wait up to `shutdown_grace` for the previous call's I/O and
handler cleanup. During this wait the driver holds the new packet and stops
reading, so it cannot detect peer EOF. Expiry closes the connection with
`Deadline`. Connection teardown aborts the handler.

| Event | Live call | Terminal call |
|---|---|---|
| Send | Reject if sending is closed or stopped; otherwise queue the message | Reject |
| CloseSend | Close sending, emit CloseSend; terminate if receiving is closed | Successful no-op |
| Close | Try up to 64 read steps (including partial reads), then set the closed result and emit Close if still live | Successful no-op |
| SendError | Set ErrorSent and emit the peer status | Successful no-op |
| Peer Message | Deliver unless receiving is closed | Discard |
| Peer CloseSend | Close receiving; terminate if sending is closed | No-op |
| Peer Close | Close receiving and set remote-closed result | No-op |
| Peer Error | Close sending and retain the peer status | No-op |
| Peer Cancel | Close sending and set cancellation | No-op |
| Peer Invoke on the active ID | Protocol error | Discard |
| Unknown control packet | Ignore | Ignore |
| Unknown non-control packet | Protocol error | Discard |
| Transport failure | Set failure and close connection | Keep first result; close connection |
| Peer EOF | Fail as closed, or as truncated inside a packet | Keep first result; close connection |
| Connection reset on read or write | Fail as closed | Keep first result; close connection |
| Handler success | Queue CloseSend after accepted output | No-op |
| Handler error | Queue Error after accepted output | No-op |
| Handler panic | Fail and close connection | Close connection |

`InvokeMetadata` applies only to the following Invoke with the same stream ID.
Lower IDs are stale. A higher ID on a server interrupts the old call and waits
for its cleanup; a higher ID on a client is an error. Metadata alone does not
advance the last accepted ID. The wire reader separately rejects frame replay
and kind changes within a packet.

## Writes and cancellation

The writer keeps headers inline and borrows packet payloads. It can resume after
short writes or Pending without copying payloads. A packet whose bytes have all
been written may still own a pending flush.

The driver skips cancelled opens still in the queue. Cancellation after
admission but before Invoke flushes closes the connection. After Invoke
flushes, cancellation still closes it unless soft cancel is enabled.
With soft cancel and zero grace, a busy write closes the connection.
An idle Cancel write and flush use `cancel_write_timeout` (100 ms by default).

Cancellation fixes the call result before grace starts. Messages already in
the receive queue remain readable. Later replies and half-closes are ignored.
Positive grace stops new writes, lets the current frame finish, discards the
unsent suffix and sends Cancel with a new message ID. Grace covers this whole
operation. Timeout or write failure closes the transport. Cancellation of a
terminal call with pending I/O also closes immediately. A finished call's token
has no effect on later calls.

Peer termination can discard an unsent suffix only at a frame boundary. Any
written prefix must still flush before reuse. A flush that was already running
can let its send succeed after peer Close or Error; peer Cancel makes that send
fail with cancellation, even if the flush also fails. A failed flush closes the
connection while the call keeps its first result. Send results and the terminal
call result are separate.

## Dropping futures

A send, CloseSend, Close or SendError is accepted when it enters the bounded
command queue. Before that point, dropping its future queues nothing. After it,
the driver keeps the operation. A receive consumes a message only when it
returns it.

Dropping open skips a queued request or cancels the active call. Dropping unary
cancels its call. Unary has no stream or command queue: the driver writes its
request, CloseSend and, once the caller has the response, Close. Split halves
can run in separate tasks. Dropping the last client half cancels the call.
Dropping both server halves leaves the handler in control of its result and
does not signal context cancellation. A finish wait can be dropped freely.
Dropping only the send half does not send CloseSend; call `close_send` explicitly
when the peer needs request EOF.

The receive queue holds one message. When delivery blocks, later peer terminal
packets wait too. Sends and local cancellation still progress. A caller waiting
for peer completion must receive the remaining messages or cancel; finish does
not drain the queue.

## Shutdown

Connections move from Running to Draining to Closed. Draining rejects new and
queued opens and lets the active call finish within grace. Expiry closes it.
Repeated shutdown waits share completion and do not restart the grace timer.
Last-owner drop and dropping `serve_connection` abort the driver. Servers reject
new calls during draining with code 0 and `server shutting down`. The driver
truncates the text to fit `max_message_size` after the eight-byte code. At
the minimum limit only the code fits.

## Tests

[Transition tests](../crates/drpc/src/transition.rs) cover the table above
for local commands and peer packets. [Runtime tests](../crates/drpc/src/runtime_tests/)
control I/O, deadlines and handler completion. The [TLA+ model](../conformance/tla/README.md)
explores bounded driver interleavings. Independent Go traces check behavior
through the public APIs.
