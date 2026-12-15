# Stream state

One driver owns a connection's partial reads and writes. Applications supply a
Tokio transport and own listeners, TLS and connection tasks. The driver rotates
between commands, reads and writes with a fixed poll budget. Abort uses a
separate signal, so a full command queue cannot block it.

Each connection runs one RPC at a time. Client clones queue opens rather than
multiplex streams. The runtime carries `Bytes`; generated code handles protobuf
encoding. Generic connection and stream traits let generated clients use pools
without boxing a future for every operation.

## Terminal and finished

A call tracks send-closed, receive-closed, write-stopped, Invoke completion,
terminal result and finished state. The first terminal result wins. Finished
means the call has a result and no pending I/O or message delivery. Server
handlers can await this during cleanup. The connection waits for the handler
to return before running another call.

A terminal stream signals the handler's context cancellation but lets the
handler finish. It can still process buffered requests or await cleanup. The
driver aborts a running handler only when the connection is torn down, including
when shutdown grace expires.

`CallState::terminate` stores the result in a `OnceLock`. Storing it does not
release the call. Normal completion goes through the Finish transition; hard
teardown drops the transport before waking finish waiters, releasing pool
accounting or replying to pending commands. Driver abort follows the same order.

| Event | Live call | Terminal call |
|---|---|---|
| Send | Reject if sending is closed or stopped; otherwise queue the message | Reject |
| CloseSend | Close sending, emit CloseSend; terminate if receiving is closed | Successful no-op |
| Close | First read packets that already arrived; if the stream is still live, set closed result and emit Close | Successful no-op |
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

Before Invoke finishes, cancellation closes the connection. With soft cancel
off it always closes. With soft cancel on and zero grace, a busy write closes;
an idle Cancel write and flush use `cancel_write_timeout` (100 ms by default).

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
new calls during draining with code 0 and `server shutting down`.

## Tests

`transition::transition` handles only local commands and peer packets against
half-close and terminal state. Table tests enumerate those decisions. The driver
handles admission, routing, timers, cancellation, I/O and handler completion
directly; independent Go traces check stream behavior through public APIs.

Runtime tests control short I/O, blocked writes and flushes, dropped futures,
queue saturation, deadlines, panics and teardown. A synchronous test waker checks
that transport drop precedes finish notification. Idle-waiter tests check that
pending calls release their count once, after transport cleanup. The separate
[TLA+ model](../conformance/tla/README.md) explores bounded driver interleavings.
