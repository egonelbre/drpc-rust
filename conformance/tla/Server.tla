------------------------------ MODULE Server ------------------------------
EXTENDS Naturals, FiniteSets

\* A bounded abstraction of server handlers on one Rust connection.
\* See README.md for the implementation mapping and excluded behavior.
CONSTANTS Calls, Responds, HandlersReturn, Drains,
          AbortOnTerminal, WaitForReturn, AcceptedFirst, PanicFatal,
          EndedReplies, FinishBeforeReturn, GraceAbort, RepeatCloseSend,
          Backpressure, StallWrites, WaitForIO, SingleDeferred, PanicOnly, FatalTimer
VARIABLE s
Ids == 1..Calls
\* Terminal results only matter as success, failure or none here.
Results == {"none", "ok", "ended"}
Commands == {"message", "closesend", "error"}
\* Peer Error behaves like Cancel here: both close sending and end the call.
Peer == {"closesend", "close", "cancel"}
Returns == {"ok", "err", "panic"}
EmptyCall == [status |-> "new", pc |-> "none", used |-> FALSE, cmd |-> "none",
              cmdState |-> "none", awaited |-> FALSE, result |-> "none",
              joined |-> FALSE, term |-> "none", sendClosed |-> FALSE,
              recvClosed |-> FALSE, auto |-> "none", autoState |-> "none",
              finished |-> FALSE]
Init == s = [calls |-> [i \in Ids |-> EmptyCall], active |-> 0,
             pending |-> "none", delivery |-> "none", fatal |-> FALSE, live |-> TRUE,
             stopped |-> FALSE, draining |-> FALSE]

Terminal(x, i, why) ==
    IF x.calls[i].term = "none" THEN [x EXCEPT !.calls[i].term = why] ELSE x
Stop(x) == [x EXCEPT !.stopped = TRUE]
\* Local CloseSend and Error, from a handler command or from handler return.
CloseLocal(x, i, kind) ==
    IF kind = "error"
    THEN Terminal([x EXCEPT !.calls[i].sendClosed = TRUE], i, "ended")
    ELSE IF x.calls[i].recvClosed
         THEN Terminal([x EXCEPT !.calls[i].sendClosed = TRUE], i, "ok")
         ELSE [x EXCEPT !.calls[i].sendClosed = TRUE]
Running(c) == c.pc \in {"run", "wait", "await"}

\* Peer. An Invoke for a newer stream interrupts the active call and waits for
\* its slot. Peer actions are always possible; Responds only adds fairness.
PeerInvoke(i) ==
    /\ ~s.stopped /\ s.delivery /= "blocked" /\ s.calls[i].status = "new"
    /\ \A j \in 1..(i-1): s.calls[j].status /= "new"
    /\ ~SingleDeferred \/ (\A j \in Ids: s.calls[j].status /= "invoked")
    /\ LET x == IF s.active /= 0 THEN Terminal(s, s.active, "ended") ELSE s
       IN s' = [x EXCEPT !.calls[i].status = "invoked"]
PeerTerminal(k) ==
    LET i == s.active IN
    /\ ~s.stopped /\ i /= 0 /\ s.calls[i].term = "none" /\ s.delivery /= "blocked"
    /\ CASE k = "closesend" ->
              /\ ~s.calls[i].recvClosed
              /\ s' = IF s.calls[i].sendClosed
                      THEN Terminal([s EXCEPT !.calls[i].recvClosed = TRUE], i, "ok")
                      ELSE [s EXCEPT !.calls[i].recvClosed = TRUE]
         [] k = "close" -> s' = Terminal(s, i, "ended")
         [] k = "cancel" -> s' = Terminal([s EXCEPT !.calls[i].sendClosed = TRUE], i, "ended")
\* One unread request fills the receive queue and the next blocks delivery.
\* A peer Cancel or newer Invoke cannot pass it. Local shutdown still can.
BlockDelivery ==
    /\ Backpressure /\ ~s.stopped /\ s.active = 1 /\ s.delivery = "none"
    /\ s.calls[1].term = "none" /\ ~s.calls[1].recvClosed /\ Running(s.calls[1])
    /\ s' = [s EXCEPT !.delivery = "blocked"]
DeliveryDone ==
    /\ ~s.stopped /\ s.delivery = "blocked"
    /\ s.calls[1].pc \in {"run", "returned", "aborted"}
    /\ s' = [s EXCEPT !.delivery = "done"]
TransportError == ~s.stopped /\ s' = Stop(s)
Drain == ~s.stopped /\ ~s.draining /\ s' = [s EXCEPT !.draining = TRUE]

\* Handler task. A command first checks for a terminal stream, then enqueues
\* and waits. Dropping the wait leaves an accepted command with the driver.
\* Only the first call explores commands and cleanup waits; later calls start
\* and return, which is enough to check slot handoff, interruption and panics.
HCommand(i, k) ==
    /\ ~PanicOnly
    /\ i = 1 /\ s.calls[i].pc = "run" /\ ~s.calls[i].used
    /\ s' = IF s.calls[i].term /= "none"
            THEN [s EXCEPT !.calls[i].used = TRUE, !.calls[i].cmd = k,
                           !.calls[i].cmdState = "done"]
            ELSE [s EXCEPT !.calls[i].used = TRUE, !.calls[i].cmd = k,
                           !.calls[i].cmdState = "queued", !.calls[i].pc = "wait"]
HReplied(i) ==
    /\ s.calls[i].pc = "wait" /\ s.calls[i].cmdState = "done"
    /\ s' = [s EXCEPT !.calls[i].pc = "run"]
HDrop(i) == s.calls[i].pc = "wait" /\ s' = [s EXCEPT !.calls[i].pc = "run"]
\* Cleanup after cancellation may await the stream's own completion.
HAwait(i) ==
    /\ i = 1 /\ s.calls[i].pc = "run" /\ ~s.calls[i].awaited /\ s.calls[i].term /= "none"
    /\ s' = [s EXCEPT !.calls[i].pc = "await", !.calls[i].awaited = TRUE]
HAwaitDone(i) ==
    /\ s.calls[i].pc = "await" /\ s.calls[i].finished
    /\ s' = [s EXCEPT !.calls[i].pc = "run"]
HReturn(i, r) ==
    /\ ~PanicOnly \/ r = "panic"
    /\ s.calls[i].pc = "run"
    /\ s' = [s EXCEPT !.calls[i].pc = "returned", !.calls[i].result = r]
\* A command the driver never takes is answered once the call has finished.
EndedReply(i) ==
    /\ EndedReplies /\ s.calls[i].cmdState = "queued" /\ s.calls[i].finished
    /\ s' = [s EXCEPT !.calls[i].cmdState = "done"]

\* Driver.
Accept(i) ==
    /\ ~s.stopped /\ s.active = 0 /\ s.calls[i].status = "invoked"
    /\ \A j \in 1..(i-1): s.calls[j].status /= "invoked"
    /\ s' = [s EXCEPT !.active = i, !.calls[i].status = "active",
             !.calls[i].pc = IF s.draining THEN "returned" ELSE "run",
             !.calls[i].result = IF s.draining THEN "err" ELSE "none"]
StartCommand ==
    LET i == s.active
        c == s.calls[i]
    IN /\ ~s.stopped /\ i /= 0 /\ s.pending = "none"
       /\ c.term = "none" /\ c.cmdState = "queued"
       /\ s' = IF c.cmd = "message" /\ c.sendClosed
               THEN [s EXCEPT !.calls[i].cmdState = "done"]
               ELSE LET x == [s EXCEPT !.calls[i].cmdState = "pending", !.pending = "cmd"]
                    IN IF c.cmd = "message" THEN x ELSE CloseLocal(x, i, c.cmd)
\* Accepted output keeps its position ahead of the automatic terminal packet.
StartAuto ==
    LET i == s.active IN
    /\ ~s.stopped /\ i /= 0 /\ s.pending = "none"
    /\ s.calls[i].term = "none" /\ s.calls[i].autoState = "queued"
    /\ s.calls[i].cmdState /= "queued" \/ ~AcceptedFirst
    /\ s' = IF ~RepeatCloseSend /\ s.calls[i].auto = "closesend" /\ s.calls[i].sendClosed
            THEN [s EXCEPT !.calls[i].autoState = "skipped"]
            ELSE CloseLocal([s EXCEPT !.calls[i].autoState = "pending", !.pending = "auto"],
                            i, s.calls[i].auto)
Flushed ==
    LET i == s.active IN
    /\ ~StallWrites /\ ~s.stopped /\ s.pending /= "none"
    /\ s' = [s EXCEPT !.pending = "none",
             !.calls[i].cmdState = IF s.pending = "cmd" THEN "done" ELSE @,
             !.calls[i].autoState = IF s.pending = "auto" THEN "done" ELSE @]
\* Handler return closes command input. A live stream gets CloseSend or Error;
\* a panic, or an abort before the stream ended, fails the connection.
Join ==
    LET i == s.active
        c == s.calls[i]
    IN /\ ~s.stopped /\ i /= 0 /\ c.pc \in {"returned", "aborted"} /\ ~c.joined
       /\ s' = [s EXCEPT !.calls[i].joined = TRUE,
                !.fatal = @ \/ c.result = "panic" \/ (c.pc = "aborted" /\ c.term = "none"),
                !.calls[i].auto = IF c.term /= "none" THEN "none"
                                  ELSE IF c.result = "ok" THEN "closesend" ELSE "error",
                !.calls[i].autoState = IF c.term /= "none" THEN "none" ELSE "queued"]
\* Completion is published once terminal I/O drains, before handler return.
Finish ==
    LET i == s.active IN
    /\ ~s.stopped /\ i /= 0 /\ s.calls[i].term /= "none" /\ s.pending = "none"
    /\ s.delivery /= "blocked" /\ ~s.calls[i].finished /\ ~(s.fatal /\ PanicFatal)
    /\ s.calls[i].joined \/ FinishBeforeReturn
    /\ s' = [s EXCEPT !.calls[i].finished = TRUE]
Fatal ==
    LET i == s.active IN
    /\ ~s.stopped /\ PanicFatal /\ s.fatal /\ i /= 0
    /\ s.calls[i].term /= "none" /\ s.pending = "none" /\ s.delivery /= "blocked"
    /\ s' = Stop(s)
\* Panic cleanup has its own timer, independent of server shutdown.
FatalExpire ==
    /\ FatalTimer /\ PanicFatal /\ ~s.stopped /\ s.fatal
    /\ s' = Stop(s)
\* The connection admits the next call only after the handler returns.
Release ==
    LET i == s.active IN
    /\ ~s.stopped /\ i /= 0 /\ s.calls[i].finished
    /\ s.calls[i].joined \/ ~WaitForReturn
    /\ ~(s.fatal /\ PanicFatal)
    /\ s' = [s EXCEPT !.active = 0, !.calls[i].status = "released"]
StopIdle == ~s.stopped /\ s.draining /\ s.active = 0 /\ s' = Stop(s)
GraceExpire ==
    /\ GraceAbort /\ ~s.stopped /\ s.draining /\ s.active /= 0
    /\ ~WaitForIO \/ s.delivery /= "blocked" \/ s.pending = "none"
    /\ s' = Stop(s)
DropTransport ==
    /\ s.stopped /\ s.live
    /\ s' = [s EXCEPT !.live = FALSE, !.pending = "none", !.delivery = "none"]
\* Teardown aborts a running handler only after dropping the transport.
AbortHandler ==
    LET i == s.active IN
    /\ i /= 0 /\ Running(s.calls[i])
    /\ ~s.live \/ (AbortOnTerminal /\ ~s.stopped /\ s.calls[i].term /= "none")
    /\ s' = [s EXCEPT !.calls[i].pc = "aborted"]
FinishStopped ==
    LET i == s.active IN
    /\ ~s.live /\ i /= 0 /\ ~Running(s.calls[i])
    /\ s' = [Terminal(s, i, "ended") EXCEPT !.calls[i].finished = TRUE,
             !.calls[i].status = "released", !.active = 0]

Done ==
    /\ s.active = 0 /\ (s.stopped => ~s.live)
    /\ \A i \in Ids: ~Running(s.calls[i])
    /\ \A i \in Ids: s.calls[i].status \in {"new", "invoked"} => s.stopped

Next ==
    \/ \E i \in Ids:
        \/ PeerInvoke(i) \/ Accept(i) \/ HReplied(i) \/ HDrop(i) \/ HAwait(i)
        \/ HAwaitDone(i) \/ EndedReply(i)
        \/ \E k \in Commands: HCommand(i, k)
        \/ \E r \in Returns: HReturn(i, r)
    \/ \E k \in Peer: PeerTerminal(k)
    \/ BlockDelivery \/ DeliveryDone \/ TransportError \/ Drain
    \/ StartCommand \/ StartAuto \/ Flushed \/ Join \/ Finish \/ Fatal \/ FatalExpire \/ Release
    \/ StopIdle \/ GraceExpire \/ DropTransport \/ AbortHandler \/ FinishStopped
    \/ (Done /\ UNCHANGED s)

\* Fairness: the driver, command replies and timers are eventually polled, the
\* peer invokes every call, and a cleanup wait resumes after completion.
\* Handlers eventually return only in HandlersReturn configurations, the peer
\* eventually ends the active call only in Responds configurations, and the
\* server eventually shuts down only in Drains configurations.
Fair ==
    /\ \A i \in Ids: WF_s(PeerInvoke(i)) /\ WF_s(Accept(i)) /\ WF_s(HReplied(i))
                       /\ WF_s(HAwaitDone(i)) /\ WF_s(EndedReply(i))
    /\ HandlersReturn => \A i \in Ids: WF_s(\E r \in Returns: HReturn(i, r))
    /\ Responds => WF_s(\E k \in Peer: PeerTerminal(k))
    /\ Drains => WF_s(Drain)
    /\ WF_s(StartCommand) /\ WF_s(StartAuto) /\ WF_s(Flushed) /\ WF_s(Join)
    /\ WF_s(Finish) /\ WF_s(Fatal) /\ WF_s(FatalExpire) /\ WF_s(Release) /\ WF_s(StopIdle)
    /\ WF_s(DeliveryDone) /\ WF_s(GraceExpire) /\ WF_s(DropTransport) /\ WF_s(AbortHandler)
    /\ WF_s(FinishStopped)
Spec == Init /\ [][Next]_s /\ Fair

OneDeferred == Cardinality({i \in Ids : s.calls[i].status = "invoked"}) <= 1
TypeOK ==
    /\ s.delivery \in {"none", "blocked", "done"}
    /\ s.active \in 0..Calls /\ s.pending \in {"none", "cmd", "auto"}
    /\ \A i \in Ids:
        /\ s.calls[i].status \in {"new", "invoked", "active", "released"}
        /\ s.calls[i].pc \in {"none", "run", "wait", "await", "returned", "aborted"}
        /\ s.calls[i].cmd \in Commands \cup {"none"}
        /\ s.calls[i].cmdState \in {"none", "queued", "pending", "done"}
        /\ s.calls[i].result \in Returns \cup {"none"}
        /\ s.calls[i].term \in Results
        /\ s.calls[i].auto \in {"none", "closesend", "error"}
        /\ s.calls[i].autoState \in {"none", "queued", "pending", "done", "skipped"}
\* Only teardown aborts a handler, and only after the transport is gone.
HandlerRunsToCompletion == \A i \in Ids: s.calls[i].pc = "aborted" => ~s.live
\* At most one handler has started and not yet returned.
OneHandler == \A i, j \in Ids:
    i /= j /\ s.calls[i].pc /= "none" /\ ~(s.calls[i].pc \in {"returned", "aborted"})
    => s.calls[j].pc \in {"none", "returned", "aborted"}
\* The automatic terminal packet never overtakes accepted handler output.
AcceptedBeforeAuto == \A i \in Ids:
    s.calls[i].autoState \in {"pending", "done"} => s.calls[i].cmdState /= "queued"
\* A successful return cannot repeat an explicit half-close.
OneCloseSend == \A i \in Ids:
    LET c == s.calls[i] IN
    c.cmd = "closesend" /\ c.cmdState = "done" /\ c.auto = "closesend"
    => c.autoState \notin {"pending", "done"}
\* No handler starts after an earlier handler's panic was observed.
PanicStops == \A i, j \in Ids:
    i < j /\ s.calls[i].result = "panic" /\ s.calls[i].joined => s.calls[j].pc = "none"
EventuallyDone == <>Done
=============================================================================
