------------------------------ MODULE Driver ------------------------------
EXTENDS Naturals, FiniteSets

\* A bounded abstraction of the Rust client driver, not the Go goroutines.
\* See README.md for the implementation mapping and excluded behavior.
CONSTANTS Calls, Soft, Grace, Metadata, StallAt, Responds, Timeouts,
          FinishWaits, KeepAccepted, CancelAfterInvoke, CancelAtBoundary,
          DropBeforeFinish, FirstTerminal, BoundCancel, BoundCancelFlush, LatchCancel
VARIABLE s
Ids == 1..Calls
Results == {"none", "ok", "remote", "closed", "cancel", "deadline", "transport"}
Kinds == {"none", "metadata", "invoke", "message", "close", "cancel"}
EmptyCall == [status |-> "new", id |-> 0, abandoned |-> FALSE,
              requested |-> "none", opened |-> FALSE, seen |-> FALSE,
              term |-> "none", contextDone |-> FALSE, sets |-> 0,
              released |-> 0, op |-> "none", kind |-> "message",
              accepted |-> FALSE, dropped |-> FALSE]
Init == s = [calls |-> [i \in Ids |-> EmptyCall], active |-> 0,
             nextId |-> 1, live |-> TRUE, stopped |-> FALSE,
             reason |-> "none", stopOwner |-> 0, setup |-> "none", pending |-> "none",
             phase |-> "idle", left |-> 0, ioOwner |-> 0,
             wireOwner |-> 0, wireKind |-> "none", cancelling |-> "none",
             badCancel |-> FALSE]

Terminal(x, i, why) ==
    IF x.calls[i].term = "none" \/ ~FirstTerminal
    THEN [x EXCEPT !.calls[i].term = why, !.calls[i].contextDone = TRUE,
                   !.calls[i].sets = @ + 1]
    ELSE x
Stop(x, why) == [x EXCEPT !.stopped = TRUE, !.reason = why, !.stopOwner = x.active]
Start(x, kind) == [x EXCEPT !.pending = kind, !.phase = "boundary",
                           !.left = IF kind = "message" THEN 2 ELSE 1,
                           !.ioOwner = x.active]
ClearIO(x) == [x EXCEPT !.pending = "none", !.phase = "idle", !.left = 0,
                       !.ioOwner = 0, !.wireOwner = 0, !.wireKind = "none"]
CanFinish == s.active /= 0 /\ s.calls[s.active].term /= "none"
             /\ s.cancelling = "none"
             /\ (s.pending = "none" \/ ~FinishWaits)
NeedsCancel == IF s.active = 0 THEN FALSE ELSE
    LET c == s.calls[s.active] IN
    /\ s.cancelling = "none"
    /\ (c.requested /= "none" \/ c.abandoned)
    /\ (c.term = "none" \/ s.pending /= "none")
\* tick precedes every I/O or command action. Environment actions can occur
\* between driver steps; only this driver changes transport ownership.
Ready == ~s.stopped /\ ~NeedsCancel /\ ~CanFinish
ProgressDue ==
    \/ (s.cancelling /= "none" /\ s.pending /= "cancel"
        /\ (s.phase \in {"idle", "boundary"} \/ ~CancelAtBoundary))
    \/ (s.active /= 0 /\ s.calls[s.active].term \in {"ok", "remote"}
        /\ s.cancelling = "none" /\ s.phase = "boundary")
IOReady == Ready /\ ~ProgressDue
\* Setup can complete; later I/O can remain pending before writing, during a
\* partial frame, or at flush. Ready phases still progress under fairness.
CanProgress == s.phase /= StallAt \/ s.pending \in {"metadata", "invoke"}


Submit(i) ==
    /\ s.calls[i].status = "new"
    /\ \A j \in 1..(i-1): s.calls[j].status /= "new"
    /\ s' = [s EXCEPT !.calls[i].status = "queued"]
RequestCancel(i, why) ==
    /\ s.calls[i].status /= "new" /\ s.calls[i].requested = "none"
    /\ s' = [s EXCEPT !.calls[i].requested = why]
Deadline(i) == Timeouts /\ s.calls[i].status \in {"queued", "active"}
               /\ RequestCancel(i, "deadline")
DropOpen(i) ==
    /\ s.calls[i].status \in {"queued", "active"}
    /\ ~s.calls[i].opened /\ ~s.calls[i].abandoned
    /\ s' = [s EXCEPT !.calls[i].abandoned = TRUE]
Reject(i) ==
    /\ s.calls[i].status = "queued"
    /\ s.stopped \/ s.calls[i].abandoned \/ s.calls[i].requested /= "none"
    /\ s' = [s EXCEPT !.calls[i].status = "rejected", !.calls[i].released = 1]
Admit(i) ==
    /\ Ready /\ s.active = 0 /\ s.pending = "none"
    /\ s.calls[i].status = "queued" /\ ~s.calls[i].abandoned
    /\ s.calls[i].requested = "none"
    /\ \A j \in 1..(i-1): s.calls[j].status /= "queued"
    /\ s' = [s EXCEPT !.active = i, !.calls[i].status = "active",
             !.calls[i].id = s.nextId, !.nextId = @ + 1,
             !.setup = IF Metadata THEN "metadata" ELSE "invoke"]
StartSetup ==
    /\ IOReady /\ s.active /= 0 /\ s.setup /= "none"
    /\ s.pending = "none" /\ s.calls[s.active].term = "none"
    /\ s' = Start([s EXCEPT !.setup = "none"], s.setup)
BeginSend(i, kind) ==
    /\ s.calls[i].status = "active" /\ s.calls[i].opened
    /\ s.calls[i].term = "none" /\ s.calls[i].op = "none"
    /\ s' = [s EXCEPT !.calls[i].op = "waiting", !.calls[i].kind = kind]
Enqueue(i) ==
    /\ s.calls[i].status = "active" /\ s.calls[i].op = "waiting"
    /\ s.calls[i].term = "none"
    /\ s' = [s EXCEPT !.calls[i].op = "queued", !.calls[i].accepted = TRUE]
DropSend(i) ==
    /\ s.calls[i].op \in {"waiting", "queued", "pending"}
    /\ ~s.calls[i].dropped
    /\ s' = [s EXCEPT !.calls[i].dropped = TRUE,
             !.calls[i].op = IF @ = "waiting" \/ ~KeepAccepted THEN "abandoned" ELSE @]
StartCommand ==
    /\ IOReady /\ s.active /= 0 /\ s.pending = "none"
    /\ s.cancelling = "none" /\ s.calls[s.active].term = "none"
    /\ s.calls[s.active].op = "queued"
    /\ LET i == s.active
           x == [s EXCEPT !.calls[i].op = "pending"]
           y == IF x.calls[i].kind = "close" THEN Terminal(x, i, "closed") ELSE x
       IN s' = Start(y, s.calls[i].kind)

BeginFrame ==
    /\ IOReady /\ CanProgress /\ s.phase = "boundary"
    /\ s' = [s EXCEPT !.phase = "partial", !.wireOwner = s.ioOwner,
                       !.wireKind = s.pending]
EndFrame ==
    /\ IOReady /\ CanProgress /\ s.phase = "partial"
    /\ s' = [s EXCEPT !.phase = IF s.left = 1 THEN "flush" ELSE "boundary",
             !.left = @ - 1, !.wireOwner = 0, !.wireKind = "none",
             !.calls[s.active].seen = @ \/ (s.pending = "invoke" /\ s.left = 1)]
Flushed ==
    /\ IOReady /\ CanProgress /\ s.phase = "flush"
    /\ LET x == ClearIO(s)
           y == CASE s.pending = "metadata" -> [x EXCEPT !.setup = "invoke"]
                  [] s.pending = "invoke" -> [x EXCEPT !.calls[s.active].opened = TRUE]
                  [] s.pending = "cancel" -> [x EXCEPT !.cancelling = "none"]
                  [] OTHER -> [x EXCEPT !.calls[s.active].op = "done"]
       IN s' = y
PeerTerminal(why) ==
    /\ IOReady /\ Responds /\ s.active /= 0
    /\ s.calls[s.active].seen /\ s.calls[s.active].term = "none"
    /\ s' = Terminal(s, s.active, why)
\* A remote terminal stops the unsent suffix only at a frame boundary.
\* The accepted prefix retains its pending flush before finish/reuse.
DiscardRemote ==
    /\ Ready /\ s.active /= 0 /\ s.calls[s.active].term \in {"ok", "remote"}
    /\ s.cancelling = "none" /\ s.phase = "boundary"
    /\ s' = [s EXCEPT !.phase = "flush", !.left = 0]

Cancel ==
    /\ ~s.stopped /\ NeedsCancel
    /\ LET c == s.calls[s.active]
           why == IF c.requested /= "none" THEN c.requested ELSE "cancel"
           hard == ~Soft \/ (CancelAfterInvoke /\ ~c.opened)
                   \/ c.term /= "none" \/ (s.pending /= "none" /\ ~Grace)
       IN s' = IF hard THEN Stop(s, why)
               ELSE LET x == IF LatchCancel THEN Terminal(s, s.active, why) ELSE s
                    IN [x EXCEPT !.cancelling = why, !.setup = "none"]
WriteCancel ==
    /\ Ready /\ s.cancelling /= "none" /\ s.pending /= "cancel"
    /\ s.phase \in {"idle", "boundary"} \/ ~CancelAtBoundary
    /\ LET y == [s EXCEPT !.badCancel = @ \/ ~s.calls[s.active].seen]
       IN s' = Start(y, "cancel")
CancelTimeout ==
    /\ BoundCancel /\ ~s.stopped /\ s.cancelling /= "none"
    /\ BoundCancelFlush \/ s.pending /= "cancel" \/ s.phase /= "flush"
    /\ s' = Stop(s, s.cancelling)
TransportError ==
    /\ ~s.stopped /\ s.active /= 0
    /\ s' = Stop(s, "transport")
DropTransport ==
    /\ s.stopped /\ s.live
    /\ s' = [ClearIO(s) EXCEPT !.live = FALSE, !.setup = "none"]
Finish ==
    /\ ~s.stopped /\ CanFinish /\ ~NeedsCancel
    /\ s' = [s EXCEPT !.calls[s.active].status = "finished",
             !.calls[s.active].released = @ + 1, !.active = 0,
             !.setup = "none", !.cancelling = "none"]
FinishStopped ==
    /\ s.stopped /\ (~s.live \/ ~DropBeforeFinish) /\ s.active /= 0
    /\ LET x == Terminal(s, s.active, s.reason)
       IN s' = [x EXCEPT !.calls[s.active].status = "finished",
                !.calls[s.active].released = @ + 1, !.active = 0]

Next ==
    \/ \E i \in Ids: Submit(i) \/ DropOpen(i) \/ Reject(i) \/ Admit(i)
                       \/ Deadline(i) \/ RequestCancel(i, "cancel")
                       \/ Enqueue(i) \/ DropSend(i)
                       \/ (\E k \in {"message", "close"}: BeginSend(i, k))
    \/ StartSetup \/ StartCommand \/ BeginFrame \/ EndFrame \/ Flushed
    \/ (\E r \in {"ok", "remote"}: PeerTerminal(r)) \/ DiscardRemote
    \/ Cancel \/ WriteCancel \/ CancelTimeout \/ TransportError
    \/ DropTransport \/ Finish \/ FinishStopped
    \/ ((\A i \in Ids: s.calls[i].status \in {"finished", "rejected"}) /\ UNCHANGED s)

\* Fairness: the driver, ready I/O, and timers are eventually polled. A peer
\* eventually terminates only in Responds configurations. No fairness requires
\* applications to send, cancel explicitly, or drop a future.
Fair ==
    /\ \A i \in Ids: WF_s(Submit(i)) /\ WF_s(Reject(i)) /\ WF_s(Admit(i))
                       /\ WF_s(Deadline(i))
    /\ WF_s(StartSetup) /\ WF_s(StartCommand)
    /\ WF_s(BeginFrame) /\ WF_s(EndFrame) /\ WF_s(Flushed)
    /\ WF_s(\E r \in {"ok", "remote"}: PeerTerminal(r))
    /\ WF_s(DiscardRemote) /\ WF_s(Cancel) /\ WF_s(WriteCancel)
    /\ WF_s(CancelTimeout) /\ WF_s(DropTransport)
    /\ WF_s(Finish) /\ WF_s(FinishStopped)
Spec == Init /\ [][Next]_s /\ Fair

TypeOK ==
    /\ s.active \in 0..Calls /\ s.nextId \in 1..(Calls+1)
    /\ s.pending \in Kinds /\ s.phase \in {"idle", "boundary", "partial", "flush"}
    /\ s.ioOwner \in 0..Calls /\ s.wireOwner \in 0..Calls
    /\ s.reason \in Results /\ s.cancelling \in Results
    /\ \A i \in Ids:
        /\ s.calls[i].status \in {"new", "queued", "active", "finished", "rejected"}
        /\ s.calls[i].term \in Results /\ s.calls[i].id \in 0..Calls
        /\ s.calls[i].op \in {"none", "waiting", "queued", "pending", "done", "abandoned"}
        /\ s.calls[i].sets \in 0..2 /\ s.calls[i].released \in 0..2
CancelResult == ~s.stopped /\ s.cancelling /= "none" =>
    s.active /= 0 /\ s.calls[s.active].term = s.cancelling
FirstResultWins == \A i \in Ids: s.calls[i].sets <= 1
FinishBarrier == \A i \in Ids:
    s.calls[i].status = "finished" =>
      /\ s.calls[i].term /= "none" /\ s.calls[i].contextDone
      /\ (s.ioOwner /= i \/ ~s.live)
      /\ (s.stopped /\ s.stopOwner = i => ~s.live)
ReleaseOnce == \A i \in Ids:
    s.calls[i].released = IF s.calls[i].status \in {"finished", "rejected"} THEN 1 ELSE 0
RejectedHasNoId == \A i \in Ids: s.calls[i].status = "rejected" => s.calls[i].id = 0
UniqueIds == \A i,j \in Ids: i /= j /\ s.calls[i].id /= 0 => s.calls[i].id /= s.calls[j].id
AcceptedNotLost == \A i \in Ids:
    s.calls[i].accepted /\ s.calls[i].term = "none" /\ ~s.stopped => s.calls[i].op /= "abandoned"
WholeFrames == s.live /\ s.wireOwner /= 0 =>
    s.wireOwner = s.ioOwner /\ s.wireKind = s.pending /\ s.phase = "partial"
CancelFollowsInvoke == ~s.badCancel
AllDone == \A i \in Ids: s.calls[i].status \in {"finished", "rejected"}
EventuallyDone == <>AllDone
=============================================================================
