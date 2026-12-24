----------------------------- MODULE CellLive -----------------------------
(***************************************************************************)
(* A cell moves a delegated Machine live from one of its hosts to another  *)
(* (docs/plans/2026-12-24-ectobase-sim-scenarios.md, section 10). Both     *)
(* epochs are in the range that central lent it, and the cell drives the   *)
(* attempt by its own record, whether central is there or not.             *)
(*                                                                         *)
(* The record says which epoch runs (ep), which one a guest is being sent  *)
(* to (tgt), and the last one a backend may have heard of (last). An epoch *)
(* that a backend heard of is never used again: it refuses a target that   *)
(* was released once. So a range may have gaps.                            *)
(*                                                                         *)
(* A backend holds one record for the disk. Its calls are sent, and arrive *)
(* at any later moment (calls), also after the cell changed its mind.      *)
(* How the guest gets over is Migration.tla, how a host lets go is         *)
(* AttachmentRelease.tla, and what a cell restored from a backup may do is *)
(* Delegation.tla.                                                         *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    Hosts,       \* the VM runs on host 1, which is drained
    Tries,       \* the attempts
    Faults, FaultKinds,
    Mutation

FaultSet == {"hostLost", "fails", "cancel", "revoke"}
MutationSet == {"none", "grantsBeforeRecord", "endsOnSilence", "reusesEpoch", "promotesOverHolder", "advancesUnsaid"}
ASSUME 1 \in Hosts /\ FaultKinds \subseteq FaultSet /\ Mutation \in MutationSet
Mut(x) == Mutation = x

\* An attempt takes one epoch, and so does every recovery.
E == 1 + Tries + (IF "hostLost" \in FaultKinds THEN Faults ELSE 0)
Epochs == 1..E

VARIABLES
    rec,      \* the cell's record: [ep, tgt, last, sent, back, frozen]
    run,      \* per epoch: the execution, [role, host (0: none), vm]
              \*   role: "none" | "reserved" | "target" | "active"
              \*   vm: "off" | "run" | "left" (it was sent off for good) | "got" (it arrived, and stands still)
    be,       \* the backend's record: [hold, fenced, over]; hold[e]: "none" | "target" | "active";
              \*   over: the epochs that were released
    calls,    \* calls to the backend that have not arrived: [op, e]
    word,     \* what the source's host has in its journal: "none" | "left" | "stayed"
    said,     \* what of it the cell has read
    lost, known, revoked, tries, budget
vars == <<rec, run, be, calls, word, said, lost, known, revoked, tries, budget>>
env == <<lost, known, revoked, tries, budget>>

None == [role |-> "none", host |-> 0, vm |-> "off"]
Init ==
    /\ rec = [ep |-> 1, tgt |-> 0, last |-> 1, sent |-> FALSE, back |-> FALSE, frozen |-> FALSE]
    /\ run = [e \in Epochs |-> IF e = 1 THEN [role |-> "active", host |-> 1, vm |-> "run"] ELSE None]
    /\ be = [hold |-> [e \in Epochs |-> IF e = 1 THEN "active" ELSE "none"], fenced |-> 0, over |-> {}]
    /\ calls = {} /\ word = "none" /\ said = "none"
    /\ lost = {} /\ known = {} /\ revoked = FALSE /\ tries = 0 /\ budget = Faults

Fault(k) == k \in FaultKinds /\ budget > 0 /\ budget' = budget - 1
Cur == run[rec.ep]
Alive(e) == run[e].host # 0 /\ run[e].host \notin lost
NextEp == IF Mut("reusesEpoch") THEN rec.ep + 1 ELSE rec.last + 1
Free == {h \in Hosts \ ({1} \cup known) : \A e \in Epochs : run[e].host # h}
\* The execution that holds a place, before the record names it.
Held == {e \in Epochs : run[e].role = "reserved" /\ e # rec.tgt}
Working == ~revoked /\ ~rec.frozen

-----------------------------------------------------------------------------
(* The course: a place, the record, the grants, the guest, the switchover.  *)
Reserve ==
    /\ Working /\ rec.tgt = 0 /\ Held = {} /\ tries < Tries /\ NextEp \in Epochs
    /\ Cur.host = 1 /\ Cur.vm = "run" /\ 1 \notin known
    /\ \E h \in Free : run' = [run EXCEPT ![NextEp] = [role |-> "reserved", host |-> h, vm |-> "off"]]
    /\ tries' = tries + 1
    /\ calls' = IF Mut("grantsBeforeRecord") THEN calls \cup {[op |-> "target", e |-> NextEp]} ELSE calls
    /\ UNCHANGED <<rec, be, word, said, lost, known, revoked, budget>>
\* The epoch is used from here on, whatever becomes of the attempt.
Begin(e) ==
    /\ Working /\ e \in Held /\ e = NextEp /\ rec.tgt = 0 /\ run[e].host \notin known
    /\ rec' = [rec EXCEPT !.tgt = e, !.last = IF e > @ THEN e ELSE @, !.sent = FALSE, !.back = FALSE]
    /\ word' = "none" /\ said' = "none"
    /\ UNCHANGED <<run, be, calls, env>>
DropHeld(e) ==
    /\ e \in Held /\ (~Working \/ e # NextEp \/ run[e].host \in known)
    /\ run' = [run EXCEPT ![e] = None]
    /\ UNCHANGED <<rec, be, calls, word, said, env>>
Grant ==
    /\ Working /\ rec.tgt # 0 /\ ~rec.back /\ run[rec.tgt].role = "reserved"
    /\ run' = [run EXCEPT ![rec.tgt].role = "target"]
    /\ calls' = calls \cup {[op |-> "target", e |-> rec.tgt]}
    /\ UNCHANGED <<rec, be, word, said, env>>
Send ==
    /\ Working /\ rec.tgt # 0 /\ ~rec.sent /\ ~rec.back /\ be.hold[rec.tgt] = "target" /\ Alive(rec.tgt)
    /\ rec' = [rec EXCEPT !.sent = TRUE]
    /\ UNCHANGED <<run, be, calls, word, said, env>>
\* The source's host sends the guest, or does not any more. Its journal has the
\* one or the other, never both.
Leave ==
    /\ rec.sent /\ rec.tgt # 0 /\ word = "none" /\ Cur.vm = "run" /\ Alive(rec.ep) /\ Alive(rec.tgt)
    /\ run[rec.tgt].role = "target"
    /\ run' = [run EXCEPT ![rec.ep].vm = "left", ![rec.tgt].vm = "got"] /\ word' = "left"
    /\ UNCHANGED <<rec, be, calls, said, env>>
Stay ==
    /\ rec.sent /\ rec.tgt # 0 /\ word = "none" /\ Cur.vm = "run" /\ Alive(rec.ep)
    /\ \/ (rec.back \/ run[rec.tgt].host \in lost) /\ UNCHANGED budget
       \/ Fault("fails")
    /\ word' = "stayed"
    /\ UNCHANGED <<rec, run, be, calls, said, lost, known, revoked, tries>>
Say ==
    /\ word # "none" /\ said = "none" /\ rec.tgt # 0 /\ Alive(rec.ep) /\ said' = word
    /\ UNCHANGED <<rec, run, be, calls, word, env>>
SwitchOver ==
    /\ Working /\ rec.tgt # 0 /\ rec.sent
    /\ said = "left" \/ (Mut("advancesUnsaid") /\ rec.back)
    /\ rec' = [rec EXCEPT !.ep = rec.tgt, !.tgt = 0, !.sent = FALSE, !.back = FALSE]
    /\ run' = [run EXCEPT ![rec.tgt].role = "active"]
    /\ calls' = calls \cup {[op |-> "promote", e |-> rec.tgt]}
    /\ word' = "none" /\ said' = "none"
    /\ UNCHANGED <<be, env>>
\* The source's host lets go by itself (LetGo). If it does not, the provider ends
\* the source at the backend, as the word it gave is final and the guest waits.
EndSource ==
    /\ Working /\ Cur.vm = "got" /\ be.hold[rec.ep] = "target" /\ \E f \in Epochs : f < rec.ep /\ be.hold[f] # "none"
    /\ be' = [be EXCEPT !.fenced = rec.ep - 1, !.hold = [e \in Epochs |-> IF e < rec.ep THEN "none" ELSE @[e]]]
    /\ UNCHANGED <<rec, run, calls, word, said, env>>
\* The guest goes on once the backend has its epoch as the one that may write.
Resume ==
    /\ Working /\ Cur.vm = "got" /\ Alive(rec.ep) /\ be.hold[rec.ep] = "active" /\ rec.ep > be.fenced
    /\ run' = [run EXCEPT ![rec.ep].vm = "run"]
    /\ UNCHANGED <<rec, be, calls, word, said, env>>

\* An attempt is given up, for the loss of the target's host or the source's
\* word, or since nobody wants it any more. It is over once the source says that
\* its guest stayed, or if it was never told to send it.
Back ==
    /\ Working /\ rec.tgt # 0 /\ ~rec.back
    /\ \/ (run[rec.tgt].host \in known \/ said = "stayed") /\ UNCHANGED budget
       \/ Fault("cancel")
    /\ rec' = [rec EXCEPT !.back = TRUE]
    /\ UNCHANGED <<run, be, calls, word, said, lost, known, revoked, tries>>
End ==
    /\ Working /\ rec.back /\ rec.tgt # 0
    /\ ~rec.sent \/ said = "stayed" \/ (Mut("endsOnSilence") /\ said = "none")
    /\ rec' = [rec EXCEPT !.tgt = 0, !.sent = FALSE, !.back = FALSE]
    /\ word' = "none" /\ said' = "none"
    /\ UNCHANGED <<run, be, calls, env>>

-----------------------------------------------------------------------------
(* What is not of the record goes: its host lets go of it, or is lost, and   *)
(* then the backend gives it up without that word. A target never wrote. An  *)
(* epoch that did needs the Fence, if its host is lost.                      *)
Stray(e) == run[e].role # "none" /\ e # rec.ep /\ e # rec.tgt /\ e \notin Held
LetGo(e) ==
    /\ Stray(e) \/ (revoked /\ run[e].role # "none")
    /\ Alive(e) \/ run[e].host = 0 \/ (run[e].host \in known /\ (be.hold[e] # "active" \/ e <= be.fenced))
    /\ run' = [run EXCEPT ![e] = None]
    /\ be' = [be EXCEPT !.hold[e] = "none", !.over = @ \cup {e}]
    /\ UNCHANGED <<rec, calls, word, said, env>>

(* The loss of the host that runs the VM. The Fence reaches its epoch and no *)
(* further. A target above it has to be let go, as after any other attempt:  *)
(* the record never goes to it any more, so nobody promotes it, and the next *)
(* epoch waits for its release.                                             *)
Freeze ==
    /\ Working /\ Cur.host \in known /\ said # "left"
    /\ rec' = [rec EXCEPT !.frozen = TRUE]
    /\ UNCHANGED <<run, be, calls, word, said, env>>
Fence ==
    /\ rec.frozen /\ ~revoked /\ be.fenced < rec.ep
    /\ be' = [be EXCEPT !.fenced = rec.ep, !.hold = [e \in Epochs |-> IF e <= rec.ep THEN "none" ELSE @[e]]]
    /\ UNCHANGED <<rec, run, calls, word, said, env>>
Advance ==
    LET n == rec.last + 1 IN
    /\ rec.frozen /\ ~revoked /\ be.fenced >= rec.ep /\ n \in Epochs
    /\ rec' = [ep |-> n, tgt |-> 0, last |-> n, sent |-> FALSE, back |-> FALSE, frozen |-> FALSE]
    /\ run' = [run EXCEPT ![n] = [None EXCEPT !.role = "active"]]
    /\ calls' = calls \cup {[op |-> "active", e |-> n]}
    /\ word' = "none" /\ said' = "none"
    /\ UNCHANGED <<be, env>>
Boot ==
    /\ Working /\ Cur.role = "active" /\ Cur.vm = "off" /\ be.hold[rec.ep] = "active" /\ rec.ep > be.fenced
    /\ \/ Cur.host = 0 /\ \E h \in Free \cup ({1} \ (known \cup {run[e].host : e \in Epochs})) : run' = [run EXCEPT ![rec.ep].host = h]
       \/ Alive(rec.ep) /\ run' = [run EXCEPT ![rec.ep].vm = "run"]
    /\ UNCHANGED <<rec, be, calls, word, said, env>>

-----------------------------------------------------------------------------
(* The backend, which knows nothing of the cell's record.                   *)
Below(e) == {f \in Epochs : f < e /\ be.hold[f] # "none"}
Takes(c) ==
    /\ c.e > be.fenced /\ c.e \notin be.over
    /\ CASE c.op = "active" -> be.hold[c.e] = "none" /\ Below(c.e) = {}
         [] c.op = "target" -> be.hold[c.e] = "none" /\ \A f \in Epochs : f >= c.e => be.hold[f] = "none"
         [] OTHER -> be.hold[c.e] = "target" /\ (Below(c.e) = {} \/ Mut("promotesOverHolder"))
Arrives(c) ==
    /\ c \in calls /\ Takes(c)
    /\ be' = [be EXCEPT !.hold[c.e] = IF c.op = "target" THEN "target" ELSE "active"]
    /\ calls' = calls \ {c}
    /\ UNCHANGED <<rec, run, word, said, env>>

Lose(h) ==
    /\ h \notin lost /\ Cardinality(lost) + 2 < Cardinality(Hosts) + 1 /\ Fault("hostLost") /\ lost' = lost \cup {h}
    /\ UNCHANGED <<rec, run, be, calls, word, said, known, revoked, tries>>
Learn(h) ==
    /\ h \in lost \ known /\ known' = known \cup {h}
    /\ UNCHANGED <<rec, run, be, calls, word, said, lost, revoked, tries, budget>>
\* Central takes the loan back: all that the cell may have had is cut off. The
\* hosts have let go before, but for the lost ones.
Revoke ==
    /\ ~revoked /\ Fault("revoke") /\ revoked' = TRUE
    /\ UNCHANGED <<rec, run, be, calls, word, said, lost, known, tries>>
EndLoan ==
    /\ revoked /\ be.fenced < E /\ \A e \in Epochs : run[e].role = "none" \/ run[e].host \in known
    /\ be' = [be EXCEPT !.fenced = E, !.hold = [e \in Epochs |-> "none"]]
    /\ UNCHANGED <<rec, run, calls, word, said, env>>

Own == Reserve \/ Grant \/ Send \/ Say \/ SwitchOver \/ EndSource \/ Resume \/ End \/ Freeze \/ Fence \/ Advance \/ Boot \/ EndLoan
       \/ \E e \in Epochs : Begin(e) \/ DropHeld(e) \/ LetGo(e)
Next == Own \/ Leave \/ Stay \/ Back \/ Revoke \/ (\E c \in calls : Arrives(c)) \/ (\E h \in Hosts : Lose(h) \/ Learn(h))
Fairness ==
    /\ WF_vars(Reserve) /\ WF_vars(Grant) /\ WF_vars(Send) /\ WF_vars(Say) /\ WF_vars(SwitchOver) /\ WF_vars(EndSource) /\ WF_vars(Resume)
    /\ WF_vars(End) /\ WF_vars(Freeze) /\ WF_vars(Fence) /\ WF_vars(Advance) /\ WF_vars(Boot) /\ WF_vars(EndLoan)
    /\ WF_vars(Leave) /\ WF_vars(Stay /\ budget' = budget) /\ WF_vars(Back /\ budget' = budget)
    /\ \A e \in Epochs : WF_vars(Begin(e)) /\ WF_vars(DropHeld(e)) /\ WF_vars(LetGo(e))
    /\ \A o \in {"active", "target", "promote"}, e \in Epochs : WF_vars(Arrives([op |-> o, e |-> e]))
    /\ \A h \in Hosts : WF_vars(Learn(h))
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
Writes(e) == be.hold[e] = "active" /\ e > be.fenced
OneWriter == Cardinality({e \in Epochs : Writes(e)}) <= 1
\* A guest runs only where it may write, but for one on a lost host, which is cut off.
OneGuest == Cardinality({e \in Epochs : run[e].vm = "run" /\ run[e].host \notin lost}) <= 1
\* Nothing is at a backend that the record does not reach, so what the record starts
\* next is above all of it.
RecordReaches == \A e \in Epochs : be.hold[e] # "none" => e <= rec.last
\* A target is made only while the record names it, or has gone past it.
NoTargetAhead == \A e \in Epochs : run[e].role \in {"target", "active"} => e <= rec.last
\* The guest is given up for a new start only if a host was lost.
FreshOnlyAfterLoss == rec.frozen => lost # {}

Settled ==
    IF revoked THEN (\A e \in Epochs : run[e].role = "none") /\ \A e \in Epochs : be.hold[e] = "none"
    ELSE /\ Cur.vm = "run" /\ Alive(rec.ep) /\ rec.tgt = 0 /\ Writes(rec.ep)
         /\ \A e \in Epochs : e # rec.ep => run[e].role = "none" /\ be.hold[e] = "none"
Settles == <>[]Settled
\* Without a fault the VM is on another host, and it never started anew.
Moved == <>[](Settled /\ Cur.host # 1 /\ rec.ep = 2)
\* Reached, as properties that must fail.
NeverSecondTry == ~(rec.ep = 3 /\ lost = {})
NeverRollsForward == ~(rec.back /\ said = "left")
NeverLostWithTarget == ~(rec.frozen /\ rec.tgt # 0 /\ run[rec.tgt].vm = "got")
=============================================================================
