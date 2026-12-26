----------------------------- MODULE Handover -----------------------------
(***************************************************************************)
(* Who is responsible for a VM that moves live from cell A to another cell *)
(* (docs/plans/2026-12-24-ectobase-sim-scenarios.md, section 10).          *)
(* Responsible is who may start the VM. That right is a loan to a cell,    *)
(* and every backend (a disk here) has it on its record. For a move        *)
(* central has the target's loan put beside A's: prepared, not valid.      *)
(*                                                                         *)
(* A gives up first, on its own record, and sends the guest. Once nothing  *)
(* of A holds disk 1 any more, the target's promotion there ends A's loan  *)
(* and makes its own valid, in one write: that is the change of hands. If  *)
(* the source says that the guest never left, A goes on. In every other    *)
(* case central decides: it ends both loans, by one write on the same      *)
(* record. If the target's was first, that write does nothing, and central *)
(* knows who has the VM.                                                   *)
(*                                                                         *)
(* Each attempt has a loan of its own, with later epochs than the one      *)
(* before. A call names its loan, and can arrive long after it was sent,   *)
(* and more than once. What a holder and a release are has its own models  *)
(* (Delegation, WriterHandoff, Migration), and so has the room             *)
(* (PlannedMove).                                                          *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS Disks,       \* 1..n: disk 1 decides
          Tries,       \* attempts, each with a target cell of its own (which may be the same one again)
          Faults, FaultKinds,
          Mutation
FaultSet == {"sendFails", "hostA", "hostB", "guestA", "guestB", "cutA", "cutB", "cutC", "cellA", "cellB", "lostB", "central", "delete"}
MutationSet == {"none", "noNote", "noteAfterSend", "takeWhileHeld", "backWithoutWord", "backAfterLeft",
                "decideWithoutWord", "decideBlind", "preparedStays", "anyDiskFirst", "decidingDiskFirst",
                "centralStep", "resumeEarly", "ownBeforeAnswer",
                "giveUpUnrecorded", "giveUpOldRead", "fencePrepared",
                "stayedThoughTold", "orderOutlivesRun", "targetSaysNothing", "targetNotCutOff", "outTooEarly", "outIsFinal", "notWithdrawn", "latePrepare", "anyLoanPromotes", "deletedStartsAnew"}
ASSUME FaultKinds \subseteq FaultSet /\ Mutation \in MutationSet
Mut(x) == Mutation = x

Att == 1..Tries
\* The runs: A's (0; a later run of A has the same place here), that of the target
\* of an attempt (its number), and the one that central starts after it decided.
Central == Tries + 1
Runs == 0..Central

VARIABLES
    loan,     \* per disk: whose loan is valid: 0 (A) | an attempt | -1 (central ended it)
    next,     \* per disk: the attempt whose loan is prepared, 0 for none
    past,     \* per disk: no loan of an attempt up to this one is ever taken again
    hold,     \* per disk: the runs that may write to it
    asked,    \* the promotions sent: <<attempt, disk>>. Each can arrive at any time from then on
    noteA,    \* A's record: "own" | "handing" (starts nothing, waits for the source's word)
              \*   | "left" (for good: the target has it, or central decides) | "lost" (for good: nobody can
              \*   say where the guest is, and central decides) | "gone" (knows that it is another's)
    noteT,    \* a target's record, per attempt: "no" | "out" (it has no guest to go on with) | "own"
    ownC,     \* central's record: it decided, and is responsible
    want,     \* central's record: the attempt it is at
    ordered,  \* the last attempt that central gave A the order for
    gaveUp,   \* the last attempt that central gave up before it gave the order
    vm,       \* per run: "off" | "run" | "received" (complete, stands still)
    sent,     \* per attempt, on record at the source's host: "no" | "sending" | "yes" | "failed" (never left)
    tell,     \* per attempt, the order to A's host, a write to the run's own object: "no" | "may" (A has
              \*   given up on its record, so a leader of A may write it, also one that was deposed)
              \*   | "told" (it is there: the host may send)
    never,    \* the attempts of which A's record says that the guest stayed, as its host was never told
    srcLost,  \* A's host is lost: it says nothing any more
    tgt,      \* per attempt, what the target's host has of it beside a disk, such as an interface:
              \*   "no" | "held" | "lost" (held, and the host is lost) | "gone" (it let go, or is cut off)
    deleted,  \* the Machine is to go
    lostT,    \* the target's cell is Lost by its heartbeats. It may well live, and reach the backends
    dead,     \* lost for good: "A", "T" (the target's cell), "C" (central)
    cut,      \* of the same: without a way to the backends now
    budget
backends == <<loan, next, past, hold>>
records == <<noteA, noteT, ownC, want, ordered, gaveUp>>
calls == <<asked, tell, never>>
guest == <<vm, sent, srcLost, tgt, calls>>
world == <<deleted, lostT, dead, cut, budget>>
vars == <<backends, records, guest, world>>

Init ==
    /\ loan = [d \in Disks |-> 0] /\ next = [d \in Disks |-> 0] /\ past = [d \in Disks |-> 0]
    /\ hold = [d \in Disks |-> {0}] /\ asked = {}
    /\ noteA = "own" /\ noteT = [k \in Att |-> "no"] /\ ownC = FALSE /\ want = 1 /\ ordered = 0 /\ gaveUp = 0
    /\ vm = [r \in Runs |-> IF r = 0 THEN "run" ELSE "off"] /\ sent = [k \in Att |-> "no"] /\ srcLost = FALSE
    /\ tell = [k \in Att |-> "no"] /\ never = {}
    /\ tgt = [k \in Att |-> "no"]
    /\ deleted = FALSE /\ lostT = FALSE /\ dead = {} /\ cut = {} /\ budget = Faults

A == "A" \notin dead
T == "T" \notin dead
Asks(c) == c \notin cut /\ c \notin dead
Max(a, b) == IF a > b THEN a ELSE b

-----------------------------------------------------------------------------
(* Central.                                                                 *)
\* The guest stayed: its host said so, or A did for a host that was never told.
Stayed(k) == sent[k] = "failed" \/ k \in never
\* An attempt that ended without its target, and with A responsible.
Over(k) == \/ k < want
           \/ noteA = "own" /\ Stayed(k)
           \/ k = gaveUp
\* Central gives up the attempt before the order: the Machine is to go, or the target's
\* cell is lost. This and the order are writes to one record, of which each fails if the
\* other came first. No word of an operator is needed: the target never had a right.
GiveUp ==
    /\ Asks("C") /\ gaveUp < want /\ (deleted \/ lostT \/ ~T)
    /\ (ordered < want /\ noteA = "own") \/ Mut("giveUpOldRead")
    /\ gaveUp' = want /\ UNCHANGED <<backends, noteA, noteT, ownC, want, ordered, guest, world>>
\* Also a repeated call that comes late. The epochs of its loan tell: they are below
\* what the record has seen of that kind.
Prepare(d, k) ==
    /\ Asks("C") /\ k <= want /\ next[d] # k
    /\ (k = want /\ ~Over(k)) \/ k > past[d] \/ Mut("latePrepare")
    /\ loan[d] = 0 \/ (Mut("preparedStays") /\ loan[d] = -1)
    /\ (k > past[d] /\ k > next[d]) \/ Mut("latePrepare")
    /\ past' = [past EXCEPT ![d] = Max(@, next[d])]
    /\ next' = [next EXCEPT ![d] = k]
    /\ UNCHANGED <<loan, hold, records, guest, world>>
\* The attempt is over: its loan goes from every backend, and with it the target
\* that was made ready under it, which never had a right to write.
Withdraw(d) ==
    /\ Asks("C") /\ next[d] # 0 /\ Over(next[d]) /\ loan[d] = 0 /\ ~Mut("notWithdrawn")
    /\ past' = [past EXCEPT ![d] = Max(@, next[d])] /\ next' = [next EXCEPT ![d] = 0]
    /\ UNCHANGED <<loan, hold, records, guest, world>>
\* The same call where the target has taken over. The backend gives no help here: it
\* ends the loan that the call names, as networks do today. So central has to know.
WithdrawTaken(d, k) ==
    /\ Asks("C") /\ Over(k) /\ loan[d] = k
    /\ loan' = [loan EXCEPT ![d] = -1] /\ hold' = [hold EXCEPT ![d] = {}]
    /\ UNCHANGED <<next, past, records, guest, world>>
\* fencePrepared only: the loss of the target's cell is answered by a Fence, although
\* its loan is only prepared. A Fence ends what is below it, too.
FencePrepared(d) ==
    /\ Mut("fencePrepared") /\ Asks("C") /\ ~T /\ loan[d] = 0 /\ next[d] # 0
    /\ loan' = [loan EXCEPT ![d] = -1] /\ hold' = [hold EXCEPT ![d] = {}]
    /\ past' = [past EXCEPT ![d] = Max(@, next[d])] /\ next' = [next EXCEPT ![d] = 0]
    /\ UNCHANGED <<records, guest, world>>
\* For the loan of an attempt that is over, its number is out of use at a backend
\* that never heard of it, too.
Retire(d) ==
    /\ Asks("C") /\ next[d] = 0 /\ Over(want) /\ past[d] < want /\ loan[d] = 0
    /\ past' = [past EXCEPT ![d] = want] /\ UNCHANGED <<loan, next, hold, records, guest, world>>
Order ==
    /\ Asks("C") /\ A /\ T /\ ~deleted /\ ordered < want /\ (gaveUp < want \/ Mut("giveUpUnrecorded")) /\ noteA = "own" /\ \A d \in Disks : next[d] = want
    /\ ordered' = want /\ tgt' = [tgt EXCEPT ![want] = "held"]     \* it says where it receives the guest
    /\ UNCHANGED <<backends, noteA, noteT, ownC, want, gaveUp, vm, sent, srcLost, calls, world>>
Again ==
    /\ Asks("C") /\ ~deleted /\ want < Tries /\ noteA = "own" /\ (Stayed(want) \/ gaveUp = want) /\ T
    /\ want' = want + 1 /\ lostT' = FALSE      \* another cell, if that one is lost
    /\ UNCHANGED <<backends, noteA, noteT, ownC, ordered, gaveUp, guest, deleted, dead, cut, budget>>
\* Central may decide once A can't go on by itself any more: A said so for good, or
\* the cell is lost, which an operator confirmed. When it does so in between is not
\* said here: at any moment, also while a promotion is on its way. The write ends
\* both loans if A's is valid, and does nothing if the target's is.
MayDecide == noteA \in {"left", "lost", "gone"} \/ ~A \/ (Mut("decideWithoutWord") /\ noteA = "handing")
Decide ==
    /\ Asks("C") /\ MayDecide /\ ~ownC /\ (loan[1] = 0 \/ (Mut("decideBlind") /\ loan[1] > 0))
    /\ loan' = [loan EXCEPT ![1] = -1] /\ hold' = [hold EXCEPT ![1] = {}]
    /\ next' = IF Mut("preparedStays") THEN next ELSE [next EXCEPT ![1] = 0]
    /\ past' = IF Mut("preparedStays") THEN past ELSE [past EXCEPT ![1] = want]
    /\ UNCHANGED <<records, guest, world>>
DecideRest(d) ==
    /\ Asks("C") /\ d # 1 /\ loan[1] = -1 /\ loan[d] # -1
    /\ loan' = [loan EXCEPT ![d] = -1] /\ hold' = [hold EXCEPT ![d] = {}]
    /\ next' = [next EXCEPT ![d] = 0] /\ past' = [past EXCEPT ![d] = want]
    /\ UNCHANGED <<records, guest, world>>
CentralOwns ==
    /\ Asks("C") /\ ~ownC /\ loan[1] = -1 /\ ~Mut("centralStep")
    /\ ownC' = TRUE /\ UNCHANGED <<backends, noteA, noteT, want, ordered, gaveUp, guest, world>>
\* The target had the VM, and its cell is lost, which an operator confirmed.
LostT(d) ==
    /\ Asks("C") /\ ~T /\ loan[d] > 0 /\ (d = 1 \/ loan[1] = -1)
    /\ loan' = [loan EXCEPT ![d] = -1] /\ hold' = [hold EXCEPT ![d] = {}]
    /\ UNCHANGED <<next, past, records, guest, world>>
\* A Machine that is deleted ends its loan at every backend, as it does today; also
\* at one where the target had not taken it over yet.
Close(d) ==
    /\ Asks("C") /\ deleted /\ loan[1] > 0 /\ next[d] = loan[1] /\ vm[loan[1]] = "off"
    /\ past' = [past EXCEPT ![d] = Max(@, next[d])] /\ next' = [next EXCEPT ![d] = 0]
    /\ UNCHANGED <<loan, hold, records, guest, world>>
\* Central starts the VM anew. Or it lends it to A again, for which a later move
\* can begin: calls of the last one may still be on their way.
\* A disk's backend cuts off whoever is left. Of the rest a target's cell has to let go
\* itself, unless that cell is lost: central has no other way to know that it is free.
TargetsLetGo == T => \A k \in Att : tgt[k] \in {"no", "gone"} \/ noteT[k] = "own"
Ended == ownC /\ TargetsLetGo /\ \A d \in Disks : loan[d] = -1
AnewTakes(d) ==
    /\ Asks("C") /\ Ended /\ hold[d] = {} /\ (~deleted \/ Mut("deletedStartsAnew"))
    /\ hold' = [hold EXCEPT ![d] = {Central}] /\ UNCHANGED <<loan, next, past, records, guest, world>>
AnewRuns ==
    /\ Asks("C") /\ ~deleted /\ vm[Central] = "off" /\ \A d \in Disks : Central \in hold[d]
    /\ vm' = [vm EXCEPT ![Central] = "run"] /\ UNCHANGED <<backends, records, sent, srcLost, tgt, calls, world>>
LendAgain ==
    /\ Asks("C") /\ A /\ T /\ Ended /\ ~deleted /\ want < Tries /\ noteA = "gone" /\ \A d \in Disks : hold[d] = {}
    /\ loan' = [d \in Disks |-> 0] /\ ownC' = FALSE /\ noteA' = "own" /\ want' = want + 1 /\ srcLost' = FALSE
    /\ UNCHANGED <<next, past, hold, noteT, ordered, gaveUp, vm, sent, tgt, calls, world>>

-----------------------------------------------------------------------------
(* Cell A.                                                                  *)
now == ordered      \* the attempt that A has the order for
Handed(x) == ordered > 0 /\ sent[now] = x
\* The order is on the assignment: one of an earlier loan went with that.
Note ==
    /\ ordered = want /\ A /\ noteA = "own" /\ Handed(IF Mut("noteAfterSend") THEN "yes" ELSE "no") /\ now \notin never /\ ~srcLost /\ ~deleted /\ ~Mut("noNote")
    /\ vm[0] = "run" \/ Mut("noteAfterSend")
    /\ noteA' = "handing" /\ tell' = [tell EXCEPT ![now] = IF @ = "told" THEN @ ELSE "may"]
    /\ UNCHANGED <<backends, noteT, ownC, want, ordered, gaveUp, vm, sent, srcLost, tgt, asked, never, world>>
\* The order reaches the object that A's host goes by. It is a write of its own, after
\* the record, and nothing holds it up: it can come once the record says something else.
Tell(k) ==
    /\ A
    /\ tell[k] = "may" \/ (k = ordered /\ tell[k] = "no" /\ sent[k] = "no" /\ (Mut("noNote") \/ Mut("noteAfterSend")))
    /\ tell' = [tell EXCEPT ![k] = "told"] /\ UNCHANGED <<backends, records, vm, sent, srcLost, tgt, asked, never, world>>
\* The host knows only what it was told, not what is on A's record.
Send(k) ==
    /\ A /\ T /\ tell[k] = "told" /\ sent[k] = "no" /\ vm[0] = "run"
    /\ sent' = [sent EXCEPT ![k] = "sending"] /\ UNCHANGED <<backends, records, vm, srcLost, tgt, calls, world>>
Arrive(k) ==
    /\ sent[k] = "sending" /\ vm[0] = "run" /\ T /\ tgt[k] = "held"
    /\ sent' = [sent EXCEPT ![k] = "yes"] /\ vm' = [vm EXCEPT ![0] = "off", ![k] = "received"]
    /\ UNCHANGED <<backends, records, srcLost, tgt, calls, world>>
\* The word that the guest never left: the source's, or before it was asked, that A
\* does not follow the order. The guest may run on, or be gone.
SendFails ==
    /\ A /\ \/ noteA = "handing" /\ tell[now] = "told" /\ (Handed("no") \/ Handed("sending")) /\ ~srcLost
            \/ noteA = "own" /\ Handed("no") /\ now \notin never
    /\ sent' = [sent EXCEPT ![now] = "failed"] /\ UNCHANGED <<backends, records, vm, srcLost, tgt, calls, deleted, lostT, dead, cut>>
OwnAgain ==
    /\ A
    /\ \/ noteA = "handing" /\ Handed("failed")
       \/ noteA = "handing" /\ Mut("backWithoutWord")
       \/ noteA = "left" /\ Mut("backAfterLeft")
    /\ noteA' = "own" /\ UNCHANGED <<backends, noteT, ownC, want, ordered, gaveUp, guest, world>>
\* The guest's process ended, and its host was never told to send it: so it never left,
\* and A needs no word for that. If the order comes after this, it finds no guest, and
\* the next run has an object of its own.
StaysUntold ==
    /\ A /\ noteA = "handing" /\ vm[0] = "off" /\ ~srcLost
    /\ tell[now] = "may" \/ Mut("stayedThoughTold")
    /\ noteA' = "own" /\ never' = never \cup {now}
    /\ UNCHANGED <<backends, noteT, ownC, want, ordered, gaveUp, vm, sent, srcLost, tgt, asked, tell, world>>
\* It ended after its host was told, and A has no word of what became of it. There may be
\* one that A has not seen: also if the guest arrived. So this ends nothing for the target.
LosesIt ==
    /\ A /\ noteA = "handing" /\ vm[0] = "off" /\ ~srcLost /\ tell[now] = "told" /\ ~Handed("failed")
    /\ noteA' = "lost" /\ UNCHANGED <<backends, noteT, ownC, want, ordered, gaveUp, guest, world>>
\* The source's word that the guest left, or there is none to come: its host is lost
\* and its generation ended. A never goes back on it.
Left ==
    /\ A /\ noteA = "handing" /\ (Handed("yes") \/ (srcLost /\ ~Handed("failed")))
    /\ noteA' = "left" /\ UNCHANGED <<backends, noteT, ownC, want, ordered, gaveUp, guest, world>>
\* A learns whose it is: from an answer of the backend, or from central.
Gone ==
    /\ Asks("A") /\ loan[1] # 0 /\ noteA # "gone"
    /\ noteA' = "gone" /\ UNCHANGED <<backends, noteT, ownC, want, ordered, gaveUp, guest, world>>
\* The host lets go; disk 1 last, so that the target finds the others free. A lost
\* host is cut off instead, which A does only while it is responsible.
LetGo(d) ==
    /\ Asks("A") /\ loan[d] = 0 /\ 0 \in hold[d] /\ vm[0] = "off"
    /\ ((Handed("yes") \/ noteA = "lost") /\ ~srcLost) \/ noteA = "own"
    /\ (d = 1 /\ ~Mut("decidingDiskFirst")) => \A e \in Disks \ {1} : 0 \notin hold[e]
    /\ (d # 1 /\ Mut("decidingDiskFirst")) => 0 \notin hold[1]
    /\ hold' = [hold EXCEPT ![d] = @ \ {0}] /\ UNCHANGED <<loan, next, past, records, guest, world>>
\* A starts it again: a new run, once nothing of the one before is left. That it gets
\* its disks one by one is in Delegation; here it is one step.
AgainRuns ==
    /\ Asks("A") /\ noteA = "own" /\ vm[0] = "off" /\ ~srcLost /\ ~deleted /\ \A d \in Disks : loan[d] = 0 /\ hold[d] = {}
    /\ hold' = [d \in Disks |-> {0}] /\ vm' = [vm EXCEPT ![0] = "run"]
    /\ tell' = IF Mut("orderOutlivesRun") THEN tell ELSE [k \in Att |-> "no"]
    /\ UNCHANGED <<loan, next, past, records, sent, srcLost, tgt, asked, never, world>>
\* The next run has another host.
OtherHost ==
    /\ A /\ noteA = "own" /\ srcLost /\ \A d \in Disks : 0 \notin hold[d]
    /\ srcLost' = FALSE /\ UNCHANGED <<backends, records, vm, sent, tgt, calls, world>>
\* The deletion is carried out by who is responsible.
StopsA ==
    /\ A /\ deleted /\ noteA = "own" /\ vm[0] = "run" /\ vm' = [vm EXCEPT ![0] = "off"]
    /\ UNCHANGED <<backends, records, sent, srcLost, tgt, calls, world>>

-----------------------------------------------------------------------------
(* The target. It takes over only with the guest it received.               *)
Ask(k, d) ==
    /\ Asks("T") /\ vm[k] = "received" /\ (noteT[k] # "out" \/ Mut("outTooEarly")) /\ <<k, d>> \notin asked
    /\ (d # 1 /\ ~Mut("anyDiskFirst")) => loan[1] = k
    /\ asked' = asked \cup {<<k, d>>} /\ UNCHANGED <<backends, records, vm, sent, srcLost, tgt, tell, never, world>>
\* The promotion arrives, and is taken for the loan that it names. A call that was
\* refused before is sent again; that is the same as one that arrives later.
Take(k, d) ==
    /\ <<k, d>> \in asked /\ (next[d] = k \/ (Mut("anyLoanPromotes") /\ next[d] # 0))
    /\ 0 \notin hold[d] \/ Mut("takeWhileHeld")
    /\ loan' = [loan EXCEPT ![d] = IF Mut("centralStep") THEN -1 ELSE k]
    /\ next' = [next EXCEPT ![d] = 0] /\ past' = [past EXCEPT ![d] = Max(@, next[d])]
    /\ hold' = [hold EXCEPT ![d] = @ \cup {k}]
    /\ UNCHANGED <<records, guest, world>>
CentralLends(d) ==       \* centralStep only: the new loan is a write of central's
    /\ Mut("centralStep") /\ Asks("C") /\ loan[d] = -1 /\ \E k \in Att : k \in hold[d]
    /\ loan' = [loan EXCEPT ![d] = CHOOSE k \in Att : k \in hold[d]]
    /\ UNCHANGED <<next, past, hold, records, guest, world>>
\* The target knows it from the answer; after a restart it asks again. Also one
\* that was out already: a promotion of its own came late.
Owns(k) ==
    /\ Asks("T") /\ noteT[k] # "own" /\ (noteT[k] = "out" => ~Mut("outIsFinal"))
    /\ loan[1] = k \/ (Mut("ownBeforeAnswer") /\ vm[k] = "received")
    /\ noteT' = [noteT EXCEPT ![k] = "own"] /\ UNCHANGED <<backends, noteA, ownC, want, ordered, gaveUp, guest, world>>
\* It has no guest to go on with: its process or its host, or the
\* target dropped it, as a refusal of its promotion does not go away.
Out(k) ==
    /\ T /\ noteT[k] = "no" /\ sent[k] = "yes" /\ (vm[k] = "off" \/ Mut("outTooEarly"))
    /\ noteT' = [noteT EXCEPT ![k] = "out"] /\ UNCHANGED <<backends, noteA, ownC, want, ordered, gaveUp, guest, world>>
Resume(k) ==
    /\ T /\ vm[k] = "received" /\ ((\A d \in Disks : loan[d] = k /\ k \in hold[d]) \/ Mut("resumeEarly"))
    /\ vm' = [vm EXCEPT ![k] = "run"] /\ UNCHANGED <<backends, records, sent, srcLost, tgt, calls, world>>
\* The attempt is over, or central decided: the cell was told, and does not have the
\* Machine. Its host lets go, with the guest that stands still there. A lost host says
\* nothing, so the cell cuts it off.
TargetLetsGo(k) ==
    /\ Asks("T") /\ noteT[k] # "own" /\ (loan[1] = -1 \/ Over(k))
    /\ tgt[k] = "held" \/ (tgt[k] = "lost" /\ ~Mut("targetNotCutOff"))
    /\ tgt' = [tgt EXCEPT ![k] = "gone"] /\ vm' = [vm EXCEPT ![k] = IF @ = "received" THEN "off" ELSE @]
    /\ UNCHANGED <<backends, records, sent, srcLost, calls, world>>
\* It is responsible: without its guest it starts the VM from the disks. A disk that
\* it had not promoted yet it takes for that run.
RestartTakes(k, d) ==
    /\ Asks("T") /\ noteT[k] = "own" /\ vm[k] = "off" /\ ~deleted /\ loan[1] = k /\ next[d] = k /\ hold[d] = {}
    /\ loan' = [loan EXCEPT ![d] = k] /\ next' = [next EXCEPT ![d] = 0] /\ past' = [past EXCEPT ![d] = Max(@, k)]
    /\ hold' = [hold EXCEPT ![d] = {k}] /\ UNCHANGED <<records, guest, world>>
RestartRuns(k) ==
    /\ T /\ noteT[k] = "own" /\ vm[k] = "off" /\ ~deleted /\ \A d \in Disks : k \in hold[d]
    /\ vm' = [vm EXCEPT ![k] = "run"] /\ UNCHANGED <<backends, records, sent, srcLost, tgt, calls, world>>
StopsT(k) ==
    /\ T /\ deleted /\ noteT[k] = "own" /\ vm[k] # "off" /\ vm' = [vm EXCEPT ![k] = "off"]
    /\ UNCHANGED <<backends, records, sent, srcLost, tgt, calls, world>>
StopsC ==
    /\ Asks("C") /\ deleted /\ ownC /\ vm[Central] = "run" /\ vm' = [vm EXCEPT ![Central] = "off"]
    /\ UNCHANGED <<backends, records, sent, srcLost, tgt, calls, world>>

-----------------------------------------------------------------------------
Fault(k) == k \in FaultKinds /\ budget > 0 /\ budget' = budget - 1
HostADies ==
    /\ A /\ ~srcLost /\ 0 \in hold[1] /\ Fault("hostA")
    /\ srcLost' = TRUE /\ vm' = [vm EXCEPT ![0] = "off"] /\ UNCHANGED <<backends, records, sent, tgt, calls, deleted, lostT, dead, cut>>
\* The target's host is lost before the cell has the Machine. Later that is as if the guest
\* had ended: the cell starts it anew.
HostBDies(k) ==
    /\ T /\ tgt[k] = "held" /\ noteT[k] # "own" /\ vm[k] # "run" /\ Fault("hostB")
    /\ tgt' = [tgt EXCEPT ![k] = "lost"] /\ vm' = [vm EXCEPT ![k] = "off"]
    /\ UNCHANGED <<backends, records, sent, srcLost, calls, deleted, lostT, dead, cut>>
\* The process of a guest ends, on a host that lives.
GuestDies(r, kind) ==
    /\ vm[r] # "off" /\ Fault(kind) /\ vm' = [vm EXCEPT ![r] = "off"]
    /\ UNCHANGED <<backends, records, sent, srcLost, tgt, calls, deleted, lostT, dead, cut>>
CellDies(c, kind) ==
    /\ c \notin dead /\ Fault(kind) /\ dead' = dead \cup {c}
    /\ UNCHANGED <<backends, records, guest, deleted, lostT, cut>>
Cut(c, kind) == c \notin cut /\ Fault(kind) /\ cut' = cut \cup {c} /\ UNCHANGED <<backends, records, guest, deleted, lostT, dead>>
Back(c) == c \in cut /\ cut' = cut \ {c} /\ UNCHANGED <<backends, records, guest, deleted, lostT, dead, budget>>
Deletion == ~deleted /\ Fault("delete") /\ deleted' = TRUE /\ UNCHANGED <<backends, records, guest, lostT, dead, cut>>
\* It lives on, and an operator may take it back, at any moment.
TIsLost == ~lostT /\ Fault("lostB") /\ lostT' = TRUE /\ UNCHANGED <<backends, records, guest, deleted, dead, cut>>
Readmit == lostT /\ T /\ lostT' = FALSE /\ UNCHANGED <<backends, records, guest, deleted, dead, cut, budget>>

\* What makes the source give the transfer up by itself: there is nobody to send
\* to, or nothing to send.
CannotSend == ~T \/ (ordered > 0 /\ tgt[now] = "lost") \/ vm[0] = "off" \/ (deleted /\ noteA = "own")
PerDisk(d) == \/ \E k \in Att : Prepare(d, k) \/ Ask(k, d) \/ Take(k, d) \/ RestartTakes(k, d)
              \/ (\E k \in Att : WithdrawTaken(d, k)) \/ FencePrepared(d)
              \/ Withdraw(d) \/ Retire(d) \/ Close(d) \/ DecideRest(d) \/ LostT(d) \/ AnewTakes(d) \/ LetGo(d) \/ CentralLends(d)
Next ==
    \/ \E d \in Disks : PerDisk(d)
    \/ \E k \in Att : Tell(k) \/ Send(k) \/ Arrive(k) \/ Owns(k) \/ Out(k) \/ Resume(k) \/ RestartRuns(k) \/ StopsT(k) \/ TargetLetsGo(k) \/ HostBDies(k) \/ GuestDies(k, "guestB")
    \/ Order \/ GiveUp \/ TIsLost \/ Readmit \/ Again \/ Decide \/ CentralOwns \/ AnewRuns \/ LendAgain \/ StopsC
    \/ Note \/ OwnAgain \/ StaysUntold \/ LosesIt \/ Left \/ Gone \/ AgainRuns \/ OtherHost \/ StopsA
    \/ (Fault("sendFails") /\ SendFails) \/ (UNCHANGED budget /\ CannotSend /\ SendFails)
    \/ HostADies \/ GuestDies(0, "guestA") \/ Deletion
    \/ CellDies("A", "cellA") \/ CellDies("T", "cellB") \/ CellDies("C", "central")
    \/ Cut("A", "cutA") \/ Cut("T", "cutB") \/ Cut("C", "cutC") \/ \E c \in {"A", "T", "C"} : Back(c)
Spec == Init /\ [][Next]_vars

\* What makes central decide. No time does: the target says that it is out, the old
\* cell that nobody can say where the guest is, the source's host is lost, or a cell is,
\* by the rules that exist for that.
Needed == (\E k \in Att : noteT[k] = "out" /\ ~Mut("targetSaysNothing")) \/ noteA = "lost" \/ srcLost \/ {"A", "T"} \cap dead # {}
Fair ==
    /\ \A d \in Disks : /\ WF_vars(Prepare(d, want)) /\ WF_vars(Withdraw(d)) /\ WF_vars(Retire(d)) /\ WF_vars(Close(d)) /\ WF_vars(DecideRest(d))
                        /\ WF_vars(LostT(d)) /\ WF_vars(AnewTakes(d)) /\ WF_vars(LetGo(d)) /\ WF_vars(CentralLends(d))
                        /\ \A k \in Att : WF_vars(Ask(k, d)) /\ WF_vars(Take(k, d)) /\ WF_vars(RestartTakes(k, d))
    /\ \A k \in Att : WF_vars(Owns(k)) /\ WF_vars(Out(k)) /\ WF_vars(Resume(k)) /\ WF_vars(RestartRuns(k)) /\ WF_vars(StopsT(k)) /\ WF_vars(TargetLetsGo(k))
    /\ WF_vars(Order) /\ WF_vars(GiveUp) /\ WF_vars(Again) /\ WF_vars(Needed /\ Decide) /\ WF_vars(CentralOwns) /\ WF_vars(AnewRuns) /\ WF_vars(StopsC)
    /\ \A k \in Att : WF_vars(noteA = "handing" /\ vm[0] = "run" /\ Tell(k)) /\ WF_vars(Send(k)) /\ WF_vars(Arrive(k))
    /\ WF_vars(StaysUntold) /\ WF_vars(LosesIt)
    /\ WF_vars(Note) /\ WF_vars(UNCHANGED budget /\ CannotSend /\ SendFails)
    /\ WF_vars(OwnAgain) /\ WF_vars(Left) /\ WF_vars(Gone) /\ WF_vars(AgainRuns) /\ WF_vars(OtherHost) /\ WF_vars(StopsA)
    /\ \A c \in {"A", "T", "C"} : WF_vars(Back(c))
FairSpec == Spec /\ Fair

-----------------------------------------------------------------------------
\* As they have it on their own records, which is what a person reads. A cell that
\* is lost is out of it, whatever it still believes: its calls are refused.
AIsIt == noteA = "own" /\ A
TIsIt(k) == noteT[k] = "own" /\ T /\ loan[1] # 0      \* a loan that ended for good, and A lent anew
Responsible == {<<"A", 0>> : x \in {1} \cap (IF AIsIt THEN {1} ELSE {})} \cup {<<"T", k>> : k \in {j \in Att : TIsIt(j)}}
               \cup (IF ownC THEN {<<"C", 0>>} ELSE {})
\* A loan that is over never becomes valid. So the call that ends it, however late it
\* comes, never meets the loan of a target that runs.
OverStaysOver == \A d \in Disks, k \in Att : [](Over(k) => [](loan[d] # k))
OneResponsible == Cardinality(Responsible) <= 1
OneWriter == \A d \in Disks : Cardinality(hold[d]) <= 1
Holds(r) == \E d \in Disks : r \in hold[d]
\* A host that is cut off may still have a VM, which no longer reaches a disk.
OneRun == \A r, s \in Runs : r # s /\ vm[r] = "run" /\ vm[s] = "run" => ~(Holds(r) /\ Holds(s))
\* With disk 1 the target has the way to all others: nothing of A is left on any.
AllOrNothing == loan[1] > 0 => \A d \in Disks : 0 \notin hold[d]
\* A run that is well is not ended by central's decision: of the target's once it took
\* over, and of A's while A may still go on.
Decided == loan[1] # -1 /\ loan'[1] = -1
SparesTheLiving == [][Decided => (T => loan[1] = 0) /\ (A => noteA # "own" /\ vm[0] # "run")]_vars
\* A run is started only by who is responsible, as the record of disk 1 has it, only
\* with every disk, and none for a Machine that is to go.
Starts(r) == Holds(r)' /\ ~Holds(r)
OnlyTheResponsibleStarts ==
    [][/\ Starts(0) => noteA = "own" /\ loan[1] = 0 /\ (ordered > 0 => sent[now] \in {"no", "failed"} \/ ordered < want)
       /\ \A k \in Att : Starts(k) => loan'[1] = k \/ (loan[1] = -1 /\ ~T)   \* late, of a lost cell: it never has all
       /\ Starts(Central) => loan[1] = -1 /\ ownC /\ ~deleted
       /\ \A r \in Runs : vm[r] # "run" /\ vm'[r] = "run" => \A d \in Disks : r \in hold'[d]]_vars
\* Once all is connected again the VM runs, or is gone if it was to go, and exactly
\* one is responsible.
Running(r) == vm[r] = "run" /\ \A d \in Disks : r \in hold[d]
Done == IF deleted THEN \A r \in Runs : Holds(r) => vm[r] # "run" ELSE \E r \in Runs : Running(r)
Ends == <>[](Done /\ Cardinality(Responsible) = 1)
\* And nothing of an attempt is left at any backend.
NothingLeft == <>[](\A d \in Disks : next[d] = 0)
\* Also if central is gone for good, unless it had ended both loans before.
EndsWithoutCentral == [](loan[1] # -1 \/ hold[1] # {}) => Ends

\* What must be possible.
ReachMoved == ~(\E k \in Att : Running(k) /\ noteA = "gone")
ReachBack == ~(ordered = 1 /\ sent[1] = "failed" /\ noteA = "own" /\ vm[0] = "run" /\ budget = 0)
ReachUntold == ~(ordered = 1 /\ 1 \in never /\ noteA = "own" /\ vm[0] = "run" /\ loan[1] = 0)
ReachLost == ~(Running(Central) /\ sent[1] = "no" /\ tell[1] = "told" /\ ~srcLost /\ A /\ T)
ReachCentralAway == ~(\E k \in Att : Running(k) /\ noteT[k] = "own" /\ "C" \in dead)
ReachAnew == ~(Running(Central) /\ sent[1] = "yes")
ReachNextCell == ~(Running(2) /\ gaveUp = 1)
ReachSecond == ~(Running(2) /\ sent[1] = "failed")
ReachLateTake == ~(Running(2) /\ <<1, 1>> \in asked)
=============================================================================
