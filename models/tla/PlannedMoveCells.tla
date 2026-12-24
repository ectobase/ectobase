-------------------------- MODULE PlannedMoveCells --------------------------
(***************************************************************************)
(* The offline move of a delegated Machine to another cell (docs/plans/    *)
(* 2026-12-24-ectobase-sim-scenarios.md, section 10): PlannedMove with     *)
(* cells, loans and connections. The Machine's epochs are lent to a cell   *)
(* in ranges, and here a number stands for a whole range: a loan, or the   *)
(* one epoch of a reservation. The cell found no place for a Machine that  *)
(* has to leave its host. Central makes an ordinary reservation beside the *)
(* loan. Only once that has a place in another cell does the VM stop; then *)
(* the loan ends as any loan does, a new one goes to the cell of the       *)
(* reservation, and its first run takes the reserved room.                 *)
(*                                                                         *)
(* Central and a cell know of each other only by the broker, which works   *)
(* while they are connected (conn): Deliver* bring central's word, Tell*   *)
(* the cell's. A connection can break at any moment, and comes back. A     *)
(* cell that is lost does not come back, and may run on: central cuts it   *)
(* off (Fence). How a loan is ended or fenced is one step here: Delegation *)
(* and AttachmentRelease have the detail. So is a host: a cell's room is   *)
(* counted in places, each of them another host.                           *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, Sequences

CONSTANTS
    Room,        \* the places of each cell: a sequence. The Machine is in cell 1, on a host that is drained
    Tries,       \* the attempts to move it
    Faults, FaultKinds,
    Mutation

FaultSet == {"cut", "cellLost", "placeLost", "arrive", "cancel"}
MutationSet == {"none", "lendsEarly", "stopBeforePlaced", "roomGoesFirst", "countsTwice", "leftBehind"}
ASSUME FaultKinds \subseteq FaultSet /\ Mutation \in MutationSet
Mut(x) == Mutation = x
Cells == DOMAIN Room

VARIABLES
    \* Central
    ph,        \* the attempt: "none" | "preparing" | "stopping" | "ending" | "lending" | "rolling"
    cur, at,   \* the loan that is valid or ending, and its cell (0: none chosen yet)
    last,      \* the highest number ever used
    power, revoke,  \* central's word on the loan: "on" | "off", and "no" | "asked" | "done"
    rn, rc,    \* the reservation (0: none) and its cell (0: none chosen yet)
    said,      \* what the cells told central: [placed: "no"|"yes"|"lost", stopped, empty]
    tries,
    \* In each cell
    loan,      \* its copy of the loan: [n, power, revoke]
    run,       \* the run it started under it: [n, vm, place: "none"|"own"|"held", grant]
    rsv,       \* its copy of the reservation: [n, place: "no"|"yes"|"lost"]
    others,    \* the places that other Machines have
    \* Between and around them
    conn, lost,
    ended,     \* at the backends: every loan up to this one is over
    budget
central == <<ph, cur, at, last, power, revoke, rn, rc, said, tries>>
cells == <<loan, run, rsv, others>>
world == <<conn, lost, budget>>
vars == <<central, cells, world, ended>>

NoLoan == [n |-> 0, power |-> "on", revoke |-> "no"]
NoRun == [n |-> 0, vm |-> "off", place |-> "none", grant |-> FALSE]
NoRsv == [n |-> 0, place |-> "no"]
Nothing == [placed |-> "no", stopped |-> FALSE, empty |-> FALSE]

Init ==
    /\ ph = "none" /\ cur = 1 /\ at = 1 /\ last = 1 /\ power = "on" /\ revoke = "no"
    /\ rn = 0 /\ rc = 0 /\ said = Nothing /\ tries = 0
    /\ loan = [c \in Cells |-> IF c = 1 THEN [NoLoan EXCEPT !.n = 1] ELSE NoLoan]
    /\ run = [c \in Cells |-> IF c = 1 THEN [n |-> 1, vm |-> "run", place |-> "own", grant |-> TRUE] ELSE NoRun]
    /\ rsv = [c \in Cells |-> NoRsv]
    /\ others = [c \in Cells |-> 0]
    /\ conn = [c \in Cells |-> TRUE] /\ lost = {} /\ ended = 0 /\ budget = Faults

Fault(f) == f \in FaultKinds /\ budget > 0 /\ budget' = budget - 1
Bit(b) == IF b THEN 1 ELSE 0
\* The first run of the new loan sits in the reserved room: that is counted once.
Used(c) == others[c] + Bit(run[c].place # "none")
           + Bit(rsv[c].place = "yes" /\ (run[c].place # "held" \/ Mut("countsTwice")))
Free(c) == Used(c) < Room[c]
Known(c) == c # 0 /\ c \in lost

-----------------------------------------------------------------------------
(* Central.                                                                 *)
\* The cell said that it has no place (NoPlaceInCell).
Start ==
    /\ ph = "none" /\ rn = 0 /\ at = 1 /\ revoke = "no" /\ tries < Tries /\ conn[1]
    /\ ph' = "preparing" /\ tries' = tries + 1 /\ rn' = last + 1 /\ last' = last + 1 /\ rc' = 0
    /\ said' = Nothing
    /\ UNCHANGED <<cur, at, power, revoke, cells, world, ended>>
ChooseCell ==
    /\ ph = "preparing" /\ rc = 0
    /\ \E c \in Cells \ (lost \cup {at}) : conn[c] /\ rc' = c
    /\ UNCHANGED <<ph, cur, at, last, power, revoke, rn, said, tries, cells, world, ended>>
Stop ==
    /\ ph = "preparing" /\ (said.placed = "yes" \/ Mut("stopBeforePlaced")) /\ ~Known(at) /\ ~Known(rc)
    /\ ph' = "stopping" /\ power' = "off"
    /\ UNCHANGED <<cur, at, last, revoke, rn, rc, said, tries, cells, world, ended>>
\* The guest has stopped: the loan ends, and there is no way back.
EndLoan ==
    /\ ph = "stopping" /\ said.stopped /\ ~Known(at)
    /\ ph' = "ending" /\ revoke' = "asked"
    /\ UNCHANGED <<cur, at, last, power, rn, rc, said, tries, cells, world, ended>>
Revoked ==
    /\ revoke = "asked" /\ said.empty
    /\ revoke' = "done" /\ ended' = cur
    /\ UNCHANGED <<ph, cur, at, last, power, rn, rc, said, tries, cells, world>>
\* A lost cell is asked nothing. An attempt that has not ended the loan is given up first.
Fence ==
    /\ Known(at) /\ revoke # "done" /\ ph \in {"none", "ending", "lending"}
    /\ revoke' = "done" /\ ended' = cur
    /\ UNCHANGED <<ph, cur, at, last, power, rn, rc, said, tries, cells, world>>
\* The next loan, only once the one before has ended at every backend. It goes where
\* room is reserved. If that went, it is placed like any other.
Lend ==
    /\ revoke = "done" \/ (Mut("lendsEarly") /\ ph = "ending" /\ revoke = "asked")
    /\ LET there == ph = "ending" /\ said.placed = "yes" /\ ~Known(rc) IN
         /\ cur' = last + 1 /\ last' = last + 1 /\ power' = "on" /\ revoke' = "no"
         /\ at' = IF there THEN rc ELSE 0
         /\ ph' = IF there THEN "lending" ELSE "none"
         /\ rn' = IF there /\ ~Mut("roomGoesFirst") THEN rn ELSE 0
         /\ rc' = IF there /\ ~Mut("roomGoesFirst") THEN rc ELSE 0
         /\ said' = [said EXCEPT !.stopped = FALSE, !.empty = FALSE]
    /\ UNCHANGED <<tries, cells, world, ended>>
Place ==
    /\ at = 0 /\ \E c \in Cells \ lost : Free(c) /\ at' = c
    /\ UNCHANGED <<ph, cur, last, power, revoke, rn, rc, said, tries, cells, world, ended>>
\* The first run has its place: the reservation goes, and with it the attempt.
Arrived ==
    /\ ph = "lending"
    /\ \/ conn[at] /\ run[at].n = cur /\ run[at].place # "none"
       \/ Known(at)
       \/ said.placed = "lost"
    /\ ph' = "none" /\ rn' = (IF Mut("leftBehind") THEN rn ELSE 0) /\ rc' = (IF Mut("leftBehind") THEN rc ELSE 0)
    /\ UNCHANGED <<cur, at, last, power, revoke, said, tries, cells, world, ended>>
\* What gives an attempt up, until the loan is ended.
GiveUp ==
    /\ ph \in {"preparing", "stopping"}
    /\ \/ /\ \/ Known(at) \/ Known(rc) \/ said.placed = "lost"
             \/ ph = "preparing" /\ said.placed = "no" /\ rc # 0 /\ (~conn[rc] \/ (rsv[rc].n = rn /\ rsv[rc].place = "no" /\ ~Free(rc)))
             \/ ph = "preparing" /\ rc = 0 /\ \A c \in Cells \ (lost \cup {at}) : ~conn[c]
             \/ rc # 0 /\ ~conn[rc]
          /\ UNCHANGED budget
       \/ Fault("cancel")
    /\ ph' = "rolling" /\ power' = "on" /\ said' = [said EXCEPT !.stopped = FALSE]
    /\ UNCHANGED <<cur, at, last, revoke, rn, rc, tries, cells, conn, lost, ended>>
RolledBack ==
    /\ ph = "rolling" /\ ph' = "none" /\ rn' = 0 /\ rc' = 0
    /\ UNCHANGED <<cur, at, last, power, revoke, said, tries, cells, world, ended>>

-----------------------------------------------------------------------------
(* The broker of each cell, while it is connected.                          *)
DeliverLoan(c) ==
    /\ conn[c] /\ at = c /\ (loan[c].n = cur \/ (loan[c] = NoLoan /\ revoke = "no"))
    /\ loan[c] # [n |-> cur, power |-> power, revoke |-> revoke] /\ revoke # "done"
    /\ loan' = [loan EXCEPT ![c] = [n |-> cur, power |-> power, revoke |-> revoke]]
    /\ UNCHANGED <<central, run, rsv, others, world, ended>>
\* A copy of a loan that is over goes once the cell has nothing of it.
DropLoan(c) ==
    /\ conn[c] /\ loan[c].n # 0 /\ loan[c].n <= ended /\ run[c].n # loan[c].n
    /\ loan' = [loan EXCEPT ![c] = NoLoan]
    /\ UNCHANGED <<central, run, rsv, others, world, ended>>
DeliverRsv(c) ==
    /\ conn[c] /\ rn # 0 /\ rc = c /\ rsv[c] = NoRsv /\ ph \in {"preparing", "stopping"}
    /\ rsv' = [rsv EXCEPT ![c] = [n |-> rn, place |-> "no"]]
    /\ UNCHANGED <<central, loan, run, others, world, ended>>
DropRsv(c) ==
    /\ conn[c] /\ rsv[c].n # 0 /\ rsv[c].n # rn
    /\ rsv' = [rsv EXCEPT ![c] = NoRsv]
    /\ run' = [run EXCEPT ![c].place = IF @ = "held" THEN "own" ELSE @]
    /\ UNCHANGED <<central, loan, others, world, ended>>
TellPlaced(c) ==
    /\ conn[c] /\ rc = c /\ rn # 0 /\ rsv[c].n = rn /\ said.placed # rsv[c].place
    /\ said' = [said EXCEPT !.placed = rsv[c].place]
    /\ UNCHANGED <<ph, cur, at, last, power, revoke, rn, rc, tries, cells, world, ended>>
\* The guest stopped by central's order, and not by itself before it.
TellStopped(c) ==
    /\ conn[c] /\ at = c /\ power = "off" /\ loan[c].n = cur /\ loan[c].power = "off" /\ run[c].vm = "off" /\ ~said.stopped
    /\ said' = [said EXCEPT !.stopped = TRUE]
    /\ UNCHANGED <<ph, cur, at, last, power, revoke, rn, rc, tries, cells, world, ended>>
TellEmpty(c) ==
    /\ conn[c] /\ at = c /\ loan[c].n = cur /\ loan[c].revoke = "asked" /\ run[c] = NoRun /\ ~said.empty
    /\ said' = [said EXCEPT !.empty = TRUE]
    /\ UNCHANGED <<ph, cur, at, last, power, revoke, rn, rc, tries, cells, world, ended>>

-----------------------------------------------------------------------------
(* The cells. A lost one goes on: nobody can stop it.                       *)
PlaceRsv(c) ==
    /\ rsv[c].n # 0 /\ rsv[c].place = "no" /\ Free(c)
    /\ rsv' = [rsv EXCEPT ![c].place = "yes"]
    /\ UNCHANGED <<central, loan, run, others, world, ended>>
MakeRun(c) ==
    /\ run[c] = NoRun /\ loan[c].n # 0 /\ loan[c].revoke = "no"
    /\ run' = [run EXCEPT ![c] = [NoRun EXCEPT !.n = loan[c].n]]
    /\ UNCHANGED <<central, loan, rsv, others, world, ended>>
\* The backends give a grant only under a loan that is not over.
Grant(c) ==
    /\ run[c].n > ended /\ ~run[c].grant
    /\ run' = [run EXCEPT ![c].grant = TRUE]
    /\ UNCHANGED <<central, loan, rsv, others, world, ended>>
\* Room that is reserved for the Machine is for any run of it.
PlaceRun(c) ==
    /\ run[c].grant /\ run[c].place = "none"
    /\ \/ rsv[c].place = "yes" /\ run' = [run EXCEPT ![c].place = "held"]
       \/ rsv[c].place # "yes" /\ Free(c) /\ run' = [run EXCEPT ![c].place = "own"]
    /\ UNCHANGED <<central, loan, rsv, others, world, ended>>
Power(c) ==
    /\ run[c].n # 0 /\ run[c].n = loan[c].n /\ run[c].place # "none"
    /\ \/ loan[c].power = "on" /\ loan[c].revoke = "no" /\ run[c].vm = "off" /\ run' = [run EXCEPT ![c].vm = "run"]
       \/ loan[c].power = "off" /\ run[c].vm = "run" /\ run' = [run EXCEPT ![c].vm = "off"]
    /\ UNCHANGED <<central, loan, rsv, others, world, ended>>
LetGo(c) ==
    /\ run[c] # NoRun /\ loan[c].revoke = "asked" /\ run[c].vm = "off"
    /\ run' = [run EXCEPT ![c] = NoRun]
    /\ UNCHANGED <<central, loan, rsv, others, world, ended>>

-----------------------------------------------------------------------------
Cut(c) == conn[c] /\ Fault("cut") /\ conn' = [conn EXCEPT ![c] = FALSE] /\ UNCHANGED <<central, cells, lost, ended>>
Heal(c) == ~conn[c] /\ c \notin lost /\ conn' = [conn EXCEPT ![c] = TRUE] /\ UNCHANGED <<central, cells, lost, budget, ended>>
Lose(c) ==
    /\ c \notin lost /\ Cardinality(Cells \ lost) > 1 /\ Fault("cellLost")
    /\ lost' = lost \cup {c} /\ conn' = [conn EXCEPT ![c] = FALSE]
    /\ UNCHANGED <<central, cells, ended>>
\* The host of the reservation is lost, before the run is on it.
LosePlace(c) ==
    /\ rsv[c].place = "yes" /\ run[c].place # "held" /\ Fault("placeLost")
    /\ rsv' = [rsv EXCEPT ![c].place = "lost"]
    /\ UNCHANGED <<central, loan, run, others, conn, lost, ended>>
Arrive(c) ==
    /\ Free(c) /\ Fault("arrive") /\ others' = [others EXCEPT ![c] = @ + 1]
    /\ UNCHANGED <<central, loan, run, rsv, conn, lost, ended>>

Central == Start \/ ChooseCell \/ Stop \/ EndLoan \/ Revoked \/ Fence \/ Lend \/ Place \/ Arrived \/ RolledBack
Cell(c) ==
    \/ DeliverLoan(c) \/ DropLoan(c) \/ DeliverRsv(c) \/ DropRsv(c) \/ TellPlaced(c) \/ TellStopped(c) \/ TellEmpty(c)
    \/ PlaceRsv(c) \/ MakeRun(c) \/ Grant(c) \/ PlaceRun(c) \/ Power(c) \/ LetGo(c)
Next ==
    \/ Central \/ GiveUp
    \/ \E c \in Cells : Cell(c) \/ Cut(c) \/ Heal(c) \/ Lose(c) \/ LosePlace(c) \/ Arrive(c)
Fairness ==
    /\ WF_vars(Start) /\ WF_vars(ChooseCell) /\ WF_vars(Stop) /\ WF_vars(EndLoan) /\ WF_vars(Revoked) /\ WF_vars(Fence)
    /\ WF_vars(Lend) /\ WF_vars(Place) /\ WF_vars(Arrived) /\ WF_vars(RolledBack) /\ WF_vars(GiveUp /\ budget' = budget)
    /\ \A c \in Cells :
         /\ WF_vars(DeliverLoan(c)) /\ WF_vars(DropLoan(c)) /\ WF_vars(DeliverRsv(c)) /\ WF_vars(DropRsv(c))
         /\ WF_vars(TellPlaced(c)) /\ WF_vars(TellStopped(c)) /\ WF_vars(TellEmpty(c))
         /\ WF_vars(PlaceRsv(c)) /\ WF_vars(MakeRun(c)) /\ WF_vars(Grant(c)) /\ WF_vars(PlaceRun(c)) /\ WF_vars(Power(c))
         /\ WF_vars(LetGo(c)) /\ WF_vars(Heal(c))
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
\* At the backends only one run may write, whatever a lost cell still runs.
OneWriter == Cardinality({c \in Cells : run[c].grant /\ run[c].n > ended}) <= 1
\* A loan starts above the one before it, and only after that has ended. So no
\* epoch is ever lent twice.
LentOnce == [][cur' # cur => cur' > cur /\ ended >= cur]_vars
\* The VM is stopped for the move only once central knows of a place for it.
StoppedOnlyForAPlace == [][power = "on" /\ power' = "off" => said.placed = "yes"]_vars
RoomHolds == \A c \in Cells : Used(c) <= Room[c]
\* Nobody but the Machine's own run gets the reserved room.
HeldForItsRun == \A c \in Cells : run[c].place = "held" => rsv[c].place = "yes"
\* Until the loan ends, giving up costs nothing: it is as it was.
Before == ph \in {"preparing", "stopping", "rolling"} => revoke = "no" /\ cur > ended

\* The end: no attempt, no reservation, and the VM runs in one cell, if any has room.
Settled ==
    /\ ph = "none" /\ rn = 0 /\ revoke = "no"
    /\ \A c \in Cells \ lost : rsv[c] = NoRsv /\ (c # at => run[c] = NoRun /\ loan[c] = NoLoan)
    /\ IF at = 0 THEN \A c \in Cells \ lost : ~Free(c)
       ELSE at \notin lost /\ (run[at].vm = "run" \/ (run[at].place = "none" /\ ~Free(at)))
Settles == <>[]Settled
\* Nothing but the loss of a host or a cell takes the room away that the VM was
\* stopped for: it runs again.
Runs == <>[](at # 0 /\ run[at].n = cur /\ run[at].vm = "run")
Moves == <>[](at # 1)
\* Reached, as properties that must fail.
NeverLentElsewhere == [][~(ph = "ending" /\ ph' = "none")]_vars
NeverCutWhileDown == ~(ph = "lending" /\ at # 0 /\ ~conn[at] /\ run[at] = NoRun)
=============================================================================
