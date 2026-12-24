---------------------------- MODULE PlannedMove ----------------------------
(***************************************************************************)
(* A planned move that reserves first (docs/plans/2026-12-24-ectobase-sim- *)
(* scenarios.md, section 10). A Machine is the VM; its instance of an      *)
(* epoch is one run of it. A move makes the instance of the next epoch,    *)
(* "reserved": it takes a place on a host and has no grant. Only once it   *)
(* has its place is the old run touched. Then the two courses part: live   *)
(* gives the next run its grants beside the old one, offline stops the old *)
(* one, waits until its host let go, and gives them after that.            *)
(*                                                                         *)
(* Each step of a controller is one conditional write; the host scheduler  *)
(* places on its own, with others that want the same room (Arrive), and a  *)
(* lost host is known only later (Learn). How a grant is handed over, let  *)
(* go or fenced is one step here: AttachmentRelease, WriterHandoff,        *)
(* Migration and HostRejoin have the detail.                               *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    Home,        \* the host each Machine runs on at first: a sequence
    Room,        \* the room of each host, in Machines: a sequence
    Drained,     \* the hosts under a drain, from the start
    Paused,      \* the Machines whose guest stands still, asked to move offline
    Modes,       \* subset of {"live", "offline"}
    Tries,       \* the attempts for each Machine
    InRange,     \* a cell moves a delegated Machine: its epochs come one after the other
    Faults, FaultKinds,
    Mutation

FaultSet == {"hostLost", "arrive", "cancel", "migrateFails", "delete"}
MutationSet == {"none", "grantsEarly", "stopBeforePlaced", "leftBehind", "deleteForgetsNext",
                "advanceOntoLost", "waitsForReservation", "pausedNeedsPlace", "placelessHoldsSlot"}
ASSUME Modes \subseteq {"live", "offline"} /\ Modes # {}
ASSUME FaultKinds \subseteq FaultSet /\ Mutation \in MutationSet
Mut(x) == Mutation = x

Machines == DOMAIN Home
Hosts == DOMAIN Room
\* Each attempt takes an epoch, and one more if it went without a place; a lost
\* host takes at most two: one for the
\* reservation it had, one for the recovery.
E == 1 + (IF Paused = {} THEN Tries ELSE 2 * Tries) + (IF "hostLost" \in FaultKinds THEN 2 * Faults ELSE 0)
Epochs == 1..E

VARIABLES
    ep,      \* per Machine: status.epoch
    last,    \* per Machine: the highest epoch ever taken
    ph,      \* the attempt: "none" | "preparing" | "stopping" | "migrating" | "released" | "starting" | "rolling"
    to,      \* its target epoch
    mode, tries,
    inst,    \* per Machine and epoch: [role, host (0: none), grant, vm]
    gone,    \* the Machine is deleted
    others,  \* per host: the room taken by Machines that are not modelled
    lost, known,   \* the hosts that are lost, and those central and the cell know of
    budget
vars == <<ep, last, ph, to, mode, tries, inst, gone, others, lost, known, budget>>
env == <<gone, others, lost, known, budget>>

None == [role |-> "none", host |-> 0, grant |-> "none", vm |-> "off"]
New(role) == [None EXCEPT !.role = role]

Init ==
    /\ ep = [m \in Machines |-> 1] /\ last = [m \in Machines |-> 1]
    /\ ph = [m \in Machines |-> "none"] /\ to = [m \in Machines |-> 0]
    /\ mode = [m \in Machines |-> "offline"] /\ tries = [m \in Machines |-> 0]
    /\ inst = [m \in Machines |-> [e \in Epochs |-> IF e = 1
                 THEN [role |-> "active", host |-> Home[m], grant |-> "active", vm |-> IF m \in Paused THEN "paused" ELSE "run"]
                 ELSE None]]
    /\ gone = [m \in Machines |-> FALSE]
    /\ others = [h \in Hosts |-> 0] /\ lost = {} /\ known = {} /\ budget = Faults

Fault(f) == f \in FaultKinds /\ budget > 0 /\ budget' = budget - 1
Cur(m) == inst[m][ep[m]]
Nxt(m) == inst[m][to[m]]
Used(h) == others[h] + Cardinality({x \in Machines \X Epochs : inst[x[1]][x[2]].host = h})
\* Where the instance e of m may go: not beside another run of m.
Fits(m, e) == {h \in Hosts \ (known \cup Drained) :
                 Used(h) < Room[h] /\ \A f \in Epochs \ {e} : inst[m][f].host # h}
Has(m) == Nxt(m).host # 0 /\ Nxt(m).host \notin known
Active(m) == ph[m] # "none"
\* Central never uses an epoch twice. A cell has a range, in which none may be
\* left out: it uses the epoch of a reservation that went for the next one, which
\* is another object of the same name. No provider ever saw the epoch.
Following(m) == IF InRange THEN ep[m] + 1 ELSE last[m] + 1

-----------------------------------------------------------------------------
(* Central: the attempt.                                                    *)
Start(m) ==
    /\ ~gone[m] /\ ph[m] = "none" /\ tries[m] < Tries /\ Cur(m).vm # "off"
    /\ Cur(m).host \notin known /\ (Cur(m).host \in Drained \/ (m \in Paused /\ ep[m] = 1))
    /\ \E md \in (IF m \in Paused THEN {"offline"} ELSE Modes) : mode' = [mode EXCEPT ![m] = md]
    /\ to' = [to EXCEPT ![m] = Following(m)] /\ last' = [last EXCEPT ![m] = Following(m)]
    /\ tries' = [tries EXCEPT ![m] = @ + 1]
    /\ ph' = [ph EXCEPT ![m] = "preparing"]
    /\ inst' = [inst EXCEPT ![m][Following(m)] =
                  [New("reserved") EXCEPT !.grant = IF Mut("grantsEarly") THEN "active" ELSE "none"]]
    /\ UNCHANGED <<ep, env>>
\* The next run has its place: from here on the old one may be touched. A guest
\* that stands still has nothing to lose, and may have nowhere else to go than
\* the host it is on: its attempt goes on without a place.
Proceed(m) ==
    /\ ph[m] = "preparing"
    /\ \/ Has(m) \/ Mut("stopBeforePlaced")
       \/ m \in Paused /\ Nxt(m).host = 0 /\ Fits(m, to[m]) = {} /\ ~Mut("pausedNeedsPlace")
    /\ ph' = [ph EXCEPT ![m] = IF mode[m] = "live" THEN "migrating" ELSE "stopping"]
    /\ inst' = IF mode[m] = "live"
               THEN [inst EXCEPT ![m][to[m]].role = "target", ![m][to[m]].grant = "target"]
               ELSE inst
    /\ UNCHANGED <<ep, last, to, mode, tries, env>>
\* What gives an attempt up. After the release there is no way back.
Before(m) == ph[m] \in {"preparing", "stopping", "migrating"}
GiveUp(m) ==
    /\ Before(m)
    /\ \/ /\ \/ ph[m] = "preparing" /\ Nxt(m).host = 0 /\ Fits(m, to[m]) = {}   \* nowhere to go
                /\ (m \notin Paused \/ Mut("pausedNeedsPlace"))
             \/ Nxt(m).host \in known                                          \* the target host is lost
             \/ Cur(m).host \in known                                          \* the source host is lost
          /\ UNCHANGED budget
       \/ Fault("cancel")
       \/ ph[m] = "migrating" /\ Fault("migrateFails")
    /\ ph' = [ph EXCEPT ![m] = "rolling"]
    /\ UNCHANGED <<ep, last, to, mode, tries, inst, gone, others, lost, known>>
\* The rollback: first the next instance goes, then the attempt ends. A guest
\* that was stopped starts again where it is (Run): its instance kept its place.
DropNext(m) ==
    /\ ph[m] = "rolling" /\ Nxt(m) # None
    /\ inst' = [inst EXCEPT ![m][to[m]] = None]
    /\ UNCHANGED <<ep, last, ph, to, mode, tries, env>>
RolledBack(m) ==
    /\ ph[m] = "rolling" /\ (Nxt(m) = None \/ Mut("leftBehind"))
    /\ ph' = [ph EXCEPT ![m] = "none"] /\ to' = [to EXCEPT ![m] = 0]
    /\ UNCHANGED <<ep, last, mode, tries, inst, env>>
\* Offline: the guest has stopped. This is the point of no return.
Release(m) ==
    /\ ph[m] = "stopping" /\ Cur(m).vm = "off" /\ Cur(m).host \notin known
    /\ ph' = [ph EXCEPT ![m] = "released"]
    /\ UNCHANGED <<ep, last, to, mode, tries, inst, env>>
\* The old host lets go of everything, or, lost, is cut off.
LetGo(m) ==
    /\ ph[m] = "released" /\ Cur(m) # None /\ (Cur(m).host \notin lost \/ Cur(m).host \in known)
    /\ inst' = [inst EXCEPT ![m][ep[m]] = None]
    /\ UNCHANGED <<ep, last, ph, to, mode, tries, env>>
\* The next run takes over. If it has no living host (lost since the release, or a
\* guest that stands still went without), the reservation goes, the Machine takes
\* the epoch after it, and that is placed like any other. Nothing has to be fenced:
\* it never had a grant. The attempt ends there: waiting for room is not a move,
\* and would hold up the drain.
Advance(m) ==
    /\ ph[m] = "released" /\ Cur(m) = None
    /\ ~(Mut("waitsForReservation") /\ Nxt(m) # None)
    /\ LET placed == Has(m) \/ Mut("advanceOntoLost")
           next == IF placed THEN to[m] ELSE Following(m)
           goesOn == placed \/ Mut("placelessHoldsSlot")
       IN /\ inst' = IF placed THEN [inst EXCEPT ![m][next].role = "active"]
                     ELSE [inst EXCEPT ![m][to[m]] = None, ![m][next] = New("active")]
          /\ ep' = [ep EXCEPT ![m] = next] /\ last' = [last EXCEPT ![m] = IF placed THEN @ ELSE next]
          /\ ph' = [ph EXCEPT ![m] = IF goesOn THEN "starting" ELSE "none"]
          /\ to' = [to EXCEPT ![m] = IF goesOn THEN next ELSE 0]
    /\ UNCHANGED <<mode, tries, env>>
\* Live: the guest moves over, and with it the right to write.
Transfer(m) ==
    /\ ph[m] = "migrating" /\ Cur(m).vm = "run" /\ {Cur(m).host, Nxt(m).host} \cap lost = {}
    /\ inst' = [inst EXCEPT ![m][ep[m]] = None,
                            ![m][to[m]] = [@ EXCEPT !.role = "active", !.grant = "active", !.vm = "run"]]
    /\ ep' = [ep EXCEPT ![m] = to[m]] /\ ph' = [ph EXCEPT ![m] = "starting"]
    /\ UNCHANGED <<last, to, mode, tries, env>>
End(m) ==
    /\ ph[m] = "starting" /\ Cur(m).vm = "run"
    /\ ph' = [ph EXCEPT ![m] = "none"] /\ to' = [to EXCEPT ![m] = 0]
    /\ UNCHANGED <<ep, last, mode, tries, inst, env>>

\* The recovery of a lost host: its epoch is cut off, and the next one is placed.
\* An attempt that has not released is rolled back first.
Recover(m) ==
    /\ ~gone[m] /\ ph[m] \in {"none", "starting"} /\ Cur(m).host \in known
    /\ inst' = [inst EXCEPT ![m][ep[m]] = None, ![m][Following(m)] = New("active")]
    /\ ep' = [ep EXCEPT ![m] = Following(m)] /\ last' = [last EXCEPT ![m] = Following(m)]
    /\ ph' = [ph EXCEPT ![m] = "none"] /\ to' = [to EXCEPT ![m] = 0]
    /\ UNCHANGED <<mode, tries, env>>
Grant(m) ==
    /\ ~gone[m] /\ Cur(m).role = "active" /\ Cur(m).grant = "none"
    /\ inst' = [inst EXCEPT ![m][ep[m]].grant = "active"]
    /\ UNCHANGED <<ep, last, ph, to, mode, tries, env>>
\* The deletion ends an attempt, and takes every instance the Machine has.
Delete(m) ==
    /\ ~gone[m] /\ Fault("delete")
    /\ gone' = [gone EXCEPT ![m] = TRUE] /\ ph' = [ph EXCEPT ![m] = "none"]
    /\ UNCHANGED <<ep, last, to, mode, tries, inst, others, lost, known>>
Remove(m, e) ==
    /\ gone[m] /\ inst[m][e] # None /\ (inst[m][e].host \notin lost \/ inst[m][e].host \in known)
    /\ e = ep[m] \/ ~Mut("deleteForgetsNext")
    /\ inst' = [inst EXCEPT ![m][e] = None]
    /\ UNCHANGED <<ep, last, ph, to, mode, tries, env>>

-----------------------------------------------------------------------------
(* The host scheduler, and the hosts.                                       *)
\* A reservation is placed without a grant; any other instance once it has them.
Place(m, e) ==
    /\ ~gone[m] /\ inst[m][e].host = 0 /\ inst[m][e].role # "none"
    /\ inst[m][e].role = "reserved" \/ inst[m][e].grant # "none"
    /\ \E h \in Fits(m, e) : inst' = [inst EXCEPT ![m][e].host = h]
    /\ UNCHANGED <<ep, last, ph, to, mode, tries, env>>
Run(m) ==
    /\ ~gone[m] /\ Cur(m).role = "active" /\ Cur(m).grant = "active" /\ Cur(m).vm = "off"
    /\ Cur(m).host # 0 /\ Cur(m).host \notin lost /\ ph[m] \in {"none", "starting"}
    /\ inst' = [inst EXCEPT ![m][ep[m]].vm = "run"]
    /\ UNCHANGED <<ep, last, ph, to, mode, tries, env>>
Stop(m) ==
    /\ ph[m] = "stopping" /\ Cur(m).vm # "off" /\ Cur(m).host \notin lost
    /\ inst' = [inst EXCEPT ![m][ep[m]].vm = "off"]
    /\ UNCHANGED <<ep, last, ph, to, mode, tries, env>>
Lose(h) ==
    /\ h \notin lost /\ Fault("hostLost") /\ lost' = lost \cup {h}
    /\ UNCHANGED <<ep, last, ph, to, mode, tries, inst, gone, others, known>>
Learn(h) ==
    /\ h \in lost \ known /\ known' = known \cup {h}
    /\ UNCHANGED <<ep, last, ph, to, mode, tries, inst, gone, others, lost, budget>>
Arrive(h) ==
    /\ h \notin known \cup Drained /\ Used(h) < Room[h] /\ Fault("arrive")
    /\ others' = [others EXCEPT ![h] = @ + 1]
    /\ UNCHANGED <<ep, last, ph, to, mode, tries, inst, gone, lost, known>>

Step(m) ==
    \/ Start(m) \/ Proceed(m) \/ GiveUp(m) \/ DropNext(m) \/ RolledBack(m) \/ Release(m) \/ LetGo(m)
    \/ Advance(m) \/ Transfer(m) \/ End(m) \/ Recover(m) \/ Grant(m) \/ Run(m) \/ Stop(m)
    \/ \E e \in Epochs : Remove(m, e) \/ Place(m, e)
Next ==
    \/ \E m \in Machines : Step(m) \/ Delete(m)
    \/ \E h \in Hosts : Lose(h) \/ Learn(h) \/ Arrive(h)
Fairness ==
    /\ \A h \in Hosts : WF_vars(Learn(h))
    /\ \A m \in Machines :
         /\ WF_vars(Start(m)) /\ WF_vars(Proceed(m)) /\ WF_vars(GiveUp(m) /\ budget' = budget)
         /\ WF_vars(DropNext(m)) /\ WF_vars(RolledBack(m)) /\ WF_vars(Release(m)) /\ WF_vars(LetGo(m))
         /\ WF_vars(Advance(m)) /\ WF_vars(Transfer(m)) /\ WF_vars(End(m)) /\ WF_vars(Recover(m))
         /\ WF_vars(Grant(m)) /\ WF_vars(Run(m)) /\ WF_vars(Stop(m))
         /\ \A e \in Epochs : WF_vars(Remove(m, e)) /\ WF_vars(Place(m, e))
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
\* The old run is touched only while the next one has its place. That place can
\* be lost with its host, and then it is still the reservation that says so.
OldRunsUntilPlaced ==
    \A m \in Machines \ Paused : ph[m] \in {"stopping", "migrating", "released"} => Nxt(m).host # 0
\* A reservation is room and nothing else: nobody has to be asked, or fenced, to
\* take it back.
ReservedHasNothing ==
    \A m \in Machines, e \in Epochs : inst[m][e].role = "reserved" => inst[m][e].grant = "none" /\ inst[m][e].vm = "off"
OneWriter == \A m \in Machines : Cardinality({e \in Epochs : inst[m][e].grant = "active"}) <= 1
OneGuest == \A m \in Machines : Cardinality({e \in Epochs : inst[m][e].vm # "off"}) <= 1
\* No reservation outlives its attempt.
NothingLeftBehind ==
    \A m \in Machines, e \in Epochs : inst[m][e] # None => gone[m] \/ e = ep[m] \/ (Active(m) /\ e = to[m])
RoomHolds == \A h \in Hosts : Used(h) <= Room[h]
\* No grant is made for a host that is known to be lost.
NoGrantOntoLost == [][\A m \in Machines : ep'[m] # ep[m] => inst'[m][ep'[m]].host \notin known]_vars

Settled(m) ==
    IF gone[m] THEN \A e \in Epochs : inst[m][e] = None
    ELSE ph[m] = "none" /\ (Cur(m).vm = "run" \/ (m \in Paused /\ Cur(m).vm = "paused")
                            \/ (Cur(m).host = 0 /\ Fits(m, ep[m]) = {}))
\* Every attempt ends, and a Machine is down only if no host has room for it.
Settles == <>[](\A m \in Machines : Settled(m))
\* Without a fault, everybody who can move has moved, and nobody is down.
AllRun == <>[](\A m \in Machines : Cur(m).vm = "run")
AllMoved == <>[](\A m \in Machines : Cur(m).host \notin Drained)
OneMoved == <>[](Cardinality({m \in Machines : Cur(m).host \notin Drained}) = 1)
\* Reached, as properties that must fail: the runs are not vacuous.
NeverReplaced == [][\A m \in Machines : ~(ph[m] = "released" /\ ep'[m] = to[m] + 1)]_vars
NeverContended == ~\E m, n \in Machines : m # n /\ ph[m] = "released" /\ ph[n] = "rolling"
=============================================================================
